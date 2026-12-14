// WF-CUSTOM: 发送队列（Sending 占位/ack 回填/失败标记/resend 取项；禁止自动重试策略 M3） [M2-T16]
// 边界：只维护 messages.status/message_id/error_code 与 outbox.retry_count，不发网络请求；
// 幂等权威仍是 messages.message_id UNIQUE + ON CONFLICT(message_id) DO NOTHING（R3）。
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::store::db::Db;
use crate::store::error::{StoreError, StoreErrorKind};
use crate::store::message::{MessageStore, MsgStatus, StoredMessage};

/// 发送队列条目（messages 行 + outbox.retry_count）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEntry {
    pub seq: i64,
    pub conv_type: i32,
    pub target: String,
    pub line: i32,
    pub from_user: String,
    pub to_user: String,
    pub content_type: i32,
    pub searchable: String,
    pub push_content: String,
    pub persist_flag: i32,
    pub server_ts: i64,
    pub local_ts: i64,
    pub status: MsgStatus,
    pub error_code: Option<String>,
    pub retry_count: u32,
}

const PENDING_SQL: &str = "SELECT \
    m.seq, m.conv_type, m.target, m.line, m.from_user, m.to_user, m.content_type, \
    m.searchable, m.push_content, m.persist_flag, m.server_ts, m.local_ts, m.status, \
    m.error_code, COALESCE(o.retry_count, 0) AS retry_count \
FROM messages m LEFT JOIN outbox o ON o.seq = m.seq \
WHERE m.status IN (0, 2) \
ORDER BY m.seq ASC";

const ENTRY_SQL: &str = "SELECT \
    m.seq, m.conv_type, m.target, m.line, m.from_user, m.to_user, m.content_type, \
    m.searchable, m.push_content, m.persist_flag, m.server_ts, m.local_ts, m.status, \
    m.error_code, COALESCE(o.retry_count, 0) AS retry_count \
FROM messages m LEFT JOIN outbox o ON o.seq = m.seq \
WHERE m.seq = ?";

/// 发送队列仓储（关联函数风格；M2 新增，未冻结 §3 签名）。
pub struct OutboxStore;

impl OutboxStore {
    /// 落 Sending 占位：message_id 强制 NULL、status=0，并建 outbox 行（retry_count=0）。
    pub async fn prepare(db: &Db, message: &StoredMessage) -> Result<i64, StoreError> {
        let mut placeholder = message.clone();
        placeholder.seq = None;
        placeholder.message_id = None;
        placeholder.status = MsgStatus::Sending;
        placeholder.error_code = None;
        let seq = MessageStore::insert(db, &placeholder)
            .await?
            .ok_or(StoreError::NotFound)?;
        sqlx::query(
            "INSERT INTO outbox(seq, retry_count) VALUES(?, 0) \
             ON CONFLICT(seq) DO NOTHING",
        )
        .bind(seq)
        .execute(db.pool())
        .await?;
        Ok(seq)
    }

    /// ack 回填：status=1、message_id/server_ts 写入、error_code 清除；同 id 已有行（MP 先到）
    /// 时删除占位行（R3）。
    ///
    /// WF-CUSTOM: Batch F S3——error_code 清除并入同一事务（原 mark_status + 独立 UPDATE 两段
    /// 非原子：两段之间崩溃会留下 status=Sent 但 error_code 残留的中间态）。本方法在 outbox.rs
    /// 写域内自持单事务完成「存在性校验 -> 同 id 冲突合并 -> 回填 + 清 error_code」，语义与
    /// MessageStore::mark_status 完全一致（message.rs 为冻结写域外，故在此复刻） [2026-12]
    pub async fn attach_ack(
        db: &Db,
        seq: i64,
        message_id: u64,
        server_ts: i64,
    ) -> Result<(), StoreError> {
        let mut tx = db.pool().begin().await?;
        let exists = sqlx::query("SELECT seq FROM messages WHERE seq = ?")
            .bind(seq)
            .fetch_optional(&mut *tx)
            .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        // WF-CUSTOM: 幂等权威在 DB UNIQUE——同 id 已有行（MP 先到）时删除占位行，避免二次入库 [M2-T12]
        let conflict = sqlx::query(
            "SELECT seq FROM messages WHERE message_id = ? AND seq <> ?",
        )
        .bind(message_id as i64)
        .bind(seq)
        .fetch_optional(&mut *tx)
        .await?;
        if conflict.is_some() {
            sqlx::query("DELETE FROM messages WHERE seq = ?")
                .bind(seq)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(());
        }
        let update = sqlx::query(
            "UPDATE messages SET status = ?, \
             message_id = COALESCE(?, message_id), \
             server_ts = COALESCE(?, server_ts), \
             error_code = NULL WHERE seq = ?",
        )
        .bind(MsgStatus::Sent.as_i32())
        .bind(message_id as i64)
        .bind(server_ts)
        .bind(seq)
        .execute(&mut *tx)
        .await;
        match update {
            Ok(_) => {
                tx.commit().await?;
                Ok(())
            }
            Err(err) => {
                let mapped = StoreError::from(err);
                if mapped == StoreError::Sql(StoreErrorKind::Unique) {
                    // WF-CUSTOM: check-then-act 竞态——占位行回填与同 id 入库并发时 UPDATE 命中
                    // UNIQUE；转删除-合并路径（删占位行，权威行保留），消除幽灵行 [M2-T12]
                    sqlx::query("DELETE FROM messages WHERE seq = ?")
                        .bind(seq)
                        .execute(&mut *tx)
                        .await?;
                    tx.commit().await?;
                    Ok(())
                } else {
                    Err(mapped)
                }
            }
        }
    }

    /// 失败标记：status=2 并记 error_code（类别化文案，不含内容明文）。
    ///
    /// WF-CUSTOM: F-3 状态守卫——仅 Sending(0)/Failed(2) 可标记失败；已 Sent(1) 行拒绝（NotFound，
    /// 与 resend_take 拒绝口径一致），避免 ack 后迟到的失败标记把已成功消息静默覆盖回 Failed [M2-F3]
    pub async fn mark_failed(db: &Db, seq: i64, error_code: &str) -> Result<(), StoreError> {
        let result = sqlx::query(
            "UPDATE messages SET status = ?, error_code = ? \
             WHERE seq = ? AND status IN (0, 2)",
        )
        .bind(MsgStatus::Failed.as_i32())
        .bind(error_code)
        .bind(seq)
        .execute(db.pool())
        .await?;
        if result.rows_affected() == 0 {
            Err(StoreError::NotFound)
        } else {
            Ok(())
        }
    }

    /// 待处理队列：只返回 status ∈ {0 Sending, 2 Failed}，按 seq 升序。
    pub async fn pending(db: &Db) -> Result<Vec<OutboxEntry>, StoreError> {
        let rows = sqlx::query(PENDING_SQL).fetch_all(db.pool()).await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            entries.push(row_to_entry(&row)?);
        }
        Ok(entries)
    }

    /// resend 取项：retry_count+1、status 置 Sending，返回原 outbox 条目（仅 0/2 可取）。
    ///
    /// WF-CUSTOM: F-4 单条条件 UPDATE 门禁——先以 `status IN (0,2)` 条件翻转 Sending，按
    /// rows_affected==1 才继续 upsert retry_count，消除「先读后写」TOCTOU 窗口（读时 Failed、
    /// 写前被 ack 成 Sent 的行不再被取项）。竞态语义：Failed(2)→Sending(0) 的翻转是原子的；
    /// 对已是 Sending(0) 的行，值不变的 UPDATE 无法区分并发取项，仍由调用方单飞约束兜底 [M2-F4]
    pub async fn resend_take(db: &Db, seq: i64) -> Result<OutboxEntry, StoreError> {
        let gate = sqlx::query(
            "UPDATE messages SET status = ? WHERE seq = ? AND status IN (0, 2)",
        )
        .bind(MsgStatus::Sending.as_i32())
        .bind(seq)
        .execute(db.pool())
        .await?;
        if gate.rows_affected() != 1 {
            return Err(StoreError::NotFound);
        }
        sqlx::query(
            "INSERT INTO outbox(seq, retry_count) VALUES(?, 1) \
             ON CONFLICT(seq) DO UPDATE SET retry_count = retry_count + 1",
        )
        .bind(seq)
        .execute(db.pool())
        .await?;
        Self::get(db, seq).await?.ok_or(StoreError::NotFound)
    }

    /// 读取单条 outbox 条目（不存在返回 None）。
    pub async fn get(db: &Db, seq: i64) -> Result<Option<OutboxEntry>, StoreError> {
        let row = sqlx::query(ENTRY_SQL)
            .bind(seq)
            .fetch_optional(db.pool())
            .await?;
        match row {
            Some(row) => Ok(Some(row_to_entry(&row)?)),
            None => Ok(None),
        }
    }
}

/// 行映射（手写，避免 sqlx macros/offline）。
fn row_to_entry(row: &SqliteRow) -> Result<OutboxEntry, StoreError> {
    Ok(OutboxEntry {
        seq: row.try_get::<i64, _>("seq")?,
        conv_type: row.try_get::<i32, _>("conv_type")?,
        target: row.try_get::<String, _>("target")?,
        line: row.try_get::<i32, _>("line")?,
        from_user: row.try_get::<String, _>("from_user")?,
        to_user: row.try_get::<String, _>("to_user")?,
        content_type: row.try_get::<i32, _>("content_type")?,
        searchable: row.try_get::<String, _>("searchable")?,
        push_content: row.try_get::<String, _>("push_content")?,
        persist_flag: row.try_get::<i32, _>("persist_flag")?,
        server_ts: row.try_get::<i64, _>("server_ts")?,
        local_ts: row.try_get::<i64, _>("local_ts")?,
        status: MsgStatus::from_i32(row.try_get::<i32, _>("status")?),
        error_code: row.try_get::<Option<String>, _>("error_code")?,
        retry_count: row.try_get::<i64, _>("retry_count")?.max(0) as u32,
    })
}
