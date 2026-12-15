// WF-CUSTOM: 消息仓储（幂等入库/分页/状态回填/本地删除/保留期清理） [M2-T12]
// 幂等权威：messages.message_id UNIQUE + ON CONFLICT(message_id) DO NOTHING；
// message_id=0（MS 直投透传）不入库；message_id IS NULL（本地占位）可多行共存。
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use crate::store::conversation::ConvKey;
use crate::store::db::Db;
use crate::store::error::{StoreError, StoreErrorKind};

/// 消息状态（0 Sending / 1 Sent / 2 Failed；对齐 messages.status）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsgStatus {
    Sending,
    Sent,
    Failed,
}

impl MsgStatus {
    /// 转库内整数（0/1/2）。
    pub fn as_i32(self) -> i32 {
        match self {
            MsgStatus::Sending => 0,
            MsgStatus::Sent => 1,
            MsgStatus::Failed => 2,
        }
    }

    /// 从库内整数转回（未知值按 Sent 兜底）。
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => MsgStatus::Sending,
            2 => MsgStatus::Failed,
            _ => MsgStatus::Sent,
        }
    }
}

/// 领域消息（messages 表映射；seq=None 表示待插入）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessage {
    pub seq: Option<i64>,
    pub message_id: Option<u64>,
    pub conv_type: i32,
    pub target: String,
    pub line: i32,
    pub from_user: String,
    pub to_user: String,
    pub content_type: i32,
    pub searchable: String,
    pub push_content: String,
    pub raw_content: Option<Vec<u8>>,
    pub persist_flag: i32,
    pub server_ts: i64,
    pub local_ts: i64,
    pub status: MsgStatus,
    pub error_code: Option<String>,
    pub is_from_self: bool,
    pub gap_before: bool,
}

const INSERT_SQL: &str = "INSERT INTO messages (\
    message_id, conv_type, target, line, from_user, to_user, content_type, \
    searchable, push_content, raw_content, persist_flag, server_ts, local_ts, \
    status, error_code, is_from_self, gap_before\
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
ON CONFLICT(message_id) DO NOTHING";

const PAGE_SQL: &str = "SELECT \
    seq, message_id, conv_type, target, line, from_user, to_user, content_type, \
    searchable, push_content, raw_content, persist_flag, server_ts, local_ts, \
    status, error_code, is_from_self, gap_before \
FROM messages \
WHERE conv_type = ? AND target = ? AND line = ? AND seq < ? \
ORDER BY seq DESC LIMIT ?";

/// 消息仓储（关联函数风格，冻结 §3 store::message::MessageStore）。
pub struct MessageStore;

impl MessageStore {
    /// 幂等入库：返回 Some(seq)=新插入；None=重复（或 message_id=0 不入库）。
    pub async fn insert(db: &Db, message: &StoredMessage) -> Result<Option<i64>, StoreError> {
        // WF-CUSTOM: MS 直投 message_id=0 不入库（只发事件），避免 0 值互相挤占 UNIQUE [M2-T12]
        if message.message_id == Some(0) {
            return Ok(None);
        }
        let result = sqlx::query(INSERT_SQL)
            .bind(message.message_id.map(|value| value as i64))
            .bind(message.conv_type)
            .bind(&message.target)
            .bind(message.line)
            .bind(&message.from_user)
            .bind(&message.to_user)
            .bind(message.content_type)
            .bind(&message.searchable)
            .bind(&message.push_content)
            .bind(message.raw_content.clone())
            .bind(message.persist_flag)
            .bind(message.server_ts)
            .bind(message.local_ts)
            .bind(message.status.as_i32())
            .bind(message.error_code.clone())
            .bind(if message.is_from_self { 1i64 } else { 0i64 })
            .bind(if message.gap_before { 1i64 } else { 0i64 })
            .execute(db.pool())
            .await?;
        if result.rows_affected() == 0 {
            Ok(None)
        } else {
            Ok(Some(result.last_insert_rowid()))
        }
    }

    /// 分页：before_seq=None 取最新一页；返回按 seq 升序（内部 DESC+LIMIT 后反转）。
    pub async fn page(
        db: &Db,
        key: ConvKey,
        before_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<StoredMessage>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let before = before_seq.unwrap_or(i64::MAX);
        let rows = sqlx::query(PAGE_SQL)
            .bind(key.conv_type)
            .bind(&key.target)
            .bind(key.line)
            .bind(before)
            .bind(limit as i64)
            .fetch_all(db.pool())
            .await?;
        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            messages.push(row_to_message(&row)?);
        }
        messages.reverse();
        Ok(messages)
    }

    /// 状态回填：ack 回填 message_id/server_ts；若同 id 已存在（MP 先到）则删除占位行（幂等合并）。
    pub async fn mark_status(
        db: &Db,
        seq: i64,
        status: MsgStatus,
        server_id: Option<u64>,
        server_ts: Option<i64>,
    ) -> Result<(), StoreError> {
        let mut tx = db.pool().begin().await?;
        let exists = sqlx::query("SELECT seq FROM messages WHERE seq = ?")
            .bind(seq)
            .fetch_optional(&mut *tx)
            .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        if let Some(id) = server_id {
            let conflict =
                sqlx::query("SELECT seq FROM messages WHERE message_id = ? AND seq <> ?")
                    .bind(id as i64)
                    .bind(seq)
                    .fetch_optional(&mut *tx)
                    .await?;
            if conflict.is_some() {
                // WF-CUSTOM: 幂等权威在 DB UNIQUE——同 id 已有行时删除占位行，避免二次入库 [M2-T12]
                sqlx::query("DELETE FROM messages WHERE seq = ?")
                    .bind(seq)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                return Ok(());
            }
        }
        let update = sqlx::query(
            "UPDATE messages SET status = ?, \
             message_id = COALESCE(?, message_id), \
             server_ts = COALESCE(?, server_ts) WHERE seq = ?",
        )
        .bind(status.as_i32())
        .bind(server_id.map(|value| value as i64))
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

    /// 本地删除（delete_local_message）。
    pub async fn delete_local(db: &Db, seq: i64) -> Result<(), StoreError> {
        let result = sqlx::query("DELETE FROM messages WHERE seq = ?")
            .bind(seq)
            .execute(db.pool())
            .await?;
        if result.rows_affected() == 0 {
            Err(StoreError::NotFound)
        } else {
            Ok(())
        }
    }

    /// 保留期清理（D11）：只删 status=Sent 且 local_ts < cutoff 的行；未 ack 行不删。
    pub async fn prune_before(db: &Db, cutoff_ms: i64) -> Result<u64, StoreError> {
        let result = sqlx::query("DELETE FROM messages WHERE local_ts < ? AND status = 1")
            .bind(cutoff_ms)
            .execute(db.pool())
            .await?;
        Ok(result.rows_affected())
    }

    /// 行数（自检/测试用）。
    pub async fn count(db: &Db) -> Result<u64, StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
            .fetch_one(db.pool())
            .await?;
        Ok(count.max(0) as u64)
    }
}

/// 行映射（手写，避免 sqlx macros/offline）。
fn row_to_message(row: &SqliteRow) -> Result<StoredMessage, StoreError> {
    let seq = row.try_get::<i64, _>("seq")?;
    let message_id = row
        .try_get::<Option<i64>, _>("message_id")?
        .map(|value| value as u64);
    Ok(StoredMessage {
        seq: Some(seq),
        message_id,
        conv_type: row.try_get::<i32, _>("conv_type")?,
        target: row.try_get::<String, _>("target")?,
        line: row.try_get::<i32, _>("line")?,
        from_user: row.try_get::<String, _>("from_user")?,
        to_user: row.try_get::<String, _>("to_user")?,
        content_type: row.try_get::<i32, _>("content_type")?,
        searchable: row.try_get::<String, _>("searchable")?,
        push_content: row.try_get::<String, _>("push_content")?,
        raw_content: row.try_get::<Option<Vec<u8>>, _>("raw_content")?,
        persist_flag: row.try_get::<i32, _>("persist_flag")?,
        server_ts: row.try_get::<i64, _>("server_ts")?,
        local_ts: row.try_get::<i64, _>("local_ts")?,
        status: MsgStatus::from_i32(row.try_get::<i32, _>("status")?),
        error_code: row.try_get::<Option<String>, _>("error_code")?,
        is_from_self: row.try_get::<i64, _>("is_from_self")? != 0,
        gap_before: row.try_get::<i64, _>("gap_before")? != 0,
    })
}
