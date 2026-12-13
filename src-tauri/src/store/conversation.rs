// WF-CUSTOM: 会话仓储（upsert/摘要/未读/排序/置顶免打扰/当前打开会话） [M2-T13]
// 边界：本模块只维护 conversations 表自身摘要列，不直接读消息表；未读唯一变更路径是 apply_message。
use std::fmt;

use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::store::db::{
    Db, META_ACTIVE_CONV_LINE, META_ACTIVE_CONV_TARGET, META_ACTIVE_CONV_TYPE,
};
use crate::store::error::StoreError;
use crate::store::message::StoredMessage;

/// 非文本消息摘要占位（无 push_content 时）
pub const NON_TEXT_SUMMARY: &str = "[暂不支持的消息类型]";

/// 持久化并计数标志（PersistFlag.Persist_And_Count = 3；与 im/send.rs TEXT_PERSIST_FLAG 同口径）
pub const PERSIST_FLAG_PERSISTENT: i32 = 3;

/// 会话键（对齐 Conversation 三 required：type/target/line）。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConvKey {
    pub conv_type: i32,
    pub target: String,
    pub line: i32,
}

impl ConvKey {
    /// 构造会话键。
    pub fn new(conv_type: i32, target: impl Into<String>, line: i32) -> Self {
        Self {
            conv_type,
            target: target.into(),
            line,
        }
    }
}

impl fmt::Display for ConvKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.conv_type, self.target, self.line)
    }
}

/// 会话行（conversations 表映射）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConversationRow {
    pub conv_type: i32,
    pub target: String,
    pub line: i32,
    pub last_seq: i64,
    pub last_message_id: u64,
    pub last_from_user: String,
    pub last_content_type: i32,
    pub last_summary: String,
    pub last_ts: i64,
    pub unread: u32,
    pub top: bool,
    pub mute: bool,
    pub read_seq: i64,
    pub updated_at: i64,
}

/// 会话仓储（关联函数风格，冻结 §3 store::conversation::ConversationStore）。
pub struct ConversationStore;

impl ConversationStore {
    /// 单事务：upsert 会话 + 摘要列 + unread 自增。
    ///
    /// WF-CUSTOM: 未读规则（计划决策 6）——from!=self && persist_flag==3 && 非当前打开会话；
    /// 摘要只在消息更新（server_ts/local_ts 更大，或同 ts 且 seq 更大）时覆盖，避免迟到旧消息回退摘要 [M2-T13]
    pub async fn apply_message(
        db: &Db,
        message: &StoredMessage,
        self_user: &str,
        now_ms: i64,
    ) -> Result<ConversationRow, StoreError> {
        let seq = message.seq.ok_or(StoreError::NotFound)?;
        let key = ConvKey::new(message.conv_type, &message.target, message.line);
        let last_ts = if message.server_ts > 0 {
            message.server_ts
        } else {
            message.local_ts
        };
        let summary = summary_of(message);

        let mut tx = db.pool().begin().await?;
        // WF-CUSTOM: active 三键在同一事务内读取，消除「读 active 与写会话」之间的 TOCTOU 窗口 [M2-E-J3]
        let active_type = sqlx::query_scalar::<_, String>(
            "SELECT value FROM meta WHERE key = ?",
        )
        .bind(META_ACTIVE_CONV_TYPE)
        .fetch_optional(&mut *tx)
        .await?;
        let active_target = sqlx::query_scalar::<_, String>(
            "SELECT value FROM meta WHERE key = ?",
        )
        .bind(META_ACTIVE_CONV_TARGET)
        .fetch_optional(&mut *tx)
        .await?;
        let active_line = sqlx::query_scalar::<_, String>(
            "SELECT value FROM meta WHERE key = ?",
        )
        .bind(META_ACTIVE_CONV_LINE)
        .fetch_optional(&mut *tx)
        .await?;
        let active = match (active_type, active_target, active_line) {
            (Some(conv_type), Some(target), Some(line)) => {
                match (conv_type.parse::<i32>(), line.parse::<i32>()) {
                    (Ok(conv_type), Ok(line)) => Some(ConvKey::new(conv_type, target, line)),
                    _ => None,
                }
            }
            _ => None,
        };
        let is_active = active.as_ref() == Some(&key);
        let count_unread = message.from_user != self_user
            && message.persist_flag == PERSIST_FLAG_PERSISTENT
            && !is_active
            && !message.is_from_self;
        let existing = sqlx::query(
            "SELECT last_seq, last_ts, unread, top, mute, read_seq FROM conversations \
             WHERE conv_type = ? AND target = ? AND line = ?",
        )
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .fetch_optional(&mut *tx)
        .await?;
        let (last_seq, last_ts_old, unread, top, mute, read_seq) = match existing {
            Some(row) => (
                row.try_get::<i64, _>("last_seq")?,
                row.try_get::<i64, _>("last_ts")?,
                row.try_get::<i64, _>("unread")?.max(0) as u32,
                row.try_get::<i64, _>("top")? != 0,
                row.try_get::<i64, _>("mute")? != 0,
                row.try_get::<i64, _>("read_seq")?,
            ),
            None => (0, 0, 0, false, false, 0),
        };
        let newer = last_ts_old == 0
            || last_ts > last_ts_old
            || (last_ts == last_ts_old && seq > last_seq);
        let new_last_seq = if newer { seq } else { last_seq };
        let new_last_ts = if newer { last_ts } else { last_ts_old };
        let new_last_message_id = if newer {
            message.message_id.unwrap_or(0)
        } else {
            // 保留旧摘要时 last_message_id 由旧行读取（此处不单独查询，按旧值 0 兜底）
            0
        };
        let new_last_from = if newer {
            message.from_user.clone()
        } else {
            String::new()
        };
        let new_last_content_type = if newer { message.content_type } else { 0 };
        let new_last_summary = if newer { summary } else { String::new() };
        let new_unread = unread + if count_unread { 1 } else { 0 };

        // WF-CUSTOM: 摘要列仅在 newer 时覆盖；非 newer 时保留旧值（用 CASE 在 SQL 内判定，
        // 避免先读后写丢失旧摘要） [M2-T13]
        sqlx::query(
            "INSERT INTO conversations (\
                conv_type, target, line, last_seq, last_message_id, last_from_user, \
                last_content_type, last_summary, last_ts, unread, top, mute, read_seq, updated_at\
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             ON CONFLICT(conv_type, target, line) DO UPDATE SET \
                last_seq = CASE WHEN ? THEN excluded.last_seq ELSE conversations.last_seq END, \
                last_message_id = CASE WHEN ? THEN excluded.last_message_id ELSE conversations.last_message_id END, \
                last_from_user = CASE WHEN ? THEN excluded.last_from_user ELSE conversations.last_from_user END, \
                last_content_type = CASE WHEN ? THEN excluded.last_content_type ELSE conversations.last_content_type END, \
                last_summary = CASE WHEN ? THEN excluded.last_summary ELSE conversations.last_summary END, \
                last_ts = CASE WHEN ? THEN excluded.last_ts ELSE conversations.last_ts END, \
                unread = excluded.unread, \
                updated_at = excluded.updated_at",
        )
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .bind(new_last_seq)
        .bind(new_last_message_id as i64)
        .bind(&new_last_from)
        .bind(new_last_content_type)
        .bind(&new_last_summary)
        .bind(new_last_ts)
        .bind(new_unread as i64)
        .bind(if top { 1i64 } else { 0i64 })
        .bind(if mute { 1i64 } else { 0i64 })
        .bind(read_seq)
        .bind(now_ms)
        .bind(newer)
        .bind(newer)
        .bind(newer)
        .bind(newer)
        .bind(newer)
        .bind(newer)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Self::get(db, key).await?.ok_or(StoreError::NotFound)
    }

    /// 会话列表：top DESC, last_ts DESC（同 ts 用 last_seq DESC 兜底）。
    pub async fn list(
        db: &Db,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ConversationRow>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT conv_type, target, line, last_seq, last_message_id, last_from_user, \
             last_content_type, last_summary, last_ts, unread, top, mute, read_seq, updated_at \
             FROM conversations \
             ORDER BY top DESC, last_ts DESC, last_seq DESC \
             LIMIT ? OFFSET ?",
        )
        .bind(limit as i64)
        .bind(offset as i64)
        .fetch_all(db.pool())
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(row_to_conversation(&row)?);
        }
        Ok(out)
    }

    /// 未读清零并写 read_seq（打开会话时调用；同时把该会话置为当前打开）。
    ///
    /// WF-CUSTOM: read_seq 只前进不回退（max 语义），与 read_head 一致；会话不存在时仍置 active，
    /// 便于空会话首屏打开后新消息不计未读 [M2-T13]
    pub async fn mark_read(
        db: &Db,
        key: ConvKey,
        read_seq: i64,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE conversations SET unread = 0, \
             read_seq = CASE WHEN ? > read_seq THEN ? ELSE read_seq END \
             WHERE conv_type = ? AND target = ? AND line = ?",
        )
        .bind(read_seq)
        .bind(read_seq)
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .execute(db.pool())
        .await?;
        Self::set_active(db, Some(&key)).await?;
        Ok(())
    }

    /// 置顶/免打扰本地位（None 表示不改该列）。
    pub async fn set_flags(
        db: &Db,
        key: ConvKey,
        top: Option<bool>,
        mute: Option<bool>,
    ) -> Result<(), StoreError> {
        let result = sqlx::query(
            "UPDATE conversations SET \
             top = COALESCE(?, top), mute = COALESCE(?, mute) \
             WHERE conv_type = ? AND target = ? AND line = ?",
        )
        .bind(top.map(|value| if value { 1i64 } else { 0i64 }))
        .bind(mute.map(|value| if value { 1i64 } else { 0i64 }))
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .execute(db.pool())
        .await?;
        if result.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    /// 全部会话未读和（A3：total_unread == Σ unread）。
    pub async fn total_unread(db: &Db) -> Result<u32, StoreError> {
        let total: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(unread), 0) FROM conversations")
            .fetch_one(db.pool())
            .await?;
        Ok(total.max(0) as u32)
    }

    /// 读取单个会话行。
    pub async fn get(db: &Db, key: ConvKey) -> Result<Option<ConversationRow>, StoreError> {
        let row = sqlx::query(
            "SELECT conv_type, target, line, last_seq, last_message_id, last_from_user, \
             last_content_type, last_summary, last_ts, unread, top, mute, read_seq, updated_at \
             FROM conversations WHERE conv_type = ? AND target = ? AND line = ?",
        )
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .fetch_optional(db.pool())
        .await?;
        match row {
            Some(row) => Ok(Some(row_to_conversation(&row)?)),
            None => Ok(None),
        }
    }

    /// 设置当前打开会话（None 表示关闭）。
    ///
    /// WF-CUSTOM: 三键写入/删除合并为单事务，避免中途失败留下部分键（active 读取按三键齐全判定） [M2-E-J3]
    pub async fn set_active(db: &Db, key: Option<&ConvKey>) -> Result<(), StoreError> {
        let mut tx = db.pool().begin().await?;
        match key {
            Some(key) => {
                let entries = [
                    (META_ACTIVE_CONV_TYPE, key.conv_type.to_string()),
                    (META_ACTIVE_CONV_TARGET, key.target.clone()),
                    (META_ACTIVE_CONV_LINE, key.line.to_string()),
                ];
                for (meta_key, value) in entries {
                    sqlx::query(
                        "INSERT INTO meta(key, value) VALUES(?, ?) \
                         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    )
                    .bind(meta_key)
                    .bind(value)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            None => {
                sqlx::query(
                    "DELETE FROM meta WHERE key IN (?, ?, ?)",
                )
                .bind(META_ACTIVE_CONV_TYPE)
                .bind(META_ACTIVE_CONV_TARGET)
                .bind(META_ACTIVE_CONV_LINE)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// 读取当前打开会话（三键任一缺失即视为无打开会话）。
    pub async fn active(db: &Db) -> Result<Option<ConvKey>, StoreError> {
        let conv_type = db.meta_get(META_ACTIVE_CONV_TYPE).await?;
        let target = db.meta_get(META_ACTIVE_CONV_TARGET).await?;
        let line = db.meta_get(META_ACTIVE_CONV_LINE).await?;
        match (conv_type, target, line) {
            (Some(conv_type), Some(target), Some(line)) => {
                let conv_type = match conv_type.parse::<i32>() {
                    Ok(value) => value,
                    Err(_) => return Ok(None),
                };
                let line = match line.parse::<i32>() {
                    Ok(value) => value,
                    Err(_) => return Ok(None),
                };
                Ok(Some(ConvKey::new(conv_type, target, line)))
            }
            _ => Ok(None),
        }
    }

    /// 会话行数（自检/测试用）。
    pub async fn count(db: &Db) -> Result<u64, StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversations")
            .fetch_one(db.pool())
            .await?;
        Ok(count.max(0) as u64)
    }
}

/// 摘要文本：文本消息取 searchable（空则 push_content）；非文本取 push_content 或占位。
fn summary_of(message: &StoredMessage) -> String {
    if message.content_type == 0 {
        if !message.searchable.is_empty() {
            message.searchable.clone()
        } else {
            message.push_content.clone()
        }
    } else if !message.push_content.is_empty() {
        message.push_content.clone()
    } else {
        NON_TEXT_SUMMARY.to_string()
    }
}

/// 行映射（手写，避免 sqlx macros/offline）。
fn row_to_conversation(row: &SqliteRow) -> Result<ConversationRow, StoreError> {
    Ok(ConversationRow {
        conv_type: row.try_get::<i32, _>("conv_type")?,
        target: row.try_get::<String, _>("target")?,
        line: row.try_get::<i32, _>("line")?,
        last_seq: row.try_get::<i64, _>("last_seq")?,
        last_message_id: row.try_get::<i64, _>("last_message_id")?.max(0) as u64,
        last_from_user: row.try_get::<String, _>("last_from_user")?,
        last_content_type: row.try_get::<i32, _>("last_content_type")?,
        last_summary: row.try_get::<String, _>("last_summary")?,
        last_ts: row.try_get::<i64, _>("last_ts")?,
        unread: row.try_get::<i64, _>("unread")?.max(0) as u32,
        top: row.try_get::<i64, _>("top")? != 0,
        mute: row.try_get::<i64, _>("mute")? != 0,
        read_seq: row.try_get::<i64, _>("read_seq")?,
        updated_at: row.try_get::<i64, _>("updated_at")?,
    })
}
