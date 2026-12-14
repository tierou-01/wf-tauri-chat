// WF-CUSTOM: 单聊会话对端一次性历史修正（DP2；幂等位 + 前置备份 + 单事务重建） [M3-T20]
// 边界：只动 conv_type=0（单聊）行；不新增 .sql 迁移（M3 计划 §4.1），meta 键只增
// conv_target_v1_normalized。回滚 = 还原 wf.db.bak.m3-conv 并清幂等位。
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::Row;

use crate::store::conversation::{ConvKey, NON_TEXT_SUMMARY, PERSIST_FLAG_PERSISTENT};
use crate::store::db::{
    Db, DB_FILE_NAME, META_ACTIVE_CONV_LINE, META_ACTIVE_CONV_TARGET, META_ACTIVE_CONV_TYPE,
    META_SELF_USER_ID,
};
use crate::store::error::StoreError;

/// meta 键：单聊对端归一已完成（值 "1"）。
pub const META_CONV_TARGET_NORMALIZED: &str = "conv_target_v1_normalized";
/// 归一前备份文件名后缀（wf.db.bak.m3-conv）。
pub const BACKUP_SUFFIX: &str = "bak.m3-conv";
/// 单聊会话类型（与 im::convkey::CONV_TYPE_PERSON 同口径）。
const CONV_TYPE_PERSON: i32 = 0;

/// 归一报告（冻结 §3 store::normalize::NormalizeReport）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizeReport {
    /// 被改写 target 的消息行数
    pub messages_updated: u64,
    /// 重建的 conv_type=0 会话行数
    pub conv_rebuilt: u64,
    /// 未执行（未登录过的新库 / 幂等位已置位）
    pub skipped: bool,
}

/// 一次性修正已入库的单聊会话对端（在 Db::open 之后、engine 启动之前调用）。
///
/// 步骤（DP2）：读 meta.self_user_id（缺失即跳过）→ 幂等位检查 → wal_checkpoint + 备份 →
/// 单事务：暂存 conv_type=0 的 top/mute/read_seq → UPDATE messages.target=from_user →
/// 清 gap_before → 删 conv_type=0 会话并按 messages 聚合重建（last_* 取最大 ts 行，
/// unread 按既有不变式重算）→ 按新键回填 top/mute/read_seq → active 指向 (0,self) 则清空 →
/// 置位幂等标记。
pub async fn run_once(db: &Db) -> Result<NormalizeReport, StoreError> {
    let self_user = match db.meta_get(META_SELF_USER_ID).await? {
        Some(value) if !value.is_empty() => value,
        // 未登录过的新库无需修正（DP2）
        _ => {
            return Ok(NormalizeReport {
                messages_updated: 0,
                conv_rebuilt: 0,
                skipped: true,
            });
        }
    };
    if db.meta_get(META_CONV_TARGET_NORMALIZED).await?.as_deref() == Some("1") {
        return Ok(NormalizeReport {
            messages_updated: 0,
            conv_rebuilt: 0,
            skipped: true,
        });
    }

    backup(db).await?;

    let mut tx = db.pool().begin().await?;

    // ① 暂存 conv_type=0 的 top/mute/read_seq（按旧键；重建后按新键回填）
    let stash_rows = sqlx::query(
        "SELECT conv_type, target, line, top, mute, read_seq \
         FROM conversations WHERE conv_type = ?",
    )
    .bind(CONV_TYPE_PERSON)
    .fetch_all(&mut *tx)
    .await?;
    let mut stash: HashMap<ConvKey, (bool, bool, i64)> = HashMap::new();
    for row in stash_rows {
        let key = ConvKey::new(
            row.try_get::<i32, _>("conv_type")?,
            row.try_get::<String, _>("target")?,
            row.try_get::<i32, _>("line")?,
        );
        stash.insert(
            key,
            (
                row.try_get::<i64, _>("top")? != 0,
                row.try_get::<i64, _>("mute")? != 0,
                row.try_get::<i64, _>("read_seq")?,
            ),
        );
    }

    // 临时表承载 stash，供 unread 重算按会话 read_seq 关联（连接池 max_connections=1）
    sqlx::raw_sql(
        "CREATE TEMP TABLE IF NOT EXISTS norm_stash (\
            conv_type INTEGER NOT NULL, target TEXT NOT NULL, line INTEGER NOT NULL, \
            top INTEGER NOT NULL, mute INTEGER NOT NULL, read_seq INTEGER NOT NULL, \
            PRIMARY KEY (conv_type, target, line)\
        )",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::raw_sql("DELETE FROM norm_stash")
        .execute(&mut *tx)
        .await?;
    for (key, (top, mute, read_seq)) in &stash {
        sqlx::query(
            "INSERT INTO norm_stash(conv_type, target, line, top, mute, read_seq) \
             VALUES(?, ?, ?, ?, ?, ?)",
        )
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .bind(if *top { 1i64 } else { 0i64 })
        .bind(if *mute { 1i64 } else { 0i64 })
        .bind(*read_seq)
        .execute(&mut *tx)
        .await?;
    }

    // ② UPDATE messages.target = from_user（仅 target=self 且 from_user 非己非空）
    let updated = sqlx::query(
        "UPDATE messages SET target = from_user \
         WHERE conv_type = ? AND target = ? AND from_user <> ? AND from_user <> ''",
    )
    .bind(CONV_TYPE_PERSON)
    .bind(&self_user)
    .bind(&self_user)
    .execute(&mut *tx)
    .await?;

    // 归一时把 conv_type=0 行的 gap_before 清 0（键变了，旧断层标记无意义）
    sqlx::query("UPDATE messages SET gap_before = 0 WHERE conv_type = ?")
        .bind(CONV_TYPE_PERSON)
        .execute(&mut *tx)
        .await?;

    // ③ 删除 conv_type=0 会话行，按 messages 聚合重建
    sqlx::query("DELETE FROM conversations WHERE conv_type = ?")
        .bind(CONV_TYPE_PERSON)
        .execute(&mut *tx)
        .await?;

    // last_* 取每会话最大 server_ts/local_ts 行（同 ts 用 seq 兜底）
    let last_rows = sqlx::query(
        "SELECT conv_type, target, line, seq, message_id, from_user, content_type, \
         searchable, push_content, server_ts, local_ts FROM (\
            SELECT conv_type, target, line, seq, message_id, from_user, content_type, \
                   searchable, push_content, server_ts, local_ts, \
                   ROW_NUMBER() OVER (\
                       PARTITION BY conv_type, target, line \
                       ORDER BY (CASE WHEN server_ts > 0 THEN server_ts ELSE local_ts END) DESC, \
                                seq DESC\
                   ) AS rn \
            FROM messages WHERE conv_type = ?\
         ) WHERE rn = 1",
    )
    .bind(CONV_TYPE_PERSON)
    .fetch_all(&mut *tx)
    .await?;

    // unread 按既有不变式重算：from_user<>self AND persist_flag=3 AND seq>read_seq
    let unread_rows = sqlx::query(
        "SELECT m.conv_type, m.target, m.line, COUNT(*) AS cnt \
         FROM messages m \
         LEFT JOIN norm_stash s ON s.conv_type = m.conv_type \
              AND s.target = m.target AND s.line = m.line \
         WHERE m.conv_type = ? AND m.from_user <> ? AND m.persist_flag = ? \
              AND m.seq > COALESCE(s.read_seq, 0) \
         GROUP BY m.conv_type, m.target, m.line",
    )
    .bind(CONV_TYPE_PERSON)
    .bind(&self_user)
    .bind(PERSIST_FLAG_PERSISTENT)
    .fetch_all(&mut *tx)
    .await?;
    let mut unread: HashMap<ConvKey, u32> = HashMap::new();
    for row in unread_rows {
        let key = ConvKey::new(
            row.try_get::<i32, _>("conv_type")?,
            row.try_get::<String, _>("target")?,
            row.try_get::<i32, _>("line")?,
        );
        let count = row.try_get::<i64, _>("cnt")?.max(0) as u32;
        unread.insert(key, count);
    }

    let now = now_ms();
    let mut rebuilt = 0u64;
    for row in last_rows {
        let key = ConvKey::new(
            row.try_get::<i32, _>("conv_type")?,
            row.try_get::<String, _>("target")?,
            row.try_get::<i32, _>("line")?,
        );
        let seq: i64 = row.try_get("seq")?;
        let message_id: i64 = row.try_get::<i64, _>("message_id")?.max(0);
        let from_user: String = row.try_get("from_user")?;
        let content_type: i32 = row.try_get("content_type")?;
        let searchable: String = row.try_get("searchable")?;
        let push_content: String = row.try_get("push_content")?;
        let server_ts: i64 = row.try_get("server_ts")?;
        let local_ts: i64 = row.try_get("local_ts")?;
        let last_ts = if server_ts > 0 { server_ts } else { local_ts };
        let summary = summary_of(content_type, &searchable, &push_content);
        // ④ 按新键回填 top/mute/read_seq（旧键与新键一致时保留；塌会话 (0,self) 无法拆分则丢弃）
        let (top, mute, read_seq) = stash.get(&key).copied().unwrap_or((false, false, 0));
        let unread_count = unread.get(&key).copied().unwrap_or(0);
        sqlx::query(
            "INSERT INTO conversations (\
                conv_type, target, line, last_seq, last_message_id, last_from_user, \
                last_content_type, last_summary, last_ts, unread, top, mute, read_seq, updated_at\
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(key.conv_type)
        .bind(&key.target)
        .bind(key.line)
        .bind(seq)
        .bind(message_id)
        .bind(&from_user)
        .bind(content_type)
        .bind(&summary)
        .bind(last_ts)
        .bind(unread_count as i64)
        .bind(if top { 1i64 } else { 0i64 })
        .bind(if mute { 1i64 } else { 0i64 })
        .bind(read_seq)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        rebuilt += 1;
    }

    // ⑤ 若 meta.active_conv_* 指向 (0,self,line=0) 则清空
    // WF-CUSTOM: DEF-G-04 清空条件补 line 匹配——只有塌会话 (0,self,line=0) 才清；
    // (0,self,line=1) 等自聊多 line 的 active 不再被误清 [2026-12]
    let active_type = sqlx::query_scalar::<_, String>("SELECT value FROM meta WHERE key = ?")
        .bind(META_ACTIVE_CONV_TYPE)
        .fetch_optional(&mut *tx)
        .await?;
    let active_target = sqlx::query_scalar::<_, String>("SELECT value FROM meta WHERE key = ?")
        .bind(META_ACTIVE_CONV_TARGET)
        .fetch_optional(&mut *tx)
        .await?;
    let active_line = sqlx::query_scalar::<_, String>("SELECT value FROM meta WHERE key = ?")
        .bind(META_ACTIVE_CONV_LINE)
        .fetch_optional(&mut *tx)
        .await?;
    if active_type.as_deref() == Some("0")
        && active_target.as_deref() == Some(self_user.as_str())
        && active_line.as_deref() == Some("0")
    {
        sqlx::query("DELETE FROM meta WHERE key IN (?, ?, ?)")
            .bind(META_ACTIVE_CONV_TYPE)
            .bind(META_ACTIVE_CONV_TARGET)
            .bind(META_ACTIVE_CONV_LINE)
            .execute(&mut *tx)
            .await?;
    }

    // ⑥ 置位幂等标记
    sqlx::query(
        "INSERT INTO meta(key, value) VALUES(?, ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(META_CONV_TARGET_NORMALIZED)
    .bind("1")
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok(NormalizeReport {
        messages_updated: updated.rows_affected(),
        conv_rebuilt: rebuilt,
        skipped: false,
    })
}

/// 前置备份：wal_checkpoint(TRUNCATE) 后拷贝 wf.db -> wf.db.bak.m3-conv（内存库跳过）。
async fn backup(db: &Db) -> Result<(), StoreError> {
    let Some(path) = db.path() else {
        return Ok(());
    };
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .fetch_all(db.pool())
        .await?;
    let backup = path.with_file_name(format!("{DB_FILE_NAME}.{BACKUP_SUFFIX}"));
    std::fs::copy(path, &backup).map_err(|_| StoreError::Io {
        path: backup.clone(),
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&backup, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

/// 摘要文本（与 store::conversation::summary_of 同口径）。
fn summary_of(content_type: i32, searchable: &str, push_content: &str) -> String {
    if content_type == 0 {
        if !searchable.is_empty() {
            searchable.to_string()
        } else {
            push_content.to_string()
        }
    } else if !push_content.is_empty() {
        push_content.to_string()
    } else {
        NON_TEXT_SUMMARY.to_string()
    }
}

/// 当前毫秒（updated_at 用）。
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
