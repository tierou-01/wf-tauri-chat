// WF-CUSTOM: SQLite 存储骨架（路径/连接池/PRAGMA/forward-only 迁移/迁移前备份/integrity_check） [M2-T11]
// 边界：本模块只做连接与迁移，不含任何业务 SQL；业务语句在 store::message/conversation。
// 迁移脚本编译期嵌入（include_str!），不依赖运行时目录；checksum 校验防历史脚本被改写（R8）。
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};
use sqlx::Row;

use crate::store::error::StoreError;

/// 数据库文件名（位于 data_dir 下）
pub const DB_FILE_NAME: &str = "wf.db";
/// 数据目录名（位于 dirs::data_dir()，Linux 即 ~/.local/share）
pub const DATA_DIR_NAME: &str = "wf-tauri-chat";
/// busy_timeout（秒）；进具名常量，不散落硬编码
pub const BUSY_TIMEOUT_SECS: u64 = 5;
/// meta 键：已拉取消息游标（M1 内存态落库）
pub const META_READ_HEAD: &str = "read_head";
/// meta 键：schema 守卫（预留）
pub const META_SCHEMA_GUARD: &str = "schema_guard";
/// meta 键：最近一次拉取时间（毫秒）
pub const META_LAST_PULL_MS: &str = "last_pull_ms";
/// meta 键：当前登录用户 id
pub const META_SELF_USER_ID: &str = "self_user_id";
/// meta 键：保留期清理游标（毫秒）
pub const META_PRUNE_BEFORE_MS: &str = "prune_before_ms";
/// meta 键：当前打开会话（三键拆分，避免 target 含分隔符导致解析歧义）
pub const META_ACTIVE_CONV_TYPE: &str = "active_conv_type";
/// meta 键：当前打开会话 target
pub const META_ACTIVE_CONV_TARGET: &str = "active_conv_target";
/// meta 键：当前打开会话 line
pub const META_ACTIVE_CONV_LINE: &str = "active_conv_line";
/// meta 键：空洞事件累计数（gap_before 置位次数）
pub const META_GAP_EVENTS: &str = "gap_events";
/// meta 键：最近一次空洞事件（conv|message_id）
pub const META_GAP_LAST: &str = "gap_last";
/// WF-CUSTOM: T24 自启开关本地态（"1"/"0"；Settings 切换后由 app_state 同步） [2026-12]
pub const META_DESKTOP_AUTOSTART: &str = "desktop_autostart";
/// WF-CUSTOM: T24 最近一次诊断导出（"path|timestamp_ms"） [2026-12]
pub const META_DIAGNOSTICS_LAST_EXPORT: &str = "diagnostics_last_export";

/// 迁移记录表（自管，避免依赖 sqlx macros/offline）
const CREATE_MIGRATION_TABLE: &str = "CREATE TABLE IF NOT EXISTS _wf_migrations (\
    version INTEGER PRIMARY KEY, \
    name TEXT NOT NULL, \
    checksum TEXT NOT NULL, \
    applied_at INTEGER NOT NULL\
);";

/// 编译期嵌入的迁移脚本（forward-only：只追加，已发布脚本不得修改）
struct Migration {
    version: u32,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "0001_init",
        sql: include_str!("../../migrations/0001_init.sql"),
    },
    Migration {
        version: 2,
        name: "0002_indexes",
        sql: include_str!("../../migrations/0002_indexes.sql"),
    },
    Migration {
        version: 3,
        name: "0003_profile_cache",
        sql: include_str!("../../migrations/0003_profile_cache.sql"),
    },
    Migration {
        version: 4,
        name: "0004_outbox",
        sql: include_str!("../../migrations/0004_outbox.sql"),
    },
];

/// SQLite 连接池 + 迁移状态（Clone 共享给 engine/上层）
#[derive(Clone)]
pub struct Db {
    pool: SqlitePool,
    path: Option<PathBuf>,
}

impl Db {
    /// 打开文件库：建目录 0700/文件 0600 + WAL + busy_timeout + integrity_check + 迁移前备份 + 迁移。
    ///
    /// WF-CUSTOM: 0700 只对本次新建的目录生效（create_dir_all 前记录父目录是否已存在），
    /// 已存在目录不动，避免 chmod 波及用户既有目录；WF_DATA_DIR 应指向专用目录 [M2-T11]
    pub async fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let existed = parent.exists();
                std::fs::create_dir_all(parent).map_err(|_| StoreError::Io {
                    path: parent.to_path_buf(),
                })?;
                if !existed {
                    set_dir_mode(parent, 0o700)?;
                }
            }
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        set_file_mode(path, 0o600)?;
        let db = Self {
            pool,
            path: Some(path.to_path_buf()),
        };
        if !db.integrity_check().await? {
            return Err(StoreError::Corrupt);
        }
        db.backup_before_migrate(path).await?;
        db.migrate().await?;
        db.set_schema_version(Self::latest_schema_version()).await?;
        Ok(db)
    }

    /// 打开内存库（测试用；同样跑迁移）。
    pub async fn open_in_memory() -> Result<Self, StoreError> {
        let options = SqliteConnectOptions::new()
            .in_memory(true)
            .journal_mode(SqliteJournalMode::Memory)
            .busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        let db = Self { pool, path: None };
        if !db.integrity_check().await? {
            return Err(StoreError::Corrupt);
        }
        db.migrate().await?;
        db.set_schema_version(Self::latest_schema_version()).await?;
        Ok(db)
    }

    /// 数据目录：WF_DATA_DIR > dirs::data_dir()/wf-tauri-chat。
    pub fn data_dir() -> Option<PathBuf> {
        let env_override = std::env::var("WF_DATA_DIR")
            .ok()
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let base = dirs::data_dir().map(|dir| dir.join(DATA_DIR_NAME));
        Self::data_dir_with(env_override, base)
    }

    /// 纯函数：数据目录优先级（供测试注入，不读环境）。
    pub fn data_dir_with(
        env_override: Option<PathBuf>,
        base: Option<PathBuf>,
    ) -> Option<PathBuf> {
        env_override.or(base)
    }

    /// 当前 schema 版本（PRAGMA user_version）。
    pub async fn schema_version(&self) -> Result<u32, StoreError> {
        let version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(&self.pool)
            .await?;
        Ok(version.max(0) as u32)
    }

    /// PRAGMA integrity_check 是否通过（首行 == "ok"）。
    ///
    /// WF-CUSTOM: integrity_check 在 step 阶段可能抛 SQLITE_CORRUPT(11)/SQLITE_NOTADB(26)，
    /// 归一为 StoreError::Corrupt（tester D-1 处方；error.rs 在写域外，故在检测路径归一） [M2-T11]
    pub async fn integrity_check(&self) -> Result<bool, StoreError> {
        let rows = sqlx::query("PRAGMA integrity_check")
            .fetch_all(&self.pool)
            .await
            .map_err(normalize_sql_error)?;
        let ok = rows
            .first()
            .and_then(|row| row.try_get::<String, _>(0).ok())
            .map(|value| value == "ok")
            .unwrap_or(false);
        Ok(ok)
    }

    /// 读取 meta 键（不存在返回 None）。
    pub async fn meta_get(&self, key: &str) -> Result<Option<String>, StoreError> {
        let row = sqlx::query("SELECT value FROM meta WHERE key = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await?;
        match row {
            Some(row) => Ok(Some(row.try_get::<String, _>("value")?)),
            None => Ok(None),
        }
    }

    /// 写入 meta 键（upsert）。
    pub async fn meta_set(&self, key: &str, value: &str) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO meta(key, value) VALUES(?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// WF-CUSTOM: T24 诊断导出读取全部 meta（key/value 升序）；调用方负责脱敏 [2026-12]
    pub async fn meta_all(&self) -> Result<Vec<(String, String)>, StoreError> {
        let rows = sqlx::query("SELECT key, value FROM meta ORDER BY key")
            .fetch_all(&self.pool)
            .await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            entries.push((
                row.try_get::<String, _>("key")?,
                row.try_get::<String, _>("value")?,
            ));
        }
        Ok(entries)
    }

    /// 读取已落库的 read_head（无记录返回 0）。
    ///
    /// WF-CUSTOM: meta 值解析失败时 eprintln 诊断（只报类别，不回显值），按 0 兜底——
    /// 幂等重拉语义不变 [M2-T11]
    pub async fn read_head(&self) -> Result<u64, StoreError> {
        let stored = self.meta_get(META_READ_HEAD).await?;
        let Some(value) = stored else {
            return Ok(0);
        };
        match value.parse::<u64>() {
            Ok(head) => Ok(head),
            Err(_) => {
                eprintln!("store: read_head meta 解析失败（按 0 兜底，幂等重拉）");
                Ok(0)
            }
        }
    }

    /// 写入 read_head（M1 内存态落库）。
    pub async fn set_read_head(&self, head: u64) -> Result<(), StoreError> {
        self.meta_set(META_READ_HEAD, &head.to_string()).await
    }

    /// 最新迁移版本（由 MIGRATIONS 末项推导）。
    pub fn latest_schema_version() -> u32 {
        MIGRATIONS
            .last()
            .map(|migration| migration.version)
            .unwrap_or(0)
    }

    /// 迁移前备份：已有库版本 >0 且 < 最新版本时生成 wf.db.bak.<version>。
    ///
    /// WF-CUSTOM: 拷贝前先 wal_checkpoint(TRUNCATE)，把热 WAL 帧并回主库，避免备份缺帧；
    /// checkpoint 命中 SQLITE_CORRUPT/NOTADB 归一为 Corrupt（库损坏），拷贝失败为 Io（备份失败，
    /// path 指向备份文件），两类错误文案可区分 [M2-T11]
    async fn backup_before_migrate(&self, path: &Path) -> Result<Option<PathBuf>, StoreError> {
        let current = self.schema_version().await?;
        let latest = Self::latest_schema_version();
        if current == 0 || current >= latest {
            return Ok(None);
        }
        // 热 WAL：先 checkpoint 把帧并回主库，保证备份含升级前全部已提交数据
        sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
            .fetch_all(&self.pool)
            .await
            .map_err(normalize_sql_error)?;
        let backup = path.with_file_name(format!("{DB_FILE_NAME}.bak.{current}"));
        std::fs::copy(path, &backup).map_err(|_| StoreError::Io {
            path: backup.clone(),
        })?;
        set_file_mode(&backup, 0o600)?;
        Ok(Some(backup))
    }

    /// forward-only 迁移：逐脚本事务执行；已应用脚本校验 checksum（不一致即失败）。
    async fn migrate(&self) -> Result<(), StoreError> {
        sqlx::raw_sql(CREATE_MIGRATION_TABLE)
            .execute(&self.pool)
            .await?;
        let rows = sqlx::query("SELECT version, checksum FROM _wf_migrations")
            .fetch_all(&self.pool)
            .await?;
        let mut applied: HashMap<u32, String> = HashMap::new();
        for row in rows {
            let version = row.try_get::<i64, _>(0)?;
            let checksum = row.try_get::<String, _>(1)?;
            applied.insert(version.max(0) as u32, checksum);
        }
        for migration in MIGRATIONS {
            let expected = checksum(migration.sql);
            if let Some(existing) = applied.get(&migration.version) {
                if existing != &expected {
                    return Err(StoreError::Migration {
                        version: migration.version,
                    });
                }
                continue;
            }
            let mut tx = self.pool.begin().await?;
            sqlx::raw_sql(migration.sql)
                .execute(&mut *tx)
                .await
                .map_err(|_| StoreError::Migration {
                    version: migration.version,
                })?;
            sqlx::query(
                "INSERT INTO _wf_migrations(version, name, checksum, applied_at) \
                 VALUES(?, ?, ?, ?)",
            )
            .bind(migration.version as i64)
            .bind(migration.name)
            .bind(expected)
            .bind(now_ms())
            .execute(&mut *tx)
            .await
            .map_err(|_| StoreError::Migration {
                version: migration.version,
            })?;
            tx.commit().await.map_err(|_| StoreError::Migration {
                version: migration.version,
            })?;
        }
        Ok(())
    }

    /// 写入 PRAGMA user_version（schema_version 自检/日志用）。
    ///
    /// WF-CUSTOM: 单调——仅当 current < version 时写入，防旧版本二进制把新库 user_version
    /// 降级（降级会误导后续迁移判断） [M2-T11]
    async fn set_schema_version(&self, version: u32) -> Result<(), StoreError> {
        let current = self.schema_version().await?;
        if current >= version {
            return Ok(());
        }
        let sql = format!("PRAGMA user_version = {version}");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// 连接池访问（仓储模块用）。
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// 数据库文件路径（内存库为 None）。
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }
}

/// WF-CUSTOM: sqlite 错误归一——I2 起主码 11/26 的归一已收口到 store::error 的
/// From<sqlx::Error>（全路径覆盖），此处保留薄封装供本模块调用点复用 [M2-T15]
fn normalize_sql_error(err: sqlx::Error) -> StoreError {
    StoreError::from(err)
}

/// FNV-1a 64 位 checksum（迁移脚本完整性校验，不引入额外依赖）。
fn checksum(sql: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in sql.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// 当前毫秒（迁移 applied_at 用）。
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(unix)]
fn set_dir_mode(path: &Path, mode: u32) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt;
    let permissions = std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(path, permissions).map_err(|_| StoreError::Io {
        path: path.to_path_buf(),
    })
}

#[cfg(not(unix))]
fn set_dir_mode(_path: &Path, _mode: u32) -> Result<(), StoreError> {
    Ok(())
}

#[cfg(unix)]
fn set_file_mode(path: &Path, mode: u32) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt;
    let permissions = std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(path, permissions).map_err(|_| StoreError::Io {
        path: path.to_path_buf(),
    })
}

#[cfg(not(unix))]
fn set_file_mode(_path: &Path, _mode: u32) -> Result<(), StoreError> {
    Ok(())
}
