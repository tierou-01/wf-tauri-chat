// WF-CUSTOM: 存储层错误（文案不含路径/内容明文；SQL 错误只暴露类别与 sqlite code） [M2-T11]
use std::fmt;
use std::path::PathBuf;

/// SQL 错误类别（不携带 SQL 文本/参数，避免日志泄露内容）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreErrorKind {
    /// UNIQUE 约束冲突（幂等权威：message_id 重复）
    Unique,
    /// 外键/其它约束冲突
    Constraint,
    /// 其它 SQLite 错误（仅保留 sqlite code 或类别名）
    Other(String),
}

impl fmt::Display for StoreErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreErrorKind::Unique => write!(f, "unique"),
            StoreErrorKind::Constraint => write!(f, "constraint"),
            StoreErrorKind::Other(code) => write!(f, "{code}"),
        }
    }
}

/// 存储层统一错误（冻结 §3 store::error::StoreError）
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// 文件系统 IO 失败（只带路径，不带内容）
    #[error("存储 IO 失败: {path}")]
    Io { path: PathBuf },
    /// SQLite 执行失败（类别化，不含 SQL 文本）
    #[error("存储 SQL 失败: {0}")]
    Sql(StoreErrorKind),
    /// 迁移失败（version 为失败脚本版本；0 表示无法定位）
    #[error("迁移失败: version {version}")]
    Migration { version: u32 },
    /// 目标记录不存在
    #[error("记录不存在")]
    NotFound,
    /// 数据库忙/锁等待超时（busy_timeout）
    #[error("数据库忙/锁超时")]
    Locked,
    /// PRAGMA integrity_check 未通过
    #[error("数据库完整性校验失败")]
    Corrupt,
}

impl From<sqlx::Error> for StoreError {
    fn from(err: sqlx::Error) -> Self {
        match err {
            sqlx::Error::Database(db) => {
                // WF-CUSTOM: I2 全量归一——sqlite 主码 11(SQLITE_CORRUPT)/26(SQLITE_NOTADB)
                // 在 From 层统一映射 Corrupt，覆盖 integrity_check/迁移/业务语句全部路径 [M2-T15]
                if let Some(code) = db.code() {
                    if let Ok(value) = code.parse::<i32>() {
                        let primary = value & 0xFF;
                        if primary == 11 || primary == 26 {
                            return StoreError::Corrupt;
                        }
                    }
                }
                if db.is_unique_violation() {
                    StoreError::Sql(StoreErrorKind::Unique)
                } else if db.is_foreign_key_violation() {
                    StoreError::Sql(StoreErrorKind::Constraint)
                } else {
                    let code = db
                        .code()
                        .map(|value| value.to_string())
                        .unwrap_or_else(|| "sqlite".to_string());
                    StoreError::Sql(StoreErrorKind::Other(code))
                }
            }
            sqlx::Error::RowNotFound => StoreError::NotFound,
            sqlx::Error::PoolTimedOut => StoreError::Locked,
            sqlx::Error::Io(_) => StoreError::Sql(StoreErrorKind::Other("io".to_string())),
            _ => StoreError::Sql(StoreErrorKind::Other("sqlx".to_string())),
        }
    }
}
