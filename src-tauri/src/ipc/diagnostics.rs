// WF-CUSTOM: 野火IM 诊断导出包（脱敏；T24 / H 门禁⑧） [2026-12]
// 边界：只做数据整形与落盘，不访问网络/平台；平台基础快照由 platform::export_diagnostics
// 提供，本层在同一路径合并为完整诊断包。脱敏口径：token/password/secret/credential 一律
// 替换为 [redacted]；self_user_id/active_conv_target 只记存在性，不写完整 uid。
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::ipc::dto::ConnStateDto;
use crate::store::conversation::ConversationStore;
use crate::store::db::Db;
use crate::store::error::StoreError;
use crate::store::message::MessageStore;
use crate::store::profile::ProfileStore;

/// 脱敏占位符。
pub const REDACTED: &str = "[redacted]";
/// 敏感词（大小写不敏感；出现即替换）。
const SENSITIVE_WORDS: [&str; 4] = ["token", "password", "secret", "credential"];
/// meta 摘要中只记存在性、不写值的键（uid 类）。
const UID_META_KEYS: [&str; 2] = ["self_user_id", "active_conv_target"];
/// meta 摘要上限（避免诊断包膨胀）。
const META_LIMIT: usize = 32;
/// 最近错误上限。
pub const RECENT_ERRORS_LIMIT: usize = 20;

/// 存储统计（只含计数，不含内容）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StoreStats {
    pub conversations: u64,
    pub messages: u64,
    pub unread: u32,
    pub users: u64,
    pub groups: u64,
}

/// 诊断输入（由 IPC 层采集；字段均为已脱敏/计数）。
pub struct DiagnosticsInput {
    pub version: String,
    pub platform: String,
    pub exported_at_ms: i64,
    pub conn: ConnStateDto,
    pub self_user_id_present: bool,
    pub data_dir: String,
    pub cache_dir: String,
    pub degraded: bool,
    pub recent_errors: Vec<String>,
    pub store: StoreStats,
    pub meta: Vec<(String, String)>,
}

/// 诊断导出错误（文案只含类别，不含路径/内容明文）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticsError {
    pub message: String,
}

impl DiagnosticsError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for DiagnosticsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "diagnostics: {}", self.message)
    }
}

impl std::error::Error for DiagnosticsError {}

/// 脱敏文本：敏感词大小写不敏感替换为 [redacted]。
pub fn sanitize_text(input: &str) -> String {
    let mut text = input.to_string();
    for word in SENSITIVE_WORDS {
        text = replace_case_insensitive(&text, word, REDACTED);
    }
    text
}

/// 大小写不敏感替换（ASCII 敏感词；逐字节比较，避免 to_lowercase 改变 UTF-8 字节长度）。
fn replace_case_insensitive(haystack: &str, needle: &str, replacement: &str) -> String {
    let bytes = haystack.as_bytes();
    let needle_bytes = needle.as_bytes();
    let mut out = String::with_capacity(haystack.len());
    let mut index = 0usize;
    while index < bytes.len() {
        let matched = index + needle_bytes.len() <= bytes.len()
            && bytes[index..index + needle_bytes.len()]
                .iter()
                .zip(needle_bytes)
                .all(|(left, right)| left.to_ascii_lowercase() == right.to_ascii_lowercase());
        if matched {
            out.push_str(replacement);
            index += needle_bytes.len();
        } else {
            let ch = haystack[index..]
                .chars()
                .next()
                .expect("index 落在 UTF-8 边界内");
            out.push(ch);
            index += ch.len_utf8();
        }
    }
    out
}

/// meta 摘要：uid 类键只记存在性；其余值脱敏后保留（上限 META_LIMIT）。
fn meta_summary(meta: &[(String, String)]) -> Value {
    let mut object = serde_json::Map::new();
    for (key, value) in meta.iter().take(META_LIMIT) {
        let safe_key = sanitize_text(key);
        if UID_META_KEYS.contains(&key.as_str()) {
            object.insert(safe_key, json!(REDACTED));
        } else {
            object.insert(safe_key, json!(sanitize_text(value)));
        }
    }
    Value::Object(object)
}

/// 构造诊断包（版本/conn 状态/最近错误/store 统计/meta 摘要；全部脱敏）。
pub fn build_diagnostics(input: &DiagnosticsInput) -> Value {
    let recent_errors: Vec<String> = input
        .recent_errors
        .iter()
        .take(RECENT_ERRORS_LIMIT)
        .map(|error| sanitize_text(error))
        .collect();
    json!({
        "version": sanitize_text(&input.version),
        "platform": sanitize_text(&input.platform),
        "exported_at_ms": input.exported_at_ms,
        "conn": input.conn,
        "self_user_id_present": input.self_user_id_present,
        "data_dir": sanitize_text(&input.data_dir),
        "cache_dir": sanitize_text(&input.cache_dir),
        "degraded": input.degraded,
        "recent_errors": recent_errors,
        "store": {
            "conversations": input.store.conversations,
            "messages": input.store.messages,
            "unread": input.store.unread,
            "users": input.store.users,
            "groups": input.store.groups,
        },
        "meta": meta_summary(&input.meta),
    })
}

/// 采集 store 统计（只读计数；失败向上传播，不静默）。
pub async fn collect_store_stats(db: &Db) -> Result<StoreStats, StoreError> {
    Ok(StoreStats {
        conversations: ConversationStore::count(db).await?,
        messages: MessageStore::count(db).await?,
        unread: ConversationStore::total_unread(db).await?,
        users: ProfileStore::count_users(db).await?,
        groups: ProfileStore::count_groups(db).await?,
    })
}

/// 写入诊断包到指定目录（文件名含毫秒时间戳）。
pub fn write_diagnostics(dir: &Path, payload: &Value) -> Result<PathBuf, DiagnosticsError> {
    std::fs::create_dir_all(dir)
        .map_err(|err| DiagnosticsError::new(format!("创建目录失败: {err}")))?;
    let path = dir.join(format!("wf-diagnostics-{}.json", now_ms()));
    write_diagnostics_at(&path, payload)
}

/// 写入诊断包到指定路径（IPC 层复用 platform 基础快照路径）。
pub fn write_diagnostics_at(path: &Path, payload: &Value) -> Result<PathBuf, DiagnosticsError> {
    let text = serde_json::to_string_pretty(payload)
        .map_err(|err| DiagnosticsError::new(format!("序列化失败: {err}")))?;
    std::fs::write(path, text)
        .map_err(|err| DiagnosticsError::new(format!("写入失败: {err}")))?;
    Ok(path.to_path_buf())
}

/// 当前毫秒（诊断文件名/导出时间用）。
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
