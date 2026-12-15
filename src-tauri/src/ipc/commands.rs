// WF-CUSTOM: IPC 命令层（冻结 §3 ipc::commands 五命令；M1 只做 Rust API 形态） [M1-C2]
// 不引入 tauri 依赖：tauri::command 宏包装留 M2/M3 接线，保持 ipc 可独立编译。
// 命令层只做参数/返回值形状转换与错误码语义化，业务逻辑仍在 im 模块。
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::im::auth::{LoginResult, login_pwd};
use crate::im::error::ImError;
use crate::im::send::Sent;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::ipc::dto::{
    ConnStateDto, ConversationRowDto, HistoryPageDto, ProfileCountDto, StoredMessageDto, UnreadDto,
    u64_to_string,
};
use crate::store::conversation::{ConvKey, ConversationStore};
use crate::store::cred::Cred;
use crate::store::db::Db;
use crate::store::error::StoreError;
use crate::store::message::MessageStore;
use crate::store::profile::ProfileStore;

/// IPC 错误（code 语义化：auth/protocol/network/server/timeout；message 已脱敏）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IpcError {
    pub code: String,
    pub message: String,
}

impl IpcError {
    /// 构造 IPC 错误（调用方负责保证 message 不含 token/secret/password）。
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    /// StoreError -> IPC 错误（code=store；message 只含类别，不含路径/内容明文）。
    pub fn from_store_error(err: &StoreError) -> Self {
        let category = match err {
            StoreError::Io { .. } => "io",
            StoreError::Sql(_) => "sql",
            StoreError::Migration { .. } => "migration",
            StoreError::NotFound => "not_found",
            StoreError::Locked => "locked",
            StoreError::Corrupt => "corrupt",
        };
        Self::new("store", format!("存储错误: {category}"))
    }

    /// ImError -> IPC 错误码映射（headless 退出码据此派生）。
    pub fn from_im_error(err: &ImError) -> Self {
        match err {
            ImError::Auth(_) => Self::new("auth", err.to_string()),
            ImError::Protocol(_) => Self::new("protocol", err.to_string()),
            ImError::Server(code) => Self::new("server", format!("服务端错误 {code}")),
            ImError::Transport(_) => Self::new("network", err.to_string()),
            ImError::Timeout => Self::new("timeout", err.to_string()),
        }
    }
}

impl From<ImError> for IpcError {
    fn from(err: ImError) -> Self {
        Self::from_im_error(&err)
    }
}

/// login 命令入参（密码只在 Rust 侧使用，不下发 IPC）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoginArgs {
    pub mobile: String,
    pub password: String,
}

/// login 命令返回值（token 不下发 IPC，只回 userId/userName）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoginReply {
    pub user_id: String,
    pub user_name: String,
}

impl From<&LoginResult> for LoginReply {
    fn from(result: &LoginResult) -> Self {
        Self {
            user_id: result.user_id.clone(),
            user_name: result.user_name.clone(),
        }
    }
}

/// connect 命令返回值（64 位时间一律 string）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnectReply {
    pub last_active_time: String,
    pub server_time: String,
}

impl ConnectReply {
    /// 由已建连会话的 CONNACK 尾包生成（M1 以 server_time 作为 lastActiveTime）。
    pub fn from_session(session: &ImSession) -> Self {
        let payload = session.connect_ack_payload();
        Self {
            last_active_time: payload.server_time.to_string(),
            server_time: payload.server_time.to_string(),
        }
    }
}

/// send_text 命令入参。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SendTextArgs {
    pub conv_type: i32,
    pub target: String,
    pub text: String,
    pub line: i32,
}

/// send_text 命令返回值（message_id/timestamp 为 string）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SendTextReply {
    pub message_id: String,
    pub timestamp: String,
}

impl From<Sent> for SendTextReply {
    fn from(sent: Sent) -> Self {
        Self {
            message_id: u64_to_string(sent.message_id),
            timestamp: sent.server_timestamp.to_string(),
        }
    }
}

/// login：账号密码登录（token 不下发 IPC，只回 userId/userName）。
pub async fn login(cfg: &Config, cred: &Cred) -> Result<LoginReply, IpcError> {
    let result = login_pwd(cfg, cred).await.map_err(IpcError::from)?;
    Ok(LoginReply::from(&result))
}

/// connect：登录 + CONNECT + CONNACK 尾包；返回会话与 IPC 回复。
pub async fn connect(cfg: &Config, cred: &Cred) -> Result<(ImSession, ConnectReply), IpcError> {
    let session = ImSession::connect(cfg, cred)
        .await
        .map_err(IpcError::from)?;
    let reply = ConnectReply::from_session(&session);
    Ok((session, reply))
}

/// disconnect：主动断开（幂等；断开后状态置 disconnected）。
pub async fn disconnect(session: &ImSession) -> Result<(), IpcError> {
    session.disconnect().await;
    Ok(())
}

/// send_text：发送文本消息（MS ack 双 BE64 -> IPC string）。
pub async fn send_text(session: &ImSession, args: SendTextArgs) -> Result<SendTextReply, IpcError> {
    let sent = session
        .send_text(args.conv_type, &args.target, &args.text, args.line)
        .await
        .map_err(IpcError::from)?;
    Ok(SendTextReply::from(sent))
}

/// get_connection_state：当前连接状态快照（同步读取，不触网）。
pub fn get_connection_state(session: &ImSession) -> ConnStateDto {
    ConnStateDto::from_conn_state(session.state().conn)
}

/// 纯函数：ConnState -> IPC 状态 DTO（供测试与 M2/M3 复用）。
pub fn connection_state_reply(conn: ConnState) -> ConnStateDto {
    ConnStateDto::from_conn_state(conn)
}

/// list_conversations：会话列表（top DESC, last_ts DESC；64 位字段转 string）。
pub async fn list_conversations(
    db: &Db,
    limit: u32,
    offset: u32,
) -> Result<Vec<ConversationRowDto>, IpcError> {
    let rows = ConversationStore::list(db, limit, offset)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    Ok(rows.into_iter().map(ConversationRowDto::from).collect())
}

/// 历史分页单次读取上限（S7：IPC 入参 limit 上限 clamp，防 UI 传入超大值拉爆内存）。
pub const MAX_PAGE_LIMIT: u32 = 500;

/// list_messages：历史分页（before_seq 为本地 seq 的十进制 string；返回 seq 升序）。
pub async fn list_messages(
    db: &Db,
    conv_type: i32,
    target: &str,
    line: i32,
    before_seq: Option<String>,
    limit: u32,
) -> Result<HistoryPageDto, IpcError> {
    // WF-CUSTOM: S7 limit clamp ≤500（0 按 1 处理，避免空页误判 has_more） [2026-12]
    let limit = limit.clamp(1, MAX_PAGE_LIMIT);
    let before = match before_seq {
        Some(raw) => Some(
            raw.parse::<i64>()
                .map_err(|_| IpcError::new("protocol", "beforeSeq 非法".to_string()))?,
        ),
        None => None,
    };
    let messages = MessageStore::page(db, ConvKey::new(conv_type, target, line), before, limit)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    let has_more = messages.len() == limit as usize;
    Ok(HistoryPageDto {
        messages: messages.into_iter().map(StoredMessageDto::from).collect(),
        has_more,
    })
}

/// mark_read：未读清零 + read_seq 只前进不回退（打开会话时调用）。
///
/// WF-CUSTOM: DEF-G-07 IPC 层会话存在性校验——ghost 会话 Ok no-op 且**不写 active_conv**
/// （原实现直接转调 store::mark_read，后者无条件 set_active，会把 active_conv 指向不存在的
/// 会话键）。M2 store 层 mark_read 语义不变：真实会话仍清 unread + 置 active [2026-12]
pub async fn mark_read(
    db: &Db,
    conv_type: i32,
    target: &str,
    line: i32,
    read_seq: String,
) -> Result<(), IpcError> {
    let seq = read_seq
        .parse::<i64>()
        .map_err(|_| IpcError::new("protocol", "readSeq 非法".to_string()))?;
    let key = ConvKey::new(conv_type, target, line);
    let exists = ConversationStore::get(db, key.clone())
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    if exists.is_none() {
        // ghost 会话：Ok no-op，不写 active_conv（不凭空创建会话行）
        return Ok(());
    }
    ConversationStore::mark_read(db, key, seq)
        .await
        .map_err(|err| IpcError::from_store_error(&err))
}

/// set_flags：置顶/免打扰本地位（None 表示不改该列）。
pub async fn set_flags(
    db: &Db,
    conv_type: i32,
    target: &str,
    line: i32,
    top: Option<bool>,
    mute: Option<bool>,
) -> Result<(), IpcError> {
    ConversationStore::set_flags(db, ConvKey::new(conv_type, target, line), top, mute)
        .await
        .map_err(|err| IpcError::from_store_error(&err))
}

/// total_unread：全部会话未读和（A3：total_unread == Σ unread）。
pub async fn total_unread(db: &Db) -> Result<UnreadDto, IpcError> {
    let total = ConversationStore::total_unread(db)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    Ok(UnreadDto { total })
}

/// profile_counts：本地资料缓存计数（users/groups）。
pub async fn profile_counts(db: &Db) -> Result<ProfileCountDto, IpcError> {
    let users = ProfileStore::count_users(db)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    let groups = ProfileStore::count_groups(db)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    Ok(ProfileCountDto {
        users: users as u32,
        groups: groups as u32,
    })
}
