// WF-CUSTOM: IPC 命令层（冻结 §3 ipc::commands 五命令；M1 只做 Rust API 形态） [M1-C2]
// 不引入 tauri 依赖：tauri::command 宏包装留 M2/M3 接线，保持 ipc 可独立编译。
// 命令层只做参数/返回值形状转换与错误码语义化，业务逻辑仍在 im 模块。
use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::im::auth::{login_pwd, LoginResult};
use crate::im::error::ImError;
use crate::im::send::Sent;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::ipc::dto::{u64_to_string, ConnStateDto};
use crate::store::cred::Cred;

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
    let session = ImSession::connect(cfg, cred).await.map_err(IpcError::from)?;
    let reply = ConnectReply::from_session(&session);
    Ok((session, reply))
}

/// disconnect：主动断开（幂等；断开后状态置 disconnected）。
pub async fn disconnect(session: &ImSession) -> Result<(), IpcError> {
    session.disconnect().await;
    Ok(())
}

/// send_text：发送文本消息（MS ack 双 BE64 -> IPC string）。
pub async fn send_text(
    session: &ImSession,
    args: SendTextArgs,
) -> Result<SendTextReply, IpcError> {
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
