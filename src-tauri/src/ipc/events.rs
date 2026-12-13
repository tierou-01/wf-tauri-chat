// WF-CUSTOM: IPC 事件名常量与负载类型（冻结 §3 ipc::events 五事件） [M1-C2]
// 事件名是前端订阅的唯一契约；负载类型复用 dto.rs，避免两套形状漂移。
use serde::{Deserialize, Serialize};

use crate::ipc::dto::{
    ConnStateDto, ConversationRowDto, LogErrorDto, MsgFailedDto, MsgReceivedDto, MsgSentDto,
    ProfileUpdatedDto, StoredMessageDto,
};

/// 连接状态迁移事件（connecting/connected/reconnecting/unauthenticated/kicked/disconnected）。
pub const CONN_STATE: &str = "conn/state";
/// 收到一条消息（MS 直投或 MP 拉取）。
pub const MSG_RECEIVED: &str = "msg/received";
/// 本地发送成功（MS ack 双 BE64）。
pub const MSG_SENT: &str = "msg/sent";
/// 本地发送失败（含服务端错误码与脱敏文案）。
pub const MSG_FAILED: &str = "msg/failed";
/// 错误日志（token/secret/password 不得出现）。
pub const LOG_ERROR: &str = "log/error";
/// M2：会话摘要更新（T13）。
pub const CONVERSATION_UPDATED: &str = "conversation/updated";
/// M2：消息已入库（T12/T16；seq 为本地游标）。
pub const MSG_STORED: &str = "msg/stored";
/// M2：资料缓存更新（T15）。
pub const PROFILE_UPDATED: &str = "profile/updated";

/// conn/state 负载类型。
pub type ConnStatePayload = ConnStateDto;
/// msg/received 负载类型。
pub type MsgReceivedPayload = MsgReceivedDto;
/// msg/sent 负载类型。
pub type MsgSentPayload = MsgSentDto;
/// msg/failed 负载类型。
pub type MsgFailedPayload = MsgFailedDto;
/// log/error 负载类型。
pub type LogErrorPayload = LogErrorDto;
/// conversation/updated 负载类型。
pub type ConversationUpdatedPayload = ConversationRowDto;
/// msg/stored 负载类型。
pub type MsgStoredPayload = StoredMessageDto;
/// profile/updated 负载类型。
pub type ProfileUpdatedPayload = ProfileUpdatedDto;

/// IPC 事件（名称 + 负载），供 M2/M3 事件总线序列化。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "event", content = "payload")]
pub enum IpcEvent {
    #[serde(rename = "conn/state")]
    ConnState(ConnStateDto),
    #[serde(rename = "msg/received")]
    MsgReceived(MsgReceivedDto),
    #[serde(rename = "msg/sent")]
    MsgSent(MsgSentDto),
    #[serde(rename = "msg/failed")]
    MsgFailed(MsgFailedDto),
    #[serde(rename = "log/error")]
    LogError(LogErrorDto),
    #[serde(rename = "conversation/updated")]
    ConversationUpdated(ConversationRowDto),
    #[serde(rename = "msg/stored")]
    MsgStored(StoredMessageDto),
    #[serde(rename = "profile/updated")]
    ProfileUpdated(ProfileUpdatedDto),
}

impl IpcEvent {
    /// 事件名（与前端订阅常量一致）。
    pub fn name(&self) -> &'static str {
        match self {
            IpcEvent::ConnState(_) => CONN_STATE,
            IpcEvent::MsgReceived(_) => MSG_RECEIVED,
            IpcEvent::MsgSent(_) => MSG_SENT,
            IpcEvent::MsgFailed(_) => MSG_FAILED,
            IpcEvent::LogError(_) => LOG_ERROR,
            IpcEvent::ConversationUpdated(_) => CONVERSATION_UPDATED,
            IpcEvent::MsgStored(_) => MSG_STORED,
            IpcEvent::ProfileUpdated(_) => PROFILE_UPDATED,
        }
    }

    /// 事件负载 JSON（`{event,payload}` 形状；序列化失败返回 Err，不 panic）。
    pub fn payload_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}
