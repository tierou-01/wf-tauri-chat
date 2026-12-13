// WF-CUSTOM: IPC DTO serde 快照（64 位 id/seq 一律 string，JS Number 精度安全） [M1-C2]
// 冻结 §3 ipc::events 五事件负载：conn/state、msg/received、msg/sent、msg/failed、log/error。
// 本模块只做数据形状转换，不含业务逻辑；u64 -> 十进制字符串是唯一跨 IPC 的 64 位表示。
use serde::{Deserialize, Serialize};

use crate::im::send::Sent;
use crate::im::state::ConnState;
use crate::pb::msgs::Message;

/// 64 位 id/seq 转十进制字符串（JS Number 精度安全）。
pub fn u64_to_string(value: u64) -> String {
    value.to_string()
}

/// 十进制字符串转回 u64（IPC 入参用；非法值返回 None，不 panic）。
pub fn string_to_u64(value: &str) -> Option<u64> {
    value.parse::<u64>().ok()
}

/// 连接状态 DTO（conn/state 事件负载；reconnecting 时带 attempt）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConnStateDto {
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
}

impl ConnStateDto {
    /// 由内部 ConnState 转 IPC 形状（state 为小写英文，attempt 仅 reconnecting 时出现）。
    pub fn from_conn_state(conn: ConnState) -> Self {
        match conn {
            ConnState::Disconnected => Self {
                state: "disconnected".to_string(),
                attempt: None,
            },
            ConnState::Connecting => Self {
                state: "connecting".to_string(),
                attempt: None,
            },
            ConnState::Connected => Self {
                state: "connected".to_string(),
                attempt: None,
            },
            ConnState::Reconnecting { attempt } => Self {
                state: "reconnecting".to_string(),
                attempt: Some(attempt),
            },
            ConnState::Kicked => Self {
                state: "kicked".to_string(),
                attempt: None,
            },
            ConnState::Unauthenticated => Self {
                state: "unauthenticated".to_string(),
                attempt: None,
            },
        }
    }
}

/// 会话 DTO（Conversation{type,target,line}）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConversationDto {
    pub conv_type: i32,
    pub target: String,
    pub line: i32,
}

/// 消息内容 DTO（只暴露 UI 需要的字段；data/media 等 M2 再补）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageContentDto {
    pub content_type: i32,
    pub searchable_content: String,
    pub push_content: String,
    pub persist_flag: i32,
}

/// msg/received 事件负载（message_id/server_timestamp 为 string）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MsgReceivedDto {
    pub message_id: String,
    pub conversation: ConversationDto,
    pub from_user: String,
    pub content: MessageContentDto,
    pub server_timestamp: String,
    pub to_user: String,
    pub to: Vec<String>,
}

impl From<Message> for MsgReceivedDto {
    fn from(message: Message) -> Self {
        Self {
            message_id: u64_to_string(message.message_id),
            conversation: ConversationDto {
                conv_type: message.conversation.r#type,
                target: message.conversation.target,
                line: message.conversation.line,
            },
            from_user: message.from_user,
            content: MessageContentDto {
                content_type: message.content.r#type,
                searchable_content: message.content.searchable_content,
                push_content: message.content.push_content,
                persist_flag: message.content.persist_flag,
            },
            server_timestamp: message.server_timestamp.to_string(),
            to_user: message.to_user,
            to: message.to,
        }
    }
}

/// msg/sent 事件负载（message_id/timestamp 为 string）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MsgSentDto {
    pub message_id: String,
    pub timestamp: String,
}

impl From<Sent> for MsgSentDto {
    fn from(sent: Sent) -> Self {
        Self {
            message_id: u64_to_string(sent.message_id),
            timestamp: sent.server_timestamp.to_string(),
        }
    }
}

/// msg/failed 事件负载（message_id/code 可选；reason 为脱敏文案）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MsgFailedDto {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<u8>,
}

/// log/error 事件负载（level/message；message 不含 token/secret/password）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LogErrorDto {
    pub level: String,
    pub message: String,
}

impl LogErrorDto {
    /// 构造 error 级日志负载（调用方负责保证 message 已脱敏）。
    pub fn error(message: impl Into<String>) -> Self {
        Self {
            level: "error".to_string(),
            message: message.into(),
        }
    }
}
