// WF-CUSTOM: 会话领域结构（M2-T12 先建表与类型；填充/排序/未读逻辑 T13 交付） [M2-T12]
// 边界：本模块只定义领域结构体，不直接读消息表；会话摘要列由 T13 的 apply_message 维护。
use std::fmt;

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

/// 会话行（conversations 表映射；T13 填充）。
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
