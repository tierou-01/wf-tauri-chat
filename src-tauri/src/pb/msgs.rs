// WF-CUSTOM: 野火报文结构体（字段号以 WFCMessage.java 为唯一权威） [M1-A2]
// required 清单（WFCMessage.java 的 "// required" 标注，逐字段核对）：
//   Conversation{type=1,target=2,line=3} 3 个 required
//   MessageContent{type=1} 1 个 required
//   Message{conversation=1,from_user=2,content=3} 3 个 required
//   PullMessageRequest{id=1,type=2} 2 个 required
//   PullMessageResult{current=2,head=3} 2 个 required
//   NotifyMessage{type=1,head=2} 2 个 required
//   ConnectAckPayload 全 optional
use crate::pb::PbError;
use crate::pb::wire::{Field, WIRE_BYTES, WIRE_VARINT, Writer, read_fields};

// WF-CUSTOM: first() 增加 wire type 过滤，字段号+wire type 双匹配，避免同号异 wire type 取错值 [F5]
fn first(fields: &[Field], no: u32, wire: u8) -> Option<&Field> {
    fields.iter().find(|f| f.no == no && f.wire == wire)
}

fn varint_of(fields: &[Field], no: u32) -> u64 {
    first(fields, no, WIRE_VARINT)
        .and_then(|f| f.as_varint())
        .unwrap_or(0)
}

fn str_of(fields: &[Field], no: u32) -> String {
    first(fields, no, WIRE_BYTES)
        .and_then(|f| f.as_str())
        .unwrap_or_default()
}

fn subs(fields: &[Field], no: u32) -> Vec<Vec<u8>> {
    fields
        .iter()
        .filter(|f| f.no == no && f.wire == WIRE_BYTES)
        .filter_map(|f| f.as_bytes().map(|b| b.to_vec()))
        .collect()
}

/// Conversation{type=1 required, target=2 required, line=3 required}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Conversation {
    pub r#type: i32,
    pub target: String,
    pub line: i32,
}

impl Conversation {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.varint_req(1, self.r#type as u64);
        w.string_req(2, &self.target);
        w.varint_req(3, self.line as u64);
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            r#type: varint_of(&f, 1) as i32,
            target: str_of(&f, 2),
            line: varint_of(&f, 3) as i32,
        })
    }
}

/// MessageContent{type=1 required, searchable_content=2, push_content=3, content=4,
///   data=5, mediaType=6, remoteMediaUrl=7, persist_flag=8, expire_duration=9,
///   mentioned_type=10, mentioned_target=11(repeated), extra=12, push_data=13}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageContent {
    pub r#type: i32,
    pub searchable_content: String,
    pub push_content: String,
    pub content: String,
    pub data: Option<Vec<u8>>,
    pub media_type: i32,
    pub remote_media_url: String,
    pub persist_flag: i32,
    pub expire_duration: i32,
    pub mentioned_type: i32,
    pub mentioned_targets: Vec<String>,
    pub extra: String,
    pub push_data: Option<String>,
}

impl MessageContent {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.varint_req(1, self.r#type as u64);
        w.string(2, &self.searchable_content);
        w.string(3, &self.push_content);
        w.string(4, &self.content);
        if let Some(d) = &self.data {
            w.bytes(5, d);
        }
        w.varint(6, self.media_type as u64);
        w.string(7, &self.remote_media_url);
        w.varint(8, self.persist_flag as u64);
        w.varint(9, self.expire_duration as u64);
        w.varint(10, self.mentioned_type as u64);
        for t in &self.mentioned_targets {
            w.string(11, t);
        }
        w.string(12, &self.extra);
        if let Some(p) = &self.push_data {
            // WFCMessage.java 标注 push_data 为 optional string，wire type 2 与 bytes 等价；
            // 用 bytes 上线以保留「Some(空串)」与「None」的区别（对齐预言机）。
            w.bytes(13, p.as_bytes());
        }
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            r#type: varint_of(&f, 1) as i32,
            searchable_content: str_of(&f, 2),
            push_content: str_of(&f, 3),
            content: str_of(&f, 4),
            data: first(&f, 5, WIRE_BYTES)
                .and_then(|x| x.as_bytes())
                .map(|b| b.to_vec()),
            media_type: varint_of(&f, 6) as i32,
            remote_media_url: str_of(&f, 7),
            persist_flag: varint_of(&f, 8) as i32,
            expire_duration: varint_of(&f, 9) as i32,
            mentioned_type: varint_of(&f, 10) as i32,
            mentioned_targets: subs(&f, 11)
                .into_iter()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .collect(),
            extra: str_of(&f, 12),
            push_data: first(&f, 13, WIRE_BYTES)
                .and_then(|x| x.as_bytes())
                .map(|b| String::from_utf8_lossy(b).into_owned()),
        })
    }
}

/// Message{conversation=1 required, from_user=2 required, content=3 required,
///   message_id=4, server_timestamp=5, to_user=6, to=7(repeated)}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Message {
    pub conversation: Conversation,
    pub from_user: String,
    pub content: MessageContent,
    pub message_id: u64,
    pub server_timestamp: i64,
    pub to_user: String,
    pub to: Vec<String>,
}

impl Message {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.message(1, self.conversation.to_writer());
        w.string_req(2, &self.from_user);
        w.message(3, self.content.to_writer());
        w.varint(4, self.message_id);
        w.varint(5, self.server_timestamp as u64);
        w.string(6, &self.to_user);
        for t in &self.to {
            w.string(7, t);
        }
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let conversation = match first(&f, 1, WIRE_BYTES).and_then(|x| x.as_bytes()) {
            Some(b) => Conversation::decode(b)?,
            None => Conversation::default(),
        };
        let content = match first(&f, 3, WIRE_BYTES).and_then(|x| x.as_bytes()) {
            Some(b) => MessageContent::decode(b)?,
            None => MessageContent::default(),
        };
        Ok(Self {
            conversation,
            from_user: str_of(&f, 2),
            content,
            message_id: varint_of(&f, 4),
            server_timestamp: varint_of(&f, 5) as i64,
            to_user: str_of(&f, 6),
            to: subs(&f, 7)
                .into_iter()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .collect(),
        })
    }
}

/// PullMessageRequest{id=1 required, type=2 required, delay=3}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullMessageRequest {
    pub id: u64,
    pub r#type: i32,
    pub delay: i64,
}

impl PullMessageRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.varint_req(1, self.id);
        w.varint_req(2, self.r#type as u64);
        w.varint(3, self.delay as u64);
        w.finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            id: varint_of(&f, 1),
            r#type: varint_of(&f, 2) as i32,
            delay: varint_of(&f, 3) as i64,
        })
    }
}

/// PullMessageResult{message=1(repeated), current=2 required, head=3 required}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullMessageResult {
    pub messages: Vec<Message>,
    pub current: u64,
    pub head: u64,
}

impl PullMessageResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        for m in &self.messages {
            w.message(1, m.to_writer());
        }
        w.varint_req(2, self.current);
        w.varint_req(3, self.head);
        w.finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let mut messages = Vec::new();
        for b in subs(&f, 1) {
            messages.push(Message::decode(&b)?);
        }
        Ok(Self {
            messages,
            current: varint_of(&f, 2),
            head: varint_of(&f, 3),
        })
    }
}

/// NotifyMessage{type=1 required, head=2 required, target=3}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NotifyMessage {
    pub r#type: i32,
    pub head: u64,
    pub target: String,
}

impl NotifyMessage {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.varint_req(1, self.r#type as u64);
        w.varint_req(2, self.head);
        w.string(3, &self.target);
        w.finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            r#type: varint_of(&f, 1) as i32,
            head: varint_of(&f, 2),
            target: str_of(&f, 3),
        })
    }
}

/// ConnectAckPayload{msg_head=1, friend_head=2, friend_rq_head=3, setting_head=4,
///   node_addr=5, node_port=6, server_time=7}（全 optional）
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectAckPayload {
    pub msg_head: u64,
    pub friend_head: u64,
    pub friend_rq_head: u64,
    pub setting_head: u64,
    pub node_addr: String,
    pub node_port: i32,
    pub server_time: i64,
}

impl ConnectAckPayload {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.varint(1, self.msg_head);
        w.varint(2, self.friend_head);
        w.varint(3, self.friend_rq_head);
        w.varint(4, self.setting_head);
        w.string(5, &self.node_addr);
        w.varint(6, self.node_port as u64);
        w.varint(7, self.server_time as u64);
        w.finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            msg_head: varint_of(&f, 1),
            friend_head: varint_of(&f, 2),
            friend_rq_head: varint_of(&f, 3),
            setting_head: varint_of(&f, 4),
            node_addr: str_of(&f, 5),
            node_port: varint_of(&f, 6) as i32,
            server_time: varint_of(&f, 7) as i64,
        })
    }
}

/// 供测试/上层复用的字段号常量（与 WFCMessage.java 一一对应）
pub mod field_numbers {
    pub const CONVERSATION_TYPE: u32 = 1;
    pub const CONVERSATION_TARGET: u32 = 2;
    pub const CONVERSATION_LINE: u32 = 3;

    pub const MESSAGE_CONTENT_TYPE: u32 = 1;
    pub const MESSAGE_CONVERSATION: u32 = 1;
    pub const MESSAGE_FROM_USER: u32 = 2;
    pub const MESSAGE_CONTENT: u32 = 3;
    pub const MESSAGE_ID: u32 = 4;
    pub const MESSAGE_SERVER_TIMESTAMP: u32 = 5;
    pub const MESSAGE_TO_USER: u32 = 6;
    pub const MESSAGE_TO: u32 = 7;

    pub const PULL_REQUEST_ID: u32 = 1;
    pub const PULL_REQUEST_TYPE: u32 = 2;
    pub const PULL_REQUEST_DELAY: u32 = 3;

    pub const PULL_RESULT_MESSAGE: u32 = 1;
    pub const PULL_RESULT_CURRENT: u32 = 2;
    pub const PULL_RESULT_HEAD: u32 = 3;

    pub const NOTIFY_TYPE: u32 = 1;
    pub const NOTIFY_HEAD: u32 = 2;
    pub const NOTIFY_TARGET: u32 = 3;

    pub const CONNECT_ACK_MSG_HEAD: u32 = 1;
    pub const CONNECT_ACK_FRIEND_HEAD: u32 = 2;
    pub const CONNECT_ACK_FRIEND_RQ_HEAD: u32 = 3;
    pub const CONNECT_ACK_SETTING_HEAD: u32 = 4;
    pub const CONNECT_ACK_NODE_ADDR: u32 = 5;
    pub const CONNECT_ACK_NODE_PORT: u32 = 6;
    pub const CONNECT_ACK_SERVER_TIME: u32 = 7;
}
