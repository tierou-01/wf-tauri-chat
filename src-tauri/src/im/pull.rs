// WF-CUSTOM: MP 增量拉取（PullMessageRequest/PullMessageResult + read_head 推进保护 + SeenLru） [M1-C1]
// 协议事实（只读核对 im-server PullMessageHandler/MemoryMessagesStore 与 wf-cli-chat/lib/wfc.mjs）：
//   - 请求 topic=MP，体为 PullMessageRequest{id=read_head, type, delay}（id/type 为 proto2 required）；
//   - 响应体为 PullMessageResult{message(repeated), current, head}（current/head required）；
//   - 拉取后仅当 current > read_head 才推进游标，防服务端回退导致游标倒退；
//   - 去重按 message_id（5000 条 LRU，溢出清理最旧）；message_id=0 不写入（直投透传消息）。
use std::collections::{HashSet, VecDeque};

use crate::im::error::ImError;
use crate::im::session::ImSession;
use crate::pb::msgs::{PullMessageRequest, PullMessageResult};

/// MP topic（拉取增量消息）
pub const PULL_TOPIC: &str = "MP";

/// SeenLru 容量（计划 §4：5000 条按 message_id 去重）
pub const SEEN_LRU_CAPACITY: usize = 5000;

/// 拉取类型（对齐 im-server ProtoConstants.PullType）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PullType {
    /// 普通会话（私聊/群聊增量）
    #[default]
    Normal,
    /// 聊天室
    ChatRoom,
    /// 群组（MGS/GMN 或 NotifyMessage.type=2）
    Group,
}

impl PullType {
    /// 转 im-server 的 int 值（Pull_Normal=0 / Pull_ChatRoom=1 / Pull_Group=2）
    pub fn as_i32(self) -> i32 {
        match self {
            PullType::Normal => 0,
            PullType::ChatRoom => 1,
            PullType::Group => 2,
        }
    }

    /// 从 im-server int 值转回（未知值按 Normal 兜底）
    pub fn from_i32(value: i32) -> Self {
        match value {
            1 => PullType::ChatRoom,
            2 => PullType::Group,
            _ => PullType::Normal,
        }
    }

    /// 转 u8（push 分发的 pending_type 原子量用）
    pub fn as_u8(self) -> u8 {
        self.as_i32() as u8
    }

    /// 从 u8 转回（未知值按 Normal 兜底）
    pub fn from_u8(value: u8) -> Self {
        Self::from_i32(value as i32)
    }
}

/// 按 message_id 去重的 LRU（容量固定，溢出清理最旧）。
///
/// WF-CUSTOM: message_id=0 视为「无 id」（透传直投消息），insert 返回 true 但不写入集合，
/// 避免所有 0 值消息被误判为重复 [M1-C1]
#[derive(Debug)]
pub struct SeenLru {
    capacity: usize,
    set: HashSet<u64>,
    order: VecDeque<u64>,
}

impl SeenLru {
    /// 以给定容量构造（容量 0 时等价于不去重）。
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            set: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// 插入 message_id：首次出现返回 true；重复返回 false；0 永远返回 true 且不写入。
    pub fn insert(&mut self, message_id: u64) -> bool {
        if message_id == 0 {
            return true;
        }
        if self.set.contains(&message_id) {
            return false;
        }
        self.set.insert(message_id);
        self.order.push_back(message_id);
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        true
    }

    /// 当前去重集合大小。
    pub fn len(&self) -> usize {
        self.set.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.set.is_empty()
    }

    /// 容量。
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

impl ImSession {
    /// 拉取增量消息（冻结签名 pull_messages(PullType)）。
    ///
    /// WF-CUSTOM: 请求体 id/type 用 varint_req 强制上线（proto2 required）；响应体解码后
    /// 仅当 current > read_head 才推进游标，防回退 [M1-C1]
    pub async fn pull_messages(
        &self,
        pull_type: PullType,
    ) -> Result<PullMessageResult, ImError> {
        let result = self.pull_messages_raw(pull_type).await?;
        self.advance_read_head(result.current);
        // WF-CUSTOM: M2-T11 read_head 落库（未接线存储时 no-op；失败不阻断拉取） [M2-T11]
        let _ = self.persist_read_head().await;
        Ok(result)
    }

    /// WF-CUSTOM: 只拉取不推进 read_head（T18 headless ingest 生产接线用；D-07：入库失败轮次
    /// 不推进游标，由调用方在 ingest 成功后显式 advance/persist） [M2-T18]
    pub async fn pull_messages_raw(
        &self,
        pull_type: PullType,
    ) -> Result<PullMessageResult, ImError> {
        let read_head = self.read_head();
        let request = PullMessageRequest {
            id: read_head,
            r#type: pull_type.as_i32(),
            delay: 0,
        };
        let buf = request.encode();
        let resp = self.request(PULL_TOPIC, &buf).await?;
        match resp {
            Some(data) => PullMessageResult::decode(&data).map_err(|e| {
                ImError::Protocol(format!("PullMessageResult 解码失败: {e}"))
            }),
            // 服务端 code=0 且无响应体：视为无增量，游标保持
            None => Ok(PullMessageResult {
                messages: Vec::new(),
                current: read_head,
                head: read_head,
            }),
        }
    }
}
