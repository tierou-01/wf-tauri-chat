// WF-CUSTOM: 推送分发（MN/MGS/GMN 双单飞拉取、MS 直投、ROFL 被踢） [M1-C1]
// 协议事实（只读核对 im-server MessagesPublisher 与 wf-cli-chat/lib/wfc.mjs）：
//   - MN(NotifyMessage) -> 触发 MP 增量拉取；并发 notify 合并为单飞（pullAgain 续拉）；
//   - MGS/GMN -> PullType::Group；MN.type=2 亦为 Group；
//   - MS 直投明文 protobuf Message（透传消息 messageId=0，不去重错杀）；
//   - ROFL -> ConnState::Kicked + Kicked 事件 + 主动断开。
// WF-CUSTOM: L2 改造——Normal/Group 两个独立单飞槽（各自 pull_again/notify/pending_type），
// 消除混型覆盖：并发 MN(type=0)+MN(type=2) 时两类各自单飞、互不串扰 [M2-T17]
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;

use futures::future::FutureExt;
use tokio::sync::{mpsc, Notify};

use crate::im::error::ImError;
use crate::im::pull::PullType;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::mqtt::client::ClientEvent;
use crate::pb::msgs::{Message, NotifyMessage};

/// MN topic（服务端通知有新消息）
pub const NOTIFY_TOPIC: &str = "MN";
/// MS topic（服务端直投透传消息）
pub const DIRECT_TOPIC: &str = "MS";
/// MGS topic（群组通知）
pub const GROUP_NOTIFY_TOPIC: &str = "MGS";
/// GMN topic（群组通知，兼容别名）
pub const GROUP_NOTIFY_ALIAS_TOPIC: &str = "GMN";
/// ROFL topic（被踢下线）
pub const KICKED_TOPIC: &str = "ROFL";

/// 单次 notify 触发的最大续拉轮数（防服务端 head 异常导致拉取风暴）
pub const MAX_PULL_ROUNDS: u32 = 64;

/// 推送分发事件（上层 IPC/headless 消费）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushEvent {
    /// 收到一条消息（已按 message_id 去重）
    Message(Message),
    /// ROFL 被踢下线（payload 为服务端原因串）
    Kicked(String),
    /// 连接状态迁移
    State(ConnState),
    /// 拉取失败（网络/协议/服务端错误）
    PullFailed(ImError),
}

/// 单飞拉取槽：Normal/Group 各自独立（pull_again + notify + pending_type）。
///
/// WF-CUSTOM: 槽内 pending_type 只承载本槽类型（Normal 槽可为 Normal/ChatRoom，Group 槽固定
/// Group），避免单一 AtomicU8 被混型 notify 覆盖 [M2-T17]
struct PullSlot {
    pending_type: AtomicU8,
    pull_again: AtomicBool,
    notify: Notify,
}

impl PullSlot {
    /// 以槽默认拉取类型构造。
    fn new(default_type: PullType) -> Self {
        Self {
            pending_type: AtomicU8::new(default_type.as_u8()),
            pull_again: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// 记录本槽待拉取类型（MN type=1 ChatRoom 落在 Normal 槽）。
    fn set_type(&self, pull_type: PullType) {
        self.pending_type.store(pull_type.as_u8(), Ordering::SeqCst);
    }

    /// 当前待拉取类型。
    fn pull_type(&self) -> PullType {
        PullType::from_u8(self.pending_type.load(Ordering::SeqCst))
    }

    /// 请求一次拉取：单飞标志 + Notify 合并并发 notify。
    ///
    /// WF-CUSTOM: 仅在「此前没有待处理 notify」时唤醒 worker；拉取在途期间到达的 notify
    /// 只置 pull_again，由当前拉取完成后的续拉消化，避免额外多拉一次 [M1-C1]
    fn request(&self) {
        if !self.pull_again.swap(true, Ordering::SeqCst) {
            self.notify.notify_one();
        }
    }
}

/// 推送分发器：消费 MQTT 事件流，双槽单飞拉取并上报消息/状态。
pub struct PushDispatcher {
    session: Arc<ImSession>,
    events: mpsc::UnboundedReceiver<ClientEvent>,
    out_tx: mpsc::UnboundedSender<PushEvent>,
    normal: Arc<PullSlot>,
    group: Arc<PullSlot>,
    shutdown: Arc<AtomicBool>,
}

impl PushDispatcher {
    /// 构造分发器；返回 (dispatcher, 事件接收端)。
    pub fn new(
        session: Arc<ImSession>,
        events: mpsc::UnboundedReceiver<ClientEvent>,
    ) -> (Self, mpsc::UnboundedReceiver<PushEvent>) {
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let dispatcher = Self {
            session,
            events,
            out_tx,
            normal: Arc::new(PullSlot::new(PullType::Normal)),
            group: Arc::new(PullSlot::new(PullType::Group)),
            shutdown: Arc::new(AtomicBool::new(false)),
        };
        (dispatcher, out_rx)
    }

    /// 运行分发循环（消费 MQTT 事件；ROFL 时断开并退出）。
    pub async fn run(mut self) {
        let normal_worker = tokio::spawn(pull_worker(
            Arc::clone(&self.session),
            self.out_tx.clone(),
            Arc::clone(&self.normal),
            Arc::clone(&self.shutdown),
        ));
        let group_worker = tokio::spawn(pull_worker(
            Arc::clone(&self.session),
            self.out_tx.clone(),
            Arc::clone(&self.group),
            Arc::clone(&self.shutdown),
        ));
        loop {
            let event = match self.events.recv().await {
                Some(event) => event,
                None => break,
            };
            match event {
                ClientEvent::Publish { topic, payload } => {
                    if !self.handle_push(&topic, payload.as_ref()).await {
                        break;
                    }
                }
                ClientEvent::Connected(_) => {
                    self.session.set_conn(ConnState::Connected);
                    let _ = self.out_tx.send(PushEvent::State(ConnState::Connected));
                }
                ClientEvent::Disconnected => {
                    self.session.set_conn(ConnState::Disconnected);
                    let _ = self.out_tx.send(PushEvent::State(ConnState::Disconnected));
                }
                ClientEvent::Reconnecting { attempt, .. } => {
                    self.session
                        .set_conn(ConnState::Reconnecting { attempt });
                    let _ = self
                        .out_tx
                        .send(PushEvent::State(ConnState::Reconnecting { attempt }));
                }
                ClientEvent::PingResp => {}
            }
        }
        self.shutdown.store(true, Ordering::SeqCst);
        self.normal.notify.notify_one();
        self.group.notify.notify_one();
        normal_worker.abort();
        group_worker.abort();
    }

    /// 处理一条服务端直投 PUBLISH；返回 false 表示分发器应退出（ROFL）。
    async fn handle_push(&self, topic: &str, payload: &[u8]) -> bool {
        match topic {
            NOTIFY_TOPIC => {
                if let Ok(notify) = NotifyMessage::decode(payload) {
                    // WF-CUSTOM: NotifyMessage.type 对齐 PullType（0 Normal / 1 ChatRoom / 2 Group）；
                    // type=2 落 Group 槽，其余落 Normal 槽（双槽互不覆盖） [M2-T17]
                    let pull_type = PullType::from_i32(notify.r#type);
                    let slot = if pull_type == PullType::Group {
                        &self.group
                    } else {
                        &self.normal
                    };
                    slot.set_type(pull_type);
                    slot.request();
                }
            }
            GROUP_NOTIFY_TOPIC | GROUP_NOTIFY_ALIAS_TOPIC => {
                self.group.set_type(PullType::Group);
                self.group.request();
            }
            DIRECT_TOPIC => {
                if let Ok(message) = Message::decode(payload) {
                    self.emit_message(message);
                }
            }
            KICKED_TOPIC => {
                let reason = String::from_utf8_lossy(payload).into_owned();
                self.session.set_conn(ConnState::Kicked);
                let _ = self.out_tx.send(PushEvent::Kicked(reason));
                self.session.disconnect().await;
                // WF-CUSTOM: disconnect() 会把状态置 Disconnected；ROFL 语义要求保持 Kicked [M1-C1]
                self.session.set_conn(ConnState::Kicked);
                return false;
            }
            _ => {}
        }
        true
    }

    /// 上报消息（message_id=0 不去重；正常 id 经 SeenLru 去重）。
    ///
    /// WF-CUSTOM: M2-T12 起 SeenLru 降级为事件快速路径，入库幂等权威在 DB UNIQUE；
    /// 本层语义不变（仍按 message_id 过滤重复事件），engine 负责最终入库判定 [M2-T12]
    fn emit_message(&self, message: Message) {
        if message.message_id != 0 && !self.session.seen_insert(message.message_id) {
            return;
        }
        let _ = self.out_tx.send(PushEvent::Message(message));
    }
}

/// 单飞拉取 worker：Notify 合并并发 notify；响应 current<head 或期间有新 notify 时续拉。
async fn pull_worker(
    session: Arc<ImSession>,
    out_tx: mpsc::UnboundedSender<PushEvent>,
    slot: Arc<PullSlot>,
    shutdown: Arc<AtomicBool>,
) {
    loop {
        slot.notify.notified().await;
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        // WF-CUSTOM: 唤醒后先消费本批 pullAgain，避免初始 notify 的残留标志被首轮拉取
        // 当作续拉条件（消除 O3 双 MP） [M1-C1]
        slot.pull_again.store(false, Ordering::SeqCst);
        let mut rounds = 0u32;
        loop {
            let pull_type = slot.pull_type();
            let result = match session.pull_messages(pull_type).await {
                Ok(result) => result,
                Err(err) => {
                    let _ = out_tx.send(PushEvent::PullFailed(err));
                    break;
                }
            };
            for message in result.messages {
                if message.message_id != 0 && !session.seen_insert(message.message_id) {
                    continue;
                }
                let _ = out_tx.send(PushEvent::Message(message));
            }
            rounds += 1;
            let again = slot.pull_again.swap(false, Ordering::SeqCst);
            if shutdown.load(Ordering::SeqCst) {
                return;
            }
            // WF-CUSTOM: pullAgain 语义——期间有新 notify 或响应 current<head 时续拉；
            // MAX_PULL_ROUNDS 防拉取风暴 [M1-C1]
            if rounds < MAX_PULL_ROUNDS && (again || result.current < result.head) {
                // WF-CUSTOM: `again` 已消费该 notify 的 pullAgain 标志，其 notify_one 留下的
                // permit 是冗余的；排空它，避免外层多拉一轮（并发 notify 合并 ≤2 MP） [M1-C1]
                let _ = slot.notify.notified().now_or_never();
                continue;
            }
            // WF-CUSTOM: 64 轮上限 break 时若期间有新 notify，重新置位交由兜底唤醒 [M1-C1]
            if again {
                slot.pull_again.store(true, Ordering::SeqCst);
            }
            break;
        }
        // WF-CUSTOM: 内层循环退出兜底（含 64 轮上限 break 与失败 break 路径）：若期间
        // 有新 notify 未被续拉消化，重新唤醒 worker；失败路径无新 notify 时 swap 返回
        // false，不会形成重试风暴 [M1-C1]
        let _ = slot.notify.notified().now_or_never();
        if slot.pull_again.swap(false, Ordering::SeqCst) {
            slot.notify.notify_one();
        }
    }
}
