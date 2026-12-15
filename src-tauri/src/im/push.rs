// WF-CUSTOM: 推送分发（MN/MGS/GMN 双单飞拉取、MS 直投、ROFL 被踢） [M1-C1]
// 协议事实（只读核对 im-server MessagesPublisher 与 wf-cli-chat/lib/wfc.mjs）：
//   - MN(NotifyMessage) -> 触发 MP 增量拉取；并发 notify 合并为单飞（pullAgain 续拉）；
//   - MGS/GMN -> PullType::Group；MN.type=2 亦为 Group；
//   - MS 直投明文 protobuf Message（透传消息 messageId=0，不去重错杀）；
//   - ROFL -> ConnState::Kicked + Kicked 事件 + 主动断开。
// WF-CUSTOM: L2 改造——Normal/Group 两个独立单飞槽（各自 pull_again/notify/pending 位图），
// 消除混型覆盖：并发 MN(type=0)+MN(type=2) 时两类各自单飞、互不串扰 [M2-T17]
// WF-CUSTOM: F-03 收口——Normal 槽 pending 改位图（bit0=Normal/bit1=ChatRoom），同批
// MN(type=0)+MN(type=1) 两类各拉一次、互不覆盖 [2026-12]
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use futures::future::FutureExt;
use tokio::sync::{Notify, mpsc};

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
///
/// WF-CUSTOM: 保留大变体不装箱（clippy::large_enum_variant）——Message 是推送主载荷，
/// Box 化会改变契约用例（tests/contract/c1_independent.rs 的 `PushEvent::Message(m)` 解构）
/// 与 docs/proto-spec.md 固化的事件形状，且每条推送消息多一次堆分配；事件为内部类型，
/// 不涉及 wire/序列化语义。 [2026-12]
#[allow(clippy::large_enum_variant)]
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

/// 单飞拉取槽：Normal/Group 各自独立（pending 位图 + pull_again + notify）。
///
/// WF-CUSTOM: F-03 槽内 pending 位图（bit0=Normal / bit1=ChatRoom / bit2=Group）——Normal 槽
/// 同批收到 MN(type=0)+MN(type=1) 时两类各拉一次、互不覆盖（原单值 pending_type 会被后到
/// 的 type 覆盖，丢一类通知） [2026-12]
struct PullSlot {
    pending_bits: AtomicU8,
    pull_again: AtomicBool,
    notify: Notify,
}

impl PullSlot {
    /// 构造空位图槽（待拉取类型由 set_type 置位；未置位时不拉取）。
    fn new(_default_type: PullType) -> Self {
        Self {
            pending_bits: AtomicU8::new(0),
            pull_again: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// 记录本槽待拉取类型（置位对应位；同批多类型共存，互不覆盖）。
    fn set_type(&self, pull_type: PullType) {
        self.pending_bits
            .fetch_or(type_bit(pull_type), Ordering::SeqCst);
    }

    /// 取走当前待拉取位图（swap 0：消费后清空，避免重复拉取）。
    fn take_pending(&self) -> u8 {
        self.pending_bits.swap(0, Ordering::SeqCst)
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

/// PullType -> 位图位（bit0=Normal / bit1=ChatRoom / bit2=Group）。
fn type_bit(pull_type: PullType) -> u8 {
    match pull_type {
        PullType::Normal => 0b001,
        PullType::ChatRoom => 0b010,
        PullType::Group => 0b100,
    }
}

/// 位图 -> 待拉取类型序列（固定 bit0/bit1/bit2 顺序，保证确定性）。
fn bits_to_types(bits: u8) -> Vec<PullType> {
    let mut types = Vec::new();
    if bits & 0b001 != 0 {
        types.push(PullType::Normal);
    }
    if bits & 0b010 != 0 {
        types.push(PullType::ChatRoom);
    }
    if bits & 0b100 != 0 {
        types.push(PullType::Group);
    }
    types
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
        // WF-CUSTOM: F-05 分发器启动标记——restore_read_head 的 debug_assert 依据（运行期禁止
        // 恢复游标，避免与 pull worker 的 advance_read_head 竞争） [2026-12]
        session.mark_pull_worker_active();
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
                    self.session.set_conn(ConnState::Reconnecting { attempt });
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
        // WF-CUSTOM: F-03 本批待拉取类型集合——位图取走后合并进 active；续拉轮次沿用 active，
        // 保证同批 type=0/type=1 各拉一次且不被后续 notify 覆盖 [2026-12]
        let mut active: Vec<PullType> = Vec::new();
        loop {
            let bits = slot.take_pending();
            for pull_type in bits_to_types(bits) {
                if !active.contains(&pull_type) {
                    active.push(pull_type);
                }
            }
            if active.is_empty() {
                break;
            }
            let mut more = false;
            let mut failed = false;
            for pull_type in active.clone() {
                let result = match session.pull_messages(pull_type).await {
                    Ok(result) => result,
                    Err(err) => {
                        let _ = out_tx.send(PushEvent::PullFailed(err));
                        failed = true;
                        break;
                    }
                };
                for message in result.messages {
                    if message.message_id != 0 && !session.seen_insert(message.message_id) {
                        continue;
                    }
                    let _ = out_tx.send(PushEvent::Message(message));
                }
                if result.current < result.head {
                    more = true;
                }
            }
            rounds += 1;
            let again = slot.pull_again.swap(false, Ordering::SeqCst);
            if shutdown.load(Ordering::SeqCst) {
                return;
            }
            if failed {
                break;
            }
            // WF-CUSTOM: pullAgain 语义——期间有新 notify 或响应 current<head 时续拉；
            // MAX_PULL_ROUNDS 防拉取风暴 [M1-C1]
            if rounds < MAX_PULL_ROUNDS && (again || more) {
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
