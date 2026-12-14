// WF-CUSTOM: IM 会话编排（登录 -> CONNECT -> topic 请求-响应配对） [M1-B2]
// 协议事实（只读核对 im-server 与 wf-cli-chat/lib/wfc.mjs）：
//   - 业务请求：PUBLISH(topic, AESEncrypt(proto, secret), QoS1)，响应在 PUBACK 尾包；
//   - PUBACK 尾包 = [errorCode 1B][AES(data, secret)]，仅 GETTOKEN 用内置默认 key；
//   - CONNACK 尾包 = ConnectAckPayload（protobuf，全 optional）。
// Batch C（pull_messages/send_text/push）在 pull.rs/send.rs/push.rs 以 impl 扩展。
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::sync::Mutex as AsyncMutex;

use crate::config::Config;
use crate::crypto::aes;
use crate::im::auth::{build_connect_password, login_pwd, LoginResult};
use crate::im::clock::{Clock, SystemClock};
use crate::im::error::{AuthError, ImError};
use crate::im::pull::{SeenLru, SEEN_LRU_CAPACITY};
use crate::im::state::{ConnState, SessionState};
use crate::mqtt::client::{ClientEvent, ConnectOpts, MqttClient};
use crate::mqtt::packet::ConnAck;
use crate::pb::msgs::ConnectAckPayload;
use crate::store::cred::Cred;
use crate::store::db::Db;
use crate::store::error::StoreError;

/// GETTOKEN topic：响应体用内置默认 key 解密（user_key 传空串）
pub const GETTOKEN_TOPIC: &str = "GETTOKEN";

/// IM 会话：持有 MQTT 客户端、session secret、CONNACK 尾包与内存态。
///
/// WF-CUSTOM: M1-C1 起 client 包在 tokio Mutex 中，使 ImSession 可被 Arc 共享：
/// push 分发、pull、send 可并发调用；disconnect/take_events 也经同一把锁串行化。
pub struct ImSession {
    client: AsyncMutex<MqttClient>,
    secret: String,
    conn_ack: ConnAck,
    connect_ack_payload: ConnectAckPayload,
    login: LoginResult,
    state: StdMutex<SessionState>,
    seen: StdMutex<SeenLru>,
    /// WF-CUSTOM: M2-T11 可选存储句柄（read_head 落库；未接线时保持 M1 纯内存语义） [M2-T11]
    store: StdMutex<Option<Arc<Db>>>,
    /// WF-CUSTOM: FIND-1 时钟注入（AES hour/超时判定可注入；生产 SystemClock，测试 FixedClock） [M2-T17]
    clock: Arc<dyn Clock>,
    /// WF-CUSTOM: F-05 分发器启动标记（PushDispatcher::new 置位；restore_read_head 的 debug_assert 依据） [2026-12]
    pull_worker_active: AtomicBool,
}

impl ImSession {
    /// 连接编排：/login_pwd -> 解 IM token -> CONNECT -> CONNACK 尾包解码。
    pub async fn connect(cfg: &Config, cred: &Cred) -> Result<Self, ImError> {
        let login = login_pwd(cfg, cred).await?;
        let password = build_connect_password(&login.im_token);
        let opts = ConnectOpts::new(
            cfg.im_host.clone(),
            cfg.im_port,
            cred.client_id.clone(),
            login.user_id.clone(),
            password,
        );
        let mut client = MqttClient::new();
        let conn_ack = client.connect(opts).await?;
        let connect_ack_payload = if conn_ack.payload.is_empty() {
            ConnectAckPayload::default()
        } else {
            ConnectAckPayload::decode(&conn_ack.payload)
                .map_err(|e| ImError::Protocol(format!("CONNACK 尾包解码失败: {e}")))?
        };
        let state = SessionState {
            read_head: connect_ack_payload.msg_head,
            server_time: connect_ack_payload.server_time,
            node_addr: connect_ack_payload.node_addr.clone(),
            node_port: connect_ack_payload.node_port.max(0) as u16,
            conn: ConnState::Connected,
        };
        Ok(Self {
            client: AsyncMutex::new(client),
            secret: login.im_token.secret.clone(),
            conn_ack,
            connect_ack_payload,
            login,
            state: StdMutex::new(state),
            seen: StdMutex::new(SeenLru::new(SEEN_LRU_CAPACITY)),
            store: StdMutex::new(None),
            clock: Arc::new(SystemClock),
            pull_worker_active: AtomicBool::new(false),
        })
    }

    /// 已建连会话的构造入口（测试/上层复用；不触发登录）。
    pub fn new(
        client: MqttClient,
        secret: String,
        conn_ack: ConnAck,
        connect_ack_payload: ConnectAckPayload,
        login: LoginResult,
    ) -> Self {
        let state = SessionState {
            read_head: connect_ack_payload.msg_head,
            server_time: connect_ack_payload.server_time,
            node_addr: connect_ack_payload.node_addr.clone(),
            node_port: connect_ack_payload.node_port.max(0) as u16,
            conn: ConnState::Connected,
        };
        Self {
            client: AsyncMutex::new(client),
            secret,
            conn_ack,
            connect_ack_payload,
            login,
            state: StdMutex::new(state),
            seen: StdMutex::new(SeenLru::new(SEEN_LRU_CAPACITY)),
            store: StdMutex::new(None),
            clock: Arc::new(SystemClock),
            pull_worker_active: AtomicBool::new(false),
        }
    }

    /// 业务请求：PUBLISH(topic, AESEncrypt(data, secret), QoS1) -> PUBACK 尾包配对。
    /// 返回 Ok(None) 表示 code=0 且无响应体；非 0 code 映射 Server(u8)。
    pub async fn request(&self, topic: &str, data: &[u8]) -> Result<Option<Bytes>, ImError> {
        let now_hour = self.clock.now_hour();
        let payload = aes::encrypt(data, &self.secret, now_hour);
        // WF-CUSTOM: S3 锁收窄——持锁只写帧，PUBACK 等待移出会话锁；并发请求不串行、无死锁 [M2-T17]
        let ticket = {
            let client = self.client.lock().await;
            client.publish_begin(topic, &payload, 1).await?
        };
        let resp = ticket.wait().await?;
        if resp.is_empty() {
            return Ok(None);
        }
        let code = resp[0];
        if code != 0 {
            return Err(ImError::Server(code));
        }
        if resp.len() == 1 {
            return Ok(None);
        }
        // 只有 GETTOKEN 用根密钥；其它一律 session secret
        let key = if topic == GETTOKEN_TOPIC {
            ""
        } else {
            self.secret.as_str()
        };
        let plain = aes::decrypt(&resp[1..], key, self.clock.now_hour(), true)
            .ok_or(ImError::Auth(AuthError::TokenExpired))?;
        Ok(Some(Bytes::from(plain)))
    }

    /// WF-CUSTOM: FIND-1 注入时钟（测试用 FixedClock；生产默认 SystemClock） [M2-T17]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// 当前注入时钟（engine/send 的 local_ts 与 TTL 判定共用）。
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// 当前 Pending 表项数（S3 专项用例断言「pending 不泄漏」）。
    pub async fn pending_count(&self) -> usize {
        let client = self.client.lock().await;
        client.pending_count()
    }

    /// WF-CUSTOM: 取出 MQTT 事件流（push 分发专用）。取走后 client 内接收端置 None，
    /// 通道关闭、read_loop 的 send 变为 no-op，不再积压事件；二次取走返回已关闭哑接收端 [M1-C1]
    pub async fn take_events(&self) -> mpsc::UnboundedReceiver<ClientEvent> {
        let mut client = self.client.lock().await;
        match client.take_events() {
            Some(rx) => rx,
            None => {
                let (_, dummy) = mpsc::unbounded_channel();
                dummy
            }
        }
    }

    /// 主动断开（ROFL/上层 disconnect 共用）。
    pub async fn disconnect(&self) {
        let mut client = self.client.lock().await;
        client.disconnect().await;
        self.set_conn(ConnState::Disconnected);
    }

    /// 当前是否已连接（诊断/测试断言）。
    pub async fn is_connected(&self) -> bool {
        let client = self.client.lock().await;
        client.is_connected()
    }

    /// 会话内存态快照（read_head/server_time/node/conn）。
    pub fn state(&self) -> SessionState {
        match self.state.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// 设置连接状态（带迁移白名单校验）。
    ///
    /// WF-CUSTOM: M1 状态机收口——非法迁移拒绝并保持原状态（返回 false），合法迁移表
    /// 由实际调用点推导：push.rs 事件驱动（Connected/Disconnected/Reconnecting/Kicked）、
    /// disconnect()（任意态 -> Disconnected）、connect 路径（Disconnected -> Connecting ->
    /// Connected，失败 -> Disconnected/Reconnecting/Unauthenticated）。同态重设（幂等）
    /// 一律接受，供 ROFL 后 Kicked 复置与重复 Connected 事件使用 [M1-C2]
    pub fn set_conn(&self, conn: ConnState) -> bool {
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if !is_legal_transition(guard.conn, conn) {
            return false;
        }
        guard.conn = conn;
        true
    }

    /// 当前 read_head（消息游标）。
    pub fn read_head(&self) -> u64 {
        match self.state.lock() {
            Ok(guard) => guard.read_head,
            Err(poisoned) => poisoned.into_inner().read_head,
        }
    }

    /// WF-CUSTOM: M2-T11 接线存储：从 meta.read_head 恢复游标（只前进不回退），并保存句柄 [M2-T11]
    pub async fn attach_store(&self, db: Arc<Db>) -> Result<(), StoreError> {
        let stored = db.read_head().await?;
        {
            let mut guard = match self.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            if stored > guard.read_head {
                guard.read_head = stored;
            }
        }
        let mut guard = match self.store.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = Some(db);
        Ok(())
    }

    /// WF-CUSTOM: T18 headless ingest 离线补齐——把游标恢复到库值（仅 stored>0）。
    /// CONNACK msg_head 是「最新消息 id」，直接用它会让离线消息被跳过；重启后应以库值
    /// （上次已拉取位置）为起点。仅 headless ingest 显式调用，M1 重连路径仍走 attach_store
    /// 的「只前进不回退」语义 [M2-T18]
    ///
    /// WF-CUSTOM: F-05 强约束——**禁止 pull worker / 分发器运行中调用**。分发器运行期
    /// pull worker 会并发 advance_read_head，本方法直接改写游标会与拉取推进竞争（游标回退/
    /// 跳拉）；本方法只允许在「未启动分发器」的启动期（headless ingest）调用。debug 构建
    /// 由 debug_assert 拦截，release 构建由调用方契约保证 [2026-12]
    pub fn restore_read_head(&self, stored: u64) {
        debug_assert!(
            !self.pull_worker_active.load(Ordering::SeqCst),
            "restore_read_head 禁止在 pull worker 运行中调用（F-05）"
        );
        if stored == 0 {
            return;
        }
        let mut guard = match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.read_head = stored;
    }

    /// WF-CUSTOM: F-05 分发器启动标记（PushDispatcher::new 调用；restore_read_head 的
    /// debug_assert 依据）。置位后本会话进入「pull worker 运行期」，禁止再恢复游标 [2026-12]
    pub(crate) fn mark_pull_worker_active(&self) {
        self.pull_worker_active.store(true, Ordering::SeqCst);
    }

    /// WF-CUSTOM: M2-T11 把当前 read_head 写回 meta（pull 推进后调用；未接线时 no-op） [M2-T11]
    pub async fn persist_read_head(&self) -> Result<(), StoreError> {
        let db = {
            let guard = match self.store.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.clone()
        };
        if let Some(db) = db {
            // WF-CUSTOM: 落库只前进——读旧值取 max 再写，防后台 best-effort 写与显式 persist
            // 双写序导致库值回退 [M2-T11]
            let stored = db.read_head().await?;
            let head = self.read_head().max(stored);
            db.set_read_head(head).await?;
        }
        Ok(())
    }

    /// WF-CUSTOM: read_head 推进保护——只有 current > read_head 才前进，防回退 [M1-C1]
    /// M2-T11：推进后 best-effort 落库（pull 路径另有显式 persist_read_head 保证确定性）。
    pub fn advance_read_head(&self, current: u64) {
        let (advanced, head) = {
            let mut guard = match self.state.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            let advanced = current > guard.read_head;
            if advanced {
                guard.read_head = current;
            }
            (advanced, guard.read_head)
        };
        if !advanced {
            return;
        }
        let db = {
            let guard = match self.store.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.clone()
        };
        if let Some(db) = db {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    // WF-CUSTOM: 后台写同样只前进（读旧值取 max），与显式 persist 双写序收敛 [M2-T11]
                    if let Ok(stored) = db.read_head().await {
                        let head = head.max(stored);
                        let _ = db.set_read_head(head).await;
                    }
                });
            }
        }
    }

    /// WF-CUSTOM: SeenLru 去重入口（message_id=0 不写入、不去重错杀） [M1-C1]
    pub fn seen_insert(&self, message_id: u64) -> bool {
        let mut guard = match self.seen.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.insert(message_id)
    }

    pub fn conn_ack(&self) -> &ConnAck {
        &self.conn_ack
    }

    pub fn connect_ack_payload(&self) -> &ConnectAckPayload {
        &self.connect_ack_payload
    }

    pub fn login_result(&self) -> &LoginResult {
        &self.login
    }
}

/// WF-CUSTOM: 连接状态迁移白名单（由实际调用点推导，非凭空造表） [M1-C2]
///
/// 合法迁移来源：
/// - connect 路径：Disconnected -> Connecting -> Connected；失败 -> Disconnected /
///   Reconnecting / Unauthenticated（鉴权失败）；
/// - 重连路径（mqtt/client.rs reconnect_loop）：Disconnected -> Reconnecting ->
///   Connected（Connected -> Reconnecting 亦保留），重试时
///   Reconnecting{attempt} -> Reconnecting{attempt+1}；
/// - 断开路径（session.disconnect()，任意态）：Connected / Reconnecting / Kicked /
///   Unauthenticated -> Disconnected；
/// - ROFL（push.rs）：Connected -> Kicked；ROFL 路径内 disconnect() 后复置 Kicked，
///   即 Disconnected -> Kicked；
/// - 同态重设（幂等）：任意 state -> 同一 state（重复 Connected 事件、Kicked 复置）。
///
/// 未列入的迁移（如 Kicked -> Connected、Disconnected -> Connected 直跳）一律拒绝，
/// 保持原状态不变——M1 语义：状态只能沿真实代码路径演进，不得被外部直接改写。
fn is_legal_transition(from: ConnState, to: ConnState) -> bool {
    if from == to {
        return true;
    }
    match (from, to) {
        // connect 路径
        (ConnState::Disconnected, ConnState::Connecting)
        | (ConnState::Disconnected, ConnState::Unauthenticated)
        | (ConnState::Connecting, ConnState::Connected)
        | (ConnState::Connecting, ConnState::Disconnected)
        | (ConnState::Connecting, ConnState::Reconnecting { .. })
        | (ConnState::Connecting, ConnState::Unauthenticated)
        // 重连路径（attempt 递增）：断开事件后进入退避，重连成功回 Connected
        | (ConnState::Disconnected, ConnState::Reconnecting { .. })
        | (ConnState::Connected, ConnState::Reconnecting { .. })
        | (ConnState::Reconnecting { .. }, ConnState::Connected)
        | (ConnState::Reconnecting { .. }, ConnState::Reconnecting { .. })
        // 断开路径（disconnect() 任意态）
        | (ConnState::Connected, ConnState::Disconnected)
        | (ConnState::Reconnecting { .. }, ConnState::Disconnected)
        | (ConnState::Kicked, ConnState::Disconnected)
        | (ConnState::Unauthenticated, ConnState::Disconnected)
        // ROFL 路径
        | (ConnState::Connected, ConnState::Kicked)
        | (ConnState::Disconnected, ConnState::Kicked) => true,
        _ => false,
    }
}
