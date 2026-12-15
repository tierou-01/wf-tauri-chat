// WF-CUSTOM: MQTT 会话状态机（CONNECT/CONNACK 尾包、QoS1 Pending、keepalive、重连退避） [M1-B1]
// 协议事实（只读核对 im-server ProtocolProcessor 与 wf-cli-chat/lib/mqtt.mjs）：
//   - CONNACK body[2..] 是 ConnectAckPayload 尾包，必须原样保留；
//   - PUBACK body[2..] 是野火响应体，QoS1 publish 以 packetId 配对回填；
//   - keepalive/2 发 PINGREQ，连续 2 次无 PINGRESP 判半开并断开重连；
//   - CONNACK 4/5 -> Auth(BadSecret)，其余非 0 码映射 Protocol/Transport。
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};

use crate::im::error::{AuthError, ImError};
use crate::mqtt::MqttError;
use crate::mqtt::packet::{ConnAck, Connect, Packet, PacketIdAllocator, Publish};
use crate::mqtt::transport::{Transport, TransportReader, TransportWriter};

/// 重连退避基数（秒）：1,2,4,8,16,30
pub const RECONNECT_BACKOFF_SECS: [u64; 6] = [1, 2, 4, 8, 16, 30];
/// 退避抖动比例 ±20%
pub const RECONNECT_JITTER_RATIO: f64 = 0.2;
/// 默认 keepalive（秒）
pub const DEFAULT_KEEPALIVE_SECS: u16 = 120;
/// 默认 CONNACK 等待超时（秒）
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// 默认 PUBACK 等待超时（秒）
pub const DEFAULT_PUBLISH_TIMEOUT_SECS: u64 = 10;
/// 默认最大重连次数
pub const DEFAULT_MAX_RECONNECT_ATTEMPTS: u32 = 6;

/// 第 attempt 次重连的退避基数（秒）；超出表长按最后一档 30s。
pub fn reconnect_base_secs(attempt: u32) -> u64 {
    RECONNECT_BACKOFF_SECS[(attempt as usize).min(RECONNECT_BACKOFF_SECS.len() - 1)]
}

/// 第 attempt 次重连的实际等待（基数 ±20% 抖动）。
pub fn reconnect_delay(attempt: u32) -> Duration {
    let base = reconnect_base_secs(attempt) as f64;
    let jitter = rand::random::<f64>() * 2.0 - 1.0; // [-1, 1]
    let secs = base * (1.0 + jitter * RECONNECT_JITTER_RATIO);
    Duration::from_millis((secs * 1000.0).round() as u64)
}

/// CONNECT 参数（password 为 AES 密文字节；Debug 脱敏）
#[derive(Clone)]
pub struct ConnectOpts {
    pub host: String,
    pub port: u16,
    pub client_id: String,
    pub username: String,
    pub password: Vec<u8>,
    pub keepalive: u16,
    pub clean_session: bool,
    pub connect_timeout: Duration,
    pub publish_timeout: Duration,
    pub ping_interval: Duration,
    pub max_reconnect_attempts: u32,
}

impl std::fmt::Debug for ConnectOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectOpts")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &"***")
            .field("keepalive", &self.keepalive)
            .field("clean_session", &self.clean_session)
            .field("connect_timeout", &self.connect_timeout)
            .field("publish_timeout", &self.publish_timeout)
            .field("ping_interval", &self.ping_interval)
            .field("max_reconnect_attempts", &self.max_reconnect_attempts)
            .finish()
    }
}

impl ConnectOpts {
    /// 以默认超时/keepalive 构造；ping_interval 默认 keepalive/2（秒）。
    pub fn new(
        host: String,
        port: u16,
        client_id: String,
        username: String,
        password: Vec<u8>,
    ) -> Self {
        let keepalive = DEFAULT_KEEPALIVE_SECS;
        Self {
            host,
            port,
            client_id,
            username,
            password,
            keepalive,
            clean_session: true,
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            publish_timeout: Duration::from_secs(DEFAULT_PUBLISH_TIMEOUT_SECS),
            ping_interval: Duration::from_millis((keepalive as u64 * 500).max(1000)),
            max_reconnect_attempts: DEFAULT_MAX_RECONNECT_ATTEMPTS,
        }
    }
}

/// 会话层事件（服务端直投 PUBLISH + 连接状态）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientEvent {
    Connected(ConnAck),
    Disconnected,
    Reconnecting { attempt: u32, delay_ms: u64 },
    Publish { topic: String, payload: Bytes },
    PingResp,
}

/// QoS1 发布票据：写帧已完成，PUBACK 等待段不持会话锁（S3 锁收窄）。
pub struct PublishTicket {
    inner: Arc<ClientInner>,
    packet_id: Option<u16>,
    rx: Option<oneshot::Receiver<Bytes>>,
    timeout: Duration,
}

impl PublishTicket {
    /// 等待 PUBACK 尾包（QoS0 返回空 Bytes）；超时清理 Pending 表项。
    pub async fn wait(self) -> Result<Bytes, ImError> {
        let Some(rx) = self.rx else {
            return Ok(Bytes::new());
        };
        match tokio::time::timeout(self.timeout, rx).await {
            Ok(Ok(bytes)) => Ok(bytes),
            Ok(Err(_)) => Err(ImError::Transport("连接已关闭".to_string())),
            Err(_) => {
                if let Some(id) = self.packet_id
                    && let Ok(mut map) = self.inner.pending.lock()
                {
                    map.remove(&id);
                }
                Err(ImError::Timeout)
            }
        }
    }
}

/// 共享会话状态（读循环/keepalive/重连任务共用）
struct ClientInner {
    opts: StdRwLock<Option<ConnectOpts>>,
    writer: AsyncMutex<Option<TransportWriter>>,
    pending: StdMutex<HashMap<u16, oneshot::Sender<Bytes>>>,
    packet_ids: StdMutex<PacketIdAllocator>,
    events_tx: mpsc::UnboundedSender<ClientEvent>,
    connected: AtomicBool,
    shutdown: AtomicBool,
    reconnecting: AtomicBool,
    pingresp_count: AtomicU32,
    read_polls: AtomicU64,
    /// 连接代次：每次 establish 递增，旧 keepalive/读循环据此退出（防重连后双 PING/误清理）
    generation: AtomicU64,
    /// 读循环退出通知（已完成退出的代次，单调递增），connect() 据此等待旧读循环收尾 [B1]
    read_done_tx: watch::Sender<u64>,
    /// shutdown 唤醒信号（计数递增）：唤醒退避睡眠中的 reconnect_loop 与 keepalive [B1/B4]
    shutdown_tx: watch::Sender<u64>,
    close_tx: watch::Sender<bool>,
    /// WF-CUSTOM: PINGRESP 计数按连接代次隔离（值 = (generation, count)），
    /// 旧连接迟到的 PINGRESP 不得掩盖新连接的 miss [R5]
    pingresp_tx: watch::Sender<(u64, u32)>,
}

impl ClientInner {
    /// 读取当前 ConnectOpts 快照（connect 注入后不再变化）。
    fn opts_snapshot(&self) -> Option<ConnectOpts> {
        self.opts.read().ok().and_then(|guard| guard.clone())
    }

    /// 建立 TCP + CONNECT + CONNACK，成功后拉起读循环与 keepalive。
    ///
    /// WF-CUSTOM: 返回 boxed future 而非 async fn，打破 establish -> read_loop ->
    /// reconnect_loop -> establish 的递归 Send 推导环（E0391） [M1-B1]
    fn establish(
        self: &Arc<Self>,
    ) -> Pin<Box<dyn Future<Output = Result<ConnAck, ImError>> + Send + 'static>> {
        let inner = self.clone();
        Box::pin(async move {
            let opts = inner
                .opts_snapshot()
                .ok_or_else(|| ImError::Protocol("未设置 ConnectOpts".to_string()))?;
            let transport = Transport::connect(&opts.host, opts.port, opts.connect_timeout)
                .await
                .map_err(map_mqtt)?;
            let (mut reader, mut writer) = transport.split();
            let connect = Connect {
                client_id: opts.client_id.clone(),
                username: Some(opts.username.clone()),
                password: Some(opts.password.clone()),
                keepalive: opts.keepalive,
                clean_session: opts.clean_session,
                will: None,
            };
            writer
                .write_packet(&Packet::Connect(connect))
                .await
                .map_err(map_mqtt)?;
            let packet = reader
                .read_packet_timeout(opts.connect_timeout)
                .await
                .map_err(map_mqtt)?;
            let ack = match packet {
                Packet::ConnAck(ack) => ack,
                // WF-CUSTOM: 错误文案只含报文类型名，不嵌整包 Debug（防 payload/凭据泄漏） [B3]
                other => {
                    return Err(ImError::Protocol(format!(
                        "CONNACK 期望报文类型不符: {}",
                        other.type_name()
                    )));
                }
            };
            if ack.code != 0 {
                return Err(map_connack_code(ack.code));
            }
            // WF-CUSTOM: 代次先递增再替换写半——旧读循环在写半替换后退出时，守卫已能识别
            // 「新连接已建立」，不得清理新连接状态 [B1]
            let generation = inner.generation.fetch_add(1, Ordering::SeqCst) + 1;
            *inner.writer.lock().await = Some(writer);
            inner.connected.store(true, Ordering::SeqCst);
            // 新连接从「未关闭」状态开始（watch 值复位，避免上一连接的关闭信号误杀新读循环）
            let _ = inner.close_tx.send_replace(false);
            tokio::spawn(read_loop(inner.clone(), reader, generation));
            tokio::spawn(keepalive_loop(inner.clone(), generation));
            Ok(ack)
        })
    }

    /// 等待旧 reconnect_loop 退出（shutdown 已置位并广播唤醒）；有界等待，
    /// 超时后仍由代次守卫兜底，不阻塞显式 connect()。 [B1]
    async fn wait_reconnect_idle(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while self.reconnecting.load(Ordering::SeqCst) {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// 等待代次 <= generation 的旧读循环退出（有界等待；超时由代次守卫兜底）。 [B1]
    async fn wait_read_loop_done(&self, generation: u64) {
        let mut rx = self.read_done_tx.subscribe();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if *rx.borrow() >= generation {
                return;
            }
            match tokio::time::timeout_at(deadline, rx.changed()).await {
                Ok(Ok(())) => continue,
                _ => return,
            }
        }
    }
}

/// CONNACK 返回码映射（4/5 -> BadSecret；7 -> TokenExpired；8 -> BadSecret；其余 Protocol/Transport）
fn map_connack_code(code: u8) -> ImError {
    match code {
        4 | 5 => ImError::Auth(AuthError::BadSecret),
        7 => ImError::Auth(AuthError::TokenExpired),
        8 => ImError::Auth(AuthError::BadSecret),
        1 | 2 | 6 => ImError::Protocol(format!("CONNACK 拒绝码 {code}")),
        3 => ImError::Transport(format!("CONNACK 服务不可用 {code}")),
        other => ImError::Protocol(format!("CONNACK 未知拒绝码 {other}")),
    }
}

fn map_mqtt(err: MqttError) -> ImError {
    match err {
        MqttError::Timeout => ImError::Timeout,
        MqttError::Closed => ImError::Transport("连接已关闭".to_string()),
        other => ImError::Transport(other.to_string()),
    }
}

/// 读循环：await 读帧（无数据不空转），分发 PUBACK/PUBLISH/PINGRESP。
/// 退出时以自身代次做守卫：新连接已建立时不得触碰新连接状态。 [B1]
async fn read_loop(inner: Arc<ClientInner>, mut reader: TransportReader, generation: u64) {
    let mut close_rx = inner.close_tx.subscribe();
    loop {
        // WF-CUSTOM: 订阅可能晚于关闭信号（任务尚未被调度），先看当前值再等变更 [B1/B4]
        if *close_rx.borrow() {
            break;
        }
        tokio::select! {
            changed = close_rx.changed() => {
                if changed.is_err() || *close_rx.borrow() {
                    break;
                }
            }
            res = reader.read_packet() => {
                inner.read_polls.fetch_add(1, Ordering::Relaxed);
                match res {
                    Ok(Packet::PubAck(ack)) => {
                        if let Ok(mut map) = inner.pending.lock()
                            && let Some(tx) = map.remove(&ack.packet_id) {
                                let _ = tx.send(Bytes::from(ack.extra));
                            }
                    }
                    Ok(Packet::Publish(publish)) => {
                        let _ = inner.events_tx.send(ClientEvent::Publish {
                            topic: publish.topic,
                            payload: Bytes::from(publish.payload),
                        });
                    }
                    Ok(Packet::PingResp) => {
                        let next = inner.pingresp_count.fetch_add(1, Ordering::Relaxed) + 1;
                        // WF-CUSTOM: 带上本读循环的代次，keepalive 只认本代次的计数 [R5]
                        let _ = inner.pingresp_tx.send_replace((generation, next));
                        let _ = inner.events_tx.send(ClientEvent::PingResp);
                    }
                    Ok(Packet::Disconnect) => break,
                    Ok(_) => {}
                    Err(MqttError::Closed) => break,
                    Err(_) => break,
                }
            }
        }
    }
    // 通知 connect()：本代次读循环已退出（单调递增，供有界等待）
    let _ = inner.read_done_tx.send_if_modified(|v| {
        if generation > *v {
            *v = generation;
            true
        } else {
            false
        }
    });
    // WF-CUSTOM: 代次守卫——旧连接存活时再次 connect()，旧读循环不得误置 connected、
    // 清空新连接 Pending 表、发伪 Disconnected 或孵出幽灵 reconnect_loop [B1]
    if inner.generation.load(Ordering::SeqCst) != generation {
        return;
    }
    // WF-CUSTOM: TOCTOU 二次校验——load 与动作之间可能已有新 connect() 递增代次，
    // 置 connected=false 前再确认仍是本代次 [B2/R2]
    if inner.generation.load(Ordering::SeqCst) != generation {
        return;
    }
    inner.connected.store(false, Ordering::SeqCst);
    // 连接断开：丢弃 Pending 表项（oneshot Sender drop -> 等待方收到 Err）
    if let Ok(mut map) = inner.pending.lock() {
        map.clear();
    }
    let _ = inner.events_tx.send(ClientEvent::Disconnected);
    // WF-CUSTOM: spawn 前再校验代次，防止旧读循环在新连接建立后孵出幽灵 reconnect_loop [B2/R2]
    if inner.generation.load(Ordering::SeqCst) != generation {
        return;
    }
    if !inner.shutdown.load(Ordering::SeqCst) && !inner.reconnecting.swap(true, Ordering::SeqCst) {
        tokio::spawn(reconnect_loop(inner.clone()));
    }
}

/// 重连循环：1,2,4,8,16,30s ±20% 抖动，最多 max_reconnect_attempts 次。
async fn reconnect_loop(inner: Arc<ClientInner>) {
    // WF-CUSTOM: shutdown 广播可立即唤醒退避睡眠，connect()/disconnect()/Drop 不必等满退避 [B1/B4]
    let mut shutdown_rx = inner.shutdown_tx.subscribe();
    let mut attempt = 0u32;
    loop {
        if inner.shutdown.load(Ordering::SeqCst) {
            inner.reconnecting.store(false, Ordering::SeqCst);
            return;
        }
        let delay = reconnect_delay(attempt);
        let _ = inner.events_tx.send(ClientEvent::Reconnecting {
            attempt,
            delay_ms: delay.as_millis() as u64,
        });
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || inner.shutdown.load(Ordering::SeqCst) {
                    inner.reconnecting.store(false, Ordering::SeqCst);
                    return;
                }
                continue;
            }
        }
        if inner.shutdown.load(Ordering::SeqCst) {
            inner.reconnecting.store(false, Ordering::SeqCst);
            return;
        }
        match inner.establish().await {
            Ok(ack) => {
                inner.reconnecting.store(false, Ordering::SeqCst);
                let _ = inner.events_tx.send(ClientEvent::Connected(ack));
                return;
            }
            Err(_) => {
                attempt += 1;
                let max_attempts = inner
                    .opts_snapshot()
                    .map(|opts| opts.max_reconnect_attempts)
                    .unwrap_or(DEFAULT_MAX_RECONNECT_ATTEMPTS);
                if attempt >= max_attempts {
                    inner.reconnecting.store(false, Ordering::SeqCst);
                    return;
                }
            }
        }
    }
}

/// keepalive：每 keepalive/2 发 PINGREQ；连续 2 次无 PINGRESP 判半开并断开。
async fn keepalive_loop(inner: Arc<ClientInner>, generation: u64) {
    let interval = match inner.opts_snapshot() {
        Some(opts) => opts.ping_interval,
        None => return,
    };
    let mut pingresp_rx = inner.pingresp_tx.subscribe();
    let mut shutdown_rx = inner.shutdown_tx.subscribe();
    // WF-CUSTOM: 记录本代次上次读取的 PINGRESP 计数，用差值判定响应（watch 短窗口合并不会多记 miss） [B5]
    // WF-CUSTOM: 计数按代次隔离——旧连接迟到的 PINGRESP 代次不匹配，不计入本连接 [R5]
    let mut last_seen = 0u32;
    {
        let (resp_gen, count) = *pingresp_rx.borrow_and_update();
        if resp_gen == generation {
            last_seen = count;
        }
    }
    let mut misses = 0u32;
    loop {
        // WF-CUSTOM: 订阅可能晚于 shutdown 广播，先看当前状态再等变更 [B4]
        if inner.shutdown.load(Ordering::SeqCst) {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            changed = shutdown_rx.changed() => {
                if changed.is_err() || inner.shutdown.load(Ordering::SeqCst) {
                    return;
                }
                continue;
            }
        }
        // 重连后旧 keepalive 任务必须退出，避免双 PINGREQ / 双半开判定
        if inner.generation.load(Ordering::SeqCst) != generation {
            return;
        }
        if inner.shutdown.load(Ordering::SeqCst) || !inner.connected.load(Ordering::SeqCst) {
            return;
        }
        {
            // WF-CUSTOM: 代次检查与 writer.lock 之间若重连完成，旧 keepalive 会在新连接上多发
            // 一个 PINGREQ；新连接有 PINGRESP 兜底，属无害冗余，不额外加锁 [B2/R1]
            let mut guard = inner.writer.lock().await;
            match guard.as_mut() {
                Some(writer) => {
                    if writer.write_packet(&Packet::PingReq).await.is_err() {
                        drop(guard);
                        // WF-CUSTOM: 代次守卫——写失败可能发生在重连之后，旧 keepalive 不得误置新连接状态 [B2/R1]
                        if inner.generation.load(Ordering::SeqCst) != generation {
                            return;
                        }
                        inner.connected.store(false, Ordering::SeqCst);
                        let _ = inner.close_tx.send_replace(true);
                        return;
                    }
                }
                None => return,
            }
        }
        // 计数差值判定：窗口内到达的 PINGRESP 即使被 watch 合并，也能在下一轮立即识别
        let wait_resp = async {
            loop {
                let (resp_gen, count) = *pingresp_rx.borrow_and_update();
                if resp_gen == generation && count > last_seen {
                    return true;
                }
                if pingresp_rx.changed().await.is_err() {
                    return false;
                }
            }
        };
        match tokio::time::timeout(interval, wait_resp).await {
            Ok(true) => {
                let (resp_gen, count) = *pingresp_rx.borrow();
                if resp_gen == generation {
                    last_seen = count;
                }
                misses = 0;
            }
            Ok(false) => return,
            Err(_) => {
                misses += 1;
                if misses >= 2 {
                    // 半开：连续 2 次无 PINGRESP，主动断开触发重连
                    // WF-CUSTOM: 代次守卫——旧 keepalive 可能在新连接建立后才超时，不得误杀新连接 [B2/R1]
                    if inner.generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    // WF-CUSTOM: store 前二次校验，收敛 load 与动作之间的 TOCTOU 窗口 [B2/R1]
                    if inner.generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    inner.connected.store(false, Ordering::SeqCst);
                    let _ = inner.close_tx.send_replace(true);
                    return;
                }
            }
        }
    }
}

/// MQTT 会话客户端（冻结签名：connect(ConnectOpts)->ConnAck / publish / events）
pub struct MqttClient {
    inner: Arc<ClientInner>,
    // WF-CUSTOM: 事件接收端 Option 化——take_events 取走后置 None，通道随之关闭，
    // 避免哑接收端滞留导致 ClientEvent 无界积压 [M1-C1]
    events_rx: Option<mpsc::UnboundedReceiver<ClientEvent>>,
}

// WF-CUSTOM: 补 Default 实现（clippy::new_without_default），语义等同 new()。 [2026-12]
impl Default for MqttClient {
    fn default() -> Self {
        Self::new()
    }
}

impl MqttClient {
    /// 构造空客户端；连接参数由 connect(ConnectOpts) 注入。
    pub fn new() -> Self {
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (close_tx, _) = watch::channel(false);
        let (pingresp_tx, _) = watch::channel((0u64, 0u32));
        let (read_done_tx, _) = watch::channel(0u64);
        let (shutdown_tx, _) = watch::channel(0u64);
        let inner = Arc::new(ClientInner {
            opts: StdRwLock::new(None),
            writer: AsyncMutex::new(None),
            pending: StdMutex::new(HashMap::new()),
            packet_ids: StdMutex::new(PacketIdAllocator::new()),
            events_tx,
            connected: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            reconnecting: AtomicBool::new(false),
            pingresp_count: AtomicU32::new(0),
            read_polls: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            read_done_tx,
            shutdown_tx,
            close_tx,
            pingresp_tx,
        });
        Self {
            inner,
            events_rx: Some(events_rx),
        }
    }

    /// 组装 CONNECT（level=4、flags=0xC2、keepalive 可配）并解析 CONNACK 及尾包。
    pub async fn connect(&mut self, opts: ConnectOpts) -> Result<ConnAck, ImError> {
        match self.inner.opts.write() {
            Ok(mut guard) => *guard = Some(opts),
            Err(_) => return Err(ImError::Protocol("ConnectOpts 锁失败".to_string())),
        }
        // WF-CUSTOM: 显式重连入口——先递增代次，旧读循环退出时守卫即失效，
        // 不得清理即将建立的新连接状态 [B1]
        let old_generation = self.inner.generation.fetch_add(1, Ordering::SeqCst);
        // 置 shutdown 并广播唤醒退避睡眠中的旧 reconnect_loop，等其退出后再 establish
        self.inner.shutdown.store(true, Ordering::SeqCst);
        self.inner
            .shutdown_tx
            .send_modify(|v| *v = v.wrapping_add(1));
        let _ = self.inner.close_tx.send_replace(true);
        // 关闭旧写半（FIN），让旧读循环尽快以 Closed 退出
        {
            let mut guard = self.inner.writer.lock().await;
            if let Some(mut writer) = guard.take() {
                let _ = writer.shutdown().await;
            }
        }
        self.inner.wait_reconnect_idle().await;
        self.inner.wait_read_loop_done(old_generation).await;
        // 旧任务已退出：复位 shutdown/reconnecting，允许断开后再次 connect
        self.inner.shutdown.store(false, Ordering::SeqCst);
        self.inner.reconnecting.store(false, Ordering::SeqCst);
        self.inner.establish().await
    }

    /// QoS1 发布：维护 Pending 表（packetId -> oneshot），PUBACK 尾包回填响应体；
    /// 超时返回 Err 并清理 Pending 表项。QoS0 直接写出并返回空 Bytes。
    pub async fn publish(&self, topic: &str, payload: &[u8], qos: u8) -> Result<Bytes, ImError> {
        self.publish_begin(topic, payload, qos).await?.wait().await
    }

    /// WF-CUSTOM: S3 锁收窄——发布拆两段：本方法只写帧（调用方持会话锁），返回票据；
    /// PUBACK 等待在 PublishTicket::wait（不持会话锁），并发请求不串行 [M2-T17]
    pub async fn publish_begin(
        &self,
        topic: &str,
        payload: &[u8],
        qos: u8,
    ) -> Result<PublishTicket, ImError> {
        if !self.inner.connected.load(Ordering::SeqCst) {
            return Err(ImError::Transport("MQTT 未连接".to_string()));
        }
        // WF-CUSTOM: packetId 分配与 Pending insert 合并到同一 pending 锁临界区，
        // 消除并发 publish 同 id 覆盖 oneshot 的窗口（持锁 next_id+insert） [B2/R3]
        let mut rx: Option<oneshot::Receiver<Bytes>> = None;
        let packet_id = if qos > 0 {
            let (tx, rx_ch) = oneshot::channel();
            // 分配时跳过 Pending 表中仍存活的 id（回绕扫描），表满返回错误；
            // 锁中毒返回 Protocol，不复用 id=1 [B2/B6]
            let mut ids = self
                .inner
                .packet_ids
                .lock()
                .map_err(|_| ImError::Protocol("内部状态损坏".to_string()))?;
            let mut pending = self
                .inner
                .pending
                .lock()
                .map_err(|_| ImError::Protocol("内部状态损坏".to_string()))?;
            let id = ids
                .next_id(|id| pending.contains_key(&id))
                .map_err(|e| ImError::Protocol(format!("packetId 分配失败: {e}")))?;
            pending.insert(id, tx);
            rx = Some(rx_ch);
            Some(id)
        } else {
            None
        };
        let packet = Packet::Publish(Publish {
            topic: topic.to_string(),
            packet_id,
            payload: payload.to_vec(),
            qos,
            dup: false,
            retain: false,
        });
        let publish_timeout = self
            .inner
            .opts_snapshot()
            .map(|opts| opts.publish_timeout)
            .unwrap_or(Duration::from_secs(DEFAULT_PUBLISH_TIMEOUT_SECS));
        if let Some(id) = packet_id {
            // WF-CUSTOM: 去掉 expect，改为显式错误分支（不可达但保持无 panic）[C1-G1]
            let rx = match rx {
                Some(rx) => rx,
                None => {
                    if let Ok(mut map) = self.inner.pending.lock() {
                        map.remove(&id);
                    }
                    return Err(ImError::Protocol("QoS1 缺少 oneshot 接收端".to_string()));
                }
            };
            let write_result = {
                let mut guard = self.inner.writer.lock().await;
                match guard.as_mut() {
                    Some(writer) => writer.write_packet(&packet).await.map_err(map_mqtt),
                    None => Err(ImError::Transport("MQTT 未连接".to_string())),
                }
            };
            if let Err(err) = write_result {
                if let Ok(mut map) = self.inner.pending.lock() {
                    map.remove(&id);
                }
                return Err(err);
            }
            Ok(PublishTicket {
                inner: Arc::clone(&self.inner),
                packet_id: Some(id),
                rx: Some(rx),
                timeout: publish_timeout,
            })
        } else {
            let mut guard = self.inner.writer.lock().await;
            match guard.as_mut() {
                Some(writer) => writer.write_packet(&packet).await.map_err(map_mqtt)?,
                None => return Err(ImError::Transport("MQTT 未连接".to_string())),
            }
            Ok(PublishTicket {
                inner: Arc::clone(&self.inner),
                packet_id: None,
                rx: None,
                timeout: publish_timeout,
            })
        }
    }

    /// 会话层事件流（服务端直投 PUBLISH + 连接状态）。
    ///
    /// WF-CUSTOM: 返回 Option 而非 expect，避免产品代码 panic [C1-G1]。
    /// 与 [`Self::take_events`] 互斥：接收端被 take_events 取走后本方法返回 `None`，
    /// 调用方需自行处理（会话层已改用 take_events，src/ 内无其他调用者）。
    pub fn events(&mut self) -> Option<&mut mpsc::UnboundedReceiver<ClientEvent>> {
        self.events_rx.as_mut()
    }

    /// WF-CUSTOM: 取走事件流接收端并置 None；接收端 drop 后通道关闭，read_loop 的
    /// `let _ = events_tx.send(..)` 变为 no-op，不再积压 ClientEvent [M1-C1]
    pub fn take_events(&mut self) -> Option<mpsc::UnboundedReceiver<ClientEvent>> {
        self.events_rx.take()
    }

    /// 当前 Pending 表项数（诊断/测试断言超时清理）。
    pub fn pending_count(&self) -> usize {
        self.inner.pending.lock().map(|map| map.len()).unwrap_or(0)
    }

    /// 读循环 await 次数（诊断：空闲期应保持 0，证明不忙等）。
    pub fn read_polls(&self) -> u64 {
        self.inner.read_polls.load(Ordering::Relaxed)
    }

    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::SeqCst)
    }

    /// 主动断开：发 DISCONNECT、关闭写半、停止重连。
    pub async fn disconnect(&mut self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        // 广播唤醒退避睡眠中的 reconnect_loop，避免断开后仍等满退避
        self.inner
            .shutdown_tx
            .send_modify(|v| *v = v.wrapping_add(1));
        {
            let mut guard = self.inner.writer.lock().await;
            if let Some(writer) = guard.as_mut() {
                let _ = writer.write_packet(&Packet::Disconnect).await;
                let _ = writer.shutdown().await;
            }
        }
        self.inner.connected.store(false, Ordering::SeqCst);
        let _ = self.inner.close_tx.send_replace(true);
    }
}

impl Drop for MqttClient {
    /// WF-CUSTOM: client 丢弃时置 shutdown 并广播唤醒，读循环/keepalive/重连任务在有限时间内
    /// 退出；写半随 Arc 释放（任务退出后）关闭，异步收尾留给读循环退出路径 [B4]
    fn drop(&mut self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        self.inner
            .shutdown_tx
            .send_modify(|v| *v = v.wrapping_add(1));
        let _ = self.inner.close_tx.send_replace(true);
    }
}
