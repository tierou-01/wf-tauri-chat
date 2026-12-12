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
use tokio::sync::{mpsc, oneshot, watch, Mutex as AsyncMutex};

use crate::im::error::{AuthError, ImError};
use crate::mqtt::packet::{ConnAck, Connect, Packet, PacketIdAllocator, Publish};
use crate::mqtt::transport::{Transport, TransportReader, TransportWriter};
use crate::mqtt::MqttError;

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
    /// 连接代次：每次 establish 递增，旧 keepalive 任务据此退出（防重连后双 PING）
    generation: AtomicU64,
    close_tx: watch::Sender<bool>,
    pingresp_tx: watch::Sender<u32>,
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
                other => {
                    return Err(ImError::Protocol(format!(
                        "CONNACK 期望报文类型不符: {other:?}"
                    )))
                }
            };
            if ack.code != 0 {
                return Err(map_connack_code(ack.code));
            }
            *inner.writer.lock().await = Some(writer);
            inner.connected.store(true, Ordering::SeqCst);
            // 新连接从「未关闭」状态开始（watch 值复位，避免上一连接的关闭信号误杀新读循环）
            let _ = inner.close_tx.send_replace(false);
            let generation = inner.generation.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::spawn(read_loop(inner.clone(), reader));
            tokio::spawn(keepalive_loop(inner.clone(), generation));
            Ok(ack)
        })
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
async fn read_loop(inner: Arc<ClientInner>, mut reader: TransportReader) {
    let mut close_rx = inner.close_tx.subscribe();
    loop {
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
                        if let Ok(mut map) = inner.pending.lock() {
                            if let Some(tx) = map.remove(&ack.packet_id) {
                                let _ = tx.send(Bytes::from(ack.extra));
                            }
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
                        let _ = inner.pingresp_tx.send_replace(next);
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
    inner.connected.store(false, Ordering::SeqCst);
    // 连接断开：丢弃 Pending 表项（oneshot Sender drop -> 等待方收到 Err）
    if let Ok(mut map) = inner.pending.lock() {
        map.clear();
    }
    let _ = inner.events_tx.send(ClientEvent::Disconnected);
    if !inner.shutdown.load(Ordering::SeqCst)
        && !inner.reconnecting.swap(true, Ordering::SeqCst)
    {
        tokio::spawn(reconnect_loop(inner.clone()));
    }
}

/// 重连循环：1,2,4,8,16,30s ±20% 抖动，最多 max_reconnect_attempts 次。
async fn reconnect_loop(inner: Arc<ClientInner>) {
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
        tokio::time::sleep(delay).await;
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
    let mut misses = 0u32;
    loop {
        tokio::time::sleep(interval).await;
        // 重连后旧 keepalive 任务必须退出，避免双 PINGREQ / 双半开判定
        if inner.generation.load(Ordering::SeqCst) != generation {
            return;
        }
        if inner.shutdown.load(Ordering::SeqCst) || !inner.connected.load(Ordering::SeqCst) {
            return;
        }
        {
            let mut guard = inner.writer.lock().await;
            match guard.as_mut() {
                Some(writer) => {
                    if writer.write_packet(&Packet::PingReq).await.is_err() {
                        drop(guard);
                        inner.connected.store(false, Ordering::SeqCst);
                        let _ = inner.close_tx.send_replace(true);
                        return;
                    }
                }
                None => return,
            }
        }
        match tokio::time::timeout(interval, pingresp_rx.changed()).await {
            Ok(Ok(())) => misses = 0,
            Ok(Err(_)) => return,
            Err(_) => {
                misses += 1;
                if misses >= 2 {
                    // 半开：连续 2 次无 PINGRESP，主动断开触发重连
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
    events_rx: mpsc::UnboundedReceiver<ClientEvent>,
}

impl MqttClient {
    /// 构造空客户端；连接参数由 connect(ConnectOpts) 注入。
    pub fn new() -> Self {
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (close_tx, _) = watch::channel(false);
        let (pingresp_tx, _) = watch::channel(0u32);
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
            close_tx,
            pingresp_tx,
        });
        Self {
            inner,
            events_rx,
        }
    }

    /// 组装 CONNECT（level=4、flags=0xC2、keepalive 可配）并解析 CONNACK 及尾包。
    pub async fn connect(&mut self, opts: ConnectOpts) -> Result<ConnAck, ImError> {
        match self.inner.opts.write() {
            Ok(mut guard) => *guard = Some(opts),
            Err(_) => return Err(ImError::Protocol("ConnectOpts 锁失败".to_string())),
        }
        // 显式重连入口：复位 shutdown/reconnecting，允许断开后再次 connect
        self.inner.shutdown.store(false, Ordering::SeqCst);
        self.inner.reconnecting.store(false, Ordering::SeqCst);
        self.inner.establish().await
    }

    /// QoS1 发布：维护 Pending 表（packetId -> oneshot），PUBACK 尾包回填响应体；
    /// 超时返回 Err 并清理 Pending 表项。QoS0 直接写出并返回空 Bytes。
    pub async fn publish(&self, topic: &str, payload: &[u8], qos: u8) -> Result<Bytes, ImError> {
        if !self.inner.connected.load(Ordering::SeqCst) {
            return Err(ImError::Transport("MQTT 未连接".to_string()));
        }
        let packet_id = if qos > 0 {
            let id = self
                .inner
                .packet_ids
                .lock()
                .map(|mut ids| ids.next_id())
                .unwrap_or(1);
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
        if let Some(id) = packet_id {
            let (tx, rx) = oneshot::channel();
            if let Ok(mut map) = self.inner.pending.lock() {
                map.insert(id, tx);
            }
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
            let publish_timeout = self
                .inner
                .opts_snapshot()
                .map(|opts| opts.publish_timeout)
                .unwrap_or(Duration::from_secs(DEFAULT_PUBLISH_TIMEOUT_SECS));
            match tokio::time::timeout(publish_timeout, rx).await {
                Ok(Ok(bytes)) => Ok(bytes),
                Ok(Err(_)) => Err(ImError::Transport("连接已关闭".to_string())),
                Err(_) => {
                    if let Ok(mut map) = self.inner.pending.lock() {
                        map.remove(&id);
                    }
                    Err(ImError::Timeout)
                }
            }
        } else {
            let mut guard = self.inner.writer.lock().await;
            match guard.as_mut() {
                Some(writer) => writer.write_packet(&packet).await.map_err(map_mqtt)?,
                None => return Err(ImError::Transport("MQTT 未连接".to_string())),
            }
            Ok(Bytes::new())
        }
    }

    /// 会话层事件流（服务端直投 PUBLISH + 连接状态）。
    pub fn events(&mut self) -> &mut mpsc::UnboundedReceiver<ClientEvent> {
        &mut self.events_rx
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
