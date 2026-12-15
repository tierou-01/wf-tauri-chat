// WF-CUSTOM: 进程内 mock broker（tokio TcpListener），可编程回放 CONNACK/PUBACK/PUBLISH/PINGRESP [M1-B1]
// 只用于测试：记录收到的帧供断言，不参与生产代码。
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};

use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::mqtt::client::ConnectOpts;
use wf_tauri_chat_lib::mqtt::codec::Decoder;
use wf_tauri_chat_lib::mqtt::packet::{ConnAck, Packet, PubAck, Publish, encode};

/// mock broker 的可编程行为
#[derive(Clone)]
pub struct BrokerConfig {
    /// 是否回 CONNACK（false 用于 CONNECT 超时用例）
    pub send_connack: bool,
    /// CONNACK 返回码
    pub connack_code: u8,
    /// CONNACK 尾包（ConnectAckPayload protobuf）
    pub connack_payload: Vec<u8>,
    /// 是否回 PUBACK（false 用于 publish 超时用例）
    pub respond_puback: bool,
    /// PUBACK 尾包（[errorCode 1B][AES(data, secret)]）
    pub puback_extra: Vec<u8>,
    /// 是否回 PINGRESP（false 用于半开判定用例）
    pub respond_ping: bool,
    /// 每个 PINGREQ 回几个 PINGRESP（>1 用于 watch 合并计数用例） [B5]
    pub ping_resp_burst: usize,
    /// PINGRESP 延迟（毫秒，用于迟到响应计数用例） [B5]
    pub ping_resp_delay_ms: u64,
    /// CONNACK 后立即直投的 PUBLISH（topic, payload）
    pub server_publishes: Vec<(String, Vec<u8>)>,
    /// 收到 CONNECT 后回一个 PUBLISH 而非 CONNACK（用于类型不符错误文案用例） [B3]
    pub wrong_connack_packet: bool,
    /// PUBACK 延迟（毫秒；用于「拉取在途时并发 notify」用例） [M1-C1]
    pub puback_delay_ms: u64,
    /// 按 topic 定制的 PUBACK 尾包（静态，每次同值） [M1-C1]
    pub puback_extra_by_topic: HashMap<String, Vec<u8>>,
    /// 按 topic 定制的 PUBACK 尾包队列（每次 PUBLISH 弹出一个） [M1-C1]
    pub puback_queue_by_topic: HashMap<String, Vec<Vec<u8>>>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            send_connack: true,
            connack_code: 0,
            connack_payload: Vec::new(),
            respond_puback: true,
            puback_extra: Vec::new(),
            respond_ping: true,
            ping_resp_burst: 1,
            ping_resp_delay_ms: 0,
            server_publishes: Vec::new(),
            wrong_connack_packet: false,
            puback_delay_ms: 0,
            puback_extra_by_topic: HashMap::new(),
            puback_queue_by_topic: HashMap::new(),
        }
    }
}

/// 进程内 mock broker 句柄
pub struct MockBroker {
    addr: SocketAddr,
    #[allow(dead_code)]
    received: Arc<Mutex<Vec<Packet>>>,
    #[allow(dead_code)]
    connect_count: Arc<Mutex<usize>>,
    /// 当前活跃连接数（用于断言 drop 后后台任务退出） [B4]
    #[allow(dead_code)]
    active: Arc<Mutex<usize>>,
    /// 服务端直投 PUBLISH 广播（测试可在任意时刻注入 MS/MN/ROFL） [M1-C1]
    #[allow(dead_code)]
    broadcast: broadcast::Sender<(String, Vec<u8>)>,
}

impl MockBroker {
    pub async fn start(config: BrokerConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock broker bind");
        let addr = listener.local_addr().expect("mock broker addr");
        let received = Arc::new(Mutex::new(Vec::new()));
        let connect_count = Arc::new(Mutex::new(0usize));
        let active = Arc::new(Mutex::new(0usize));
        let (broadcast_tx, _) = broadcast::channel(64);
        let mut queue_map: HashMap<String, VecDeque<Vec<u8>>> = HashMap::new();
        for (topic, responses) in &config.puback_queue_by_topic {
            queue_map.insert(topic.clone(), responses.iter().cloned().collect());
        }
        let puback_queue = Arc::new(Mutex::new(queue_map));
        let cfg = Arc::new(config);
        let recv = received.clone();
        let count = connect_count.clone();
        let active_count = active.clone();
        let broadcast_for_accept = broadcast_tx.clone();
        let queue_for_accept = puback_queue.clone();
        tokio::spawn(async move {
            loop {
                let accepted = listener.accept().await;
                let (stream, _) = match accepted {
                    Ok(v) => v,
                    Err(_) => break,
                };
                if let Ok(mut guard) = count.lock() {
                    *guard += 1;
                }
                if let Ok(mut guard) = active_count.lock() {
                    *guard += 1;
                }
                let cfg = cfg.clone();
                let recv = recv.clone();
                let active_count = active_count.clone();
                let broadcast = broadcast_for_accept.clone();
                let queue = queue_for_accept.clone();
                tokio::spawn(async move {
                    handle_connection(stream, cfg, recv, broadcast, queue).await;
                    if let Ok(mut guard) = active_count.lock() {
                        *guard = guard.saturating_sub(1);
                    }
                });
            }
        });
        Self {
            addr,
            received,
            connect_count,
            active,
            broadcast: broadcast_tx,
        }
    }

    /// 在任意时刻向所有活跃连接直投一条 PUBLISH（测试注入 MS/MN/ROFL）。
    #[allow(dead_code)]
    pub fn publish(&self, topic: &str, payload: &[u8]) {
        let _ = self.broadcast.send((topic.to_string(), payload.to_vec()));
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    #[allow(dead_code)]
    pub fn received_frames(&self) -> Vec<Packet> {
        self.received.lock().map(|v| v.clone()).unwrap_or_default()
    }

    #[allow(dead_code)]
    pub fn connect_count(&self) -> usize {
        self.connect_count.lock().map(|v| *v).unwrap_or(0)
    }

    /// 当前活跃连接数（连接处理任务退出后递减） [B4]
    #[allow(dead_code)]
    pub fn active_connections(&self) -> usize {
        self.active.lock().map(|v| *v).unwrap_or(0)
    }
}

async fn handle_connection(
    stream: TcpStream,
    cfg: Arc<BrokerConfig>,
    received: Arc<Mutex<Vec<Packet>>>,
    broadcast: broadcast::Sender<(String, Vec<u8>)>,
    queue: Arc<Mutex<HashMap<String, VecDeque<Vec<u8>>>>>,
) {
    let (mut read, mut write) = stream.into_split();
    // WF-CUSTOM: 独立写任务——PUBACK 延迟/PINGRESP 延迟不阻塞广播直投（MN 风暴用例） [M1-C1]
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let writer_task = tokio::spawn(async move {
        while let Some(bytes) = out_rx.recv().await {
            if write.write_all(&bytes).await.is_err() {
                break;
            }
        }
    });
    let mut decoder = Decoder::new();
    let mut buf = vec![0u8; 4096];
    let mut broadcast_rx = broadcast.subscribe();
    let mut closed = false;
    loop {
        tokio::select! {
            changed = broadcast_rx.recv() => {
                match changed {
                    Ok((topic, payload)) => {
                        let publish = Packet::Publish(Publish {
                            topic,
                            packet_id: None,
                            payload,
                            qos: 0,
                            dup: false,
                            retain: false,
                        });
                        let _ = out_tx.send(encode(&publish));
                    }
                    Err(_) => break,
                }
            }
            read_res = read.read(&mut buf) => {
                let n = match read_res {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                };
                for frame in decoder.push(&buf[..n]) {
                    let packet = match frame {
                        Ok(packet) => packet,
                        Err(_) => continue,
                    };
                    if let Ok(mut guard) = received.lock() {
                        guard.push(packet.clone());
                    }
                    match packet {
                        Packet::Connect(_) => {
                            if !cfg.send_connack {
                                continue;
                            }
                            // WF-CUSTOM: 回 PUBLISH 而非 CONNACK，用于「期望报文类型不符」错误文案用例 [B3]
                            if cfg.wrong_connack_packet {
                                let wrong = Packet::Publish(Publish {
                                    topic: "SYNTH-wrong".to_string(),
                                    packet_id: None,
                                    payload: vec![0xDE, 0xAD],
                                    qos: 0,
                                    dup: false,
                                    retain: false,
                                });
                                let _ = out_tx.send(encode(&wrong));
                                continue;
                            }
                            let ack = Packet::ConnAck(ConnAck {
                                ack_flags: 0,
                                code: cfg.connack_code,
                                payload: cfg.connack_payload.clone(),
                            });
                            let _ = out_tx.send(encode(&ack));
                            for (topic, payload) in &cfg.server_publishes {
                                let publish = Packet::Publish(Publish {
                                    topic: topic.clone(),
                                    packet_id: None,
                                    payload: payload.clone(),
                                    qos: 0,
                                    dup: false,
                                    retain: false,
                                });
                                let _ = out_tx.send(encode(&publish));
                            }
                        }
                        Packet::Publish(publish) => {
                            if publish.qos > 0 && cfg.respond_puback {
                                if let Some(packet_id) = publish.packet_id {
                                    let extra = puback_extra_for(&cfg, &queue, &publish.topic);
                                    let ack = Packet::PubAck(PubAck { packet_id, extra });
                                    let bytes = encode(&ack);
                                    if cfg.puback_delay_ms > 0 {
                                        let out_tx = out_tx.clone();
                                        let delay = cfg.puback_delay_ms;
                                        tokio::spawn(async move {
                                            tokio::time::sleep(Duration::from_millis(delay)).await;
                                            let _ = out_tx.send(bytes);
                                        });
                                    } else {
                                        let _ = out_tx.send(bytes);
                                    }
                                }
                            }
                        }
                        Packet::PingReq => {
                            if cfg.respond_ping {
                                // WF-CUSTOM: 支持延迟与多包 PINGRESP，用于 watch 合并计数用例 [B5]
                                let burst = cfg.ping_resp_burst.max(1);
                                let delay = cfg.ping_resp_delay_ms;
                                let out_tx = out_tx.clone();
                                tokio::spawn(async move {
                                    if delay > 0 {
                                        tokio::time::sleep(Duration::from_millis(delay)).await;
                                    }
                                    for _ in 0..burst {
                                        let _ = out_tx.send(encode(&Packet::PingResp));
                                    }
                                });
                            }
                        }
                        Packet::Disconnect => {
                            closed = true;
                            break;
                        }
                        _ => {}
                    }
                }
                if closed {
                    break;
                }
            }
        }
    }
    drop(out_tx);
    let _ = writer_task.await;
}

/// 按 topic 选择 PUBACK 尾包：队列优先（每次弹出），其次静态表，最后全局默认。
fn puback_extra_for(
    cfg: &BrokerConfig,
    queue: &Mutex<HashMap<String, VecDeque<Vec<u8>>>>,
    topic: &str,
) -> Vec<u8> {
    if let Ok(mut guard) = queue.lock() {
        if let Some(responses) = guard.get_mut(topic) {
            if let Some(extra) = responses.pop_front() {
                return extra;
            }
        }
    }
    if let Some(extra) = cfg.puback_extra_by_topic.get(topic) {
        return extra.clone();
    }
    cfg.puback_extra.clone()
}

/// 合成 IM token（base64(AES(默认 key, "strToken|secret|dbSecret"))），仅测试用。
pub fn synthetic_token(str_token: &str, secret: &str, db_secret: &str) -> String {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    let plain = format!("{str_token}|{secret}|{db_secret}");
    let cipher = aes::encrypt(plain.as_bytes(), "", aes::current_hour());
    STANDARD.encode(cipher)
}

/// 测试用 CONNECT 参数（短超时/短 keepalive，便于用例快速收敛）。
pub fn test_connect_opts(addr: SocketAddr, password: Vec<u8>) -> ConnectOpts {
    let mut opts = ConnectOpts::new(
        "127.0.0.1".to_string(),
        addr.port(),
        "SYNTH-client".to_string(),
        "SYNTH-user".to_string(),
        password,
    );
    opts.connect_timeout = Duration::from_secs(2);
    opts.publish_timeout = Duration::from_secs(2);
    opts.ping_interval = Duration::from_millis(50);
    opts.max_reconnect_attempts = 3;
    opts
}
