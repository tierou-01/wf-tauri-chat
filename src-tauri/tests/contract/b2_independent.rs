// WF-CUSTOM: Batch B tester 独立验证补充用例（任务书 9 方向） [2026-12]
// 独立性声明：不信任既有用例断言强度，全部断言独立重写；只调用既有公开 API，不改 src/。
// 覆盖方向（对照 ~/tmp/wf-tauri-chat-b2-tester-task.md）：
//   D1 CONNACK 尾包畸形变体（截断/非法 protobuf/空尾包 -> 不 panic，语义明确）
//   D2 PUBACK 尾包分支（errorCode 透传 / 解密失败 -> TokenExpired / GETTOKEN 默认 key）
//   D3 Pending 表（0xffff->1 回绕、超时清理后迟到 PUBACK 不误配、按 id 严格配对）
//   D4 keepalive 半开（2 次无 PINGRESP 判半开；PINGRESP 及时保持；响应重置计数）
//   D5 重连退避 1,2,4,8,16,30s ±20%（纯函数统计 + 真实事件前两档；无注入时钟记发现项）
//   D6 login_pwd 契约（请求体字节级全等 / 非 200 / 非 0 code / token 各分支错误映射）
//   D7 build_connect_password 对 fixtures/aes.json 黄金 token 字节全等
//   D8 凭据卫生（ImToken/Cred/LoginResult/ConnectOpts Debug 脱敏，含 {:#?} 形态）
//   D9 live.rs 缺省路径：由编排命令验证（无 WF_TEST_* 时跳过且退出码 0），见测试报告
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use httpmock::prelude::*;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

#[path = "../common/mod.rs"]
mod common;

use wf_tauri_chat_lib::config::{Config, PLATFORM_LINUX};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::{LoginResult, build_connect_password_at, login_pwd};
use wf_tauri_chat_lib::im::error::{AuthError, ImError};
use wf_tauri_chat_lib::im::session::{GETTOKEN_TOPIC, ImSession};
use wf_tauri_chat_lib::mqtt::client::{
    ClientEvent, ConnectOpts, MqttClient, RECONNECT_BACKOFF_SECS, RECONNECT_JITTER_RATIO,
    reconnect_base_secs, reconnect_delay,
};
use wf_tauri_chat_lib::mqtt::codec::Decoder;
use wf_tauri_chat_lib::mqtt::packet::{ConnAck, Packet, PacketIdAllocator, PubAck, encode};
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::cred::{Cred, CredStore, InMemoryCredStore};

// ---------------------------------------------------------------------------
// 通用辅助
// ---------------------------------------------------------------------------

fn aes_fixture() -> serde_json::Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/aes.json");
    let text = std::fs::read_to_string(path).expect("读取 tests/fixtures/aes.json");
    serde_json::from_str(&text).expect("fixtures 不是合法 JSON")
}

fn session_config(app_server: String, im_port: u16) -> Config {
    Config {
        app_server,
        im_host: "127.0.0.1".to_string(),
        im_port,
        platform: PLATFORM_LINUX,
        client_id_prefix: "wftauri".to_string(),
        aes_key_len: 16,
    }
}

/// 合成 LoginResult（仅测试数据，不含真实凭据）
fn b2_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "B2-user".to_string(),
        token: "B2-synth-token".to_string(),
        user_name: "B2-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "B2-strToken".to_string(),
            secret: secret.to_string(),
            db_secret: String::new(),
        },
    }
}

/// 测试用 CONNECT 参数（短超时/短 keepalive，便于快速收敛）
fn b2_connect_opts(addr: SocketAddr) -> ConnectOpts {
    let mut opts = ConnectOpts::new(
        "127.0.0.1".to_string(),
        addr.port(),
        "B2-client".to_string(),
        "B2-user".to_string(),
        vec![0x01],
    );
    opts.connect_timeout = Duration::from_secs(2);
    opts.publish_timeout = Duration::from_secs(2);
    opts.ping_interval = Duration::from_millis(100);
    opts.max_reconnect_attempts = 3;
    opts
}

/// 已建连会话（不触发登录），用于 request() 分支用例
async fn make_session_with_broker(broker: &common::MockBroker, secret: &str) -> ImSession {
    let mut client = MqttClient::new();
    client
        .connect(common::test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    ImSession::new(
        client,
        secret.to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        b2_login(secret),
    )
}

/// 完整编排：httpmock 登录 + mock broker CONNECT -> ImSession
async fn connect_session_via(
    server: &MockServer,
    broker_addr: SocketAddr,
    secret: &str,
) -> Result<ImSession, ImError> {
    let token = common::synthetic_token("B2-strToken", secret, "B2-dbSecret");
    let _mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "message": "success",
            "result": {
                "userId": "B2-user",
                "token": token,
                "userName": "B2-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let cfg = session_config(server.base_url(), broker_addr.port());
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    ImSession::connect(&cfg, &cred).await
}

/// 运行时合成 IM token（默认 key 加密，hour 可控以构造过期分支）
fn craft_token(plain: &str, enc_hour: u32) -> String {
    let cipher = aes::encrypt(plain.as_bytes(), "", enc_hour);
    STANDARD.encode(cipher)
}

fn drain_events(client: &mut MqttClient) -> Vec<ClientEvent> {
    let mut out = Vec::new();
    while let Ok(ev) = client
        .events()
        .expect("测试未调用 take_events，事件流应存在")
        .try_recv()
    {
        out.push(ev);
    }
    out
}

async fn wait_for_event<F>(
    client: &mut MqttClient,
    timeout: Duration,
    pred: F,
) -> Option<ClientEvent>
where
    F: Fn(&ClientEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(
            remaining,
            client
                .events()
                .expect("测试未调用 take_events，事件流应存在")
                .recv(),
        )
        .await
        {
            Ok(Some(ev)) if pred(&ev) => return Some(ev),
            Ok(Some(_)) => continue,
            Ok(None) => return None,
            Err(_) => return None,
        }
    }
}

async fn wait_until<F: Fn() -> bool>(timeout: Duration, f: F) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if f() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return f();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// ---------------------------------------------------------------------------
// b2 专用可编程 broker（与 common::MockBroker 互补：支持原始字节注入/连接关闭策略）
// ---------------------------------------------------------------------------

/// PINGRESP 策略
#[derive(Clone, Copy)]
enum PingMode {
    /// 全部响应
    All,
    /// 只响应第 k 次 PINGREQ（跨连接累计计数）
    OnlyNth(u64),
    /// 全部不响应
    None,
}

#[derive(Clone)]
struct BrokerBehavior {
    connack_code: u8,
    connack_payload: Vec<u8>,
    /// CONNACK 后立即关闭连接（触发客户端 EOF -> 重连）
    drop_after_connack: bool,
    /// 收到 QoS1 PUBLISH 是否自动回 PUBACK（运行期可切换）
    auto_puback: Arc<AtomicBool>,
    puback_extra: Vec<u8>,
    ping_mode: PingMode,
    /// 第一个连接之后，后续 TCP 连接立即断开（模拟重连目标不可达）
    refuse_after_first: bool,
    /// 原样发送的 CONNACK 前导字节（截断变体），发送后立即关闭连接
    raw_connack_prefix_then_close: Option<Vec<u8>>,
}

impl Default for BrokerBehavior {
    fn default() -> Self {
        Self {
            connack_code: 0,
            connack_payload: Vec::new(),
            drop_after_connack: false,
            auto_puback: Arc::new(AtomicBool::new(false)),
            puback_extra: Vec::new(),
            ping_mode: PingMode::All,
            refuse_after_first: false,
            raw_connack_prefix_then_close: None,
        }
    }
}

struct ScriptedBroker {
    addr: SocketAddr,
    received: Arc<Mutex<Vec<Packet>>>,
    inject_slot: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>>,
    auto_puback: Arc<AtomicBool>,
    connect_count: Arc<AtomicU64>,
    ping_count: Arc<AtomicU64>,
    publish_count: Arc<AtomicU64>,
}

impl ScriptedBroker {
    async fn start(behavior: BrokerBehavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock broker bind");
        let addr = listener.local_addr().expect("mock broker addr");
        let received = Arc::new(Mutex::new(Vec::new()));
        let connect_count = Arc::new(AtomicU64::new(0));
        let ping_count = Arc::new(AtomicU64::new(0));
        let publish_count = Arc::new(AtomicU64::new(0));
        let inject_slot: Arc<Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>> =
            Arc::new(Mutex::new(None));
        let auto_puback = behavior.auto_puback.clone();
        let slot = inject_slot.clone();
        let counts = (
            connect_count.clone(),
            ping_count.clone(),
            publish_count.clone(),
        );
        let recv = received.clone();
        tokio::spawn(async move {
            let mut first_started = false;
            loop {
                let accepted = listener.accept().await;
                let (stream, _) = match accepted {
                    Ok(v) => v,
                    Err(_) => break,
                };
                if first_started && behavior.refuse_after_first {
                    // 立即断开：客户端 TCP 建连后立刻 EOF/RST，establish 快速失败
                    drop(stream);
                    continue;
                }
                first_started = true;
                let (tx, rx) = mpsc::unbounded_channel();
                if let Ok(mut guard) = slot.lock() {
                    *guard = Some(tx);
                }
                let behavior = behavior.clone();
                let recv = recv.clone();
                let (cc, pc, puc) = counts.clone();
                tokio::spawn(handle_connection(stream, behavior, recv, rx, cc, pc, puc));
            }
        });
        Self {
            addr,
            received,
            inject_slot,
            auto_puback,
            connect_count,
            ping_count,
            publish_count,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn received_frames(&self) -> Vec<Packet> {
        self.received.lock().map(|g| g.clone()).unwrap_or_default()
    }

    fn connect_count(&self) -> u64 {
        self.connect_count.load(Ordering::SeqCst)
    }

    fn ping_count(&self) -> u64 {
        self.ping_count.load(Ordering::SeqCst)
    }

    fn publish_count(&self) -> u64 {
        self.publish_count.load(Ordering::SeqCst)
    }

    /// 向当前连接注入原始字节（迟到 PUBACK / 乱序 PUBACK 用）
    fn inject_raw(&self, bytes: Vec<u8>) -> bool {
        match self.inject_slot.lock() {
            Ok(guard) => match guard.as_ref() {
                Some(tx) => tx.send(bytes).is_ok(),
                None => false,
            },
            Err(_) => false,
        }
    }

    fn set_auto_puback(&self, on: bool) {
        self.auto_puback.store(on, Ordering::SeqCst);
    }
}

async fn handle_connection(
    stream: TcpStream,
    behavior: BrokerBehavior,
    received: Arc<Mutex<Vec<Packet>>>,
    mut inject_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    connect_count: Arc<AtomicU64>,
    ping_count: Arc<AtomicU64>,
    publish_count: Arc<AtomicU64>,
) {
    let (mut rh, mut wh) = stream.into_split();
    let mut decoder = Decoder::new();
    let mut buf = vec![0u8; 4096];
    'conn: loop {
        tokio::select! {
            read_res = rh.read(&mut buf) => {
                match read_res {
                    Ok(0) | Err(_) => break 'conn,
                    Ok(n) => {
                        for frame in decoder.push(&buf[..n]) {
                            let Ok(packet) = frame else { continue };
                            if let Ok(mut guard) = received.lock() {
                                guard.push(packet.clone());
                            }
                            match packet {
                                Packet::Connect(_) => {
                                    connect_count.fetch_add(1, Ordering::SeqCst);
                                    if let Some(raw) = &behavior.raw_connack_prefix_then_close {
                                        let _ = wh.write_all(raw).await;
                                        break 'conn;
                                    }
                                    let ack = Packet::ConnAck(ConnAck {
                                        ack_flags: 0,
                                        code: behavior.connack_code,
                                        payload: behavior.connack_payload.clone(),
                                    });
                                    if wh.write_all(&encode(&ack)).await.is_err() {
                                        break 'conn;
                                    }
                                    if behavior.drop_after_connack {
                                        break 'conn;
                                    }
                                }
                                Packet::Publish(p) => {
                                    publish_count.fetch_add(1, Ordering::SeqCst);
                                    if p.qos > 0 && behavior.auto_puback.load(Ordering::SeqCst) {
                                        if let Some(id) = p.packet_id {
                                            let ack = Packet::PubAck(PubAck {
                                                packet_id: id,
                                                extra: behavior.puback_extra.clone(),
                                            });
                                            if wh.write_all(&encode(&ack)).await.is_err() {
                                                break 'conn;
                                            }
                                        }
                                    }
                                }
                                Packet::PingReq => {
                                    let n = ping_count.fetch_add(1, Ordering::SeqCst) + 1;
                                    let respond = match behavior.ping_mode {
                                        PingMode::All => true,
                                        PingMode::OnlyNth(k) => n == k,
                                        PingMode::None => false,
                                    };
                                    if respond
                                        && wh.write_all(&encode(&Packet::PingResp)).await.is_err()
                                    {
                                        break 'conn;
                                    }
                                }
                                Packet::Disconnect => break 'conn,
                                _ => {}
                            }
                        }
                    }
                }
            }
            Some(data) = inject_rx.recv() => {
                if wh.write_all(&data).await.is_err() {
                    break 'conn;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// D1 CONNACK 尾包畸形变体
// ---------------------------------------------------------------------------

/// 帧层：CONNACK 尾包截断（声明长度 > 已收字节）-> 不出帧、缓冲保留，续传后完整解出
#[test]
fn d1_connack_tail_truncated_stream_holds_frame() {
    let mut dec = Decoder::new();
    // header=0x20, 剩余长度=5，只收到 2/5 个 body 字节
    let out = dec.push(&[0x20, 0x05, 0x00, 0x00]);
    assert!(out.is_empty(), "半包阶段不应出帧: {out:?}");
    assert_eq!(dec.buffered(), 4, "未成帧字节应保留在缓冲");
    let out = dec.push(&[0x01, 0x02, 0x03]);
    assert_eq!(out.len(), 1, "续传后应解出完整帧");
    match &out[0] {
        Ok(Packet::ConnAck(ack)) => {
            assert_eq!(ack.ack_flags, 0);
            assert_eq!(ack.code, 0);
            assert_eq!(ack.payload, vec![0x01, 0x02, 0x03], "尾包应原样保留");
        }
        other => panic!("期望 ConnAck，实际 {other:?}"),
    }
    assert_eq!(dec.buffered(), 0);
}

/// 帧层：非法 protobuf 字节作为尾包 -> 帧层不解析不 panic，原样保留（解析在会话层）
#[test]
fn d1_connack_tail_garbage_preserved_raw_no_panic() {
    for garbage in [vec![0xFFu8, 0x00], vec![0x80], vec![0x00]] {
        let mut body = vec![0x00u8, 0x00]; // ack_flags=0, code=0
        body.extend_from_slice(&garbage);
        let mut dec = Decoder::new();
        let mut bytes = vec![0x20u8, body.len() as u8];
        bytes.extend_from_slice(&body);
        let out = dec.push(&bytes);
        assert_eq!(out.len(), 1, "garbage={garbage:?} 应解出一帧");
        match &out[0] {
            Ok(Packet::ConnAck(ack)) => {
                assert_eq!(ack.code, 0);
                assert_eq!(ack.payload, garbage, "尾包字节必须原样保留");
            }
            other => panic!("garbage={garbage:?} 期望 ConnAck，实际 {other:?}"),
        }
    }
}

/// 客户端层：CONNACK 截断后连接关闭 -> connect 返回 Err，不 panic、不挂死
#[tokio::test]
async fn d1_connack_tail_truncated_then_close_connect_err() {
    let behavior = BrokerBehavior {
        raw_connack_prefix_then_close: Some(vec![0x20, 0x05, 0x00, 0x00]),
        ..Default::default()
    };
    let broker = ScriptedBroker::start(behavior).await;
    let mut client = MqttClient::new();
    let err = client
        .connect(b2_connect_opts(broker.addr()))
        .await
        .expect_err("截断 CONNACK 应失败");
    assert!(matches!(err, ImError::Transport(_)), "实际 {err:?}");
    assert_eq!(broker.connect_count(), 1, "broker 应恰好收到一次 CONNECT");
}

/// 会话层：非法 protobuf 尾包 -> ImError::Protocol（含「CONNACK 尾包解码失败」），不 panic
#[tokio::test]
async fn d1_session_connack_tail_invalid_pb_maps_protocol() {
    // 0x00 -> 字段号 0；0x80 -> varint 截断；0x0F -> wire type 7 非法
    for garbage in [vec![0x00u8], vec![0x80], vec![0x0F]] {
        let server = MockServer::start();
        let broker = common::MockBroker::start(common::BrokerConfig {
            connack_payload: garbage.clone(),
            ..common::BrokerConfig::default()
        })
        .await;
        let result = connect_session_via(&server, broker.addr(), "B2-secret").await;
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("garbage={garbage:?} 非法尾包应失败"),
        };
        match err {
            ImError::Protocol(reason) => assert!(
                reason.contains("CONNACK 尾包解码失败"),
                "garbage={garbage:?} 实际 {reason}"
            ),
            other => panic!("garbage={garbage:?} 期望 Protocol，实际 {other:?}"),
        }
    }
}

/// 会话层：尾包只含未知字段 -> 按缺省语义成功，已知字段全 0/空，原始字节保留
#[tokio::test]
async fn d1_session_connack_tail_unknown_fields_defaults() {
    let server = MockServer::start();
    let broker = common::MockBroker::start(common::BrokerConfig {
        connack_payload: vec![0x78, 0x2A], // 字段 15 varint 42（ConnectAckPayload 未知字段）
        ..common::BrokerConfig::default()
    })
    .await;
    let session = connect_session_via(&server, broker.addr(), "B2-secret")
        .await
        .expect("未知字段尾包应按缺省语义成功");
    assert_eq!(session.conn_ack().payload, vec![0x78, 0x2A], "原始尾包保留");
    assert_eq!(
        *session.connect_ack_payload(),
        ConnectAckPayload::default(),
        "未知字段不得污染已知字段，应全缺省"
    );
}

/// 会话层：空尾包 -> 成功且 ConnectAckPayload 全缺省（缺省语义明确）
#[tokio::test]
async fn d1_session_connack_tail_empty_defaults() {
    let server = MockServer::start();
    let broker = common::MockBroker::start(common::BrokerConfig::default()).await;
    let session = connect_session_via(&server, broker.addr(), "B2-secret")
        .await
        .expect("空尾包应成功");
    assert_eq!(session.conn_ack().code, 0);
    assert!(session.conn_ack().payload.is_empty());
    assert_eq!(*session.connect_ack_payload(), ConnectAckPayload::default());
}

// ---------------------------------------------------------------------------
// D2 PUBACK 尾包分支
// ---------------------------------------------------------------------------

/// errorCode 非 0 -> ImError::Server(u8) 透传；code 后跟垃圾字节也不得尝试解密
#[tokio::test]
async fn d2_request_error_code_passthrough_and_display() {
    let cases: [(u8, Vec<u8>); 6] = [
        (1, Vec::new()),
        (99, Vec::new()),
        (245, Vec::new()),
        (254, Vec::new()),
        (245, vec![0xFF, 0xFF]), // code 非 0 + 不可解密尾巴 -> 仍透传 code
        (99, vec![0x01, 0x02]),
    ];
    for (code, tail) in cases {
        let mut extra = vec![code];
        extra.extend_from_slice(&tail);
        let broker = common::MockBroker::start(common::BrokerConfig {
            puback_extra: extra,
            ..common::BrokerConfig::default()
        })
        .await;
        let session = make_session_with_broker(&broker, "B2-secret").await;
        let err = session
            .request("MP", b"req")
            .await
            .expect_err("非 0 errorCode 应失败");
        assert_eq!(err, ImError::Server(code), "code={code} tail={tail:?}");
        if code == 245 {
            assert!(err.to_string().contains("用户被封"), "实际 {}", err);
        }
        if code == 254 {
            assert!(err.to_string().contains("未实现"), "实际 {}", err);
        }
        if code == 99 {
            assert!(
                err.to_string().contains("服务端错误"),
                "未知码应落通用文案: {}",
                err
            );
        }
    }
}

/// code=0 但响应体用错误 key 加密（合法长度）-> 解密失败 -> Auth(TokenExpired)
#[tokio::test]
async fn d2_request_wrong_key_ciphertext_maps_token_expired() {
    // 变体 1：合法长度但 key 不对（模拟服务端换钥）
    let response = aes::encrypt(b"B2-resp", "B2-OTHER-secret", aes::current_hour());
    let mut extra = vec![0x00];
    extra.extend_from_slice(&response);
    let broker = common::MockBroker::start(common::BrokerConfig {
        puback_extra: extra,
        ..common::BrokerConfig::default()
    })
    .await;
    let session = make_session_with_broker(&broker, "B2-secret").await;
    let err = session.request("MP", b"req").await.expect_err("错钥应失败");
    assert_eq!(err, ImError::Auth(AuthError::TokenExpired), "实际 {err:?}");

    // 变体 2：短垃圾（不足一个块）
    let broker = common::MockBroker::start(common::BrokerConfig {
        puback_extra: vec![0x00, 0x01, 0x02],
        ..common::BrokerConfig::default()
    })
    .await;
    let session = make_session_with_broker(&broker, "B2-secret").await;
    let err = session
        .request("MP", b"req")
        .await
        .expect_err("垃圾体应失败");
    assert_eq!(err, ImError::Auth(AuthError::TokenExpired), "实际 {err:?}");
}

/// key 选择按 topic 矩阵：GETTOKEN 用默认 key，其它用 session secret，双向错配都失败
#[tokio::test]
async fn d2_request_key_selection_matrix_by_topic() {
    let cases = [
        (GETTOKEN_TOPIC, "", true),           // GETTOKEN + 默认 key -> 可解
        (GETTOKEN_TOPIC, "B2-secret", false), // GETTOKEN + session secret -> 错配失败
        ("MP", "B2-secret", true),            // MP + session secret -> 可解
        ("MP", "", false),                    // MP + 默认 key -> 错配失败
    ];
    for (topic, body_key, expect_ok) in cases {
        let body = aes::encrypt(b"B2-body", body_key, aes::current_hour());
        let mut extra = vec![0x00];
        extra.extend_from_slice(&body);
        let broker = common::MockBroker::start(common::BrokerConfig {
            puback_extra: extra,
            ..common::BrokerConfig::default()
        })
        .await;
        let session = make_session_with_broker(&broker, "B2-secret").await;
        match session.request(topic, b"req").await {
            Ok(Some(plain)) => {
                assert!(expect_ok, "{topic} key={body_key:?} 应可解密");
                assert_eq!(plain.as_ref(), &b"B2-body"[..], "{topic} 明文回填");
            }
            Ok(None) => panic!("{topic} key={body_key:?} 不应返回 None"),
            Err(ImError::Auth(AuthError::TokenExpired)) => {
                assert!(!expect_ok, "{topic} key={body_key:?} 不应失败");
            }
            Err(other) => panic!("{topic} key={body_key:?} 意外错误 {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// D3 Pending 表
// ---------------------------------------------------------------------------

/// 分配器：1..=0xffff 后回绕到 1（65535 次分配纯内存，毫秒级）
#[test]
fn d3_packet_id_allocator_wraps_ffff_to_one() {
    let mut alloc = PacketIdAllocator::new();
    assert_eq!(alloc.next_id(|_| false).expect("分配"), 1, "首分配应为 1");
    let mut last = 1u16;
    // 首分配已消耗 id=1，再取 65534 次到达 0xffff
    for _ in 1..0xffff {
        last = alloc.next_id(|_| false).expect("分配");
    }
    assert_eq!(last, 0xffff, "第 65535 次分配应为 0xffff");
    assert_eq!(
        alloc.next_id(|_| false).expect("分配"),
        1,
        "0xffff 之后必须回绕到 1"
    );
    assert_eq!(alloc.next_id(|_| false).expect("分配"), 2, "回绕后继续递增");
}

/// 超时清理后迟到 PUBACK：不 panic、不误配到新请求；新请求拿到自己的响应体
#[tokio::test]
async fn d3_late_puback_after_timeout_not_mispaired() {
    let broker = ScriptedBroker::start(BrokerBehavior {
        puback_extra: vec![0xBE, 0xEF],
        ..Default::default()
    })
    .await;
    let mut opts = b2_connect_opts(broker.addr());
    opts.publish_timeout = Duration::from_millis(150);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");

    // 1) 首次发布无 PUBACK -> 超时，Pending 清理
    let err = client.publish("MP", b"req-1", 1).await.expect_err("应超时");
    assert_eq!(err, ImError::Timeout);
    assert_eq!(client.pending_count(), 0, "超时后 Pending 必须清理");

    // 2) 注入迟到 PUBACK（packet_id=1）-> 静默丢弃，不影响连接
    let late = encode(&Packet::PubAck(PubAck {
        packet_id: 1,
        extra: vec![0xDE, 0xAD],
    }));
    assert!(broker.inject_raw(late), "注入迟到 PUBACK");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(client.is_connected(), "迟到 PUBACK 不应影响连接");
    assert_eq!(client.pending_count(), 0);

    // 3) 新请求（packet_id=2）开启自动回包 -> 拿到自己的响应体而非迟到的 0xDEAD
    broker.set_auto_puback(true);
    let resp = client.publish("MP", b"req-2", 1).await.expect("第二次发布");
    assert_eq!(resp.as_ref(), &[0xBE, 0xEF], "新请求应配到自己的 PUBACK");
    assert_ne!(resp.as_ref(), &[0xDE, 0xAD], "不得误配迟到响应体");
    assert_eq!(client.pending_count(), 0);

    // broker 侧两次 PUBLISH 的 packet_id 应为 1、2（分配器不回收）
    let frames = broker.received_frames();
    let ids: Vec<Option<u16>> = frames
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP" => Some(p.packet_id),
            _ => None,
        })
        .collect();
    assert_eq!(ids, vec![Some(1), Some(2)], "实际 ids={ids:?}");
}

/// 错误 packet_id 的 PUBACK 不得完成在途请求；正确 id 到达才完成
#[tokio::test]
async fn d3_puback_with_wrong_id_does_not_complete_request() {
    let broker = ScriptedBroker::start(BrokerBehavior::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(b2_connect_opts(broker.addr()))
        .await
        .expect("CONNECT");
    let client = Arc::new(client);

    let cl = client.clone();
    let handle = tokio::spawn(async move { cl.publish("MP", b"req", 1).await });
    assert!(
        wait_until(Duration::from_secs(1), || broker.publish_count() >= 1).await,
        "broker 应收到 PUBLISH"
    );

    // 错误 id=2 的 PUBACK -> 请求不得完成
    assert!(broker.inject_raw(encode(&Packet::PubAck(PubAck {
        packet_id: 2,
        extra: vec![0x99],
    }))));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        !handle.is_finished(),
        "错误 packet_id 的 PUBACK 不应完成请求"
    );

    // 正确 id=1 到达 -> 完成，响应体为该 PUBACK 的 extra
    assert!(broker.inject_raw(encode(&Packet::PubAck(PubAck {
        packet_id: 1,
        extra: vec![0x77],
    }))));
    let resp = tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .expect("应完成")
        .expect("join")
        .expect("publish");
    assert_eq!(resp.as_ref(), &[0x77]);
    assert_eq!(client.pending_count(), 0, "完成后 Pending 应清空");
}

/// 并发发布 + 乱序回包：按 packet_id 严格配对，不串包
#[tokio::test]
async fn d3_concurrent_publishes_pair_by_id_under_reorder() {
    let broker = ScriptedBroker::start(BrokerBehavior::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(b2_connect_opts(broker.addr()))
        .await
        .expect("CONNECT");
    let client = Arc::new(client);

    let c1 = client.clone();
    let h1 = tokio::spawn(async move { c1.publish("MP", b"req-1", 1).await });
    let c2 = client.clone();
    let h2 = tokio::spawn(async move { c2.publish("MP", b"req-2", 1).await });
    assert!(
        wait_until(Duration::from_secs(1), || broker.publish_count() >= 2).await,
        "broker 应收到两个 PUBLISH"
    );

    // 从 broker 记录帧反推 payload -> packet_id 映射（不假设分配顺序）
    let frames = broker.received_frames();
    let id_of = |payload: &[u8]| -> u16 {
        frames
            .iter()
            .find_map(|p| match p {
                Packet::Publish(p) if p.payload == payload => p.packet_id,
                _ => None,
            })
            .expect("应找到对应 PUBLISH")
    };
    let id1 = id_of(b"req-1");
    let id2 = id_of(b"req-2");
    assert_ne!(id1, id2, "两个在途请求不得共用 packet_id");

    // 乱序回包：先回 req-2 的 id，再回 req-1 的 id
    assert!(broker.inject_raw(encode(&Packet::PubAck(PubAck {
        packet_id: id2,
        extra: vec![0xB2],
    }))));
    assert!(broker.inject_raw(encode(&Packet::PubAck(PubAck {
        packet_id: id1,
        extra: vec![0xB1],
    }))));

    let r1 = tokio::time::timeout(Duration::from_secs(1), h1)
        .await
        .expect("req-1 应完成")
        .expect("join")
        .expect("publish");
    let r2 = tokio::time::timeout(Duration::from_secs(1), h2)
        .await
        .expect("req-2 应完成")
        .expect("join")
        .expect("publish");
    assert_eq!(r1.as_ref(), &[0xB1], "req-1 必须拿到自己 id 的响应体");
    assert_eq!(r2.as_ref(), &[0xB2], "req-2 必须拿到自己 id 的响应体");
    assert_eq!(client.pending_count(), 0);
}

/// 端到端回绕：65536 次 QoS1 发布，packet_id 序列 1..=0xffff 后回绕 1，全程不串包
#[tokio::test]
async fn d3_end_to_end_packet_id_wrap_ffff_to_one() {
    let behavior = BrokerBehavior {
        puback_extra: vec![0x00],
        ..Default::default()
    };
    behavior.auto_puback.store(true, Ordering::SeqCst);
    let broker = ScriptedBroker::start(behavior).await;
    let mut client = MqttClient::new();
    client
        .connect(b2_connect_opts(broker.addr()))
        .await
        .expect("CONNECT");

    for i in 0..=0xffffu16 {
        let resp = client
            .publish("MP", b"wrap", 1)
            .await
            .unwrap_or_else(|e| panic!("第 {i} 次发布失败: {e:?}"));
        assert_eq!(resp.as_ref(), &[0x00]);
    }
    assert_eq!(client.pending_count(), 0, "全程结束后 Pending 应为空");
    assert!(client.is_connected());

    let frames = broker.received_frames();
    // 只统计 PUBLISH 帧（broker 记录还含 CONNECT/PINGREQ）
    let publishes: Vec<u16> = frames
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) => Some(p.packet_id.expect("QoS1 必有 packet_id")),
            _ => None,
        })
        .collect();
    assert_eq!(publishes.len(), 65536, "broker 应收到 65536 个 PUBLISH");
    let id_at = |i: usize| -> u16 { publishes[i] };
    assert_eq!(id_at(0), 1);
    assert_eq!(id_at(1), 2);
    assert_eq!(id_at(0xfffe), 0xffff, "第 65535 次应为 0xffff");
    assert_eq!(id_at(0xffff), 1, "第 65536 次应回绕到 1（复用不串包）");
}

// ---------------------------------------------------------------------------
// D4 keepalive 半开
// ---------------------------------------------------------------------------

/// PINGRESP 及时 -> 连接保持，无重连/断开事件
#[tokio::test]
async fn d4_pingresp_in_time_keeps_connection() {
    let broker = ScriptedBroker::start(BrokerBehavior::default()).await; // ping All
    let mut opts = b2_connect_opts(broker.addr());
    opts.ping_interval = Duration::from_millis(100);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");

    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(client.is_connected(), "PINGRESP 及时不应判半开");
    assert_eq!(broker.connect_count(), 1, "不应发生重连");
    assert!(
        broker.ping_count() >= 2,
        "应已发出多次 PINGREQ，实际 {}",
        broker.ping_count()
    );
    let events = drain_events(&mut client);
    assert!(
        !events.iter().any(|e| matches!(
            e,
            ClientEvent::Reconnecting { .. } | ClientEvent::Disconnected
        )),
        "不应有重连/断开事件: {events:?}"
    );
}

/// 连续 2 次无 PINGRESP（而非 1 次）才判半开断开并重连
#[tokio::test]
async fn d4_half_open_after_two_misses_triggers_reconnect() {
    let behavior = BrokerBehavior {
        ping_mode: PingMode::None,
        ..Default::default()
    };
    let broker = ScriptedBroker::start(behavior).await;
    let mut opts = b2_connect_opts(broker.addr());
    opts.ping_interval = Duration::from_millis(100);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");

    let ev = wait_for_event(&mut client, Duration::from_secs(3), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    assert!(ev.is_some(), "连续 2 次无 PINGRESP 应触发重连");
    assert!(
        broker.ping_count() >= 2,
        "半开判定前应至少发出 2 次 PINGREQ（阈值=2 而非 1），实际 {}",
        broker.ping_count()
    );

    let conn = wait_for_event(&mut client, Duration::from_secs(3), |e| {
        matches!(e, ClientEvent::Connected(_))
    })
    .await;
    assert!(conn.is_some(), "半开断开后应自动重连成功");
    assert!(broker.connect_count() >= 2, "broker 应收到第二次 CONNECT");
}

/// 中途收到一次 PINGRESP 应重置半开计数：断开前应发出 4 次 PINGREQ（丢、中、丢、丢）
#[tokio::test]
async fn d4_pingresp_resets_miss_counter() {
    let behavior = BrokerBehavior {
        ping_mode: PingMode::OnlyNth(2), // 只响应第 2 次 PINGREQ
        ..Default::default()
    };
    let broker = ScriptedBroker::start(behavior).await;
    let mut opts = b2_connect_opts(broker.addr());
    opts.ping_interval = Duration::from_millis(100);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");

    let ev = wait_for_event(&mut client, Duration::from_secs(3), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    assert!(ev.is_some(), "两次连续丢失后仍应判半开");
    assert!(
        broker.ping_count() >= 4,
        "PINGRESP 重置计数：断开前应已发 4 次 PINGREQ（1丢/2中/3丢/4丢），实际 {}。\
         若只发 3 次即断开，说明响应未重置计数",
        broker.ping_count()
    );
}

// ---------------------------------------------------------------------------
// D5 重连退避序列
// ---------------------------------------------------------------------------

/// 纯函数统计：退避表 1,2,4,8,16,30；200 次采样全部落在 ±20% 且抖动实际生效；超表长钳 30s
#[test]
fn d5_reconnect_backoff_table_jitter_bounds_statistical() {
    assert_eq!(RECONNECT_BACKOFF_SECS, [1, 2, 4, 8, 16, 30]);
    assert_eq!(RECONNECT_JITTER_RATIO, 0.2);
    for attempt in 0..6u32 {
        assert_eq!(
            reconnect_base_secs(attempt),
            RECONNECT_BACKOFF_SECS[attempt as usize],
            "attempt={attempt}"
        );
        let base_ms = reconnect_base_secs(attempt) as f64 * 1000.0;
        let lo = base_ms * (1.0 - RECONNECT_JITTER_RATIO);
        let hi = base_ms * (1.0 + RECONNECT_JITTER_RATIO);
        let mut min = u64::MAX;
        let mut max = 0u64;
        for _ in 0..200 {
            let ms = reconnect_delay(attempt).as_millis() as u64;
            assert!(
                (ms as f64) >= lo - 1.0 && (ms as f64) <= hi + 1.0,
                "attempt={attempt} delay={ms}ms 不在 [{lo},{hi}]ms"
            );
            min = min.min(ms);
            max = max.max(ms);
        }
        assert!(
            max.saturating_sub(min) >= 5,
            "attempt={attempt} 200 次采样跨度 {max}-{min}ms，抖动应实际生效"
        );
    }
    assert_eq!(reconnect_base_secs(6), 30, "超出表长按最后一档 30s");
    assert_eq!(reconnect_base_secs(u32::MAX), 30);
}

/// 真实路径：断线后 Reconnecting 事件的前两档延迟落在 1s/2s ±20%（不真等 30s）
#[tokio::test]
async fn d5_reconnect_event_delays_first_two_attempts_in_bounds() {
    let behavior = BrokerBehavior {
        drop_after_connack: true,
        refuse_after_first: true,
        ..Default::default()
    };
    let broker = ScriptedBroker::start(behavior).await;
    let mut opts = b2_connect_opts(broker.addr());
    opts.max_reconnect_attempts = 2;
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("首次 CONNECT");

    let disc = wait_for_event(&mut client, Duration::from_secs(2), |e| {
        matches!(e, ClientEvent::Disconnected)
    })
    .await;
    assert!(disc.is_some(), "broker 关闭后应收到 Disconnected");

    let e0 = wait_for_event(&mut client, Duration::from_secs(2), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    match e0 {
        Some(ClientEvent::Reconnecting { attempt, delay_ms }) => {
            assert_eq!(attempt, 0);
            assert!(
                (800..=1200).contains(&delay_ms),
                "attempt0 退避应 1s±20%，实际 {delay_ms}ms"
            );
        }
        other => panic!("期望 Reconnecting{{0}}，实际 {other:?}"),
    }

    let e1 = wait_for_event(&mut client, Duration::from_secs(4), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    match e1 {
        Some(ClientEvent::Reconnecting { attempt, delay_ms }) => {
            assert_eq!(attempt, 1);
            assert!(
                (1600..=2400).contains(&delay_ms),
                "attempt1 退避应 2s±20%，实际 {delay_ms}ms"
            );
        }
        other => panic!("期望 Reconnecting{{1}}，实际 {other:?}"),
    }

    // max_reconnect_attempts=2 -> 不再有第三次重连事件
    let more = wait_for_event(&mut client, Duration::from_millis(1500), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    assert!(more.is_none(), "达到上限后不应继续重连: {more:?}");
}

// ---------------------------------------------------------------------------
// D6 login_pwd 契约
// ---------------------------------------------------------------------------

/// 请求体字节级全等：{mobile,password,clientId,platform=7}，多字段/少字段/改名都算违约
#[tokio::test]
async fn d6_login_pwd_request_body_exact_contract() {
    let server = MockServer::start();
    let token = common::synthetic_token("B2-strToken", "B2-secret", "B2-db");
    let mock = server.mock(|when, then| {
        when.method(POST)
            .path("/login_pwd")
            .body(r#"{"mobile":"B2-mobile","password":"B2-password","clientId":"B2-client","platform":7}"#);
        then.status(200).json_body(json!({
            "code": 0,
            "message": "success",
            "result": {
                "userId": "B2-user",
                "token": token,
                "userName": "B2-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let result = login_pwd(&cfg, &cred).await.expect("登录应成功");
    assert_eq!(result.user_id, "B2-user");
    assert_eq!(result.im_token.str_token, "B2-strToken");
    assert_eq!(result.im_token.secret, "B2-secret");
    assert_eq!(result.im_token.db_secret, "B2-db");
    mock.assert(); // 恰好一次命中（含 body 全等匹配）
}

/// 非 200 -> ImError::Transport 且文案含 HTTP 状态码、不含口令
#[tokio::test]
async fn d6_login_pwd_non_200_maps_transport_without_secret() {
    for status in [500u16, 404, 401] {
        let server = MockServer::start();
        let mock = server.mock(|when, then| {
            when.method(POST).path("/login_pwd");
            then.status(status).body("upstream error");
        });
        let cfg = session_config(server.base_url(), 1883);
        let cred = Cred::new("B2-mobile", "B2-SECRET-password", "B2-client");
        let err = login_pwd(&cfg, &cred).await.expect_err("非 200 应失败");
        match err {
            ImError::Transport(reason) => {
                assert!(
                    reason.contains(&format!("HTTP {status}")),
                    "status={status} 实际 {reason}"
                );
                assert!(
                    !reason.contains("B2-SECRET-password"),
                    "错误文案不得含口令: {reason}"
                );
            }
            other => panic!("status={status} 期望 Transport，实际 {other:?}"),
        }
        mock.assert();
    }
}

/// 响应非 0 code -> ImError::Protocol（app-server 码空间独立于 im-server）
#[tokio::test]
async fn d6_login_pwd_code_nonzero_maps_protocol() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 230,
            "message": "密码错误次数过多",
            "result": null
        }));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("非 0 code 应失败");
    match err {
        ImError::Protocol(reason) => {
            assert!(reason.contains("code=230"), "实际 {reason}");
            assert!(
                reason.contains("密码错误次数过多"),
                "应携带 message: {reason}"
            );
        }
        other => panic!("期望 Protocol，实际 {other:?}"),
    }
    mock.assert();
}

/// code=0 但缺 result -> ImError::Protocol
#[tokio::test]
async fn d6_login_pwd_missing_result_maps_protocol() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200)
            .json_body(json!({"code": 0, "message": "ok"}));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("缺 result 应失败");
    match err {
        ImError::Protocol(reason) => assert!(reason.contains("result"), "实际 {reason}"),
        other => panic!("期望 Protocol，实际 {other:?}"),
    }
    mock.assert();
}

/// 响应不是合法 JSON -> ImError::Protocol，不 panic
#[tokio::test]
async fn d6_login_pwd_malformed_json_maps_protocol() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).body("<html>gateway timeout</html>");
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("非 JSON 应失败");
    match err {
        ImError::Protocol(reason) => assert!(reason.contains("不是合法 JSON"), "实际 {reason}"),
        other => panic!("期望 Protocol，实际 {other:?}"),
    }
    mock.assert();
}

/// token 两段（缺 db_secret）-> 成功且 db_secret 为空串（与服务端一致）
#[tokio::test]
async fn d6_login_pwd_token_without_db_secret_ok() {
    let server = MockServer::start();
    let token = craft_token("B2-strToken-2seg|B2-secret-2seg", aes::current_hour());
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {"userId": "B2-user", "token": token, "userName": "B2-name"}
        }));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let result = login_pwd(&cfg, &cred).await.expect("两段 token 应成功");
    assert_eq!(result.im_token.str_token, "B2-strToken-2seg");
    assert_eq!(result.im_token.secret, "B2-secret-2seg");
    assert_eq!(result.im_token.db_secret, "", "缺 db_secret 应为空串");
    mock.assert();
}

/// token 单段（三段缺失）-> ImError::Protocol，不 panic
#[tokio::test]
async fn d6_login_pwd_token_single_segment_maps_protocol() {
    let server = MockServer::start();
    let token = craft_token("B2-only-strToken", aes::current_hour());
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {"userId": "B2-user", "token": token, "userName": "B2-name"}
        }));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("单段 token 应失败");
    assert!(matches!(err, ImError::Protocol(_)), "实际 {err:?}");
    mock.assert();
}

/// 过期 token（hour-25 加密）-> ImError::Auth(TokenExpired)
#[tokio::test]
async fn d6_login_pwd_token_expired_maps_auth_token_expired() {
    let server = MockServer::start();
    let enc_hour = aes::current_hour().saturating_sub(25);
    let token = craft_token("B2-strToken-exp|B2-secret-exp|B2-db", enc_hour);
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {"userId": "B2-user", "token": token, "userName": "B2-name"}
        }));
    });
    let cfg = session_config(server.base_url(), 1883);
    let cred = Cred::new("B2-mobile", "B2-password", "B2-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("过期 token 应失败");
    assert_eq!(err, ImError::Auth(AuthError::TokenExpired), "实际 {err:?}");
    mock.assert();
}

// ---------------------------------------------------------------------------
// D7 build_connect_password 黄金 token 字节全等
// ---------------------------------------------------------------------------

/// 对 fixtures/aes.json 黄金 token：build_connect_password 输出与同 hour 的
/// aes::encrypt(strToken, secret) 字节全等；可用 session secret 解回；默认 key 不可解
#[test]
fn d7_build_connect_password_golden_token_byte_exact() {
    let fx = aes_fixture();
    let hour = fx["fixed_hour"].as_u64().expect("fixed_hour") as u32;
    for key in ["full", "no_db_secret"] {
        let entry = &fx["tokens"][key];
        let b64 = entry["b64"].as_str().expect("tokens b64");
        let plain_text = entry["plaintext"].as_str().expect("tokens plaintext");

        // 黄金 token 可用默认 key 在 fixed_hour 解出，明文逐字符一致
        let raw = STANDARD.decode(b64).expect("黄金 token base64 合法");
        let plain = aes::decrypt(&raw, "", hour, true).expect("黄金 token 默认 key 可解");
        assert_eq!(
            String::from_utf8(plain).expect("utf8"),
            plain_text,
            "{key} 黄金明文一致"
        );

        // 由黄金明文构造 ImToken（strToken|secret|dbSecret）
        let mut parts = plain_text.splitn(3, '|');
        let str_token = parts.next().expect("str_token");
        let secret = parts.next().expect("secret");
        let db_secret = parts.next().unwrap_or("");
        let token = ImToken {
            str_token: str_token.to_string(),
            secret: secret.to_string(),
            db_secret: db_secret.to_string(),
        };

        // WF-CUSTOM: 用可注入 hour 的变体固定时钟，消除小时翻转窗口的断言跳过 [B7]
        let password = build_connect_password_at(&token, hour);
        assert_eq!(
            password,
            aes::encrypt(str_token.as_bytes(), secret, hour),
            "{key} 输出必须与同 hour 加密结果字节全等"
        );
        assert_eq!(
            aes::decrypt(&password, secret, hour, true).as_deref(),
            Some(str_token.as_bytes()),
            "{key} 可用 session secret 解回 strToken"
        );
        assert_eq!(
            aes::decrypt(&password, "", hour, true),
            None,
            "{key} 不得用默认 key 解密（必须用 session secret）"
        );
    }
}

// ---------------------------------------------------------------------------
// D8 凭据卫生
// ---------------------------------------------------------------------------

/// Cred Debug（含 {:#?}）不泄漏 password 明文；mobile 只留前 3 位；派生 Debug 同样脱敏
#[test]
fn d8_cred_debug_redacts_password_mobile_and_store() {
    let cred = Cred::new("13800138000", "B2-SECRET-marker-password", "B2-client-0001");
    for dbg in [format!("{cred:?}"), format!("{cred:#?}")] {
        assert!(dbg.contains("138***"), "mobile 只保留前 3 位: {dbg}");
        assert!(!dbg.contains("13800138000"), "完整 mobile 不得出现: {dbg}");
        assert!(
            !dbg.contains("B2-SECRET-marker"),
            "password 明文不得出现: {dbg}"
        );
        assert!(dbg.contains("***"), "password 应显示 ***: {dbg}");
        assert!(
            dbg.contains("B2-client-0001"),
            "client_id 非机密可显示: {dbg}"
        );
    }
    let mut store = InMemoryCredStore::new();
    store.set(cred);
    let store_dbg = format!("{store:?}");
    assert!(
        !store_dbg.contains("B2-SECRET-marker"),
        "派生 Debug 不得泄漏嵌套凭据: {store_dbg}"
    );
}

/// ImToken Debug（含 {:#?}）：secret/db_secret/完整 str_token 不出现，仅前 6 字符 + "..."
#[test]
fn d8_im_token_debug_redacted_normal_and_pretty() {
    let token = ImToken {
        str_token: "B2-strToken-abcdef123456".to_string(),
        secret: "B2-SECRET-secret".to_string(),
        db_secret: "B2-SECRET-db".to_string(),
    };
    for dbg in [format!("{token:?}"), format!("{token:#?}")] {
        assert!(!dbg.contains("B2-SECRET-secret"), "secret 不得出现: {dbg}");
        assert!(!dbg.contains("B2-SECRET-db"), "db_secret 不得出现: {dbg}");
        assert!(
            !dbg.contains("B2-strToken-abcdef123456"),
            "完整 str_token 不得出现: {dbg}"
        );
        assert!(dbg.contains("***"), "secret/db_secret 应显示 ***: {dbg}");
        assert!(
            dbg.contains("B2-str..."),
            "str_token 只显示前 6 字符: {dbg}"
        );
    }
}

/// LoginResult / ConnectOpts Debug：token、im_token 密钥、AES password 字节均不出现
#[test]
fn d8_login_result_and_connect_opts_debug_redacted() {
    let login = LoginResult {
        user_id: "B2-user".to_string(),
        token: "B2-SECRET-token".to_string(),
        user_name: "B2-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "B2-strToken-abcdef123456".to_string(),
            secret: "B2-SECRET-secret".to_string(),
            db_secret: "B2-SECRET-db".to_string(),
        },
    };
    for dbg in [format!("{login:?}"), format!("{login:#?}")] {
        assert!(!dbg.contains("B2-SECRET-token"), "token 不得出现: {dbg}");
        assert!(!dbg.contains("B2-SECRET-secret"), "secret 不得出现: {dbg}");
        assert!(!dbg.contains("B2-SECRET-db"), "db_secret 不得出现: {dbg}");
    }

    let opts = ConnectOpts::new(
        "127.0.0.1".to_string(),
        1883,
        "B2-client".to_string(),
        "B2-user".to_string(),
        vec![0xDE, 0xAD, 0xBE, 0xEF],
    );
    for dbg in [format!("{opts:?}"), format!("{opts:#?}")] {
        assert!(dbg.contains("***"), "password 应显示 ***: {dbg}");
        assert!(!dbg.contains("222, 173"), "password 字节不得出现: {dbg}");
        assert!(!dbg.contains("173, 190"), "password 字节不得出现: {dbg}");
        assert!(!dbg.contains("190, 239"), "password 字节不得出现: {dbg}");
    }
}
