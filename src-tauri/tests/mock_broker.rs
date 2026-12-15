// WF-CUSTOM: T5 传输与会话状态机用例（mock broker：CONNACK 尾包/PUBACK 配对/PING/半开/超时/退避） [M1-B1]
mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{BrokerConfig, MockBroker, synthetic_token, test_connect_opts};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::{LoginResult, build_connect_password_at};
use wf_tauri_chat_lib::im::error::{AuthError, ImError};
use wf_tauri_chat_lib::im::pull::{PullType, SEEN_LRU_CAPACITY, SeenLru};
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::send::{PUSH_CONTENT_MAX_CHARS, Sent, build_text_message};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::mqtt::client::{
    ClientEvent, MqttClient, RECONNECT_BACKOFF_SECS, RECONNECT_JITTER_RATIO, reconnect_base_secs,
    reconnect_delay,
};
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, NotifyMessage, PullMessageResult,
};
use wf_tauri_chat_lib::pb::wire::{WIRE_BYTES, WIRE_VARINT, read_fields};

async fn next_event(client: &mut MqttClient, timeout: Duration) -> Option<ClientEvent> {
    tokio::time::timeout(
        timeout,
        client
            .events()
            .expect("测试未调用 take_events，事件流应存在")
            .recv(),
    )
    .await
    .ok()
    .flatten()
}

async fn wait_frame<F>(broker: &MockBroker, timeout: Duration, pred: F) -> bool
where
    F: Fn(&Packet) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if broker.received_frames().iter().any(&pred) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for<F>(client: &mut MqttClient, timeout: Duration, pred: F) -> Option<ClientEvent>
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
            Ok(Some(event)) if pred(&event) => return Some(event),
            Ok(Some(_)) => continue,
            Ok(None) => return None,
            Err(_) => return None,
        }
    }
}

/// CONNACK 尾包（ConnectAckPayload）原样保留并可解码；CONNECT 字段与入参一致。
#[tokio::test]
async fn connect_receives_connack_with_tail() {
    let payload = ConnectAckPayload {
        msg_head: 42,
        friend_head: 7,
        friend_rq_head: 8,
        setting_head: 9,
        node_addr: "SYNTH-node".to_string(),
        node_port: 1883,
        server_time: 1_234_567_890,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: payload.clone(),
        ..BrokerConfig::default()
    })
    .await;
    let password = vec![0xAA, 0xBB, 0xCC];
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), password.clone()))
        .await
        .expect("CONNACK code=0 应成功");
    assert_eq!(ack.code, 0);
    assert_eq!(ack.payload, payload, "CONNACK 尾包必须原样保留");
    let decoded = ConnectAckPayload::decode(&ack.payload).expect("尾包解码");
    assert_eq!(decoded.msg_head, 42);
    assert_eq!(decoded.node_addr, "SYNTH-node");
    assert_eq!(decoded.node_port, 1883);
    assert_eq!(decoded.server_time, 1_234_567_890);

    let frames = broker.received_frames();
    let connect = frames
        .iter()
        .find_map(|p| match p {
            Packet::Connect(c) => Some(c),
            _ => None,
        })
        .expect("broker 应收到 CONNECT");
    assert_eq!(connect.client_id, "SYNTH-client");
    assert_eq!(connect.username.as_deref(), Some("SYNTH-user"));
    assert_eq!(connect.password.as_deref(), Some(password.as_slice()));
    assert_eq!(connect.keepalive, 120);
    assert!(connect.clean_session);
}

/// CONNACK 4/5 -> Auth(BadSecret)
#[tokio::test]
async fn connack_code_4_and_5_map_bad_secret() {
    for code in [4u8, 5u8] {
        let broker = MockBroker::start(BrokerConfig {
            connack_code: code,
            ..BrokerConfig::default()
        })
        .await;
        let mut client = MqttClient::new();
        let err = client
            .connect(test_connect_opts(broker.addr(), vec![0x01]))
            .await
            .expect_err("CONNACK 拒绝应失败");
        assert_eq!(err, ImError::Auth(AuthError::BadSecret), "code={code}");
    }
}

/// 其他非 0 CONNACK 码映射 Protocol/Transport/Auth 合理错误
#[tokio::test]
async fn connack_other_codes_map_protocol_or_transport() {
    let cases: [(u8, ImError); 6] = [
        (1, ImError::Protocol("CONNACK 拒绝码 1".to_string())),
        (2, ImError::Protocol("CONNACK 拒绝码 2".to_string())),
        (3, ImError::Transport("CONNACK 服务不可用 3".to_string())),
        (6, ImError::Protocol("CONNACK 拒绝码 6".to_string())),
        (7, ImError::Auth(AuthError::TokenExpired)),
        (8, ImError::Auth(AuthError::BadSecret)),
    ];
    for (code, expected) in cases {
        let broker = MockBroker::start(BrokerConfig {
            connack_code: code,
            ..BrokerConfig::default()
        })
        .await;
        let mut client = MqttClient::new();
        let err = client
            .connect(test_connect_opts(broker.addr(), vec![0x01]))
            .await
            .expect_err("CONNACK 拒绝应失败");
        assert_eq!(err, expected, "code={code}");
    }
}

/// QoS1 publish 以 packetId 配对 PUBACK 尾包，回填响应体
#[tokio::test]
async fn publish_qos1_pairs_puback_extra() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: vec![0x00, 0xAA, 0xBB],
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let resp = client.publish("MP", b"req", 1).await.expect("PUBACK");
    assert_eq!(resp.as_ref(), &[0x00, 0xAA, 0xBB]);

    let frames = broker.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 PUBLISH");
    assert_eq!(publish.qos, 1);
    assert_eq!(publish.packet_id, Some(1));
    assert_eq!(publish.payload, b"req");
    assert_eq!(client.pending_count(), 0, "PUBACK 后 Pending 应清空");
}

/// QoS0 publish 直接写出，返回空 Bytes，不占 Pending 表
#[tokio::test]
async fn publish_qos0_returns_empty() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let resp = client.publish("MN", b"x", 0).await.expect("QoS0");
    assert!(resp.is_empty());
    assert_eq!(client.pending_count(), 0);
    assert!(
        wait_frame(&broker, Duration::from_secs(1), |p| matches!(
            p,
            Packet::Publish(publish) if publish.topic == "MN"
        ))
        .await,
        "broker 应收到 PUBLISH"
    );
    let frames = broker.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            Packet::Publish(p) if p.topic == "MN" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 PUBLISH");
    assert_eq!(publish.qos, 0);
    assert_eq!(publish.packet_id, None);
}

/// publish 超时 -> Err(Timeout) 且清理 Pending 表项
#[tokio::test]
async fn publish_timeout_clears_pending() {
    let broker = MockBroker::start(BrokerConfig {
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.publish_timeout = Duration::from_millis(100);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");
    let err = client.publish("MP", b"req", 1).await.expect_err("应超时");
    assert_eq!(err, ImError::Timeout);
    assert_eq!(client.pending_count(), 0, "超时后 Pending 表项必须清理");
    assert!(client.is_connected(), "超时不应断开连接");
}

/// keepalive 每 ping_interval 发 PINGREQ；收到 PINGRESP 则重置半开计数
#[tokio::test]
async fn keepalive_sends_pingreq_and_resets_on_pingresp() {
    let broker = MockBroker::start(BrokerConfig {
        respond_ping: true,
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    tokio::time::sleep(Duration::from_millis(180)).await;
    let pingreqs = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::PingReq))
        .count();
    assert!(pingreqs >= 1, "应至少发送 1 次 PINGREQ，实际 {pingreqs}");
    assert!(client.is_connected(), "有 PINGRESP 时不应判半开");
}

/// 连续 2 次无 PINGRESP 判半开 -> 断开并重连（broker 收到第二次 CONNECT）
#[tokio::test]
async fn half_open_after_two_missing_pingresp_triggers_reconnect() {
    let broker = MockBroker::start(BrokerConfig {
        respond_ping: false,
        ..BrokerConfig::default()
    })
    .await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.ping_interval = Duration::from_millis(50);
    opts.max_reconnect_attempts = 3;
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");

    let reconnecting = wait_for(&mut client, Duration::from_secs(2), |e| {
        matches!(e, ClientEvent::Reconnecting { .. })
    })
    .await;
    assert!(reconnecting.is_some(), "连续 2 次无 PINGRESP 应触发重连");

    let connected = wait_for(&mut client, Duration::from_secs(3), |e| {
        matches!(e, ClientEvent::Connected(_))
    })
    .await;
    assert!(connected.is_some(), "重连应成功并发出 Connected");
    assert!(broker.connect_count() >= 2, "broker 应收到第二次 CONNECT");
    let pingreqs = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::PingReq))
        .count();
    assert!(
        pingreqs >= 2,
        "半开判定前应至少发送 2 次 PINGREQ，实际 {pingreqs}"
    );
}

/// 服务端直投 PUBLISH（QoS0 明文 protobuf）转发到 events()
#[tokio::test]
async fn server_publish_forwarded_to_events() {
    let broker = MockBroker::start(BrokerConfig {
        server_publishes: vec![("MN".to_string(), vec![0x08, 0x01])],
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let event = wait_for(&mut client, Duration::from_secs(1), |e| {
        matches!(e, ClientEvent::Publish { .. })
    })
    .await
    .expect("应收到直投 PUBLISH");
    match event {
        ClientEvent::Publish { topic, payload } => {
            assert_eq!(topic, "MN");
            assert_eq!(payload.as_ref(), &[0x08, 0x01]);
        }
        other => panic!("期望 Publish，实际 {other:?}"),
    }
}

/// 读循环空闲期不忙等：100ms 内 read_polls 保持 0（无数据时 await）
#[tokio::test(flavor = "current_thread")]
async fn read_loop_does_not_busy_spin_when_idle() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    // 拉长 keepalive，确保 100ms 空闲窗口内没有 PINGRESP 干扰计数
    opts.ping_interval = Duration::from_secs(5);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.read_polls(), 0, "空闲期读循环不应自旋");
    assert!(client.is_connected());
}

/// 重连退避序列 1,2,4,8,16,30s，实际等待在 ±20% 抖动区间内
#[test]
fn reconnect_backoff_sequence() {
    assert_eq!(RECONNECT_BACKOFF_SECS, [1, 2, 4, 8, 16, 30]);
    for attempt in 0..6u32 {
        assert_eq!(
            reconnect_base_secs(attempt),
            RECONNECT_BACKOFF_SECS[attempt as usize]
        );
        let base_ms = reconnect_base_secs(attempt) * 1000;
        let delay_ms = reconnect_delay(attempt).as_millis() as u64;
        let low = (base_ms as f64 * (1.0 - RECONNECT_JITTER_RATIO)) as u64;
        let high = (base_ms as f64 * (1.0 + RECONNECT_JITTER_RATIO)) as u64;
        assert!(
            delay_ms >= low && delay_ms <= high,
            "attempt={attempt} delay={delay_ms} 不在 [{low},{high}]"
        );
    }
    assert_eq!(reconnect_base_secs(99), 30, "超出表长按最后一档 30s");
}

/// CONNECT 等待 CONNACK 超时 -> Err(Timeout)
#[tokio::test]
async fn connect_timeout_when_no_connack() {
    let broker = MockBroker::start(BrokerConfig {
        send_connack: false,
        ..BrokerConfig::default()
    })
    .await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.connect_timeout = Duration::from_millis(100);
    let mut client = MqttClient::new();
    let err = client.connect(opts).await.expect_err("无 CONNACK 应超时");
    assert_eq!(err, ImError::Timeout);
    assert_eq!(broker.connect_count(), 1);
}

/// 主动断开：发出 DISCONNECT 并通知会话层 Disconnected
#[tokio::test]
async fn disconnect_emits_disconnected() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    client.disconnect().await;
    let event = next_event(&mut client, Duration::from_secs(1)).await;
    assert_eq!(event, Some(ClientEvent::Disconnected));
    assert!(!client.is_connected());
    // WF-CUSTOM: broker 任务与读循环并发调度，用有界等待而非立即断言 [B1]
    assert!(
        wait_frame(&broker, Duration::from_secs(1), |p| matches!(
            p,
            Packet::Disconnect
        ))
        .await,
        "broker 应收到 DISCONNECT"
    );
}

/// 合成 token 仅用于测试（确保测试数据不含真实凭据）
#[test]
fn synthetic_token_is_decodable() {
    let token = synthetic_token("SYNTH-strToken", "SYNTH-secret", "SYNTH-db");
    let decoded = wf_tauri_chat_lib::crypto::token::decode_im_token(
        &token,
        wf_tauri_chat_lib::crypto::aes::current_hour(),
    )
    .expect("合成 token 应可解码");
    assert_eq!(decoded.str_token, "SYNTH-strToken");
    assert_eq!(decoded.secret, "SYNTH-secret");
    assert_eq!(decoded.db_secret, "SYNTH-db");
}

/// WF-CUSTOM: T30 mock broker keyLen=32 端到端（CONNECT password AES-256 -> CONNACK -> 收发） [T30]
/// key_len 是进程级全局状态，与 mock_broker 其余用例并行会互相污染；
/// 本用例在子进程内以 --test-threads=1 单独执行（父进程只做编排，不触碰全局状态）。
#[test]
fn aes256_mock_loopback_isolated() {
    if std::env::var_os("WF_AES256_LOOPBACK_CHILD").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    // WF-CUSTOM: I-10/DEF-I-I01 父编排断言子进程 stdout 含目标用例名与
    // "1 passed; 0 failed"，消除 --exact 零匹配仍 exit 0 的假绿窗口 [2026-12]
    let out = std::process::Command::new(exe)
        .args([
            "--exact",
            "aes256_mock_loopback",
            "--ignored",
            "--test-threads=1",
        ])
        .env("WF_AES256_LOOPBACK_CHILD", "1")
        .output()
        .expect("spawn child test");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "子进程 AES-256 mock 回环失败：stdout={stdout} stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout.contains("aes256_mock_loopback") && stdout.contains("1 passed; 0 failed"),
        "父编排必须观测到目标用例真实执行（非零匹配）：stdout={stdout}"
    );
}

/// WF-CUSTOM: T30 keyLen=32 会话：CONNECT password AES-256 -> CONNACK -> MS 收发 [T30]
/// I-10/DEF-I-I01：本用例为子进程专用（#[ignore]），无 env 哨兵时 panic 提示须经编排用例运行。
#[ignore]
#[tokio::test]
async fn aes256_mock_loopback() {
    if std::env::var_os("WF_AES256_LOOPBACK_CHILD").is_none() {
        panic!("aes256_mock_loopback 须经编排用例 aes256_mock_loopback_isolated 运行");
    }
    let secret = "SYNTH-secret-256";
    let token = ImToken {
        str_token: "SYNTH-strToken-256".to_string(),
        secret: secret.to_string(),
        db_secret: String::new(),
    };
    let hour = aes::current_hour();
    aes::set_key_len(32).expect("set_key_len(32)");
    let password = build_connect_password_at(&token, hour);
    assert_eq!(password.len() % 16, 0, "AES-256 密文按块对齐");

    // CONNECT password AES-256 -> broker 侧同实现解密 -> CONNACK
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), password.clone()))
        .await
        .expect("CONNECT");
    assert_eq!(ack.code, 0, "CONNACK 返回码必须为 0");
    let frames = broker.received_frames();
    let connect = frames
        .iter()
        .find_map(|p| match p {
            Packet::Connect(c) => Some(c),
            _ => None,
        })
        .expect("broker 应收到 CONNECT");
    let plain = aes::decrypt(
        connect.password.as_ref().expect("CONNECT password"),
        secret,
        hour,
        true,
    )
    .expect("CONNECT password 应可 AES-256 解密");
    assert_eq!(plain, token.str_token.as_bytes());

    // 收发：send_text -> MS PUBLISH AES-256 -> PUBACK 尾包 AES-256
    let message_id = 4_611_686_018_427_387_905u64;
    let timestamp = 1_797_112_323_466i64;
    let broker2 = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "MS".to_string(),
            c1_puback_with_data(secret, &c1_ms_ack_data(message_id, timestamp)),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let mut client2 = MqttClient::new();
    let ack2 = client2
        .connect(test_connect_opts(broker2.addr(), password.clone()))
        .await
        .expect("CONNECT");
    let payload = if ack2.payload.is_empty() {
        ConnectAckPayload::default()
    } else {
        ConnectAckPayload::decode(&ack2.payload).expect("CONNACK 尾包解码")
    };
    let session = Arc::new(ImSession::new(
        client2,
        secret.to_string(),
        ack2,
        payload,
        c1_login(secret),
    ));
    let sent = session
        .send_text(0, "wftest001", "hello-256", 0)
        .await
        .expect("send_text");
    assert_eq!(
        sent,
        Sent {
            message_id,
            server_timestamp: timestamp
        }
    );
    let frames = broker2.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            Packet::Publish(p) if p.topic == "MS" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 MS PUBLISH");
    let plain =
        aes::decrypt(&publish.payload, secret, hour, true).expect("MS 请求体应可 AES-256 解密");
    let message = Message::decode(&plain).expect("MS 请求体解码");
    assert_eq!(message.content.searchable_content, "hello-256");

    aes::set_key_len(16).expect("reset key_len");
    client.disconnect().await;
}

/// WF-CUSTOM: B1——连接存活中再次 connect()，旧读循环清理不得触碰新连接状态
/// （Pending 表保留、无伪 Disconnected、无第二个 reconnect_loop）；顺带验证 B2 分配跳过占用 id。
#[tokio::test]
async fn reconnect_while_alive_keeps_new_state() {
    let broker = MockBroker::start(BrokerConfig {
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.publish_timeout = Duration::from_secs(10);
    let mut client = MqttClient::new();
    client.connect(opts.clone()).await.expect("首次 CONNECT");
    let client = std::sync::Arc::new(client);
    // 起一个 QoS1 publish（broker 不回 PUBACK），Pending 表保留 id=1
    let publisher = std::sync::Arc::clone(&client);
    let task = tokio::spawn(async move { publisher.publish("MP", b"req", 1).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while client.pending_count() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.pending_count(), 1, "Pending 表应保留 id=1");
    task.abort();
    let _ = task.await;
    let mut client = match std::sync::Arc::try_unwrap(client) {
        Ok(client) => client,
        Err(_) => panic!("Arc 仍有其他引用"),
    };
    // 旧连接仍存活时再次 connect()
    client.connect(opts.clone()).await.expect("再次 CONNECT");
    assert!(client.is_connected());
    assert_eq!(
        client.pending_count(),
        1,
        "旧读循环清理不得清空新连接 Pending 表"
    );
    // 无伪 Disconnected 事件，且无幽灵 reconnect_loop：窗口放宽到 ≥2 倍第一档退避上限
    // （1s * 1.2 * 2 = 2.4s），期间轮询 connect_count 并持续排空事件流 [B2/R6]
    let mut saw_disconnected = false;
    let mut saw_reconnecting = false;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(2400);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(
            Duration::from_millis(50),
            client
                .events()
                .expect("测试未调用 take_events，事件流应存在")
                .recv(),
        )
        .await
        {
            Ok(Some(ClientEvent::Disconnected)) => {
                saw_disconnected = true;
                break;
            }
            Ok(Some(ClientEvent::Reconnecting { .. })) => {
                saw_reconnecting = true;
                break;
            }
            Ok(Some(_)) => continue,
            _ => {}
        }
    }
    assert!(!saw_disconnected, "旧读循环不得发伪 Disconnected");
    assert!(!saw_reconnecting, "不得孵出幽灵 reconnect_loop");
    assert_eq!(broker.connect_count(), 2, "不得孵出幽灵 reconnect_loop");
    // B2：Pending 占用 id=1 时新分配跳过 1 -> 2
    let _ = tokio::time::timeout(Duration::from_millis(200), client.publish("MP2", b"x", 1)).await;
    let ids: Vec<u16> = broker
        .received_frames()
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP2" => p.packet_id,
            _ => None,
        })
        .collect();
    assert_eq!(ids, vec![2], "Pending 占用 id=1 时不得复用 1");
}

/// WF-CUSTOM: B3——CONNACK 类型不符错误文案只含报文类型名，不嵌整包 Debug
#[tokio::test]
async fn connack_wrong_packet_type_error_has_no_payload() {
    let broker = MockBroker::start(BrokerConfig {
        wrong_connack_packet: true,
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    let err = client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect_err("类型不符应失败");
    match err {
        ImError::Protocol(msg) => {
            assert_eq!(msg, "CONNACK 期望报文类型不符: PUBLISH");
            assert!(!msg.contains("SYNTH-wrong"), "不得泄漏 topic: {msg}");
            assert!(!msg.contains("222"), "不得泄漏 payload 字节: {msg}");
        }
        other => panic!("期望 Protocol，实际 {other:?}"),
    }
}

/// WF-CUSTOM: B4——client 丢弃后后台任务在有限时间内退出（连接关闭、不再发 PINGREQ）
#[tokio::test]
async fn drop_stops_background_tasks() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.ping_interval = Duration::from_millis(40);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");
    assert_eq!(broker.active_connections(), 1);
    drop(client);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while broker.active_connections() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        broker.active_connections(),
        0,
        "drop 后读循环应退出并关闭连接"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let pingreqs_before = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::PingReq))
        .count();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let pingreqs_after = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::PingReq))
        .count();
    assert_eq!(
        pingreqs_after, pingreqs_before,
        "drop 后 keepalive 不得继续发 PINGREQ"
    );
}

/// WF-CUSTOM: B5——PINGRESP 计数差值判定：短窗口合并/迟到响应不得误判半开
#[tokio::test]
async fn keepalive_counts_pingresp_by_difference() {
    let broker = MockBroker::start(BrokerConfig {
        ping_resp_burst: 2,
        ping_resp_delay_ms: 30,
        ..BrokerConfig::default()
    })
    .await;
    let mut opts = test_connect_opts(broker.addr(), vec![0x01]);
    opts.ping_interval = Duration::from_millis(40);
    let mut client = MqttClient::new();
    client.connect(opts).await.expect("CONNECT");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(client.is_connected(), "PINGRESP 合并/迟到不得误判半开");
    assert_eq!(broker.connect_count(), 1, "不得触发重连");
}

/// WF-CUSTOM: R1——旧连接 keepalive 处于 wait_resp 窗口时建立新连接，
/// 旧 keepalive 超时（misses>=2）不得误杀新连接（Pending 保留、无伪 Disconnected） [B2/R1]
#[tokio::test]
async fn stale_keepalive_timeout_does_not_kill_new_connection() {
    // 旧连接 broker：不回 PINGRESP，让旧 keepalive 累积 miss 并进入 wait_resp 窗口
    let old_broker = MockBroker::start(BrokerConfig {
        respond_ping: false,
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    // 新连接 broker：正常回 PINGRESP，仅用于确认新连接存活
    let new_broker = MockBroker::start(BrokerConfig {
        respond_ping: true,
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    let mut old_opts = test_connect_opts(old_broker.addr(), vec![0x01]);
    old_opts.ping_interval = Duration::from_millis(200);
    old_opts.publish_timeout = Duration::from_secs(10);
    let mut client = MqttClient::new();
    client.connect(old_opts).await.expect("旧连接 CONNECT");
    // 等到第 2 个 PINGREQ：此时旧 keepalive 已累积 1 次 miss 并处于 wait_resp 窗口
    assert!(
        wait_frame(&old_broker, Duration::from_secs(2), |p| matches!(
            p,
            Packet::PingReq
        ))
        .await,
        "旧连接应发出首个 PINGREQ"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while old_broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::PingReq))
        .count()
        < 2
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        old_broker
            .received_frames()
            .iter()
            .filter(|p| matches!(p, Packet::PingReq))
            .count()
            >= 2,
        "旧 keepalive 应进入第二次 wait_resp 窗口"
    );
    // 旧 keepalive 仍在 wait_resp 窗口时建立新连接（指向新 broker）
    let mut new_opts = test_connect_opts(new_broker.addr(), vec![0x01]);
    new_opts.ping_interval = Duration::from_millis(200);
    new_opts.publish_timeout = Duration::from_secs(10);
    client.connect(new_opts).await.expect("新连接 CONNECT");
    assert!(client.is_connected());
    // 新连接上挂一个 QoS1 publish（broker 不回 PUBACK），Pending 保留
    let client = std::sync::Arc::new(client);
    let publisher = std::sync::Arc::clone(&client);
    let task = tokio::spawn(async move { publisher.publish("MP", b"req", 1).await });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while client.pending_count() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.pending_count(), 1, "新连接 Pending 应保留 id=1");
    // 等过旧 keepalive 的 wait_resp 超时（misses>=2）窗口
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(client.is_connected(), "旧 keepalive 超时不得误杀新连接");
    assert_eq!(
        client.pending_count(),
        1,
        "旧 keepalive 不得清空新连接 Pending"
    );
    assert_eq!(new_broker.connect_count(), 1, "不得触发重连");
    task.abort();
    let _ = task.await;
    let mut client = match std::sync::Arc::try_unwrap(client) {
        Ok(client) => client,
        Err(_) => panic!("Arc 仍有其他引用"),
    };
    // 无伪 Disconnected（事件已缓冲，排空即可）
    let mut saw_disconnected = false;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(
            Duration::from_millis(50),
            client
                .events()
                .expect("测试未调用 take_events，事件流应存在")
                .recv(),
        )
        .await
        {
            Ok(Some(ClientEvent::Disconnected)) => {
                saw_disconnected = true;
                break;
            }
            Ok(Some(_)) => continue,
            _ => {}
        }
    }
    assert!(!saw_disconnected, "旧 keepalive 不得发伪 Disconnected");
}

/// WF-CUSTOM: R3——并发 publish 的 packetId 分配与 Pending insert 同临界区，
/// 压力循环下无重复 packetId、无误导性 Err [B2/R3]
#[tokio::test]
async fn concurrent_publish_allocates_unique_packet_ids() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let client = std::sync::Arc::new(client);
    let tasks = 8usize;
    let rounds = 20usize;
    let mut handles = Vec::new();
    for t in 0..tasks {
        let c = std::sync::Arc::clone(&client);
        handles.push(tokio::spawn(async move {
            for r in 0..rounds {
                let payload = format!("{t}-{r}");
                c.publish("MP", payload.as_bytes(), 1)
                    .await
                    .map_err(|e| format!("task={t} round={r} err={e:?}"))?;
            }
            Ok::<(), String>(())
        }));
    }
    for h in handles {
        h.await
            .expect("并发 publish 任务不应 panic")
            .expect("并发 publish 不应返回 Err");
    }
    assert_eq!(client.pending_count(), 0, "全部 PUBACK 后 Pending 应清空");
    let ids: Vec<u16> = broker
        .received_frames()
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP" => p.packet_id,
            _ => None,
        })
        .collect();
    assert_eq!(ids.len(), tasks * rounds, "broker 应收到全部 PUBLISH");
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), ids.len(), "packetId 不得重复");
}

// ===== Batch C1 / T7：推送分发 + MP/MS + send_text 用例 =====

fn c1_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: secret.to_string(),
            db_secret: String::new(),
        },
    }
}

/// 建连并构造 ImSession（CONNACK 尾包从 broker 回包解码，供 read_head 初值）。
async fn c1_session(broker: &MockBroker, secret: &str) -> Arc<ImSession> {
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let payload = if ack.payload.is_empty() {
        ConnectAckPayload::default()
    } else {
        ConnectAckPayload::decode(&ack.payload).expect("CONNACK 尾包解码")
    };
    Arc::new(ImSession::new(
        client,
        secret.to_string(),
        ack,
        payload,
        c1_login(secret),
    ))
}

fn c1_puback_with_data(secret: &str, data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, secret, aes::current_hour()));
    extra
}

fn c1_ms_ack_data(message_id: u64, timestamp: i64) -> Vec<u8> {
    let mut data = Vec::with_capacity(16);
    data.extend_from_slice(&message_id.to_be_bytes());
    data.extend_from_slice(&timestamp.to_be_bytes());
    data
}

fn c1_text_message(message_id: u64, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: "wftest001".to_string(),
            line: 0,
        },
        from_user: "echo_bot".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: text.to_string(),
            push_content: text.to_string(),
            content: text.to_string(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id,
        server_timestamp: 1_797_112_323_466,
        ..Message::default()
    }
}

async fn c1_wait_mp_count(broker: &MockBroker, at_least: usize, timeout: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count = broker
            .received_frames()
            .iter()
            .filter(|p| matches!(p, Packet::Publish(p) if p.topic == "MP"))
            .count();
        if count >= at_least || tokio::time::Instant::now() >= deadline {
            return count;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn c1_next_push(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<PushEvent>,
    timeout: Duration,
) -> Option<PushEvent> {
    tokio::time::timeout(timeout, rx.recv())
        .await
        .ok()
        .flatten()
}

/// MN 风暴：并发 3 次 notify（首个拉取在途时注入后两次）合并为 <=2 次 MP。
#[tokio::test]
async fn mn_storm_coalesces_to_at_most_two_pulls() {
    let secret = "SYNTH-secret";
    let empty = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_delay_ms: 150,
        puback_extra_by_topic: [("MP".to_string(), c1_puback_with_data(secret, &empty))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let notify = NotifyMessage {
        r#type: 0,
        head: 1,
        target: String::new(),
    }
    .encode();
    broker.publish("MN", &notify);
    // 等首个 MP 在途（PUBACK 延迟 150ms），再注入两次 notify
    let first = c1_wait_mp_count(&broker, 1, Duration::from_secs(2)).await;
    assert!(first >= 1, "首个 notify 应触发 MP");
    broker.publish("MN", &notify);
    broker.publish("MN", &notify);
    let count = c1_wait_mp_count(&broker, 2, Duration::from_secs(2)).await;
    assert!(
        count <= 2,
        "并发 3 次 notify 应合并为 <=2 次 MP，实际 {count}"
    );
    assert_eq!(count, 2, "首个在途 + pullAgain 续拉应恰好 2 次 MP");
    // 等过 PUBACK 延迟窗口，确认没有第三次 MP（Notify 合并不得留下额外 permit）
    tokio::time::sleep(Duration::from_millis(300)).await;
    let final_count = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::Publish(p) if p.topic == "MP"))
        .count();
    assert_eq!(final_count, 2, "并发 3 次 notify 不得触发第三次 MP");
    handle.abort();
    let _ = handle.await;
    drop(push_rx);
}

/// pullAgain：响应 current<head 时续拉，直到 current==head。
#[tokio::test]
async fn pull_again_continues_when_current_less_than_head() {
    let secret = "SYNTH-secret";
    let first = PullMessageResult {
        messages: vec![c1_text_message(1, "first")],
        current: 1,
        head: 2,
    }
    .encode();
    let second = PullMessageResult {
        messages: vec![c1_text_message(2, "second")],
        current: 2,
        head: 2,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [(
            "MP".to_string(),
            vec![
                c1_puback_with_data(secret, &first),
                c1_puback_with_data(secret, &second),
            ],
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish(
        "MN",
        &NotifyMessage {
            r#type: 0,
            head: 2,
            target: String::new(),
        }
        .encode(),
    );
    let mut ids = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while ids.len() < 2 && tokio::time::Instant::now() < deadline {
        if let Some(PushEvent::Message(m)) =
            c1_next_push(&mut push_rx, Duration::from_millis(500)).await
        {
            ids.push(m.message_id);
        }
    }
    assert_eq!(ids, vec![1, 2], "应收到两次续拉的消息");
    assert_eq!(session.read_head(), 2, "read_head 应推进到 head");
    let mp_count = broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::Publish(p) if p.topic == "MP"))
        .count();
    assert_eq!(mp_count, 2, "current<head 应触发第二次 MP");
    handle.abort();
    let _ = handle.await;
}

/// read_head 不回退：响应 current<read_head 时游标保持原值。
#[tokio::test]
async fn read_head_does_not_regress_on_lower_current() {
    let secret = "SYNTH-secret";
    let payload = ConnectAckPayload {
        msg_head: 10,
        ..ConnectAckPayload::default()
    }
    .encode();
    let result = PullMessageResult {
        messages: Vec::new(),
        current: 5,
        head: 10,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: payload,
        puback_extra_by_topic: [("MP".to_string(), c1_puback_with_data(secret, &result))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    assert_eq!(
        session.read_head(),
        10,
        "read_head 初值来自 CONNACK msg_head"
    );
    let pulled = session.pull_messages(PullType::Normal).await.expect("pull");
    assert_eq!(pulled.current, 5);
    assert_eq!(pulled.head, 10);
    assert_eq!(session.read_head(), 10, "current<read_head 不得回退游标");
}

/// MS 直投：messageId=0 不去重；正常 id 重复去重。
#[tokio::test]
async fn ms_direct_zero_id_not_deduped_and_duplicate_id_deduped() {
    let secret = "SYNTH-secret";
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = c1_session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let zero = c1_text_message(0, "transparent");
    let dup = c1_text_message(123, "persist");
    broker.publish("MS", &zero.encode());
    broker.publish("MS", &zero.encode());
    broker.publish("MS", &dup.encode());
    broker.publish("MS", &dup.encode());

    let mut zero_count = 0usize;
    let mut dup_count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while (zero_count < 2 || dup_count < 1) && tokio::time::Instant::now() < deadline {
        if let Some(PushEvent::Message(m)) =
            c1_next_push(&mut push_rx, Duration::from_millis(500)).await
        {
            if m.message_id == 0 {
                zero_count += 1;
            } else if m.message_id == 123 {
                dup_count += 1;
            }
        }
    }
    assert_eq!(zero_count, 2, "messageId=0 不得去重");
    assert_eq!(dup_count, 1, "重复 messageId 应去重");
    handle.abort();
    let _ = handle.await;
}

/// SeenLru：容量 5000；溢出清理最旧；message_id=0 不写入。
#[test]
fn seen_lru_overflow_evicts_oldest() {
    assert_eq!(SEEN_LRU_CAPACITY, 5000);
    let mut seen = SeenLru::new(3);
    assert!(seen.insert(1));
    assert!(seen.insert(2));
    assert!(seen.insert(3));
    assert!(seen.insert(4), "新 id 应插入");
    assert_eq!(seen.len(), 3, "溢出后保持容量");
    assert!(seen.insert(1), "最旧的 1 已被清理，可重新插入");
    assert!(!seen.insert(3), "仍在集合中的 3 应判重");
    assert!(seen.insert(0), "message_id=0 永远视为新消息");
    assert!(seen.insert(0), "message_id=0 不写入集合");
    assert_eq!(seen.len(), 3, "0 值不得占容量");
}

/// ROFL -> Kicked 事件 + ConnState::Kicked + 主动断开。
#[tokio::test]
async fn rofl_kicks_and_disconnects() {
    let secret = "SYNTH-secret";
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = c1_session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("ROFL", b"1");
    let event = c1_next_push(&mut push_rx, Duration::from_secs(2)).await;
    assert_eq!(event, Some(PushEvent::Kicked("1".to_string())));
    assert_eq!(session.state().conn, ConnState::Kicked);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while session.is_connected().await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!session.is_connected().await, "ROFL 后应主动断开");
    handle.abort();
    let _ = handle.await;
}

/// send_text 黄金断言：MessageContent/Message 字段号与 proto-spec §4 一致；ack 双 BE64 解析。
#[tokio::test]
async fn send_text_golden_encoding_and_ack() {
    let secret = "SYNTH-secret";
    let message_id = 4_611_686_018_427_387_905u64;
    let timestamp = 1_797_112_323_466i64;
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "MS".to_string(),
            c1_puback_with_data(secret, &c1_ms_ack_data(message_id, timestamp)),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    let sent = session
        .send_text(0, "wftest001", "hello", 0)
        .await
        .expect("send_text");
    assert_eq!(
        sent,
        Sent {
            message_id,
            server_timestamp: timestamp
        }
    );

    let frames = broker.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            Packet::Publish(p) if p.topic == "MS" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 MS PUBLISH");
    let plain = aes::decrypt(&publish.payload, secret, aes::current_hour(), true)
        .expect("MS 请求体应可解密");
    let message = Message::decode(&plain).expect("MS 请求体解码");
    assert_eq!(message.conversation.r#type, 0);
    assert_eq!(message.conversation.target, "wftest001");
    assert_eq!(message.conversation.line, 0);
    assert_eq!(message.from_user, "SYNTH-user");
    assert_eq!(message.content.r#type, 0);
    assert_eq!(message.content.searchable_content, "hello");
    assert_eq!(message.content.push_content, "hello");
    assert_eq!(message.content.content, "", "content 留空（对齐 oracle）");
    assert_eq!(message.content.persist_flag, 3);

    // 字段号硬断言：Message 1/2/3；Conversation 1/2/3；MessageContent 1/2/3/8（content 留空不上线）
    let fields = read_fields(&plain).expect("Message wire");
    let numbers: Vec<u32> = fields.iter().map(|f| f.no).collect();
    assert_eq!(numbers, vec![1, 2, 3], "Message required 字段号");
    let conv = fields
        .iter()
        .find(|f| f.no == 1 && f.wire == WIRE_BYTES)
        .and_then(|f| f.as_bytes())
        .expect("conversation");
    let conv_numbers: Vec<u32> = read_fields(conv)
        .expect("Conversation wire")
        .iter()
        .map(|f| f.no)
        .collect();
    assert_eq!(conv_numbers, vec![1, 2, 3], "Conversation required 字段号");
    let content = fields
        .iter()
        .find(|f| f.no == 3 && f.wire == WIRE_BYTES)
        .and_then(|f| f.as_bytes())
        .expect("content");
    let content_fields = read_fields(content).expect("MessageContent wire");
    let content_numbers: Vec<u32> = content_fields.iter().map(|f| f.no).collect();
    assert_eq!(
        content_numbers,
        vec![1, 2, 3, 8],
        "MessageContent 字段号（content 留空不上线）"
    );
    assert_eq!(
        content_fields
            .iter()
            .find(|f| f.no == 1 && f.wire == WIRE_VARINT)
            .and_then(|f| f.as_varint()),
        Some(0),
        "type=0 必须上线"
    );
    assert_eq!(
        content_fields
            .iter()
            .find(|f| f.no == 8 && f.wire == WIRE_VARINT)
            .and_then(|f| f.as_varint()),
        Some(3),
        "persist_flag=3"
    );

    // 黄金字节：build_text_message(0,"u1","me","hi",0) 的完整编码
    let golden = build_text_message(0, "u1", "me", "hi", 0).encode();
    assert_eq!(
        hex::encode(&golden),
        "0a08080012027531180012026d651a0c0800120268691a0268694003",
        "Message 黄金编码与 proto-spec §4 字段号一致（content 留空不上线）"
    );
}

/// push_content 截断到 <=60 字符；searchable 保留全文，content 留空。
#[test]
fn send_text_truncates_push_content_to_60_chars() {
    let text = "a".repeat(100);
    let message = build_text_message(0, "u1", "me", &text, 0);
    assert_eq!(message.content.searchable_content.len(), 100);
    assert_eq!(message.content.content.len(), 0, "content 留空");
    assert_eq!(
        message.content.push_content.chars().count(),
        PUSH_CONTENT_MAX_CHARS
    );
    assert_eq!(message.content.push_content, "a".repeat(60));
}

/// 非 0 MS code -> ImError::Server(u8)，中文文案按 ERRORS 表。
#[tokio::test]
async fn send_text_nonzero_code_maps_server_error() {
    let secret = "SYNTH-secret";
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MS".to_string(), vec![245])].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    let err = session
        .send_text(0, "wftest001", "hello", 0)
        .await
        .expect_err("245 应失败");
    assert_eq!(err, ImError::Server(245));
    assert!(err.to_string().contains("用户被封"), "实际 {err}");
}

/// 「发 -> 收 -> 拉」mock 时序：send_text -> MS 直投 -> MN 触发 MP 增量。
#[tokio::test]
async fn send_recv_pull_sequence() {
    let secret = "SYNTH-secret";
    let pulled = c1_text_message(1, "pulled");
    let pull_result = PullMessageResult {
        messages: vec![pulled.clone()],
        current: 1,
        head: 1,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [
            (
                "MS".to_string(),
                c1_puback_with_data(secret, &c1_ms_ack_data(42, 1_234_567_890)),
            ),
            ("MP".to_string(), c1_puback_with_data(secret, &pull_result)),
        ]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1_session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let sent = session
        .send_text(0, "echo_bot", "out", 0)
        .await
        .expect("send_text");
    assert_eq!(sent.message_id, 42);
    assert_eq!(sent.server_timestamp, 1_234_567_890);

    let direct = c1_text_message(0, "direct");
    broker.publish("MS", &direct.encode());
    broker.publish(
        "MN",
        &NotifyMessage {
            r#type: 0,
            head: 1,
            target: String::new(),
        }
        .encode(),
    );

    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while received.len() < 2 && tokio::time::Instant::now() < deadline {
        if let Some(PushEvent::Message(m)) =
            c1_next_push(&mut push_rx, Duration::from_millis(500)).await
        {
            received.push(m);
        }
    }
    assert_eq!(received.len(), 2, "应收到直投 + 拉取两条消息");
    assert_eq!(received[0].message_id, 0);
    assert_eq!(received[0].content.searchable_content, "direct");
    assert_eq!(received[1].message_id, 1);
    assert_eq!(received[1].content.searchable_content, "pulled");
    assert_eq!(session.read_head(), 1);
    handle.abort();
    let _ = handle.await;
}
