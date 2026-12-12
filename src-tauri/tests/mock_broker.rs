// WF-CUSTOM: T5 传输与会话状态机用例（mock broker：CONNACK 尾包/PUBACK 配对/PING/半开/超时/退避） [M1-B1]
mod common;

use std::time::Duration;

use common::{synthetic_token, test_connect_opts, BrokerConfig, MockBroker};
use wf_tauri_chat_lib::im::error::{AuthError, ImError};
use wf_tauri_chat_lib::mqtt::client::{
    reconnect_base_secs, reconnect_delay, ClientEvent, MqttClient, RECONNECT_BACKOFF_SECS,
    RECONNECT_JITTER_RATIO,
};
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;

async fn next_event(client: &mut MqttClient, timeout: Duration) -> Option<ClientEvent> {
    tokio::time::timeout(timeout, client.events().recv())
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
        match tokio::time::timeout(remaining, client.events().recv()).await {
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
    let ack = client.connect(test_connect_opts(broker.addr(), password.clone())).await.expect("CONNACK code=0 应成功");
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
        let err = client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect_err("CONNACK 拒绝应失败");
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
        let err = client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect_err("CONNACK 拒绝应失败");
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
    client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect("CONNECT");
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
    client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect("CONNECT");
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
    client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect("CONNECT");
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
    assert!(pingreqs >= 2, "半开判定前应至少发送 2 次 PINGREQ，实际 {pingreqs}");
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
    client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect("CONNECT");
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
        assert_eq!(reconnect_base_secs(attempt), RECONNECT_BACKOFF_SECS[attempt as usize]);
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
    client.connect(test_connect_opts(broker.addr(), vec![0x01])).await.expect("CONNECT");
    client.disconnect().await;
    let event = next_event(&mut client, Duration::from_secs(1)).await;
    assert_eq!(event, Some(ClientEvent::Disconnected));
    assert!(!client.is_connected());
    // WF-CUSTOM: broker 任务与读循环并发调度，用有界等待而非立即断言 [B1]
    assert!(
        wait_frame(&broker, Duration::from_secs(1), |p| matches!(p, Packet::Disconnect)).await,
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
        match tokio::time::timeout(Duration::from_millis(50), client.events().recv()).await {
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
    let _ = tokio::time::timeout(
        Duration::from_millis(200),
        client.publish("MP2", b"x", 1),
    )
    .await;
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
        wait_frame(&old_broker, Duration::from_secs(2), |p| matches!(p, Packet::PingReq)).await,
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
        match tokio::time::timeout(Duration::from_millis(50), client.events().recv()).await {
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
