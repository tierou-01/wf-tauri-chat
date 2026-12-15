// WF-CUSTOM: M2-T17 L2 双单飞通道 + S3 锁收窄并发契约用例 [M2-T17]
// L2：并发 MN(type=0)+MN(type=2) -> 两类各 ≤2 次 MP，且 MP 请求 type 不串扰；
// S3：并发 3 请求（MP+UPUI+GPGI）总耗时 < 单请求超时、无死锁、pending 不泄漏。
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{BrokerConfig, MockBroker, test_connect_opts};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::push::PushDispatcher;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, NotifyMessage, PullMessageRequest, PullMessageResult,
};

const SECRET: &str = "SYNTH-secret";

fn login(secret: &str) -> LoginResult {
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

async fn session(broker: &MockBroker, secret: &str) -> Arc<ImSession> {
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
        login(secret),
    ))
}

fn puback_data(secret: &str, data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, secret, aes::current_hour()));
    extra
}

fn notify(pull_type: i32) -> Vec<u8> {
    NotifyMessage {
        r#type: pull_type,
        head: 0,
        target: String::new(),
    }
    .encode()
}

/// 解密并解码全部 MP 请求体，返回 (type, id) 序列。
fn mp_requests(broker: &MockBroker, secret: &str) -> Vec<(i32, u64)> {
    broker
        .received_frames()
        .iter()
        .filter_map(|packet| match packet {
            Packet::Publish(publish) if publish.topic == "MP" => {
                let plain = aes::decrypt(&publish.payload, secret, aes::current_hour(), true)?;
                let request = PullMessageRequest::decode(&plain).ok()?;
                Some((request.r#type, request.id))
            }
            _ => None,
        })
        .collect()
}

async fn wait_mp_count(broker: &MockBroker, at_least: usize, timeout: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let count = broker
            .received_frames()
            .iter()
            .filter(|packet| matches!(packet, Packet::Publish(publish) if publish.topic == "MP"))
            .count();
        if count >= at_least || tokio::time::Instant::now() >= deadline {
            return count;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// L2：并发 MN(type=0)+MN(type=2) -> 两类各 ≤2 次 MP，且 type 不串扰。
#[tokio::test]
async fn l2_dual_single_flight_normal_and_group() {
    let secret = SECRET;
    let response = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), puback_data(secret, &response))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker, secret).await;
    let events = session.take_events().await;
    let (dispatcher, _rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    // 并发注入两类 notify（Normal type=0 / Group type=2）
    broker.publish("MN", &notify(0));
    broker.publish("MN", &notify(2));

    let count = wait_mp_count(&broker, 2, Duration::from_secs(2)).await;
    assert!(count >= 2, "两类 notify 应各触发一次 MP，实际 {count}");
    let requests = mp_requests(&broker, secret);
    let normal = requests.iter().filter(|(kind, _)| *kind == 0).count();
    let group = requests.iter().filter(|(kind, _)| *kind == 2).count();
    assert!(
        (1..=2).contains(&normal),
        "Normal 槽应 ≤2 次 MP（实际 {normal}）"
    );
    assert!(
        (1..=2).contains(&group),
        "Group 槽应 ≤2 次 MP（实际 {group}）"
    );
    assert!(
        requests.iter().all(|(kind, _)| *kind == 0 || *kind == 2),
        "MP 请求 type 只应出现 0/2，实际 {:?}",
        requests
    );
    handle.abort();
}

/// S3：并发 3 请求（MP+UPUI+GPGI）总耗时 < 单请求超时、无死锁、pending 不泄漏。
#[tokio::test]
async fn s3_lock_narrowing_three_concurrent_requests() {
    let secret = SECRET;
    let delay_ms = 150u64;
    let empty = puback_data(secret, &[]);
    let broker = MockBroker::start(BrokerConfig {
        puback_delay_ms: delay_ms,
        puback_extra_by_topic: [
            ("MP".to_string(), empty.clone()),
            ("UPUI".to_string(), empty.clone()),
            ("GPGI".to_string(), empty),
        ]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker, secret).await;

    let started = tokio::time::Instant::now();
    let (mp, upui, gpgi) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            session.request("MP", b"SYNTH-mp"),
            session.request("UPUI", b"SYNTH-upui"),
            session.request("GPGI", b"SYNTH-gpgi"),
        )
    })
    .await
    .expect("并发 3 请求应在 5s 内完成（无死锁）");
    let elapsed = started.elapsed();

    assert!(mp.is_ok(), "MP 请求应成功: {mp:?}");
    assert!(upui.is_ok(), "UPUI 请求应成功: {upui:?}");
    assert!(gpgi.is_ok(), "GPGI 请求应成功: {gpgi:?}");
    // 串行基线 = 3×delay；锁收窄后应接近 1×delay（留 100ms 余量）
    assert!(
        elapsed < Duration::from_millis(delay_ms * 2 + 100),
        "并发 3 请求应不串行（elapsed={elapsed:?}，串行基线≈{}ms）",
        delay_ms * 3
    );
    assert_eq!(session.pending_count().await, 0, "pending 不得泄漏");
}
