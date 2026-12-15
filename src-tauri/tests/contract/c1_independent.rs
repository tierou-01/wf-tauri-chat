// WF-CUSTOM: Batch C1 tester 独立验证补充用例（任务书 9 方向） [2026-12]
// 独立性声明：不信任既有用例（mock_broker.rs C1 段 / b2_independent.rs），全部断言独立重写；
// 只调用既有公开 API 与 tests/common 的 mock broker，不改 src/。
// 方向 → 用例映射：
//   D1 单飞合并压力：d1_notify_storm_10/50_coalesce_and_no_loss、d1b_notify_and_group_topics_map_pull_type
//   D2 pullAgain 终止性：d2_pull_again_chain_terminates_at_head、d2_max_pull_rounds_bounds_runaway_head、
//      d2_pin_c1_01_pull_failure_recovers_on_subsequent_notify（C1-01 修复回归，原钉住用例翻转）
//   D3 read_head 单调性：d3_read_head_monotonic_direct_adversarial、d3_dispatcher_request_ids_never_regress
//   D4 SeenLru 边界：d4_seen_lru_capacity_5000_overflow_evicts_oldest、
//      d4_seen_lru_zero_id_zero_capacity_and_duplicates、d4b_pull_type_mapping_round_trip
//   D5 send_text 编码：d5_golden_bytes_hand_computed_ascii_and_chinese、
//      d5_push_content_char_boundary_no_utf8_split、d5_send_text_chinese_end_to_end
//   D6 MS ack 畸形：d6_ms_ack_empty_and_truncated_bodies_error_mapping、
//      d6_ms_ack_error_catalog_and_code_precedence、d6_ms_ack_overlong_and_garbage_lenient_no_panic
//   D7 Kicked 状态机：d7_rofl_kicked_state_machine_and_post_kick_failures、
//      d7_rofl_reason_preserved_and_non_utf8_lossy
//   D8 take_events 兜底：d8_unconsumed_receiver_no_block_no_loss、
//      d8_state_events_forwarded_through_reconnect_cycle、d8_take_events_twice_second_closed_first_keeps_working
//   D9 live skip 路径：由编排命令验证（cargo test --test live 默认与无凭据 --ignored 两次运行），见测试报告
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

#[path = "../common/mod.rs"]
mod common;

use common::{BrokerConfig, MockBroker, test_connect_opts};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::pull::{PullType, SEEN_LRU_CAPACITY, SeenLru};
use wf_tauri_chat_lib::im::push::{MAX_PULL_ROUNDS, PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::send::{PUSH_CONTENT_MAX_CHARS, Sent, build_text_message};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::mqtt::client::{ClientEvent, MqttClient};
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, NotifyMessage, PullMessageRequest,
    PullMessageResult,
};
use wf_tauri_chat_lib::pb::wire::{WIRE_BYTES, WIRE_VARINT, read_fields};

// ---------------------------------------------------------------------------
// 独立辅助（c1i_ 前缀，与既有用例的 c1_/b2_ 助手互不依赖）
// ---------------------------------------------------------------------------

/// 合成 LoginResult（仅测试数据，不含真实凭据）
fn c1i_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "C1i-user".to_string(),
        token: "C1i-synth-token".to_string(),
        user_name: "C1i-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "C1i-strToken".to_string(),
            secret: secret.to_string(),
            db_secret: String::new(),
        },
    }
}

/// CONNACK 尾包（指定 msg_head 初值）
fn c1i_connack(msg_head: u64) -> Vec<u8> {
    ConnectAckPayload {
        msg_head,
        ..ConnectAckPayload::default()
    }
    .encode()
}

/// 建连并构造 ImSession（不触发登录）；断言 CONNACK 尾包 msg_head 与预期一致
async fn c1i_session(broker: &MockBroker, secret: &str, msg_head: u64) -> Arc<ImSession> {
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    assert_eq!(ack.code, 0, "CONNACK 应成功");
    let payload = if ack.payload.is_empty() {
        ConnectAckPayload::default()
    } else {
        ConnectAckPayload::decode(&ack.payload).expect("CONNACK 尾包解码")
    };
    assert_eq!(payload.msg_head, msg_head, "CONNACK msg_head 应与配置一致");
    Arc::new(ImSession::new(
        client,
        secret.to_string(),
        ack,
        payload,
        c1i_login(secret),
    ))
}

/// PUBACK 尾包 = [code 0x00][AES(data, secret)]
fn c1i_puback_data(secret: &str, data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, secret, aes::current_hour()));
    extra
}

/// MS ack 响应体：BE64 messageId + BE64 timestamp
fn c1i_ms_ack_data(message_id: u64, timestamp: i64) -> Vec<u8> {
    let mut data = Vec::with_capacity(16);
    data.extend_from_slice(&message_id.to_be_bytes());
    data.extend_from_slice(&timestamp.to_be_bytes());
    data
}

/// 测试用文本消息
fn c1i_text_message(message_id: u64, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: "c1i-target".to_string(),
            line: 0,
        },
        from_user: "c1i_peer".to_string(),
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

fn c1i_notify(pull_type: i32, head: u64) -> Vec<u8> {
    NotifyMessage {
        r#type: pull_type,
        head,
        target: String::new(),
    }
    .encode()
}

/// broker 已收到的指定 topic PUBLISH 数
fn topic_count(broker: &MockBroker, topic: &str) -> usize {
    broker
        .received_frames()
        .iter()
        .filter(|p| matches!(p, Packet::Publish(p) if p.topic == topic))
        .count()
}

fn mp_count(broker: &MockBroker) -> usize {
    topic_count(broker, "MP")
}

/// 解密并解码全部 MP 请求体，返回请求 id（read_head）序列
fn mp_request_ids(broker: &MockBroker, secret: &str) -> Vec<u64> {
    broker
        .received_frames()
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP" => {
                let plain = aes::decrypt(&p.payload, secret, aes::current_hour(), true)?;
                let req = PullMessageRequest::decode(&plain).ok()?;
                Some(req.id)
            }
            _ => None,
        })
        .collect()
}

/// 等待 MP 请求数达到 at_least，返回最终计数
async fn wait_mp_count(broker: &MockBroker, at_least: usize, timeout: Duration) -> usize {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let n = mp_count(broker);
        if n >= at_least || tokio::time::Instant::now() >= deadline {
            return n;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// 轮询等待谓词成立
async fn wait_until<F>(mut pred: F, timeout: Duration) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// 取下一个 PushEvent（原样，不过滤）
async fn c1i_next_event(
    rx: &mut mpsc::UnboundedReceiver<PushEvent>,
    timeout: Duration,
) -> Option<PushEvent> {
    tokio::time::timeout(timeout, rx.recv())
        .await
        .ok()
        .flatten()
}

/// 取下一条 Message 事件（跳过 State/Kicked/PullFailed）
async fn c1i_next_message(
    rx: &mut mpsc::UnboundedReceiver<PushEvent>,
    timeout: Duration,
) -> Option<Message> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Some(PushEvent::Message(m))) => return Some(m),
            Ok(Some(_)) => continue,
            Ok(None) | Err(_) => return None,
        }
    }
}

// ---------------------------------------------------------------------------
// D1 单飞合并压力
// ---------------------------------------------------------------------------

/// D1 共用实现：n 条 notify 在首拉在途期间全部注入 -> 恰好 2 次 MP（首拉 + pullAgain 续拉），
/// 请求 id 序列 [0, head]，5 条消息各恰好投递一次，read_head 到达 head，静默期无第三次 MP。
async fn d1_storm_impl(n_notifies: usize, puback_delay_ms: u64) {
    let secret = "C1i-secret";
    let messages: Vec<Message> = (1..=5u64)
        .map(|id| c1i_text_message(id, &format!("m{id}")))
        .collect();
    let resp = PullMessageResult {
        messages,
        current: 5,
        head: 5,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_delay_ms,
        puback_extra_by_topic: [("MP".to_string(), c1i_puback_data(secret, &resp))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let notify = c1i_notify(0, 5);
    for _ in 0..n_notifies {
        broker.publish("MN", &notify);
    }
    tokio::task::yield_now().await;

    // 单飞合并：并发 notify 合并为 ≤2 次 MP（首拉 + 至多一次 pullAgain 续拉）。
    // 修复 O3 后，若全部 notify 在首拉前到达则恰好 1 次 MP；在途到达则 2 次。
    let mp = wait_mp_count(&broker, 1, Duration::from_secs(4)).await;
    assert!(mp >= 1, "{n_notifies} 条并发 notify 应至少触发 1 次 MP");
    tokio::time::sleep(Duration::from_millis(400)).await;
    let mp = mp_count(&broker);
    assert!(
        mp <= 2,
        "{n_notifies} 条并发 notify 应合并为 ≤2 次 MP（首拉 + 至多一次续拉），实际 {mp}"
    );
    // 请求 id 序列：首拉 id=0（初值）；若发生续拉，第二波 id=5（游标已推进）
    let ids = mp_request_ids(&broker, secret);
    assert_eq!(ids.first(), Some(&0), "首拉 id 应为初值 0");
    assert!(ids.len() <= 2, "MP 请求数应 ≤2");
    if ids.len() >= 2 {
        assert_eq!(ids[1], 5, "续拉 id 应为游标 5");
    }

    // 无丢失：5 条消息各恰好一次（第二条响应的消息被 SeenLru 去重）
    let mut ids = Vec::new();
    for _ in 0..5 {
        let m = c1i_next_message(&mut push_rx, Duration::from_secs(3))
            .await
            .expect("应收到 5 条消息");
        ids.push(m.message_id);
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2, 3, 4, 5], "消息应各投递一次且有序");
    assert_eq!(session.read_head(), 5, "read_head 应到达 head");

    // 静默期：无第三次 MP、无重复投递、无 PullFailed
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        mp_count(&broker) <= 2,
        "静默期不得出现第三次 MP（并发 notify 合并 ≤2）"
    );
    assert!(
        c1i_next_message(&mut push_rx, Duration::from_millis(300))
            .await
            .is_none(),
        "不得有重复投递"
    );
    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn d1_notify_storm_10_coalesce_and_no_loss() {
    d1_storm_impl(10, 150).await;
}

#[tokio::test]
async fn d1_notify_storm_50_coalesce_and_no_loss() {
    d1_storm_impl(50, 400).await;
}

/// D1 补充：MN.type 与 MGS/GMN topic 的 PullType 分发语义（§12.1），
/// 通过解密 MP 请求体的 type 字段独立验证。
#[tokio::test]
async fn d1b_notify_and_group_topics_map_pull_type() {
    let secret = "C1i-secret";
    let resp = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), c1i_puback_data(secret, &resp))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, _push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    // 依次注入 5 种通知。注：修复 O3 后，每次 notify 波次恰好产生 1 次 MP（唤醒先消费
    // 本批 pullAgain，不再把 notify 自身标志当作续拉条件）；每次等整波结束并静默后再
    // 注入下一条，避免 pending_type 跨波串扰。
    let cases: [(&str, Option<Vec<u8>>, i32); 5] = [
        ("MN", Some(c1i_notify(1, 0)), 1),
        ("MN", Some(c1i_notify(2, 0)), 2),
        ("MGS", None, 2),
        ("GMN", None, 2),
        ("MN", Some(c1i_notify(0, 0)), 0),
    ];
    for (topic, payload, _want) in &cases {
        let before = mp_count(&broker);
        match payload {
            Some(p) => broker.publish(topic, p),
            None => broker.publish(topic, &[]),
        }
        assert!(
            wait_until(|| mp_count(&broker) >= before + 1, Duration::from_secs(3)).await,
            "{topic} 应触发一个完整波次（1 次 MP）"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // 全部请求 type 序列应与通知一一对应（ChatRoom=1 / Group=2 / Normal=0）
    let types: Vec<i32> = broker
        .received_frames()
        .iter()
        .filter_map(|p| match p {
            Packet::Publish(p) if p.topic == "MP" => {
                let plain = aes::decrypt(&p.payload, secret, aes::current_hour(), true)?;
                PullMessageRequest::decode(&plain).ok().map(|r| r.r#type)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        types,
        vec![1, 2, 2, 2, 0],
        "MN.type/MGS/GMN 应映射为对应的 PullType 请求（ChatRoom=1/Group=2/Normal=0）"
    );
    handle.abort();
    let _ = handle.await;
}

// ---------------------------------------------------------------------------
// D2 pullAgain 终止性
// ---------------------------------------------------------------------------

/// 链式 current<head 响应：续拉至 head 后停止，不无限循环。
#[tokio::test]
async fn d2_pull_again_chain_terminates_at_head() {
    let secret = "C1i-secret";
    let mk = |ids: &[u64], current: u64, head: u64| {
        c1i_puback_data(
            secret,
            &PullMessageResult {
                messages: ids.iter().map(|id| c1i_text_message(*id, "m")).collect(),
                current,
                head,
            }
            .encode(),
        )
    };
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [(
            "MP".to_string(),
            vec![mk(&[1], 1, 3), mk(&[2], 2, 3), mk(&[3], 3, 3)],
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("MN", &c1i_notify(0, 3));

    let mut ids = Vec::new();
    for _ in 0..3 {
        let m = c1i_next_message(&mut push_rx, Duration::from_secs(3))
            .await
            .expect("链式续拉应投递 3 条消息");
        ids.push(m.message_id);
    }
    assert_eq!(ids, vec![1, 2, 3], "续拉消息应按链序投递");
    assert_eq!(session.read_head(), 3, "read_head 应推进到 head");
    assert_eq!(
        mp_request_ids(&broker, secret),
        vec![0, 1, 2],
        "每轮续拉请求 id 应跟随游标推进"
    );

    // 终止性：current==head 且无新 notify 后不得再有 MP
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(mp_count(&broker), 3, "到达 head 后必须停止续拉");
    assert!(
        c1i_next_message(&mut push_rx, Duration::from_millis(200))
            .await
            .is_none()
    );
    handle.abort();
    let _ = handle.await;
}

/// MAX_PULL_ROUNDS 触发路径：服务端 head 异常（current 永远 < head）时，
/// 单次 notify 恰好拉 MAX_PULL_ROUNDS 轮后停止；worker 存活，新 notify 可再起一轮。
#[tokio::test]
async fn d2_max_pull_rounds_bounds_runaway_head() {
    assert_eq!(MAX_PULL_ROUNDS, 64, "规格 §12.1：MAX_PULL_ROUNDS=64");
    let secret = "C1i-secret";
    let resp = c1i_puback_data(
        secret,
        &PullMessageResult {
            messages: Vec::new(),
            current: 1,
            head: 999_999,
        }
        .encode(),
    );
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), resp)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, _push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("MN", &c1i_notify(0, 999_999));
    let mp = wait_mp_count(&broker, MAX_PULL_ROUNDS as usize, Duration::from_secs(8)).await;
    assert_eq!(
        mp, MAX_PULL_ROUNDS as usize,
        "current<head 链应在 MAX_PULL_ROUNDS 轮处截断"
    );
    assert_eq!(session.read_head(), 1, "游标应推进到响应 current=1");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        mp_count(&broker),
        MAX_PULL_ROUNDS as usize,
        "截断后不得继续拉取"
    );

    // worker 存活：第二次 notify 再起一轮 64 次（不因截断退出/卡死）
    broker.publish("MN", &c1i_notify(0, 999_999));
    let mp2 = wait_mp_count(
        &broker,
        (MAX_PULL_ROUNDS * 2) as usize,
        Duration::from_secs(8),
    )
    .await;
    assert_eq!(mp2, MAX_PULL_ROUNDS as usize * 2, "第二轮应再拉 64 次");
    assert!(
        !handle.is_finished(),
        "MAX_PULL_ROUNDS 截断不得终止分发器任务"
    );
    handle.abort();
    let _ = handle.await;
}

/// 缺陷 C1-01 修复回归（原钉住用例翻转）：pull 失败路径曾残留 pull_again=true，
/// 后续 notify 被 swap(true) 吞掉且不再 notify_one，worker 永久驻留 -> 分发停摆。
/// 修复后：唤醒先消费本批 pullAgain，失败 break 后兜底 swap(false) 不误唤醒；
/// 第二次 notify 必须触发新一轮 MP + 第二个 PullFailed，第三次同样可再起（无残留标志）。
#[tokio::test]
async fn d2_pin_c1_01_pull_failure_recovers_on_subsequent_notify() {
    let secret = "C1i-secret";
    let broker = MockBroker::start(BrokerConfig {
        respond_puback: false, // QoS1 PUBACK 缺席 -> pull 超时（publish_timeout=2s）
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("MN", &c1i_notify(0, 1));
    let event = c1i_next_event(&mut push_rx, Duration::from_secs(4)).await;
    assert_eq!(
        event,
        Some(PushEvent::PullFailed(ImError::Timeout)),
        "首次拉取应超时并上报 PullFailed"
    );
    assert_eq!(mp_count(&broker), 1, "首次拉取应发出 1 次 MP");

    // 修复后：第二次 notify 必须触发新一轮 MP + 第二个 PullFailed（不再停摆）
    broker.publish("MN", &c1i_notify(0, 1));
    let event2 = c1i_next_event(&mut push_rx, Duration::from_secs(4)).await;
    assert_eq!(
        event2,
        Some(PushEvent::PullFailed(ImError::Timeout)),
        "修复后第二次 notify 应触发新一轮拉取并上报 PullFailed"
    );
    assert_eq!(mp_count(&broker), 2, "修复后第二次 notify 应发出第二次 MP");

    // 第三次 notify：证明失败路径无残留 pull_again，仍可再起一轮
    broker.publish("MN", &c1i_notify(0, 1));
    let event3 = c1i_next_event(&mut push_rx, Duration::from_secs(4)).await;
    assert_eq!(
        event3,
        Some(PushEvent::PullFailed(ImError::Timeout)),
        "第三次 notify 应再起一轮并上报 PullFailed"
    );
    assert_eq!(mp_count(&broker), 3, "第三次 notify 应发出第三次 MP");
    handle.abort();
    let _ = handle.await;
}

// ---------------------------------------------------------------------------
// D3 read_head 单调性
// ---------------------------------------------------------------------------

/// 直连对抗序列：current < read_head、current == read_head、乱序回落 -> 游标只进不退。
#[tokio::test]
async fn d3_read_head_monotonic_direct_adversarial() {
    let secret = "C1i-secret";
    // (current, head) 队列：3<10 / 10==10 / 15>10 / 2<15 / 14<15
    let currents: [(u64, u64); 5] = [(3, 10), (10, 10), (15, 15), (2, 15), (14, 15)];
    let queue: Vec<Vec<u8>> = currents
        .iter()
        .map(|(c, h)| {
            c1i_puback_data(
                secret,
                &PullMessageResult {
                    messages: Vec::new(),
                    current: *c,
                    head: *h,
                }
                .encode(),
            )
        })
        .collect();
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: c1i_connack(10),
        puback_queue_by_topic: [("MP".to_string(), queue)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 10).await;
    assert_eq!(
        session.read_head(),
        10,
        "read_head 初值应取 CONNACK msg_head"
    );

    let want_heads = [10u64, 10, 15, 15, 15];
    let want_currents = [3u64, 10, 15, 2, 14];
    for (i, (c, h)) in currents.iter().enumerate() {
        let result = session
            .pull_messages(PullType::Normal)
            .await
            .expect("pull 应成功");
        assert_eq!(
            (result.current, result.head),
            (*c, *h),
            "第 {} 次拉取响应 current/head 应原样返回",
            i + 1
        );
        assert_eq!(result.current, want_currents[i]);
        assert_eq!(
            session.read_head(),
            want_heads[i],
            "第 {} 次拉取后游标不得回退（current={c}）",
            i + 1
        );
    }
    // 请求 id 序列单调不减：[10,10,10,15,15]
    let ids = mp_request_ids(&broker, secret);
    assert_eq!(ids, vec![10, 10, 10, 15, 15], "请求 id 应跟随单调游标");
    for w in ids.windows(2) {
        assert!(w[0] <= w[1], "请求 id 必须单调不减，实际 {ids:?}");
    }
}

/// 分发器对抗序列（乱序 current）：MP 请求 id 单调不减，最终游标到达最大 current。
#[tokio::test]
async fn d3_dispatcher_request_ids_never_regress() {
    let secret = "C1i-secret";
    let currents: [(u64, u64); 4] = [(5, 20), (12, 20), (8, 20), (20, 20)];
    let queue: Vec<Vec<u8>> = currents
        .iter()
        .map(|(c, h)| {
            c1i_puback_data(
                secret,
                &PullMessageResult {
                    messages: Vec::new(),
                    current: *c,
                    head: *h,
                }
                .encode(),
            )
        })
        .collect();
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: c1i_connack(10),
        puback_queue_by_topic: [("MP".to_string(), queue)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 10).await;
    let events = session.take_events().await;
    let (dispatcher, _push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("MN", &c1i_notify(0, 20));
    assert!(
        wait_until(|| session.read_head() == 20, Duration::from_secs(3)).await,
        "游标最终应到达最大 current=20"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ids = mp_request_ids(&broker, secret);
    assert_eq!(ids, vec![10, 10, 12, 12], "乱序 current 下请求 id 不得回退");
    for w in ids.windows(2) {
        assert!(w[0] <= w[1], "请求 id 必须单调不减，实际 {ids:?}");
    }
    assert_eq!(mp_count(&broker), 4, "对抗序列应恰好 4 次拉取");
    assert_eq!(session.read_head(), 20);
    handle.abort();
    let _ = handle.await;
}

// ---------------------------------------------------------------------------
// D4 SeenLru 边界
// ---------------------------------------------------------------------------

/// 满容量 5000：恰好满时不清理；溢出按插入序清理最旧；新 id 可插入、旧集合成员仍判重。
#[test]
fn d4_seen_lru_capacity_5000_overflow_evicts_oldest() {
    assert_eq!(SEEN_LRU_CAPACITY, 5000, "规格 §12.1：容量 5000");
    let mut seen = SeenLru::new(SEEN_LRU_CAPACITY);
    assert_eq!(seen.capacity(), 5000);
    for id in 1..=5000u64 {
        assert!(seen.insert(id), "首次插入 {id} 应成功");
    }
    assert_eq!(seen.len(), 5000);
    // 恰在容量边界：全部仍判重（未溢出）
    for id in 1..=5000u64 {
        assert!(!seen.insert(id), "容量边界内 {id} 应判重");
    }
    assert_eq!(seen.len(), 5000, "边界处不得误清理");
    // 再插 1000 条新 id -> 溢出按插入序清理最旧的 1..=1000
    for id in 5001..=6000u64 {
        assert!(seen.insert(id), "新 id {id} 应插入");
    }
    assert_eq!(seen.len(), 5000, "溢出后必须保持容量");
    // 先做无副作用的存活检查（命中返回 false 不改动集合）：
    // 幸存者恰为 1001..=6000 共 5000 条
    for id in 1001..=6000u64 {
        assert!(!seen.insert(id), "幸存者 {id} 应仍判重");
    }
    assert_eq!(seen.len(), 5000, "存活检查不得改动集合");
    // 再验证最旧的 1..=1000 已被清理（重新插入返回 true；此后的级联清理不再断言成员）
    for id in 1..=1000u64 {
        assert!(seen.insert(id), "最旧的 {id} 应已被清理（可重新插入）");
    }
    assert_eq!(seen.len(), 5000);
}

/// messageId=0 永不去重不写入；容量 0 退化；重复 id 判重。
#[test]
fn d4_seen_lru_zero_id_zero_capacity_and_duplicates() {
    let mut seen = SeenLru::new(4);
    for _ in 0..100 {
        assert!(seen.insert(0), "message_id=0 永远视为新消息");
    }
    assert_eq!(seen.len(), 0, "message_id=0 不得写入集合");
    assert!(seen.is_empty());
    assert!(seen.insert(7));
    assert!(seen.insert(0), "写入其他 id 后 0 仍不判重");
    assert_eq!(seen.len(), 1, "0 不得占容量");

    // 容量 0：等价不去重（插入即被清理）
    let mut zero = SeenLru::new(0);
    assert!(zero.insert(9));
    assert_eq!(zero.len(), 0);
    assert!(zero.insert(9), "容量 0 下同一 id 再次插入仍返回 true");

    // 重复 id 判重（含交错插入）
    let mut dup = SeenLru::new(8);
    assert!(dup.insert(7));
    assert!(!dup.insert(7), "重复 id 应判重");
    assert!(dup.insert(8));
    assert!(!dup.insert(7), "交错插入后 7 仍应判重");
    assert_eq!(dup.len(), 2);
}

/// PullType 映射与未知值兜底（pull.rs 枚举契约）。
#[test]
fn d4b_pull_type_mapping_round_trip() {
    assert_eq!(PullType::default(), PullType::Normal);
    assert_eq!(PullType::Normal.as_i32(), 0);
    assert_eq!(PullType::ChatRoom.as_i32(), 1);
    assert_eq!(PullType::Group.as_i32(), 2);
    for v in 0..=2 {
        assert_eq!(PullType::from_i32(v).as_i32(), v, "i32 {v} 应往返一致");
        assert_eq!(
            PullType::from_u8(v as u8).as_u8(),
            v as u8,
            "u8 {v} 应往返一致"
        );
    }
    // 未知值兜底 Normal
    assert_eq!(PullType::from_i32(3), PullType::Normal);
    assert_eq!(PullType::from_i32(-1), PullType::Normal);
    assert_eq!(PullType::from_i32(i32::MIN), PullType::Normal);
    assert_eq!(PullType::from_u8(200), PullType::Normal);
    assert_eq!(PullType::from_u8(PullType::Group.as_u8()), PullType::Group);
}

// ---------------------------------------------------------------------------
// D5 send_text 编码
// ---------------------------------------------------------------------------

/// 黄金字节断言（手工按 proto-spec §4 字段号独立推导，与实现无关）：
/// Message{1=Conversation*,2=from_user*,3=MessageContent*}；
/// Conversation{1*=type,2*=target,3*=line}；
/// MessageContent{1*=type,2=searchable,3=push,8=persist_flag}（content 留空不上线）。
#[test]
fn d5_golden_bytes_hand_computed_ascii_and_chinese() {
    // ASCII 基准（手工推导，交叉核对既有黄金向量）
    let ascii = build_text_message(0, "u1", "me", "hi", 0).encode();
    assert_eq!(
        hex::encode(&ascii),
        "0a08080012027531180012026d651a0c0800120268691a0268694003",
        "ASCII 黄金编码与 proto-spec §4 字段号一致（content 留空不上线）"
    );
    // 中文基准（手工推导：中=UTF-8 E4 B8 AD）
    let chinese = build_text_message(0, "t", "u", "中", 0).encode();
    assert_eq!(
        hex::encode(&chinese),
        "0a07080012017418001201751a0e08001203e4b8ad1a03e4b8ad4003",
        "中文黄金编码：多字节字符完整上线，字段号与 §4 一致（content 留空不上线）"
    );

    // required 上线硬断言：Message 3 个 required 全部在 wire 上；
    // type=0（proto2 required）与 persist_flag=3 必须显式上线
    let fields = read_fields(&ascii).expect("Message wire");
    let numbers: Vec<u32> = fields.iter().map(|f| f.no).collect();
    assert_eq!(numbers, vec![1, 2, 3], "Message required 字段号 1/2/3");
    let conv = fields
        .iter()
        .find(|f| f.no == 1 && f.wire == WIRE_BYTES)
        .and_then(|f| f.as_bytes())
        .expect("conversation 子报文");
    let conv_numbers: Vec<u32> = read_fields(conv)
        .expect("Conversation wire")
        .iter()
        .map(|f| f.no)
        .collect();
    assert_eq!(conv_numbers, vec![1, 2, 3], "Conversation required 1/2/3");
    let content = fields
        .iter()
        .find(|f| f.no == 3 && f.wire == WIRE_BYTES)
        .and_then(|f| f.as_bytes())
        .expect("content 子报文");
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
        "type=0 为 proto2 required，必须上线"
    );
    assert_eq!(
        content_fields
            .iter()
            .find(|f| f.no == 8 && f.wire == WIRE_VARINT)
            .and_then(|f| f.as_varint()),
        Some(3),
        "persist_flag=3（Persist_And_Count）"
    );
}

/// push_content 恰 60/61 字符边界：按字符截断，多字节字符不得劈开。
#[test]
fn d5_push_content_char_boundary_no_utf8_split() {
    assert_eq!(PUSH_CONTENT_MAX_CHARS, 60, "规格 §12.2：上限 60 字符");
    // 61 个中文（3B/char）：push 截到 60 字符（180B），searchable 保留全文（183B），content 留空
    let m61 = build_text_message(0, "t", "u", &"中".repeat(61), 0);
    assert_eq!(m61.content.push_content, "中".repeat(60));
    assert_eq!(m61.content.push_content.chars().count(), 60);
    assert_eq!(
        m61.content.push_content.len(),
        180,
        "60 个中文应为 180 字节"
    );
    assert_eq!(m61.content.content, "", "content 留空（对齐 oracle）");
    assert_eq!(m61.content.content.len(), 0);
    assert_eq!(m61.content.searchable_content.len(), 183);
    // 恰 60 字符：不截断
    let m60 = build_text_message(0, "t", "u", &"中".repeat(60), 0);
    assert_eq!(m60.content.push_content, "中".repeat(60));
    // 混合边界：59 ASCII + 中文 + 5 ASCII。若按字节截到 60B 会把「中」劈成半个字符；
    // 按字符截断必须保留完整「中」在第 60 字符处
    let mixed_text = format!("{}中{}", "a".repeat(59), "b".repeat(5));
    let mixed = build_text_message(0, "t", "u", &mixed_text, 0);
    assert_eq!(
        mixed.content.push_content,
        format!("{}中", "a".repeat(59)),
        "第 60 字符必须是完整的「中」"
    );
    assert_eq!(mixed.content.push_content.len(), 62);
    assert_eq!(
        &mixed.content.push_content.as_bytes()[59..62],
        &[0xE4, 0xB8, 0xAD],
        "截断点不得劈开 UTF-8 序列"
    );
    assert_eq!(mixed.content.content, "", "content 留空（对齐 oracle）");
    // 4 字节 emoji 同理
    let emoji = build_text_message(0, "t", "u", &"😀".repeat(61), 0);
    assert_eq!(emoji.content.push_content.chars().count(), 60);
    assert_eq!(
        emoji.content.push_content.len(),
        240,
        "60 个 4 字节 emoji = 240B"
    );
    assert_eq!(emoji.content.content.chars().count(), 0, "content 留空");
}

/// 中文长文本端到端：MS 请求体（AES 会话密钥）可解密、字段语义正确；ack 双 BE64 大值解析。
#[tokio::test]
async fn d5_send_text_chinese_end_to_end() {
    let secret = "C1i-secret";
    let message_id = 4_611_686_018_427_387_905u64; // 2^62+1，u64 全链路不掉精度
    let timestamp = 1_797_112_323_466i64;
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "MS".to_string(),
            c1i_puback_data(secret, &c1i_ms_ack_data(message_id, timestamp)),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;

    let text = "中".repeat(61);
    let sent = session
        .send_text(0, "wftest001", &text, 0)
        .await
        .expect("send_text 应成功");
    assert_eq!(
        sent,
        Sent {
            message_id,
            server_timestamp: timestamp
        },
        "ack 双 BE64 应精确解析（含 2^62+1 大 id）"
    );

    let frames = broker.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            Packet::Publish(p) if p.topic == "MS" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 MS PUBLISH");
    assert_eq!(publish.qos, 1, "MS 请求应为 QoS1");
    let plain = aes::decrypt(&publish.payload, secret, aes::current_hour(), true)
        .expect("MS 请求体应以会话密钥可解密");
    let message = Message::decode(&plain).expect("MS 请求体解码");
    assert_eq!(message.conversation.r#type, 0);
    assert_eq!(message.conversation.target, "wftest001");
    assert_eq!(message.conversation.line, 0);
    assert_eq!(message.from_user, "C1i-user", "from_user 取登录 userId");
    assert_eq!(message.content.r#type, 0);
    assert_eq!(message.content.persist_flag, 3);
    assert_eq!(message.content.content, "", "content 留空（对齐 oracle）");
    assert_eq!(message.content.searchable_content, text);
    assert_eq!(
        message.content.push_content,
        "中".repeat(60),
        "push_content 截到 60 字符且不劈开 UTF-8"
    );
    assert_eq!(message.content.push_content.chars().count(), 60);
}

// ---------------------------------------------------------------------------
// D6 MS ack 畸形
// ---------------------------------------------------------------------------

/// code=0 且无响应体 / 截断 BE64（1..15B）-> 明确 Protocol 错误，不 panic。
#[tokio::test]
async fn d6_ms_ack_empty_and_truncated_bodies_error_mapping() {
    let secret = "C1i-secret";
    let ack16 = c1i_ms_ack_data(0xA5A5_5A5A_1234_5678, 1_797_112_323_466);
    let mut queue: Vec<Vec<u8>> = vec![vec![]]; // code=0 且无响应体 -> Ok(None) -> 「缺少响应体」
    for n in 1..=15usize {
        queue.push(c1i_puback_data(secret, &ack16[..n]));
    }
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [("MS".to_string(), queue)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;

    // 第 1 发：空响应体
    let err = session
        .send_text(0, "t", "x", 0)
        .await
        .expect_err("空响应体应报错");
    match &err {
        ImError::Protocol(msg) => assert!(msg.contains("缺少响应体"), "实际 {msg}"),
        other => panic!("应为 Protocol 错误，实际 {other:?}"),
    }
    // 第 2..16 发：截断体 1..15B
    for n in 1..=15usize {
        let err = session
            .send_text(0, "t", "x", 0)
            .await
            .expect_err("截断 ack 应报错");
        match &err {
            ImError::Protocol(msg) => {
                assert!(msg.contains("长度不足"), "{n}B 应报长度不足，实际 {msg}");
                assert!(
                    msg.contains(&n.to_string()),
                    "错误应携带实际长度 {n}，实际 {msg}"
                );
            }
            other => panic!("{n}B 应为 Protocol 错误，实际 {other:?}"),
        }
    }
}

/// 非 0 code 全目录映射 Server(u8) + 中文文案；code 非 0 时优先于响应体解析。
#[tokio::test]
async fn d6_ms_ack_error_catalog_and_code_precedence() {
    let secret = "C1i-secret";
    let cases: [(u8, &str); 8] = [
        (245, "用户被封"),
        (246, "黑名单"),
        (249, "超时"),
        (250, "频率超限"),
        (251, "参数非法"),
        (253, "不存在"),
        (254, "未实现"),
        (200, "服务端错误"),
    ];
    for (code, text) in cases {
        let broker = MockBroker::start(BrokerConfig {
            puback_extra_by_topic: [("MS".to_string(), vec![code])].into_iter().collect(),
            ..BrokerConfig::default()
        })
        .await;
        let session = c1i_session(&broker, secret, 0).await;
        let err = session
            .send_text(0, "t", "x", 0)
            .await
            .expect_err("非 0 code 应失败");
        assert_eq!(err, ImError::Server(code), "code={code}");
        assert!(
            err.to_string().contains(text),
            "code={code} 文案应含「{text}」，实际 {err}"
        );
    }

    // code 非 0 + 合法 16B 体：code 优先，不得解析体
    let ack16 = c1i_ms_ack_data(42, 1_797_112_323_466);
    let mut precedence = vec![251u8];
    precedence.extend_from_slice(&aes::encrypt(&ack16, secret, aes::current_hour()));
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MS".to_string(), precedence)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let err = session
        .send_text(0, "t", "x", 0)
        .await
        .expect_err("code 优先于体");
    assert_eq!(err, ImError::Server(251));
}

/// 超长体（>16B）与全 0xFF 垃圾体：不 panic，行为为「取前 16B 宽容解析」（记录为观察项）。
#[tokio::test]
async fn d6_ms_ack_overlong_and_garbage_lenient_no_panic() {
    let secret = "C1i-secret";
    // 超长体：16B 合法 ack + 100B 尾巴 -> Ok(Sent)（宽容解析，尾巴忽略）
    let ack16 = c1i_ms_ack_data(7_777_777_777, -1);
    let mut overlong = ack16.clone();
    overlong.extend_from_slice(&[0x77u8; 100]);
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MS".to_string(), c1i_puback_data(secret, &overlong))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let sent = session
        .send_text(0, "t", "x", 0)
        .await
        .expect("超长体不应 panic");
    assert_eq!(
        sent,
        Sent {
            message_id: 7_777_777_777,
            server_timestamp: -1
        },
        "超长体按前 16B 解析（宽容行为，见报告观察项 O2）"
    );

    // 全 0xFF 垃圾体：u64::MAX / i64(-1)，定义明确不 panic
    let broker2 = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MS".to_string(), c1i_puback_data(secret, &[0xFFu8; 16]))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session2 = c1i_session(&broker2, secret, 0).await;
    let sent2 = session2
        .send_text(0, "t", "x", 0)
        .await
        .expect("垃圾体不应 panic");
    assert_eq!(
        sent2,
        Sent {
            message_id: u64::MAX,
            server_timestamp: -1
        }
    );
}

// ---------------------------------------------------------------------------
// D7 Kicked 状态机
// ---------------------------------------------------------------------------

/// ROFL -> Kicked 事件 + ConnState::Kicked + 主动断开 + 分发器退出 + 后续请求全部失败。
#[tokio::test]
async fn d7_rofl_kicked_state_machine_and_post_kick_failures() {
    let secret = "C1i-secret";
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("ROFL", b"1");
    let event = c1i_next_event(&mut push_rx, Duration::from_secs(2)).await;
    assert_eq!(
        event,
        Some(PushEvent::Kicked("1".to_string())),
        "应上报 Kicked 事件"
    );
    assert_eq!(
        session.state().conn,
        ConnState::Kicked,
        "状态应迁移到 Kicked"
    );

    // 分发器应退出（run 循环 break），事件流随之关闭
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("分发器应在 ROFL 后退出")
        .expect("run 不应 panic");
    assert!(push_rx.recv().await.is_none(), "分发器退出后事件流应关闭");
    assert!(!session.is_connected().await, "ROFL 后应主动断开");

    // 后续 request/pull/send 全部失败（不再发送任何 MP/MS）
    let err = session
        .request("MP", b"x")
        .await
        .expect_err("断开后 request 应失败");
    assert!(matches!(err, ImError::Transport(_)), "实际 {err}");
    let err = session
        .pull_messages(PullType::Normal)
        .await
        .expect_err("断开后 pull 应失败");
    assert!(matches!(err, ImError::Transport(_)), "实际 {err}");
    let err = session
        .send_text(0, "t", "x", 0)
        .await
        .expect_err("断开后 send 应失败");
    assert!(matches!(err, ImError::Transport(_)), "实际 {err}");

    // 状态保持 Kicked，不被后续失败操作改写为 Disconnected
    assert_eq!(
        session.state().conn,
        ConnState::Kicked,
        "Kicked 语义必须保持"
    );
    // 断开后不得再发出任何 MP/MS
    assert_eq!(mp_count(&broker), 0, "断开后不得发出 MP");
    assert_eq!(topic_count(&broker, "MS"), 0, "断开后不得发出 MS");
}

/// ROFL 原因串：UTF-8 原样保留；非 UTF-8 payload 走 lossy 替换不 panic。
#[tokio::test]
async fn d7_rofl_reason_preserved_and_non_utf8_lossy() {
    let secret = "C1i-secret";
    // UTF-8 原因串
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());
    broker.publish("ROFL", b"kicked: another device (uid=1001)");
    let event = c1i_next_event(&mut push_rx, Duration::from_secs(2)).await;
    assert_eq!(
        event,
        Some(PushEvent::Kicked(
            "kicked: another device (uid=1001)".to_string()
        )),
        "UTF-8 原因串应原样保留"
    );
    handle.abort();
    let _ = handle.await;

    // 非 UTF-8 payload
    let broker2 = MockBroker::start(BrokerConfig::default()).await;
    let session2 = c1i_session(&broker2, secret, 0).await;
    let events2 = session2.take_events().await;
    let (dispatcher2, mut push_rx2) = PushDispatcher::new(session2.clone(), events2);
    let handle2 = tokio::spawn(dispatcher2.run());
    let raw: &[u8] = &[0xFF, 0xFE, 0x41];
    broker2.publish("ROFL", raw);
    let event2 = c1i_next_event(&mut push_rx2, Duration::from_secs(2)).await;
    let expected = String::from_utf8_lossy(raw).into_owned();
    assert_eq!(
        event2,
        Some(PushEvent::Kicked(expected)),
        "非 UTF-8 payload 应 lossy 替换且不 panic"
    );
    assert_eq!(session2.state().conn, ConnState::Kicked);
    handle2.abort();
    let _ = handle2.await;
}

// ---------------------------------------------------------------------------
// D8 take_events 兜底
// ---------------------------------------------------------------------------

/// 不消费 push 事件流时分发不阻塞不丢失：20 MN + 1000 MS 直投全部送达（无界通道兜底）。
#[tokio::test]
async fn d8_unconsumed_receiver_no_block_no_loss() {
    let secret = "C1i-secret";
    let pulled = c1i_puback_data(
        secret,
        &PullMessageResult {
            messages: vec![c1i_text_message(1, "pulled")],
            current: 1,
            head: 1,
        }
        .encode(),
    );
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), pulled)].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    // 注入阶段完全不消费 push_rx
    let notify = c1i_notify(0, 1);
    for _ in 0..20 {
        broker.publish("MN", &notify);
    }
    // 1000 条直投分批注入（每 16 条让步一次，防 mock broker broadcast 缓冲 lag 断连）
    for i in 0..1000u64 {
        broker.publish("MS", &c1i_text_message(1000 + i, "direct").encode());
        if i % 16 == 15 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // 分发不被「无人消费」阻塞：MN 仍触发 MP 拉取
    let mp = wait_mp_count(&broker, 1, Duration::from_secs(3)).await;
    assert!(mp >= 1, "不消费事件流时 MN 仍应触发拉取，实际 MP={mp}");

    // 排空：1000 条直投 + 1 条拉取（重复拉取去重）全部送达，无丢失无重复
    let mut ids: Vec<u64> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while ids.len() < 1001 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), push_rx.recv()).await {
            Ok(Some(PushEvent::Message(m))) => ids.push(m.message_id),
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    ids.sort_unstable();
    let unique: HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(
        ids.len(),
        unique.len(),
        "不得有重复投递，实际 {:?}",
        {
            let mut dups = ids.clone();
            dups.dedup();
            dups.len()
        }
    );
    let mut expected: Vec<u64> = (1000u64..2000).collect();
    expected.push(1);
    expected.sort_unstable();
    assert_eq!(ids, expected, "1000 条直投 + 1 条拉取应全部送达");
    assert_eq!(session.read_head(), 1, "read_head 应到达 head");
    handle.abort();
    let _ = handle.await;
}

/// 状态事件转发：半开断开 -> Disconnected -> Reconnecting(0) -> 重连成功 -> Connected。
/// （初始 connect 不产生 Connected 事件——由 reconnect_loop 在重连成功后发出，见观察项 O1。）
#[tokio::test]
async fn d8_state_events_forwarded_through_reconnect_cycle() {
    let secret = "C1i-secret";
    let broker = MockBroker::start(BrokerConfig {
        respond_ping: false, // 2 次无 PINGRESP 判半开 -> 断开 -> 自动重连
        ..BrokerConfig::default()
    })
    .await;
    let session = c1i_session(&broker, secret, 0).await;
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let mut states = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !states.contains(&ConnState::Connected) && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(200), push_rx.recv()).await {
            Ok(Some(PushEvent::State(s))) => states.push(s),
            Ok(Some(_)) => continue,
            _ => {}
        }
    }
    assert_eq!(
        states,
        vec![
            ConnState::Disconnected,
            ConnState::Reconnecting { attempt: 0 },
            ConnState::Connected,
        ],
        "状态事件序列应严格为 Disconnected -> Reconnecting(0) -> Connected，实际 {states:?}"
    );
    assert_eq!(
        session.state().conn,
        ConnState::Connected,
        "会话状态应同步为 Connected"
    );
    handle.abort();
    let _ = handle.await;
}

/// take_events 语义：第二次取到的是已关闭哑接收端（立即 None）；
/// 第一次取走的接收端继续收到后续事件（不与哑接收端争抢）。
#[tokio::test]
async fn d8_take_events_twice_second_closed_first_keeps_working() {
    let secret = "C1i-secret";
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = c1i_session(&broker, secret, 0).await;

    let mut rx1 = session.take_events().await;
    let mut rx2 = session.take_events().await;
    // 第二接收端：已关闭通道 -> recv 立即返回 None（不得挂起）
    match tokio::time::timeout(Duration::from_millis(300), rx2.recv()).await {
        Ok(None) => {}
        Ok(Some(event)) => panic!("哑接收端不应收到事件，实际 {event:?}"),
        Err(_) => panic!("哑接收端 recv 挂起——应为已关闭通道（立即 None）"),
    }
    // 第一接收端继续工作：MS 直投事件送达（跳过 PingResp）
    broker.publish("MS", &c1i_text_message(11, "x").encode());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut got_publish = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), rx1.recv()).await {
            Ok(Some(ClientEvent::Publish { topic, .. })) => {
                assert_eq!(topic, "MS");
                got_publish = true;
                break;
            }
            Ok(Some(_)) => continue, // PingResp 等
            _ => break,
        }
    }
    assert!(got_publish, "第一次取走的接收端应继续收到直投事件");
    // 再次注入仍进第一接收端（哑接收端替换不影响已取走的通道）
    broker.publish("MS", &c1i_text_message(12, "y").encode());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut got_second = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(300), rx1.recv()).await {
            Ok(Some(ClientEvent::Publish { topic, .. })) => {
                assert_eq!(topic, "MS");
                got_second = true;
                break;
            }
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    assert!(got_second, "后续事件应继续进入第一接收端");
}
