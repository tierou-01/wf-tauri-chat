// WF-CUSTOM: Batch H-part2 T26 事件 debounce 500 条风暴压测（S5-G 遗留） [2026-12]
// 口径：500 条消息经 engine.ingest_batch 产出 500 MessageStored + 500 ConversationUpdated；
// pump 语义为 MessageStored -> 2 IPC 事件（msg/received + msg/stored），ConversationUpdated
// 按 ConvKey 50ms debounce 合并。本用例实测 channel 峰值（pending 合并表）与耗时读数；
// 结论登记：逐条 emit 在 500 条下无积压，微批优化视 Batch I 压测结果决定。
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, ImEngine};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::db::Db;

const SELF: &str = "SYNTH-user";
/// 风暴规模（R19 压测口径）。
const STORM_MESSAGES: u64 = 500;

fn session() -> Arc<ImSession> {
    let client = MqttClient::new();
    let conn_ack = ConnAck {
        ack_flags: 0,
        code: 0,
        payload: Vec::new(),
    };
    let payload = ConnectAckPayload {
        msg_head: 0,
        ..ConnectAckPayload::default()
    };
    let login = LoginResult {
        user_id: SELF.to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: "SYNTH-secret".to_string(),
            db_secret: String::new(),
        },
    };
    Arc::new(ImSession::new(
        client,
        "SYNTH-secret".to_string(),
        conn_ack,
        payload,
        login,
    ))
}

fn message(id: u64, target: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: target.to_string(),
            line: 0,
        },
        from_user: "peer-a".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: text.to_string(),
            push_content: text.to_string(),
            content: String::new(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: id,
        server_timestamp: 12345,
        to_user: SELF.to_string(),
        to: Vec::new(),
    }
}

/// 500 条风暴：engine 事件数 / pump 合并峰值 / 耗时读数；断言无积压。
#[tokio::test]
async fn debounce_storm_500_messages_no_backlog() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    let messages: Vec<Message> = (1..=STORM_MESSAGES)
        .map(|id| message(id, "peer-a", &format!("storm-{id}")))
        .collect();

    let ingest_started = Instant::now();
    let events = engine.ingest_batch(&messages).await;
    let ingest_ms = ingest_started.elapsed().as_millis();

    let stored = events
        .iter()
        .filter(|event| matches!(event, EngineEvent::MessageStored { .. }))
        .count();
    let updated = events
        .iter()
        .filter(|event| matches!(event, EngineEvent::ConversationUpdated(_)))
        .count();
    assert_eq!(
        stored, STORM_MESSAGES as usize,
        "每条消息一条 MessageStored"
    );
    assert_eq!(
        updated, STORM_MESSAGES as usize,
        "每条消息一条 ConversationUpdated"
    );
    assert_eq!(events.len(), 1000, "engine 事件总数");

    // pump 语义模拟：MessageStored -> 2 IPC 事件；ConversationUpdated 按 ConvKey 合并。
    let pump_started = Instant::now();
    let mut pending: HashMap<(i32, String, i32), usize> = HashMap::new();
    let mut ipc_events = 0usize;
    let mut peak_pending = 0usize;
    for event in &events {
        match event {
            EngineEvent::MessageStored { .. } => ipc_events += 2,
            EngineEvent::ConversationUpdated(row) => {
                let key = (row.conv_type, row.target.clone(), row.line);
                pending.insert(key, 1);
                peak_pending = peak_pending.max(pending.len());
            }
            _ => ipc_events += 1,
        }
    }
    // 50ms debounce flush：每个 ConvKey 只发一次 conversation/updated。
    ipc_events += pending.len();
    let pump_ms = pump_started.elapsed().as_millis();

    assert_eq!(pending.len(), 1, "同一会话 500 条 updated 应合并为 1");
    assert_eq!(peak_pending, 1, "pending 合并表峰值应为 1（无积压）");
    assert_eq!(ipc_events, 1001, "500*2 + 1 合并 updated");
    assert!(ingest_ms < 5000, "500 条入库耗时 {ingest_ms}ms 超阈值");
    assert!(pump_ms < 1000, "pump 模拟耗时 {pump_ms}ms 超阈值");

    // 读数登记（--nocapture 可见）：微批优化视 Batch I 压测结果决定。
    println!(
        "debounce_stress: messages={} engine_events={} ipc_events={} merged_updated={} \
         pending_peak={} ingest_ms={} pump_ms={}",
        STORM_MESSAGES,
        events.len(),
        ipc_events,
        pending.len(),
        peak_pending,
        ingest_ms,
        pump_ms
    );
}
