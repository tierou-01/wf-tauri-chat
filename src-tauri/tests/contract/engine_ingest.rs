// WF-CUSTOM: M2-T12 engine 入库编排契约用例（MessageStored/Duplicate/直投/事件转发） [M2-T12]
use std::sync::Arc;

use tokio::sync::mpsc;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, ImEngine};
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::push::PushEvent;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::conversation::ConvKey;
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus};

/// WF-CUSTOM: T13 起 engine 在 MessageStored 后追加 ConversationUpdated；helper 跳过会话事件，
/// 保持既有用例对消息事件的断言序列不变 [M2-T13]
async fn next_msg_event(handle: &mut wf_tauri_chat_lib::im::engine::EngineHandle) -> wf_tauri_chat_lib::im::engine::EngineEvent {
    loop {
        let event = handle.next_event().await.expect("event");
        if matches!(event, wf_tauri_chat_lib::im::engine::EngineEvent::ConversationUpdated(_)) {
            continue;
        }
        return event;
    }
}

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
        user_id: "SYNTH-user".to_string(),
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

fn message(id: u64, from: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: "echo_bot".to_string(),
            line: 0,
        },
        from_user: from.to_string(),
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
        to_user: "SYNTH-user".to_string(),
        to: Vec::new(),
    }
}

/// 入库幂等 + MS 直投不入库 + 事件转发。
#[tokio::test]
async fn engine_ingest_dedup_and_direct() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = engine.spawn(rx);

    tx.send(PushEvent::Message(message(100, "SYNTH-user", "hello")))
        .expect("send");
    match next_msg_event(&mut handle).await {
        EngineEvent::MessageStored { seq, message } => {
            assert_eq!(seq, Some(1));
            assert_eq!(message.message_id, 100);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);

    tx.send(PushEvent::Message(message(100, "SYNTH-user", "hello")))
        .expect("send");
    match next_msg_event(&mut handle).await {
        EngineEvent::Duplicate { message_id } => assert_eq!(message_id, 100),
        other => panic!("unexpected event: {other:?}"),
    }
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);

    tx.send(PushEvent::Message(message(0, "SYNTH-user", "direct")))
        .expect("send");
    match next_msg_event(&mut handle).await {
        EngineEvent::MessageStored { seq, message } => {
            assert_eq!(seq, None);
            assert_eq!(message.message_id, 0);
        }
        other => panic!("unexpected event: {other:?}"),
    }
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);

    tx.send(PushEvent::State(ConnState::Connected))
        .expect("send");
    assert!(matches!(
        next_msg_event(&mut handle).await,
        EngineEvent::State(ConnState::Connected)
    ));
    tx.send(PushEvent::Kicked("1".to_string())).expect("send");
    assert!(matches!(
        next_msg_event(&mut handle).await,
        EngineEvent::Kicked(_)
    ));
    tx.send(PushEvent::PullFailed(ImError::Timeout))
        .expect("send");
    assert!(matches!(
        next_msg_event(&mut handle).await,
        EngineEvent::PullFailed(ImError::Timeout)
    ));

    handle.shutdown().await;
    assert!(handle.next_event().await.is_none());
}

/// 入库字段映射（content_type 原样存、local_ts 注入、is_from_self 判定）。
#[tokio::test]
async fn engine_stores_fields() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = engine.spawn(rx);

    tx.send(PushEvent::Message(message(7, "other", "hi")))
        .expect("send");
    assert!(matches!(
        next_msg_event(&mut handle).await,
        EngineEvent::MessageStored { seq: Some(_), .. }
    ));
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    assert_eq!(page.len(), 1);
    let stored = &page[0];
    assert_eq!(stored.message_id, Some(7));
    assert_eq!(stored.from_user, "other");
    assert_eq!(stored.to_user, "SYNTH-user");
    assert_eq!(stored.content_type, 0);
    assert_eq!(stored.searchable, "hi");
    assert_eq!(stored.push_content, "hi");
    assert_eq!(stored.persist_flag, 3);
    assert_eq!(stored.server_ts, 12345);
    assert_eq!(stored.local_ts, 1000);
    assert_eq!(stored.status, MsgStatus::Sent);
    assert!(!stored.is_from_self);

    tx.send(PushEvent::Message(message(8, "SYNTH-user", "mine")))
        .expect("send");
    assert!(matches!(
        next_msg_event(&mut handle).await,
        EngineEvent::MessageStored { seq: Some(_), .. }
    ));
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    let mine = page
        .iter()
        .find(|message| message.message_id == Some(8))
        .expect("self message");
    assert!(mine.is_from_self);

    handle.shutdown().await;
}
