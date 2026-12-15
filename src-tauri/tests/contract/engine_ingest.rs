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
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, PullMessageResult,
};
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

/// WF-CUSTOM: T13 起 engine 在 MessageStored 后追加 ConversationUpdated；helper 跳过会话事件，
/// 保持既有用例对消息事件的断言序列不变 [M2-T13]
async fn next_msg_event(
    handle: &mut wf_tauri_chat_lib::im::engine::EngineHandle,
) -> wf_tauri_chat_lib::im::engine::EngineEvent {
    loop {
        let event = handle.next_event().await.expect("event");
        if matches!(
            event,
            wf_tauri_chat_lib::im::engine::EngineEvent::ConversationUpdated(_)
        ) {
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

/// T18 生产接线：ingest_pulled 成功轮次推进 read_head 并落库。
#[tokio::test]
async fn ingest_pulled_success_advances_read_head() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let session = session();
    session.attach_store(Arc::clone(&db)).await.expect("attach");
    let engine = ImEngine::new(
        session.clone(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let result = PullMessageResult {
        messages: vec![message(100, "other", "hello")],
        current: 7,
        head: 7,
    };
    let stored = engine.ingest_pulled(result).await.expect("ingest");
    assert_eq!(stored, 1);
    assert_eq!(session.read_head(), 7, "成功轮次应推进 read_head");
    assert_eq!(
        db.read_head().await.expect("read_head"),
        7,
        "read_head 应落库"
    );
}

/// D-07：入库失败轮次不推进 read_head（headless ingest 生产接线语义）。
#[tokio::test]
async fn ingest_pulled_store_failure_keeps_read_head() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let session = session();
    session.attach_store(Arc::clone(&db)).await.expect("attach");
    let engine = ImEngine::new(
        session.clone(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    // 破坏 messages 表，强制入库失败（StoreFailed 路径）
    sqlx::raw_sql(sqlx::AssertSqlSafe("DROP TABLE messages".to_string()))
        .execute(db.pool())
        .await
        .expect("drop messages");
    let result = PullMessageResult {
        messages: vec![message(100, "other", "will-fail")],
        current: 5,
        head: 5,
    };
    let err = engine
        .ingest_pulled(result)
        .await
        .expect_err("入库失败应返回 Err");
    assert!(matches!(err, StoreError::Sql(_)), "应为 SQL 错误: {err:?}");
    assert_eq!(session.read_head(), 0, "D-07：失败轮次不得推进 read_head");
    assert_eq!(db.read_head().await.expect("read_head"), 0);
}

/// F-1 回归：插入成功但 apply_message 失败的消息，重拉命中 Duplicate 时补偿重放会话元数据；
/// 已计入的重复消息只发 Duplicate，不重复累加未读。
#[tokio::test]
async fn engine_duplicate_replays_conversation_compensation() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = engine.spawn(rx);

    // 模拟「插入成功但 apply_message 失败」：直接入库，不更新会话（会话行缺失）
    let lost = StoredMessage {
        seq: None,
        message_id: Some(100),
        conv_type: 0,
        target: "echo_bot".to_string(),
        line: 0,
        from_user: "other".to_string(),
        to_user: "SYNTH-user".to_string(),
        content_type: 0,
        searchable: "lost-conv".to_string(),
        push_content: "lost-conv".to_string(),
        raw_content: None,
        persist_flag: 3,
        server_ts: 12345,
        local_ts: 1000,
        status: MsgStatus::Sent,
        error_code: None,
        is_from_self: false,
        gap_before: false,
    };
    let seq = MessageStore::insert(&db, &lost)
        .await
        .expect("insert")
        .expect("应插入");
    let key = ConvKey::new(0, "echo_bot", 0);
    assert!(
        ConversationStore::get(&db, key.clone())
            .await
            .expect("get")
            .is_none(),
        "前置：会话尚未计入该消息"
    );

    // 重拉同一消息 -> Duplicate + 补偿 ConversationUpdated
    tx.send(PushEvent::Message(message(100, "other", "lost-conv")))
        .expect("send");
    let mut duplicate = false;
    let mut updated = None;
    for _ in 0..2 {
        match handle.next_event().await.expect("event") {
            EngineEvent::Duplicate { message_id } => {
                assert_eq!(message_id, 100);
                duplicate = true;
            }
            EngineEvent::ConversationUpdated(row) => updated = Some(row),
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert!(duplicate, "重拉应命中 Duplicate 分支");
    let row = updated.expect("补偿应产出 ConversationUpdated");
    assert_eq!(row.last_seq, seq, "补偿应把会话 last_seq 推进到该消息");
    assert_eq!(row.last_message_id, 100);
    assert_eq!(row.unread, 1, "补偿应补记未读");

    // 再次重拉：会话已计入 -> 只发 Duplicate，不重复累加未读
    tx.send(PushEvent::Message(message(100, "other", "lost-conv")))
        .expect("send");
    match handle.next_event().await.expect("event") {
        EngineEvent::Duplicate { message_id } => assert_eq!(message_id, 100),
        other => panic!("unexpected event: {other:?}"),
    }
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("会话行");
    assert_eq!(row.unread, 1, "已计入的重复消息不得重复累加未读");

    handle.shutdown().await;
}
