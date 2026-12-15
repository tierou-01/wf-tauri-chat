// WF-CUSTOM: M2-T14 历史分页/gap 标记契约用例（无网络） [M2-T14]
use std::collections::HashSet;
use std::sync::Arc;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, ImEngine};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::conversation::ConvKey;
use wf_tauri_chat_lib::store::db::{Db, META_GAP_EVENTS, META_GAP_LAST};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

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

fn pb_message(id: u64, target: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: target.to_string(),
            line: 0,
        },
        from_user: "other".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: text.to_string(),
            push_content: text.to_string(),
            content: String::new(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: id,
        server_timestamp: id as i64,
        to_user: "SYNTH-user".to_string(),
        to: Vec::new(),
    }
}

fn stored(id: u64, target: &str, local_ts: i64) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: Some(id),
        conv_type: 0,
        target: target.to_string(),
        line: 0,
        from_user: "other".to_string(),
        to_user: "SYNTH-user".to_string(),
        content_type: 0,
        searchable: format!("text-{id}"),
        push_content: String::new(),
        raw_content: None,
        persist_flag: 3,
        server_ts: local_ts,
        local_ts,
        status: MsgStatus::Sent,
        error_code: None,
        is_from_self: false,
        gap_before: false,
    }
}

/// 游标 = 本地 seq：500 条 × limit 50 = 10 页，覆盖全量、无重复、无遗漏。
#[tokio::test]
async fn page_500_ten_pages_no_dup_no_gap() {
    let db = Db::open_in_memory().await.expect("open");
    for id in 1..=500u64 {
        MessageStore::insert(&db, &stored(id, "echo_bot", id as i64))
            .await
            .expect("insert");
    }
    let key = ConvKey::new(0, "echo_bot", 0);
    let mut seqs = Vec::new();
    let mut before = None;
    let mut pages = 0;
    loop {
        let page = MessageStore::page(&db, key.clone(), before, 50)
            .await
            .expect("page");
        if page.is_empty() {
            break;
        }
        pages += 1;
        assert!(
            page.windows(2)
                .all(|window| window[0].seq.expect("seq") < window[1].seq.expect("seq")),
            "页内应按 seq 升序"
        );
        before = page.first().and_then(|message| message.seq);
        seqs.extend(page.into_iter().map(|message| message.seq.expect("seq")));
    }
    assert_eq!(pages, 10, "500 条 × limit 50 应为 10 页");
    assert_eq!(seqs.len(), 500);
    let unique: HashSet<i64> = seqs.iter().copied().collect();
    assert_eq!(unique.len(), 500, "seq 不应重复");
    let mut sorted = seqs;
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=500).collect::<Vec<i64>>(), "不应遗漏");
}

/// gap 检测：首条 message_id 与本地 last_message_id 不连续 -> gap_before=1 并记 meta。
#[tokio::test]
async fn gap_detection_marks_and_records_meta() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    // 建立会话 last_message_id=100
    engine
        .ingest_batch(&[pb_message(100, "echo_bot", "base")])
        .await;
    let key = ConvKey::new(0, "echo_bot", 0);
    let row = wf_tauri_chat_lib::store::conversation::ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.last_message_id, 100);

    // 断层：105 != 100+1 -> gap
    engine
        .ingest_batch(&[pb_message(105, "echo_bot", "gap")])
        .await;
    let page = MessageStore::page(&db, key.clone(), None, 10)
        .await
        .expect("page");
    let gap = page
        .iter()
        .find(|message| message.message_id == Some(105))
        .expect("105");
    assert!(gap.gap_before, "断层消息应置 gap_before=1");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1")
    );
    let last = db
        .meta_get(META_GAP_LAST)
        .await
        .expect("meta")
        .expect("last");
    assert!(last.contains("105"));

    // 连续：101 == 100+1 -> 不置位
    engine
        .ingest_batch(&[pb_message(101, "echo_bot", "cont")])
        .await;
    let page = MessageStore::page(&db, key.clone(), None, 10)
        .await
        .expect("page");
    let cont = page
        .iter()
        .find(|message| message.message_id == Some(101))
        .expect("101");
    assert!(!cont.gap_before, "连续消息不应置 gap_before");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1"),
        "连续消息不应增加 gap 计数"
    );
}

/// gap 只检查每个会话在本批的首条消息。
#[tokio::test]
async fn gap_only_first_message_per_conversation() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    engine
        .ingest_batch(&[pb_message(100, "echo_bot", "base")])
        .await;
    engine
        .ingest_batch(&[
            pb_message(105, "echo_bot", "first"),
            pb_message(106, "echo_bot", "second"),
        ])
        .await;
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    let first = page
        .iter()
        .find(|message| message.message_id == Some(105))
        .expect("105");
    let second = page
        .iter()
        .find(|message| message.message_id == Some(106))
        .expect("106");
    assert!(first.gap_before, "首条应置 gap_before");
    assert!(!second.gap_before, "同批后续消息不重复置位");
}

/// 断线重连后 MP 增量直接落库，与分页游标互不干扰。
#[tokio::test]
async fn incremental_ingest_does_not_interfere_with_page_cursor() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    // 首批 1..=20
    let batch: Vec<Message> = (1..=20u64)
        .map(|id| pb_message(id, "echo_bot", &format!("m{id}")))
        .collect();
    engine.ingest_batch(&batch).await;
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key.clone(), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 10);
    let before = page.first().and_then(|message| message.seq);
    // 增量 21..=30 直接落库
    let batch: Vec<Message> = (21..=30u64)
        .map(|id| pb_message(id, "echo_bot", &format!("m{id}")))
        .collect();
    engine.ingest_batch(&batch).await;
    // 旧游标翻页仍取更早的页，不受增量影响
    let page = MessageStore::page(&db, key.clone(), before, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 10);
    assert!(
        page.iter()
            .all(|message| message.seq.expect("seq") < before.expect("before"))
    );
    // 最新页包含增量
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    assert_eq!(page.len(), 10);
    assert_eq!(page.last().and_then(|message| message.message_id), Some(30));
}

/// 分页边界：before_seq=None/不存在会话/limit=0/limit>行数。
#[tokio::test]
async fn page_boundaries() {
    let db = Db::open_in_memory().await.expect("open");
    for id in 1..=3u64 {
        MessageStore::insert(&db, &stored(id, "echo_bot", id as i64))
            .await
            .expect("insert");
    }
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key.clone(), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 3);
    let page = MessageStore::page(&db, key.clone(), None, 0)
        .await
        .expect("page");
    assert!(page.is_empty());
    let page = MessageStore::page(&db, ConvKey::new(0, "missing", 0), None, 10)
        .await
        .expect("page");
    assert!(page.is_empty());
    let page = MessageStore::page(&db, key, Some(1), 10)
        .await
        .expect("page");
    assert!(page.is_empty());
}
