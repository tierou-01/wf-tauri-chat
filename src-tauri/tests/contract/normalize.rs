// WF-CUSTOM: M3-T20 单聊对端一次性历史修正契约用例（多对端分会话/群聊/自发/自聊/幂等/
// top-mute 保留/未读重算/active 清理/gap 清 0/备份/mock broker 两对端） [M3-T20]
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{BrokerConfig, MockBroker, test_connect_opts};

use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, ImEngine};
use wf_tauri_chat_lib::im::push::PushDispatcher;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, NotifyMessage, PullMessageResult,
};
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::{Db, META_SELF_USER_ID};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};
use wf_tauri_chat_lib::store::normalize::{META_CONV_TARGET_NORMALIZED, run_once};

const SELF: &str = "self-user";
const SECRET: &str = "SYNTH-secret";

fn stored(
    id: u64,
    conv_type: i32,
    target: &str,
    from: &str,
    text: &str,
    persist_flag: i32,
    server_ts: i64,
) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: Some(id),
        conv_type,
        target: target.to_string(),
        line: 0,
        from_user: from.to_string(),
        to_user: SELF.to_string(),
        content_type: 0,
        searchable: text.to_string(),
        push_content: text.to_string(),
        raw_content: None,
        persist_flag,
        server_ts,
        local_ts: server_ts,
        status: MsgStatus::Sent,
        error_code: None,
        is_from_self: from == SELF,
        gap_before: false,
    }
}

/// 入库 + 会话摘要更新（模拟 engine 唯一入库路径）。
async fn ingest(db: &Db, mut message: StoredMessage) -> i64 {
    let seq = MessageStore::insert(db, &message)
        .await
        .expect("insert")
        .expect("应插入");
    message.seq = Some(seq);
    ConversationStore::apply_message(db, &message, SELF, 1000)
        .await
        .expect("apply_message");
    seq
}

async fn open_db() -> Db {
    let db = Db::open_in_memory().await.expect("open");
    db.meta_set(META_SELF_USER_ID, SELF).await.expect("meta");
    db
}

/// 多对端分会话：两条单聊行、无 (0,self)、未读按会话重算。
#[tokio::test]
async fn normalize_splits_multi_peer_conversations() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "peer-b", "b1", 3, 200)).await;

    let collapsed = ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
        .await
        .expect("get")
        .expect("前置：塌会话存在");
    assert_eq!(collapsed.unread, 2, "前置：两对端塌成一个会话");

    let report = run_once(&db).await.expect("normalize");
    assert!(!report.skipped);
    assert_eq!(report.messages_updated, 2);
    assert_eq!(report.conv_rebuilt, 2);

    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows.len(), 2, "应分成两个单聊会话");
    let targets: Vec<&str> = rows.iter().map(|row| row.target.as_str()).collect();
    assert!(targets.contains(&"peer-a") && targets.contains(&"peer-b"));
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
            .await
            .expect("get")
            .is_none(),
        "不得残留 (0,self) 会话"
    );
    for row in &rows {
        assert_eq!(row.unread, 1, "每个对端会话各 1 条未读");
    }
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        2,
        "A3：total_unread == Σ unread"
    );

    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].target, "peer-a", "消息 target 应改写为对端");
}

/// 群聊不受影响（conv_type=1 不参与归一）。
#[tokio::test]
async fn normalize_leaves_group_untouched() {
    let db = open_db().await;
    ingest(&db, stored(1, 1, "group-1", "member-a", "g1", 3, 100)).await;
    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.messages_updated, 0);
    assert_eq!(report.conv_rebuilt, 0);
    let row = ConversationStore::get(&db, ConvKey::new(1, "group-1", 0))
        .await
        .expect("get")
        .expect("群会话应保留");
    assert_eq!(row.unread, 1);
    let page = MessageStore::page(&db, ConvKey::new(1, "group-1", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page[0].target, "group-1", "群聊 target 原样");
}

/// 自发消息（多端同步）不触发归一；top/mute/read_seq 按新键保留。
#[tokio::test]
async fn normalize_keeps_self_sent_and_flags() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, "peer-a", SELF, "mine", 3, 100)).await;
    let key = ConvKey::new(0, "peer-a", 0);
    ConversationStore::set_flags(&db, key.clone(), Some(true), Some(true))
        .await
        .expect("flags");
    ConversationStore::mark_read(&db, key.clone(), 1)
        .await
        .expect("mark_read");

    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.messages_updated, 0, "自发消息 target 已是 peer");
    assert_eq!(report.conv_rebuilt, 1);
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("会话");
    assert!(row.top, "top 应保留");
    assert!(row.mute, "mute 应保留");
    assert_eq!(row.read_seq, 1, "read_seq 应保留");
    assert_eq!(row.unread, 0, "自发消息不计未读");
}

/// 自聊（target==self && from_user==self）保持 (0,self)。
#[tokio::test]
async fn normalize_keeps_self_chat() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, SELF, "self", 3, 100)).await;
    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.messages_updated, 0);
    assert_eq!(report.conv_rebuilt, 1);
    let row = ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
        .await
        .expect("get")
        .expect("自聊会话应保留");
    assert_eq!(row.unread, 0);
}

/// 二次运行 no-op（幂等位）。
#[tokio::test]
async fn normalize_second_run_is_noop() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    let first = run_once(&db).await.expect("first");
    assert!(!first.skipped);
    let second = run_once(&db).await.expect("second");
    assert!(second.skipped, "幂等位已置位应跳过");
    assert_eq!(second.messages_updated, 0);
    assert_eq!(second.conv_rebuilt, 0);
    assert_eq!(
        db.meta_get(META_CONV_TARGET_NORMALIZED)
            .await
            .expect("meta"),
        Some("1".to_string())
    );
}

/// 未登录过的新库（缺 self_user_id）跳过。
#[tokio::test]
async fn normalize_skips_without_self_user() {
    let db = Db::open_in_memory().await.expect("open");
    let report = run_once(&db).await.expect("normalize");
    assert!(report.skipped);
    assert_eq!(report.messages_updated, 0);
    assert_eq!(report.conv_rebuilt, 0);
}

/// active 指向 (0,self) 时清空。
#[tokio::test]
async fn normalize_clears_collapsed_active() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    ConversationStore::set_active(&db, Some(&ConvKey::new(0, SELF, 0)))
        .await
        .expect("active");
    run_once(&db).await.expect("normalize");
    assert!(
        ConversationStore::active(&db)
            .await
            .expect("active")
            .is_none(),
        "active 指向 (0,self) 应清空"
    );
}

/// 归一时 conv_type=0 的 gap_before 清 0。
#[tokio::test]
async fn normalize_clears_gap_before() {
    let db = open_db().await;
    let mut message = stored(1, 0, SELF, "peer-a", "a1", 3, 100);
    message.gap_before = true;
    ingest(&db, message).await;
    run_once(&db).await.expect("normalize");
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert!(!page[0].gap_before, "gap_before 应清 0");
}

/// 未读重算一致：read_seq 保留后 unread 只计 seq>read_seq 的入向持久消息。
#[tokio::test]
async fn normalize_recomputes_unread_with_read_seq() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, "peer-a", SELF, "mine", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "peer-a", "incoming-1", 3, 200)).await;
    let key = ConvKey::new(0, "peer-a", 0);
    ConversationStore::mark_read(&db, key.clone(), 2)
        .await
        .expect("mark_read");
    run_once(&db).await.expect("normalize");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("会话");
    assert_eq!(row.read_seq, 2);
    assert_eq!(row.unread, 0, "seq<=read_seq 的入向消息不计未读");
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        0
    );
}

/// 前置备份：文件库归一后生成 wf.db.bak.m3-conv。
#[tokio::test]
async fn normalize_writes_backup_for_file_db() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wf.db");
    let db = Db::open(&path).await.expect("open");
    db.meta_set(META_SELF_USER_ID, SELF).await.expect("meta");
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    run_once(&db).await.expect("normalize");
    let backup = path.with_file_name("wf.db.bak.m3-conv");
    assert!(backup.exists(), "应生成前置备份 {backup:?}");
}

// ===== mock broker：两对端交替推送 -> 两个会话 =====

fn login() -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: SECRET.to_string(),
            db_secret: String::new(),
        },
    }
}

async fn session(broker: &MockBroker) -> Arc<ImSession> {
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
        SECRET.to_string(),
        ack,
        payload,
        login(),
    ))
}

fn puback_with_data(data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, SECRET, aes::current_hour()));
    extra
}

fn pb_message(id: u64, target: &str, from: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: target.to_string(),
            line: 0,
        },
        from_user: from.to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: text.to_string(),
            push_content: text.to_string(),
            content: text.to_string(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: id,
        server_timestamp: 1_000 + id as i64,
        to_user: "SYNTH-user".to_string(),
        ..Message::default()
    }
}

/// 两对端交替推送（MP 拉取回灌）-> 两个单聊会话，无 (0,self)。
#[tokio::test]
async fn mock_broker_two_peers_split_conversations() {
    let result = PullMessageResult {
        messages: vec![
            pb_message(1, "SYNTH-user", "peer-a", "a1"),
            pb_message(2, "SYNTH-user", "peer-b", "b1"),
        ],
        current: 2,
        head: 2,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), puback_with_data(&result))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        session.clone(),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let events = session.take_events().await;
    let (dispatcher, push_rx) = PushDispatcher::new(session.clone(), events);
    let dispatch = tokio::spawn(dispatcher.run());
    let mut handle = engine.spawn(push_rx);

    broker.publish(
        "MN",
        &NotifyMessage {
            r#type: 0,
            head: 2,
            target: String::new(),
        }
        .encode(),
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let mut updated = 0usize;
    while updated < 2 && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), handle.next_event()).await {
            Ok(Some(EngineEvent::ConversationUpdated(_))) => updated += 1,
            Ok(Some(_)) | Ok(None) | Err(_) => {}
        }
    }
    assert_eq!(updated, 2, "两对端应产出两次会话更新");

    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows.len(), 2, "应分成两个单聊会话");
    let targets: Vec<&str> = rows.iter().map(|row| row.target.as_str()).collect();
    assert!(targets.contains(&"peer-a") && targets.contains(&"peer-b"));
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, "SYNTH-user", 0))
            .await
            .expect("get")
            .is_none(),
        "不得残留 (0,self) 会话"
    );

    handle.shutdown().await;
    dispatch.abort();
    let _ = dispatch.await;
}
