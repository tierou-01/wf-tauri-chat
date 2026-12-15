// WF-CUSTOM: Batch E tester 独立验证补充用例（9 方向：未读不变式/会话摘要/排序/分页空洞/TTL 边界/
// 资料报文黄金字节/并发/迁移 v2→v3/feature 矩阵 + I2 错误归一） [2026-12]
// 边界：只写测试目录，不改产品代码；缺陷只记录不修（见测试报告缺陷清单）。
// 权威参照：M2 计划 §3/§4/§7 Batch E；docs/proto-spec.md §16；
// 字段号已对照 im-server common/src/main/java/cn/wildfirechat/proto/WFCMessage.java 取证：
//   UserRequest{uid=1, updateDt=2}；User{uid=1,name=2,displayName=3,portrait=4,updateDt=10,
//   gender=11,type=13,deleted=14}；UserResult{user=1, code=2}；GroupInfo{targetId=1,name=2,
//   portrait=3,owner=4,type=5,memberCount=6,updateDt=8}；PullUserRequest{request=1 repeated}；
//   PullUserResult{result=1 repeated}；PullGroupInfoResult{info=1 repeated}。
#[path = "../common/mod.rs"]
mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use common::{BrokerConfig, MockBroker, test_connect_opts};
use futures::future::join_all;

use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::{Clock, FixedClock};
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, ImEngine};
use wf_tauri_chat_lib::im::profile::{GPGI_TOPIC, PROFILE_BATCH_MAX, UPUI_TOPIC};
use wf_tauri_chat_lib::im::profile_msgs::{
    GroupInfo, PullGroupInfoResult, PullUserRequest, PullUserResult, UserInfo, UserRequest,
    UserResult,
};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::{
    DB_FILE_NAME, Db, META_GAP_EVENTS, META_GAP_LAST, META_SELF_USER_ID,
};
use wf_tauri_chat_lib::store::error::{StoreError, StoreErrorKind};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};
use wf_tauri_chat_lib::store::profile::{
    GROUP_TTL_MS, GroupProfile, NOT_FOUND_TTL_MS, ProfileStore, USER_TTL_MS, UserProfile,
};

// ---------- 通用构造辅助 ----------

const SELF: &str = "SYNTH-user";

/// 直连仓储用消息（seq 待插入）。
fn stored(
    id: u64,
    target: &str,
    from: &str,
    text: &str,
    content_type: i32,
    persist_flag: i32,
    server_ts: i64,
) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: Some(id),
        conv_type: 0,
        target: target.to_string(),
        line: 0,
        from_user: from.to_string(),
        to_user: SELF.to_string(),
        content_type,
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

/// 入库 + apply_message（真实路径：先拿 seq 再更新会话）。
async fn apply(
    db: &Db,
    message: StoredMessage,
    now_ms: i64,
) -> wf_tauri_chat_lib::store::conversation::ConversationRow {
    let seq = MessageStore::insert(db, &message)
        .await
        .expect("insert")
        .expect("new seq");
    let mut message = message;
    message.seq = Some(seq);
    ConversationStore::apply_message(db, &message, SELF, now_ms)
        .await
        .expect("apply_message")
}

/// 手工指定 seq 的 apply_message（不经 messages 表，用于同 ts seq 决胜等场景）。
async fn apply_with_seq(
    db: &Db,
    seq: i64,
    id: u64,
    target: &str,
    text: &str,
    server_ts: i64,
) -> wf_tauri_chat_lib::store::conversation::ConversationRow {
    let mut message = stored(id, target, "other", text, 0, 3, server_ts);
    message.seq = Some(seq);
    ConversationStore::apply_message(db, &message, SELF, server_ts)
        .await
        .expect("apply_message")
}

/// engine 用无网络会话（ingest_batch 不走网络）。
fn engine_session() -> Arc<ImSession> {
    let client = MqttClient::new();
    let conn_ack = wf_tauri_chat_lib::mqtt::packet::ConnAck {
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
        to_user: SELF.to_string(),
        to: Vec::new(),
    }
}

// ---------- 方向 1：未读不变式 ----------

/// 重复消息不计数：engine DB UNIQUE 幂等命中后不再 apply_message，unread 不重复累加。
#[tokio::test]
async fn e1_duplicate_message_not_counted() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        engine_session(),
        Arc::clone(&db),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    let events = engine
        .ingest_batch(&[pb_message(100, "echo_bot", "hello")])
        .await;
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EngineEvent::ConversationUpdated(_))),
        "首条应有会话更新事件"
    );
    let key = ConvKey::new(0, "echo_bot", 0);
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 1);

    for _ in 0..2 {
        let events = engine
            .ingest_batch(&[pb_message(100, "echo_bot", "hello")])
            .await;
        assert!(
            events
                .iter()
                .any(|event| matches!(event, EngineEvent::Duplicate { message_id: 100 })),
            "重复消息应报 Duplicate 事件"
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, EngineEvent::ConversationUpdated(_))),
            "重复消息不应再更新会话"
        );
    }
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 1, "重复消息不应重复计数");
    assert_eq!(ConversationStore::count(&db).await.expect("count"), 1);
}

/// self 消息不计；多端同步（is_from_self=true）不计。
#[tokio::test]
async fn e1_self_and_multidevice_not_counted() {
    let db = Db::open_in_memory().await.expect("open");
    // from == self_user：不计
    let row = apply(&db, stored(1, "c1", SELF, "self-msg", 0, 3, 1000), 1000).await;
    assert_eq!(row.unread, 0, "self 消息不应计未读");
    // from != self 且 is_from_self=true（多端同步）：不计
    let mut sync = stored(2, "c1", "other-device", "sync-msg", 0, 3, 2000);
    sync.is_from_self = true;
    let row = apply(&db, sync, 2000).await;
    assert_eq!(row.unread, 0, "is_from_self=true 不应计未读");
    // from != self 且 is_from_self=false：计
    let row = apply(&db, stored(3, "c1", "other", "normal", 0, 3, 3000), 3000).await;
    assert_eq!(row.unread, 1, "普通他人消息应计未读");
}

/// persist_flag 矩阵：只有 3 计数，1/2 不计。
#[tokio::test]
async fn e1_persist_flag_matrix() {
    let db = Db::open_in_memory().await.expect("open");
    let row = apply(&db, stored(1, "c1", "other", "p1", 0, 1, 1000), 1000).await;
    assert_eq!(row.unread, 0, "persist_flag=1 不应计未读");
    let row = apply(&db, stored(2, "c1", "other", "p2", 0, 2, 2000), 2000).await;
    assert_eq!(row.unread, 0, "persist_flag=2 不应计未读");
    let row = apply(&db, stored(3, "c1", "other", "p3", 0, 3, 3000), 3000).await;
    assert_eq!(row.unread, 1, "persist_flag=3 应计未读");
}

/// active 会话不计未读；关闭 active 后恢复计数。
#[tokio::test]
async fn e1_active_conv_not_counted() {
    let db = Db::open_in_memory().await.expect("open");
    let key = ConvKey::new(0, "c1", 0);
    ConversationStore::set_active(&db, Some(&key))
        .await
        .expect("set_active");
    let row = apply(
        &db,
        stored(1, "c1", "other", "while-active", 0, 3, 1000),
        1000,
    )
    .await;
    assert_eq!(row.unread, 0, "当前打开会话不应计未读");
    ConversationStore::set_active(&db, None)
        .await
        .expect("close active");
    let row = apply(
        &db,
        stored(2, "c1", "other", "after-close", 0, 3, 2000),
        2000,
    )
    .await;
    assert_eq!(row.unread, 1, "关闭后新消息应计未读");
}

/// mark_read 后 total_unread == Σ unread 恒成立；对不存在会话 mark_read 不报错也不影响总和。
#[tokio::test]
async fn e1_total_unread_equals_sum_after_mark_read() {
    let db = Db::open_in_memory().await.expect("open");
    // id 基数按 target 区分，避免跨会话 message_id 撞车
    let cases = [("ca", 9700u64, 2u32), ("cb", 9800, 1), ("cc", 9900, 3)];
    for (target, id_base, count) in cases {
        for index in 0..count {
            apply(
                &db,
                stored(
                    id_base + index as u64,
                    target,
                    "other",
                    "m",
                    0,
                    3,
                    1000 + index as i64,
                ),
                1000 + index as i64,
            )
            .await;
        }
    }
    let sum_of_list = |rows: &[wf_tauri_chat_lib::store::conversation::ConversationRow]| {
        rows.iter().map(|row| row.unread as u64).sum::<u64>()
    };
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    let total = ConversationStore::total_unread(&db).await.expect("total");
    assert_eq!(total as u64, sum_of_list(&rows), "mark_read 前 total==Σ");
    assert_eq!(total, 6);

    ConversationStore::mark_read(&db, ConvKey::new(0, "ca", 0), 99)
        .await
        .expect("mark_read ca");
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    let total = ConversationStore::total_unread(&db).await.expect("total");
    assert_eq!(
        total as u64,
        sum_of_list(&rows),
        "mark_read 后 total==Σ 恒成立"
    );
    assert_eq!(total, 4, "ca 清零后总和应减 2");

    // 不存在会话：Ok 且不影响总和（仍置 active，便于空会话首屏）
    ConversationStore::mark_read(&db, ConvKey::new(0, "ghost", 0), 1)
        .await
        .expect("mark_read ghost 应 Ok");
    let total = ConversationStore::total_unread(&db).await.expect("total");
    assert_eq!(total, 4, "不存在会话 mark_read 不应影响总和");
}

/// read_seq 只前进：旧 mark_read 不回退；新消息到达后 read_seq 保持，再 mark_read 才前进。
#[tokio::test]
async fn e1_read_seq_only_forward() {
    let db = Db::open_in_memory().await.expect("open");
    let key = ConvKey::new(0, "c1", 0);
    apply(&db, stored(1, "c1", "other", "m1", 0, 3, 1000), 1000).await;
    ConversationStore::mark_read(&db, key.clone(), 10)
        .await
        .expect("mark_read 10");
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 10);
    assert_eq!(row.unread, 0);

    apply(&db, stored(2, "c1", "other", "m2", 0, 3, 2000), 2000).await;
    ConversationStore::mark_read(&db, key.clone(), 5)
        .await
        .expect("mark_read 5（旧）");
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 10, "旧 mark_read 不应回退 read_seq");
    assert_eq!(row.unread, 0, "mark_read 仍应清零 unread");

    // mark_read 会把会话置为 active（文档行为）；模拟用户关开会话后再来新消息
    ConversationStore::set_active(&db, None)
        .await
        .expect("close active");
    apply(&db, stored(3, "c1", "other", "m3", 0, 3, 3000), 3000).await;
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 10, "新消息不应推进 read_seq");
    assert_eq!(row.unread, 1);
    ConversationStore::mark_read(&db, key.clone(), 11)
        .await
        .expect("mark_read 11");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 11, "更大 read_seq 应前进");
    assert_eq!(row.unread, 0);
}

// ---------- 方向 2：会话摘要 ----------

/// 同 ts 时 seq 大者胜；同 ts seq 小的后到不覆盖。
#[tokio::test]
async fn e2_same_ts_higher_seq_wins() {
    let db = Db::open_in_memory().await.expect("open");
    let key = ConvKey::new(0, "c1", 0);
    let row = apply_with_seq(&db, 5, 100, "c1", "seq5", 1000).await;
    assert_eq!(row.last_seq, 5);
    assert_eq!(row.last_summary, "seq5");
    // 同 ts、seq 更小：不覆盖
    let row = apply_with_seq(&db, 3, 101, "c1", "seq3", 1000).await;
    assert_eq!(row.last_seq, 5, "同 ts seq 小者不应覆盖");
    assert_eq!(row.last_summary, "seq5");
    // 同 ts、seq 更大：覆盖
    let row = apply_with_seq(&db, 7, 102, "c1", "seq7", 1000).await;
    assert_eq!(row.last_seq, 7, "同 ts seq 大者应胜");
    assert_eq!(row.last_summary, "seq7");
    // 同 ts 同 seq（不同 message_id）：不覆盖
    let row = apply_with_seq(&db, 7, 103, "c1", "seq7-dup", 1000).await;
    assert_eq!(row.last_summary, "seq7", "同 ts 同 seq 不应覆盖");
    let _ = key;
}

/// 文本消息 searchable 为空时摘要取 push_content；两者皆空为空串。
#[tokio::test]
async fn e2_text_empty_searchable_uses_push() {
    let db = Db::open_in_memory().await.expect("open");
    let mut text = stored(1, "c1", "other", "", 0, 3, 1000);
    text.searchable = String::new();
    text.push_content = "推送文案".to_string();
    let row = apply(&db, text, 1000).await;
    assert_eq!(
        row.last_summary, "推送文案",
        "文本消息 searchable 空应取 push_content"
    );

    let mut empty = stored(2, "c1", "other", "", 0, 3, 2000);
    empty.searchable = String::new();
    empty.push_content = String::new();
    let row = apply(&db, empty, 2000).await;
    assert_eq!(row.last_summary, "", "两者皆空摘要应为空串");
}

/// 乱序到达（旧 server_ts 后到）不覆盖新摘要：300/100/200 乱序最终摘要为 ts=300 者。
#[tokio::test]
async fn e2_out_of_order_three_msgs() {
    let db = Db::open_in_memory().await.expect("open");
    apply(&db, stored(1, "c1", "other", "m300", 0, 3, 300), 300).await;
    apply(&db, stored(2, "c1", "other", "m100", 0, 3, 100), 100).await;
    let row = apply(&db, stored(3, "c1", "other", "m200", 0, 3, 200), 200).await;
    assert_eq!(row.last_ts, 300, "摘要 ts 应保持最大");
    assert_eq!(row.last_summary, "m300", "乱序后到不应覆盖摘要");
    assert_eq!(row.last_message_id, 1);
    assert_eq!(row.last_seq, 1);
    assert_eq!(row.unread, 3, "乱序消息仍逐条计未读");
}

// ---------- 方向 3：排序 ----------

/// top 优先于 last_ts：旧但置顶的会话排前。
#[tokio::test]
async fn e3_top_beats_ts() {
    let db = Db::open_in_memory().await.expect("open");
    apply(&db, stored(1, "recent", "other", "r", 0, 3, 2000), 2000).await;
    apply(&db, stored(2, "old-top", "other", "o", 0, 3, 1000), 1000).await;
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows[0].target, "recent", "未置顶时按 last_ts 降序");
    ConversationStore::set_flags(&db, ConvKey::new(0, "old-top", 0), Some(true), None)
        .await
        .expect("set top");
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows[0].target, "old-top", "置顶应优先于 last_ts");
    assert_eq!(rows[1].target, "recent");
}

/// 同 top 同 ts 时 last_seq 决胜。
#[tokio::test]
async fn e3_same_top_same_ts_seq_tiebreak() {
    let db = Db::open_in_memory().await.expect("open");
    apply_with_seq(&db, 7, 1, "seq7", "m7", 1000).await;
    apply_with_seq(&db, 9, 2, "seq9", "m9", 1000).await;
    ConversationStore::set_flags(&db, ConvKey::new(0, "seq7", 0), Some(true), None)
        .await
        .expect("top seq7");
    ConversationStore::set_flags(&db, ConvKey::new(0, "seq9", 0), Some(true), None)
        .await
        .expect("top seq9");
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].target, "seq9", "同 top 同 ts 应 last_seq 大者在前");
    assert_eq!(rows[1].target, "seq7");
}

/// set_flags 后 list 顺序稳定；对不存在会话 set_flags 报 NotFound；(None,None) 不改值。
#[tokio::test]
async fn e3_set_flags_stable_and_not_found() {
    let db = Db::open_in_memory().await.expect("open");
    apply(&db, stored(1, "a", "other", "a", 0, 3, 3000), 3000).await;
    apply(&db, stored(2, "b", "other", "b", 0, 3, 2000), 2000).await;
    apply(&db, stored(3, "c", "other", "c", 0, 3, 1000), 1000).await;
    // mute 不影响排序
    ConversationStore::set_flags(&db, ConvKey::new(0, "b", 0), None, Some(true))
        .await
        .expect("mute b");
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(
        rows.iter()
            .map(|row| row.target.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b", "c"],
        "set mute 后顺序应稳定"
    );
    assert!(rows[1].mute);
    // (None, None) 不改任何列
    ConversationStore::set_flags(&db, ConvKey::new(0, "b", 0), None, None)
        .await
        .expect("no-op flags");
    let row = ConversationStore::get(&db, ConvKey::new(0, "b", 0))
        .await
        .expect("get")
        .expect("row");
    assert!(!row.top && row.mute, "(None,None) 不应改值");
    // 不存在会话 → NotFound
    let result =
        ConversationStore::set_flags(&db, ConvKey::new(0, "ghost", 0), Some(true), None).await;
    assert_eq!(
        result,
        Err(StoreError::NotFound),
        "不存在会话 set_flags 应 NotFound"
    );
}

// ---------- 方向 4：分页与空洞 ----------

/// message_id 断层 5→9 置位 gap_before；游标跨 gap 翻页无重无漏；连续 id 不置位。
#[tokio::test]
async fn e4_page_cursor_across_gap() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        engine_session(),
        Arc::clone(&db),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    let batch1: Vec<Message> = (1..=5u64)
        .map(|id| pb_message(id, "echo_bot", "m"))
        .collect();
    engine.ingest_batch(&batch1).await;
    // 断层：9 != 5+1 → gap
    let batch2: Vec<Message> = (9..=12u64)
        .map(|id| pb_message(id, "echo_bot", "m"))
        .collect();
    engine.ingest_batch(&batch2).await;

    let key = ConvKey::new(0, "echo_bot", 0);
    let mut seen_ids = Vec::new();
    let mut gap_ids = Vec::new();
    let mut before: Option<i64> = None;
    loop {
        let page = MessageStore::page(&db, key.clone(), before, 3)
            .await
            .expect("page");
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 3);
        before = page.first().and_then(|message| message.seq);
        for message in &page {
            seen_ids.push(message.message_id.expect("id"));
            if message.gap_before {
                gap_ids.push(message.message_id.expect("id"));
            }
        }
    }
    let mut sorted = seen_ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(
        sorted,
        vec![1, 2, 3, 4, 5, 9, 10, 11, 12],
        "跨 gap 翻页应无重无漏"
    );
    assert_eq!(seen_ids.len(), 9);
    assert_eq!(gap_ids, vec![9], "只有断层首条 9 应置 gap_before");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1")
    );
    let last = db
        .meta_get(META_GAP_LAST)
        .await
        .expect("meta")
        .expect("last");
    assert!(last.contains('9'), "gap_last 应含断层 message_id");
}

/// before_seq=None 最新页语义：返回 seq 最大的 limit 条且升序；游标续翻不重叠。
#[tokio::test]
async fn e4_before_none_newest_page() {
    let db = Db::open_in_memory().await.expect("open");
    for id in 1..=20u64 {
        MessageStore::insert(&db, &stored(id, "echo_bot", "other", "m", 0, 3, id as i64))
            .await
            .expect("insert");
    }
    let key = ConvKey::new(0, "echo_bot", 0);
    let newest = MessageStore::page(&db, key.clone(), None, 5)
        .await
        .expect("page");
    let newest_seqs: Vec<i64> = newest
        .iter()
        .map(|message| message.seq.expect("seq"))
        .collect();
    assert_eq!(
        newest_seqs,
        vec![16, 17, 18, 19, 20],
        "None 应取最新一页且升序"
    );
    let older = MessageStore::page(&db, key.clone(), Some(16), 5)
        .await
        .expect("page");
    let older_seqs: Vec<i64> = older
        .iter()
        .map(|message| message.seq.expect("seq"))
        .collect();
    assert_eq!(older_seqs, vec![11, 12, 13, 14, 15], "游标续翻应取更早一页");
    assert!(
        newest_seqs.iter().all(|seq| !older_seqs.contains(seq)),
        "两页不应重叠"
    );
}

/// 会话无行时首条不置 gap；连续 id 不置位；再次断层才置位。
#[tokio::test]
async fn e4_gap_first_and_continuous() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        engine_session(),
        Arc::clone(&db),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    // 会话无行：首条 id=1000 不置 gap
    engine.ingest_batch(&[pb_message(1000, "fresh", "m")]).await;
    // 连续 1001 不置位
    engine.ingest_batch(&[pb_message(1001, "fresh", "m")]).await;
    // 断层 5000 置位
    engine.ingest_batch(&[pb_message(5000, "fresh", "m")]).await;
    let key = ConvKey::new(0, "fresh", 0);
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    let flag_of = |id: u64| {
        page.iter()
            .find(|message| message.message_id == Some(id))
            .expect("msg")
            .gap_before
    };
    assert!(!flag_of(1000), "会话无行时首条不应置 gap");
    assert!(!flag_of(1001), "连续 id 不应置 gap");
    assert!(flag_of(5000), "断层应置 gap");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1")
    );
}

// ---------- 方向 5：TTL 边界 ----------

const NOW: i64 = 1_700_000_000_000i64;

/// 用户 TTL 恰好 24h 前后各一例：>=24h 缺失，<24h 命中。
#[tokio::test]
async fn e5_user_ttl_boundary() {
    let db = Db::open_in_memory().await.expect("open");
    let cases = [
        ("fresh", NOW - USER_TTL_MS + 1, false), // 差 1ms 不过期
        ("exact", NOW - USER_TTL_MS, true),      // 恰好 24h → 过期
        ("stale", NOW - USER_TTL_MS - 1, true),  // 超 1ms → 过期
    ];
    for (uid, fetched_at, _) in cases {
        let mut profile = UserProfile::new(uid, fetched_at);
        profile.name = format!("name-{uid}");
        ProfileStore::upsert_users(&db, &[profile], fetched_at)
            .await
            .expect("upsert");
    }
    let ids: Vec<String> = cases.iter().map(|(uid, _, _)| uid.to_string()).collect();
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, NOW)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["exact".to_string(), "stale".to_string()]);
}

/// 群 TTL 恰好 5min 前后各一例。
#[tokio::test]
async fn e5_group_ttl_boundary() {
    let db = Db::open_in_memory().await.expect("open");
    let cases = [
        ("gfresh", NOW - GROUP_TTL_MS + 1, false),
        ("gexact", NOW - GROUP_TTL_MS, true),
        ("gstale", NOW - GROUP_TTL_MS - 1, true),
    ];
    for (gid, fetched_at, _) in cases {
        let mut profile = GroupProfile::new(gid, fetched_at);
        profile.name = format!("name-{gid}");
        ProfileStore::upsert_groups(&db, &[profile], fetched_at)
            .await
            .expect("upsert");
    }
    let ids: Vec<String> = cases.iter().map(|(gid, _, _)| gid.to_string()).collect();
    let missing = ProfileStore::groups_missing(&db, &ids, GROUP_TTL_MS, NOW)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["gexact".to_string(), "gstale".to_string()]);
}

/// NotFound 占位 TTL 恰好 10min 前后各一例；同龄正常行走 24h TTL 不缺失。
#[tokio::test]
async fn e5_not_found_ttl_boundary() {
    let db = Db::open_in_memory().await.expect("open");
    let nf_exact = NOW - NOT_FOUND_TTL_MS;
    let nf_fresh = NOW - NOT_FOUND_TTL_MS + 1;
    ProfileStore::upsert_users(
        &db,
        &[UserProfile::not_found("nf-exact", nf_exact)],
        nf_exact,
    )
    .await
    .expect("upsert nf-exact");
    ProfileStore::upsert_users(
        &db,
        &[UserProfile::not_found("nf-fresh", nf_fresh)],
        nf_fresh,
    )
    .await
    .expect("upsert nf-fresh");
    // 同龄正常行：10min 远小于 24h，不应缺失
    ProfileStore::upsert_users(&db, &[UserProfile::new("normal", nf_exact)], nf_exact)
        .await
        .expect("upsert normal");
    let ids = ["nf-exact", "nf-fresh", "normal"]
        .iter()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>();
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, NOW)
        .await
        .expect("missing");
    assert_eq!(
        missing,
        vec!["nf-exact".to_string()],
        "只有恰好 10min 的占位应过期"
    );
}

/// 可变时钟（协调器 TTL 推进用）。
#[derive(Default)]
struct MutableClock(AtomicI64);

impl MutableClock {
    fn set(&self, ms: i64) {
        self.0.store(ms, Ordering::SeqCst);
    }
}

impl Clock for MutableClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
    fn now_hour(&self) -> u32 {
        aes::current_hour()
    }
}

const BROKER_SECRET: &str = "SYNTH-secret";

fn broker_login() -> LoginResult {
    LoginResult {
        user_id: SELF.to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: BROKER_SECRET.to_string(),
            db_secret: String::new(),
        },
    }
}

async fn broker_session(broker: &MockBroker) -> Arc<ImSession> {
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
        BROKER_SECRET.to_string(),
        ack,
        payload,
        broker_login(),
    ))
}

fn puback_with_data(data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, BROKER_SECRET, aes::current_hour()));
    extra
}

fn user_response(results: Vec<UserResult>) -> Vec<u8> {
    puback_with_data(&PullUserResult { results }.encode())
}

fn group_response(infos: Vec<GroupInfo>) -> Vec<u8> {
    puback_with_data(&PullGroupInfoResult { infos }.encode())
}

fn success_user(uid: &str) -> UserResult {
    UserResult {
        user: UserInfo {
            uid: uid.to_string(),
            name: format!("name-{uid}"),
            ..UserInfo::default()
        },
        code: 0,
    }
}

fn publish_count(broker: &MockBroker, topic: &str) -> usize {
    broker
        .received_frames()
        .iter()
        .filter(|packet| matches!(packet, Packet::Publish(publish) if publish.topic == topic))
        .count()
}

/// 解码 broker 收到的指定 topic 全部请求体（AES 解密后）。
fn decode_all_requests(broker: &MockBroker, topic: &str) -> Vec<PullUserRequest> {
    broker
        .received_frames()
        .iter()
        .filter_map(|packet| match packet {
            Packet::Publish(publish) if publish.topic == topic => {
                let plain =
                    aes::decrypt(&publish.payload, BROKER_SECRET, aes::current_hour(), true)?;
                PullUserRequest::decode(&plain).ok()
            }
            _ => None,
        })
        .collect()
}

/// NotFound 占位 10min 内不重拉、过期后重新 missing（可变时钟推进）。
#[tokio::test]
async fn e5_not_found_no_refetch_until_expiry() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            UPUI_TOPIC.to_string(),
            user_response(vec![UserResult {
                user: UserInfo {
                    uid: "u-miss".to_string(),
                    ..UserInfo::default()
                },
                code: 1,
            }]),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = broker_session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let clock = Arc::new(MutableClock::default());
    clock.set(NOW);
    let coordinator = wf_tauri_chat_lib::im::profile::ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        clock.clone(),
    );

    // 首拉：NotFound 占位写库
    let profiles = coordinator
        .request_users(&["u-miss".to_string()])
        .await
        .expect("first");
    assert_eq!(profiles.len(), 1);
    assert!(profiles[0].not_found);
    ProfileStore::upsert_users(&db, &profiles, clock.now_ms())
        .await
        .expect("upsert");
    assert_eq!(publish_count(&broker, UPUI_TOPIC), 1);

    // 5min 后：占位未过期，不发请求
    clock.set(NOW + 5 * 60_000);
    let profiles = coordinator
        .request_users(&["u-miss".to_string()])
        .await
        .expect("second");
    assert!(profiles.is_empty(), "占位 10min 内不应重拉");
    assert_eq!(
        publish_count(&broker, UPUI_TOPIC),
        1,
        "占位期内不应有第二次 UPUI"
    );

    // 超过 10min：重新 missing，再次请求
    clock.set(NOW + NOT_FOUND_TTL_MS + 1);
    let profiles = coordinator
        .request_users(&["u-miss".to_string()])
        .await
        .expect("third");
    assert_eq!(profiles.len(), 1, "占位过期后应重新拉取");
    assert_eq!(
        publish_count(&broker, UPUI_TOPIC),
        2,
        "过期后应有第二次 UPUI"
    );

    let row = ProfileStore::get_user(&db, "u-miss")
        .await
        .expect("get")
        .expect("row");
    assert!(row.not_found, "缓存中应保持 NotFound 占位标记");
}

/// NotModified 只刷 fetched_at 不改内容；touch 不存在的行是安全 no-op。
#[tokio::test]
async fn e5_not_modified_touch_noop() {
    let db = Db::open_in_memory().await.expect("open");
    let mut profile = UserProfile::new("u1", 0);
    profile.name = "Alice".to_string();
    profile.display_name = "Ali".to_string();
    ProfileStore::upsert_users(&db, &[profile], 1000)
        .await
        .expect("upsert");
    ProfileStore::upsert_users(&db, &[UserProfile::not_modified("u1")], 2000)
        .await
        .expect("not_modified upsert");
    let row = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.name, "Alice", "NotModified 不应改 name");
    assert_eq!(row.display_name, "Ali", "NotModified 不应改 display_name");
    assert_eq!(row.fetched_at, 2000, "NotModified 只应刷 fetched_at");
    assert!(!row.not_found);

    let before = ProfileStore::count_users(&db).await.expect("count");
    ProfileStore::touch_user(&db, "ghost", 3000)
        .await
        .expect("touch ghost 应 Ok");
    assert_eq!(
        ProfileStore::count_users(&db).await.expect("count"),
        before,
        "touch 不存在的行不应建行"
    );
}

/// missing 去重保序（含重复与混合已缓存行）。
#[tokio::test]
async fn e5_missing_dedup_order_mixed() {
    let db = Db::open_in_memory().await.expect("open");
    let ids = ["x", "y", "x", "z", "y"]
        .iter()
        .map(|uid| uid.to_string())
        .collect::<Vec<_>>();
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, NOW)
        .await
        .expect("missing");
    assert_eq!(
        missing,
        vec!["x".to_string(), "y".to_string(), "z".to_string()],
        "去重保序"
    );

    // y 已缓存且新鲜 → 只剩 x/z
    ProfileStore::upsert_users(&db, &[UserProfile::new("y", NOW)], NOW)
        .await
        .expect("upsert y");
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, NOW)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["x".to_string(), "z".to_string()]);
}

/// 批量 101 → 分 2 片（100+1），每片 ≤100，结果齐全。
#[tokio::test]
async fn e5_pull_users_101_chunks() {
    let ids: Vec<String> = (0..101).map(|index| format!("u{index}")).collect();
    let first: Vec<UserResult> = (0..100)
        .map(|index| success_user(&format!("u{index}")))
        .collect();
    let second: Vec<UserResult> = vec![success_user("u100")];
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [(
            UPUI_TOPIC.to_string(),
            vec![user_response(first), user_response(second)],
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = broker_session(&broker).await;
    let profiles = wf_tauri_chat_lib::im::profile::pull_users(&session, &ids)
        .await
        .expect("pull_users");
    assert_eq!(profiles.len(), 101, "101 个 id 应全部返回");
    assert_eq!(publish_count(&broker, UPUI_TOPIC), 2, "101 应分 2 片");
    let requests = decode_all_requests(&broker, UPUI_TOPIC);
    assert_eq!(requests.len(), 2);
    let mut sizes = Vec::new();
    let mut all_uids = Vec::new();
    for request in &requests {
        assert!(
            request.requests.len() <= PROFILE_BATCH_MAX,
            "每片不得超过 {PROFILE_BATCH_MAX}"
        );
        sizes.push(request.requests.len());
        all_uids.extend(request.requests.iter().map(|item| item.uid.clone()));
    }
    assert_eq!(sizes, vec![100, 1], "分片应为 100+1");
    all_uids.sort();
    let mut expected = ids.clone();
    expected.sort();
    assert_eq!(all_uids, expected, "分片并集应无重无漏");
}

/// GPGI 101 → 2 片；片内响应缺失 id 记 NotFound 占位；resp=None 整片同样落占位（E-DEF-2 修复）；
/// errorCode-only 空 PUBACK 安全返回空。
#[tokio::test]
async fn e5_pull_groups_101_placeholder_and_empty_resp() {
    let ids: Vec<String> = (0..101).map(|index| format!("g{index}")).collect();
    let infos: Vec<GroupInfo> = (0..100)
        .map(|index| GroupInfo {
            target_id: format!("g{index}"),
            name: format!("group-{index}"),
            group_type: 2,
            ..GroupInfo::default()
        })
        .collect();
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [(GPGI_TOPIC.to_string(), vec![group_response(infos)])]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = broker_session(&broker).await;
    // E-DEF-2 修复断言：第二片 PUBACK 无数据（resp=None）时同样为该片剩余 id 记 NotFound 占位，
    // 与片内缺失 id 行为一致 → 101 条齐全，g100 为占位，下屏不再重复请求。
    let profiles = wf_tauri_chat_lib::im::profile::pull_groups(&session, &ids)
        .await
        .expect("pull_groups");
    assert_eq!(
        profiles.len(),
        101,
        "resp=None 分片也应落 NotFound 占位（E-DEF-2）"
    );
    assert_eq!(publish_count(&broker, GPGI_TOPIC), 2);
    let g100 = profiles
        .iter()
        .find(|profile| profile.group_id == "g100")
        .expect("g100 占位");
    assert!(g100.not_found, "g100 应为 NotFound 占位（E-DEF-2）");
    assert_eq!(
        profiles.iter().filter(|profile| !profile.not_found).count(),
        100,
        "成功条目应为 100"
    );

    // 空 PUBACK（errorCode-only，无 extra 数据）→ 请求结果 None → 安全返回空，不报错
    let empty_broker = MockBroker::start(BrokerConfig::default()).await;
    let empty_session = broker_session(&empty_broker).await;
    let profiles = wf_tauri_chat_lib::im::profile::pull_users(&empty_session, &["x".to_string()])
        .await
        .expect("empty resp 应 Ok");
    assert!(profiles.is_empty(), "空响应应返回空 vec");
}

/// E-DEF-1 修复用例：合法「空载荷」AES 报文（明文仅 4B hour 前缀，即服务端回空
/// PullGroupInfoResult/PullUserResult）应解密为 Some(vec![])，不再被误判 TokenExpired；
/// 仅 < 4B 明文仍视为非法。
#[test]
fn e_def1_empty_payload_aes_accepted() {
    let cipher = aes::encrypt(&[], BROKER_SECRET, aes::current_hour());
    assert_eq!(
        aes::decrypt(&cipher, BROKER_SECRET, aes::current_hour(), true),
        Some(Vec::new()),
        "空载荷应解密为 Some(empty)，不误判 token 过期（E-DEF-1）"
    );
}

// ---------- 方向 6：profile_msgs 黄金字节（手算，字段号对照 WFCMessage.java） ----------

/// UserRequest 黄金字节：uid required 空串上线；update_dt=0 不上线；300 变长编码。
#[test]
fn e6_golden_user_request() {
    assert_eq!(
        UserRequest {
            uid: "a".into(),
            update_dt: 0
        }
        .encode(),
        vec![0x0a, 0x01, 0x61],
        "field1(tag 0x0a) len1 'a'；update_dt=0 不上线"
    );
    assert_eq!(
        UserRequest {
            uid: "ab".into(),
            update_dt: 5
        }
        .encode(),
        vec![0x0a, 0x02, 0x61, 0x62, 0x10, 0x05],
        "field2(tag 0x10) varint 5"
    );
    assert_eq!(
        UserRequest {
            uid: "a".into(),
            update_dt: 300
        }
        .encode(),
        vec![0x0a, 0x01, 0x61, 0x10, 0xac, 0x02],
        "300 = 0xac 0x02 变长"
    );
    // 解码回读
    let decoded = UserRequest::decode(&[0x0a, 0x02, 0x61, 0x62, 0x10, 0xac, 0x02]).expect("decode");
    assert_eq!(decoded.uid, "ab");
    assert_eq!(decoded.update_dt, 300);
}

/// UserInfo 黄金字节：8 字段全上线（含字段号 10/11/13/14 的 tag 0x50/0x58/0x68/0x70）。
#[test]
fn e6_golden_user_info() {
    let info = UserInfo {
        uid: "u".into(),
        name: "n".into(),
        display_name: "d".into(),
        portrait: "p".into(),
        update_dt: 10,
        gender: 1,
        user_type: 2,
        deleted: 1,
    };
    assert_eq!(
        info.encode(),
        vec![
            0x0a, 0x01, 0x75, // uid=1 'u'
            0x12, 0x01, 0x6e, // name=2 'n'
            0x1a, 0x01, 0x64, // display_name=3 'd'
            0x22, 0x01, 0x70, // portrait=4 'p'
            0x50, 0x0a, // update_dt=10 (field 10)
            0x58, 0x01, // gender=1 (field 11)
            0x68, 0x02, // type=2 (field 13)
            0x70, 0x01, // deleted=1 (field 14)
        ],
        "字段号 1/2/3/4/10/11/13/14 对照 WFCMessage.java User"
    );
    // 空字段不上线（uid required 除外）
    assert_eq!(
        UserInfo {
            uid: "u".into(),
            ..UserInfo::default()
        }
        .encode(),
        vec![0x0a, 0x01, 0x75]
    );
}

/// UserResult 黄金字节：user/code 双 required；负 code 按 64 位补码 10 字节 varint。
#[test]
fn e6_golden_user_result() {
    let result = UserResult {
        user: UserInfo {
            uid: "u".into(),
            name: "n".into(),
            ..UserInfo::default()
        },
        code: 7,
    };
    assert_eq!(
        result.encode(),
        vec![0x0a, 0x06, 0x0a, 0x01, 0x75, 0x12, 0x01, 0x6e, 0x10, 0x07],
        "user 子报文 6 字节 + code=7"
    );
    // 负数 code：int32 -1 → 64 位补码 varint（10 字节）
    let negative = UserResult {
        user: UserInfo::default(),
        code: -1,
    };
    assert_eq!(
        negative.encode(),
        vec![
            0x0a, 0x02, 0x0a, 0x00, // user required：空 UserInfo 的 uid 空串上线
            0x10, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
        ],
        "code=-1 应编码为 10 字节补码 varint"
    );
    let decoded = UserResult::decode(&negative.encode()).expect("decode negative");
    assert_eq!(decoded, negative, "负 code round-trip 应还原");
}

/// GroupInfo 黄金字节：字段号 1/2/4/5/6/8（tag 0x0a/0x12/0x22/0x28/0x30/0x40）。
#[test]
fn e6_golden_group_info() {
    let info = GroupInfo {
        target_id: "g".into(),
        name: "g".into(),
        owner: "o".into(),
        group_type: 2,
        member_count: 5,
        update_dt: 99,
        ..GroupInfo::default()
    };
    assert_eq!(
        info.encode(),
        vec![
            0x0a, 0x01, 0x67, // target_id=1 'g'
            0x12, 0x01, 0x67, // name=2 required 'g'
            0x22, 0x01, 0x6f, // owner=4 'o'
            0x28, 0x02, // type=5 required
            0x30, 0x05, // member_count=6
            0x40, 0x63, // update_dt=8, 99=0x63
        ],
        "字段号 1/2/4/5/6/8 对照 WFCMessage.java GroupInfo"
    );
}

/// PullUserRequest / PullGroupInfoResult 黄金字节（repeated 字段逐条上线）。
#[test]
fn e6_golden_pull_messages() {
    assert_eq!(
        PullUserRequest {
            requests: vec![
                UserRequest {
                    uid: "a".into(),
                    update_dt: 0
                },
                UserRequest {
                    uid: "b".into(),
                    update_dt: 1
                },
            ],
        }
        .encode(),
        vec![
            0x0a, 0x03, 0x0a, 0x01, 0x61, 0x0a, 0x05, 0x0a, 0x01, 0x62, 0x10, 0x01
        ],
        "repeated request=1 逐条 length-delimited"
    );
    assert_eq!(
        PullGroupInfoResult {
            infos: vec![GroupInfo {
                name: "g".into(),
                group_type: 1,
                ..GroupInfo::default()
            }],
        }
        .encode(),
        vec![0x0a, 0x05, 0x12, 0x01, 0x67, 0x28, 0x01],
        "repeated info=1"
    );
    // 空报文解码为空列表
    assert!(
        PullUserRequest::decode(&[])
            .expect("empty")
            .requests
            .is_empty()
    );
    assert!(
        PullGroupInfoResult::decode(&[])
            .expect("empty")
            .infos
            .is_empty()
    );
}

/// 未知字段（varint/fixed32/bytes）忽略不 panic，已知字段照常解析。
#[test]
fn e6_unknown_fields_ignored() {
    let base = UserInfo {
        uid: "u".into(),
        name: "n".into(),
        ..UserInfo::default()
    }
    .encode();
    // field 15 varint（tag 0x78）
    let with_varint = [base.clone(), vec![0x78, 0x2a]].concat();
    let decoded = UserInfo::decode(&with_varint).expect("unknown varint 应忽略");
    assert_eq!(decoded.uid, "u");
    assert_eq!(decoded.name, "n");
    // field 15 fixed32（tag 0x7d）
    let with_fixed = [base.clone(), vec![0x7d, 0x01, 0x02, 0x03, 0x04]].concat();
    let decoded = UserInfo::decode(&with_fixed).expect("unknown fixed32 应忽略");
    assert_eq!(decoded.uid, "u");
    // field 15 bytes（tag 0x7a）
    let with_bytes = [base, vec![0x7a, 0x02, 0x61, 0x62]].concat();
    let decoded = UserInfo::decode(&with_bytes).expect("unknown bytes 应忽略");
    assert_eq!(decoded.uid, "u");
}

/// 截断/字段号 0/group wire type/未知 wire type/varint 溢出 → Err 不 panic。
#[test]
fn e6_malformed_wire_no_panic() {
    // 字段号 0
    assert!(UserRequest::decode(&[0x00, 0x01]).is_err());
    // group wire type 3（field1 wire3 = 0x0b）
    assert!(UserRequest::decode(&[0x0b, 0x00]).is_err());
    // 未知 wire type 6（field1 wire6 = 0x0e）
    assert!(UserRequest::decode(&[0x0e, 0x01]).is_err());
    // varint 截断（field2 tag 后无值）
    assert!(UserRequest::decode(&[0x10]).is_err());
    // varint 超过 10 字节
    let overflow = [vec![0x08], vec![0xff; 10], vec![0x01]].concat();
    assert!(UserRequest::decode(&overflow).is_err());
    // bytes 长度越界
    assert!(UserRequest::decode(&[0x0a, 0x05, 0x61]).is_err());
    // 嵌套报文截断（内层 UserRequest 缺长度字节）
    assert!(PullUserRequest::decode(&[0x0a, 0x03, 0x0a]).is_err());
    // UserResult 内层 user 截断
    assert!(UserResult::decode(&[0x0a, 0x02, 0x0a]).is_err());
    // GroupInfo required name 缺失（空报文）→ 解码不报错但字段为默认值（宽松解码语义）
    let decoded = GroupInfo::decode(&[]).expect("空报文应可解码");
    assert_eq!(decoded.name, "");
    assert_eq!(decoded.group_type, 0);
}

// ---------- 方向 7：并发 ----------

/// 并发 apply_message 同一会话（8 任务）：会话行恰 1 行、摘要/未读最终一致。
#[tokio::test]
async fn e7_concurrent_apply_single_row() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let mut messages = Vec::new();
    for index in 0..8u64 {
        let mut message = stored(
            100 + index,
            "hot",
            "other",
            &format!("m{index}"),
            0,
            3,
            (index as i64 + 1) * 100,
        );
        let seq = MessageStore::insert(&db, &message)
            .await
            .expect("insert")
            .expect("seq");
        message.seq = Some(seq);
        messages.push(message);
    }
    let handles: Vec<_> = messages
        .iter()
        .map(|message| {
            let db = Arc::clone(&db);
            let message = message.clone();
            tokio::spawn(async move {
                ConversationStore::apply_message(&db, &message, SELF, 1000)
                    .await
                    .expect("apply_message")
            })
        })
        .collect();
    let rows = join_all(handles).await;
    for row in rows {
        row.expect("task join");
    }
    assert_eq!(
        ConversationStore::count(&db).await.expect("count"),
        1,
        "会话行应恰 1 行"
    );
    let key = ConvKey::new(0, "hot", 0);
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 8, "8 条他人消息未读应为 8");
    assert_eq!(row.last_ts, 800, "摘要应收敛到最大 ts");
    assert_eq!(row.last_message_id, 107);
    assert_eq!(row.last_summary, "m7");
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        8,
        "total_unread 应与行内 unread 一致"
    );
}

/// 并发 mark_read 与 apply_message 交错：行唯一、read_seq 只前进到最大值、total==Σ、
/// 收尾后新消息未读 +1。
#[tokio::test]
async fn e7_concurrent_mark_read_apply_invariants() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let key = ConvKey::new(0, "hot", 0);
    let mut messages = Vec::new();
    for index in 0..8u64 {
        let mut message = stored(
            200 + index,
            "hot",
            "other",
            &format!("m{index}"),
            0,
            3,
            (index as i64 + 1) * 100,
        );
        let seq = MessageStore::insert(&db, &message)
            .await
            .expect("insert")
            .expect("seq");
        message.seq = Some(seq);
        messages.push(message);
    }
    // 先落一行，保证并发 mark_read 都命中已存在行（read_seq 语义可断言）
    ConversationStore::apply_message(&db, &messages[0], SELF, 1000)
        .await
        .expect("seed apply");

    let mut handles = Vec::new();
    for index in [1usize, 3, 5, 7] {
        let db = Arc::clone(&db);
        let message = messages[index].clone();
        handles.push(tokio::spawn(async move {
            ConversationStore::apply_message(&db, &message, SELF, 1000)
                .await
                .map(|_| ())
        }));
    }
    for read_seq in [1i64, 5, 9, 3] {
        let db = Arc::clone(&db);
        let key = key.clone();
        handles.push(tokio::spawn(async move {
            ConversationStore::mark_read(&db, key, read_seq).await
        }));
    }
    for handle in join_all(handles).await {
        handle.expect("task join").expect("op ok");
    }

    assert_eq!(
        ConversationStore::count(&db).await.expect("count"),
        1,
        "会话行应恰 1 行"
    );
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 9, "read_seq 应只前进到最大 mark_read 值");
    assert!(row.unread <= 4, "交错下未读应有界（≤4 条未清零消息）");
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total") as u64,
        rows.iter().map(|row| row.unread as u64).sum::<u64>(),
        "total_unread == Σ unread 恒成立"
    );

    // 收尾：关闭 active 后新消息未读恰 +1
    ConversationStore::set_active(&db, None)
        .await
        .expect("close active");
    let before = row.unread;
    let row = ConversationStore::apply_message(&db, &messages[2], SELF, 1000)
        .await
        .expect("final apply");
    assert_eq!(row.unread, before + 1, "收尾新消息未读应恰 +1");
    assert_eq!(row.read_seq, 9, "apply 不应回退 read_seq");
}

// ---------- 方向 8：迁移 v2→v3 ----------

/// 含数据 v2 库 → v3：users/groups 建表可用、旧数据（消息/会话/meta）保留、备份生成且含旧数据。
#[tokio::test]
async fn e8_v2_to_v3_data_preserved_profile_usable() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    // 建 v3 库并写入业务数据
    let db = Db::open(&path).await.expect("open v3");
    let message = stored(1, "echo_bot", "other", "keep-me", 0, 3, 1000);
    let seq = MessageStore::insert(&db, &message)
        .await
        .expect("insert")
        .expect("seq");
    let mut message = message;
    message.seq = Some(seq);
    let original = ConversationStore::apply_message(&db, &message, SELF, 1000)
        .await
        .expect("apply");
    db.meta_set(META_SELF_USER_ID, SELF).await.expect("meta");

    // 降级为等价 v2：摘除 0003 产物 + 删除 v3 迁移记录 + user_version=2
    for table in ["users", "groups", "outbox"] {
        let sql = sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS \"{table}\""));
        sqlx::raw_sql(sql)
            .execute(db.pool())
            .await
            .expect("drop table");
    }
    sqlx::query("DELETE FROM _wf_migrations WHERE version IN (3, 4)")
        .execute(db.pool())
        .await
        .expect("delete v3 record");
    sqlx::raw_sql(sqlx::AssertSqlSafe("PRAGMA user_version = 2".to_string()))
        .execute(db.pool())
        .await
        .expect("set user_version 2");
    db.pool().close().await;

    // 重开：应升级 v3 并生成备份
    let db = Db::open(&path).await.expect("v2 → v3 reopen");
    assert_eq!(db.schema_version().await.expect("version"), 4);
    let backup = dir.path().join(format!("{DB_FILE_NAME}.bak.2"));
    assert!(backup.exists(), "v2→v3 应生成备份");
    let backup_meta = std::fs::metadata(&backup).expect("backup metadata");
    assert!(backup_meta.len() > 0, "备份不应为空文件");

    // 备份含升级前数据（独立连接读备份）
    let options = SqliteConnectOptions::new()
        .filename(&backup)
        .create_if_missing(false);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("backup connect");
    let conv_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversations")
        .fetch_one(&pool)
        .await
        .expect("backup conversations");
    let msg_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(&pool)
        .await
        .expect("backup messages");
    pool.close().await;
    assert_eq!(conv_count, 1, "备份应含会话数据");
    assert_eq!(msg_count, 1, "备份应含消息数据");

    // 旧数据保留
    let key = ConvKey::new(0, "echo_bot", 0);
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row, original, "升级后会话行应原样保留");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);
    assert_eq!(
        db.meta_get(META_SELF_USER_ID)
            .await
            .expect("meta")
            .as_deref(),
        Some(SELF),
        "meta 应保留"
    );

    // users/groups 重建且可用
    assert_eq!(ProfileStore::count_users(&db).await.expect("count"), 0);
    assert_eq!(ProfileStore::count_groups(&db).await.expect("count"), 0);
    let mut profile = UserProfile::new("u1", 100);
    profile.name = "post-upgrade".to_string();
    ProfileStore::upsert_users(&db, &[profile], 100)
        .await
        .expect("upsert after upgrade");
    let row = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.name, "post-upgrade", "升级后资料表应可写可读");
}

/// 重复 open 幂等：迁移记录恰 3 条、不重复生成备份、数据原样。
#[tokio::test]
async fn e8_reopen_idempotent_no_extra_backup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    let message = stored(1, "echo_bot", "other", "m", 0, 3, 1000);
    let seq = MessageStore::insert(&db, &message)
        .await
        .expect("insert")
        .expect("seq");
    let mut message = message;
    message.seq = Some(seq);
    ConversationStore::apply_message(&db, &message, SELF, 1000)
        .await
        .expect("apply");
    db.pool().close().await;

    for round in 1..=2 {
        let db = Db::open(&path).await.expect("reopen");
        assert_eq!(
            db.schema_version().await.expect("version"),
            4,
            "第 {round} 次重开版本不变"
        );
        let records: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _wf_migrations ORDER BY version")
                .fetch_all(db.pool())
                .await
                .expect("migrations");
        assert_eq!(records, vec![1, 2, 3, 4], "迁移记录应恰 4 条且不重复执行");
        assert_eq!(
            MessageStore::count(&db).await.expect("count"),
            1,
            "第 {round} 次重开数据应原样"
        );
        db.pool().close().await;
    }
    let backups = count_backups(dir.path());
    assert_eq!(backups.len(), 0, "最新版本重开不应生成备份");
}

/// 全新库 open：无备份产物、版本直达最新。
#[tokio::test]
async fn e8_fresh_open_no_backup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open fresh");
    assert_eq!(db.schema_version().await.expect("version"), 4);
    assert!(count_backups(dir.path()).is_empty(), "全新库不应有备份");
}

fn count_backups(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut backups = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with(&format!("{DB_FILE_NAME}.bak.")) {
                backups.push(entry.path());
            }
        }
    }
    backups
}

// ---------- I2 补充：From<sqlx::Error> 归一 ----------

/// sqlx 错误归一：RowNotFound→NotFound、PoolTimedOut→Locked、Io→Sql(io)、
/// 真实 UNIQUE 冲突→Sql(unique)；文案不泄露 SQL 明文。
#[tokio::test]
async fn e9_from_sqlx_error_mapping() {
    assert_eq!(
        StoreError::from(sqlx::Error::RowNotFound),
        StoreError::NotFound,
        "RowNotFound 应归一 NotFound"
    );
    assert_eq!(
        StoreError::from(sqlx::Error::PoolTimedOut),
        StoreError::Locked,
        "PoolTimedOut 应归一 Locked"
    );
    assert_eq!(
        StoreError::from(sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Other,
            "synthetic"
        ))),
        StoreError::Sql(StoreErrorKind::Other("io".to_string())),
        "Io 应归一 Sql(io)"
    );

    // 真实 UNIQUE 冲突（同 message_id 二次裸插入）
    let db = Db::open_in_memory().await.expect("open");
    async fn raw_insert(db: &Db) -> Result<sqlx::sqlite::SqliteQueryResult, sqlx::Error> {
        sqlx::query(
            "INSERT INTO messages (message_id, conv_type, target, line, from_user, content_type, local_ts) \
             VALUES (1, 0, 'x', 0, 'a', 0, 1)",
        )
        .execute(db.pool())
        .await
    }
    raw_insert(&db).await.expect("first insert");
    let err = raw_insert(&db)
        .await
        .expect_err("second insert 应 UNIQUE 冲突");
    assert_eq!(
        StoreError::from(err),
        StoreError::Sql(StoreErrorKind::Unique),
        "UNIQUE 冲突应归一 Sql(unique)"
    );
    let display = format!("{}", StoreError::Sql(StoreErrorKind::Unique));
    assert!(!display.contains("INSERT"), "错误文案不应含 SQL 明文");
}
