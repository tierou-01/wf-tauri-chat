// WF-CUSTOM: M2-T13 会话列表/未读/置顶免打扰契约用例（无网络） [M2-T13]
use std::collections::HashSet;

use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore, NON_TEXT_SUMMARY};
use wf_tauri_chat_lib::store::db::{DB_FILE_NAME, Db};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

fn message(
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
        to_user: "SYNTH-user".to_string(),
        content_type,
        searchable: text.to_string(),
        push_content: text.to_string(),
        raw_content: None,
        persist_flag,
        server_ts,
        local_ts: server_ts,
        status: MsgStatus::Sent,
        error_code: None,
        is_from_self: from == "SYNTH-user",
        gap_before: false,
    }
}

/// 入库并 apply_message（返回会话行）。
async fn apply(
    db: &Db,
    mut message: StoredMessage,
    self_user: &str,
    now_ms: i64,
) -> wf_tauri_chat_lib::store::conversation::ConversationRow {
    let seq = MessageStore::insert(db, &message)
        .await
        .expect("insert")
        .expect("new seq");
    message.seq = Some(seq);
    ConversationStore::apply_message(db, &message, self_user, now_ms)
        .await
        .expect("apply_message")
}

/// 首条消息建会话，摘要列正确。
#[tokio::test]
async fn first_message_creates_conversation() {
    let db = Db::open_in_memory().await.expect("open");
    let row = apply(
        &db,
        message(100, "echo_bot", "other", "hello", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    assert_eq!(row.conv_type, 0);
    assert_eq!(row.target, "echo_bot");
    assert_eq!(row.line, 0);
    assert_eq!(row.last_seq, 1);
    assert_eq!(row.last_message_id, 100);
    assert_eq!(row.last_from_user, "other");
    assert_eq!(row.last_content_type, 0);
    assert_eq!(row.last_summary, "hello");
    assert_eq!(row.last_ts, 1000);
    assert_eq!(row.unread, 1);
    assert!(!row.top);
    assert!(!row.mute);
    assert_eq!(row.read_seq, 0);
    assert_eq!(row.updated_at, 1000);
}

/// 摘要随最新消息更新；迟到旧消息不回退摘要。
#[tokio::test]
async fn summary_updates_with_latest_message() {
    let db = Db::open_in_memory().await.expect("open");
    apply(
        &db,
        message(100, "echo_bot", "other", "first", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    let row = apply(
        &db,
        message(101, "echo_bot", "other", "second", 0, 3, 2000),
        "SYNTH-user",
        2000,
    )
    .await;
    assert_eq!(row.last_seq, 2);
    assert_eq!(row.last_message_id, 101);
    assert_eq!(row.last_summary, "second");
    assert_eq!(row.last_ts, 2000);
    assert_eq!(row.unread, 2);

    // 迟到旧消息（server_ts 更小）不覆盖摘要，但仍计未读
    let row = apply(
        &db,
        message(102, "echo_bot", "other", "late-old", 0, 3, 500),
        "SYNTH-user",
        3000,
    )
    .await;
    assert_eq!(row.last_seq, 2, "摘要 last_seq 不应回退");
    assert_eq!(row.last_message_id, 101, "摘要 message_id 不应回退");
    assert_eq!(row.last_summary, "second", "摘要不应回退");
    assert_eq!(row.last_ts, 2000, "摘要 ts 不应回退");
    assert_eq!(row.unread, 3, "迟到消息仍计未读");
}

/// 非文本消息摘要：有 push_content 取 push_content，否则占位。
#[tokio::test]
async fn non_text_summary_placeholder() {
    let db = Db::open_in_memory().await.expect("open");
    let mut image = message(100, "echo_bot", "other", "", 1, 3, 1000);
    image.push_content = String::new();
    let row = apply(&db, image, "SYNTH-user", 1000).await;
    assert_eq!(row.last_summary, NON_TEXT_SUMMARY);

    let mut voice = message(101, "echo_bot", "other", "", 2, 3, 2000);
    voice.push_content = "语音消息".to_string();
    let row = apply(&db, voice, "SYNTH-user", 2000).await;
    assert_eq!(row.last_summary, "语音消息");
}

/// 排序 top DESC, last_ts DESC（同 ts 用 last_seq DESC 兜底）。
#[tokio::test]
async fn list_sorts_top_then_last_ts() {
    let db = Db::open_in_memory().await.expect("open");
    apply(
        &db,
        message(1, "a", "other", "a", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    apply(
        &db,
        message(2, "b", "other", "b", 0, 3, 3000),
        "SYNTH-user",
        3000,
    )
    .await;
    apply(
        &db,
        message(3, "c", "other", "c", 0, 3, 2000),
        "SYNTH-user",
        2000,
    )
    .await;
    ConversationStore::set_flags(&db, ConvKey::new(0, "a", 0), Some(true), None)
        .await
        .expect("set top");
    let list = ConversationStore::list(&db, 10, 0).await.expect("list");
    let targets: Vec<&str> = list.iter().map(|row| row.target.as_str()).collect();
    assert_eq!(
        targets,
        vec!["a", "b", "c"],
        "top 优先，其余按 last_ts DESC"
    );
}

/// 未读规则矩阵：自消息/persist_flag!=3/当前打开会话/重复消息均不计数。
#[tokio::test]
async fn unread_rule_matrix() {
    let db = Db::open_in_memory().await.expect("open");
    // 自消息不计
    let row = apply(
        &db,
        message(1, "echo_bot", "SYNTH-user", "mine", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    assert_eq!(row.unread, 0, "自消息不计未读");
    // persist_flag != 3 不计
    let row = apply(
        &db,
        message(2, "echo_bot", "other", "no-persist", 0, 1, 2000),
        "SYNTH-user",
        2000,
    )
    .await;
    assert_eq!(row.unread, 0, "persist_flag!=3 不计未读");
    // 当前打开会话不计
    ConversationStore::mark_read(&db, ConvKey::new(0, "echo_bot", 0), 2)
        .await
        .expect("mark_read");
    let row = apply(
        &db,
        message(3, "echo_bot", "other", "active", 0, 3, 3000),
        "SYNTH-user",
        3000,
    )
    .await;
    assert_eq!(row.unread, 0, "当前打开会话不计未读");
    // 关闭后正常计
    ConversationStore::set_active(&db, None)
        .await
        .expect("close");
    let row = apply(
        &db,
        message(4, "echo_bot", "other", "normal", 0, 3, 4000),
        "SYNTH-user",
        4000,
    )
    .await;
    assert_eq!(row.unread, 1, "非当前打开会话计未读");
    // 重复消息（insert None）不调用 apply_message，未读不变
    let duplicate = MessageStore::insert(&db, &message(4, "echo_bot", "other", "dup", 0, 3, 5000))
        .await
        .expect("insert dup");
    assert_eq!(duplicate, None);
    let row = ConversationStore::get(&db, ConvKey::new(0, "echo_bot", 0))
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 1, "重复消息不重复计数");
}

/// mark_read 归零并写 read_seq（只前进不回退）。
#[tokio::test]
async fn mark_read_zeroes_and_writes_read_seq() {
    let db = Db::open_in_memory().await.expect("open");
    apply(
        &db,
        message(1, "echo_bot", "other", "a", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    apply(
        &db,
        message(2, "echo_bot", "other", "b", 0, 3, 2000),
        "SYNTH-user",
        2000,
    )
    .await;
    let key = ConvKey::new(0, "echo_bot", 0);
    ConversationStore::mark_read(&db, key.clone(), 2)
        .await
        .expect("mark_read");
    let row = ConversationStore::get(&db, key.clone())
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 0);
    assert_eq!(row.read_seq, 2);
    // 回退 read_seq 不生效
    ConversationStore::mark_read(&db, key.clone(), 1)
        .await
        .expect("mark_read lower");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 2, "read_seq 只前进不回退");
}

/// 置顶/免打扰本地位持久化（重启后不变）。
#[tokio::test]
async fn set_flags_persists_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    apply(
        &db,
        message(1, "echo_bot", "other", "a", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    let key = ConvKey::new(0, "echo_bot", 0);
    ConversationStore::set_flags(&db, key.clone(), Some(true), Some(true))
        .await
        .expect("set flags");
    drop(db);
    let db = Db::open(&path).await.expect("reopen");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert!(row.top);
    assert!(row.mute);
    // 只改一列
    ConversationStore::set_flags(&db, ConvKey::new(0, "echo_bot", 0), Some(false), None)
        .await
        .expect("set top false");
    let row = ConversationStore::get(&db, ConvKey::new(0, "echo_bot", 0))
        .await
        .expect("get")
        .expect("row");
    assert!(!row.top);
    assert!(row.mute, "mute 未被 None 改动");
}

/// total_unread == Σ unread。
#[tokio::test]
async fn total_unread_matches_sum() {
    let db = Db::open_in_memory().await.expect("open");
    apply(
        &db,
        message(1, "a", "other", "a1", 0, 3, 1000),
        "SYNTH-user",
        1000,
    )
    .await;
    apply(
        &db,
        message(2, "a", "other", "a2", 0, 3, 2000),
        "SYNTH-user",
        2000,
    )
    .await;
    apply(
        &db,
        message(3, "b", "other", "b1", 0, 3, 3000),
        "SYNTH-user",
        3000,
    )
    .await;
    let list = ConversationStore::list(&db, 10, 0).await.expect("list");
    let sum: u32 = list.iter().map(|row| row.unread).sum();
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        sum
    );
    assert_eq!(sum, 3);
}

/// proptest：随机消息序列后 total_unread == Σ unread。
#[test]
fn total_unread_property() {
    use proptest::prelude::*;
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    proptest!(|(ops in proptest::collection::vec((0usize..3, any::<bool>(), 0i32..4), 0..40))| {
        runtime.block_on(async {
            let db = Db::open_in_memory().await.expect("open");
            let mut next_id = 1u64;
            for (conv, from_self, persist_flag) in ops {
                let target = format!("conv-{conv}");
                let from = if from_self { "SYNTH-user" } else { "other" };
                let message = message(next_id, &target, from, "x", 0, persist_flag, next_id as i64);
                next_id += 1;
                let seq = MessageStore::insert(&db, &message).await.expect("insert").expect("seq");
                let mut message = message;
                message.seq = Some(seq);
                ConversationStore::apply_message(&db, &message, "SYNTH-user", next_id as i64)
                    .await
                    .expect("apply");
            }
            let list = ConversationStore::list(&db, 100, 0).await.expect("list");
            let sum: u32 = list.iter().map(|row| row.unread).sum();
            let total = ConversationStore::total_unread(&db).await.expect("total");
            assert_eq!(total, sum);
        });
    });
}

/// 会话列表分页 offset/limit 与空列表。
#[tokio::test]
async fn list_pagination_and_empty() {
    let db = Db::open_in_memory().await.expect("open");
    assert!(
        ConversationStore::list(&db, 10, 0)
            .await
            .expect("list")
            .is_empty()
    );
    for index in 0..5u64 {
        apply(
            &db,
            message(
                index + 1,
                &format!("c{index}"),
                "other",
                "x",
                0,
                3,
                index as i64 + 1,
            ),
            "SYNTH-user",
            index as i64 + 1,
        )
        .await;
    }
    let page = ConversationStore::list(&db, 2, 1).await.expect("list");
    assert_eq!(page.len(), 2);
    let all = ConversationStore::list(&db, 10, 0).await.expect("list");
    let unique: HashSet<String> = all.iter().map(|row| row.target.clone()).collect();
    assert_eq!(unique.len(), 5);
}
