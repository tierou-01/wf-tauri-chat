// WF-CUSTOM: M2-T12 消息仓储幂等/分页/保留期/三序交错契约用例（无网络） [M2-T12]
use std::collections::HashSet;

use wf_tauri_chat_lib::store::conversation::ConvKey;
use wf_tauri_chat_lib::store::db::{DB_FILE_NAME, Db};
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

fn message(id: Option<u64>, target: &str, local_ts: i64, status: MsgStatus) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: id,
        conv_type: 0,
        target: target.to_string(),
        line: 0,
        from_user: "SYNTH-from".to_string(),
        to_user: "SYNTH-to".to_string(),
        content_type: 0,
        searchable: format!(
            "text-{}",
            id.map(|value| value.to_string())
                .unwrap_or_else(|| "none".to_string())
        ),
        push_content: String::new(),
        raw_content: None,
        persist_flag: 3,
        server_ts: local_ts,
        local_ts,
        status,
        error_code: None,
        is_from_self: false,
        gap_before: false,
    }
}

/// 同 message_id 二次插入返回 None 且行数不变。
#[tokio::test]
async fn insert_duplicate_returns_none() {
    let db = Db::open_in_memory().await.expect("open");
    let first = MessageStore::insert(&db, &message(Some(100), "echo_bot", 1, MsgStatus::Sent))
        .await
        .expect("insert");
    assert!(first.is_some());
    let second = MessageStore::insert(&db, &message(Some(100), "echo_bot", 2, MsgStatus::Sent))
        .await
        .expect("insert");
    assert_eq!(second, None);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);
}

/// message_id IS NULL（本地占位）可多行共存。
#[tokio::test]
async fn null_message_id_multiple_rows() {
    let db = Db::open_in_memory().await.expect("open");
    let first = MessageStore::insert(&db, &message(None, "echo_bot", 1, MsgStatus::Sending))
        .await
        .expect("insert");
    let second = MessageStore::insert(&db, &message(None, "echo_bot", 2, MsgStatus::Sending))
        .await
        .expect("insert");
    assert!(first.is_some());
    assert!(second.is_some());
    assert_ne!(first, second);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 2);
}

/// MS 直投 message_id=0 不入库。
#[tokio::test]
async fn message_id_zero_not_stored() {
    let db = Db::open_in_memory().await.expect("open");
    let result = MessageStore::insert(&db, &message(Some(0), "echo_bot", 1, MsgStatus::Sent))
        .await
        .expect("insert");
    assert_eq!(result, None);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 0);
}

/// page() 边界：before_seq=None/1/不存在会话/limit=0/limit>行数，且升序返回。
#[tokio::test]
async fn page_boundaries() {
    let db = Db::open_in_memory().await.expect("open");
    for id in 1..=5u64 {
        MessageStore::insert(
            &db,
            &message(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key.clone(), None, 3)
        .await
        .expect("page");
    assert_eq!(
        page.iter().map(|m| m.seq.expect("seq")).collect::<Vec<_>>(),
        vec![3, 4, 5]
    );
    let page = MessageStore::page(&db, key.clone(), Some(3), 2)
        .await
        .expect("page");
    assert_eq!(
        page.iter().map(|m| m.seq.expect("seq")).collect::<Vec<_>>(),
        vec![1, 2]
    );
    let page = MessageStore::page(&db, key.clone(), Some(1), 5)
        .await
        .expect("page");
    assert!(page.is_empty());
    let page = MessageStore::page(&db, key.clone(), None, 0)
        .await
        .expect("page");
    assert!(page.is_empty());
    let other = ConvKey::new(0, "other", 0);
    let page = MessageStore::page(&db, other, None, 10)
        .await
        .expect("page");
    assert!(page.is_empty());
}

/// A1 mock 版：500 条重启后总数与顺序不变。
#[tokio::test]
async fn page_500_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    for id in 1..=500u64 {
        MessageStore::insert(
            &db,
            &message(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    drop(db);
    let db = Db::open(&path).await.expect("reopen");
    let key = ConvKey::new(0, "echo_bot", 0);
    let mut seqs = Vec::new();
    let mut before = None;
    loop {
        let page = MessageStore::page(&db, key.clone(), before, 50)
            .await
            .expect("page");
        if page.is_empty() {
            break;
        }
        assert!(
            page.windows(2)
                .all(|window| window[0].seq.expect("seq") < window[1].seq.expect("seq")),
            "页内应按 seq 升序"
        );
        before = page.first().and_then(|message| message.seq);
        seqs.extend(page.into_iter().map(|message| message.seq.expect("seq")));
    }
    assert_eq!(seqs.len(), 500);
    let unique: HashSet<i64> = seqs.iter().copied().collect();
    assert_eq!(unique.len(), 500, "seq 不应重复");
    let mut sorted = seqs;
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=500).collect::<Vec<i64>>());
}

/// prune_before 不删 status≠1 行。
#[tokio::test]
async fn prune_before_keeps_non_sent() {
    let db = Db::open_in_memory().await.expect("open");
    MessageStore::insert(&db, &message(Some(1), "echo_bot", 100, MsgStatus::Sent))
        .await
        .expect("insert");
    MessageStore::insert(&db, &message(Some(2), "echo_bot", 100, MsgStatus::Sending))
        .await
        .expect("insert");
    MessageStore::insert(&db, &message(Some(3), "echo_bot", 100, MsgStatus::Failed))
        .await
        .expect("insert");
    MessageStore::insert(&db, &message(Some(4), "echo_bot", 1000, MsgStatus::Sent))
        .await
        .expect("insert");
    let deleted = MessageStore::prune_before(&db, 500).await.expect("prune");
    assert_eq!(deleted, 1);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 3);
    let key = ConvKey::new(0, "echo_bot", 0);
    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    assert_eq!(
        page.iter().map(|m| m.seq.expect("seq")).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
}

/// mark_status 回填 ack；同 id 已存在时删除占位行（幂等合并）。
#[tokio::test]
async fn mark_status_backfill_and_conflict() {
    let db = Db::open_in_memory().await.expect("open");
    let key = ConvKey::new(0, "echo_bot", 0);
    let placeholder = MessageStore::insert(&db, &message(None, "echo_bot", 1, MsgStatus::Sending))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::mark_status(&db, placeholder, MsgStatus::Sent, Some(100), Some(1234))
        .await
        .expect("mark");
    let page = MessageStore::page(&db, key.clone(), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].message_id, Some(100));
    assert_eq!(page[0].status, MsgStatus::Sent);
    assert_eq!(page[0].server_ts, 1234);

    let mp = MessageStore::insert(&db, &message(Some(200), "echo_bot", 2, MsgStatus::Sent))
        .await
        .expect("insert")
        .expect("seq");
    assert!(mp > 0);
    let placeholder2 = MessageStore::insert(&db, &message(None, "echo_bot", 3, MsgStatus::Sending))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::mark_status(&db, placeholder2, MsgStatus::Sent, Some(200), Some(5678))
        .await
        .expect("merge");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 2);

    assert_eq!(
        MessageStore::mark_status(&db, 9999, MsgStatus::Sent, None, None).await,
        Err(StoreError::NotFound)
    );
}

/// delete_local：删除后行数减少；再次删除返回 NotFound。
#[tokio::test]
async fn delete_local_message() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = MessageStore::insert(&db, &message(Some(1), "echo_bot", 1, MsgStatus::Sent))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::delete_local(&db, seq).await.expect("delete");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 0);
    assert_eq!(
        MessageStore::delete_local(&db, seq).await,
        Err(StoreError::NotFound)
    );
}

/// R3 三序交错：ack 回填 vs MP 回灌 vs MS 直投，均不产生重复行。
#[tokio::test]
async fn three_order_interleaving() {
    let db = Db::open_in_memory().await.expect("open");
    let key = ConvKey::new(0, "echo_bot", 0);

    // 序 A：ack 先到（占位 -> 回填），随后 MP 回灌同 id
    let placeholder = MessageStore::insert(&db, &message(None, "echo_bot", 1, MsgStatus::Sending))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::mark_status(&db, placeholder, MsgStatus::Sent, Some(300), Some(1000))
        .await
        .expect("ack");
    let mp = MessageStore::insert(&db, &message(Some(300), "echo_bot", 2, MsgStatus::Sent))
        .await
        .expect("mp");
    assert_eq!(mp, None);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);

    // 序 B：MP 先到，随后 ack 回填占位
    let mp = MessageStore::insert(&db, &message(Some(400), "echo_bot", 3, MsgStatus::Sent))
        .await
        .expect("mp")
        .expect("seq");
    assert!(mp > 0);
    let placeholder2 = MessageStore::insert(&db, &message(None, "echo_bot", 4, MsgStatus::Sending))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::mark_status(&db, placeholder2, MsgStatus::Sent, Some(400), Some(2000))
        .await
        .expect("ack merge");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 2);

    // 序 C：MS 直投 message_id=0 不入库
    let direct = MessageStore::insert(&db, &message(Some(0), "echo_bot", 5, MsgStatus::Sent))
        .await
        .expect("direct");
    assert_eq!(direct, None);
    assert_eq!(MessageStore::count(&db).await.expect("count"), 2);

    let page = MessageStore::page(&db, key, None, 10).await.expect("page");
    let ids: Vec<Option<u64>> = page.iter().map(|message| message.message_id).collect();
    let unique: HashSet<Option<u64>> = ids.iter().copied().collect();
    assert_eq!(unique.len(), ids.len(), "message_id 不应重复");
}
