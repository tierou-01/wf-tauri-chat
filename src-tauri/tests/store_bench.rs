// WF-CUSTOM: M2-T18 性能基准 B1-B4（release 跑；debug 自动 ignore，避免门禁噪声） [M2-T18]
// R9：首次以记录读数为准——达标报达标，未达标报读数与差距，不硬造。
// 阈值：B1 P95<15ms / B2 <300ms / B3 P95<10ms / B4 <1.5s 且无 UNIQUE 冲突错误。
use std::time::{Duration, Instant};

use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

const B1_MESSAGES: usize = 500;
const B1_ITERATIONS: usize = 100;
const B1_LIMIT: u32 = 50;
const B1_P95_MS: f64 = 15.0;

const B2_CONVERSATIONS: usize = 10;
const B2_PER_CONVERSATION: usize = 500;
const B2_TOTAL_MS: f64 = 300.0;

const B3_CONVERSATIONS: usize = 200;
const B3_ITERATIONS: usize = 100;
const B3_LIMIT: u32 = 200;
const B3_P95_MS: f64 = 10.0;

const B4_MESSAGES: usize = 500;
const B4_DUPLICATE_RATIO: usize = 20;
const B4_TOTAL_MS: f64 = 1500.0;

fn stored(id: u64, target: &str, text: &str, local_ts: i64) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: Some(id),
        conv_type: 0,
        target: target.to_string(),
        line: 0,
        from_user: "bench-peer".to_string(),
        to_user: "bench-self".to_string(),
        content_type: 0,
        searchable: text.to_string(),
        push_content: text.to_string(),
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

fn p95(samples: &[Duration]) -> Duration {
    let mut sorted: Vec<Duration> = samples.to_vec();
    sorted.sort();
    let index = ((sorted.len() as f64 * 0.95).ceil() as usize).saturating_sub(1);
    sorted[index.min(sorted.len() - 1)]
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// B1：单会话 500 条，首页 list_messages(limit=50) ×100 次，P95 < 15ms。
#[tokio::test]
#[cfg_attr(debug_assertions, ignore)]
async fn b1_single_conversation_page_p95() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Db::open(&dir.path().join("wf.db")).await.expect("open");
    for index in 0..B1_MESSAGES {
        let message = stored(
            index as u64 + 1,
            "echo_bot",
            &format!("bench-b1-{index}"),
            1_000 + index as i64,
        );
        MessageStore::insert(&db, &message).await.expect("insert");
    }
    let key = ConvKey::new(0, "echo_bot", 0);
    let mut samples = Vec::with_capacity(B1_ITERATIONS);
    for _ in 0..B1_ITERATIONS {
        let started = Instant::now();
        let page = MessageStore::page(&db, key.clone(), None, B1_LIMIT)
            .await
            .expect("page");
        samples.push(started.elapsed());
        assert_eq!(page.len(), B1_LIMIT as usize);
    }
    let p95_ms = ms(p95(&samples));
    println!(
        "B1 single-conv page(50)x100: p95={p95_ms:.3}ms threshold={B1_P95_MS}ms {}",
        if p95_ms < B1_P95_MS { "PASS" } else { "FAIL" }
    );
    assert!(
        p95_ms < B1_P95_MS,
        "B1 未达标：p95={p95_ms:.3}ms（阈值 {B1_P95_MS}ms）"
    );
}

/// B2：10 会话 × 500 条（5000 行）单事务批量入库 < 300ms。
#[tokio::test]
#[cfg_attr(debug_assertions, ignore)]
async fn b2_batch_insert_single_transaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Db::open(&dir.path().join("wf.db")).await.expect("open");
    let started = Instant::now();
    let mut tx = db.pool().begin().await.expect("begin");
    let mut id = 1u64;
    for conversation in 0..B2_CONVERSATIONS {
        let target = format!("bench-b2-{conversation}");
        for index in 0..B2_PER_CONVERSATION {
            // WF-CUSTOM: Batch F S5 列清单锚点——本 INSERT 手写列序必须与 migrations/0001_init.sql
            // 的 messages 列序一致（message_id, conv_type, target, line, from_user, to_user,
            // content_type, searchable, push_content, raw_content, persist_flag, server_ts,
            // local_ts, status, error_code, is_from_self, gap_before）；schema 演进（新增 migration）
            // 时同步本清单，否则基准读数失真 [2026-12]
            sqlx::query(
                "INSERT INTO messages (message_id, conv_type, target, line, from_user, to_user, \
                 content_type, searchable, push_content, persist_flag, server_ts, local_ts, \
                 status, is_from_self, gap_before) \
                 VALUES (?, 0, ?, 0, 'bench-peer', 'bench-self', 0, ?, ?, 3, ?, ?, 1, 0, 0) \
                 ON CONFLICT(message_id) DO NOTHING",
            )
            .bind(id as i64)
            .bind(&target)
            .bind(format!("bench-b2-{index}"))
            .bind(format!("bench-b2-{index}"))
            .bind(1_000 + index as i64)
            .bind(1_000 + index as i64)
            .execute(&mut *tx)
            .await
            .expect("batch insert");
            id += 1;
        }
    }
    tx.commit().await.expect("commit");
    let elapsed_ms = ms(started.elapsed());
    let count = MessageStore::count(&db).await.expect("count");
    println!(
        "B2 batch 5000 rows single-tx: elapsed={elapsed_ms:.3}ms threshold={B2_TOTAL_MS}ms count={count} {}",
        if elapsed_ms < B2_TOTAL_MS {
            "PASS"
        } else {
            "FAIL"
        }
    );
    assert_eq!(count, (B2_CONVERSATIONS * B2_PER_CONVERSATION) as u64);
    assert!(
        elapsed_ms < B2_TOTAL_MS,
        "B2 未达标：elapsed={elapsed_ms:.3}ms（阈值 {B2_TOTAL_MS}ms）"
    );
}

/// B3：list_conversations(limit=200) ×100 次，P95 < 10ms。
#[tokio::test]
#[cfg_attr(debug_assertions, ignore)]
async fn b3_list_conversations_p95() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Db::open(&dir.path().join("wf.db")).await.expect("open");
    for index in 0..B3_CONVERSATIONS {
        let target = format!("bench-b3-{index}");
        let message = stored(index as u64 + 1, &target, "bench-b3", 1_000 + index as i64);
        let seq = MessageStore::insert(&db, &message)
            .await
            .expect("insert")
            .expect("seq");
        let mut applied = message;
        applied.seq = Some(seq);
        ConversationStore::apply_message(&db, &applied, "bench-self", 1_000 + index as i64)
            .await
            .expect("apply");
    }
    let mut samples = Vec::with_capacity(B3_ITERATIONS);
    for _ in 0..B3_ITERATIONS {
        let started = Instant::now();
        let rows = ConversationStore::list(&db, B3_LIMIT, 0)
            .await
            .expect("list");
        samples.push(started.elapsed());
        assert_eq!(rows.len(), B3_CONVERSATIONS);
    }
    let p95_ms = ms(p95(&samples));
    println!(
        "B3 list_conversations(200)x100: p95={p95_ms:.3}ms threshold={B3_P95_MS}ms {}",
        if p95_ms < B3_P95_MS { "PASS" } else { "FAIL" }
    );
    assert!(
        p95_ms < B3_P95_MS,
        "B3 未达标：p95={p95_ms:.3}ms（阈值 {B3_P95_MS}ms）"
    );
}

/// B4：500 条逐条入库 + 会话更新（含 20% 重复）< 1.5s 且无 UNIQUE 冲突错误。
#[tokio::test]
#[cfg_attr(debug_assertions, ignore)]
async fn b4_storm_insert_with_duplicates() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Db::open(&dir.path().join("wf.db")).await.expect("open");
    let unique = B4_MESSAGES - B4_MESSAGES * B4_DUPLICATE_RATIO / 100;
    let started = Instant::now();
    let mut inserted = 0usize;
    let mut duplicates = 0usize;
    for index in 0..B4_MESSAGES {
        // 前 80% 唯一 id；后 20% 重复前段 id（模拟风暴回灌）
        let id = if index < unique {
            index as u64 + 1
        } else {
            ((index - unique) % unique) as u64 + 1
        };
        let message = stored(
            id,
            "echo_bot",
            &format!("bench-b4-{index}"),
            1_000 + index as i64,
        );
        match MessageStore::insert(&db, &message).await {
            Ok(Some(seq)) => {
                inserted += 1;
                let mut applied = message;
                applied.seq = Some(seq);
                ConversationStore::apply_message(&db, &applied, "bench-self", 1_000 + index as i64)
                    .await
                    .expect("apply");
            }
            Ok(None) => duplicates += 1,
            Err(err) => panic!("B4 不应出现 UNIQUE 冲突错误: {err:?}"),
        }
    }
    let elapsed_ms = ms(started.elapsed());
    let count = MessageStore::count(&db).await.expect("count");
    println!(
        "B4 storm 500 rows (20% dup): elapsed={elapsed_ms:.3}ms threshold={B4_TOTAL_MS}ms inserted={inserted} duplicates={duplicates} count={count} {}",
        if elapsed_ms < B4_TOTAL_MS {
            "PASS"
        } else {
            "FAIL"
        }
    );
    assert_eq!(inserted, unique);
    assert_eq!(duplicates, B4_MESSAGES - unique);
    assert_eq!(count, unique as u64);
    assert!(
        elapsed_ms < B4_TOTAL_MS,
        "B4 未达标：elapsed={elapsed_ms:.3}ms（阈值 {B4_TOTAL_MS}ms）"
    );
}
