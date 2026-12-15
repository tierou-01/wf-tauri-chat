// WF-CUSTOM: Batch D tester 独立验证补充用例（8 方向：并发幂等/迁移纪律/read_head/engine/分页/清理/feature 矩阵/权限） [2026-12]
// 边界：只写测试目录，不改产品代码；缺陷只记录不修（见测试报告缺陷清单）。
// 权威参照：~/docs/plans/2026-12-13-wf-tauri-chat-m2.md §3/§4/§7 Batch D；docs/proto-spec.md §15。
//
// 构造说明（不触碰仓库 migrations/ 文件）：
// - 「已有 v1 库」用降级法构造：v2 库摘除 0002 产物（显式索引）+ 删除 v2 迁移记录 + user_version=1，
//   因 0001 从未修改，所得 schema/记录与真实 v1 库等价；
// - 「篡改已发布迁移脚本」用 checksum 篡改法模拟：脚本编译期嵌入（include_str!），脚本内容被改的
//   唯一运行时可见后果就是「重算 checksum != 库内记录」，故直接改 _wf_migrations.checksum 等价复现；
// - 「integrity_check 损坏」用页级字节破坏构造（实验标定）：
//   索引页头破坏 → integrity_check 干净完成并返回错误行 → StoreError::Corrupt（可达路径）；
//   数据页 b-tree 头破坏 → integrity_check 在 step 阶段抛 SQLITE_CORRUPT(11) → I2 归一为 StoreError::Corrupt
//   （spec §15.2；D-2 已修，用例断言收紧为 Corrupt）。
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, EngineHandle, ImEngine};
use wf_tauri_chat_lib::im::push::PushEvent;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::conversation::ConvKey;
use wf_tauri_chat_lib::store::db::{DB_FILE_NAME, Db};
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

// ---------- 构造辅助 ----------

fn stored(id: Option<u64>, target: &str, local_ts: i64, status: MsgStatus) -> StoredMessage {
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

fn pb_message(id: u64, from: &str, text: &str) -> Message {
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

fn session_with_head(msg_head: u64) -> Arc<ImSession> {
    let client = MqttClient::new();
    let conn_ack = ConnAck {
        ack_flags: 0,
        code: 0,
        payload: Vec::new(),
    };
    let payload = ConnectAckPayload {
        msg_head,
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

/// 引擎事件读取（5s 超时防挂起）。
async fn next_event(handle: &mut EngineHandle) -> EngineEvent {
    // WF-CUSTOM: T13 起 engine 在 MessageStored 后追加 ConversationUpdated；本 helper 跳过会话事件，
    // 保持既有用例对消息/状态事件的断言序列不变 [M2-T13]
    loop {
        match tokio::time::timeout(Duration::from_secs(5), handle.next_event()).await {
            Ok(Some(EngineEvent::ConversationUpdated(_))) => continue,
            Ok(Some(event)) => return event,
            Ok(None) => panic!("事件通道意外关闭"),
            Err(_) => panic!("5s 内未收到引擎事件"),
        }
    }
}

/// 把 v2 库降级为等价 v1 库（0001 未动，schema 与真实 v1 一致）；不改仓库 migrations/ 文件。
async fn downgrade_to_v1(db: &Db) {
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL",
    )
    .fetch_all(db.pool())
    .await
    .expect("index names");
    assert!(!indexes.is_empty(), "v3 库应有 0002/0003 显式索引");
    for name in &indexes {
        // name 来自测试自建库的 sqlite_master，白名单场景，非用户输入；sqlx 0.9 动态 SQL 需显式审计标记
        let sql = sqlx::AssertSqlSafe(format!("DROP INDEX IF EXISTS \"{name}\""));
        sqlx::raw_sql(sql)
            .execute(db.pool())
            .await
            .expect("drop index");
    }
    // WF-CUSTOM: v3 库降级为等价 v1——摘除 0002 索引与 0003 资料表，删除 v2/v3 迁移记录 [M2-T15]
    for table in ["users", "groups", "outbox"] {
        let sql = sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS \"{table}\""));
        sqlx::raw_sql(sql)
            .execute(db.pool())
            .await
            .expect("drop profile/outbox table");
    }
    sqlx::query("DELETE FROM _wf_migrations WHERE version IN (2, 3, 4)")
        .execute(db.pool())
        .await
        .expect("delete v2/v3 records");
    sqlx::raw_sql(sqlx::AssertSqlSafe("PRAGMA user_version = 1".to_string()))
        .execute(db.pool())
        .await
        .expect("set user_version");
}

/// 清理 SQLite sidecar（-wal/-shm/-journal），保证字节级破坏落在主库文件上。
fn remove_wal_sidecars(path: &Path) {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_string();
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = std::fs::remove_file(path.with_file_name(format!("{file_name}{suffix}")));
    }
}

/// 字节级破坏库文件指定区间（测试自建 tempdir 文件，不触碰仓库文件）。
fn corrupt_bytes(path: &Path, offset: usize, len: usize, byte: u8) {
    let mut buf = std::fs::read(path).expect("read db file");
    assert!(
        buf.len() >= offset + len,
        "文件小于损坏区间: len={} need={}",
        buf.len(),
        offset + len
    );
    for value in &mut buf[offset..offset + len] {
        *value = byte;
    }
    std::fs::write(path, &buf).expect("write db file");
}

/// 开库并期望失败（Db 未实现 Debug，不能用 expect_err）。
async fn open_expect_err(path: &Path) -> StoreError {
    match Db::open(path).await {
        Err(err) => err,
        Ok(_) => panic!("预期开库失败: {}", path.display()),
    }
}

fn seqs_of(page: &[StoredMessage]) -> Vec<i64> {
    page.iter()
        .map(|message| message.seq.expect("seq"))
        .collect()
}

// ---------- 方向 1：并发幂等 ----------

/// 多任务并发 insert 同 message_id → 恰 1 行入库、其余 Duplicate（None）、无 panic。
#[tokio::test]
async fn concurrent_insert_same_message_id_exactly_one_row() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    const TASKS: usize = 8;
    let barrier = Arc::new(tokio::sync::Barrier::new(TASKS));
    let mut joins = Vec::new();
    for writer in 0..TASKS {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        joins.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut message = stored(Some(900), "echo_bot", writer as i64, MsgStatus::Sent);
            message.searchable = format!("writer-{writer}");
            MessageStore::insert(&db, &message).await
        }));
    }
    let mut inserted = 0usize;
    let mut duplicated = 0usize;
    for join in joins {
        let result = join.await.expect("并发任务不应 panic");
        match result.expect("insert 不应返回 SQL 错误") {
            Some(_) => inserted += 1,
            None => duplicated += 1,
        }
    }
    assert_eq!(inserted, 1, "同 message_id 并发插入应恰 1 个成功");
    assert_eq!(duplicated, TASKS - 1, "其余应命中 UNIQUE 幂等返回 None");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 1);
}

/// 占位行（message_id NULL）与 ack 回填（mark_status 同 id）并发交错 → 恰 1 行最终态（不双行不丢行）。
#[tokio::test]
async fn concurrent_placeholder_ack_interleave_converges() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    for round in 0..10u64 {
        let placeholder = MessageStore::insert(
            &db,
            &stored(None, "echo_bot", round as i64, MsgStatus::Sending),
        )
        .await
        .expect("insert placeholder")
        .expect("placeholder seq");
        let id = 1000 + round;
        let db_for_insert = Arc::clone(&db);
        let db_for_ack = Arc::clone(&db);
        // MP 回灌（insert 同 id）与 ack 回填（mark_status）并发：两种先后序都应收敛到 1 行
        let (insert_result, ack_result) = tokio::join!(
            async move {
                MessageStore::insert(
                    &db_for_insert,
                    &stored(Some(id), "echo_bot", round as i64, MsgStatus::Sent),
                )
                .await
            },
            async move {
                MessageStore::mark_status(
                    &db_for_ack,
                    placeholder,
                    MsgStatus::Sent,
                    Some(id),
                    Some(round as i64),
                )
                .await
            },
        );
        // insert 返回 Some（MP 先到）或 None（ack 先到占位已回填）均合法；不允许 SQL 错误
        let _ = insert_result.expect("MP 回灌不应 SQL 错误");
        ack_result.expect("ack 回填不应 SQL 错误");
        let id_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id = ?")
            .bind(id as i64)
            .fetch_one(db.pool())
            .await
            .expect("id count");
        assert_eq!(
            id_rows, 1,
            "round {round}: 同 id 最终应恰 1 行（不双行不丢行）"
        );
        let status: i32 = sqlx::query_scalar("SELECT status FROM messages WHERE message_id = ?")
            .bind(id as i64)
            .fetch_one(db.pool())
            .await
            .expect("status");
        assert_eq!(
            status,
            MsgStatus::Sent.as_i32(),
            "round {round}: 最终态应为 Sent"
        );
    }
    let null_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id IS NULL")
            .fetch_one(db.pool())
            .await
            .expect("null count");
    assert_eq!(null_rows, 0, "占位行应全部被回填或合并，不得残留");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 10);
}

// ---------- 方向 2：迁移纪律 ----------

/// 全新库 → v3：版本、迁移记录、表、索引、applied_at、integrity_check 全部就位。
#[tokio::test]
async fn fresh_db_migrates_to_v3() {
    let db = Db::open_in_memory().await.expect("open");
    assert_eq!(
        db.schema_version().await.expect("version"),
        4,
        "全新库应迁移到 v4"
    );
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _wf_migrations ORDER BY version")
            .fetch_all(db.pool())
            .await
            .expect("versions");
    assert_eq!(versions, vec![1, 2, 3, 4]);
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(db.pool())
            .await
            .expect("tables");
    for expected in [
        "_wf_migrations",
        "conversations",
        "groups",
        "meta",
        "messages",
        "outbox",
        "users",
    ] {
        assert!(
            tables.iter().any(|name| name == expected),
            "缺表 {expected}"
        );
    }
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL ORDER BY name",
    )
    .fetch_all(db.pool())
    .await
    .expect("indexes");
    assert_eq!(
        indexes,
        vec![
            "idx_conv_sort",
            "idx_groups_fetched",
            "idx_msg_conv_seq",
            "idx_msg_local_ts",
            "idx_msg_status",
            "idx_users_fetched"
        ]
    );
    let applied: Vec<i64> = sqlx::query_scalar("SELECT applied_at FROM _wf_migrations")
        .fetch_all(db.pool())
        .await
        .expect("applied_at");
    assert!(applied.iter().all(|ts| *ts > 0), "applied_at 应为正毫秒");
    assert!(db.integrity_check().await.expect("integrity_check"));
}

/// 已有 v1 库 → 升级 v3 且生成 wf.db.bak.1（0600），数据保留、索引重建、迁移记录补齐。
#[tokio::test]
async fn v1_db_upgrades_with_backup_and_data_preserved() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open v3");
    for id in 1..=3u64 {
        MessageStore::insert(
            &db,
            &stored(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    downgrade_to_v1(&db).await;
    db.pool().close().await;

    let db2 = Db::open(&path).await.expect("v1 升级打开");
    assert_eq!(
        db2.schema_version().await.expect("version"),
        4,
        "v1 库应升级到 v4"
    );
    let backup = dir.path().join(format!("{DB_FILE_NAME}.bak.1"));
    assert!(backup.exists(), "v1→v3 升级前应生成 wf.db.bak.1");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&backup)
            .expect("backup metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "备份文件应 0600");
    }
    assert_eq!(
        MessageStore::count(&db2).await.expect("count"),
        3,
        "升级后数据应保留"
    );
    let page = MessageStore::page(&db2, ConvKey::new(0, "echo_bot", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![1, 2, 3], "升级后分页数据完整");
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL",
    )
    .fetch_all(db2.pool())
    .await
    .expect("indexes");
    assert_eq!(indexes.len(), 6, "0002/0003 索引应重建");
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _wf_migrations ORDER BY version")
            .fetch_all(db2.pool())
            .await
            .expect("versions");
    assert_eq!(versions, vec![1, 2, 3, 4], "迁移记录应补齐 v2/v3/v4");
}

/// 篡改已发布迁移脚本内容（以 checksum 篡改等价模拟）→ 再开库必须报错 Migration{version}。
#[tokio::test]
async fn tampered_migration_checksum_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    db.pool().close().await;
    let pristine = std::fs::read(&path).expect("read pristine");

    // 篡改 v1 记录 checksum（等价：已发布 0001 脚本内容被改 → 重算 checksum 与记录不一致）
    let db = Db::open(&path).await.expect("reopen");
    sqlx::query("UPDATE _wf_migrations SET checksum = ? WHERE version = ?")
        .bind("deadbeefdeadbeef")
        .bind(1i64)
        .execute(db.pool())
        .await
        .expect("tamper v1");
    db.pool().close().await;
    remove_wal_sidecars(&path);
    let err = open_expect_err(&path).await;
    assert_eq!(
        err,
        StoreError::Migration { version: 1 },
        "篡改 v1 后应报 Migration{{version:1}}"
    );

    // 还原后可正常打开（证明报错来自 checksum 校验而非文件损坏），再篡改 v2 记录
    std::fs::write(&path, &pristine).expect("restore pristine");
    remove_wal_sidecars(&path);
    let db = Db::open(&path).await.expect("reopen after restore");
    sqlx::query("UPDATE _wf_migrations SET checksum = ? WHERE version = ?")
        .bind("deadbeefdeadbeef")
        .bind(2i64)
        .execute(db.pool())
        .await
        .expect("tamper v2");
    db.pool().close().await;
    remove_wal_sidecars(&path);
    let err = open_expect_err(&path).await;
    assert_eq!(
        err,
        StoreError::Migration { version: 2 },
        "篡改 v2 后应报 Migration{{version:2}}"
    );
}

/// integrity_check 损坏文件（索引页头破坏，干净完成返回错误行）→ StoreError::Corrupt。
#[tokio::test]
async fn corrupt_index_page_reports_corrupt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    for id in 1..=3u64 {
        MessageStore::insert(
            &db,
            &stored(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
        .fetch_one(db.pool())
        .await
        .expect("page_size");
    let root: i64 = sqlx::query_scalar(
        "SELECT rootpage FROM sqlite_master WHERE type = 'index' AND name = 'idx_msg_local_ts'",
    )
    .fetch_one(db.pool())
    .await
    .expect("index rootpage");
    db.pool().close().await;
    remove_wal_sidecars(&path);
    // 破坏索引页头（cell 计数/内容区起点）→ integrity_check 返回错误行且干净完成 → Corrupt 分支
    corrupt_bytes(
        &path,
        (root as usize - 1) * page_size as usize + 4,
        40,
        0xFF,
    );
    let err = open_expect_err(&path).await;
    assert_eq!(
        err,
        StoreError::Corrupt,
        "integrity_check 失败应返回 StoreError::Corrupt"
    );
}

/// 数据页 b-tree 头破坏 → integrity_check 在 step 阶段抛 SQLITE_CORRUPT(11)。
/// 缺陷 D-2 已修（I2）：SQLITE_CORRUPT(11)/SQLITE_NOTADB(26) 归一为 StoreError::Corrupt，
/// 此处断言收紧为 Corrupt（spec §15.2）。
#[tokio::test]
async fn corrupt_data_page_open_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    for id in 1..=3u64 {
        MessageStore::insert(
            &db,
            &stored(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
        .fetch_one(db.pool())
        .await
        .expect("page_size");
    let root: i64 = sqlx::query_scalar(
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = 'messages'",
    )
    .fetch_one(db.pool())
    .await
    .expect("table rootpage");
    db.pool().close().await;
    remove_wal_sidecars(&path);
    corrupt_bytes(&path, (root as usize - 1) * page_size as usize, 512, 0x00);
    let err = open_expect_err(&path).await;
    assert_eq!(
        err,
        StoreError::Corrupt,
        "数据页损坏应归一为 StoreError::Corrupt"
    );
}

// ---------- 方向 3：read_head ----------

/// 恢复只前进不回退：库值 > 内存值取库值；内存值 > 库值保持内存值；恢复后推进落库。
#[tokio::test]
async fn read_head_restore_never_regresses_memory() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    db.set_read_head(42).await.expect("set_read_head");
    // 库值(42) > 内存值(10) → 取库值
    let s1 = session_with_head(10);
    s1.attach_store(Arc::clone(&db)).await.expect("attach");
    assert_eq!(s1.read_head(), 42, "库值大于内存值时应取库值");
    // 内存值(100) > 库值(42) → 保持内存值（恢复只前进不回退）
    let s2 = session_with_head(100);
    s2.attach_store(Arc::clone(&db)).await.expect("attach");
    assert_eq!(s2.read_head(), 100, "内存值大于库值时不得回退");
    // 恢复后推进并落库
    s2.advance_read_head(150);
    s2.persist_read_head().await.expect("persist");
    assert_eq!(
        db.read_head().await.expect("read_head"),
        150,
        "advance 后应落库"
    );
    // 回退推进：内存不回退、库值不回退
    s2.advance_read_head(120);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(s2.read_head(), 150, "回退推进不得改变内存游标");
    assert_eq!(
        db.read_head().await.expect("read_head"),
        150,
        "回退推进不得回写库值"
    );
}

/// advance 后 best-effort 落库（异步写回，有界轮询等待）。
#[tokio::test]
async fn advance_read_head_persists_best_effort() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let session = session_with_head(10);
    session.attach_store(Arc::clone(&db)).await.expect("attach");
    session.advance_read_head(77);
    let mut persisted = false;
    for _ in 0..200 {
        if db.read_head().await.expect("read_head") == 77 {
            persisted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(persisted, "advance 后应 best-effort 落库（2s 内）");
    // 回退推进不落库
    session.advance_read_head(50);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(session.read_head(), 77);
    assert_eq!(db.read_head().await.expect("read_head"), 77, "库值不得回退");
}

/// best-effort：DB 关闭后 advance/persist/attach 均不 panic 不阻断（persist/attach 返回 Err）。
#[tokio::test]
async fn read_head_best_effort_when_db_closed() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let session = session_with_head(5);
    session.attach_store(Arc::clone(&db)).await.expect("attach");
    db.pool().close().await;
    // 关闭后 persist 返回 Err 但不 panic
    assert!(
        session.persist_read_head().await.is_err(),
        "DB 关闭后 persist 应返回 Err"
    );
    // 关闭后 advance 不 panic（内部 best-effort 落库失败被吞掉），内存游标仍前进
    session.advance_read_head(20);
    assert_eq!(session.read_head(), 20, "内存游标仍应前进");
    // 关闭后重新 attach 返回 Err 不 panic
    assert!(
        session.attach_store(Arc::clone(&db)).await.is_err(),
        "DB 关闭后 attach 应返回 Err"
    );
    // 给后台 best-effort 任务执行机会；不 panic 即通过
    tokio::time::sleep(Duration::from_millis(100)).await;
}

// ---------- 方向 4：engine ----------

/// 重复 message_id 二次/三次投递 → 第二条起 Duplicate 且只发一次 MessageStored、只入 1 行。
#[tokio::test]
async fn engine_duplicate_second_delivery_single_message_stored() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = ImEngine::new(
        session_with_head(0),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    )
    .spawn(rx);

    tx.send(PushEvent::Message(pb_message(100, "SYNTH-user", "m1")))
        .expect("send");
    tx.send(PushEvent::Message(pb_message(100, "SYNTH-user", "m1-dup")))
        .expect("send");
    tx.send(PushEvent::Message(pb_message(100, "SYNTH-user", "m1-dup2")))
        .expect("send");

    match next_event(&mut handle).await {
        EngineEvent::MessageStored { seq, message } => {
            assert!(seq.is_some(), "首次投递应入库并带 seq");
            assert_eq!(message.message_id, 100);
        }
        other => panic!("首次投递应 MessageStored: {other:?}"),
    }
    match next_event(&mut handle).await {
        EngineEvent::Duplicate { message_id } => assert_eq!(message_id, 100),
        other => panic!("二次投递应 Duplicate: {other:?}"),
    }
    match next_event(&mut handle).await {
        EngineEvent::Duplicate { message_id } => assert_eq!(message_id, 100),
        other => panic!("三次投递仍应 Duplicate: {other:?}"),
    }
    assert_eq!(
        MessageStore::count(&db).await.expect("count"),
        1,
        "同 id 三次投递只应 1 行"
    );
    handle.shutdown().await;
}

/// message_id=0（MS 直投）→ 只发 MessageStored{seq:None} 事件不入库，重复直投不挤占 UNIQUE。
#[tokio::test]
async fn engine_direct_message_zero_event_only() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = ImEngine::new(
        session_with_head(0),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    )
    .spawn(rx);

    tx.send(PushEvent::Message(pb_message(0, "SYNTH-user", "direct-1")))
        .expect("send");
    tx.send(PushEvent::Message(pb_message(0, "SYNTH-user", "direct-2")))
        .expect("send");
    match next_event(&mut handle).await {
        EngineEvent::MessageStored { seq, message } => {
            assert_eq!(seq, None, "直投 seq 应为 None（未入库）");
            assert_eq!(message.message_id, 0);
        }
        other => panic!("直投应只发 MessageStored{{seq:None}}: {other:?}"),
    }
    match next_event(&mut handle).await {
        EngineEvent::MessageStored { seq, .. } => assert_eq!(seq, None, "第二条直投仍只发事件"),
        other => panic!("第二条直投应只发事件: {other:?}"),
    }
    assert_eq!(
        MessageStore::count(&db).await.expect("count"),
        0,
        "直投不得入库"
    );
    handle.shutdown().await;
}

/// StoreFailed 传播路径：存储不可用（连接池关闭）→ 上游收到 StoreFailed，不静默丢消息。
#[tokio::test]
async fn engine_store_failed_propagates() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = ImEngine::new(
        session_with_head(0),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    )
    .spawn(rx);

    db.pool().close().await; // 模拟存储故障
    tx.send(PushEvent::Message(pb_message(200, "other", "lost-1")))
        .expect("send");
    match next_event(&mut handle).await {
        EngineEvent::StoreFailed(err) => println!("D-4 观察：StoreFailed 错误 = {err:?}"),
        other => panic!("存储故障应传播 StoreFailed: {other:?}"),
    }
    tx.send(PushEvent::Message(pb_message(201, "other", "lost-2")))
        .expect("send");
    match next_event(&mut handle).await {
        EngineEvent::StoreFailed(_) => {}
        other => panic!("故障路径应稳定复现 StoreFailed: {other:?}"),
    }
    handle.shutdown().await;
}

/// shutdown 后任务退出：事件通道关闭、后续发送失败、二次 shutdown 不挂起不 panic。
#[tokio::test]
async fn engine_shutdown_task_exits_and_channel_closes() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let (tx, rx) = mpsc::unbounded_channel();
    let mut handle = ImEngine::new(
        session_with_head(0),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    )
    .spawn(rx);

    tx.send(PushEvent::State(ConnState::Connected))
        .expect("send");
    match next_event(&mut handle).await {
        EngineEvent::State(ConnState::Connected) => {}
        other => panic!("应转发 State 事件: {other:?}"),
    }
    // shutdown().await 返回即任务已退出（内部 await JoinHandle）
    handle.shutdown().await;
    assert!(
        handle.next_event().await.is_none(),
        "shutdown 后事件通道应关闭"
    );
    assert!(
        tx.send(PushEvent::State(ConnState::Connected)).is_err(),
        "shutdown 后发送应失败"
    );
    handle.shutdown().await; // 二次 shutdown 不挂起不 panic
}

// ---------- 方向 5：分页 ----------

/// page 的 DESC+LIMIT 反转升序语义：边界 seq、不足一页、before 越界、limit>行数、跨页无重无漏、会话隔离。
#[tokio::test]
async fn page_desc_limit_reversal_and_cross_page_no_gap() {
    let db = Db::open_in_memory().await.expect("open");
    for id in 1..=7u64 {
        MessageStore::insert(
            &db,
            &stored(Some(id), "echo_bot", id as i64, MsgStatus::Sent),
        )
        .await
        .expect("insert");
    }
    MessageStore::insert(&db, &stored(Some(101), "other", 1, MsgStatus::Sent))
        .await
        .expect("insert");
    let key = ConvKey::new(0, "echo_bot", 0);

    // 最新一页：DESC+LIMIT 取 seq 最大的 3 行，反转为升序 [5,6,7]
    let page = MessageStore::page(&db, key.clone(), None, 3)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![5, 6, 7], "最新一页应为最大 seq 的升序");
    // 边界 seq：before=5（上一页首行）→ 严格小于 → [2,3,4]，与上一页无重
    let page = MessageStore::page(&db, key.clone(), Some(5), 3)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![2, 3, 4]);
    // 不足一页：before=2 → [1]
    let page = MessageStore::page(&db, key.clone(), Some(2), 3)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![1]);
    // 耗尽：before=1 → 空
    let page = MessageStore::page(&db, key.clone(), Some(1), 3)
        .await
        .expect("page");
    assert!(page.is_empty(), "耗尽后应返回空页");
    // before 越过最大 seq → 仍是最新一页
    let page = MessageStore::page(&db, key.clone(), Some(999), 3)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![5, 6, 7]);
    // limit > 行数 → 全部行升序
    let page = MessageStore::page(&db, key.clone(), None, 100)
        .await
        .expect("page");
    assert_eq!(seqs_of(&page), vec![1, 2, 3, 4, 5, 6, 7]);
    // 跨页游走：无重无漏且整体升序
    let mut walked = Vec::new();
    let mut before: Option<i64> = None;
    loop {
        let page = MessageStore::page(&db, key.clone(), before, 3)
            .await
            .expect("page");
        if page.is_empty() {
            break;
        }
        before = page.first().and_then(|message| message.seq);
        walked.extend(seqs_of(&page));
    }
    assert_eq!(walked.len(), 7, "跨页游走应覆盖全部 7 行（无漏）");
    let unique: std::collections::HashSet<i64> = walked.iter().copied().collect();
    assert_eq!(unique.len(), 7, "跨页游走不得重复（无重）");
    let mut sorted = walked;
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        vec![1, 2, 3, 4, 5, 6, 7],
        "跨页游走应恰好覆盖 seq 1..=7"
    );
    // 会话隔离：other 会话只有自己那行
    let other = MessageStore::page(&db, ConvKey::new(0, "other", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(seqs_of(&other).len(), 1, "会话间不得串页");
}

// ---------- 方向 6：prune_before / delete_local ----------

/// prune_before 只删 status=1（Sent，已 ack）行：Sending/Failed/NULL 占位保留；边界 local_ts 严格小于。
/// 注：任务书括注「status=1（Sending）」与代码/计划 §7.1 T12 口径不符（status=1 是 Sent），按代码口径断言。
#[tokio::test]
async fn prune_before_only_sent_strict_boundary() {
    let db = Db::open_in_memory().await.expect("open");
    MessageStore::insert(&db, &stored(Some(1), "echo_bot", 100, MsgStatus::Sent))
        .await
        .expect("insert");
    MessageStore::insert(&db, &stored(Some(2), "echo_bot", 100, MsgStatus::Sending))
        .await
        .expect("insert");
    MessageStore::insert(&db, &stored(Some(3), "echo_bot", 100, MsgStatus::Failed))
        .await
        .expect("insert");
    MessageStore::insert(&db, &stored(Some(4), "echo_bot", 500, MsgStatus::Sent))
        .await
        .expect("insert");
    MessageStore::insert(&db, &stored(None, "echo_bot", 100, MsgStatus::Sending))
        .await
        .expect("insert");

    let deleted = MessageStore::prune_before(&db, 500).await.expect("prune");
    assert_eq!(deleted, 1, "只应删除 Sent@100 一行");
    assert_eq!(MessageStore::count(&db).await.expect("count"), 4);
    // 严格小于：local_ts == cutoff 的行不删
    assert_eq!(
        MessageStore::prune_before(&db, 500).await.expect("prune"),
        0,
        "边界 local_ts==cutoff 不删（严格 <）"
    );
    assert_eq!(MessageStore::prune_before(&db, 0).await.expect("prune"), 0);
    // 越过边界后 Sent@500 可删，Sending/Failed/NULL 占位仍保留
    assert_eq!(
        MessageStore::prune_before(&db, 501).await.expect("prune"),
        1
    );
    assert_eq!(MessageStore::count(&db).await.expect("count"), 3);
    let null_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id IS NULL")
            .fetch_one(db.pool())
            .await
            .expect("null count");
    assert_eq!(null_rows, 1, "NULL 占位行不得被保留期清理删除");
}

/// delete_local：只删目标行、不影响其他会话；不存在/重复删除 → NotFound。
#[tokio::test]
async fn delete_local_not_found_and_isolation() {
    let db = Db::open_in_memory().await.expect("open");
    let seq_a = MessageStore::insert(&db, &stored(Some(1), "conv_a", 1, MsgStatus::Sent))
        .await
        .expect("insert")
        .expect("seq");
    let seq_b = MessageStore::insert(&db, &stored(Some(2), "conv_b", 1, MsgStatus::Sent))
        .await
        .expect("insert")
        .expect("seq");
    MessageStore::delete_local(&db, seq_a)
        .await
        .expect("delete");
    assert_eq!(
        MessageStore::count(&db).await.expect("count"),
        1,
        "只删目标行"
    );
    let remaining = MessageStore::page(&db, ConvKey::new(0, "conv_b", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(remaining.len(), 1, "其他会话行不得被误删");
    assert_eq!(remaining[0].message_id, Some(2));
    assert_eq!(
        MessageStore::delete_local(&db, seq_a).await,
        Err(StoreError::NotFound),
        "重复删除应 NotFound"
    );
    assert_eq!(
        MessageStore::delete_local(&db, 999_999).await,
        Err(StoreError::NotFound),
        "不存在的 seq 应 NotFound"
    );
    let _ = seq_b;
}

// ---------- 方向 8：路径与权限 ----------

/// DB 文件 0600 / Db::open 创建的目录 0700（tempdir 场景）；备份文件 0600；重开权限保持。
#[tokio::test]
async fn file_and_dir_permissions_including_backup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("n1").join("n2").join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).expect("metadata").permissions().mode() & 0o777;
        assert_eq!(mode(&path), 0o600, "DB 文件应 0600");
        // Db::open 只对「直接父目录」（其 create_dir_all 的目标）设 0700
        assert_eq!(
            mode(&dir.path().join("n1").join("n2")),
            0o700,
            "直接父目录应 0700"
        );
        println!(
            "D-8 观察：更上层 n1 mode={:o}（产品只 chmod 直接父目录；生产数据目录为单级 wf-tauri-chat，行为合理）",
            mode(&dir.path().join("n1"))
        );
    }
    // v1 降级 → 重开触发备份 → 备份文件同样 0600，重开后权限保持
    downgrade_to_v1(&db).await;
    db.pool().close().await;
    let db2 = Db::open(&path).await.expect("reopen");
    assert_eq!(db2.schema_version().await.expect("version"), 4);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).expect("metadata").permissions().mode() & 0o777;
        let backup = dir
            .path()
            .join("n1")
            .join("n2")
            .join(format!("{DB_FILE_NAME}.bak.1"));
        assert!(backup.exists(), "升级前应生成备份");
        assert_eq!(mode(&backup), 0o600, "备份文件应 0600");
        assert_eq!(mode(&path), 0o600, "重开后 DB 文件权限保持 0600");
    }
}
