// WF-CUSTOM: M2-T11 DB 骨架/迁移/read_head 落库契约用例（无网络） [M2-T11]
use std::path::PathBuf;
use std::sync::Arc;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::db::{DB_FILE_NAME, Db, META_READ_HEAD};

/// T10 依赖 spike 冒烟：open_in_memory 跑通迁移。
#[tokio::test]
async fn open_in_memory_smoke() {
    let db = Db::open_in_memory().await.expect("open_in_memory");
    assert_eq!(db.schema_version().await.expect("schema_version"), 4);
    assert!(db.integrity_check().await.expect("integrity_check"));
    db.meta_set("smoke", "ok").await.expect("meta_set");
    assert_eq!(
        db.meta_get("smoke").await.expect("meta_get"),
        Some("ok".to_string())
    );
}

/// data_dir 优先级：WF_DATA_DIR > dirs::data_dir()/wf-tauri-chat。
#[test]
fn data_dir_priority() {
    let env = PathBuf::from("/tmp/wf-env");
    let base = PathBuf::from("/home/user/.local/share/wf-tauri-chat");
    assert_eq!(
        Db::data_dir_with(Some(env.clone()), Some(base.clone())),
        Some(env)
    );
    assert_eq!(Db::data_dir_with(None, Some(base.clone())), Some(base));
    assert_eq!(Db::data_dir_with(None, None), None);
}

/// 文件库：目录 0700 / 文件 0600 / WAL / integrity_check。
#[tokio::test]
async fn open_file_permissions_and_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("nested").join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open");
    assert_eq!(db.schema_version().await.expect("schema_version"), 4);
    assert!(db.integrity_check().await.expect("integrity_check"));
    let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(db.pool())
        .await
        .expect("journal_mode");
    assert_eq!(journal.to_lowercase(), "wal");
    println!(
        "migration gate: schema_version={} journal_mode={} integrity_check={}",
        db.schema_version().await.expect("schema_version"),
        journal,
        db.integrity_check().await.expect("integrity_check")
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file_mode = std::fs::metadata(&path)
            .expect("file metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(file_mode, 0o600);
        let parent = path.parent().expect("parent");
        let dir_mode = std::fs::metadata(parent)
            .expect("dir metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
    }
}

/// 迁移幂等：二次 open 不重复建表，schema_version 稳定。
#[tokio::test]
async fn migrate_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("first open");
    assert_eq!(db.schema_version().await.expect("schema_version"), 4);
    let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _wf_migrations")
        .fetch_one(db.pool())
        .await
        .expect("migration count");
    assert_eq!(applied, 4);
    println!("migrate first open: schema_version=4 applied={applied}");
    drop(db);
    let db = Db::open(&path).await.expect("second open");
    assert_eq!(db.schema_version().await.expect("schema_version"), 4);
    let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _wf_migrations")
        .fetch_one(db.pool())
        .await
        .expect("migration count");
    assert_eq!(applied, 4);
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .fetch_all(db.pool())
            .await
            .expect("tables");
    assert!(tables.iter().any(|name| name == "messages"));
    assert!(tables.iter().any(|name| name == "conversations"));
    assert!(tables.iter().any(|name| name == "meta"));
    assert!(tables.iter().any(|name| name == "users"));
    assert!(tables.iter().any(|name| name == "groups"));
    assert!(tables.iter().any(|name| name == "outbox"));
}

/// 迁移前备份：已有库版本 1 < 最新 2 时生成 wf.db.bak.1。
#[tokio::test]
async fn backup_before_migrate() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe("PRAGMA user_version = 1".to_string()))
        .execute(&pool)
        .await
        .expect("set user_version");
    pool.close().await;
    let db = Db::open(&path).await.expect("open");
    assert_eq!(db.schema_version().await.expect("schema_version"), 4);
    let backup = dir.path().join(format!("{DB_FILE_NAME}.bak.1"));
    assert!(backup.exists(), "迁移前应生成 wf.db.bak.1");
    println!(
        "backup gate: path={} exists={} schema_version={}",
        backup.display(),
        backup.exists(),
        db.schema_version().await.expect("schema_version")
    );
}

/// meta 读写与 read_head 落库。
#[tokio::test]
async fn meta_read_write() {
    let db = Db::open_in_memory().await.expect("open");
    assert_eq!(db.meta_get(META_READ_HEAD).await.expect("get"), None);
    db.meta_set(META_READ_HEAD, "42").await.expect("set");
    assert_eq!(
        db.meta_get(META_READ_HEAD).await.expect("get"),
        Some("42".to_string())
    );
    db.meta_set(META_READ_HEAD, "43").await.expect("upsert");
    assert_eq!(db.read_head().await.expect("read_head"), 43);
    db.set_read_head(44).await.expect("set_read_head");
    assert_eq!(db.read_head().await.expect("read_head"), 44);
}

/// read_head 启动恢复 + advance 后写回（M1 §4 欠账结清）。
#[tokio::test]
async fn read_head_restore_and_persist() {
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    db.set_read_head(42).await.expect("set_read_head");
    let client = MqttClient::new();
    let conn_ack = ConnAck {
        ack_flags: 0,
        code: 0,
        payload: Vec::new(),
    };
    let payload = ConnectAckPayload {
        msg_head: 10,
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
    let session = ImSession::new(client, "SYNTH-secret".to_string(), conn_ack, payload, login);
    assert_eq!(session.read_head(), 10);
    session
        .attach_store(Arc::clone(&db))
        .await
        .expect("attach_store");
    assert_eq!(session.read_head(), 42);
    session.advance_read_head(50);
    session.persist_read_head().await.expect("persist");
    assert_eq!(db.read_head().await.expect("read_head"), 50);
    session.advance_read_head(40);
    assert_eq!(session.read_head(), 50);
    session.persist_read_head().await.expect("persist");
    assert_eq!(db.read_head().await.expect("read_head"), 50);
}

/// v2 库升级到 v3：生成 wf.db.bak.2（0600）且含升级前数据；重复 migrate 幂等；integrity_check ok。
#[tokio::test]
async fn v2_db_upgrades_to_v3_with_backup() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    // 先建 v3 库，再降级为等价 v2（摘除 0003 资料表 + 删除 v3 迁移记录 + user_version=2）
    let db = Db::open(&path).await.expect("open v3");
    sqlx::query("INSERT INTO messages (message_id, conv_type, target, line, from_user, content_type, local_ts) \
                 VALUES (1, 0, 'echo_bot', 0, 'other', 0, 1000)")
        .execute(db.pool())
        .await
        .expect("insert pre-upgrade message");
    for table in ["users", "groups", "outbox"] {
        let sql = sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS \"{table}\""));
        sqlx::raw_sql(sql)
            .execute(db.pool())
            .await
            .expect("drop profile/outbox table");
    }
    sqlx::query("DELETE FROM _wf_migrations WHERE version IN (3, 4)")
        .execute(db.pool())
        .await
        .expect("delete v3/v4 records");
    sqlx::raw_sql(sqlx::AssertSqlSafe("PRAGMA user_version = 2".to_string()))
        .execute(db.pool())
        .await
        .expect("set user_version 2");
    db.pool().close().await;

    let db = Db::open(&path).await.expect("v2 -> v3 open");
    assert_eq!(
        db.schema_version().await.expect("version"),
        4,
        "v2 库应升级到 v4"
    );
    let backup = dir.path().join(format!("{DB_FILE_NAME}.bak.2"));
    assert!(backup.exists(), "v2→v3 升级前应生成 wf.db.bak.2");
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
    // 备份含升级前数据（用独立连接读取备份文件）
    let options = SqliteConnectOptions::new()
        .filename(&backup)
        .create_if_missing(false);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("backup connect");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(&pool)
        .await
        .expect("backup count");
    assert_eq!(count, 1, "备份应含升级前数据");
    pool.close().await;
    // 升级后数据保留、资料表重建、integrity_check ok
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(db.pool())
        .await
        .expect("count");
    assert_eq!(count, 1, "升级后数据应保留");
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(db.pool())
            .await
            .expect("tables");
    assert!(tables.iter().any(|name| name == "users"));
    assert!(tables.iter().any(|name| name == "groups"));
    assert!(db.integrity_check().await.expect("integrity_check"));
    // 重复 migrate 幂等：再开一次不重复建表、版本稳定、迁移记录 3 条
    drop(db);
    let db = Db::open(&path).await.expect("reopen");
    assert_eq!(db.schema_version().await.expect("version"), 4);
    let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _wf_migrations")
        .fetch_one(db.pool())
        .await
        .expect("migration count");
    assert_eq!(applied, 4, "迁移记录应恰 4 条");
    assert!(db.integrity_check().await.expect("integrity_check"));
}
