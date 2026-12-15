// WF-CUSTOM: M2-T16 发送队列状态机契约用例（prepare/ack/fail/MP 回灌/resend/pending） [M2-T16]
// 独立性：只调用公开 API 与 tests/common mock broker；不改 src/。
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;

use common::{BrokerConfig, MockBroker, test_connect_opts};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};
use wf_tauri_chat_lib::store::outbox::OutboxStore;

const SECRET: &str = "SYNTH-secret";
const SELF: &str = "SYNTH-user";

/// 合成 LoginResult（仅测试数据，不含真实凭据）。
fn login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: SELF.to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: secret.to_string(),
            db_secret: String::new(),
        },
    }
}

/// 建连并构造 ImSession（固定时钟，local_ts 可断言）。
async fn make_session(broker: &MockBroker, secret: &str) -> Arc<ImSession> {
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
        secret.to_string(),
        ack,
        payload,
        login(secret),
    ))
}

/// PUBACK 尾包 = [code 0x00][AES(data, secret)]。
fn puback_data(secret: &str, data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, secret, aes::current_hour()));
    extra
}

/// MS ack 响应体：BE64 messageId + BE64 timestamp。
fn ms_ack_data(message_id: u64, timestamp: i64) -> Vec<u8> {
    let mut data = Vec::with_capacity(16);
    data.extend_from_slice(&message_id.to_be_bytes());
    data.extend_from_slice(&timestamp.to_be_bytes());
    data
}

/// 发送占位（message_id=None、status=Sending）。
fn placeholder(text: &str) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: None,
        conv_type: 0,
        target: "echo_bot".to_string(),
        line: 0,
        from_user: SELF.to_string(),
        to_user: "echo_bot".to_string(),
        content_type: 0,
        searchable: text.to_string(),
        push_content: text.to_string(),
        raw_content: None,
        persist_flag: 3,
        server_ts: 0,
        local_ts: 1000,
        status: MsgStatus::Sending,
        error_code: None,
        is_from_self: true,
        gap_before: false,
    }
}

/// 读取单行状态/错误码/retry_count。
async fn row_state(db: &Db, seq: i64) -> (i32, Option<i64>, Option<String>, i64) {
    let status: i32 = sqlx::query_scalar("SELECT status FROM messages WHERE seq = ?")
        .bind(seq)
        .fetch_one(db.pool())
        .await
        .expect("status");
    let message_id: Option<i64> =
        sqlx::query_scalar("SELECT message_id FROM messages WHERE seq = ?")
            .bind(seq)
            .fetch_one(db.pool())
            .await
            .expect("message_id");
    let error_code: Option<String> =
        sqlx::query_scalar("SELECT error_code FROM messages WHERE seq = ?")
            .bind(seq)
            .fetch_one(db.pool())
            .await
            .expect("error_code");
    let retry: i64 =
        sqlx::query_scalar("SELECT COALESCE((SELECT retry_count FROM outbox WHERE seq = ?), 0)")
            .bind(seq)
            .fetch_one(db.pool())
            .await
            .expect("retry_count");
    (status, message_id, error_code, retry)
}

/// prepare 落 status=0 + message_id IS NULL；ack 回填 status=1；失败 status=2 + error_code；
/// pending 只返回 status∈{0,2}。
#[tokio::test]
async fn outbox_prepare_ack_fail_matrix() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    let (status, message_id, error_code, retry) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sending.as_i32(), "prepare 应落 status=0");
    assert_eq!(message_id, None, "prepare 的 message_id 应为 NULL");
    assert_eq!(error_code, None);
    assert_eq!(retry, 0);

    OutboxStore::attach_ack(&db, seq, 123, 456)
        .await
        .expect("attach_ack");
    let (status, message_id, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32(), "ack 后 status=1");
    assert_eq!(message_id, Some(123), "ack 应回填 message_id");
    assert_eq!(error_code, None);

    let failed_seq = OutboxStore::prepare(&db, &placeholder("fail"))
        .await
        .expect("prepare failed");
    OutboxStore::mark_failed(&db, failed_seq, "server:245")
        .await
        .expect("mark_failed");
    let (status, message_id, error_code, _) = row_state(&db, failed_seq).await;
    assert_eq!(status, MsgStatus::Failed.as_i32(), "失败后 status=2");
    assert_eq!(message_id, None, "失败占位仍无 message_id");
    assert_eq!(error_code.as_deref(), Some("server:245"));

    let pending = OutboxStore::pending(&db).await.expect("pending");
    assert_eq!(pending.len(), 1, "pending 只返回 status∈{{0,2}}");
    assert_eq!(pending[0].seq, failed_seq);
    assert_eq!(pending[0].status, MsgStatus::Failed);
}

/// MP 回灌同 id 不产生第二行（R3）：ack 先到/MP 先到两序都收敛为一行。
#[tokio::test]
async fn outbox_mp_replay_same_id_no_second_row() {
    let db = Db::open_in_memory().await.expect("open");

    // 序 1：占位先到 -> MP 回灌同 id -> ack 回填删除占位（一行）
    let seq = OutboxStore::prepare(&db, &placeholder("mp-first"))
        .await
        .expect("prepare");
    let mut mp = placeholder("mp-first");
    mp.message_id = Some(123);
    mp.status = MsgStatus::Sent;
    let mp_seq = MessageStore::insert(&db, &mp)
        .await
        .expect("insert")
        .expect("MP 应插入");
    assert_ne!(mp_seq, seq);
    OutboxStore::attach_ack(&db, seq, 123, 456)
        .await
        .expect("attach_ack");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id = 123")
        .fetch_one(db.pool())
        .await
        .expect("count");
    assert_eq!(count, 1, "同 id 应恰一行（占位被合并删除）");
    let placeholder_rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id IS NULL")
            .fetch_one(db.pool())
            .await
            .expect("null count");
    assert_eq!(placeholder_rows, 0, "占位行应被删除");

    // 序 2：ack 先到 -> MP 回灌同 id -> ON CONFLICT DO NOTHING（一行）
    let seq2 = OutboxStore::prepare(&db, &placeholder("ack-first"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq2, 124, 789)
        .await
        .expect("attach_ack");
    let mut mp2 = placeholder("ack-first");
    mp2.message_id = Some(124);
    mp2.status = MsgStatus::Sent;
    let inserted = MessageStore::insert(&db, &mp2).await.expect("insert");
    assert_eq!(inserted, None, "MP 回灌同 id 应返回 None（不产生第二行）");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE message_id = 124")
        .fetch_one(db.pool())
        .await
        .expect("count");
    assert_eq!(count, 1);
}

/// resend_message 取原 outbox 项重发且 retry_count+1；成功后 ack 回填、pending 清空。
#[tokio::test]
async fn outbox_resend_retry_count_and_ack() {
    let secret = SECRET;
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "MS".to_string(),
            puback_data(secret, &ms_ack_data(500, 600)),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = make_session(&broker, secret).await;
    let db = Db::open_in_memory().await.expect("open");

    let seq = OutboxStore::prepare(&db, &placeholder("resend-me"))
        .await
        .expect("prepare");
    OutboxStore::mark_failed(&db, seq, "timeout")
        .await
        .expect("mark_failed");
    let sent = session.resend_message(&db, seq).await.expect("resend");
    assert_eq!(sent.message_id, 500);
    assert_eq!(sent.server_timestamp, 600);
    let (status, message_id, error_code, retry) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32(), "resend 成功后 status=1");
    assert_eq!(message_id, Some(500));
    assert_eq!(error_code, None, "成功回填应清掉上次 error_code");
    assert_eq!(retry, 1, "resend 应 retry_count+1");
    assert!(OutboxStore::pending(&db).await.expect("pending").is_empty());

    // 已 Sent 的条目不可再 resend（NotFound）
    let again = session.resend_message(&db, seq).await;
    assert!(
        matches!(again, Err(ImError::Protocol(_))),
        "已 Sent 条目应拒绝 resend"
    );
}

/// send_text_with_store：成功 ack 回填；失败标记 status=2 + error_code，pending 保留。
#[tokio::test]
async fn outbox_send_text_with_store_success_and_failure() {
    let secret = SECRET;
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "MS".to_string(),
            puback_data(secret, &ms_ack_data(700, 800)),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = make_session(&broker, secret).await;
    let db = Db::open_in_memory().await.expect("open");

    let sent = session
        .send_text_with_store(&db, 0, "echo_bot", "stored-send", 0)
        .await
        .expect("send");
    assert_eq!(sent.message_id, 700);
    let pending = OutboxStore::pending(&db).await.expect("pending");
    assert!(pending.is_empty(), "成功发送后 pending 应为空");
    let seq: i64 = sqlx::query_scalar("SELECT seq FROM messages WHERE message_id = 700")
        .fetch_one(db.pool())
        .await
        .expect("seq");
    let (status, message_id, _, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32());
    assert_eq!(message_id, Some(700));

    // 失败路径：PUBACK 缺席 -> Timeout -> status=2 + error_code=timeout
    let failing = MockBroker::start(BrokerConfig {
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    let failing_session = make_session(&failing, secret).await;
    let err = failing_session
        .send_text_with_store(&db, 0, "echo_bot", "will-fail", 0)
        .await
        .expect_err("应超时失败");
    assert!(matches!(err, ImError::Timeout));
    let pending = OutboxStore::pending(&db).await.expect("pending");
    assert_eq!(pending.len(), 1, "失败条目应留在 pending");
    assert_eq!(pending[0].status, MsgStatus::Failed);
    assert_eq!(pending[0].error_code.as_deref(), Some("timeout"));
}

/// F-3 状态守卫矩阵：Sending/Failed 可标记失败；Sent 与不存在的 seq 一律拒绝（NotFound），
/// 拒绝路径不改 status/error_code。
#[tokio::test]
async fn outbox_mark_failed_status_guard_matrix() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("guard"))
        .await
        .expect("prepare");
    OutboxStore::mark_failed(&db, seq, "timeout")
        .await
        .expect("Sending 可标记失败");
    let (status, _, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Failed.as_i32());
    assert_eq!(error_code.as_deref(), Some("timeout"));

    OutboxStore::mark_failed(&db, seq, "server:245")
        .await
        .expect("Failed 可再次标记失败");
    let (status, _, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Failed.as_i32());
    assert_eq!(error_code.as_deref(), Some("server:245"));

    OutboxStore::attach_ack(&db, seq, 321, 1000)
        .await
        .expect("ack");
    let rejected = OutboxStore::mark_failed(&db, seq, "late-fail").await;
    assert!(
        matches!(rejected, Err(StoreError::NotFound)),
        "Sent 行应拒绝 mark_failed: {rejected:?}"
    );
    let (status, message_id, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32(), "Sent 行不得被覆盖");
    assert_eq!(message_id, Some(321));
    assert_eq!(error_code, None, "拒绝路径不得写 error_code");

    let missing = OutboxStore::mark_failed(&db, 999_999, "timeout").await;
    assert!(
        matches!(missing, Err(StoreError::NotFound)),
        "不存在的 seq 应拒绝: {missing:?}"
    );
}

/// F-4 条件 UPDATE 门禁：Sent 行 resend_take 拒绝且不推进 retry_count；
/// Failed 行取项成功并 retry_count+1（门禁与 upsert 顺序一致）。
#[tokio::test]
async fn outbox_resend_take_gate_rejects_sent_without_retry_bump() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("gate"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq, 400, 1000)
        .await
        .expect("ack");
    let rejected = OutboxStore::resend_take(&db, seq).await;
    assert!(
        matches!(rejected, Err(StoreError::NotFound)),
        "Sent 行应拒绝 resend_take: {rejected:?}"
    );
    let (status, message_id, _, retry) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32(), "拒绝路径不得改 status");
    assert_eq!(message_id, Some(400));
    assert_eq!(retry, 0, "拒绝路径不得推进 retry_count");

    let failed_seq = OutboxStore::prepare(&db, &placeholder("gate-failed"))
        .await
        .expect("prepare");
    OutboxStore::mark_failed(&db, failed_seq, "timeout")
        .await
        .expect("mark_failed");
    let entry = OutboxStore::resend_take(&db, failed_seq)
        .await
        .expect("Failed 可取项");
    assert_eq!(entry.status, MsgStatus::Sending);
    assert_eq!(entry.retry_count, 1, "取项应 retry_count+1");
}
