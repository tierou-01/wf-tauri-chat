// WF-CUSTOM: Batch F tester 独立验证补充用例（9 方向） [2026-12]
// 方向 1 T16 outbox 状态机边界（attach_ack 幂等/ack 后 mark_failed 表征/resend_take 拒绝/
//        error_code 清理/pending 排序/级联删除/retry_count 累加）
// 方向 2 R3 交错序（ack 先到/MP 先到/交错 3 序，同 message_id 全程恰 1 行）
// 方向 3 T17 L2 双通道（Normal 风暴不阻塞 Group 槽；MN type=1/MGS 路由正确）
// 方向 4 T17 S3 PublishTicket 契约（超时清理 pending/断开拒绝/QoS0/并发 packetId）
// 方向 5 FIND-1 时钟边界（FixedClock 整点边界与钳位/AES 24h 窗口边界/token 窗口/退避确定性）
// 方向 6 D-07（ingest_pulled 全失败/部分失败轮次 read_head 不动；gap 置位联动）
// 方向 7 迁移 v3→v4（数据保留/bak.3 含数据/checksum 不变/同版本重开幂等）
// 方向 8 headless/IPC 契约（退出码 5/本地子命令 exit 0/ingest 用法 6/命令非法参数/DTO 快照）
// 约束：全部进程内 mock/内存库，禁网络（headless 子进程仅访问本地文件与退出码）。
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use common::{BrokerConfig, MockBroker, test_connect_opts};
use futures::future::join_all;
use httpmock::prelude::*;
use serde_json::json;
use sqlx::Row;
use tokio::process::Command as TokCommand;
use tokio::time::timeout;
use wf_tauri_chat_lib::config::{Config, PLATFORM_LINUX};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::{LoginResult, login_pwd_at};
use wf_tauri_chat_lib::im::clock::{Clock, FixedClock};
use wf_tauri_chat_lib::im::engine::{EngineConfig, ImEngine};
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::push::PushDispatcher;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::ipc::commands::{list_messages, mark_read};
use wf_tauri_chat_lib::ipc::dto::{
    HistoryPageDto, ProfileCountDto, StoredMessageDto, UnreadDto, string_to_u64,
};
use wf_tauri_chat_lib::mqtt::client::{MqttClient, reconnect_base_secs, reconnect_delay};
use wf_tauri_chat_lib::mqtt::packet::{ConnAck, Packet};
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, NotifyMessage, PullMessageRequest,
    PullMessageResult,
};
use wf_tauri_chat_lib::store::conversation::ConversationStore;
use wf_tauri_chat_lib::store::cred::Cred;
use wf_tauri_chat_lib::store::db::{DB_FILE_NAME, Db, META_GAP_EVENTS, META_GAP_LAST};
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};
use wf_tauri_chat_lib::store::outbox::OutboxStore;
use wf_tauri_chat_lib::store::profile::{GroupProfile, ProfileStore, UserProfile};

const SECRET: &str = "SYNTH-secret";
const SELF: &str = "SYNTH-user";
/// 2018-01-01 00:00（东八区）Unix 秒（AES hour 零点，与 crypto::aes 一致）。
const HOUR_EPOCH_SECS: i64 = 1_514_736_000;
const HOUR_MS: i64 = 3_600_000;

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

/// PUBACK 尾包 = [code 0x00][AES(data, secret)]。
fn puback_data(secret: &str, data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, secret, aes::current_hour()));
    extra
}

/// 已建连裸 MqttClient（PublishTicket 契约用例直连，不经 ImSession）。
async fn raw_client(broker: &MockBroker) -> MqttClient {
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    client
}

/// 建连并构造 ImSession（push 分发用例）。
async fn make_session(broker: &MockBroker) -> Arc<ImSession> {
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
        login(SECRET),
    ))
}

/// engine 用无网络会话（ingest_pulled 不走网络，只推进游标/落库）。
fn engine_session() -> Arc<ImSession> {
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
    Arc::new(ImSession::new(
        client,
        SECRET.to_string(),
        conn_ack,
        payload,
        login(SECRET),
    ))
}

/// engine + 内存库（attach_store 接线，read_head 落库可断言）。
async fn engine_with_db() -> (Arc<ImSession>, Arc<Db>, ImEngine) {
    let db = Arc::new(Db::open_in_memory().await.expect("open_in_memory"));
    let session = engine_session();
    session
        .attach_store(Arc::clone(&db))
        .await
        .expect("attach_store");
    let engine = ImEngine::new(
        Arc::clone(&session),
        Arc::clone(&db),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    (session, db, engine)
}

/// pb Message（engine 入库用）。
fn pb_message(id: u64, target: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: 0,
            target: target.to_string(),
            line: 0,
        },
        from_user: "SYNTH-peer".to_string(),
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

/// PullMessageResult（current=head，避免续拉语义干扰断言）。
fn pull_result(messages: Vec<Message>, current: u64) -> PullMessageResult {
    PullMessageResult {
        messages,
        current,
        head: current,
    }
}

async fn count_messages(db: &Db) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(db.pool())
        .await
        .expect("count messages")
}

async fn count_outbox(db: &Db) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM outbox")
        .fetch_one(db.pool())
        .await
        .expect("count outbox")
}

/// 读取单行状态/message_id/error_code/retry_count。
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

fn notify(pull_type: i32) -> Vec<u8> {
    NotifyMessage {
        r#type: pull_type,
        head: 0,
        target: String::new(),
    }
    .encode()
}

/// 解码全部 MP 请求体的 type 序列。
fn mp_request_types(broker: &MockBroker, secret: &str) -> Vec<i32> {
    broker
        .received_frames()
        .iter()
        .filter_map(|packet| match packet {
            Packet::Publish(publish) if publish.topic == "MP" => {
                let plain = aes::decrypt(&publish.payload, secret, aes::current_hour(), true)?;
                let request = PullMessageRequest::decode(&plain).ok()?;
                Some(request.r#type)
            }
            _ => None,
        })
        .collect()
}

/// 轮询等待条件成立（默认 10ms 步进）。
async fn wait_until(pred: impl Fn() -> bool, limit: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        if pred() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// 方向 1：T16 outbox 状态机边界
// ---------------------------------------------------------------------------

/// attach_ack 重复调用幂等：行数不变、状态保持 Sent、message_id 不丢、pending 清空。
#[tokio::test]
async fn f1_attach_ack_twice_idempotent_single_row() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq, 500, 1000)
        .await
        .expect("ack1");
    OutboxStore::attach_ack(&db, seq, 500, 2000)
        .await
        .expect("ack2");
    assert_eq!(count_messages(&db).await, 1, "重复 ack 不得产生第二行");
    let (status, message_id, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32(), "重复 ack 后仍为 Sent");
    assert_eq!(message_id, Some(500), "message_id 不得被清掉");
    assert_eq!(error_code, None);
    assert!(
        OutboxStore::pending(&db).await.expect("pending").is_empty(),
        "Sent 条目不得出现在 pending"
    );
}

/// DEF-F-01 修复后断言（F-3 状态守卫）：ack 后 mark_failed 应拒绝（NotFound），
/// 已 Sent 行保持 Sent、error_code 不被写入、message_id 保留。
#[tokio::test]
async fn f1_def01_mark_failed_after_ack_overwrites_sent() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq, 600, 1000)
        .await
        .expect("ack");
    let rejected = OutboxStore::mark_failed(&db, seq, "timeout").await;
    assert!(
        matches!(rejected, Err(StoreError::NotFound)),
        "Sent 行应拒绝 mark_failed（与 resend_take 口径一致）: {rejected:?}"
    );
    let (status, message_id, error_code, _) = row_state(&db, seq).await;
    assert_eq!(
        status,
        MsgStatus::Sent.as_i32(),
        "DEF-F-01 修复：已 Sent 消息不得被覆盖为 Failed"
    );
    assert_eq!(error_code, None, "拒绝路径不得写 error_code");
    assert_eq!(message_id, Some(600), "拒绝路径不得动 message_id");
}

/// resend_take 对 status=1（Sent）与不存在的 seq 一律拒绝（NotFound）。
#[tokio::test]
async fn f1_resend_take_rejects_sent_and_missing() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq, 700, 1000)
        .await
        .expect("ack");
    let sent = OutboxStore::resend_take(&db, seq).await;
    assert!(
        matches!(sent, Err(StoreError::NotFound)),
        "Sent 条目应拒绝 resend_take: {sent:?}"
    );
    let missing = OutboxStore::resend_take(&db, 999_999).await;
    assert!(
        matches!(missing, Err(StoreError::NotFound)),
        "不存在的 seq 应拒绝: {missing:?}"
    );
}

/// mark_failed 后 attach_ack：成功回填清 error_code（resend 成功路径状态收敛）。
#[tokio::test]
async fn f1_mark_failed_then_attach_ack_clears_error_code() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    OutboxStore::mark_failed(&db, seq, "server:245")
        .await
        .expect("mark_failed");
    let (status, _, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Failed.as_i32());
    assert_eq!(error_code.as_deref(), Some("server:245"));
    OutboxStore::attach_ack(&db, seq, 800, 2000)
        .await
        .expect("ack");
    let (status, message_id, error_code, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32());
    assert_eq!(message_id, Some(800));
    assert_eq!(error_code, None, "成功回填应清掉上次失败的 error_code");
    assert!(OutboxStore::pending(&db).await.expect("pending").is_empty());
}

/// S3：attach_ack 单事务原子——不存在的 seq 返回 NotFound（存在性校验与回填同事务）。
#[tokio::test]
async fn f1_attach_ack_missing_seq_not_found() {
    let db = Db::open_in_memory().await.expect("open");
    let result = OutboxStore::attach_ack(&db, 999_999, 1, 1000).await;
    assert!(
        matches!(result, Err(StoreError::NotFound)),
        "不存在的 seq attach_ack 应 NotFound: {result:?}"
    );
    assert_eq!(count_messages(&db).await, 0, "不得凭空创建行");
}

/// pending 排序稳定性：只含 status∈{0,2}、按 seq 升序、多次调用结果一致。
#[tokio::test]
async fn f1_pending_sorted_by_seq_stable() {
    let db = Db::open_in_memory().await.expect("open");
    let s1 = OutboxStore::prepare(&db, &placeholder("m1"))
        .await
        .expect("prepare");
    let s2 = OutboxStore::prepare(&db, &placeholder("m2"))
        .await
        .expect("prepare");
    let s3 = OutboxStore::prepare(&db, &placeholder("m3"))
        .await
        .expect("prepare");
    assert!(s1 < s2 && s2 < s3, "prepare 应按 seq 递增");
    OutboxStore::mark_failed(&db, s2, "timeout")
        .await
        .expect("mark_failed");
    OutboxStore::attach_ack(&db, s3, 900, 1000)
        .await
        .expect("ack");
    let first = OutboxStore::pending(&db).await.expect("pending");
    let second = OutboxStore::pending(&db).await.expect("pending");
    let seqs: Vec<i64> = first.iter().map(|entry| entry.seq).collect();
    assert_eq!(
        seqs,
        vec![s1, s2],
        "pending 应只含 Sending/Failed 且按 seq 升序"
    );
    assert_eq!(first, second, "pending 排序应稳定");
    assert!(first.iter().all(|entry| entry.retry_count == 0));
}

/// outbox 行随 messages 删除级联（ON DELETE CASCADE + foreign_keys=ON）。
#[tokio::test]
async fn f1_outbox_row_cascades_on_message_delete() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    assert_eq!(count_outbox(&db).await, 1, "prepare 应建 outbox 行");
    MessageStore::delete_local(&db, seq)
        .await
        .expect("delete_local");
    assert_eq!(count_messages(&db).await, 0);
    assert_eq!(
        count_outbox(&db).await,
        0,
        "messages 行删除应级联删除 outbox 行"
    );
}

/// retry_count 累加：resend_take 三次 → 1/2/3；ack 后保留累计值；Sent 后不可再取。
#[tokio::test]
async fn f1_retry_count_accumulates() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    for expected in [1u32, 2, 3] {
        let entry = OutboxStore::resend_take(&db, seq)
            .await
            .expect("resend_take");
        assert_eq!(
            entry.retry_count, expected,
            "第 {expected} 次 resend 后 retry_count"
        );
        assert_eq!(
            entry.status,
            MsgStatus::Sending,
            "resend_take 应置回 Sending"
        );
    }
    OutboxStore::attach_ack(&db, seq, 950, 3000)
        .await
        .expect("ack");
    let (_, _, _, retry) = row_state(&db, seq).await;
    assert_eq!(retry, 3, "ack 后 retry_count 保留累计值");
    assert!(
        OutboxStore::resend_take(&db, seq).await.is_err(),
        "Sent 后不可再取"
    );
}

// ---------------------------------------------------------------------------
// 方向 2：R3 ack/MP 三序交错（同 message_id 全程恰 1 行）
// ---------------------------------------------------------------------------

/// 序 A（ack 先到）：prepare → attach_ack → MP 回灌同 id → 恰 1 行。
#[tokio::test]
async fn f2_r3_ack_first_single_row() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    OutboxStore::attach_ack(&db, seq, 500, 1000)
        .await
        .expect("ack");
    let mut mp = placeholder("hello");
    mp.message_id = Some(500);
    mp.status = MsgStatus::Sent;
    let replay = MessageStore::insert(&db, &mp).await.expect("insert");
    assert_eq!(replay, None, "MP 回灌同 id 应命中 UNIQUE 返回 None");
    assert_eq!(count_messages(&db).await, 1, "ack 先到序全程恰 1 行");
    let (status, message_id, _, _) = row_state(&db, seq).await;
    assert_eq!(status, MsgStatus::Sent.as_i32());
    assert_eq!(message_id, Some(500));
    assert!(OutboxStore::pending(&db).await.expect("pending").is_empty());
}

/// 序 B（MP 先到）：prepare → MP 入库新行 → attach_ack 删占位行 → 恰 1 行。
#[tokio::test]
async fn f2_r3_mp_first_single_row() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    let mut mp = placeholder("hello");
    mp.message_id = Some(501);
    mp.status = MsgStatus::Sent;
    let seq2 = MessageStore::insert(&db, &mp)
        .await
        .expect("insert")
        .expect("MP 先到应产生新行");
    assert_ne!(seq, seq2);
    OutboxStore::attach_ack(&db, seq, 501, 1001)
        .await
        .expect("ack");
    assert_eq!(
        count_messages(&db).await,
        1,
        "MP 先到序全程恰 1 行（占位行被合并删除）"
    );
    assert_eq!(count_outbox(&db).await, 0, "占位行级联删除后 outbox 应为空");
    let (status, message_id, _, _) = row_state(&db, seq2).await;
    assert_eq!(status, MsgStatus::Sent.as_i32());
    assert_eq!(message_id, Some(501));
    assert!(OutboxStore::pending(&db).await.expect("pending").is_empty());
}

/// 序 C（交错）：prepare → MP 入库 → attach_ack(占位) → attach_ack(权威行) → 恰 1 行。
#[tokio::test]
async fn f2_r3_interleaved_single_row() {
    let db = Db::open_in_memory().await.expect("open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    let mut mp = placeholder("hello");
    mp.message_id = Some(502);
    mp.status = MsgStatus::Sent;
    let seq2 = MessageStore::insert(&db, &mp)
        .await
        .expect("insert")
        .expect("MP 行");
    OutboxStore::attach_ack(&db, seq, 502, 1002)
        .await
        .expect("ack 占位行");
    OutboxStore::attach_ack(&db, seq2, 502, 1002)
        .await
        .expect("ack 权威行");
    assert_eq!(count_messages(&db).await, 1, "交错序全程恰 1 行");
    let (status, message_id, _, _) = row_state(&db, seq2).await;
    assert_eq!(status, MsgStatus::Sent.as_i32());
    assert_eq!(message_id, Some(502));
    assert!(OutboxStore::pending(&db).await.expect("pending").is_empty());
}

// ---------------------------------------------------------------------------
// 方向 3：T17 L2 双通道（风暴不互阻塞 + 路由正确）
// ---------------------------------------------------------------------------

/// Normal 槽风暴（puback 延迟 250ms + 连发 MN(type=0)）期间注入 MN(type=2)：
/// Group 槽仍及时发出自己的 MP，两槽 type 互不串扰、单次 notify 合并 ≤2 次 MP。
#[tokio::test]
async fn f3_group_slot_not_blocked_by_normal_storm() {
    let secret = SECRET;
    let response = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_delay_ms: 250,
        puback_extra_by_topic: [("MP".to_string(), puback_data(secret, &response))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = make_session(&broker).await;
    let events = session.take_events().await;
    let (dispatcher, _rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    // 第一发 MN(type=0)，等首次 MP 在途（broker 已收到请求、PUBACK 延迟 250ms）
    broker.publish("MN", &notify(0));
    assert!(
        wait_until(
            || mp_request_types(&broker, secret).contains(&0),
            Duration::from_secs(2),
        )
        .await,
        "首次 MN 应触发 MP"
    );
    // 拉取在途窗口内注入风暴：2 连发 MN(type=0) + MN(type=2)
    broker.publish("MN", &notify(0));
    broker.publish("MN", &notify(0));
    broker.publish("MN", &notify(2));

    let saw_group = wait_until(
        || mp_request_types(&broker, secret).contains(&2),
        Duration::from_secs(3),
    )
    .await;
    assert!(
        saw_group,
        "Normal 拉取在途期间 Group 槽应及时发出自己的 MP（不互阻塞）"
    );
    // 在途 notify 应驱动 Normal 槽续拉（≥2 轮 MP）
    let saw_second_normal = wait_until(
        || {
            mp_request_types(&broker, secret)
                .iter()
                .filter(|t| **t == 0)
                .count()
                >= 2
        },
        Duration::from_secs(3),
    )
    .await;
    assert!(
        saw_second_normal,
        "在途 notify 应驱动 Normal 槽续拉（≥2 轮 MP）"
    );
    let types = mp_request_types(&broker, secret);
    let group = types.iter().filter(|t| **t == 2).count();
    assert!(
        (1..=2).contains(&group),
        "单次 Group notify 应合并为 ≤2 次 MP（实际 {group}）"
    );
    assert!(
        types.iter().all(|t| *t == 0 || *t == 2),
        "MP type 不得串扰: {types:?}"
    );
    handle.abort();
}

/// MN(type=1 ChatRoom) 落 Normal 槽（MP type=1），MGS 落 Group 槽（MP type=2），
/// 槽默认类型不被无关请求覆盖。
#[tokio::test]
async fn f3_chatroom_and_mgs_route_to_correct_slots() {
    let secret = SECRET;
    let response = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), puback_data(secret, &response))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = make_session(&broker).await;
    let events = session.take_events().await;
    let (dispatcher, _rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("MN", &notify(1));
    let saw_chatroom = wait_until(
        || mp_request_types(&broker, secret).contains(&1),
        Duration::from_secs(2),
    )
    .await;
    assert!(
        saw_chatroom,
        "MN(type=1) 应触发 MP type=1（Normal 槽承载 ChatRoom）"
    );

    broker.publish("MGS", &notify(2));
    let saw_group = wait_until(
        || mp_request_types(&broker, secret).contains(&2),
        Duration::from_secs(2),
    )
    .await;
    assert!(saw_group, "MGS 应触发 MP type=2（Group 槽）");

    let types = mp_request_types(&broker, secret);
    assert!(
        types.contains(&1) && types.contains(&2),
        "两类请求都应出现: {types:?}"
    );
    assert!(
        !types.contains(&0),
        "本用例不应出现 type=0（槽类型不被默认值覆盖）: {types:?}"
    );
    handle.abort();
}

/// F-03：Normal 槽同批 MN(type=0)+MN(type=1) -> 两类各拉一次、互不覆盖（pending 位图）。
#[tokio::test]
async fn f3_normal_slot_bitmap_type0_and_type1_both_pulled() {
    let secret = SECRET;
    let response = PullMessageResult {
        messages: Vec::new(),
        current: 0,
        head: 0,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("MP".to_string(), puback_data(secret, &response))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = make_session(&broker).await;
    let events = session.take_events().await;
    let (dispatcher, _rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    // 同批注入 type=0 + type=1（未等首个 MP，确保位图共存）
    broker.publish("MN", &notify(0));
    broker.publish("MN", &notify(1));

    let both = wait_until(
        || {
            let types = mp_request_types(&broker, secret);
            types.contains(&0) && types.contains(&1)
        },
        Duration::from_secs(3),
    )
    .await;
    assert!(
        both,
        "同批 type=0+type=1 应两类各拉一次: {:?}",
        mp_request_types(&broker, secret)
    );
    let types = mp_request_types(&broker, secret);
    let normal = types.iter().filter(|kind| **kind == 0).count();
    let chatroom = types.iter().filter(|kind| **kind == 1).count();
    assert!(
        (1..=2).contains(&normal),
        "Normal 应拉 1..=2 次（实际 {normal}）"
    );
    assert!(
        (1..=2).contains(&chatroom),
        "ChatRoom 应拉 1..=2 次（实际 {chatroom}）"
    );
    assert!(
        types.iter().all(|kind| *kind == 0 || *kind == 1),
        "MP type 不得串扰: {types:?}"
    );
    handle.abort();
}

/// F-05：restore_read_head 仅允许在未启动分发器时调用（启动期恢复游标）。
#[tokio::test]
async fn f5_restore_read_head_allowed_before_dispatcher() {
    let session = engine_session();
    session.restore_read_head(42);
    assert_eq!(session.read_head(), 42, "启动期恢复游标应生效");
    session.restore_read_head(0);
    assert_eq!(session.read_head(), 42, "stored=0 为 no-op，游标保持");
}

/// F-05：分发器运行期调用 restore_read_head 应被 debug_assert 拦截（debug 构建）。
#[cfg(debug_assertions)]
#[tokio::test]
async fn f5_restore_read_head_rejected_while_dispatcher_running() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = make_session(&broker).await;
    let events = session.take_events().await;
    let (_dispatcher, _rx) = PushDispatcher::new(session.clone(), events);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        session.restore_read_head(7);
    }));
    assert!(
        result.is_err(),
        "分发器运行期 restore_read_head 应被 debug_assert 拦截（F-05）"
    );
}

// ---------------------------------------------------------------------------
// 方向 4：T17 S3 PublishTicket 契约
// ---------------------------------------------------------------------------

/// PUBACK 超时：ticket.wait() 返回 Timeout 并清理 Pending 表项（不泄漏）。
#[tokio::test]
async fn f4_ticket_wait_timeout_cleans_pending() {
    let broker = MockBroker::start(BrokerConfig {
        respond_puback: false,
        ..BrokerConfig::default()
    })
    .await;
    let client = raw_client(&broker).await;
    let ticket = client
        .publish_begin("T", b"SYNTH", 1)
        .await
        .expect("publish_begin");
    let result = ticket.wait().await;
    assert!(
        matches!(result, Err(ImError::Timeout)),
        "无 PUBACK 应超时: {result:?}"
    );
    assert_eq!(client.pending_count(), 0, "超时后 Pending 表项应清理");
}

/// 断开后 publish_begin 拒绝（Transport），不产生 Pending。
#[tokio::test]
async fn f4_publish_begin_after_disconnect_rejected() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = raw_client(&broker).await;
    client.disconnect().await;
    let result = client.publish_begin("T", b"SYNTH", 1).await;
    let rejected = matches!(result, Err(ImError::Transport(_)));
    assert!(rejected, "断开后应拒绝（Transport）");
    assert_eq!(client.pending_count(), 0);
}

/// QoS0 ticket：无 Pending、wait() 立即返回空体。
#[tokio::test]
async fn f4_qos0_ticket_immediate_empty() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let client = raw_client(&broker).await;
    let ticket = client
        .publish_begin("T", b"SYNTH", 0)
        .await
        .expect("publish_begin");
    let data = timeout(Duration::from_secs(2), ticket.wait())
        .await
        .expect("QoS0 wait 不应挂起")
        .expect("QoS0 应成功");
    assert!(data.is_empty(), "QoS0 wait 应返回空体");
    assert_eq!(client.pending_count(), 0);
}

/// 并发 3 路 publish_begin（QoS1）：packetId 不互相覆盖、全部收到各自 PUBACK、Pending 清零。
#[tokio::test]
async fn f4_concurrent_publish_begin_all_ack_no_leak() {
    let secret = SECRET;
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("T".to_string(), puback_data(secret, b"SYNTH-resp"))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let client = Arc::new(raw_client(&broker).await);
    let mut joins = Vec::new();
    for i in 0..3 {
        let client = Arc::clone(&client);
        joins.push(tokio::spawn(async move {
            let payload = format!("SYNTH-{i}").into_bytes();
            let ticket = client
                .publish_begin("T", &payload, 1)
                .await
                .expect("publish_begin");
            ticket.wait().await
        }));
    }
    let results = timeout(Duration::from_secs(5), join_all(joins))
        .await
        .expect("并发 publish 应无死锁");
    let expected = puback_data(secret, b"SYNTH-resp");
    for result in &results {
        let data = result
            .as_ref()
            .expect("join 应成功")
            .as_ref()
            .expect("PUBACK 应成功");
        assert_eq!(&data[..], &expected[..], "各请求应收到各自 PUBACK 尾包");
    }
    assert_eq!(client.pending_count(), 0, "Pending 不得泄漏");
}

// ---------------------------------------------------------------------------
// 方向 5：FIND-1 时钟边界
// ---------------------------------------------------------------------------

/// FixedClock hour 边界：整点进位、整点前 1ms 属上一小时、非正毫秒钳到 0（now_ms 不钳位）。
#[test]
fn f5_fixed_clock_hour_boundaries_and_clamp() {
    let base = HOUR_EPOCH_SECS * 1000;
    assert_eq!(FixedClock::new(base).now_hour(), 0, "epoch 零点应为 hour 0");
    assert_eq!(
        FixedClock::new(base + 5 * HOUR_MS).now_hour(),
        5,
        "整点应进位到下一 hour"
    );
    assert_eq!(
        FixedClock::new(base + 5 * HOUR_MS - 1).now_hour(),
        4,
        "整点前 1ms 属上一 hour"
    );
    assert_eq!(FixedClock::new(0).now_hour(), 0, "0 毫秒钳到 hour 0");
    assert_eq!(
        FixedClock::new(-1).now_hour(),
        0,
        "负毫秒钳到 hour 0（文档化行为）"
    );
    assert_eq!(FixedClock::new(-1).now_ms(), -1, "now_ms 保留原值不钳位");
}

/// AES hour 24h 窗口边界：|Δ|=24 放行、|Δ|=25 拒绝（过去/未来两个方向对称）。
#[test]
fn f5_aes_hour_window_boundary_24h() {
    let secret = "SYNTH-secret";
    let cipher = aes::encrypt(b"SYNTH-payload", secret, 100);
    assert_eq!(
        aes::decrypt(&cipher, secret, 100, true).as_deref(),
        Some(b"SYNTH-payload".as_slice()),
        "同 hour 解密应成功"
    );
    assert_eq!(
        aes::decrypt(&cipher, secret, 124, true).as_deref(),
        Some(b"SYNTH-payload".as_slice()),
        "|Δ|=24（未来方向）应放行"
    );
    assert_eq!(
        aes::decrypt(&cipher, secret, 76, true).as_deref(),
        Some(b"SYNTH-payload".as_slice()),
        "|Δ|=24（过去方向）应放行"
    );
    assert!(
        aes::decrypt(&cipher, secret, 125, true).is_none(),
        "|Δ|=25 应拒绝"
    );
    assert!(
        aes::decrypt(&cipher, secret, 75, true).is_none(),
        "|Δ|=25（过去方向）应拒绝"
    );
    assert!(
        aes::decrypt(&cipher, secret, 100, false).is_some(),
        "check_time=false 不校验窗口"
    );
}

/// login token 24h 窗口边界（注入 hour）：token hour=now-24 放行、now-25 拒绝、
/// now+1（时钟相对 token 回拨 1h）放行。
#[tokio::test]
async fn f5_login_token_window_boundary() {
    let now_hour = 100u32;
    for (token_hour, expect_ok) in [
        (now_hour - 24, true),
        (now_hour - 25, false),
        (now_hour + 1, true),
    ] {
        let server = MockServer::start();
        let plain = "SYNTH-strToken|SYNTH-secret|SYNTH-db";
        let token = STANDARD.encode(aes::encrypt(plain.as_bytes(), "", token_hour));
        let mock = server.mock(|when, then| {
            when.method(POST).path("/login_pwd");
            then.status(200).json_body(json!({
                "code": 0,
                "message": "success",
                "result": {
                    "userId": "SYNTH-user",
                    "token": token,
                    "userName": "SYNTH-name",
                    "portrait": "",
                    "register": false
                }
            }));
        });
        let cfg = Config {
            app_server: server.base_url(),
            im_host: "im.local".to_string(),
            im_port: 1883,
            platform: PLATFORM_LINUX,
            client_id_prefix: "wftauri".to_string(),
            aes_key_len: 16,
        };
        let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
        let result = login_pwd_at(&cfg, &cred, now_hour).await;
        assert_eq!(
            result.is_ok(),
            expect_ok,
            "token_hour={token_hour} 应 {}",
            if expect_ok { "放行" } else { "拒绝" }
        );
        mock.assert();
    }
}

/// 重连退避确定性：基数表 [1,2,4,8,16,30] 封顶、单调不减；实际延迟落在基数 ±20% 内。
#[test]
fn f5_reconnect_backoff_bounds_deterministic() {
    let table = [1u64, 2, 4, 8, 16, 30];
    for (attempt, expected) in table.iter().enumerate() {
        assert_eq!(reconnect_base_secs(attempt as u32), *expected);
    }
    for attempt in 6..=20u32 {
        assert_eq!(reconnect_base_secs(attempt), 30, "超出表长按最后一档封顶");
    }
    let bases: Vec<u64> = (0..=10u32).map(reconnect_base_secs).collect();
    assert!(
        bases.windows(2).all(|pair| pair[0] <= pair[1]),
        "退避基数应单调不减: {bases:?}"
    );
    for attempt in 0..=7u32 {
        let base = reconnect_base_secs(attempt) as f64;
        for _ in 0..50 {
            let secs = reconnect_delay(attempt).as_secs_f64();
            assert!(
                secs >= base * 0.8 - 0.01 && secs <= base * 1.2 + 0.01,
                "attempt={attempt} 延迟 {secs}s 应在基数 ±20% 内"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// 方向 6：D-07 ingest_pulled 失败轮次与 gap 联动
// ---------------------------------------------------------------------------

/// 全失败轮次（连接池关闭 → 全部入库失败）：返回 Err、read_head 不推进。
#[tokio::test]
async fn f6_ingest_pulled_all_failure_keeps_read_head() {
    let (session, db, engine) = engine_with_db().await;
    db.pool().close().await;
    let result = engine
        .ingest_pulled(pull_result(vec![pb_message(1, "echo_bot", "hi")], 5))
        .await;
    assert!(result.is_err(), "入库全失败应返回 Err: {result:?}");
    assert_eq!(session.read_head(), 0, "失败轮次 read_head 不得推进");
}

/// 部分失败轮次（conversations 表缺失：消息入库成功但会话更新失败）：
/// 整轮返回 Err、read_head 内存与库值均不推进；已入库行保留（重拉由 UNIQUE 幂等兜底）。
#[tokio::test]
async fn f6_ingest_pulled_partial_failure_round_no_head_advance() {
    let (session, db, engine) = engine_with_db().await;
    sqlx::raw_sql("DROP TABLE conversations")
        .execute(db.pool())
        .await
        .expect("drop conversations");
    let messages = vec![pb_message(11, "a", "m1"), pb_message(12, "b", "m2")];
    let result = engine.ingest_pulled(pull_result(messages, 12)).await;
    assert!(
        result.is_err(),
        "批次内任一 StoreFailed 应使整轮失败: {result:?}"
    );
    assert_eq!(session.read_head(), 0, "部分失败轮次 read_head 不得推进");
    assert_eq!(
        db.read_head().await.expect("read_head"),
        0,
        "库值游标不得推进"
    );
    let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
        .fetch_one(db.pool())
        .await
        .expect("count");
    assert_eq!(stored, 2, "消息本体已入库（重拉幂等由 UNIQUE 兜底）");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta"),
        None,
        "失败轮次不产生 gap 计数"
    );
}

/// gap 置位联动：断层注入 → gap_events/gap_last 置位 + gap_before 落库 + 游标推进；
/// 连续轮次不置位；重复旧 id 不置位且游标不回退。
#[tokio::test]
async fn f6_ingest_pulled_gap_meta_lifecycle() {
    let (session, db, engine) = engine_with_db().await;
    // 首轮：会话首条（本地无 last_message_id → 不置 gap）
    let stored = engine
        .ingest_pulled(pull_result(vec![pb_message(100, "echo_bot", "m100")], 100))
        .await
        .expect("首轮");
    assert_eq!(stored, 1);
    // 断层：100 → 105（≠101）→ 置位
    let stored = engine
        .ingest_pulled(pull_result(vec![pb_message(105, "echo_bot", "m105")], 105))
        .await
        .expect("断层轮");
    assert_eq!(stored, 1);
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1"),
        "断层应置位 gap_events"
    );
    assert_eq!(
        db.meta_get(META_GAP_LAST).await.expect("meta").as_deref(),
        Some("0-echo_bot-0|105"),
        "gap_last 应记录 conv|message_id"
    );
    let gap_flag: i64 =
        sqlx::query_scalar("SELECT gap_before FROM messages WHERE message_id = 105")
            .fetch_one(db.pool())
            .await
            .expect("gap_before");
    assert_eq!(gap_flag, 1, "断层消息应落 gap_before=1");
    assert_eq!(session.read_head(), 105, "成功轮次 read_head 推进");
    assert_eq!(
        db.read_head().await.expect("db head"),
        105,
        "库值游标同步推进"
    );
    // 连续：105 → 106 → 不新增 gap
    engine
        .ingest_pulled(pull_result(vec![pb_message(106, "echo_bot", "m106")], 106))
        .await
        .expect("连续轮");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1"),
        "连续轮次不置位"
    );
    let gap_flag: i64 =
        sqlx::query_scalar("SELECT gap_before FROM messages WHERE message_id = 106")
            .fetch_one(db.pool())
            .await
            .expect("gap_before");
    assert_eq!(gap_flag, 0, "连续消息 gap_before=0");
    // 重复：旧 id 重灌 → 不置位、游标不回退
    engine
        .ingest_pulled(pull_result(vec![pb_message(105, "echo_bot", "m105")], 105))
        .await
        .expect("重复轮");
    assert_eq!(
        db.meta_get(META_GAP_EVENTS).await.expect("meta").as_deref(),
        Some("1"),
        "重复旧 id 不置位"
    );
    assert_eq!(session.read_head(), 106, "旧 current 不得回退游标");
}

// ---------------------------------------------------------------------------
// 方向 7：迁移 v3→v4
// ---------------------------------------------------------------------------

/// v3 库（含消息/会话数据）→ 开库升级 v4：建 outbox 表、旧数据保留、bak.3 含数据、
/// 0001-0003 checksum 不变（R8 纪律）。
#[tokio::test]
async fn f7_v3_to_v4_upgrade_backup_data_checksums() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("open v4");
    // 造 v3 时代数据：消息 + 会话
    let mut message = placeholder("legacy");
    message.message_id = Some(1);
    message.status = MsgStatus::Sent;
    let seq = MessageStore::insert(&db, &message)
        .await
        .expect("insert")
        .expect("seq");
    message.seq = Some(seq);
    ConversationStore::apply_message(&db, &message, SELF, 1000)
        .await
        .expect("apply");
    // 降级为等价 v3：摘除 outbox 表 + 删除 v4 迁移记录 + user_version=3
    sqlx::raw_sql("DROP TABLE outbox")
        .execute(db.pool())
        .await
        .expect("drop outbox");
    sqlx::query("DELETE FROM _wf_migrations WHERE version = 4")
        .execute(db.pool())
        .await
        .expect("delete v4 record");
    sqlx::raw_sql(sqlx::AssertSqlSafe("PRAGMA user_version = 3".to_string()))
        .execute(db.pool())
        .await
        .expect("set v3");
    let checksums_before: Vec<(i64, String)> =
        sqlx::query("SELECT version, checksum FROM _wf_migrations ORDER BY version")
            .fetch_all(db.pool())
            .await
            .expect("checksums")
            .into_iter()
            .map(|row| (row.get::<i64, _>(0), row.get::<String, _>(1)))
            .collect();
    assert_eq!(checksums_before.len(), 3, "降级后应剩 3 条迁移记录");
    db.pool().close().await;

    let db = Db::open(&path).await.expect("v3 → v4 open");
    assert_eq!(db.schema_version().await.expect("version"), 4);
    let backup = dir.path().join(format!("{DB_FILE_NAME}.bak.3"));
    assert!(backup.exists(), "v3→v4 升级前应生成 wf.db.bak.3");
    // 备份含升级前数据（独立连接读备份文件）
    {
        let options = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&backup)
            .create_if_missing(false);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .expect("backup connect");
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages")
            .fetch_one(&pool)
            .await
            .expect("backup count");
        assert_eq!(count, 1, "备份应含升级前消息");
        pool.close().await;
    }
    // 旧数据保留 + outbox 表重建
    assert_eq!(count_messages(&db).await, 1, "升级后消息保留");
    let convs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM conversations")
        .fetch_one(db.pool())
        .await
        .expect("conv count");
    assert_eq!(convs, 1, "升级后会话保留");
    let tables: Vec<String> =
        sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .fetch_all(db.pool())
            .await
            .expect("tables");
    assert!(
        tables.iter().any(|name| name == "outbox"),
        "v4 应建 outbox 表"
    );
    // 0001-0003 checksum 不变（R8：历史脚本不被改写），新增第 4 条记录
    let checksums_after: Vec<(i64, String)> =
        sqlx::query("SELECT version, checksum FROM _wf_migrations ORDER BY version")
            .fetch_all(db.pool())
            .await
            .expect("checksums")
            .into_iter()
            .map(|row| (row.get::<i64, _>(0), row.get::<String, _>(1)))
            .collect();
    assert_eq!(checksums_after.len(), 4, "升级后应有 4 条迁移记录");
    assert_eq!(
        checksums_after[..3],
        checksums_before[..],
        "0001-0003 checksum 不得变化"
    );
}

/// 同版本重复 open 幂等：不生成 bak.4、迁移记录数不变、数据不变。
#[tokio::test]
async fn f7_reopen_same_version_no_backup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(DB_FILE_NAME);
    let db = Db::open(&path).await.expect("first open");
    let seq = OutboxStore::prepare(&db, &placeholder("hello"))
        .await
        .expect("prepare");
    db.pool().close().await;
    let db = Db::open(&path).await.expect("second open");
    assert_eq!(db.schema_version().await.expect("version"), 4);
    assert!(
        !dir.path().join(format!("{DB_FILE_NAME}.bak.4")).exists(),
        "同版本重开不得生成备份"
    );
    let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _wf_migrations")
        .fetch_one(db.pool())
        .await
        .expect("applied");
    assert_eq!(applied, 4, "重复 open 不得重复应用迁移");
    assert_eq!(count_outbox(&db).await, 1, "重开后数据不变");
    let _ = seq;
}

// ---------------------------------------------------------------------------
// 方向 8：headless / IPC 契约
// ---------------------------------------------------------------------------

/// wf-headless 单次运行结果。
struct HeadlessRun {
    code: i32,
    stdout: String,
    stderr: String,
}

/// 运行 wf-headless（CARGO_BIN_EXE 编译期注入路径；env_clear 后仅注入 HOME/PATH 与显式变量；
/// 凭据只进子进程环境，不落盘）。60s 超时保护 + kill_on_drop 兜底。
async fn run_headless(extra_envs: &[(&str, String)], args: &[&str]) -> HeadlessRun {
    let home = tempfile::tempdir().expect("tempdir");
    let mut cmd = TokCommand::new(env!("CARGO_BIN_EXE_wf-headless"));
    cmd.args(args)
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    // WF-CUSTOM: gui feature 测试运行需 T19 gst 垫片（headless bin 在 gui feature 下链接 webkit）；
    // env_clear 后显式透传父进程 LD_PRELOAD，避免 symbol lookup error [M3-T21]
    if let Ok(preload) = std::env::var("LD_PRELOAD") {
        cmd.env("LD_PRELOAD", preload);
    }
    for (key, value) in extra_envs {
        cmd.env(key, value);
    }
    let child = cmd
        .spawn()
        .expect("wf-headless 应可启动（CARGO_BIN_EXE_wf-headless）");
    let output = timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .expect("wf-headless 应在 60s 内退出")
        .expect("wait_with_output");
    HeadlessRun {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

fn fake_cred_envs() -> Vec<(&'static str, String)> {
    vec![
        ("WF_TEST_MOBILE", "SYNTH-mobile".to_string()),
        ("WF_TEST_PASSWORD", "SYNTH-password".to_string()),
    ]
}

/// 退出码 5=store：WF_DATA_DIR 父路径为非常规文件（/dev/null）时开库失败 → exit 5 + stderr 报 store。
#[tokio::test]
async fn f8_headless_store_exit5_unwritable_data_dir() {
    let mut envs = fake_cred_envs();
    envs.push(("WF_DATA_DIR", "/dev/null/wf-tauri-chat".to_string()));
    let run = run_headless(&envs, &["conversations"]).await;
    assert_eq!(
        run.code, 5,
        "开库失败应退出码 5：stdout={} stderr={}",
        run.stdout, run.stderr
    );
    assert!(
        run.stderr.contains("store"),
        "stderr 应报存储错误类别：{}",
        run.stderr
    );
    assert!(
        !run.stdout.contains("conversations ok"),
        "失败路径不得有成功输出"
    );
}

/// 本地子命令 conversations/history/unread/profile：预置种子库 → 全部 exit 0 且计数正确。
#[tokio::test]
async fn f8_headless_local_subcommands_exit0_seeded_db() {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let db_path = data_dir.path().join(DB_FILE_NAME);
    {
        let db = Db::open(&db_path).await.expect("seed db");
        let mut message = placeholder("seed");
        message.message_id = Some(1);
        message.status = MsgStatus::Sent;
        message.from_user = "SYNTH-peer".to_string();
        message.is_from_self = false;
        let seq = MessageStore::insert(&db, &message)
            .await
            .expect("insert")
            .expect("seq");
        message.seq = Some(seq);
        ConversationStore::apply_message(&db, &message, SELF, 1000)
            .await
            .expect("apply");
        ProfileStore::upsert_users(
            &db,
            &[UserProfile {
                uid: "u1".to_string(),
                name: "User One".to_string(),
                display_name: "U1".to_string(),
                portrait: String::new(),
                gender: 0,
                user_type: 0,
                deleted: false,
                update_dt: 0,
                fetched_at: 0,
                not_found: false,
                not_modified: false,
            }],
            1000,
        )
        .await
        .expect("upsert user");
        ProfileStore::upsert_groups(
            &db,
            &[GroupProfile {
                group_id: "g1".to_string(),
                name: "Group One".to_string(),
                portrait: String::new(),
                owner: "u1".to_string(),
                member_count: 2,
                group_type: 0,
                update_dt: 0,
                fetched_at: 0,
                not_found: false,
                not_modified: false,
            }],
            1000,
        )
        .await
        .expect("upsert group");
        db.pool().close().await;
    }
    let mut envs = fake_cred_envs();
    envs.push(("WF_DATA_DIR", data_dir.path().display().to_string()));
    let run = run_headless(&envs, &["conversations", "history", "unread", "profile"]).await;
    assert_eq!(
        run.code, 0,
        "本地子命令应全成功：stdout={} stderr={}",
        run.stdout, run.stderr
    );
    assert!(
        run.stdout.contains("conversations ok: count=1"),
        "会话计数: {}",
        run.stdout
    );
    assert!(
        run.stdout.contains("messages=1"),
        "历史计数: {}",
        run.stdout
    );
    assert!(
        run.stdout.contains("unread ok: total=1"),
        "未读合计: {}",
        run.stdout
    );
    assert!(
        run.stdout.contains("profile ok: users=1 groups=1"),
        "资料计数: {}",
        run.stdout
    );
}

/// ingest 用法错误：缺轮数/非数字/0 → exit 6（解析先于凭据与网络，不触网）。
#[tokio::test]
async fn f8_headless_ingest_usage_errors_exit6() {
    for args in [vec!["ingest"], vec!["ingest", "abc"], vec!["ingest", "0"]] {
        let run = run_headless(&[], &args).await;
        assert_eq!(
            run.code, 6,
            "args={args:?} 应退出码 6：stderr={}",
            run.stderr
        );
        assert!(
            run.stderr.contains("ingest"),
            "应回显 ingest 错误：{}",
            run.stderr
        );
    }
}

/// IPC 命令参数非法值：beforeSeq/readSeq 非数字 → protocol 错误，不 panic。
#[tokio::test]
async fn f8_ipc_command_bad_args_protocol_error() {
    let db = Db::open_in_memory().await.expect("open");
    let err = list_messages(&db, 0, "echo_bot", 0, Some("abc".to_string()), 10)
        .await
        .expect_err("非法 beforeSeq 应报错");
    assert_eq!(err.code, "protocol");
    assert!(
        err.message.contains("beforeSeq"),
        "错误应指明参数：{}",
        err.message
    );
    let err = mark_read(&db, 0, "echo_bot", 0, "xyz".to_string())
        .await
        .expect_err("非法 readSeq 应报错");
    assert_eq!(err.code, "protocol");
    assert!(
        err.message.contains("readSeq"),
        "错误应指明参数：{}",
        err.message
    );
}

/// list_messages 分页契约：has_more=len==limit、seq 升序、before_seq 游标取更早一页。
#[tokio::test]
async fn f8_ipc_list_messages_has_more_and_cursor() {
    let db = Db::open_in_memory().await.expect("open");
    let mut seqs = Vec::new();
    for id in 1..=3 {
        let mut message = placeholder("text");
        message.message_id = Some(id);
        message.server_ts = id as i64;
        let seq = MessageStore::insert(&db, &message)
            .await
            .expect("insert")
            .expect("seq");
        seqs.push(seq);
    }
    let page = list_messages(&db, 0, "echo_bot", 0, None, 2)
        .await
        .expect("page");
    assert_eq!(page.messages.len(), 2);
    assert!(page.has_more, "len==limit → has_more=true");
    let page_seqs: Vec<i64> = page
        .messages
        .iter()
        .filter_map(|m| m.seq.parse::<i64>().ok())
        .collect();
    assert_eq!(
        page_seqs,
        seqs[1..].to_vec(),
        "before=None 应取最新一页（升序返回）"
    );
    let full = list_messages(&db, 0, "echo_bot", 0, None, 10)
        .await
        .expect("full");
    assert_eq!(full.messages.len(), 3);
    assert!(!full.has_more, "len<limit → has_more=false");
    let older = list_messages(&db, 0, "echo_bot", 0, Some(seqs[2].to_string()), 2)
        .await
        .expect("older");
    assert_eq!(older.messages.len(), 2, "before_seq 游标取更早一页");
    assert!(
        older.has_more,
        "恰好 limit 条时 has_more=true（调用方按 limit 判定的文档化语义）"
    );
}

/// M2 DTO JSON 快照：UnreadDto/ProfileCountDto/HistoryPageDto 字段名与 64 位 string 表示；
/// string_to_u64 非法值返回 None 不 panic。
#[test]
fn f8_ipc_dto_json_snapshots() {
    let unread = UnreadDto { total: 7 };
    assert_eq!(
        serde_json::to_string(&unread).expect("json"),
        r#"{"total":7}"#
    );
    let counts = ProfileCountDto {
        users: 2,
        groups: 1,
    };
    assert_eq!(
        serde_json::to_string(&counts).expect("json"),
        r#"{"users":2,"groups":1}"#
    );

    let mut message = placeholder("hi");
    message.seq = Some(1);
    message.message_id = Some(u64::MAX);
    let page = HistoryPageDto {
        messages: vec![StoredMessageDto::from(message)],
        has_more: false,
    };
    let json = serde_json::to_string(&page).expect("json");
    assert!(
        json.contains(r#""messages":"#) && json.contains(r#""has_more":false"#),
        "HistoryPageDto 字段名快照: {json}"
    );
    assert!(
        json.contains(r#""message_id":"18446744073709551615""#),
        "u64::MAX 应为 string（JS Number 精度安全）: {json}"
    );
    assert!(json.contains(r#""seq":"1""#), "seq 应为 string: {json}");

    assert_eq!(string_to_u64("18446744073709551615"), Some(u64::MAX));
    assert_eq!(string_to_u64("0"), Some(0));
    assert_eq!(string_to_u64(""), None, "空串非法");
    assert_eq!(string_to_u64("-1"), None, "负数非法");
    assert_eq!(string_to_u64("abc"), None, "非数字非法");
    assert_eq!(string_to_u64("1.5"), None, "小数非法");
    assert_eq!(string_to_u64(" 1"), None, "带空白非法");
}
