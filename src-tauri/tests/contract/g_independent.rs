// WF-CUSTOM: Batch G tester 独立验证补充用例（8 方向） [2026-12]
// 方向 1 convkey 独立边界矩阵 / 2 normalize 健壮性（回滚/竞态/备份内容/大会话）/
// 3 归一后引擎回归（键不回退 + gap 键==入库键）/ 4 IPC 注入与 E-OBS-1 固化 /
// 5 token 泄露面（DTO 键集快照）/ 7 gui 门控快照（COMMANDS 15 / AppState 锁冒烟）。
// 与既有 contract_convkey / contract_normalize 不重复：只取其未覆盖的角度。
// 缺陷只记录不修（DEF-G-*），当前行为用断言固化供评审对照。
use std::sync::Arc;

use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::convkey::person_peer;
use wf_tauri_chat_lib::im::engine::{EngineConfig, EngineEvent, ImEngine};
use wf_tauri_chat_lib::im::error::{AuthError, ImError};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::ipc::commands;
use wf_tauri_chat_lib::ipc::dto::{
    ConnStateDto, ConversationDto, ConversationRowDto, HistoryPageDto, LogErrorDto, MsgFailedDto,
    MsgReceivedDto, MsgSentDto, ProfileCountDto, ProfileUpdatedDto, StoredMessageDto, UnreadDto,
    string_to_u64,
};
use wf_tauri_chat_lib::ipc::events::IpcEvent;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, PullMessageResult,
};
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::{Db, META_SELF_USER_ID};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};
use wf_tauri_chat_lib::store::normalize::{META_CONV_TARGET_NORMALIZED, run_once};

const SELF: &str = "self-user";

// ===== 公共构造器 =====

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

/// 入库 + 会话摘要更新（模拟 engine 唯一入库路径，与 contract_normalize 同口径）。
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

fn pb_message(id: u64, conv_type: i32, target: &str, from: &str, text: &str) -> Message {
    Message {
        conversation: Conversation {
            r#type: conv_type,
            target: target.to_string(),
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
        to_user: SELF.to_string(),
        to: Vec::new(),
    }
}

// =====================================================================
// 方向 1：convkey 独立边界矩阵（与 contract_convkey 不重复的角度）
// =====================================================================

/// conv_type=3（未定义类型）不参与归一。
#[test]
fn g_ck_unknown_conv_type_3_untouched() {
    assert_eq!(person_peer(3, SELF, "peer-a", SELF), SELF);
}

/// conv_type 负值与 i32 边界一律不归一（只有 0 是单聊）。
#[test]
fn g_ck_conv_type_extremes_untouched() {
    for conv_type in [-1, i32::MIN, i32::MAX, 5, 100] {
        assert_eq!(
            person_peer(conv_type, SELF, "peer-a", SELF),
            SELF,
            "conv_type={conv_type} 不应归一"
        );
    }
}

/// target 空串 + self_user 非空：target != self_user → 原样透传。
#[test]
fn g_ck_empty_target_with_real_self_passthrough() {
    assert_eq!(person_peer(0, "", "peer-a", SELF), "");
}

/// DEF-G-01 已修（Batch G 微修）：self_user 空串时禁止归一——target 空串原样透传，
/// 不再生成伪造对端键（护栏：self_user 非空才进入归一分支）。
#[test]
fn g_ck_empty_target_and_empty_self_passthrough() {
    assert_eq!(person_peer(0, "", "peer-a", ""), "");
}

/// self_user 空串 + target 非空：不归一。
#[test]
fn g_ck_empty_self_user_passthrough() {
    assert_eq!(person_peer(0, "peer-a", "peer-b", ""), "peer-a");
}

/// DEF-G-02 已修（Batch G 微修）：from_user trim 后判空——纯空白串不归一，
/// 透传 target（不再产生 " " 会话键）。
#[test]
fn g_ck_whitespace_from_user_passthrough() {
    assert_eq!(person_peer(0, SELF, " ", SELF), SELF);
    assert_eq!(person_peer(0, SELF, "\t\n", SELF), SELF);
}

/// unicode 对端 id 正常归一（UTF-8 全链路）。
#[test]
fn g_ck_unicode_ids_normalize() {
    assert_eq!(person_peer(0, "用户甲", "用户乙", "用户甲"), "用户乙");
}

/// 零拷贝契约：归一结果借用 from_user，透传结果借用 target（生命周期语义固化）。
#[test]
fn g_ck_borrow_source_contract() {
    let target = SELF.to_string();
    let from = "peer-a".to_string();
    let self_user = SELF.to_string();
    let normalized = person_peer(0, &target, &from, &self_user);
    assert_eq!(
        normalized.as_ptr(),
        from.as_ptr(),
        "归一结果应借用 from_user"
    );
    let passthrough = person_peer(0, &from, &self_user, &self_user);
    assert_eq!(passthrough.as_ptr(), from.as_ptr(), "透传结果应借用 target");
}

/// 多端同 from：同输入多次调用结果确定（多端同步场景幂等）。
#[test]
fn g_ck_same_from_deterministic() {
    let first = person_peer(0, SELF, "peer-a", SELF);
    let second = person_peer(0, SELF, "peer-a", SELF);
    assert_eq!(first, second);
    assert_eq!(first, "peer-a");
}

/// id 大小写敏感：Peer-A 与 peer-a 是不同 id，不误判归一。
#[test]
fn g_ck_case_sensitive_ids() {
    assert_eq!(person_peer(0, "PEER-A", "peer-a", "peer-a"), "PEER-A");
    assert_eq!(person_peer(0, "peer-a", "PEER-A", "peer-a"), "PEER-A");
}

/// string_to_u64 注入矩阵（IPC 入参 u64 还原边界；u64::MAX 可还原，负数/浮点/溢出拒绝）。
#[test]
fn g_ck_string_to_u64_injection_matrix() {
    assert_eq!(string_to_u64("18446744073709551615"), Some(u64::MAX));
    assert_eq!(string_to_u64("0"), Some(0));
    assert_eq!(string_to_u64("-1"), None, "负数必须拒绝");
    assert_eq!(string_to_u64("1.5"), None, "浮点必须拒绝");
    assert_eq!(
        string_to_u64("18446744073709551616"),
        None,
        "u64 溢出必须拒绝"
    );
    assert_eq!(string_to_u64(""), None);
    assert_eq!(string_to_u64("abc"), None);
    assert_eq!(string_to_u64(" 1"), None, "空白前缀必须拒绝");
    assert_eq!(
        string_to_u64("+1"),
        Some(1),
        "固化现状：Rust parse 接受前导 +"
    );
}

// =====================================================================
// 方向 2：normalize 健壮性（回滚 / 竞态 / 备份内容 / 大会话 / 边界）
// =====================================================================

/// G-NM-01 事务中途失败回滚：trigger 注入 UPDATE 失败 → Err；消息/会话/幂等位全不变；
/// 去除注入后重跑成功（先失败后成功的完整闭环）。
#[tokio::test]
async fn g_nm_rollback_on_mid_transaction_failure_then_retry() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;

    sqlx::query(
        "CREATE TRIGGER trg_g_fail BEFORE UPDATE ON messages \
         BEGIN SELECT RAISE(ABORT, 'G-injected'); END;",
    )
    .execute(db.pool())
    .await
    .expect("create trigger");

    let result = run_once(&db).await;
    assert!(result.is_err(), "注入失败应使 run_once 返回 Err");

    // 回滚断言：消息 target 未改写
    let page = MessageStore::page(&db, ConvKey::new(0, SELF, 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].target, SELF, "失败后消息 target 必须保持归一前状态");
    // 回滚断言：塌会话行仍在、未读未丢
    let collapsed = ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
        .await
        .expect("get")
        .expect("塌会话应保留");
    assert_eq!(collapsed.unread, 1);
    // 回滚断言：幂等位未置位（可重跑）
    assert_eq!(
        db.meta_get(META_CONV_TARGET_NORMALIZED)
            .await
            .expect("meta"),
        None,
        "失败后不得置位幂等标记"
    );

    sqlx::query("DROP TRIGGER trg_g_fail")
        .execute(db.pool())
        .await
        .expect("drop trigger");
    let report = run_once(&db).await.expect("重跑应成功");
    assert_eq!(report.messages_updated, 1);
    assert_eq!(report.conv_rebuilt, 1);
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].target, "peer-a");
}

/// G-NM-02 备份失败前置回滚（文件库 + 只读目录）：备份写不进 → Err，库零改动；
/// 恢复权限后重跑成功。
#[tokio::test]
async fn g_nm_rollback_on_backup_failure_then_retry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wf.db");
    let db = Db::open(&path).await.expect("open");
    db.meta_set(META_SELF_USER_ID, SELF).await.expect("meta");
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;

    // 目录只读 → wf.db.bak.m3-conv 无法创建
    let mut perms = std::fs::metadata(dir.path()).expect("meta").permissions();
    #[allow(clippy::permissions_set_readonly_false)]
    {
        use std::os::unix::fs::PermissionsExt;
        perms.set_mode(0o555);
    }
    std::fs::set_permissions(dir.path(), perms.clone()).expect("chmod ro");

    let result = run_once(&db).await;
    assert!(result.is_err(), "备份失败应使 run_once 返回 Err");

    // 回滚断言
    let page = MessageStore::page(&db, ConvKey::new(0, SELF, 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page[0].target, SELF, "备份失败不得改写消息");
    assert_eq!(
        db.meta_get(META_CONV_TARGET_NORMALIZED)
            .await
            .expect("meta"),
        None,
        "备份失败不得置位幂等标记"
    );

    // 恢复权限重跑
    use std::os::unix::fs::PermissionsExt;
    perms.set_mode(0o755);
    std::fs::set_permissions(dir.path(), perms).expect("chmod rw");
    let report = run_once(&db).await.expect("重跑应成功");
    assert_eq!(report.messages_updated, 1);
    assert!(path.with_file_name("wf.db.bak.m3-conv").exists());
}

/// G-NM-03 幂等位竞态：并发两个 run_once（max_connections=1 串行化）→ 双双 Ok、
/// 无死锁、终态正确、幂等位置位。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn g_nm_concurrent_run_once_no_deadlock() {
    let db = Arc::new(open_db().await);
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "peer-b", "b1", 3, 200)).await;

    let db2 = db.clone();
    let (first, second) = tokio::join!(run_once(&db), async move { run_once(&db2).await });
    let first = first.expect("first ok");
    let second = second.expect("second ok（并发不得死锁/损坏）");
    assert!(!(first.skipped && second.skipped), "至少一个执行了归一");

    // 终态正确（无论交错顺序）
    let rows = ConversationStore::list(&db, 10, 0).await.expect("list");
    let mut targets: Vec<&str> = rows.iter().map(|row| row.target.as_str()).collect();
    targets.sort();
    assert_eq!(targets, vec!["peer-a", "peer-b"]);
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
            .await
            .expect("get")
            .is_none()
    );
    assert_eq!(
        db.meta_get(META_CONV_TARGET_NORMALIZED)
            .await
            .expect("meta"),
        Some("1".to_string())
    );
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        2,
        "A3：并发后 total_unread == Σ unread"
    );
}

/// G-NM-04 备份文件内容抽验：备份里必须是归一前数据（消息 target==self、塌会话行在）。
#[tokio::test]
async fn g_nm_backup_contains_pre_normalize_data() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wf.db");
    let db = Db::open(&path).await.expect("open");
    db.meta_set(META_SELF_USER_ID, SELF).await.expect("meta");
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;

    run_once(&db).await.expect("normalize");

    let backup = path.with_file_name("wf.db.bak.m3-conv");
    let backup_db = Db::open(&backup).await.expect("open backup");
    let page = MessageStore::page(&backup_db, ConvKey::new(0, SELF, 0), None, 10)
        .await
        .expect("page backup");
    assert_eq!(page.len(), 1, "备份应含归一前消息");
    assert_eq!(page[0].target, SELF, "备份消息 target 必须是归一前值");
    assert!(
        ConversationStore::get(&backup_db, ConvKey::new(0, SELF, 0))
            .await
            .expect("get backup")
            .is_some(),
        "备份应含归一前塌会话行"
    );
    // 主库已归一，对照
    let main_page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page main");
    assert_eq!(main_page[0].target, "peer-a");
}

/// G-NM-05 self_user_id 存在但为空串 → skipped（与缺失同口径）。
#[tokio::test]
async fn g_nm_skips_when_self_user_empty_string() {
    let db = Db::open_in_memory().await.expect("open");
    db.meta_set(META_SELF_USER_ID, "").await.expect("meta");
    let report = run_once(&db).await.expect("normalize");
    assert!(report.skipped);
    assert_eq!(report.messages_updated, 0);
    assert_eq!(report.conv_rebuilt, 0);
}

/// G-NM-06 大会话（单塌会话 500 条）重建：last_* 取最大 ts 行精确保留；
/// DEF-G-03 固化：塌会话上的 top/mute/read_seq 按新键无法回填 → 丢弃，
/// unread 按全量入向重算（单对端场景本可 1:1 回填，评审裁定）。
#[tokio::test]
async fn g_nm_large_collapsed_conversation_500_messages() {
    let db = open_db().await;
    let total = 500usize;
    let incoming = total / 2; // 奇数 seq 为入向
    for i in 1..=total as u64 {
        let (from, target) = if i % 2 == 1 {
            ("peer-a", SELF)
        } else {
            (SELF, "peer-a")
        };
        ingest(
            &db,
            stored(i, 0, target, from, &format!("m{i}"), 3, 1000 + i as i64),
        )
        .await;
    }
    let key = ConvKey::new(0, SELF, 0);
    ConversationStore::set_flags(&db, key.clone(), Some(true), Some(true))
        .await
        .expect("flags");
    ConversationStore::mark_read(&db, key.clone(), 400)
        .await
        .expect("mark_read");

    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.messages_updated, incoming as u64);
    assert_eq!(report.conv_rebuilt, 1);

    let row = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 0))
        .await
        .expect("get")
        .expect("重建会话");
    // last_* 精确保留：seq 500（self→peer-a，ts 最大）
    assert_eq!(row.last_seq, 500);
    assert_eq!(row.last_message_id, 500);
    assert_eq!(row.last_from_user, SELF);
    assert_eq!(row.last_summary, "m500");
    assert_eq!(row.last_ts, 1500);
    // DEF-G-03 固化：塌会话 flags 丢弃
    assert!(!row.top, "塌会话 top 按现实现丢弃");
    assert!(!row.mute, "塌会话 mute 按现实现丢弃");
    assert_eq!(row.read_seq, 0, "塌会话 read_seq 按现实现丢弃");
    // 未读全量重算：250 条入向全部计未读
    assert_eq!(row.unread, incoming as u32);
    assert_eq!(
        ConversationStore::total_unread(&db).await.expect("total"),
        incoming as u32,
        "A3：total_unread == Σ unread"
    );
    // 消息行完整迁移
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 10);
    assert_eq!(page[0].target, "peer-a");
}

/// G-NM-07 gap_before 只清 conv_type=0；群聊 gap_before 保留。
#[tokio::test]
async fn g_nm_gap_before_cleared_only_for_person() {
    let db = open_db().await;
    let mut person = stored(1, 0, SELF, "peer-a", "a1", 3, 100);
    person.gap_before = true;
    ingest(&db, person).await;
    let mut group = stored(2, 1, "group-1", "member-a", "g1", 3, 200);
    group.gap_before = true;
    ingest(&db, group).await;

    run_once(&db).await.expect("normalize");

    let person_page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert!(!person_page[0].gap_before, "单聊 gap_before 应清 0");
    let group_page = MessageStore::page(&db, ConvKey::new(1, "group-1", 0), None, 10)
        .await
        .expect("page");
    assert!(group_page[0].gap_before, "群聊 gap_before 必须保留");
}

/// G-NM-08 DEF-G-04 已修（Batch G 微修）：active 清空条件补 line 匹配——
/// (0,self,line=1) 的 active 不再被误清（只有塌会话 (0,self,line=0) 才清）。
#[tokio::test]
async fn g_nm_active_self_chat_line1_preserved() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, SELF, "self-chat", 3, 100)).await;
    ConversationStore::set_active(&db, Some(&ConvKey::new(0, SELF, 1)))
        .await
        .expect("active");
    run_once(&db).await.expect("normalize");
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        Some(ConvKey::new(0, SELF, 1)),
        "修复后：(0,self,line=1) 的 active 应保留（line 不匹配塌会话键）"
    );
    // 自聊会话行本身保留（对照：会话未丢）
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
            .await
            .expect("get")
            .is_some(),
        "自聊会话行应保留"
    );
}

/// G-NM-08b DEF-G-04 正向面：active 指向塌会话 (0,self,line=0) 时仍清空。
#[tokio::test]
async fn g_nm_active_self_chat_line0_cleared() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, SELF, "self-chat", 3, 100)).await;
    ConversationStore::set_active(&db, Some(&ConvKey::new(0, SELF, 0)))
        .await
        .expect("active");
    run_once(&db).await.expect("normalize");
    assert!(
        ConversationStore::active(&db)
            .await
            .expect("active")
            .is_none(),
        "(0,self,line=0) 塌会话 active 应清空"
    );
}

/// G-NM-09 同对端双 line：塌会话按 line 各自重建，per-line 消息归属正确。
#[tokio::test]
async fn g_nm_dual_line_same_peer_rebuilt_separately() {
    let db = open_db().await;
    // line 0：peer-a 2 条入向
    ingest(&db, stored(1, 0, SELF, "peer-a", "l0-a", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "peer-a", "l0-b", 3, 110)).await;
    // line 1：peer-a 1 条入向（改 line 需要手工构造）
    let mut line1 = stored(3, 0, SELF, "peer-a", "l1-a", 3, 120);
    line1.line = 1;
    ingest(&db, line1).await;

    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.conv_rebuilt, 2, "按 (target,line) 重建两行");

    let line0 = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 0))
        .await
        .expect("get")
        .expect("line0 会话");
    assert_eq!(line0.unread, 2);
    assert_eq!(line0.last_summary, "l0-b");
    let line1 = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 1))
        .await
        .expect("get")
        .expect("line1 会话");
    assert_eq!(line1.unread, 1);
    assert_eq!(line1.last_summary, "l1-a");
    let page1 = MessageStore::page(&db, ConvKey::new(0, "peer-a", 1), None, 10)
        .await
        .expect("page");
    assert_eq!(page1.len(), 1, "line1 消息不得串到 line0");
}

/// G-NM-10 DEF-G-05 固化：from_user 空串的消息不归一（UPDATE 排除 from_user=''），
/// 残留 (0,self) 会话行且计入未读（'' != self）。
#[tokio::test]
async fn g_nm_empty_from_user_message_stays_collapsed() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "", "orphan", 3, 200)).await;

    let report = run_once(&db).await.expect("normalize");
    assert_eq!(report.messages_updated, 1, "只有 peer-a 一条被改写");

    // (0,self) 会话行残留（孤儿消息所在）
    let collapsed = ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
        .await
        .expect("get")
        .expect("固化现状：孤儿消息残留 (0,self) 会话行");
    assert_eq!(collapsed.unread, 1, "空 from_user 计入未读（'' != self）");
    assert_eq!(collapsed.last_summary, "orphan");
    // peer-a 会话正常重建
    let peer = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 0))
        .await
        .expect("get")
        .expect("peer-a 会话");
    assert_eq!(peer.unread, 1);
}

// =====================================================================
// 方向 3：归一后引擎回归（键不回退 + gap 键==入库键）
// =====================================================================

/// 构造「已归一」库：塌会话历史 + run_once 完成。
async fn normalized_db() -> Arc<Db> {
    let db = open_db().await;
    ingest(&db, stored(1, 0, SELF, "peer-a", "a1", 3, 100)).await;
    ingest(&db, stored(2, 0, SELF, "peer-b", "b1", 3, 200)).await;
    run_once(&db).await.expect("normalize");
    Arc::new(db)
}

/// G-EG-01 归一库上 ingest 混合批次（对端/自发/群）→ 会话键不回退 (0,self)。
#[tokio::test]
async fn g_eg_ingest_after_normalize_keeps_peer_keys() {
    let db = normalized_db().await;
    let engine = ImEngine::new(
        session(),
        db.clone(),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    let events = engine
        .ingest_batch(&[
            pb_message(1000, 0, SELF, "peer-a", "new-in"),
            pb_message(1001, 0, "peer-b", SELF, "self-sent"),
            pb_message(1002, 1, "group-1", "member-a", "group-msg"),
        ])
        .await;

    // 会话键断言
    let peer_a = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 0))
        .await
        .expect("get")
        .expect("对端会话");
    assert_eq!(peer_a.unread, 2, "历史 1 条 + 新入向 1 条");
    let peer_b = ConversationStore::get(&db, ConvKey::new(0, "peer-b", 0))
        .await
        .expect("get")
        .expect("自发会话");
    assert_eq!(peer_b.unread, 1, "自发消息不计未读");
    let group = ConversationStore::get(&db, ConvKey::new(1, "group-1", 0))
        .await
        .expect("get")
        .expect("群会话");
    assert_eq!(group.unread, 1);
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, SELF, 0))
            .await
            .expect("get")
            .is_none(),
        "归一后 ingest 不得回退出 (0,self) 会话"
    );
    assert_eq!(
        ConversationStore::list(&db, 10, 0)
            .await
            .expect("list")
            .len(),
        3
    );

    // 消息行 target 断言
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert!(page.iter().all(|m| m.target == "peer-a"));

    // 事件断言：MessageStored 携带原始 pb target（桥层归一职责，DEF-G-06 固化），
    // ConversationUpdated 携带归一后行
    let stored_events: Vec<&EngineEvent> = events
        .iter()
        .filter(|event| matches!(event, EngineEvent::MessageStored { seq: Some(_), .. }))
        .collect();
    assert_eq!(stored_events.len(), 3);
    for event in stored_events {
        if let EngineEvent::MessageStored { message, .. } = event {
            if message.from_user == "peer-a" && message.conversation.r#type == 0 {
                assert_eq!(
                    message.conversation.target, SELF,
                    "固化现状：MessageStored 事件携带原始 pb target（接收侧==self）"
                );
            }
        }
    }
    let updated_targets: Vec<String> = events
        .iter()
        .filter_map(|event| match event {
            EngineEvent::ConversationUpdated(row) => Some(row.target.clone()),
            _ => None,
        })
        .collect();
    assert!(updated_targets.contains(&"peer-a".to_string()));
    assert!(updated_targets.contains(&"group-1".to_string()));
    assert!(
        !updated_targets.contains(&SELF.to_string()),
        "会话更新事件不得出现 (0,self) 键"
    );
}

/// G-EG-02 gap 键==入库键：断层注入落在归一后对端键上，gap_before 落在 (0,peer-a) 行。
#[tokio::test]
async fn g_eg_gap_key_equals_storage_key_after_normalize() {
    let db = normalized_db().await;
    let engine = ImEngine::new(
        session(),
        db.clone(),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    // 历史 last_message_id=1（peer-a）/2（peer-b）；先补连续消息消除历史断层
    let events = engine
        .ingest_batch(&[pb_message(2, 0, SELF, "peer-a", "cont")])
        .await;
    assert!(!events.is_empty());
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert!(!page[0].gap_before, "连续 message_id 不得标断层");

    // 断层注入：7 与 last(2) 不连续 → gap_before 置位，且落在归一键 (0,peer-a)
    engine
        .ingest_batch(&[pb_message(7, 0, SELF, "peer-a", "gap-msg")])
        .await;
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    let latest = page.last().expect("latest");
    assert_eq!(latest.message_id, Some(7));
    assert!(latest.gap_before, "断层标记必须落在入库键 (0,peer-a) 上");
    assert_eq!(latest.target, "peer-a");
    // 对照：无历史会话首条不标断层
    engine
        .ingest_batch(&[pb_message(50, 0, SELF, "peer-c", "fresh")])
        .await;
    let fresh = MessageStore::page(&db, ConvKey::new(0, "peer-c", 0), None, 10)
        .await
        .expect("page");
    assert!(!fresh[0].gap_before, "无历史会话首条不标断层");
}

/// G-EG-03 同批同会话多条：只对批内首条做 gap 检测，后续条 gap_before=false。
#[tokio::test]
async fn g_eg_gap_checked_only_for_first_in_batch() {
    let db = normalized_db().await;
    let engine = ImEngine::new(
        session(),
        db.clone(),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    engine
        .ingest_batch(&[
            pb_message(7, 0, SELF, "peer-a", "gap-head"),
            pb_message(8, 0, SELF, "peer-a", "cont-1"),
            pb_message(9, 0, SELF, "peer-a", "cont-2"),
        ])
        .await;
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page.len(), 4, "历史 1 + 批内 3");
    assert!(page[1].gap_before, "批内首条（断层头）标 gap");
    assert!(!page[2].gap_before, "批内后续条不重复标 gap");
    assert!(!page[3].gap_before, "批内后续条不重复标 gap");
}

/// G-EG-04 归一库上 ingest_pulled 编排：批次入库成功才推进 read_head（D-07 回归）。
#[tokio::test]
async fn g_eg_ingest_pulled_advances_read_head_after_normalize() {
    let db = normalized_db().await;
    let broker_session = session();
    // WF-CUSTOM: attach_store 接线 read_head 持久化（生产由 connect 路径完成） [2026-12]
    broker_session
        .attach_store(db.clone())
        .await
        .expect("attach_store");
    let engine = ImEngine::new(
        broker_session,
        db.clone(),
        EngineConfig::new(SELF, Arc::new(FixedClock::new(1000))),
    );
    let stored = engine
        .ingest_pulled(PullMessageResult {
            messages: vec![pb_message(1000, 0, SELF, "peer-a", "pulled")],
            current: 7777,
            head: 7777,
        })
        .await
        .expect("ingest_pulled");
    assert_eq!(stored, 1);
    assert_eq!(
        db.read_head().await.expect("read_head"),
        7777,
        "入库成功才推进游标"
    );
    let page = MessageStore::page(&db, ConvKey::new(0, "peer-a", 0), None, 10)
        .await
        .expect("page");
    assert_eq!(page.last().expect("latest").target, "peer-a");
}

// =====================================================================
// 方向 4/6：IPC 注入矩阵 + E-OBS-1 门控行为固化（ipc::commands 公共层）
// =====================================================================

/// G-IPC-01 list_messages before_seq 注入矩阵：u64::MAX string（i64 溢出）/非数字/
/// 浮点/空串 → protocol 错误不 panic；"-1" 被接受 → 空页（固化现状）。
#[tokio::test]
async fn g_ipc_list_messages_before_seq_injection() {
    let db = open_db().await;
    // u64::MAX 越界 i64 → protocol
    let err = commands::list_messages(&db, 0, "peer-a", 0, Some("18446744073709551615".into()), 10)
        .await
        .expect_err("u64::MAX 应拒绝");
    assert_eq!(err.code, "protocol");
    // 非数字 / 浮点 / 空串 → protocol
    for bad in ["abc", "1.5", ""] {
        let err = commands::list_messages(&db, 0, "peer-a", 0, Some(bad.to_string()), 10)
            .await
            .expect_err(bad);
        assert_eq!(err.code, "protocol", "before_seq={bad:?}");
    }
    // 负数被 i64 parse 接受 → 空页（固化现状：无 panic、无泄漏）
    let page = commands::list_messages(&db, 0, "peer-a", 0, Some("-1".into()), 10)
        .await
        .expect("负数 before_seq 固化为空页");
    assert!(page.messages.is_empty());
    assert!(!page.has_more);
    // 合法缺省（None）→ Ok
    let page = commands::list_messages(&db, 0, "peer-a", 0, None, 10)
        .await
        .expect("None");
    assert!(page.messages.is_empty());
}

/// G-IPC-02 mark_read read_seq 注入矩阵：u64::MAX string / 非数字 / 浮点 / 空串 →
/// protocol 错误；"-5" 被接受 → unread 清 0 且 read_seq 不回退（固化现状）。
#[tokio::test]
async fn g_ipc_mark_read_read_seq_injection() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, "peer-a", "peer-a", "hi", 3, 100)).await;
    let key = ConvKey::new(0, "peer-a", 0);

    for bad in ["18446744073709551615", "abc", "1.5", ""] {
        let err = commands::mark_read(&db, 0, "peer-a", 0, bad.to_string())
            .await
            .expect_err(bad);
        assert_eq!(err.code, "protocol", "read_seq={bad:?}");
    }
    // 负数被接受：unread 清 0、read_seq 不回退（CASE WHEN -5 > read_seq 不成立）
    commands::mark_read(&db, 0, "peer-a", 0, "-5".into())
        .await
        .expect("负数 read_seq 固化为 Ok");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 0, "固化现状：负数 read_seq 仍清零未读");
    assert_eq!(row.read_seq, 0, "read_seq 不得回退");
}

/// G-IPC-03 E-OBS-1 固化：未打开会话直接 mark_read → Ok，且隐式改写 active_conv
/// （ConversationStore::mark_read 内部 set_active 副作用）。
/// DEF-G-07：IPC 层未设防，E-OBS-1「仅打开会话才 mark_read」完全依赖 UI 纪律；
/// 后台/批量清未读路径一旦复用该命令会劫持 active 指向。当前行为固化供评审裁定。
#[tokio::test]
async fn g_ipc_mark_read_without_active_conv_side_effect() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, "peer-a", "peer-a", "a", 3, 100)).await;
    ingest(&db, stored(2, 0, "peer-a", "peer-a", "b", 3, 200)).await;
    assert!(
        ConversationStore::active(&db)
            .await
            .expect("active")
            .is_none()
    );

    commands::mark_read(&db, 0, "peer-a", 0, "2".into())
        .await
        .expect("mark_read");
    let row = ConversationStore::get(&db, ConvKey::new(0, "peer-a", 0))
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.unread, 0);
    assert_eq!(row.read_seq, 2);
    // 固化现状：mark_read 隐式 set_active
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        Some(ConvKey::new(0, "peer-a", 0)),
        "固化现状：mark_read 副作用把该会话置为 active"
    );
}

/// G-IPC-04 mark_read 不存在的会话 → Ok（UPDATE 0 行）、不建会话行；
/// DEF-G-07 固化：隐式 set_active 副作用对不存在会话同样生效——active_conv meta
/// 指向幽灵会话键（conversations 表无对应行，active() 不做存在性校验）。
#[tokio::test]
async fn g_ipc_mark_read_nonexistent_conv_is_ok_noop() {
    let db = open_db().await;
    commands::mark_read(&db, 0, "ghost", 0, "1".into())
        .await
        .expect("不存在的会话 mark_read 应 Ok");
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, "ghost", 0))
            .await
            .expect("get")
            .is_none(),
        "不得凭空创建会话行"
    );
    // WF-CUSTOM: DEF-G-07 修复后断言翻转——ghost 会话 Ok no-op 且不写 active_conv [2026-12]
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        None,
        "DEF-G-07：ghost 会话 mark_read 不得写 active_conv"
    );
}

/// G-IPC-05 read_seq 只前进不回退（M2 不变式在 IPC 层的回归）。
#[tokio::test]
async fn g_ipc_read_seq_forward_only() {
    let db = open_db().await;
    ingest(&db, stored(1, 0, "peer-a", "peer-a", "a", 3, 100)).await;
    ingest(&db, stored(2, 0, "peer-a", "peer-a", "b", 3, 200)).await;
    let key = ConvKey::new(0, "peer-a", 0);
    commands::mark_read(&db, 0, "peer-a", 0, "2".into())
        .await
        .expect("mark 2");
    commands::mark_read(&db, 0, "peer-a", 0, "1".into())
        .await
        .expect("mark 1（回退尝试）");
    let row = ConversationStore::get(&db, key)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.read_seq, 2, "read_seq 只前进");
    assert_eq!(row.unread, 0);
}

/// G-IPC-06 set_active(None) 清空 / Some 回填 / 三键 roundtrip（E-OBS-1 配套面）。
#[tokio::test]
async fn g_ipc_set_active_roundtrip() {
    let db = open_db().await;
    let key = ConvKey::new(1, "group-1", 2);
    ConversationStore::set_active(&db, Some(&key))
        .await
        .expect("set");
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        Some(key)
    );
    ConversationStore::set_active(&db, None)
        .await
        .expect("clear");
    assert!(
        ConversationStore::active(&db)
            .await
            .expect("active")
            .is_none()
    );
}

// =====================================================================
// 方向 5：token 泄露面（M2 DTO 键集快照 + 错误文案快照；tauri.rs DTO 在 gui 段）
// =====================================================================

fn assert_no_credential_keys(value: &serde_json::Value, context: &str) {
    if let serde_json::Value::Object(map) = value {
        for key in map.keys() {
            let lower = key.to_lowercase();
            for banned in ["token", "secret", "password", "credential"] {
                assert!(
                    !lower.contains(banned),
                    "{context}: 负载键 {key:?} 含凭据语义字段"
                );
            }
        }
    }
}

/// G-IPC-07 M2 DTO 序列化键集快照：8 个 IpcEvent 负载无凭据字段、u64 字段为 string。
#[test]
fn g_ipc_event_payload_snapshots_no_credentials() {
    let message = pb_message(u64::MAX, 0, SELF, "peer-a", "hi");
    let received = MsgReceivedDto {
        message_id: message.message_id.to_string(),
        conversation: ConversationDto {
            conv_type: 0,
            target: "peer-a".into(),
            line: 0,
        },
        from_user: "peer-a".into(),
        content: wf_tauri_chat_lib::ipc::dto::MessageContentDto {
            content_type: 0,
            searchable_content: "hi".into(),
            push_content: "hi".into(),
            persist_flag: 3,
        },
        server_timestamp: message.server_timestamp.to_string(),
        to_user: SELF.into(),
        to: vec![],
    };
    // u64::MAX 注入：message_id/server_timestamp 必须 string 化
    let json = serde_json::to_value(&received).expect("serde");
    assert_eq!(json["message_id"], "18446744073709551615");
    assert_eq!(json["server_timestamp"], "12345");
    assert_no_credential_keys(&json, "msg/received");

    let events: Vec<IpcEvent> = vec![
        IpcEvent::ConnState(ConnStateDto {
            state: "connected".into(),
            attempt: None,
        }),
        IpcEvent::MsgReceived(received),
        IpcEvent::MsgSent(MsgSentDto {
            message_id: "1".into(),
            timestamp: "1".into(),
        }),
        IpcEvent::MsgFailed(MsgFailedDto {
            message_id: None,
            reason: "脱敏文案".into(),
            code: None,
        }),
        IpcEvent::LogError(LogErrorDto::error("pull failed: 超时")),
        IpcEvent::ConversationUpdated(ConversationRowDto {
            conv_type: 0,
            target: "peer-a".into(),
            line: 0,
            last_seq: "1".into(),
            last_message_id: "1".into(),
            last_from_user: "peer-a".into(),
            last_content_type: 0,
            last_summary: "hi".into(),
            last_ts: "1".into(),
            unread: 1,
            top: false,
            mute: false,
            read_seq: "0".into(),
            updated_at: "1".into(),
        }),
        IpcEvent::MsgStored(StoredMessageDto {
            seq: "1".into(),
            message_id: Some("1".into()),
            conversation: ConversationDto {
                conv_type: 0,
                target: "peer-a".into(),
                line: 0,
            },
            from_user: "peer-a".into(),
            to_user: SELF.into(),
            content_type: 0,
            searchable_content: "hi".into(),
            push_content: "hi".into(),
            persist_flag: 3,
            server_ts: "1".into(),
            local_ts: "1".into(),
            status: 1,
            error_code: None,
            is_from_self: false,
            gap_before: false,
        }),
        IpcEvent::ProfileUpdated(ProfileUpdatedDto {
            kind: "user".into(),
            ids: vec!["peer-a".into()],
        }),
    ];
    for event in &events {
        let json = serde_json::to_value(event).expect("serde");
        assert_no_credential_keys(&json, event.name());
        // {event,payload} 信封形状
        assert!(json.get("event").is_some() && json.get("payload").is_some());
    }
    // HistoryPageDto/UnreadDto/ProfileCountDto 键集
    let page = HistoryPageDto {
        messages: vec![],
        has_more: false,
    };
    assert_no_credential_keys(&serde_json::to_value(&page).expect("serde"), "history");
    let unread = UnreadDto { total: 3 };
    assert_no_credential_keys(&serde_json::to_value(&unread).expect("serde"), "unread");
    let counts = ProfileCountDto {
        users: 1,
        groups: 2,
    };
    assert_no_credential_keys(
        &serde_json::to_value(&counts).expect("serde"),
        "profile_counts",
    );
}

/// G-IPC-08 日志路径文案快照：ImError 全变体 Display 不含凭据值（token/secret 字面量）。
#[test]
fn g_ipc_im_error_display_sanitized() {
    let secret = "SYNTH-secret-value";
    let cases = vec![
        (
            ImError::Auth(AuthError::TokenExpired),
            "鉴权失败: token 过期",
        ),
        (ImError::Auth(AuthError::BadSecret), "鉴权失败: 密钥不匹配"),
        (ImError::Auth(AuthError::Kicked), "鉴权失败: 被踢下线"),
        (ImError::Server(245), "服务端错误 245: 用户被封(blocked)"),
        (ImError::Timeout, "超时"),
    ];
    for (err, expected) in cases {
        assert_eq!(err.to_string(), expected, "{err:?}");
        assert!(!err.to_string().contains(secret));
    }
    // Transport/Protocol 承载调用方 reason：固化「文案不含凭据」为约定断言样例
    let transport = ImError::Transport(format!("connect failed host=127.0.0.1 token={secret}"));
    assert!(
        transport.to_string().contains(secret),
        "固化现状：Transport reason 原样透传，脱敏责任在构造方（DEF-G-08 记录面）"
    );
    // LogErrorDto 只做形状，不做脱敏（调用方责任）
    let log = LogErrorDto::error(format!("pull failed: {secret}"));
    assert_eq!(log.level, "error");
}

// =====================================================================
// 方向 4/5/7（gui 门控）：ipc::tauri 公共面快照（default 配置编译剔除）
// =====================================================================
#[cfg(feature = "gui")]
mod gui_gate {
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;

    use tokio::sync::Mutex as AsyncMutex;

    use wf_tauri_chat_lib::config::Config;
    use wf_tauri_chat_lib::im::clock::FixedClock;
    use wf_tauri_chat_lib::im::engine::{EngineConfig, ImEngine};
    use wf_tauri_chat_lib::ipc::tauri::{
        AppState, AppStateDto, COMMANDS, ExportReply, LoginReplyDto, ProfileDto,
    };
    use wf_tauri_chat_lib::platform::stub::StubPlatform;
    use wf_tauri_chat_lib::store::db::Db;

    use super::assert_no_credential_keys;

    /// G-GUI-01 COMMANDS 快照：15 个命令名、含 refresh_profile、顺序固化（DP3 对照）。
    #[test]
    fn g_gui_commands_snapshot_15() {
        let expected = [
            "app_state",
            "login",
            "connect",
            "disconnect",
            "send_text",
            "resend_message",
            "list_conversations",
            "list_messages",
            "mark_read",
            "set_active",
            "set_flags",
            "total_unread",
            "get_profile",
            "refresh_profile",
            "export_diagnostics",
        ];
        assert_eq!(
            COMMANDS.len(),
            15,
            "命令数固化（DP3：14 行清单，15 个命令名）"
        );
        assert_eq!(COMMANDS, expected, "命令清单顺序/内容固化供评审对照 DP3");
        assert!(COMMANDS.contains(&"refresh_profile"));
    }

    /// G-GUI-02 AppState 手工构造可行（全 pub 字段）+ Send+Sync + 默认态读取。
    /// 缓解 DEF-G-09（命令壳私有不可直测）：状态结构至少可注入测试。
    async fn test_state(data_dir: std::path::PathBuf) -> Arc<AppState> {
        Arc::new(AppState {
            db: Arc::new(Db::open_in_memory().await.expect("open")),
            session: StdMutex::new(None),
            engine: AsyncMutex::new(None),
            engine_core: StdMutex::new(None),
            pump: AsyncMutex::new(None),
            cfg: Arc::new(Config::default()),
            platform: Arc::new(StubPlatform::new(std::env::temp_dir())),
            cred: StdMutex::new(None),
            self_user: StdMutex::new(Some("SYNTH-user".to_string())),
            data_dir,
            // G-4：默认非降级、无启动期错误
            degraded: false,
            startup_errors: Vec::new(),
            // WF-CUSTOM: T24 诊断导出最近错误环形缓冲（默认空） [2026-12]
            recent_errors: StdMutex::new(std::collections::VecDeque::new()),
        })
    }

    #[tokio::test]
    async fn g_gui_app_state_constructible_and_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<AppState>();
        let state = test_state(std::env::temp_dir()).await;
        assert!(state.session.lock().unwrap().is_none(), "默认无会话");
        assert_eq!(
            state.self_user.lock().unwrap().as_deref(),
            Some("SYNTH-user")
        );
        assert!(state.cred.lock().unwrap().is_none(), "默认无凭据");
    }

    /// G-S1（Batch H）：EngineHandle::engine() 返回运行中引擎（refresh_profile 复用同一实例，
    /// 消除临时 ImEngine::new 双写缓存/TTL 失效）。
    #[tokio::test]
    async fn g_gui_engine_handle_exposes_running_engine() {
        let state = test_state(std::env::temp_dir()).await;
        let session = super::session();
        let engine = ImEngine::new(
            Arc::clone(&session),
            state.db.clone(),
            EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(0))),
        );
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let _keep_tx = tx;
        let handle = engine.spawn(rx);
        let core = handle.engine();
        assert!(
            Arc::ptr_eq(core.session(), &session),
            "句柄应暴露运行中引擎（同一 session）"
        );
        assert!(
            Arc::ptr_eq(&core, &handle.engine()),
            "engine() 应返回同一 Arc（非临时新建）"
        );
    }

    /// G-GUI-03 AppState 锁组合并发冒烟：session(StdMutex)/engine/pump(AsyncMutex)
    /// 多任务交错读写无死锁（命令壳私有，锁序按 tauri.rs 实际使用模式固化）。
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn g_gui_app_state_lock_interleave_no_deadlock() {
        let state = test_state(std::env::temp_dir()).await;
        let mut tasks = Vec::new();
        for task_id in 0..8 {
            let state = state.clone();
            tasks.push(tokio::spawn(async move {
                for round in 0..25 {
                    // login/connect 读会话槽（短临界区，不跨 await）
                    let has_session = {
                        let guard = state
                            .session
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        guard.is_some()
                    };
                    let _ = has_session;
                    // connect/disconnect 写 engine 槽
                    {
                        let mut guard = state.engine.lock().await;
                        if task_id % 2 == 0 && round % 3 == 0 {
                            *guard = None;
                        }
                    }
                    // 事件泵槽
                    {
                        let mut guard = state.pump.lock().await;
                        if task_id % 4 == 0 {
                            *guard = None;
                        }
                    }
                }
            }));
        }
        tokio::time::timeout(Duration::from_secs(30), futures::future::join_all(tasks))
            .await
            .expect("AppState 锁交错 30s 内完成（无死锁）")
            .into_iter()
            .for_each(|result| result.expect("任务不 panic"));
    }

    /// G-1 回归（Batch G 微修）：泵持 engine 锁跨 next_event().await 时，connect 入口
    /// 「先 abort 旧泵再锁 engine」必须能在有界时间内拿到锁（二次 connect 不挂起）。
    /// 对照面：未 abort 时锁被泵长期占用（有界超时失败），固化 G-1 表征。
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn g_gui_connect_second_call_no_hang() {
        let state = test_state(std::env::temp_dir()).await;
        // 真实 EngineHandle：PushEvent 通道保持打开且无消息 -> next_event 永不返回
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let _keep_tx = tx;
        let engine = ImEngine::new(
            super::session(),
            state.db.clone(),
            EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(0))),
        );
        let handle = engine.spawn(rx);
        {
            let mut guard = state.engine.lock().await;
            *guard = Some(handle);
        }
        // 模拟事件泵：持 engine 锁跨 next_event().await
        let pump_state = state.clone();
        let pump = tokio::spawn(async move {
            let mut guard = pump_state.engine.lock().await;
            if let Some(handle) = guard.as_mut() {
                let _ = handle.next_event().await;
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        // 对照：未 abort 时锁被泵长期占用（有界超时失败）
        assert!(
            tokio::time::timeout(Duration::from_millis(200), state.engine.lock())
                .await
                .is_err(),
            "对照：泵持锁跨 await 时 engine.lock 应阻塞（G-1 表征）"
        );
        // 处方：connect 入口先 abort 旧泵，再锁 engine
        pump.abort();
        let acquired = tokio::time::timeout(Duration::from_secs(2), state.engine.lock()).await;
        assert!(
            acquired.is_ok(),
            "G-1：abort 旧泵后 engine.lock 应在有界时间内完成（二次 connect 不挂起）"
        );
    }

    /// G-GUI-04 tauri.rs DTO token 泄露面：LoginReplyDto/AppStateDto/ExportReply/
    /// ProfileDto 键集快照无凭据字段；expires_ts 为 string；serde roundtrip。
    #[test]
    fn g_gui_tauri_dto_snapshots_no_token() {
        let login = LoginReplyDto {
            user_id: "SYNTH-user".into(),
            user_name: "SYNTH-name".into(),
            expires_ts: "4102444800000".into(),
        };
        let json = serde_json::to_value(&login).expect("serde");
        let mut keys: Vec<String> = json.as_object().expect("obj").keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, vec!["expires_ts", "user_id", "user_name"]);
        assert_no_credential_keys(&json, "LoginReplyDto");
        let roundtrip: LoginReplyDto = serde_json::from_value(json).expect("roundtrip");
        assert_eq!(roundtrip, login);

        let app_state = AppStateDto {
            conn: wf_tauri_chat_lib::ipc::dto::ConnStateDto {
                state: "connected".into(),
                attempt: None,
            },
            version: "0.1.0".into(),
            self_user_id: "SYNTH-user".into(),
            data_dir: "/tmp".into(),
            // G-4：degraded 标志进 DTO（check-ipc.mjs 两侧同步）
            degraded: false,
        };
        let json = serde_json::to_value(&app_state).expect("serde");
        let mut keys: Vec<String> = json.as_object().expect("obj").keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            vec!["conn", "data_dir", "degraded", "self_user_id", "version"]
        );
        assert_no_credential_keys(&json, "AppStateDto");

        let export = ExportReply {
            path: "/tmp/diag.json".into(),
        };
        let json = serde_json::to_value(&export).expect("serde");
        assert_no_credential_keys(&json, "ExportReply");

        let profile = ProfileDto {
            kind: "user".into(),
            id: "SYNTH-user".into(),
            name: "n".into(),
            display_name: "d".into(),
            portrait: "".into(),
            not_found: false,
            not_modified: false,
            display_name_or_id: "d".into(),
        };
        let json = serde_json::to_value(&profile).expect("serde");
        assert_no_credential_keys(&json, "ProfileDto");
        let roundtrip: ProfileDto = serde_json::from_value(json).expect("roundtrip");
        assert_eq!(roundtrip, profile);
    }

    /// G-GUI-05 ProfileDto 兜底语义：missing 形状 not_found=true、display_name_or_id=id
    /// （tauri.rs 私有构造器 missing_user/missing_group 的冻结形状镜像）。
    #[test]
    fn g_gui_profile_dto_missing_shape() {
        let missing = ProfileDto {
            kind: "user".into(),
            id: "ghost".into(),
            name: "ghost".into(),
            display_name: String::new(),
            portrait: String::new(),
            not_found: true,
            not_modified: false,
            display_name_or_id: "ghost".into(),
        };
        assert!(missing.not_found);
        assert_eq!(missing.display_name_or_id, missing.id);
        let missing_group = ProfileDto {
            kind: "group".into(),
            id: "ghost-g".into(),
            name: "ghost-g".into(),
            display_name: String::new(),
            portrait: String::new(),
            not_found: true,
            not_modified: false,
            display_name_or_id: "ghost-g".into(),
        };
        assert!(missing_group.not_found);
        assert_eq!(missing_group.kind, "group");
    }
}
