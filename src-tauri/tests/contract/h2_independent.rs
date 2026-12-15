// WF-CUSTOM: Batch H-part2 T26 E-OBS-1 IPC 层防线固化（后台批量清未读禁复用 mark_read） [2026-12]
// 方向：1 ghost 会话 mark_read Ok no-op 且不写 active_conv（DEF-G-07 防线）；
//       2 真实会话 mark_read 仍清 unread + 置 active（M2 store 语义不变）——固化「批量清未读
//         复用 mark_read 会劫持 active」的副作用，UI 纪律禁止后台批量路径复用本命令。
// 与 g_independent 的 G-IPC-03/04 不重复：本文件只做 H 批收口后的防线回归与文档口径固化。
use wf_tauri_chat_lib::ipc::commands;
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::db::{Db, META_SELF_USER_ID};
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

const SELF: &str = "self-user";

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

/// E-OBS-1 防线 1：ghost 会话 mark_read → Ok no-op，不建会话行、不写 active_conv。
#[tokio::test]
async fn eobs1_ghost_mark_read_no_active_hijack() {
    let db = open_db().await;
    commands::mark_read(&db, 0, "ghost", 0, "1".into())
        .await
        .expect("ghost 会话 mark_read 应 Ok no-op");
    assert!(
        ConversationStore::get(&db, ConvKey::new(0, "ghost", 0))
            .await
            .expect("get")
            .is_none(),
        "不得凭空创建会话行"
    );
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        None,
        "DEF-G-07：ghost 会话 mark_read 不得写 active_conv"
    );
}

/// E-OBS-1 防线 2：真实会话 mark_read 仍清 unread + 置 active（M2 store 语义不变）。
/// 固化副作用：后台批量清未读若复用 mark_read，会把 active 劫持到批量路径的会话——
/// UI 纪律禁止后台批量路径复用本命令（proto-spec §16.1 注记）。
#[tokio::test]
async fn eobs1_bulk_clear_must_not_reuse_mark_read() {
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
    assert_eq!(row.unread, 0, "真实会话 mark_read 清未读");
    assert_eq!(row.read_seq, 2, "read_seq 前进");
    assert_eq!(
        ConversationStore::active(&db).await.expect("active"),
        Some(ConvKey::new(0, "peer-a", 0)),
        "固化副作用：mark_read 置 active——后台批量清未读禁止复用本命令"
    );
}
