// WF-CUSTOM: T8 IPC DTO/事件/命令契约用例（u64->string 黄金、状态迁移矩阵、命令层形状） [M1-C2]
#[path = "../common/mod.rs"]
mod common;

use httpmock::prelude::*;
use serde_json::json;

use common::{BrokerConfig, MockBroker, synthetic_token, test_connect_opts};
use wf_tauri_chat_lib::config::{Config, PLATFORM_LINUX};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::error::{AuthError, ImError};
use wf_tauri_chat_lib::im::send::Sent;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::ipc::commands::{
    self, IpcError, SendTextArgs, list_conversations, list_messages, mark_read, profile_counts,
    set_flags, total_unread,
};
use wf_tauri_chat_lib::ipc::dto::{
    ConnStateDto, ConversationRowDto, LogErrorDto, MsgFailedDto, MsgReceivedDto, MsgSentDto,
    ProfileCountDto, ProfileUpdatedDto, StoredMessageDto, UnreadDto, string_to_u64, u64_to_string,
};
use wf_tauri_chat_lib::ipc::events::{
    CONN_STATE, CONVERSATION_UPDATED, IpcEvent, LOG_ERROR, MSG_FAILED, MSG_RECEIVED, MSG_SENT,
    MSG_STORED, PROFILE_UPDATED,
};
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};
use wf_tauri_chat_lib::store::conversation::{ConversationRow, ConversationStore};
use wf_tauri_chat_lib::store::cred::Cred;
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::message::{MessageStore, MsgStatus, StoredMessage};

fn test_config(app_server: String, im_port: u16) -> Config {
    Config {
        app_server,
        im_host: "127.0.0.1".to_string(),
        im_port,
        platform: PLATFORM_LINUX,
        client_id_prefix: "wftauri".to_string(),
        aes_key_len: 16,
    }
}

fn synthetic_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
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

/// 黄金断言：message_id=2^62+1 序列化为十进制字符串 "4611686018427387905"。
#[test]
fn dto_message_id_is_string_golden() {
    let message = Message {
        conversation: Conversation {
            r#type: 1,
            target: "SYNTH-user".to_string(),
            line: 0,
        },
        from_user: "SYNTH-user".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: "SYNTH-text".to_string(),
            ..MessageContent::default()
        },
        message_id: 4611686018427387905,
        server_timestamp: 1760000000,
        to_user: "SYNTH-to".to_string(),
        to: Vec::new(),
    };
    let dto = MsgReceivedDto::from(message);
    let json = serde_json::to_string(&dto).expect("MsgReceivedDto 应可序列化");
    assert!(
        json.contains("\"message_id\":\"4611686018427387905\""),
        "message_id 必须为 string，实际 {json}"
    );
    assert!(
        json.contains("\"server_timestamp\":\"1760000000\""),
        "server_timestamp 必须为 string，实际 {json}"
    );
}

/// u64::MAX / 0 也必须是十进制字符串（JS Number 精度安全）。
#[test]
fn dto_u64_max_and_zero_are_strings() {
    let max = MsgSentDto::from(Sent {
        message_id: u64::MAX,
        server_timestamp: i64::MAX,
    });
    assert_eq!(max.message_id, "18446744073709551615");
    assert_eq!(max.timestamp, "9223372036854775807");
    let zero = MsgSentDto::from(Sent {
        message_id: 0,
        server_timestamp: 0,
    });
    assert_eq!(zero.message_id, "0");
    assert_eq!(zero.timestamp, "0");
}

/// 状态迁移矩阵：六种 ConnState 的 IPC 形状（reconnecting 带 attempt）。
#[test]
fn dto_conn_state_mapping_covers_all_variants() {
    let cases = [
        (ConnState::Disconnected, "disconnected", None),
        (ConnState::Connecting, "connecting", None),
        (ConnState::Connected, "connected", None),
        (
            ConnState::Reconnecting { attempt: 3 },
            "reconnecting",
            Some(3),
        ),
        (ConnState::Kicked, "kicked", None),
        (ConnState::Unauthenticated, "unauthenticated", None),
    ];
    for (conn, state, attempt) in cases {
        let dto = ConnStateDto::from_conn_state(conn);
        assert_eq!(dto.state, state, "ConnState {conn:?}");
        assert_eq!(dto.attempt, attempt, "ConnState {conn:?}");
    }
}

/// msg/failed 的 None 字段不上线（前端按缺省处理）。
#[test]
fn dto_msg_failed_omits_none_fields() {
    let dto = MsgFailedDto {
        message_id: None,
        reason: "SYNTH-fail".to_string(),
        code: None,
    };
    let json = serde_json::to_string(&dto).expect("MsgFailedDto 应可序列化");
    assert!(!json.contains("message_id"), "None 不应上线，实际 {json}");
    assert!(!json.contains("code"), "None 不应上线，实际 {json}");
    assert!(json.contains("\"reason\":\"SYNTH-fail\""), "实际 {json}");

    let dto = MsgFailedDto {
        message_id: Some("42".to_string()),
        reason: "SYNTH-fail".to_string(),
        code: Some(245),
    };
    let json = serde_json::to_string(&dto).expect("MsgFailedDto 应可序列化");
    assert!(json.contains("\"message_id\":\"42\""), "实际 {json}");
    assert!(json.contains("\"code\":245"), "实际 {json}");
}

/// log/error 负载形状（level/message）。
#[test]
fn dto_log_error_shape() {
    let dto = LogErrorDto::error("SYNTH-error");
    assert_eq!(dto.level, "error");
    assert_eq!(dto.message, "SYNTH-error");
    let json = serde_json::to_string(&dto).expect("LogErrorDto 应可序列化");
    assert!(json.contains("\"level\":\"error\""), "实际 {json}");
    assert!(json.contains("\"message\":\"SYNTH-error\""), "实际 {json}");
}

/// 事件名常量与冻结 §3 ipc::events 五事件一致。
#[test]
fn events_names_match_frozen_contract() {
    assert_eq!(CONN_STATE, "conn/state");
    assert_eq!(MSG_RECEIVED, "msg/received");
    assert_eq!(MSG_SENT, "msg/sent");
    assert_eq!(MSG_FAILED, "msg/failed");
    assert_eq!(LOG_ERROR, "log/error");
}

/// IpcEvent 序列化为 {event,payload}，事件名与负载字段正确。
#[test]
fn events_enum_serializes_name_and_payload() {
    let event = IpcEvent::MsgSent(MsgSentDto {
        message_id: "4611686018427387905".to_string(),
        timestamp: "1760000000".to_string(),
    });
    assert_eq!(event.name(), MSG_SENT);
    let json = event.payload_json().expect("IpcEvent 应可序列化");
    assert!(json.contains("\"event\":\"msg/sent\""), "实际 {json}");
    assert!(
        json.contains("\"message_id\":\"4611686018427387905\""),
        "实际 {json}"
    );
}

/// 命令层错误码语义化（auth/protocol/server/network/timeout）。
#[test]
fn commands_error_mapping_is_semantic() {
    let cases = [
        (ImError::Auth(AuthError::TokenExpired), "auth"),
        (ImError::Auth(AuthError::BadSecret), "auth"),
        (ImError::Auth(AuthError::Kicked), "auth"),
        (ImError::Protocol("SYNTH".to_string()), "protocol"),
        (ImError::Server(245), "server"),
        (ImError::Transport("SYNTH".to_string()), "network"),
        (ImError::Timeout, "timeout"),
    ];
    for (err, code) in cases {
        let ipc = IpcError::from_im_error(&err);
        assert_eq!(ipc.code, code, "实际 {ipc:?}");
    }
}

/// 64 位字符串 <-> u64 往返；非法值返回 None（不 panic）。
#[test]
fn dto_string_to_u64_round_trip() {
    assert_eq!(
        string_to_u64("4611686018427387905"),
        Some(4611686018427387905)
    );
    assert_eq!(string_to_u64("18446744073709551615"), Some(u64::MAX));
    assert_eq!(string_to_u64("not-a-number"), None);
    assert_eq!(string_to_u64(""), None);
    assert_eq!(u64_to_string(4611686018427387905), "4611686018427387905");
}

/// 纯函数 connection_state_reply 与 ConnStateDto 一致。
#[test]
fn commands_connection_state_reply_is_pure() {
    let dto = commands::connection_state_reply(ConnState::Reconnecting { attempt: 2 });
    assert_eq!(dto.state, "reconnecting");
    assert_eq!(dto.attempt, Some(2));
}

/// login 命令：httpmock 断言 /login_pwd 并返回 userId/userName（token 不下发）。
#[tokio::test]
async fn commands_login_returns_user_id_and_name() {
    let server = MockServer::start();
    let token = synthetic_token("SYNTH-strToken", "SYNTH-secret", "SYNTH-db");
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {
                "userId": "SYNTH-user",
                "token": token,
                "userName": "SYNTH-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let cfg = test_config(server.base_url(), 1883);
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let reply = commands::login(&cfg, &cred).await.expect("login 应成功");
    assert_eq!(reply.user_id, "SYNTH-user");
    assert_eq!(reply.user_name, "SYNTH-name");
    mock.assert();
}

/// login 命令：app-server 非 0 code -> IPC protocol 错误。
#[tokio::test]
async fn commands_login_maps_app_server_error_to_protocol() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 6,
            "message": "SYNTH-bad",
            "result": null
        }));
    });
    let cfg = test_config(server.base_url(), 1883);
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let err = commands::login(&cfg, &cred)
        .await
        .expect_err("login 应失败");
    assert_eq!(err.code, "protocol", "实际 {err:?}");
    mock.assert();
}

/// connect 命令：httpmock 登录 + mock broker CONNACK 尾包 -> 会话与 IPC 回复。
#[tokio::test]
async fn commands_connect_returns_session_and_reply() {
    let server = MockServer::start();
    let token = synthetic_token("SYNTH-strToken", "SYNTH-secret", "SYNTH-db");
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {
                "userId": "SYNTH-user",
                "token": token,
                "userName": "SYNTH-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let payload = ConnectAckPayload {
        msg_head: 42,
        server_time: 1760000000,
        node_addr: "SYNTH-node".to_string(),
        node_port: 1883,
        ..ConnectAckPayload::default()
    };
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: payload.encode(),
        ..BrokerConfig::default()
    })
    .await;
    let cfg = test_config(server.base_url(), broker.addr().port());
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let (session, reply) = commands::connect(&cfg, &cred)
        .await
        .expect("connect 应成功");
    assert_eq!(reply.server_time, "1760000000");
    assert_eq!(reply.last_active_time, "1760000000");
    assert_eq!(session.state().conn, ConnState::Connected);
    assert_eq!(session.connect_ack_payload().msg_head, 42);
    mock.assert();
    session.disconnect().await;
}

/// send_text 命令：MS ack 双 BE64 -> IPC string（message_id=2^62+1 黄金）。
#[tokio::test]
async fn commands_send_text_returns_string_message_id() {
    let secret = "SYNTH-secret";
    let message_id = 4611686018427387905u64;
    let timestamp = 1760000000i64;
    let mut data = Vec::new();
    data.extend_from_slice(&message_id.to_be_bytes());
    data.extend_from_slice(&timestamp.to_be_bytes());
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(&data, secret, aes::current_hour()));
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: extra,
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        secret.to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login(secret),
    );
    let reply = commands::send_text(
        &session,
        SendTextArgs {
            conv_type: 0,
            target: "echo_bot".to_string(),
            text: "SYNTH-text".to_string(),
            line: 0,
        },
    )
    .await
    .expect("send_text 应成功");
    assert_eq!(reply.message_id, "4611686018427387905");
    assert_eq!(reply.timestamp, "1760000000");
    session.disconnect().await;
}

/// get_connection_state 命令：读取会话内存态（connected -> kicked）。
#[tokio::test]
async fn commands_get_connection_state_reads_session_state() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        "SYNTH-secret".to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login("SYNTH-secret"),
    );
    let state = commands::get_connection_state(&session);
    assert_eq!(state.state, "connected");
    session.set_conn(ConnState::Kicked);
    let state = commands::get_connection_state(&session);
    assert_eq!(state.state, "kicked");
    session.disconnect().await;
}

/// disconnect 命令：断开后状态置 disconnected。
#[tokio::test]
async fn commands_disconnect_sets_disconnected_state() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        "SYNTH-secret".to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login("SYNTH-secret"),
    );
    commands::disconnect(&session).await.expect("disconnect");
    assert_eq!(session.state().conn, ConnState::Disconnected);
}

// ---------------------------------------------------------------------------
// M2 IPC 扩展快照（T18：u64→string、事件名、命令层形状）
// ---------------------------------------------------------------------------

fn m2_stored_message(id: u64, target: &str, text: &str, local_ts: i64) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: Some(id),
        conv_type: 0,
        target: target.to_string(),
        line: 0,
        from_user: "SYNTH-peer".to_string(),
        to_user: "SYNTH-user".to_string(),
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

fn m2_conversation_row() -> ConversationRow {
    ConversationRow {
        conv_type: 0,
        target: "echo_bot".to_string(),
        line: 0,
        last_seq: 4611686018427387905,
        last_message_id: 4611686018427387905,
        last_from_user: "SYNTH-peer".to_string(),
        last_content_type: 0,
        last_summary: "SYNTH-text".to_string(),
        last_ts: 1760000000,
        unread: 3,
        top: true,
        mute: false,
        read_seq: 4611686018427387904,
        updated_at: 1760000001,
    }
}

/// 会话行 DTO：64 位字段一律 string（JS Number 精度安全）。
#[test]
fn m2_conversation_row_dto_u64_strings() {
    let dto = ConversationRowDto::from(m2_conversation_row());
    let json = serde_json::to_string(&dto).expect("serialize");
    assert!(json.contains("\"last_seq\":\"4611686018427387905\""));
    assert!(json.contains("\"last_message_id\":\"4611686018427387905\""));
    assert!(json.contains("\"read_seq\":\"4611686018427387904\""));
    assert!(json.contains("\"last_ts\":\"1760000000\""));
    assert!(json.contains("\"updated_at\":\"1760000001\""));
}

/// 历史消息 DTO：seq/message_id/server_ts/local_ts 为 string；message_id 可空。
#[test]
fn m2_stored_message_dto_u64_strings() {
    let mut message = m2_stored_message(4611686018427387905, "echo_bot", "hi", 1760000000);
    message.seq = Some(4611686018427387904);
    let dto = StoredMessageDto::from(message);
    let json = serde_json::to_string(&dto).expect("serialize");
    assert!(json.contains("\"seq\":\"4611686018427387904\""));
    assert!(json.contains("\"message_id\":\"4611686018427387905\""));
    assert!(json.contains("\"server_ts\":\"1760000000\""));
    assert!(json.contains("\"local_ts\":\"1760000000\""));

    let mut placeholder = m2_stored_message(0, "echo_bot", "pending", 1000);
    placeholder.message_id = None;
    placeholder.seq = Some(1);
    let dto = StoredMessageDto::from(placeholder);
    let json = serde_json::to_string(&dto).expect("serialize");
    assert!(
        json.contains("\"message_id\":null"),
        "本地占位 message_id 应为 null"
    );
}

/// M2 事件名与负载形状（conversation/updated、msg/stored、profile/updated）。
#[test]
fn m2_event_names_and_payloads() {
    let row = ConversationRowDto::from(m2_conversation_row());
    let event = IpcEvent::ConversationUpdated(row);
    assert_eq!(event.name(), CONVERSATION_UPDATED);
    let json = event.payload_json().expect("json");
    assert!(json.contains("\"event\":\"conversation/updated\""));

    let message = StoredMessageDto::from(m2_stored_message(7, "echo_bot", "hi", 1000));
    let event = IpcEvent::MsgStored(message);
    assert_eq!(event.name(), MSG_STORED);
    assert!(
        event
            .payload_json()
            .expect("json")
            .contains("\"event\":\"msg/stored\"")
    );

    let profile = ProfileUpdatedDto {
        kind: "user".to_string(),
        ids: vec!["u1".to_string()],
    };
    let event = IpcEvent::ProfileUpdated(profile);
    assert_eq!(event.name(), PROFILE_UPDATED);
    assert!(
        event
            .payload_json()
            .expect("json")
            .contains("\"event\":\"profile/updated\"")
    );
}

/// M2 命令层：list_conversations/list_messages/total_unread/mark_read/set_flags/profile_counts。
#[tokio::test]
async fn m2_commands_roundtrip() {
    let db = Db::open_in_memory().await.expect("open");
    let mut message = m2_stored_message(4611686018427387905, "echo_bot", "hi", 1000);
    let seq = MessageStore::insert(&db, &message)
        .await
        .expect("insert")
        .expect("seq");
    message.seq = Some(seq);
    ConversationStore::apply_message(&db, &message, "SYNTH-user", 1000)
        .await
        .expect("apply");

    let rows = list_conversations(&db, 10, 0).await.expect("list");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].last_message_id, "4611686018427387905");
    assert_eq!(rows[0].unread, 1);

    let page = list_messages(&db, 0, "echo_bot", 0, None, 10)
        .await
        .expect("page");
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.messages[0].seq, seq.to_string());
    assert!(!page.has_more);

    let unread = total_unread(&db).await.expect("unread");
    assert_eq!(unread, UnreadDto { total: 1 });
    mark_read(&db, 0, "echo_bot", 0, seq.to_string())
        .await
        .expect("mark_read");
    assert_eq!(total_unread(&db).await.expect("unread").total, 0);

    set_flags(&db, 0, "echo_bot", 0, Some(true), Some(true))
        .await
        .expect("set_flags");
    let rows = list_conversations(&db, 10, 0).await.expect("list");
    assert!(rows[0].top && rows[0].mute);

    let counts = profile_counts(&db).await.expect("counts");
    assert_eq!(
        counts,
        ProfileCountDto {
            users: 0,
            groups: 0
        }
    );

    // before_seq 非法 -> protocol 错误（不 panic）
    let err = list_messages(&db, 0, "echo_bot", 0, Some("bad".to_string()), 10)
        .await
        .expect_err("非法 beforeSeq");
    assert_eq!(err.code, "protocol");
}
