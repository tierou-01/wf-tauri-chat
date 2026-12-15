// WF-CUSTOM: Batch C2 tester 独立验证补充用例（任务书 7 方向） [2026-12]
// 独立性声明：不信任既有用例（contract_ipc.rs / c1_independent.rs），全部断言独立重写；
// 只调用公开 API 与 tests/common 的 mock broker，不改 src/、docs/、scripts/。
// 方向 → 用例映射：
//   D1 DTO serde 边界：d1_u64_boundary_round_trip_string_form、d1_u64_string_error_paths_rejected、
//      d1_f64_precision_justifies_string_form、d1_conn_state_dto_six_state_json_snapshot、
//      d1_conn_state_dto_deserialize_error_paths、d1_msg_received_dto_serde_round_trip_u64_max、
//      d1_msg_failed_log_error_serde_round_trip
//   D2 IpcError 语义码：d2_ipc_error_maps_every_im_error_variant、d2_ipc_error_server_catalog_and_codeset、
//      d2_ipc_error_serde_round_trip
//   D3 状态迁移矩阵对抗：d3_legal_full_path_traversal_and_dto_projection、
//      d3_dispatcher_rofl_kicked_is_terminal_no_resurrection、
//      pin_c2_01_set_conn_should_reject_illegal_transitions（C2-01 收口后翻转为常跑）
//   D4 events 常量：d4_event_names_byte_and_char_exact、d4_ipc_event_payload_json_round_trip_all_variants
//   D5 headless 退出码：d5_exit_code_reference_matrix、d5_headless_usage_errors_exit6
//   D6 gen-golden --check：d6_gen_golden_check_exit0_three_idempotent_lines（只读，不改 scripts）
//   D7 live/headless skip：d7_headless_no_credentials_exit2_hint_without_leak、
//      d7_headless_login_network_unreachable_exit4_no_leak、
//      d7_headless_login_app_server_error_exit3_no_leak（顺带实测退出码 3/4）
// 凭据纪律：全部使用 SYNTH- 合成值；子进程凭据经 Command::env 注入（不落盘、不改父进程环境）。
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use httpmock::prelude::*;
use serde_json::json;
use tokio::process::Command as TokCommand;
use tokio::time::timeout;

#[path = "../common/mod.rs"]
mod common;

use common::{BrokerConfig, MockBroker, test_connect_opts};
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::error::{AuthError, ImError, server_message};
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::send::Sent;
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::ipc::commands::{self, IpcError};
use wf_tauri_chat_lib::ipc::dto::{
    ConnStateDto, ConversationDto, LogErrorDto, MessageContentDto, MsgFailedDto, MsgReceivedDto,
    MsgSentDto, string_to_u64, u64_to_string,
};
use wf_tauri_chat_lib::ipc::events::{
    CONN_STATE, IpcEvent, LOG_ERROR, MSG_FAILED, MSG_RECEIVED, MSG_SENT,
};
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};

// ---------------------------------------------------------------------------
// 通用辅助（独立重写，不复用既有用例断言）
// ---------------------------------------------------------------------------

const TWO_POW_62_PLUS_1: u64 = 4611686018427387905;
const TWO_POW_63: u64 = 9223372036854775808;

fn synthetic_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user-0001".to_string(),
        token: "SYNTH-token".to_string(),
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

/// 未触网的内存会话（仅用于状态矩阵/DTO 投影；不发起任何网络请求）。
fn synthetic_session() -> ImSession {
    ImSession::new(
        MqttClient::new(),
        "SYNTH-secret".to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login("SYNTH-secret"),
    )
}

// ---------------------------------------------------------------------------
// D1 DTO serde 边界
// ---------------------------------------------------------------------------

/// u64 四个边界值（0 / 2^62+1 / 2^63 / u64::MAX）的 string 形态往返。
#[test]
fn d1_u64_boundary_round_trip_string_form() {
    let boundaries = [0u64, TWO_POW_62_PLUS_1, TWO_POW_63, u64::MAX];
    let expected = [
        "0",
        "4611686018427387905",
        "9223372036854775808",
        "18446744073709551615",
    ];
    for (value, text) in boundaries.into_iter().zip(expected) {
        assert_eq!(u64_to_string(value), text, "u64_to_string({value})");
        assert_eq!(string_to_u64(text), Some(value), "string_to_u64({text})");
        // msg/sent 载荷形态：serde 序列化后仍为 string，且可无损还原
        let dto = MsgSentDto::from(Sent {
            message_id: value,
            server_timestamp: i64::MAX,
        });
        let json = serde_json::to_string(&dto).expect("MsgSentDto 应可序列化");
        assert!(
            json.contains(&format!("\"message_id\":\"{text}\"")),
            "message_id 必须为 string，实际 {json}"
        );
        let back: MsgSentDto = serde_json::from_str(&json).expect("MsgSentDto 应可反序列化");
        assert_eq!(back.message_id, text);
        assert_eq!(string_to_u64(&back.message_id), Some(value));
    }
}

/// 非法字符串输入的错误路径：负数/超长（溢出）/非数字/空白/杂缀一律 None，不 panic。
#[test]
fn d1_u64_string_error_paths_rejected() {
    let bad_inputs = [
        "-1",
        "-0",
        "18446744073709551616",       // 2^64，恰好溢出
        "99999999999999999999999999", // 超长数字串
        "abc",
        "",
        " 5",
        "5 ",
        "5x",
        "0x10",
        "1.0",
        "１２３", // 全角数字
        "+5abc",
    ];
    for bad in bad_inputs {
        assert_eq!(string_to_u64(bad), None, "非法输入应返回 None: {bad:?}");
    }
}

/// 契约依据复核：2^62+1 / 2^63+1 经 f64 往返即失真，string 形态无损。
#[test]
fn d1_f64_precision_justifies_string_form() {
    let a = TWO_POW_62_PLUS_1;
    assert_ne!(
        (a as f64) as u64,
        a,
        "2^62+1 经 f64 应失真（JS Number 不安全）"
    );
    let b = TWO_POW_63 + 1;
    assert_ne!((b as f64) as u64, b, "2^63+1 经 f64 应失真");
    assert_eq!(
        string_to_u64(&u64_to_string(a)),
        Some(a),
        "string 形态应无损"
    );
    assert_eq!(
        string_to_u64(&u64_to_string(b)),
        Some(b),
        "string 形态应无损"
    );
}

/// ConnStateDto 六态序列化快照（attempt 仅 reconnecting 上线；字段顺序冻结）。
#[test]
fn d1_conn_state_dto_six_state_json_snapshot() {
    let cases = [
        (ConnState::Disconnected, "{\"state\":\"disconnected\"}"),
        (ConnState::Connecting, "{\"state\":\"connecting\"}"),
        (ConnState::Connected, "{\"state\":\"connected\"}"),
        (
            ConnState::Reconnecting { attempt: 7 },
            "{\"state\":\"reconnecting\",\"attempt\":7}",
        ),
        (ConnState::Kicked, "{\"state\":\"kicked\"}"),
        (
            ConnState::Unauthenticated,
            "{\"state\":\"unauthenticated\"}",
        ),
    ];
    for (conn, expected) in cases {
        let dto = ConnStateDto::from_conn_state(conn);
        let json = serde_json::to_string(&dto).expect("ConnStateDto 应可序列化");
        assert_eq!(json, expected, "ConnState {conn:?} 序列化快照");
        let back: ConnStateDto = serde_json::from_str(expected).expect("应可反序列化");
        assert_eq!(back, dto, "快照往返应相等");
    }
    // attempt 边界：0 与 u32::MAX
    let zero = ConnStateDto::from_conn_state(ConnState::Reconnecting { attempt: 0 });
    assert_eq!(
        serde_json::to_string(&zero).unwrap(),
        "{\"state\":\"reconnecting\",\"attempt\":0}"
    );
    let max = ConnStateDto::from_conn_state(ConnState::Reconnecting { attempt: u32::MAX });
    assert_eq!(
        serde_json::to_string(&max).unwrap(),
        "{\"state\":\"reconnecting\",\"attempt\":4294967295}"
    );
}

/// ConnStateDto 反序列化错误路径：缺 state / 类型不符 / attempt 越界。
#[test]
fn d1_conn_state_dto_deserialize_error_paths() {
    assert!(
        serde_json::from_str::<ConnStateDto>("{\"attempt\":1}").is_err(),
        "缺 state 应报错"
    );
    assert!(
        serde_json::from_str::<ConnStateDto>("{\"state\":1}").is_err(),
        "state 非字符串应报错"
    );
    assert!(
        serde_json::from_str::<ConnStateDto>("{\"state\":\"connected\",\"attempt\":-1}").is_err(),
        "attempt 负数应报错"
    );
    assert!(
        serde_json::from_str::<ConnStateDto>("{\"state\":\"connected\",\"attempt\":4294967296}")
            .is_err(),
        "attempt 超 u32 应报错"
    );
    assert!(
        serde_json::from_str::<ConnStateDto>("{\"state\":\"connected\",\"attempt\":\"3\"}")
            .is_err(),
        "attempt 字符串形态应报错"
    );
    // 合法缺省：attempt 缺省 -> None
    let dto: ConnStateDto =
        serde_json::from_str("{\"state\":\"connected\"}").expect("应可反序列化");
    assert_eq!(dto.state, "connected");
    assert_eq!(dto.attempt, None);
}

/// msg/received 载荷完整 serde 往返（u64::MAX message_id + 嵌套 conversation/content）。
#[test]
fn d1_msg_received_dto_serde_round_trip_u64_max() {
    let message = Message {
        conversation: Conversation {
            r#type: 1,
            target: "SYNTH-target-0001".to_string(),
            line: 2,
        },
        from_user: "SYNTH-from".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: "SYNTH-text".to_string(),
            push_content: "SYNTH-push".to_string(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: u64::MAX,
        server_timestamp: i64::MAX,
        to_user: "SYNTH-to".to_string(),
        to: vec!["SYNTH-a".to_string(), "SYNTH-b".to_string()],
    };
    let dto = MsgReceivedDto::from(message);
    let json = serde_json::to_string(&dto).expect("MsgReceivedDto 应可序列化");
    assert!(
        json.contains("\"message_id\":\"18446744073709551615\""),
        "实际 {json}"
    );
    assert!(
        json.contains("\"server_timestamp\":\"9223372036854775807\""),
        "实际 {json}"
    );
    let back: MsgReceivedDto = serde_json::from_str(&json).expect("应可反序列化");
    assert_eq!(back, dto, "serde 往返应相等");
    assert_eq!(string_to_u64(&back.message_id), Some(u64::MAX));
    assert_eq!(back.conversation.target, "SYNTH-target-0001");
    assert_eq!(back.to, vec!["SYNTH-a".to_string(), "SYNTH-b".to_string()]);
}

/// msg/failed 与 log/error 载荷快照与往返（None 字段不上线；code 为 u8 边界）。
#[test]
fn d1_msg_failed_log_error_serde_round_trip() {
    let none = MsgFailedDto {
        message_id: None,
        reason: "SYNTH-reason".to_string(),
        code: None,
    };
    let json = serde_json::to_string(&none).unwrap();
    assert_eq!(json, "{\"reason\":\"SYNTH-reason\"}", "None 字段不应上线");
    let back: MsgFailedDto = serde_json::from_str(&json).unwrap();
    assert_eq!(back, none);

    let full = MsgFailedDto {
        message_id: Some("18446744073709551615".to_string()),
        reason: "SYNTH-reason".to_string(),
        code: Some(250),
    };
    let json = serde_json::to_string(&full).unwrap();
    assert_eq!(
        json,
        "{\"message_id\":\"18446744073709551615\",\"reason\":\"SYNTH-reason\",\"code\":250}"
    );
    let back: MsgFailedDto = serde_json::from_str(&json).unwrap();
    assert_eq!(back, full);

    // code 边界：u8::MAX 合法，256/负数报错
    let max_code = MsgFailedDto {
        message_id: None,
        reason: "SYNTH".to_string(),
        code: Some(255),
    };
    assert_eq!(
        serde_json::to_string(&max_code).unwrap(),
        "{\"reason\":\"SYNTH\",\"code\":255}"
    );
    assert!(serde_json::from_str::<MsgFailedDto>("{\"reason\":\"r\",\"code\":256}").is_err());
    assert!(serde_json::from_str::<MsgFailedDto>("{\"reason\":\"r\",\"code\":-1}").is_err());

    let log = LogErrorDto::error("SYNTH-error");
    let json = serde_json::to_string(&log).unwrap();
    assert_eq!(json, "{\"level\":\"error\",\"message\":\"SYNTH-error\"}");
    let back: LogErrorDto = serde_json::from_str(&json).unwrap();
    assert_eq!(back, log);
}

// ---------------------------------------------------------------------------
// D2 IpcError 语义码
// ---------------------------------------------------------------------------

/// 每个 ImError 变体（含 3 个 AuthError 变体）至少一条映射断言 + 文案形状。
#[test]
fn d2_ipc_error_maps_every_im_error_variant() {
    let cases = [
        (
            ImError::Auth(AuthError::TokenExpired),
            "auth",
            "鉴权失败: token 过期",
        ),
        (
            ImError::Auth(AuthError::BadSecret),
            "auth",
            "鉴权失败: 密钥不匹配",
        ),
        (
            ImError::Auth(AuthError::Kicked),
            "auth",
            "鉴权失败: 被踢下线",
        ),
        (
            ImError::Protocol("SYNTH-p".to_string()),
            "protocol",
            "协议错误: SYNTH-p",
        ),
        (ImError::Server(245), "server", "服务端错误 245"),
        (
            ImError::Transport("SYNTH-t".to_string()),
            "network",
            "传输错误: SYNTH-t",
        ),
        (ImError::Timeout, "timeout", "超时"),
    ];
    for (err, code, message) in cases {
        let ipc = IpcError::from_im_error(&err);
        assert_eq!(ipc.code, code, "{err:?} 应映射为 {code}");
        assert_eq!(ipc.message, message, "{err:?} 文案形状");
        // From trait 与关联函数一致
        let via_from: IpcError = err.into();
        assert_eq!(via_from, ipc, "From<ImError> 应与 from_im_error 一致");
    }
}

/// Server(u8) 全目录映射 + 五语义码集合恰好为 {auth,protocol,server,network,timeout}。
#[test]
fn d2_ipc_error_server_catalog_and_codeset() {
    for code in [0u8, 99, 245, 246, 249, 250, 251, 253, 254, 255] {
        let ipc = IpcError::from_im_error(&ImError::Server(code));
        assert_eq!(ipc.code, "server", "Server({code}) 应映射为 server");
        assert_eq!(ipc.message, format!("服务端错误 {code}"));
    }
    // server_message 冻结文案子集（照抄 wf-cli-chat ERRORS）
    assert_eq!(server_message(245), "用户被封(blocked)");
    assert_eq!(server_message(246), "在对方黑名单(in black list)");
    assert_eq!(server_message(249), "超时");
    assert_eq!(server_message(250), "频率超限");
    assert_eq!(server_message(251), "参数非法");
    assert_eq!(server_message(253), "不存在");
    assert_eq!(server_message(254), "未实现(not implement)");
    assert_eq!(server_message(99), "服务端错误", "未知码走兜底文案");

    let variants = [
        ImError::Auth(AuthError::TokenExpired),
        ImError::Auth(AuthError::BadSecret),
        ImError::Auth(AuthError::Kicked),
        ImError::Protocol("SYNTH".to_string()),
        ImError::Server(245),
        ImError::Transport("SYNTH".to_string()),
        ImError::Timeout,
    ];
    let codes: BTreeSet<String> = variants
        .iter()
        .map(|err| IpcError::from_im_error(err).code)
        .collect();
    let expected: BTreeSet<String> = ["auth", "network", "protocol", "server", "timeout"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(codes, expected, "语义码集合应恰好为五码，不多不少");
}

/// IpcError serde 往返（code/message 形状跨 IPC 稳定）。
#[test]
fn d2_ipc_error_serde_round_trip() {
    let ipc = IpcError::from_im_error(&ImError::Server(250));
    let json = serde_json::to_string(&ipc).expect("IpcError 应可序列化");
    assert_eq!(json, "{\"code\":\"server\",\"message\":\"服务端错误 250\"}");
    let back: IpcError = serde_json::from_str(&json).expect("应可反序列化");
    assert_eq!(back, ipc);
}

// ---------------------------------------------------------------------------
// D3 状态迁移矩阵对抗
// ---------------------------------------------------------------------------

/// 合法全路径遍历：每步 set_conn 生效且 IPC DTO 投影（含快照 JSON）一致。
#[test]
fn d3_legal_full_path_traversal_and_dto_projection() {
    let session = synthetic_session();
    let legal_path = [
        (ConnState::Disconnected, "{\"state\":\"disconnected\"}"),
        (ConnState::Connecting, "{\"state\":\"connecting\"}"),
        (ConnState::Connected, "{\"state\":\"connected\"}"),
        (
            ConnState::Reconnecting { attempt: 1 },
            "{\"state\":\"reconnecting\",\"attempt\":1}",
        ),
        (
            ConnState::Reconnecting { attempt: 2 },
            "{\"state\":\"reconnecting\",\"attempt\":2}",
        ),
        (ConnState::Connected, "{\"state\":\"connected\"}"),
        (ConnState::Kicked, "{\"state\":\"kicked\"}"),
        (ConnState::Disconnected, "{\"state\":\"disconnected\"}"),
        (
            ConnState::Unauthenticated,
            "{\"state\":\"unauthenticated\"}",
        ),
    ];
    for (step, expected_json) in legal_path {
        session.set_conn(step);
        assert_eq!(session.state().conn, step, "合法迁移 {step:?} 应生效");
        let dto = commands::connection_state_reply(session.state().conn);
        assert_eq!(
            serde_json::to_string(&dto).unwrap(),
            expected_json,
            "状态 {step:?} 的 IPC 投影快照"
        );
    }
}

/// 分发器级对抗：ROFL 后 Kicked 为终态——分发器退出、不再产生任何事件、状态不被复活。
#[tokio::test]
async fn d3_dispatcher_rofl_kicked_is_terminal_no_resurrection() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let secret = "SYNTH-secret";
    let session = Arc::new(ImSession::new(
        client,
        secret.to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login(secret),
    ));
    let events = session.take_events().await;
    let (dispatcher, mut rx) = PushDispatcher::new(Arc::clone(&session), events);
    let handle = tokio::spawn(dispatcher.run());

    // 消化建连期首事件（State(Connected)）；无事件也放行，以 session.state() 为准
    let _ = timeout(Duration::from_secs(2), rx.recv()).await;
    assert_eq!(
        session.state().conn,
        ConnState::Connected,
        "建连后应为 Connected"
    );

    // ROFL 被踢：Kicked 事件 + 状态 Kicked
    broker.publish("ROFL", b"SYNTH-kick-reason");
    let kicked = timeout(Duration::from_secs(2), async {
        loop {
            match rx.recv().await {
                Some(PushEvent::Kicked(reason)) => break reason,
                Some(_) => continue,
                None => panic!("事件通道在 Kicked 前关闭"),
            }
        }
    })
    .await
    .expect("ROFL 后应收到 Kicked 事件");
    assert_eq!(kicked, "SYNTH-kick-reason", "ROFL 原因串应原样保留");
    assert_eq!(session.state().conn, ConnState::Kicked);

    // 分发器应在 ROFL 后退出（终态语义）
    timeout(Duration::from_secs(2), handle)
        .await
        .expect("分发器应在 ROFL 后 2s 内退出")
        .expect("分发器 run 不应 panic");

    // 终态不被复活：无后续事件（尤其不得出现 State(Connected)），状态保持 Kicked
    match timeout(Duration::from_millis(300), rx.recv()).await {
        Err(_) => {}   // 观察窗口内无事件
        Ok(None) => {} // 通道关闭（分发器已退出）
        Ok(Some(event)) => panic!("ROFL 终态后不应再有事件: {event:?}"),
    }
    assert_eq!(session.state().conn, ConnState::Kicked, "Kicked 应为终态");
    assert!(!session.is_connected().await, "ROFL 后传输应已断开");
}

/// C2-01 收口（任务书方向3）：set_conn 迁移白名单校验——非法迁移拒绝且原状态保持。
/// 本用例已由「钉住缺陷」翻转为常跑回归（Batch C2 修复后移除 #[ignore]）。
#[test]
fn pin_c2_01_set_conn_should_reject_illegal_transitions() {
    let session = synthetic_session();
    // 非法迁移 1：Kicked→Connected 不经重连
    assert!(
        session.set_conn(ConnState::Kicked),
        "Connected→Kicked（ROFL）应被接受"
    );
    assert!(
        !session.set_conn(ConnState::Connected),
        "Kicked→Connected 不经重连应被拒绝（返回 false）"
    );
    assert_eq!(
        session.state().conn,
        ConnState::Kicked,
        "Kicked→Connected 不经重连应被拒绝"
    );
    // 非法迁移 2：Disconnected→Connected 直跳（未经 Connecting）
    assert!(
        session.set_conn(ConnState::Disconnected),
        "Kicked→Disconnected（disconnect）应被接受"
    );
    assert!(
        !session.set_conn(ConnState::Connected),
        "Disconnected→Connected 直跳应被拒绝（返回 false）"
    );
    assert_eq!(
        session.state().conn,
        ConnState::Disconnected,
        "Disconnected→Connected 直跳应被拒绝"
    );
}

// ---------------------------------------------------------------------------
// D4 events 常量
// ---------------------------------------------------------------------------

/// 五事件名逐字节 + 逐字符断言（防拼写漂移），且五常量互异。
#[test]
fn d4_event_names_byte_and_char_exact() {
    let expected = [
        (CONN_STATE, "conn/state"),
        (MSG_RECEIVED, "msg/received"),
        (MSG_SENT, "msg/sent"),
        (MSG_FAILED, "msg/failed"),
        (LOG_ERROR, "log/error"),
    ];
    for (actual, want) in expected {
        assert_eq!(actual, want, "事件名应与冻结契约一致");
        assert_eq!(actual.as_bytes(), want.as_bytes(), "事件名逐字节不一致");
        let a: Vec<char> = actual.chars().collect();
        let e: Vec<char> = want.chars().collect();
        assert_eq!(a.len(), e.len(), "事件名长度漂移");
        for (i, (ca, ce)) in a.iter().zip(e.iter()).enumerate() {
            assert_eq!(ca, ce, "事件名第 {i} 字符漂移");
        }
    }
    let names = [CONN_STATE, MSG_RECEIVED, MSG_SENT, MSG_FAILED, LOG_ERROR];
    for i in 0..names.len() {
        for j in (i + 1)..names.len() {
            assert_ne!(names[i], names[j], "事件名常量应互异");
        }
    }
}

/// IpcEvent 五变体：name() 与常量一致、payload_json 为 {event,payload} 形状、serde 往返。
#[test]
fn d4_ipc_event_payload_json_round_trip_all_variants() {
    let events = [
        (
            IpcEvent::ConnState(ConnStateDto {
                state: "reconnecting".to_string(),
                attempt: Some(3),
            }),
            CONN_STATE,
        ),
        (
            IpcEvent::MsgReceived(MsgReceivedDto {
                message_id: "18446744073709551615".to_string(),
                conversation: ConversationDto {
                    conv_type: 1,
                    target: "SYNTH-target-0001".to_string(),
                    line: 2,
                },
                from_user: "SYNTH-from".to_string(),
                content: MessageContentDto {
                    content_type: 0,
                    searchable_content: "SYNTH-text".to_string(),
                    push_content: "SYNTH-push".to_string(),
                    persist_flag: 3,
                },
                server_timestamp: "9223372036854775807".to_string(),
                to_user: "SYNTH-to".to_string(),
                to: vec!["SYNTH-a".to_string()],
            }),
            MSG_RECEIVED,
        ),
        (
            IpcEvent::MsgSent(MsgSentDto {
                message_id: "4611686018427387905".to_string(),
                timestamp: "1760000000".to_string(),
            }),
            MSG_SENT,
        ),
        (
            IpcEvent::MsgFailed(MsgFailedDto {
                message_id: Some("42".to_string()),
                reason: "SYNTH-reason".to_string(),
                code: Some(250),
            }),
            MSG_FAILED,
        ),
        (
            IpcEvent::LogError(LogErrorDto::error("SYNTH-error")),
            LOG_ERROR,
        ),
    ];
    for (event, expected_name) in events {
        assert_eq!(event.name(), expected_name, "name() 应与常量一致");
        let json = event.payload_json().expect("payload_json 不应失败");
        assert!(
            json.starts_with("{\"event\":\"") && json.contains("\",\"payload\":{"),
            "payload_json 应为 {{event,payload}} 形状：{json}"
        );
        let back: IpcEvent = serde_json::from_str(&json).expect("应可反序列化");
        assert_eq!(back, event, "IpcEvent serde 往返应相等");
    }

    // MsgSent 全串快照（字段顺序 + 相邻标签形状冻结）
    let sent = IpcEvent::MsgSent(MsgSentDto {
        message_id: "18446744073709551615".to_string(),
        timestamp: "9223372036854775808".to_string(),
    });
    assert_eq!(
        sent.payload_json().unwrap(),
        "{\"event\":\"msg/sent\",\"payload\":{\"message_id\":\"18446744073709551615\",\"timestamp\":\"9223372036854775808\"}}"
    );

    // 反序列化错误路径：未知事件名 / 缺 payload / 缺 event
    assert!(
        serde_json::from_str::<IpcEvent>("{\"event\":\"msg/unknown\",\"payload\":{}}").is_err()
    );
    assert!(serde_json::from_str::<IpcEvent>("{\"event\":\"msg/sent\"}").is_err());
    assert!(serde_json::from_str::<IpcEvent>("{\"payload\":{}}").is_err());
}

// ---------------------------------------------------------------------------
// D5 headless 退出码（真实进程实测 + 参照矩阵）
// ---------------------------------------------------------------------------

/// wf-headless 单次运行结果。
struct HeadlessRun {
    code: i32,
    stdout: String,
    stderr: String,
}

/// 运行 wf-headless（CARGO_BIN_EXE 编译期注入路径，不嵌套 cargo）。
/// 超时保护：60s 未退出则杀掉并 panic；kill_on_drop 兜底防泄漏。
/// 环境纪律：env_clear 后仅注入 HOME/PATH 与显式给出的变量，凭据只进子进程。
async fn run_headless(
    home: &std::path::Path,
    extra_envs: &[(&str, String)],
    args: &[&str],
) -> HeadlessRun {
    let mut cmd = TokCommand::new(env!("CARGO_BIN_EXE_wf-headless"));
    cmd.args(args)
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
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
        .expect("wf-headless 应在 60s 内退出（超时保护）")
        .expect("wf-headless wait_with_output");
    HeadlessRun {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// 退出码参照矩阵（headless.rs 头注释冻结契约：0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 存储 / 6 用法）。
/// headless 的 exit_code 为 bin crate 私有函数无法直接链接，此处以 IpcError 语义码为桥：
/// auth→2、protocol/server→3、network/timeout→4；2/3/4/5 四档另由真实进程用例实测。
#[test]
fn d5_exit_code_reference_matrix() {
    let exit_by_code = |code: &str| match code {
        "auth" => 2u8,
        "protocol" | "server" => 3,
        "network" | "timeout" => 4,
        other => panic!("未知语义码 {other} 不应出现在映射中"),
    };
    let cases = [
        (ImError::Auth(AuthError::TokenExpired), 2),
        (ImError::Auth(AuthError::BadSecret), 2),
        (ImError::Auth(AuthError::Kicked), 2),
        (ImError::Protocol("SYNTH".to_string()), 3),
        (ImError::Server(245), 3),
        (ImError::Server(255), 3),
        (ImError::Transport("SYNTH".to_string()), 4),
        (ImError::Timeout, 4),
    ];
    for (err, expected) in cases {
        let ipc = IpcError::from_im_error(&err);
        assert_eq!(
            exit_by_code(&ipc.code),
            expected,
            "{err:?} 语义码 {} 应对应退出码 {expected}",
            ipc.code
        );
    }
}

/// 用法错误路径：无参数 / 未知子命令 → 退出码 6 + 用法提示（M2-T18：5 改为存储错误）。
#[tokio::test]
async fn d5_headless_usage_errors_exit6() {
    let home = tempfile::tempdir().expect("tempdir");
    let no_args = run_headless(home.path(), &[], &[]).await;
    assert_eq!(
        no_args.code, 6,
        "无参数应退出码 6：stderr={}",
        no_args.stderr
    );
    assert!(
        no_args.stderr.contains("用法"),
        "应打印用法：{}",
        no_args.stderr
    );
    assert!(
        no_args.stderr.contains("退出码"),
        "用法应说明退出码契约：{}",
        no_args.stderr
    );

    let bad = run_headless(home.path(), &[], &["bogus"]).await;
    assert_eq!(bad.code, 6, "未知子命令应退出码 6：stderr={}", bad.stderr);
    assert!(
        bad.stderr.contains("未知子命令") && bad.stderr.contains("bogus"),
        "应回显未知子命令名：{}",
        bad.stderr
    );
    assert!(
        !bad.stdout.contains("login ok"),
        "用法错误不应产生成功输出：{}",
        bad.stdout
    );
}

// ---------------------------------------------------------------------------
// D6 gen-golden --check（只读验证，不改 scripts）
// ---------------------------------------------------------------------------

/// 解析可用的 node 解释器：WF_TEST_NODE 优先，其次本机已知安装路径。
/// PATH 上的 node 可能是会挂起的包装器，故不做 PATH 兜底；全部未命中则返回 None（用例跳过）。
async fn resolve_node() -> Option<PathBuf> {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(path) = std::env::var("WF_TEST_NODE") {
        if !path.is_empty() {
            candidates.push(PathBuf::from(path));
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        candidates.push(PathBuf::from(home).join("opt/node-v20.20.2-linux-x64/bin/node"));
    }
    candidates.push(PathBuf::from("/opt/wf-cli-chat/runtime/node/bin/node"));
    candidates.push(PathBuf::from(
        "/data1/dev/toolchains/node-v24.10.0/bin/node",
    ));
    for candidate in candidates {
        if !candidate.exists() {
            continue;
        }
        // 探活：--version 10s 内必须成功返回（防挂起包装器）
        let probe = timeout(
            Duration::from_secs(10),
            TokCommand::new(&candidate)
                .arg("--version")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .output(),
        )
        .await;
        if matches!(probe, Ok(Ok(out)) if out.status.success()) {
            return Some(candidate);
        }
    }
    None
}

/// gen-golden --check 在当前仓库状态应 exit 0，且输出含 aes/pb/mqtt 三段幂等通过字样。
/// 只读验证：--check 模式不写盘（writeFixture 在 check 分支只比较）。
#[tokio::test]
async fn d6_gen_golden_check_exit0_three_idempotent_lines() {
    let Some(node) = resolve_node().await else {
        eprintln!("跳过：未找到可用 node 解释器（可设 WF_TEST_NODE 指定路径）");
        return;
    };
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../scripts/gen-golden.mjs")
        .canonicalize()
        .expect("scripts/gen-golden.mjs 应存在");
    let output = timeout(
        Duration::from_secs(120),
        TokCommand::new(&node)
            .arg(&script)
            .arg("--check")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("gen-golden --check 应在 120s 内退出（超时保护）")
    .expect("spawn node");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        output.status.success(),
        "--check 应 exit 0：stdout={stdout} stderr={stderr}"
    );
    for label in ["aes", "pb", "mqtt"] {
        assert!(
            stdout.contains(&format!("幂等检查通过（{label}）")),
            "输出应含 {label} 段幂等通过字样：{stdout}"
        );
    }
    assert!(
        !stderr.contains("幂等检查失败"),
        "stderr 不应出现幂等失败：{stderr}"
    );
}

// ---------------------------------------------------------------------------
// D7 live/headless skip 路径（无凭据/错误路径实测，凭据全部 SYNTH- 合成值）
// ---------------------------------------------------------------------------

/// 无凭据时 headless login → 退出码 2，提示给出注入办法且不含任何凭据内容。
#[tokio::test]
async fn d7_headless_no_credentials_exit2_hint_without_leak() {
    let home = tempfile::tempdir().expect("tempdir");
    let run = run_headless(home.path(), &[], &["login"]).await;
    assert_eq!(
        run.code, 2,
        "无凭据 login 应退出码 2：stderr={}",
        run.stderr
    );
    assert!(
        run.stderr.contains("未提供凭据"),
        "应提示缺凭据：{}",
        run.stderr
    );
    assert!(
        run.stderr.contains("WF_TEST_MOBILE") && run.stderr.contains("WF_TEST_PASSWORD"),
        "提示应给出凭据注入办法：{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains("SYNTH-") && !run.stdout.contains("SYNTH-"),
        "提示不得含凭据内容：stderr={} stdout={}",
        run.stderr,
        run.stdout
    );
    assert!(
        run.stdout.trim().is_empty(),
        "失败路径 stdout 不应有输出（token 不下发）：{}",
        run.stdout
    );
}

/// 凭据存在但 app-server 网络不可达 → 退出码 4，错误输出不回显凭据。
#[tokio::test]
async fn d7_headless_login_network_unreachable_exit4_no_leak() {
    let home = tempfile::tempdir().expect("tempdir");
    // 占位后立即释放：得到一个当前必然拒绝连接的本地端口
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);

    let mobile = "SYNTH-mobile-0001".to_string();
    let password = "SYNTH-pass-0001".to_string();
    let envs = [
        ("WF_APP_SERVER", format!("http://127.0.0.1:{port}")),
        ("WF_TEST_MOBILE", mobile.clone()),
        ("WF_TEST_PASSWORD", password.clone()),
    ];
    let run = run_headless(home.path(), &envs, &["login"]).await;
    assert_eq!(
        run.code, 4,
        "网络不可达应退出码 4：stderr={} stdout={}",
        run.stderr, run.stdout
    );
    assert!(
        run.stderr.contains("login failed"),
        "应输出失败原因：{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains(&mobile) && !run.stderr.contains(&password),
        "错误输出不得回显凭据：{}",
        run.stderr
    );
    assert!(
        !run.stdout.contains(&mobile) && !run.stdout.contains(&password),
        "stdout 不得回显凭据：{}",
        run.stdout
    );
}

/// app-server 业务错误（code!=0）→ 退出码 3（协议错误），错误输出不回显凭据。
#[tokio::test]
async fn d7_headless_login_app_server_error_exit3_no_leak() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 6,
            "message": "SYNTH-bad",
            "result": null
        }));
    });
    let home = tempfile::tempdir().expect("tempdir");
    let mobile = "SYNTH-mobile-0002".to_string();
    let password = "SYNTH-pass-0002".to_string();
    let envs = [
        ("WF_APP_SERVER", server.base_url()),
        ("WF_TEST_MOBILE", mobile.clone()),
        ("WF_TEST_PASSWORD", password.clone()),
    ];
    let run = run_headless(home.path(), &envs, &["login"]).await;
    assert_eq!(
        run.code, 3,
        "app-server 业务错误应退出码 3：stderr={} stdout={}",
        run.stderr, run.stdout
    );
    assert!(
        run.stderr.contains("协议错误") && run.stderr.contains("code=6"),
        "应输出协议错误与业务码：{}",
        run.stderr
    );
    mock.assert();
    assert!(
        !run.stderr.contains(&mobile) && !run.stderr.contains(&password),
        "错误输出不得回显凭据：{}",
        run.stderr
    );
    assert!(
        !run.stdout.contains(&mobile) && !run.stdout.contains(&password),
        "stdout 不得回显凭据：{}",
        run.stdout
    );
}
