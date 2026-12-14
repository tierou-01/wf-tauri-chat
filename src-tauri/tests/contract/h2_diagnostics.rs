// WF-CUSTOM: Batch H-part2 T24 诊断导出包脱敏抽检（H 门禁⑧） [2026-12]
// 断言：导出包无 token/password/secret/credential 字样；uid 类 meta 只记存在性；
// 版本/conn/store/meta 字段齐备；落盘内容可回读为合法 JSON。
use wf_tauri_chat_lib::ipc::diagnostics::{
    build_diagnostics, sanitize_text, write_diagnostics, DiagnosticsInput, StoreStats, REDACTED,
};
use wf_tauri_chat_lib::ipc::dto::ConnStateDto;

fn sample_input() -> DiagnosticsInput {
    DiagnosticsInput {
        version: "0.1.0".to_string(),
        platform: "linux".to_string(),
        exported_at_ms: 1_797_229_000_000,
        conn: ConnStateDto {
            state: "connected".to_string(),
            attempt: None,
        },
        self_user_id_present: true,
        data_dir: "/home/u/.local/share/wf-tauri-chat".to_string(),
        cache_dir: "/home/u/.cache/wf-tauri-chat".to_string(),
        degraded: false,
        recent_errors: vec![
            "login failed: token=abc".to_string(),
            "auth: password=xyz".to_string(),
            "server secret=zzz".to_string(),
        ],
        store: StoreStats {
            conversations: 3,
            messages: 10,
            unread: 2,
            users: 1,
            groups: 0,
        },
        meta: vec![
            ("self_user_id".to_string(), "wftest001".to_string()),
            ("active_conv_target".to_string(), "peer-a".to_string()),
            ("read_head".to_string(), "10".to_string()),
        ],
    }
}

/// 脱敏抽检：敏感词一律替换；uid 不落完整值；字段齐备。
#[test]
fn diagnostics_payload_is_desensitized() {
    let payload = build_diagnostics(&sample_input());
    let text = serde_json::to_string(&payload).expect("serialize");
    let lower = text.to_lowercase();
    for banned in ["token", "password", "secret", "credential"] {
        assert!(
            !lower.contains(banned),
            "诊断包不得含敏感词 {banned}: {text}"
        );
    }
    assert!(!text.contains("wftest001"), "不得含完整 self uid");
    assert!(!text.contains("peer-a"), "不得含完整会话 uid");
    assert_eq!(payload["version"], "0.1.0");
    assert_eq!(payload["conn"]["state"], "connected");
    assert_eq!(payload["store"]["messages"], 10);
    assert_eq!(payload["store"]["unread"], 2);
    assert_eq!(payload["meta"]["self_user_id"], REDACTED);
    assert_eq!(payload["meta"]["active_conv_target"], REDACTED);
    assert_eq!(payload["meta"]["read_head"], "10");
    assert_eq!(
        payload["recent_errors"].as_array().expect("array").len(),
        3
    );
    assert!(text.contains(REDACTED), "应出现脱敏占位符");
}

/// sanitize_text 大小写不敏感（TOKEN/Password/Secret 均替换）。
#[test]
fn sanitize_text_is_case_insensitive() {
    let text = sanitize_text("TOKEN=1 Password=2 SECRET=3 credential=4");
    let lower = text.to_lowercase();
    for banned in ["token", "password", "secret", "credential"] {
        assert!(!lower.contains(banned), "残留敏感词 {banned}: {text}");
    }
    assert!(text.contains(REDACTED));
    // 非 ASCII 文本（中文/土耳其 İ）不得因 to_lowercase 字节长度变化而 panic。
    let mixed = sanitize_text("中文 token=abc İstanbul Password=2");
    assert!(!mixed.to_lowercase().contains("token"));
    assert!(!mixed.to_lowercase().contains("password"));
    assert!(mixed.contains("中文"));
}

/// 落盘回读：write_diagnostics 生成合法 JSON，内容同样脱敏。
#[test]
fn diagnostics_write_roundtrip() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let payload = build_diagnostics(&sample_input());
    let path = write_diagnostics(tmp.path(), &payload).expect("write");
    assert!(path.exists(), "诊断文件应存在");
    let text = std::fs::read_to_string(&path).expect("read");
    let parsed: serde_json::Value = serde_json::from_str(&text).expect("json");
    assert_eq!(parsed["version"], "0.1.0");
    assert_eq!(parsed["store"]["conversations"], 3);
    let lower = text.to_lowercase();
    for banned in ["token", "password", "secret", "credential"] {
        assert!(!lower.contains(banned), "落盘内容不得含敏感词 {banned}");
    }
}
