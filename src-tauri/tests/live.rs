// WF-CUSTOM: 真机门控用例（#[ignore]，默认不跑）；凭据只从 WF_TEST_* 环境变量或 0600 文件读取 [M1-B1]
// 凭据纪律：不打印 token/secret/password；缺省凭据时打印提示后直接 return Ok 跳过。
// WF-CUSTOM: 并行安全——两条用例的 clientId 各带用例名后缀（smoke/session），
// 避免同 clientId 互踢；仍建议 --test-threads=1 以隔离服务端会话状态 [B8]
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use wf_tauri_chat_lib::config::Config;
use wf_tauri_chat_lib::im::auth::{build_connect_password, login_pwd};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::{ConnectOpts, MqttClient};
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::cred::Cred;

/// 读取测试凭据：优先 WF_TEST_MOBILE/WF_TEST_PASSWORD，其次 0600 凭据文件。
fn load_test_cred() -> Option<(String, String)> {
    if let (Ok(mobile), Ok(password)) = (
        std::env::var("WF_TEST_MOBILE"),
        std::env::var("WF_TEST_PASSWORD"),
    ) {
        if !mobile.is_empty() && !password.is_empty() {
            return Some((mobile, password));
        }
    }
    let path = std::env::var("WF_TEST_CRED_FILE")
        .ok()
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::config_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("wf-tauri-chat")
                .join("test-cred.env")
        });
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::metadata(&path).ok()?;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            eprintln!("跳过：凭据文件权限不是 0600（{path:?}）");
            return None;
        }
    }
    let text = std::fs::read_to_string(&path).ok()?;
    let mut mobile = None;
    let mut password = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            match key.trim() {
                "WF_TEST_MOBILE" => mobile = Some(value.trim().to_string()),
                "WF_TEST_PASSWORD" => password = Some(value.trim().to_string()),
                _ => {}
            }
        }
    }
    match (mobile, password) {
        (Some(m), Some(p)) if !m.is_empty() && !p.is_empty() => Some((m, p)),
        _ => None,
    }
}

/// 真机配置：只从 WF_* 环境变量读取；未设置 WF_IM_HOST 时跳过。
fn live_config() -> Option<Config> {
    let mut env = HashMap::new();
    for key in ["WF_APP_SERVER", "WF_IM_HOST", "WF_IM_PORT", "WF_PLATFORM"] {
        if let Ok(value) = std::env::var(key) {
            env.insert(key.to_string(), value);
        }
    }
    if !env.contains_key("WF_IM_HOST") {
        return None;
    }
    Config::load_from(None, &env).ok()
}

/// 真机 CONNECT 冒烟：登录 -> CONNECT -> CONNACK 0 -> 打印 msg_head/server_time（脱敏）。
#[tokio::test]
#[ignore]
async fn live_connect_smoke() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!("跳过 live_connect_smoke：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件");
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_connect_smoke：未设置 WF_IM_HOST");
        return;
    };
    // WF-CUSTOM: clientId 带用例名后缀，避免与 live_login_connect 同 clientId 互踢 [B8]
    let client_id = format!("wftauri-{}-smoke", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let login = login_pwd(&cfg, &cred).await.expect("登录失败");
    let password_bytes = build_connect_password(&login.im_token);
    let mut opts = ConnectOpts::new(
        cfg.im_host.clone(),
        cfg.im_port,
        cred.client_id.clone(),
        login.user_id.clone(),
        password_bytes,
    );
    opts.connect_timeout = Duration::from_secs(10);
    let mut client = MqttClient::new();
    let ack = client.connect(opts).await.expect("CONNECT 失败");
    assert_eq!(ack.code, 0, "CONNACK 返回码必须为 0");
    let payload = ConnectAckPayload::decode(&ack.payload).expect("CONNACK 尾包解码");
    println!(
        "live_connect_smoke: msg_head={} server_time={}",
        payload.msg_head, payload.server_time
    );
    client.disconnect().await;
}

/// 真机门控：登录 -> CONNECT -> CONNACK 0 -> 打印 msg_head/server_time（脱敏）。
#[tokio::test]
#[ignore]
async fn live_login_connect() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!("跳过 live_login_connect：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件");
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_login_connect：未设置 WF_IM_HOST");
        return;
    };
    // WF-CUSTOM: clientId 带用例名后缀，避免与 live_connect_smoke 同 clientId 互踢 [B8]
    let client_id = format!("wftauri-{}-session", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let session = ImSession::connect(&cfg, &cred).await.expect("登录+连接失败");
    assert_eq!(session.conn_ack().code, 0, "CONNACK 返回码必须为 0");
    let payload = session.connect_ack_payload();
    println!(
        "live_login_connect: msg_head={} server_time={}",
        payload.msg_head, payload.server_time
    );
}
