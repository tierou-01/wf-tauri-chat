// WF-CUSTOM: 真机门控用例（#[ignore]，默认不跑）；凭据只从 WF_TEST_* 环境变量或 0600 文件读取 [M1-B1]
// 凭据纪律：不打印 token/secret/password；缺省凭据时打印提示后直接 return Ok 跳过。
// WF-CUSTOM: 并行安全——两条用例的 clientId 各带用例名后缀（smoke/session），
// 避免同 clientId 互踢；仍建议 --test-threads=1 以隔离服务端会话状态 [B8]
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use wf_tauri_chat_lib::config::Config;
use wf_tauri_chat_lib::crypto::aes;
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
    for key in [
        "WF_APP_SERVER",
        "WF_IM_HOST",
        "WF_IM_PORT",
        "WF_PLATFORM",
        "WF_AES_KEY_LEN",
    ] {
        if let Ok(value) = std::env::var(key) {
            env.insert(key.to_string(), value);
        }
    }
    if !env.contains_key("WF_IM_HOST") {
        return None;
    }
    let cfg = Config::load_from(None, &env).ok()?;
    // WF-CUSTOM: T30 live 用例按配置接通 AES key 长度（默认 16；窗口脚本注入 32） [T30]
    if let Err(err) = aes::set_key_len(cfg.aes_key_len) {
        eprintln!("跳过 live：AES key_len 非法（{err}）");
        return None;
    }
    Some(cfg)
}

/// 真机 CONNECT 冒烟：登录 -> CONNECT -> CONNACK 0 -> 打印 msg_head/server_time（脱敏）。
#[tokio::test]
#[ignore]
async fn live_connect_smoke() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!(
            "跳过 live_connect_smoke：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件"
        );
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
        eprintln!(
            "跳过 live_login_connect：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件"
        );
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_login_connect：未设置 WF_IM_HOST");
        return;
    };
    // WF-CUSTOM: clientId 带用例名后缀，避免与 live_connect_smoke 同 clientId 互踢 [B8]
    let client_id = format!("wftauri-{}-session", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let session = ImSession::connect(&cfg, &cred)
        .await
        .expect("登录+连接失败");
    assert_eq!(session.conn_ack().code, 0, "CONNACK 返回码必须为 0");
    let payload = session.connect_ack_payload();
    println!(
        "live_login_connect: msg_head={} server_time={}",
        payload.msg_head, payload.server_time
    );
}

// ===== Batch C1 / T7：live 门控用例（Server API 作对端；缺依赖时打印原因跳过） =====

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use wf_tauri_chat_lib::im::pull::PullType;
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::mqtt::client::ClientEvent;

/// 调 im-server Server API（脚本自管签名；测试不接触 admin secret）。
fn admin_call(method: &str, path: &str, body: Option<&str>) -> Option<String> {
    let script = std::env::var("WF_IM_ADMIN_SH")
        .unwrap_or_else(|_| "/home/imadmin/scripts/wf-im-admin.sh".to_string());
    let mut cmd = std::process::Command::new(&script);
    cmd.arg(method).arg(path);
    if let Some(body) = body {
        cmd.arg(body);
    }
    let output = cmd.output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let json = text.split("\nHTTP=").next()?.trim().to_string();
    Some(json)
}

/// Server API 可用性（/admin/health 无需签名）。
fn admin_available() -> bool {
    match admin_call("GET", "/admin/health", None) {
        Some(json) => serde_json::from_str::<Value>(&json)
            .map(|v| v["code"].as_i64() == Some(0))
            .unwrap_or(false),
        None => false,
    }
}

/// admin 发文本（sender -> target），返回 (messageUid, timestamp)。
fn admin_send_text(sender: &str, target: &str, text: &str) -> Option<(u64, i64)> {
    let body = serde_json::json!({
        "sender": sender,
        "conv": {"type": 0, "target": target, "line": 0},
        "payload": {
            "type": 0,
            "searchableContent": text,
            "pushContent": text,
            "persistFlag": 3
        }
    })
    .to_string();
    let json = admin_call("POST", "/admin/message/send", Some(&body))?;
    let value: Value = serde_json::from_str(&json).ok()?;
    if value["code"].as_i64()? != 0 {
        return None;
    }
    let result = &value["result"];
    Some((
        result["messageUid"].as_u64()?,
        result["timestamp"].as_i64()?,
    ))
}

/// admin 按 messageUid 查询服务端消息。
fn admin_get_one(message_id: u64) -> Option<Value> {
    let body = serde_json::json!({"messageUid": message_id}).to_string();
    let json = admin_call("POST", "/admin/message/get_one", Some(&body))?;
    let value: Value = serde_json::from_str(&json).ok()?;
    if value["code"].as_i64()? != 0 {
        return None;
    }
    Some(value["result"].clone())
}

async fn wait_client_event<F>(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<ClientEvent>,
    timeout: Duration,
    pred: F,
) -> Option<ClientEvent>
where
    F: Fn(&ClientEvent) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, events.recv()).await {
            Ok(Some(event)) if pred(&event) => return Some(event),
            Ok(Some(_)) => continue,
            Ok(None) => return None,
            Err(_) => return None,
        }
    }
}

/// 本地 TCP 代理：用于模拟断网（abort 连接任务）并让客户端自动重连。
struct Proxy {
    addr: SocketAddr,
    connections: Arc<Mutex<Vec<JoinHandle<()>>>>,
    listener_task: JoinHandle<()>,
}

impl Proxy {
    async fn start(target_host: String, target_port: u16) -> Option<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.ok()?;
        let addr = listener.local_addr().ok()?;
        let connections = Arc::new(Mutex::new(Vec::new()));
        let conns = connections.clone();
        let listener_task = tokio::spawn(async move {
            loop {
                let (client, _) = match listener.accept().await {
                    Ok(value) => value,
                    Err(_) => break,
                };
                let target = format!("{target_host}:{target_port}");
                let conns = conns.clone();
                let handle = tokio::spawn(async move {
                    if let Ok(mut upstream) = TcpStream::connect(&target).await {
                        let mut client = client;
                        let _ = copy_bidirectional(&mut client, &mut upstream).await;
                    }
                });
                if let Ok(mut guard) = conns.lock() {
                    guard.push(handle);
                }
            }
        });
        Some(Self {
            addr,
            connections,
            listener_task,
        })
    }

    fn drop_connections(&self) {
        if let Ok(mut guard) = self.connections.lock() {
            for handle in guard.drain(..) {
                handle.abort();
            }
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.listener_task.abort();
        self.drop_connections();
    }
}

/// live_e2e_text_recv：admin 发文本给当前登录用户 -> MS 直投或 MP 拉取收到。
#[tokio::test]
#[ignore]
async fn live_e2e_text_recv() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!(
            "跳过 live_e2e_text_recv：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件"
        );
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_e2e_text_recv：未设置 WF_IM_HOST");
        return;
    };
    if !admin_available() {
        eprintln!("跳过 live_e2e_text_recv：Server API 不可用（wf-im-admin.sh / admin 端口）");
        return;
    }
    let client_id = format!("wftauri-{}-recv", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let session = match ImSession::connect(&cfg, &cred).await {
        Ok(session) => Arc::new(session),
        Err(err) => {
            eprintln!("跳过 live_e2e_text_recv：登录+连接失败: {err}");
            return;
        }
    };
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    let target = session.login_result().user_id.clone();
    let text = format!("WF-C1-recv-{}", std::process::id());
    let Some(sent) = admin_send_text("echo_bot", &target, &text) else {
        eprintln!("跳过 live_e2e_text_recv：admin 发文本失败");
        return;
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut found = false;
    while tokio::time::Instant::now() < deadline {
        if let Some(PushEvent::Message(message)) =
            tokio::time::timeout(Duration::from_millis(500), push_rx.recv())
                .await
                .ok()
                .flatten()
        {
            if message.content.searchable_content == text || message.content.content == text {
                found = true;
                break;
            }
        }
    }
    assert!(found, "应收到 admin 发送的文本（MS 直投或 MP 拉取）");
    let Some(stored) = admin_get_one(sent.0) else {
        eprintln!("跳过 live_e2e_text_recv：admin get_one 失败");
        return;
    };
    assert_eq!(
        stored["payload"]["searchableContent"].as_str(),
        Some(text.as_str()),
        "服务端应确存该文本"
    );
    handle.abort();
    let _ = handle.await;
    session.disconnect().await;
}

/// live_e2e_text_send：send_text 给 echo_bot -> ack Sent{id>0,ts>0} -> get_one 确存。
#[tokio::test]
#[ignore]
async fn live_e2e_text_send() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!(
            "跳过 live_e2e_text_send：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件"
        );
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_e2e_text_send：未设置 WF_IM_HOST");
        return;
    };
    if !admin_available() {
        eprintln!("跳过 live_e2e_text_send：Server API 不可用（wf-im-admin.sh / admin 端口）");
        return;
    }
    let client_id = format!("wftauri-{}-send", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let session = match ImSession::connect(&cfg, &cred).await {
        Ok(session) => session,
        Err(err) => {
            eprintln!("跳过 live_e2e_text_send：登录+连接失败: {err}");
            return;
        }
    };
    let text = format!("WF-C1-send-{}", std::process::id());
    let sent = session
        .send_text(0, "echo_bot", &text, 0)
        .await
        .expect("send_text 失败");
    assert!(sent.message_id > 0, "message_id 应 >0");
    assert!(sent.server_timestamp > 0, "server_timestamp 应 >0");
    let Some(stored) = admin_get_one(sent.message_id) else {
        eprintln!("跳过 live_e2e_text_send：admin get_one 失败");
        return;
    };
    assert_eq!(
        stored["payload"]["searchableContent"].as_str(),
        Some(text.as_str()),
        "服务端应确存该文本"
    );
    assert_eq!(
        stored["sender"].as_str(),
        Some(session.login_result().user_id.as_str()),
        "sender 应为当前登录用户"
    );
    session.disconnect().await;
}

/// live_rofl_kicked：同 clientId 二次 CONNECT -> 首连接收 ROFL -> Kicked 事件。
#[tokio::test]
#[ignore]
async fn live_rofl_kicked() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!("跳过 live_rofl_kicked：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件");
        return;
    };
    let Some(cfg) = live_config() else {
        eprintln!("跳过 live_rofl_kicked：未设置 WF_IM_HOST");
        return;
    };
    let client_id = format!("wftauri-{}-rofl", std::process::id());
    let cred_a = Cred::new(mobile.clone(), password.clone(), client_id.clone());
    let session_a = match ImSession::connect(&cfg, &cred_a).await {
        Ok(session) => Arc::new(session),
        Err(err) => {
            eprintln!("跳过 live_rofl_kicked：首连接失败: {err}");
            return;
        }
    };
    let events_a = session_a.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session_a.clone(), events_a);
    let handle = tokio::spawn(dispatcher.run());

    // WF-CUSTOM: 社区版同 clientId 二次 CONNECT 复用 session，不触发 kickoffSession；
    // 用同平台不同 clientId 触发服务端 kickoffSession -> ROFL [M1-C1]
    let client_id_b = format!("wftauri-{}-rofl-b", std::process::id());
    let cred_b = Cred::new(mobile, password, client_id_b);
    let session_b = match ImSession::connect(&cfg, &cred_b).await {
        Ok(session) => session,
        Err(err) => {
            eprintln!("跳过 live_rofl_kicked：二次 CONNECT 失败: {err}");
            return;
        }
    };
    // WF-CUSTOM: 首连接可能先收到登录欢迎消息等，需在事件流中等待 Kicked（忽略其它事件） [M1-C1]
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut kicked = None;
    while tokio::time::Instant::now() < deadline {
        if let Some(event) = tokio::time::timeout(Duration::from_millis(500), push_rx.recv())
            .await
            .ok()
            .flatten()
        {
            if let PushEvent::Kicked(reason) = event {
                kicked = Some(reason);
                break;
            }
        }
    }
    assert!(
        kicked.is_some(),
        "首连接应收到 ROFL Kicked（事件流中未见 Kicked）"
    );
    assert_eq!(session_a.state().conn, ConnState::Kicked);
    session_b.disconnect().await;
    handle.abort();
    let _ = handle.await;
}

/// live_reconnect_incremental：连接 -> 模拟断网 -> 断开期间 admin 发 2 条 -> 自动重连 -> pull 补齐。
#[tokio::test]
#[ignore]
async fn live_reconnect_incremental() {
    let Some((mobile, password)) = load_test_cred() else {
        eprintln!(
            "跳过 live_reconnect_incremental：未提供 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件"
        );
        return;
    };
    let Some(mut cfg) = live_config() else {
        eprintln!("跳过 live_reconnect_incremental：未设置 WF_IM_HOST");
        return;
    };
    if !admin_available() {
        eprintln!(
            "跳过 live_reconnect_incremental：Server API 不可用（wf-im-admin.sh / admin 端口）"
        );
        return;
    }
    let target_host = cfg.im_host.clone();
    let target_port = cfg.im_port;
    let Some(proxy) = Proxy::start(target_host, target_port).await else {
        eprintln!("跳过 live_reconnect_incremental：本地代理启动失败");
        return;
    };
    cfg.im_host = "127.0.0.1".to_string();
    cfg.im_port = proxy.addr.port();
    let client_id = format!("wftauri-{}-reconnect", std::process::id());
    let cred = Cred::new(mobile, password, client_id);
    let session = match ImSession::connect(&cfg, &cred).await {
        Ok(session) => session,
        Err(err) => {
            eprintln!("跳过 live_reconnect_incremental：登录+连接失败: {err}");
            return;
        }
    };
    let mut events = session.take_events().await;
    let target = session.login_result().user_id.clone();
    let text1 = format!("WF-C1-reconnect-1-{}", std::process::id());
    let text2 = format!("WF-C1-reconnect-2-{}", std::process::id());

    // 模拟断网：abort 代理连接任务（客户端读循环收到 Closed -> 自动重连）
    proxy.drop_connections();
    // 断开期间 admin 发入 2 条
    if admin_send_text("echo_bot", &target, &text1).is_none() {
        eprintln!("跳过 live_reconnect_incremental：admin 发第 1 条失败");
        return;
    }
    if admin_send_text("echo_bot", &target, &text2).is_none() {
        eprintln!("跳过 live_reconnect_incremental：admin 发第 2 条失败");
        return;
    }

    let reconnecting = wait_client_event(&mut events, Duration::from_secs(5), |event| {
        matches!(event, ClientEvent::Reconnecting { .. })
    })
    .await;
    assert!(reconnecting.is_some(), "断网后应触发自动重连");
    let connected = wait_client_event(&mut events, Duration::from_secs(10), |event| {
        matches!(event, ClientEvent::Connected(_))
    })
    .await;
    assert!(connected.is_some(), "自动重连应成功");

    let result = session
        .pull_messages(PullType::Normal)
        .await
        .expect("重连后 pull 失败");
    let texts: Vec<String> = result
        .messages
        .iter()
        .map(|message| message.content.searchable_content.clone())
        .collect();
    assert!(texts.contains(&text1), "pull 应补齐第 1 条，实际 {texts:?}");
    assert!(texts.contains(&text2), "pull 应补齐第 2 条，实际 {texts:?}");
    session.disconnect().await;
}
