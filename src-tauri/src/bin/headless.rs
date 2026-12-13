// WF-CUSTOM: M1 验收入口 wf-headless（源码零 tauri 引用、运行时不链接 webkit/gtk（ldd 实证）；
// 构建图仍含 tauri（lib 非可选依赖），M2 feature 门控化） [M1-C2]
// 子命令 login|connect|send|watch；退出码 0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 用法错误。
// 凭据纪律：只从 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 文件读取；日志脱敏
// （token/secret/password 不出现，复用既有 Debug 脱敏）。
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use wf_tauri_chat_lib::config::Config;
use wf_tauri_chat_lib::im::auth::login_pwd;
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::store::cred::Cred;

/// 成功
const EXIT_OK: u8 = 0;
/// 鉴权失败（token 过期/密钥不匹配/被踢/缺凭据）
const EXIT_AUTH: u8 = 2;
/// 协议/服务端错误
const EXIT_PROTOCOL: u8 = 3;
/// 网络/超时错误
const EXIT_NETWORK: u8 = 4;
/// 用法/配置错误
const EXIT_USAGE: u8 = 5;

/// watch 等待首条消息的超时（秒）；进具名常量，不散落硬编码
const WATCH_TIMEOUT_SECS: u64 = 60;
/// send 目标（echo_bot 机器人）
const SEND_TARGET: &str = "echo_bot";
/// send 会话类型（单聊）
const SEND_CONV_TYPE: i32 = 0;
/// send 会话 line
const SEND_LINE: i32 = 0;

/// ImError -> 退出码（0 成功不在此列；鉴权 2 / 协议 3 / 网络 4）。
fn exit_code(err: &ImError) -> u8 {
    match err {
        ImError::Auth(_) => EXIT_AUTH,
        ImError::Protocol(_) | ImError::Server(_) => EXIT_PROTOCOL,
        ImError::Transport(_) | ImError::Timeout => EXIT_NETWORK,
    }
}

fn usage() {
    eprintln!("用法: wf-headless <login|connect|send|watch> [更多子命令...]");
    eprintln!("退出码: 0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 用法错误");
}

/// 进程唯一 clientId（同平台互踢规避：hostname + pid）。
///
/// WF-CUSTOM: hostname 改读 /proc/sys/kernel/hostname（POSIX 无 HOSTNAME 环境变量保证），
/// 读取失败或为空回退 "localhost"，保跨机 clientId 唯一 [M1-C2]
fn client_id() -> String {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "localhost".to_string());
    format!("wftauri-{}-{}", host, std::process::id())
}

/// 读取测试凭据：优先 WF_TEST_MOBILE/WF_TEST_PASSWORD，其次 0600 凭据文件。
fn load_cred() -> Option<Cred> {
    if let (Ok(mobile), Ok(password)) = (
        std::env::var("WF_TEST_MOBILE"),
        std::env::var("WF_TEST_PASSWORD"),
    ) {
        if !mobile.is_empty() && !password.is_empty() {
            return Some(Cred::new(mobile, password, client_id()));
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
        (Some(m), Some(p)) if !m.is_empty() && !p.is_empty() => {
            Some(Cred::new(m, p, client_id()))
        }
        _ => None,
    }
}

/// 单进程流程状态：配置/凭据/已建连会话（多子命令复用同一会话）。
struct Flow {
    cfg: Config,
    cred: Cred,
    session: Option<Arc<ImSession>>,
}

impl Flow {
    /// 确保已建连会话（首次调用执行登录 + CONNECT；后续复用）。
    async fn ensure_session(&mut self) -> Result<Arc<ImSession>, u8> {
        if let Some(session) = &self.session {
            return Ok(session.clone());
        }
        let session = ImSession::connect(&self.cfg, &self.cred)
            .await
            .map_err(|err| {
                eprintln!("connect failed: {err}");
                exit_code(&err)
            })?;
        let arc = Arc::new(session);
        self.session = Some(arc.clone());
        Ok(arc)
    }
}

/// login：app-server /login_pwd（token 不下发 IPC，只打印 userId/userName）。
async fn cmd_login(cfg: &Config, cred: &Cred) -> Result<(), u8> {
    let login = login_pwd(cfg, cred)
        .await
        .map_err(|err| {
            eprintln!("login failed: {err}");
            exit_code(&err)
        })?;
    println!(
        "login ok: user_id={} user_name={}",
        login.user_id, login.user_name
    );
    Ok(())
}

/// connect：登录 + CONNECT + CONNACK 尾包（打印 code/msg_head/server_time/node）。
async fn cmd_connect(flow: &mut Flow) -> Result<(), u8> {
    let session = flow.ensure_session().await?;
    let ack = session.conn_ack();
    let payload = session.connect_ack_payload();
    println!(
        "connect ok: connack={} msg_head={} server_time={} node={}:{}",
        ack.code, payload.msg_head, payload.server_time, payload.node_addr, payload.node_port
    );
    Ok(())
}

/// send：发文本给 echo_bot（MS ack 双 BE64 -> message_id/timestamp）。
async fn cmd_send(flow: &mut Flow) -> Result<(), u8> {
    let session = flow.ensure_session().await?;
    let text = format!("WF-C2-headless-{}", std::process::id());
    let sent = session
        .send_text(SEND_CONV_TYPE, SEND_TARGET, &text, SEND_LINE)
        .await
        .map_err(|err| {
            eprintln!("send failed: {err}");
            exit_code(&err)
        })?;
    println!(
        "send ok: message_id={} timestamp={}",
        sent.message_id, sent.server_timestamp
    );
    Ok(())
}

/// watch：等待首条消息（MS 直投或 MP 拉取）后退出 0；ROFL -> 2；拉取失败按错误码。
async fn cmd_watch(flow: &mut Flow) -> Result<(), u8> {
    let session = flow.ensure_session().await?;
    let events = session.take_events().await;
    let (dispatcher, mut rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(WATCH_TIMEOUT_SECS);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            handle.abort();
            return Err(EXIT_NETWORK);
        }
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Some(PushEvent::Message(message))) => {
                println!(
                    "watch ok: message_id={} text={}",
                    message.message_id, message.content.searchable_content
                );
                handle.abort();
                return Ok(());
            }
            Ok(Some(PushEvent::Kicked(reason))) => {
                eprintln!("watch: kicked: {reason}");
                handle.abort();
                return Err(EXIT_AUTH);
            }
            Ok(Some(PushEvent::PullFailed(err))) => {
                eprintln!("watch: pull failed: {err}");
                handle.abort();
                return Err(exit_code(&err));
            }
            Ok(Some(PushEvent::State(_))) => continue,
            Ok(None) => {
                handle.abort();
                return Err(EXIT_NETWORK);
            }
            Err(_) => {
                handle.abort();
                return Err(EXIT_NETWORK);
            }
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        usage();
        return ExitCode::from(EXIT_USAGE);
    }
    for arg in &args {
        if !matches!(arg.as_str(), "login" | "connect" | "send" | "watch") {
            eprintln!("未知子命令: {arg}");
            usage();
            return ExitCode::from(EXIT_USAGE);
        }
    }
    let cfg = match Config::load() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("配置错误: {err}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let Some(cred) = load_cred() else {
        eprintln!("未提供凭据：请设置 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 凭据文件");
        return ExitCode::from(EXIT_AUTH);
    };
    let mut flow = Flow {
        cfg,
        cred,
        session: None,
    };
    let mut code = EXIT_OK;
    for arg in &args {
        let result = match arg.as_str() {
            "login" => cmd_login(&flow.cfg, &flow.cred).await,
            "connect" => cmd_connect(&mut flow).await,
            "send" => cmd_send(&mut flow).await,
            "watch" => cmd_watch(&mut flow).await,
            // 参数已在入口校验；此处兜底为用法错误，避免产品代码 panic
            _ => Err(EXIT_USAGE),
        };
        match result {
            Ok(()) => {}
            Err(err_code) => {
                code = err_code;
                break;
            }
        }
    }
    if let Some(session) = &flow.session {
        session.disconnect().await;
    }
    ExitCode::from(code)
}
