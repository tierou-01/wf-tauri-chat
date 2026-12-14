// WF-CUSTOM: M1 验收入口 wf-headless（源码零 tauri 引用、运行时不链接 webkit/gtk（ldd 实证）；
// 构建图仍含 tauri（lib 非可选依赖），M2 feature 门控化） [M1-C2]
// 子命令 login|connect|send|watch|conversations|history|unread|profile|ingest <n>；
// 退出码 0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 存储 / 6 用法错误。
// 凭据纪律：只从 WF_TEST_MOBILE/WF_TEST_PASSWORD 或 0600 文件读取；日志脱敏
// （token/secret/password 不出现，复用既有 Debug 脱敏）。
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use wf_tauri_chat_lib::config::Config;
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::im::auth::login_pwd;
use wf_tauri_chat_lib::im::clock::SystemClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, ImEngine};
use wf_tauri_chat_lib::im::error::ImError;
use wf_tauri_chat_lib::im::pull::PullType;
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::store::conversation::{ConvKey, ConversationStore};
use wf_tauri_chat_lib::store::cred::Cred;
use wf_tauri_chat_lib::store::db::{Db, DB_FILE_NAME, META_GAP_EVENTS};
use wf_tauri_chat_lib::store::error::StoreError;
use wf_tauri_chat_lib::store::message::MessageStore;
use wf_tauri_chat_lib::store::normalize;
use wf_tauri_chat_lib::store::profile::ProfileStore;

/// 成功
const EXIT_OK: u8 = 0;
/// 鉴权失败（token 过期/密钥不匹配/被踢/缺凭据）
const EXIT_AUTH: u8 = 2;
/// 协议/服务端错误
const EXIT_PROTOCOL: u8 = 3;
/// 网络/超时错误
const EXIT_NETWORK: u8 = 4;
/// 存储错误（DB 打开/迁移/读写失败）
const EXIT_STORE: u8 = 5;
/// 用法/配置错误
const EXIT_USAGE: u8 = 6;

/// watch 等待首条消息的超时（秒）；进具名常量，不散落硬编码
const WATCH_TIMEOUT_SECS: u64 = 60;
/// send 目标（echo_bot 机器人）
const SEND_TARGET: &str = "echo_bot";
/// send 会话类型（单聊）
const SEND_CONV_TYPE: i32 = 0;
/// send 会话 line
const SEND_LINE: i32 = 0;
/// history 单次读取上限（M2 验收入口）
const HISTORY_LIMIT: u32 = 50;
/// conversations 单次读取上限
const CONVERSATIONS_LIMIT: u32 = 200;
/// ingest 最大拉取轮数（防拉取风暴）
const MAX_INGEST_ROUNDS: u32 = 64;

/// 子命令（ingest 携带拉取轮数）。
enum Command {
    Login,
    Connect,
    Send,
    Watch,
    Conversations,
    History,
    Unread,
    Profile,
    Ingest(u32),
}

/// ImError -> 退出码（0 成功不在此列；鉴权 2 / 协议 3 / 网络 4）。
fn exit_code(err: &ImError) -> u8 {
    match err {
        ImError::Auth(_) => EXIT_AUTH,
        ImError::Protocol(_) | ImError::Server(_) => EXIT_PROTOCOL,
        ImError::Transport(_) | ImError::Timeout => EXIT_NETWORK,
    }
}

/// StoreError -> 诊断类别（不含路径/内容明文）。
fn store_category(err: &StoreError) -> &'static str {
    match err {
        StoreError::Io { .. } => "io",
        StoreError::Sql(_) => "sql",
        StoreError::Migration { .. } => "migration",
        StoreError::NotFound => "not_found",
        StoreError::Locked => "locked",
        StoreError::Corrupt => "corrupt",
    }
}

fn usage() {
    eprintln!(
        "用法: wf-headless <login|connect|send|watch|conversations|history|unread|profile|ingest <n>>"
    );
    eprintln!("退出码: 0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 存储 / 6 用法错误");
}

/// 解析子命令序列（ingest 后必须跟轮数 n）。
fn parse_commands(args: &[String]) -> Result<Vec<Command>, String> {
    let mut commands = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        match arg {
            "login" => commands.push(Command::Login),
            "connect" => commands.push(Command::Connect),
            "send" => commands.push(Command::Send),
            "watch" => commands.push(Command::Watch),
            "conversations" => commands.push(Command::Conversations),
            "history" => commands.push(Command::History),
            "unread" => commands.push(Command::Unread),
            "profile" => commands.push(Command::Profile),
            "ingest" => {
                let raw = args
                    .get(index + 1)
                    .ok_or_else(|| "ingest 缺少轮数 <n>".to_string())?;
                let rounds = raw
                    .parse::<u32>()
                    .map_err(|_| format!("ingest 轮数非法: {raw}"))?;
                if rounds == 0 {
                    return Err("ingest 轮数必须 >0".to_string());
                }
                commands.push(Command::Ingest(rounds.min(MAX_INGEST_ROUNDS)));
                index += 1;
            }
            other => return Err(format!("未知子命令: {other}")),
        }
        index += 1;
    }
    Ok(commands)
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

/// 打开本地库（WF_DATA_DIR > dirs::data_dir()/wf-tauri-chat/wf.db）。
async fn open_db() -> Result<Arc<Db>, u8> {
    let dir = Db::data_dir().ok_or_else(|| {
        eprintln!("store: 无法定位数据目录（WF_DATA_DIR 或 dirs::data_dir）");
        EXIT_STORE
    })?;
    let path = dir.join(DB_FILE_NAME);
    let db = Db::open(&path).await.map(Arc::new).map_err(|err| {
        eprintln!("store open failed: {}", store_category(&err));
        EXIT_STORE
    })?;
    // WF-CUSTOM: M3-T21 normalize 启动接线（Db::open 后、engine 启动前；幂等，二次运行 skipped） [M3-T21]
    match normalize::run_once(&db).await {
        Ok(report) => eprintln!(
            "normalize: messages_updated={} conv_rebuilt={} skipped={}",
            report.messages_updated, report.conv_rebuilt, report.skipped
        ),
        Err(err) => eprintln!("normalize failed: {}", store_category(&err)),
    }
    Ok(db)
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

/// conversations：本地会话列表（top DESC, last_ts DESC）。
async fn cmd_conversations() -> Result<(), u8> {
    let db = open_db().await?;
    let rows = ConversationStore::list(&db, CONVERSATIONS_LIMIT, 0)
        .await
        .map_err(|err| {
            eprintln!("conversations failed: {}", store_category(&err));
            EXIT_STORE
        })?;
    let first = rows
        .first()
        .map(|row| format!("{}-{}", row.conv_type, row.target))
        .unwrap_or_default();
    println!("conversations ok: count={} first={first}", rows.len());
    Ok(())
}

/// history：全部会话本地历史（每会话取最新一页，seq 升序）+ gap 计数。
async fn cmd_history() -> Result<(), u8> {
    let db = open_db().await?;
    let conversations = ConversationStore::list(&db, CONVERSATIONS_LIMIT, 0)
        .await
        .map_err(|err| {
            eprintln!("history conversations failed: {}", store_category(&err));
            EXIT_STORE
        })?;
    let conversation_count = conversations.len();
    let mut total = 0usize;
    let mut seqs: Vec<String> = Vec::new();
    for row in conversations {
        let key = ConvKey::new(row.conv_type, row.target.clone(), row.line);
        let messages = MessageStore::page(&db, key, None, HISTORY_LIMIT)
            .await
            .map_err(|err| {
                eprintln!("history page failed: {}", store_category(&err));
                EXIT_STORE
            })?;
        total += messages.len();
        seqs.extend(
            messages
                .iter()
                .filter_map(|message| message.seq)
                .map(|seq| seq.to_string()),
        );
    }
    let gap = db
        .meta_get(META_GAP_EVENTS)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| "0".to_string());
    println!(
        "history ok: conversations={conversation_count} messages={total} seqs=[{}] gap_events={gap}",
        seqs.join(",")
    );
    Ok(())
}

/// unread：全部会话未读和（A3：total_unread == Σ unread）。
async fn cmd_unread() -> Result<(), u8> {
    let db = open_db().await?;
    let total = ConversationStore::total_unread(&db)
        .await
        .map_err(|err| {
            eprintln!("unread failed: {}", store_category(&err));
            EXIT_STORE
        })?;
    println!("unread ok: total={total}");
    Ok(())
}

/// profile：本地资料缓存计数（users/groups）。
async fn cmd_profile() -> Result<(), u8> {
    let db = open_db().await?;
    let users = ProfileStore::count_users(&db).await.map_err(|err| {
        eprintln!("profile users failed: {}", store_category(&err));
        EXIT_STORE
    })?;
    let groups = ProfileStore::count_groups(&db).await.map_err(|err| {
        eprintln!("profile groups failed: {}", store_category(&err));
        EXIT_STORE
    })?;
    println!("profile ok: users={users} groups={groups}");
    Ok(())
}

/// ingest <n>：T18 生产接线——MP 拉取 -> engine.ingest_batch -> 成功后才推进 read_head。
///
/// WF-CUSTOM: D-07 语义——入库失败轮次不推进 read_head（engine.ingest_pulled 返回 Err 即
/// 退出 5，游标保持，重拉幂等）；gap 计数随 ingest_batch 置位写入 meta [M2-T18]
async fn cmd_ingest(flow: &mut Flow, rounds: u32) -> Result<(), u8> {
    let session = flow.ensure_session().await?;
    let db = open_db().await?;
    let stored_head = db.read_head().await.map_err(|err| {
        eprintln!("store read_head failed: {}", store_category(&err));
        EXIT_STORE
    })?;
    session.attach_store(Arc::clone(&db)).await.map_err(|err| {
        eprintln!("store attach failed: {}", store_category(&err));
        EXIT_STORE
    })?;
    // WF-CUSTOM: 重启后以库值（上次已拉取位置）为起点，CONNACK msg_head（最新）不得覆盖，
    // 否则离线消息会被跳过（T18 headless ingest 离线补齐） [M2-T18]
    session.restore_read_head(stored_head);
    let engine = ImEngine::new(
        session.clone(),
        Arc::clone(&db),
        EngineConfig::new(
            session.login_result().user_id.clone(),
            Arc::new(SystemClock),
        ),
    );
    let mut stored = 0usize;
    for _ in 0..rounds {
        let result = session
            .pull_messages_raw(PullType::Normal)
            .await
            .map_err(|err| {
                eprintln!("ingest pull failed: {err}");
                exit_code(&err)
            })?;
        let current = result.current;
        let head = result.head;
        let count = engine.ingest_pulled(result).await.map_err(|err| {
            eprintln!("ingest store failed: {}", store_category(&err));
            EXIT_STORE
        })?;
        stored += count;
        if current >= head {
            break;
        }
    }
    let gap = db
        .meta_get(META_GAP_EVENTS)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| "0".to_string());
    println!(
        "ingest ok: stored={} read_head={} gap_events={}",
        stored,
        session.read_head(),
        gap
    );
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        usage();
        return ExitCode::from(EXIT_USAGE);
    }
    let commands = match parse_commands(&args) {
        Ok(commands) => commands,
        Err(message) => {
            eprintln!("{message}");
            usage();
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let cfg = match Config::load() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("配置错误: {err}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    // WF-CUSTOM: T30 AES key 长度开关接通 crypto::aes（默认 16；32 需与服务端 use_aes256 同步） [T30]
    if let Err(err) = aes::set_key_len(cfg.aes_key_len) {
        eprintln!("配置错误: {err}");
        return ExitCode::from(EXIT_USAGE);
    }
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
    for command in commands {
        let result = match command {
            Command::Login => cmd_login(&flow.cfg, &flow.cred).await,
            Command::Connect => cmd_connect(&mut flow).await,
            Command::Send => cmd_send(&mut flow).await,
            Command::Watch => cmd_watch(&mut flow).await,
            Command::Conversations => cmd_conversations().await,
            Command::History => cmd_history().await,
            Command::Unread => cmd_unread().await,
            Command::Profile => cmd_profile().await,
            Command::Ingest(rounds) => cmd_ingest(&mut flow, rounds).await,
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
