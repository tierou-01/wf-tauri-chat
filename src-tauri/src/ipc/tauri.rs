// WF-CUSTOM: 野火IM 桌面客户端 Tauri IPC 适配层（全仓唯一 tauri 宏/emit 出现处） [M3-T21]
// 边界（DP3/R21）：本文件只做薄壳转调——参数反序列化 -> ipc::commands / ipc::events /
// store::profile / engine -> Result<T, IpcError>；业务逻辑仍在 im/store 模块。
// 例外（DP3 明确列示）：set_active -> ConversationStore::set_active、get_profile ->
// ProfileStore::get_user/get_group、refresh_profile -> ImEngine::refresh_users/refresh_groups、
// export_diagnostics -> T24 骨架（本段最小 JSON 导出）。
// 事件桥：engine EngineEvent -> tokio mpsc -> 单一 pump -> app.emit(IpcEvent::name(), payload)；
// conversation/updated 按 ConvKey 合并、50ms debounce（R19）。
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, Manager, State};
use tauri_plugin_log::log;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
// WF-CUSTOM: T24 自启本地态同步（plugin manager is_enabled） [2026-12]
use tauri_plugin_autostart::ManagerExt;
// WF-CUSTOM: T24 tracing bridge 挂 registry（SubscriberExt/SubscriberInitExt） [2026-12]
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::Config;
use crate::im::clock::SystemClock;
use crate::im::convkey::person_peer;
use crate::im::engine::{EngineConfig, EngineEvent, EngineHandle, ImEngine, ProfileKind};
use crate::im::push::PushDispatcher;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::ipc::commands::{self, ConnectReply, IpcError, SendTextArgs, SendTextReply};
// WF-CUSTOM: T24 诊断导出包（脱敏；H 门禁⑧） [2026-12]
use crate::ipc::diagnostics::{self, DiagnosticsInput};
use crate::pb::msgs::Message;
// WF-CUSTOM: T23 桌面集成 trait 与平台实现（托盘/通知/自启/缓存/诊断） [2026-12]
use crate::platform::DesktopIntegration;
use crate::ipc::dto::{
    ConnStateDto, ConversationDto, ConversationRowDto, HistoryPageDto, LogErrorDto,
    MessageContentDto, MsgReceivedDto, ProfileUpdatedDto, StoredMessageDto, UnreadDto,
};
use crate::ipc::events::{self, IpcEvent};
use crate::store::conversation::{ConvKey, ConversationStore};
use crate::store::cred::Cred;
use crate::store::db::{
    Db, DB_FILE_NAME, META_DESKTOP_AUTOSTART, META_DIAGNOSTICS_LAST_EXPORT,
};
use crate::store::normalize;
use crate::store::profile::{GroupProfile, ProfileStore, UserProfile};

/// 14 行 command 清单（DP3；get_profile/refresh_profile 同属一行，共 15 个命令名）。
pub const COMMANDS: [&str; 15] = [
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

/// 会话列表单次读取上限（UI 首屏）。
const CONVERSATIONS_LIMIT: u32 = 200;
/// IM token 有效期（24h；M2 LoginReply 不带过期时间，IPC 侧按登录时刻推算）。
const TOKEN_TTL_MS: i64 = 24 * 60 * 60 * 1000;
/// conversation/updated 合并窗口（R19）。
const DEBOUNCE_MS: u64 = 50;

/// 应用状态（冻结 §3：db、session、engine、cfg；另加凭据/self_user/data_dir/pump）。
pub struct AppState {
    pub db: Arc<Db>,
    pub session: StdMutex<Option<Arc<ImSession>>>,
    pub engine: AsyncMutex<Option<EngineHandle>>,
    /// WF-CUSTOM: Batch G S1 运行中引擎句柄（refresh_profile 复用同一 coordinator/TTL，
    /// 避免临时 ImEngine::new 双写缓存） [2026-12]
    pub engine_core: StdMutex<Option<Arc<ImEngine>>>,
    pub pump: AsyncMutex<Option<JoinHandle<()>>>,
    pub cfg: Arc<Config>,
    /// WF-CUSTOM: T23 桌面集成（托盘/通知/自启/缓存/诊断；stub 供单测） [2026-12]
    pub platform: Arc<dyn DesktopIntegration>,
    pub cred: StdMutex<Option<Cred>>,
    pub self_user: StdMutex<Option<String>>,
    pub data_dir: PathBuf,
    /// WF-CUSTOM: G-4 Db::open 失败降级为内存库时为 true（UI 横幅「当前为非持久模式」） [2026-12]
    pub degraded: bool,
    /// WF-CUSTOM: G-4/G-6 启动期需上报 UI 的 log/error（已脱敏，只含错误类别，不含路径/内容） [2026-12]
    pub startup_errors: Vec<String>,
    /// WF-CUSTOM: T24 最近错误环形缓冲（诊断导出用；只存已脱敏类别文案，上限 RECENT_ERRORS_LIMIT） [2026-12]
    pub recent_errors: StdMutex<VecDeque<String>>,
}

impl AppState {
    /// 启动路径：配置加载 -> Db::open -> normalize::run_once（engine 启动前）。
    fn new() -> Self {
        let cfg = Config::load().unwrap_or_else(|err| {
            eprintln!("config load failed: {err}");
            Config::default()
        });
        // WF-CUSTOM: T30 AES key 长度开关接通 crypto::aes（默认 16；32 需与服务端 use_aes256 同步） [T30]
        // WF-CUSTOM: I-15 防御性分支——Config::validate 已保证 aes_key_len ∈ {16,32}，
        // 此处实际不可达；保留吞错语义（GUI 降级，不 panic） [2026-12]
        if let Err(err) = crate::crypto::aes::set_key_len(cfg.aes_key_len) {
            eprintln!("aes key_len init failed: {err}");
        }
        let data_dir = Db::data_dir().unwrap_or_else(|| PathBuf::from("."));
        let path = data_dir.join(DB_FILE_NAME);
        // WF-CUSTOM: G-4 降级不再静默——记录 degraded 标志 + 启动期 log/error（setup 阶段 emit） [2026-12]
        let mut degraded = false;
        let mut startup_errors: Vec<String> = Vec::new();
        let db = tauri::async_runtime::block_on(async {
            match Db::open(&path).await {
                Ok(db) => Ok(db),
                Err(err) => {
                    let category = crate::im::engine::store_error_category(&err);
                    eprintln!("store open failed: {category}");
                    degraded = true;
                    startup_errors.push(format!(
                        "存储打开失败（{category}），已降级为内存库：当前为非持久模式"
                    ));
                    Db::open_in_memory().await
                }
            }
        });
        let db = match db {
            Ok(db) => Arc::new(db),
            Err(err) => {
                eprintln!(
                    "store in-memory open failed: {}",
                    crate::im::engine::store_error_category(&err)
                );
                panic!("无法打开数据库");
            }
        };
        // WF-CUSTOM: M3-T21 normalize 启动接线（Db::open 后、engine 启动前；幂等） [M3-T21]
        match tauri::async_runtime::block_on(normalize::run_once(&db)) {
            Ok(report) => eprintln!(
                "normalize: messages_updated={} conv_rebuilt={} skipped={}",
                report.messages_updated, report.conv_rebuilt, report.skipped
            ),
            Err(err) => {
                // WF-CUSTOM: G-6 gui 入口 normalize 失败不再只 eprintln——上报 log/error 供 UI 提示
                // （headless 入口维持退出语义，本批不改） [2026-12]
                let category = crate::im::engine::store_error_category(&err);
                eprintln!("normalize failed: {category}");
                startup_errors.push(format!(
                    "历史会话归一失败（{category}）：未读/会话摘要可能需人工复核"
                ));
            }
        }
        Self {
            db,
            session: StdMutex::new(None),
            engine: AsyncMutex::new(None),
            engine_core: StdMutex::new(None),
            pump: AsyncMutex::new(None),
            cfg: Arc::new(cfg),
            platform: platform_for_this_os(),
            cred: StdMutex::new(None),
            self_user: StdMutex::new(None),
            data_dir,
            degraded,
            startup_errors,
            recent_errors: StdMutex::new(VecDeque::new()),
        }
    }
}

/// WF-CUSTOM: T23 按目标平台选择桌面集成实现（linux 实装 / windows 编译通过 / 其余 stub） [2026-12]
fn platform_for_this_os() -> Arc<dyn DesktopIntegration> {
    #[cfg(target_os = "linux")]
    {
        Arc::new(crate::platform::linux::LinuxPlatform::new())
    }
    #[cfg(target_os = "windows")]
    {
        Arc::new(crate::platform::windows::WindowsPlatform::new())
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        Arc::new(crate::platform::stub::StubPlatform::new(std::env::temp_dir()))
    }
}

/// WF-CUSTOM: T24 日志目录（~/logs/wf-tauri-chat；与全局归档约定一致） [2026-12]
fn log_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("logs")
        .join("wf-tauri-chat")
}

/// WF-CUSTOM: T24 tracing -> log bridge——tracing 事件转投 plugin-log 单一 sink（文件+stdout），
/// 避免 tracing/plugin-log 双写；级别沿用 tracing 事件级别 [2026-12]
struct LogBridgeLayer;

impl<S> tracing_subscriber::Layer<S> for LogBridgeLayer
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = MessageVisitor::default();
        event.record(&mut visitor);
        let message = if visitor.message.is_empty() {
            event.metadata().name().to_string()
        } else {
            visitor.message
        };
        match *event.metadata().level() {
            tracing::Level::ERROR => log::error!("{message}"),
            tracing::Level::WARN => log::warn!("{message}"),
            tracing::Level::INFO => log::info!("{message}"),
            tracing::Level::DEBUG => log::debug!("{message}"),
            tracing::Level::TRACE => log::trace!("{message}"),
        }
    }
}

/// tracing 事件 message 字段提取（无 message 字段时回退 metadata name）。
#[derive(Default)]
struct MessageVisitor {
    message: String,
}

impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        }
    }
}

/// 构造 Tauri handler：注册 command + plugin + 事件泵（冻结 §3 签名）。
pub fn build_handler() -> tauri::Builder<tauri::Wry> {
    // WF-CUSTOM: T24 日志统一——tracing 经 bridge 转投 plugin-log 单一 sink；级别 Info、
    // 滚动 KeepOne、路径 ~/logs/wf-tauri-chat/（脱敏口径延续：无 token/密码/消息明文） [2026-12]
    let log_dir = log_dir();
    let _ = std::fs::create_dir_all(&log_dir);
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(LogBridgeLayer)
        .try_init();
    let plugin_log = tauri_plugin_log::Builder::new()
        .targets([
            tauri_plugin_log::Target::new(tauri_plugin_log::TargetKind::Stdout),
            tauri_plugin_log::Target::new(tauri_plugin_log::TargetKind::Folder {
                path: log_dir.clone(),
                file_name: Some("wf-tauri-chat".to_string()),
            }),
        ])
        .level(tauri_plugin_log::log::LevelFilter::Info)
        .max_file_size(10 * 1024 * 1024)
        .rotation_strategy(tauri_plugin_log::RotationStrategy::KeepOne)
        .build();
    let state = Arc::new(AppState::new());
    // WF-CUSTOM: G-4/G-6 启动期错误在 setup 阶段 emit log/error（AppHandle 此时才可用） [2026-12]
    let startup_errors = state.startup_errors.clone();
    let setup_state = Arc::clone(&state);
    tauri::Builder::default()
        .setup(move |app| {
            for message in &startup_errors {
                let _ = app
                    .handle()
                    .emit(events::LOG_ERROR, LogErrorDto::error(message.clone()));
            }
            // WF-CUSTOM: T23 托盘——未读数角标 + 菜单（打开主窗/退出）；失败只记日志不 panic
            // （R23：托盘可见性依赖桌面环境，失败降级继续运行） [2026-12]
            let unread = tauri::async_runtime::block_on(async {
                commands::total_unread(&setup_state.db)
                    .await
                    .map(|reply| reply.total)
                    .unwrap_or(0)
            });
            if let Err(err) = setup_state.platform.setup_tray(app.handle(), unread) {
                log::warn!("platform tray setup failed: {err}");
            }
            // WF-CUSTOM: T24 文件缓存骨架落位（avatars/media/tmp；V1 只建目录，下载逻辑 M4） [2026-12]
            let cache_dir = setup_state.platform.cache_dir();
            if let Err(err) = crate::platform::ensure_cache_layout(&cache_dir) {
                log::warn!("cache layout failed: {err}");
            }
            // WF-CUSTOM: T24 自启接线——meta 本地态为 "1" 时用 platform trait 幂等确保 .desktop
            // 存在；随后从 plugin manager 读实际状态回写 meta（Settings 切换后由 app_state 同步） [2026-12]
            let autostart_meta = tauri::async_runtime::block_on(async {
                setup_state
                    .db
                    .meta_get(META_DESKTOP_AUTOSTART)
                    .await
                    .ok()
                    .flatten()
            });
            if autostart_meta.as_deref() == Some("1") {
                if let Err(err) = setup_state.platform.set_autostart(true) {
                    log::warn!("platform autostart reconcile failed: {err}");
                }
            }
            let enabled = app.autolaunch().is_enabled().unwrap_or(false);
            let _ = tauri::async_runtime::block_on(async {
                setup_state
                    .db
                    .meta_set(
                        META_DESKTOP_AUTOSTART,
                        if enabled { "1" } else { "0" },
                    )
                    .await
            });
            Ok(())
        })
        // WF-CUSTOM: DP4 单实例必须第一个注册；二次启动 show + focus 主窗 [M3-T21]
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            // WF-CUSTOM: T23/H 门禁② 二次启动证据——show+focus 主窗后退出（不新建窗口） [2026-12]
            log::info!("single-instance: second launch -> show+focus main window");
            if let Some(window) = app.get_webview_window("main") {
                let _ = window.show();
                let _ = window.set_focus();
            }
        }))
        // WF-CUSTOM: T24 日志统一——plugin-log 落 ~/logs/wf-tauri-chat/（Info/KeepOne/10MB） [2026-12]
        .plugin(plugin_log)
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_autostart::init(
            tauri_plugin_autostart::MacosLauncher::LaunchAgent,
            None,
        ))
        .plugin(tauri_plugin_dialog::init())
        // WF-CUSTOM: I-13 opener 插件未在 UI 使用（Settings 只用 dialog:allow-open），
        // 移除注册与 capability，缩小权限面；Rust 依赖保留在 gui feature（Cargo.lock 不动） [2026-12]
        .manage(state)
        .invoke_handler(tauri::generate_handler![
            app_state,
            login,
            connect,
            disconnect,
            send_text,
            resend_message,
            list_conversations,
            list_messages,
            mark_read,
            set_active,
            set_flags,
            total_unread,
            get_profile,
            refresh_profile,
            export_diagnostics
        ])
}

/// app_state：连接状态 + 配置摘要（DP3）。
///
/// WF-CUSTOM: T24 自启本地态同步——Settings 切换 plugin 后调用本命令回写 meta
/// `desktop_autostart`（不新增 IPC 命令，保持 15 command 冻结快照） [2026-12]
#[tauri::command]
async fn app_state(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> Result<AppStateDto, IpcError> {
    let enabled = app.autolaunch().is_enabled().unwrap_or(false);
    let _ = state
        .db
        .meta_set(
            META_DESKTOP_AUTOSTART,
            if enabled { "1" } else { "0" },
        )
        .await;
    let conn = {
        let guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            Some(session) => commands::get_connection_state(session),
            None => ConnStateDto::from_conn_state(ConnState::Disconnected),
        }
    };
    let self_user_id = state
        .self_user
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .unwrap_or_default();
    Ok(AppStateDto {
        conn,
        version: env!("CARGO_PKG_VERSION").to_string(),
        self_user_id,
        data_dir: state.data_dir.to_string_lossy().to_string(),
        degraded: state.degraded,
    })
}

/// login：账号密码登录（token 不下发 IPC，只回 userId/userName/expiresTs）。
#[tauri::command]
async fn login(
    state: State<'_, Arc<AppState>>,
    mobile: String,
    password: String,
    client_id: String,
) -> Result<LoginReplyDto, IpcError> {
    let cred = Cred::new(mobile, password, client_id);
    let reply = commands::login(&state.cfg, &cred).await?;
    let expires_ts = now_ms() + TOKEN_TTL_MS;
    {
        let mut guard = state
            .cred
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(cred);
    }
    {
        let mut guard = state
            .self_user
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(reply.user_id.clone());
    }
    log::info!("ipc login ok user_id={}", reply.user_id);
    Ok(LoginReplyDto {
        user_id: reply.user_id,
        user_name: reply.user_name,
        expires_ts: expires_ts.to_string(),
    })
}

/// connect：建 ImSession + 启动 engine 与事件泵（DP3）。
#[tauri::command]
async fn connect(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> Result<ConnectReply, IpcError> {
    // WF-CUSTOM: G-1 二次 connect 不挂起——入口先停旧泵（对齐 disconnect「先泵后引擎」顺序）。
    // 泵持 engine AsyncMutex 跨 next_event().await；abort 使泵 future 被丢弃并释放锁，
    // 后续 engine.lock() 有界完成，不再无限阻塞 [2026-12]
    {
        let mut guard = state.pump.lock().await;
        if let Some(old) = guard.take() {
            old.abort();
        }
    }
    let cred = {
        let guard = state
            .cred
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    };
    let Some(cred) = cred else {
        return Err(IpcError::new("auth", "未登录"));
    };
    let (session, reply) = commands::connect(&state.cfg, &cred).await?;
    let session = Arc::new(session);
    let self_user = session.login_result().user_id.clone();
    log::info!("ipc connect ok user_id={}", self_user);
    {
        let mut guard = state
            .self_user
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(self_user.clone());
    }
    {
        let mut guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(session.clone());
    }
    // 事件泵：PushDispatcher -> engine -> EngineHandle -> pump -> app.emit
    let events = session.take_events().await;
    let (dispatcher, rx) = PushDispatcher::new(session.clone(), events);
    tokio::spawn(dispatcher.run());
    let engine = ImEngine::new(
        session.clone(),
        state.db.clone(),
        EngineConfig::new(self_user, Arc::new(SystemClock)),
    );
    let handle = engine.spawn(rx);
    // WF-CUSTOM: Batch G S1 取运行中引擎句柄（refresh_profile 复用同一 coordinator/TTL） [2026-12]
    let engine_core = handle.engine();
    {
        let mut guard = state
            .engine_core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(engine_core);
    }
    {
        // WF-CUSTOM: G-1 旧 EngineHandle 被替换时 Drop 会 abort 旧引擎任务（重连幂等） [2026-12]
        let mut guard = state.engine.lock().await;
        *guard = Some(handle);
    }
    let app_state = state.inner().clone();
    let pump = tokio::spawn(pump_events(app, app_state));
    {
        let mut guard = state.pump.lock().await;
        if let Some(old) = guard.take() {
            old.abort();
        }
        *guard = Some(pump);
    }
    Ok(reply)
}

/// disconnect：停事件泵 + 关 engine + 主动断开（幂等）。
#[tauri::command]
async fn disconnect(state: State<'_, Arc<AppState>>) -> Result<(), IpcError> {
    {
        let mut guard = state.pump.lock().await;
        if let Some(handle) = guard.take() {
            handle.abort();
        }
    }
    {
        let mut guard = state.engine.lock().await;
        if let Some(mut handle) = guard.take() {
            handle.shutdown().await;
        }
    }
    // WF-CUSTOM: Batch G S1 断开时清运行中引擎句柄（refresh_profile 不再可用） [2026-12]
    {
        let mut guard = state
            .engine_core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }
    let session = {
        let mut guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.take()
    };
    if let Some(session) = session {
        commands::disconnect(&session).await?;
    }
    Ok(())
}

/// send_text：发送文本（MS ack 双 BE64 -> IPC string）。
#[tauri::command]
async fn send_text(
    state: State<'_, Arc<AppState>>,
    conv_type: i32,
    target: String,
    line: i32,
    text: String,
) -> Result<SendTextReply, IpcError> {
    let session = {
        let guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    };
    let Some(session) = session else {
        return Err(IpcError::new("network", "未连接"));
    };
    let args = SendTextArgs {
        conv_type,
        target,
        text,
        line,
    };
    let reply = commands::send_text(&session, args).await?;
    log::info!("ipc send_text ok message_id={}", reply.message_id);
    Ok(reply)
}

/// resend_message：重发 outbox 条目（T16）。
#[tauri::command]
async fn resend_message(
    state: State<'_, Arc<AppState>>,
    seq: String,
) -> Result<SendTextReply, IpcError> {
    let seq = seq
        .parse::<i64>()
        .map_err(|_| IpcError::new("protocol", "seq 非法"))?;
    let session = {
        let guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    };
    let Some(session) = session else {
        return Err(IpcError::new("network", "未连接"));
    };
    let sent = session
        .resend_message(&state.db, seq)
        .await
        .map_err(IpcError::from)?;
    Ok(SendTextReply::from(sent))
}

/// list_conversations：会话列表（top DESC, last_ts DESC）。
#[tauri::command]
async fn list_conversations(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<ConversationRowDto>, IpcError> {
    commands::list_conversations(&state.db, CONVERSATIONS_LIMIT, 0).await
}

/// list_messages：历史分页（before_seq 为本地 seq 十进制 string）。
#[tauri::command]
async fn list_messages(
    state: State<'_, Arc<AppState>>,
    conv_type: i32,
    target: String,
    line: i32,
    before_seq: Option<String>,
    limit: u32,
) -> Result<HistoryPageDto, IpcError> {
    let page = commands::list_messages(
        &state.db,
        conv_type,
        &target,
        line,
        before_seq,
        limit,
    )
    .await?;
    log::info!(
        "ipc list_messages conv={}:{}:{} count={} has_more={}",
        conv_type, target, line, page.messages.len(), page.has_more
    );
    Ok(page)
}

/// mark_read：未读清零（read_seq 由 UI 取会话 last_seq；M2 冻结签名要求显式游标）。
#[tauri::command]
async fn mark_read(
    state: State<'_, Arc<AppState>>,
    conv_type: i32,
    target: String,
    line: i32,
    read_seq: String,
) -> Result<(), IpcError> {
    commands::mark_read(&state.db, conv_type, &target, line, read_seq.clone()).await?;
    log::info!(
        "ipc mark_read conv={}:{}:{} read_seq={}",
        conv_type, target, line, read_seq
    );
    Ok(())
}

/// set_active：当前打开会话（DP3 例外：直接转调 ConversationStore）。
#[tauri::command]
async fn set_active(
    state: State<'_, Arc<AppState>>,
    conv_type: Option<i32>,
    target: Option<String>,
    line: Option<i32>,
) -> Result<(), IpcError> {
    let key = match (conv_type, target, line) {
        (Some(conv_type), Some(target), Some(line)) => {
            Some(ConvKey::new(conv_type, target, line))
        }
        _ => None,
    };
    ConversationStore::set_active(&state.db, key.as_ref())
        .await
        .map_err(|err| IpcError::from_store_error(&err))
}

/// set_flags：置顶/免打扰本地位。
#[tauri::command]
async fn set_flags(
    state: State<'_, Arc<AppState>>,
    conv_type: i32,
    target: String,
    line: i32,
    top: Option<bool>,
    mute: Option<bool>,
) -> Result<(), IpcError> {
    commands::set_flags(&state.db, conv_type, &target, line, top, mute).await
}

/// total_unread：全部会话未读和。
#[tauri::command]
async fn total_unread(state: State<'_, Arc<AppState>>) -> Result<UnreadDto, IpcError> {
    commands::total_unread(&state.db).await
}

/// get_profile：本地资料缓存读取（DP3 例外：直接转调 ProfileStore）。
#[tauri::command]
async fn get_profile(
    state: State<'_, Arc<AppState>>,
    ids: Vec<String>,
    kind: Option<String>,
) -> Result<Vec<ProfileDto>, IpcError> {
    let kind = kind.unwrap_or_else(|| "user".to_string());
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if kind == "group" {
            match ProfileStore::get_group(&state.db, &id).await {
                Ok(Some(profile)) => out.push(ProfileDto::from_group(profile)),
                Ok(None) => out.push(ProfileDto::missing_group(id)),
                Err(err) => return Err(IpcError::from_store_error(&err)),
            }
        } else {
            match ProfileStore::get_user(&state.db, &id).await {
                Ok(Some(profile)) => out.push(ProfileDto::from_user(profile)),
                Ok(None) => out.push(ProfileDto::missing_user(id)),
                Err(err) => return Err(IpcError::from_store_error(&err)),
            }
        }
    }
    Ok(out)
}

/// refresh_profile：拉取并写资料缓存（DP3 例外：转调运行中 ImEngine::refresh_users/groups）。
///
/// WF-CUSTOM: Batch G S1 收口——复用 AppState.engine 运行中句柄的 ImEngine（engine_core），
/// 消除临时 ImEngine::new 造成的双 ProfileCoordinator/TTL 失效；刷新成功后照发
/// profile/updated 事件（kind + 实际写缓存的 ids） [2026-12]
#[tauri::command]
async fn refresh_profile(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    ids: Vec<String>,
    kind: Option<String>,
) -> Result<Vec<ProfileDto>, IpcError> {
    let engine = {
        let guard = state
            .engine_core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.clone()
    };
    let Some(engine) = engine else {
        return Err(IpcError::new("network", "未连接"));
    };
    let kind = kind.unwrap_or_else(|| "user".to_string());
    if kind == "group" {
        let profiles = engine
            .refresh_groups(&ids)
            .await
            .map_err(IpcError::from)?;
        let refreshed: Vec<String> = profiles
            .iter()
            .filter(|profile| !profile.group_id.is_empty())
            .map(|profile| profile.group_id.clone())
            .collect();
        let _ = app.emit(
            events::PROFILE_UPDATED,
            ProfileUpdatedDto {
                kind: "group".to_string(),
                ids: refreshed,
            },
        );
        Ok(profiles.into_iter().map(ProfileDto::from_group).collect())
    } else {
        let profiles = engine
            .refresh_users(&ids)
            .await
            .map_err(IpcError::from)?;
        let refreshed: Vec<String> = profiles
            .iter()
            .filter(|profile| !profile.uid.is_empty())
            .map(|profile| profile.uid.clone())
            .collect();
        let _ = app.emit(
            events::PROFILE_UPDATED,
            ProfileUpdatedDto {
                kind: "user".to_string(),
                ids: refreshed,
            },
        );
        Ok(profiles.into_iter().map(ProfileDto::from_user).collect())
    }
}

/// export_diagnostics：T24 诊断导出（platform 基础快照 + 版本/conn/最近错误/store/meta；
/// 全部脱敏，H 门禁⑧）。
#[tauri::command]
async fn export_diagnostics(
    state: State<'_, Arc<AppState>>,
    dir: String,
) -> Result<ExportReply, IpcError> {
    // WF-CUSTOM: G-7 目录白名单——只允许 data_dir 或用户主目录内的路径，拒绝任意路径
    // （先对最近存在的祖先做 realpath 校验，避免为任意路径先建目录） [2026-12]
    let dir = resolve_allowed_dir(&dir, &state.data_dir)?;
    // WF-CUSTOM: T24 platform::export_diagnostics 实装接线——平台层先落基础快照（版本/平台/
    // 缓存目录）并创建目录；本层在同一路径合并为完整诊断包（覆盖写入） [2026-12]
    let base_path = state
        .platform
        .export_diagnostics(&dir)
        .map_err(|err| IpcError::new("io", format!("诊断导出失败: {err}")))?;
    let conn = {
        let guard = state
            .session
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            Some(session) => commands::get_connection_state(session),
            None => ConnStateDto::from_conn_state(ConnState::Disconnected),
        }
    };
    let self_user_id_present = state
        .self_user
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_some();
    let store = diagnostics::collect_store_stats(&state.db)
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    let meta = state
        .db
        .meta_all()
        .await
        .map_err(|err| IpcError::from_store_error(&err))?;
    let mut recent_errors: Vec<String> = state.startup_errors.clone();
    {
        let guard = state
            .recent_errors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        recent_errors.extend(guard.iter().cloned());
    }
    let payload = diagnostics::build_diagnostics(&DiagnosticsInput {
        version: env!("CARGO_PKG_VERSION").to_string(),
        platform: std::env::consts::OS.to_string(),
        exported_at_ms: now_ms(),
        conn,
        self_user_id_present,
        data_dir: state.data_dir.to_string_lossy().to_string(),
        cache_dir: state.platform.cache_dir().to_string_lossy().to_string(),
        degraded: state.degraded,
        recent_errors,
        store,
        meta,
    });
    let path = diagnostics::write_diagnostics_at(&base_path, &payload)
        .map_err(|err| IpcError::new("io", format!("诊断导出失败: {err}")))?;
    // WF-CUSTOM: T24 meta 记录最近一次导出（path|timestamp_ms） [2026-12]
    let _ = state
        .db
        .meta_set(
            META_DIAGNOSTICS_LAST_EXPORT,
            &format!("{}|{}", path.to_string_lossy(), now_ms()),
        )
        .await;
    Ok(ExportReply {
        path: path.to_string_lossy().to_string(),
    })
}

/// 事件泵：engine 事件 -> IPC 事件；conversation/updated 按 ConvKey 合并、50ms debounce。
async fn pump_events(app: AppHandle, state: Arc<AppState>) {
    let mut ticker = tokio::time::interval(Duration::from_millis(DEBOUNCE_MS));
    let mut pending: HashMap<ConvKey, ConversationRowDto> = HashMap::new();
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                for (_, row) in pending.drain() {
                    log::info!("ipc event {}", events::CONVERSATION_UPDATED);
                    let _ = app.emit(events::CONVERSATION_UPDATED, row);
                }
            }
            event = async {
                let mut guard = state.engine.lock().await;
                match guard.as_mut() {
                    Some(handle) => handle.next_event().await,
                    None => None,
                }
            } => {
                match event {
                    Some(EngineEvent::ConversationUpdated(row)) => {
                        let key = ConvKey::new(row.conv_type, row.target.clone(), row.line);
                        pending.insert(key, ConversationRowDto::from(row));
                    }
                    Some(other) => {
                        // WF-CUSTOM: T23 通知——收到消息且（窗口失焦或会话未打开）且会话非免打扰
                        // 时实发系统通知（DP4：窗口聚焦且会话 active 时不发） [2026-12]
                        if let EngineEvent::MessageStored { message, .. } = &other {
                            notify_if_needed(&app, &state, message).await;
                        }
                        let self_user = state
                            .self_user
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .clone()
                            .unwrap_or_default();
                        for ipc in engine_event_to_ipc(other, &self_user) {
                            // WF-CUSTOM: T24 最近错误环形缓冲（诊断导出用；只存已脱敏类别文案） [2026-12]
                            if let IpcEvent::LogError(ref payload) = ipc {
                                let mut guard = state
                                    .recent_errors
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                if guard.len() >= diagnostics::RECENT_ERRORS_LIMIT {
                                    guard.pop_front();
                                }
                                guard.push_back(payload.message.clone());
                            }
                            emit_ipc(&app, ipc);
                        }
                    }
                    None => break,
                }
            }
        }
    }
    for (_, row) in pending.drain() {
        let _ = app.emit(events::CONVERSATION_UPDATED, row);
    }
}

/// WF-CUSTOM: T23 通知判定——免打扰会话不发；窗口聚焦且会话 active 时不发；其余实发。
/// 通知正文取 push_content（服务端推送摘要），不落库、不含 token/secret [2026-12]
async fn notify_if_needed(app: &AppHandle, state: &Arc<AppState>, message: &Message) {
    let self_user = state
        .self_user
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
        .unwrap_or_default();
    let target = person_peer(
        message.conversation.r#type,
        &message.conversation.target,
        &message.from_user,
        &self_user,
    )
    .to_string();
    let key = ConvKey::new(message.conversation.r#type, target, message.conversation.line);
    let row = ConversationStore::get(&state.db, key.clone())
        .await
        .ok()
        .flatten();
    if row.map(|row| row.mute).unwrap_or(false) {
        return;
    }
    let active = ConversationStore::active(&state.db).await.ok().flatten();
    let is_active = active.as_ref() == Some(&key);
    let focused = app
        .get_webview_window("main")
        .map(|window| window.is_focused().unwrap_or(false))
        .unwrap_or(false);
    if focused && is_active {
        return;
    }
    let body = if message.content.push_content.is_empty() {
        message.content.searchable_content.clone()
    } else {
        message.content.push_content.clone()
    };
    if let Err(err) = state.platform.notify(app, "野火IM", &body, false) {
        log::warn!("platform notify failed: {err}");
    }
}

/// EngineEvent -> IPC 事件（MessageStored 的 target 必须归一，禁止透传原始 pb target）。
fn engine_event_to_ipc(event: EngineEvent, self_user: &str) -> Vec<IpcEvent> {
    match event {
        EngineEvent::State(conn) => {
            vec![IpcEvent::ConnState(ConnStateDto::from_conn_state(conn))]
        }
        EngineEvent::MessageStored { seq, message } => {
            // WF-CUSTOM: M3-T21 事件桥归一——单聊 target==self 时取 from_user，禁止把未归一
            // target 透给 UI（T20 遗留收口） [M3-T21]
            let target = person_peer(
                message.conversation.r#type,
                &message.conversation.target,
                &message.from_user,
                self_user,
            )
            .to_string();
            let conversation = ConversationDto {
                conv_type: message.conversation.r#type,
                target: target.clone(),
                line: message.conversation.line,
            };
            let received = MsgReceivedDto {
                message_id: message.message_id.to_string(),
                conversation: conversation.clone(),
                from_user: message.from_user.clone(),
                content: MessageContentDto {
                    content_type: message.content.r#type,
                    searchable_content: message.content.searchable_content.clone(),
                    push_content: message.content.push_content.clone(),
                    persist_flag: message.content.persist_flag,
                },
                server_timestamp: message.server_timestamp.to_string(),
                to_user: message.to_user.clone(),
                to: message.to.clone(),
            };
            let mut out = vec![IpcEvent::MsgReceived(received)];
            if let Some(seq) = seq {
                out.push(IpcEvent::MsgStored(StoredMessageDto {
                    seq: seq.to_string(),
                    message_id: Some(message.message_id.to_string()),
                    conversation,
                    from_user: message.from_user.clone(),
                    to_user: message.to_user.clone(),
                    content_type: message.content.r#type,
                    searchable_content: message.content.searchable_content.clone(),
                    push_content: message.content.push_content.clone(),
                    persist_flag: message.content.persist_flag,
                    server_ts: message.server_timestamp.to_string(),
                    local_ts: message.server_timestamp.to_string(),
                    status: 1,
                    error_code: None,
                    is_from_self: message.from_user == self_user,
                    gap_before: false,
                }));
            }
            out
        }
        EngineEvent::ConversationUpdated(row) => {
            vec![IpcEvent::ConversationUpdated(ConversationRowDto::from(row))]
        }
        EngineEvent::ProfileUpdated { kind, ids } => {
            vec![IpcEvent::ProfileUpdated(ProfileUpdatedDto {
                kind: match kind {
                    ProfileKind::User => "user".to_string(),
                    ProfileKind::Group => "group".to_string(),
                },
                ids,
            })]
        }
        EngineEvent::PullFailed(err) => {
            vec![IpcEvent::LogError(LogErrorDto::error(format!(
                "pull failed: {err}"
            )))]
        }
        EngineEvent::Kicked(reason) => vec![
            IpcEvent::ConnState(ConnStateDto::from_conn_state(ConnState::Kicked)),
            IpcEvent::LogError(LogErrorDto::error(format!("kicked: {reason}"))),
        ],
        EngineEvent::StoreFailed(err) => {
            vec![IpcEvent::LogError(LogErrorDto::error(format!(
                "store failed: {}",
                crate::im::engine::store_error_category(&err)
            )))]
        }
        EngineEvent::Duplicate { .. } => Vec::new(),
    }
}

/// 单一 emit 点（事件名来自 ipc::events 常量表）。
fn emit_ipc(app: &AppHandle, event: IpcEvent) {
    log::info!("ipc event {}", event.name());
    let result = match event {
        IpcEvent::ConnState(payload) => app.emit(events::CONN_STATE, payload),
        IpcEvent::MsgReceived(payload) => app.emit(events::MSG_RECEIVED, payload),
        IpcEvent::MsgSent(payload) => app.emit(events::MSG_SENT, payload),
        IpcEvent::MsgFailed(payload) => app.emit(events::MSG_FAILED, payload),
        IpcEvent::LogError(payload) => app.emit(events::LOG_ERROR, payload),
        IpcEvent::ConversationUpdated(payload) => {
            app.emit(events::CONVERSATION_UPDATED, payload)
        }
        IpcEvent::MsgStored(payload) => app.emit(events::MSG_STORED, payload),
        IpcEvent::ProfileUpdated(payload) => app.emit(events::PROFILE_UPDATED, payload),
    };
    if let Err(err) = result {
        eprintln!("emit failed: {err}");
    }
}

/// app_state 返回形状（DP3：conn/version/selfUserId/dataDir）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppStateDto {
    pub conn: ConnStateDto,
    pub version: String,
    pub self_user_id: String,
    pub data_dir: String,
    /// WF-CUSTOM: G-4 非持久模式标志（Db::open 失败降级内存库） [2026-12]
    pub degraded: bool,
}

/// login 返回形状（token 不下发；expiresTs 为登录时刻 + 24h）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LoginReplyDto {
    pub user_id: String,
    pub user_name: String,
    pub expires_ts: String,
}

/// 资料 DTO（user/group 统一形状；display_name_or_id 为 UI 兜底名）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProfileDto {
    pub kind: String,
    pub id: String,
    pub name: String,
    pub display_name: String,
    pub portrait: String,
    pub not_found: bool,
    pub not_modified: bool,
    pub display_name_or_id: String,
}

impl ProfileDto {
    fn from_user(profile: UserProfile) -> Self {
        let display_name_or_id = profile.display_name_or_uid();
        Self {
            kind: "user".to_string(),
            id: profile.uid,
            name: profile.name,
            display_name: profile.display_name,
            portrait: profile.portrait,
            not_found: profile.not_found,
            not_modified: profile.not_modified,
            display_name_or_id,
        }
    }

    fn from_group(profile: GroupProfile) -> Self {
        let display_name_or_id = profile.display_name_or_id();
        Self {
            kind: "group".to_string(),
            id: profile.group_id,
            name: profile.name,
            display_name: String::new(),
            portrait: profile.portrait,
            not_found: profile.not_found,
            not_modified: profile.not_modified,
            display_name_or_id,
        }
    }

    fn missing_user(uid: String) -> Self {
        Self {
            kind: "user".to_string(),
            id: uid.clone(),
            name: uid.clone(),
            display_name: String::new(),
            portrait: String::new(),
            not_found: true,
            not_modified: false,
            display_name_or_id: uid,
        }
    }

    fn missing_group(gid: String) -> Self {
        Self {
            kind: "group".to_string(),
            id: gid.clone(),
            name: gid.clone(),
            display_name: String::new(),
            portrait: String::new(),
            not_found: true,
            not_modified: false,
            display_name_or_id: gid,
        }
    }
}

/// export_diagnostics 返回形状（T24 骨架）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportReply {
    pub path: String,
}

/// WF-CUSTOM: G-7 诊断导出目录白名单校验——请求路径的最近存在祖先 realpath 必须位于
/// 用户主目录或 data_dir 内；返回原请求路径（未创建），由调用方 create_dir_all [2026-12]
fn resolve_allowed_dir(raw: &str, data_dir: &Path) -> Result<PathBuf, IpcError> {
    let requested = PathBuf::from(raw);
    // 向上找最近存在的祖先（相对路径按当前工作目录解析）
    let mut probe = if requested.is_absolute() {
        requested.clone()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(&requested))
            .unwrap_or_else(|_| requested.clone())
    };
    let mut existing: Option<PathBuf> = None;
    loop {
        if probe.exists() {
            existing = Some(probe.clone());
            break;
        }
        match probe.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => {
                probe = parent.to_path_buf();
            }
            _ => break,
        }
    }
    let Some(existing) = existing else {
        return Err(IpcError::new("io", "目录不在允许范围"));
    };
    let canonical = std::fs::canonicalize(&existing)
        .map_err(|_| IpcError::new("io", "目录不在允许范围"))?;
    let home = dirs::home_dir().and_then(|dir| std::fs::canonicalize(dir).ok());
    let data = std::fs::canonicalize(data_dir).ok();
    let allowed = home
        .as_ref()
        .map(|home| canonical.starts_with(home))
        .unwrap_or(false)
        || data
            .as_ref()
            .map(|data| canonical.starts_with(data))
            .unwrap_or(false);
    if !allowed {
        return Err(IpcError::new("io", "目录不在允许范围"));
    }
    Ok(requested)
}

/// 当前毫秒（expiresTs/诊断文件名用）。
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}
