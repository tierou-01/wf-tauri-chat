// WF-CUSTOM: 唯一入库编排层（消费 PushEvent -> 落库 -> 转发 EngineEvent；去重权威在 DB UNIQUE） [M2-T12]
// 边界：engine 不直接操作 MQTT；MS 直投 message_id=0 不入库，只发事件（草案 §4 口径）。
use std::sync::Arc;

use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

use crate::im::clock::Clock;
use crate::im::error::ImError;
use crate::im::push::PushEvent;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::pb::msgs::Message;
use crate::store::conversation::ConversationRow;
use crate::store::db::Db;
use crate::store::error::StoreError;
use crate::store::message::{MessageStore, MsgStatus, StoredMessage};

/// 资料类型（T15 用；本批只定义事件形状）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileKind {
    User,
    Group,
}

/// 引擎配置（self_user 用于 is_from_self；clock 注入 local_ts）。
#[derive(Clone)]
pub struct EngineConfig {
    pub self_user: String,
    pub clock: Arc<dyn Clock>,
}

impl EngineConfig {
    /// 构造引擎配置。
    pub fn new(self_user: impl Into<String>, clock: Arc<dyn Clock>) -> Self {
        Self {
            self_user: self_user.into(),
            clock,
        }
    }
}

/// 引擎下游事件（供 IPC/headless 消费）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineEvent {
    /// 消息已入库（seq=None 表示 MS 直投 message_id=0，未入库）
    MessageStored { seq: Option<i64>, message: Message },
    /// 重复消息（DB UNIQUE 命中）
    Duplicate { message_id: u64 },
    /// 会话摘要更新（T13 填充后启用）
    ConversationUpdated(ConversationRow),
    /// 资料缓存更新（T15）
    ProfileUpdated { kind: ProfileKind, ids: Vec<String> },
    /// 拉取失败
    PullFailed(ImError),
    /// 连接状态迁移
    State(ConnState),
    /// ROFL 被踢下线
    Kicked(String),
    /// 入库失败（本批新增：错误需向上游传播，避免静默丢消息）
    StoreFailed(StoreError),
}

/// 引擎句柄（事件接收端 + 关闭信号）。
pub struct EngineHandle {
    task: Option<JoinHandle<()>>,
    shutdown: Arc<Notify>,
    events: mpsc::UnboundedReceiver<EngineEvent>,
}

impl EngineHandle {
    /// 取下一条引擎事件（通道关闭返回 None）。
    pub async fn next_event(&mut self) -> Option<EngineEvent> {
        self.events.recv().await
    }

    /// 关闭引擎并等待任务退出。
    pub async fn shutdown(&mut self) {
        self.shutdown.notify_one();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for EngineHandle {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// WF-CUSTOM: StoreError -> 诊断类别（不含路径/内容明文，避免日志泄露敏感信息） [M2-T11]
fn store_error_category(err: &StoreError) -> String {
    match err {
        StoreError::Io { .. } => "io".to_string(),
        StoreError::Sql(kind) => format!("sql:{kind}"),
        StoreError::Migration { version } => format!("migration:{version}"),
        StoreError::NotFound => "not_found".to_string(),
        StoreError::Locked => "locked".to_string(),
        StoreError::Corrupt => "corrupt".to_string(),
    }
}

/// 唯一入库编排层。
pub struct ImEngine {
    session: Arc<ImSession>,
    db: Arc<Db>,
    config: EngineConfig,
}

impl ImEngine {
    /// 构造引擎（冻结 §3 签名）。
    pub fn new(session: Arc<ImSession>, db: Arc<Db>, config: EngineConfig) -> Self {
        Self {
            session,
            db,
            config,
        }
    }

    /// 会话引用（诊断/上层复用）。
    pub fn session(&self) -> &Arc<ImSession> {
        &self.session
    }

    /// 启动引擎：消费 PushEvent，产出 EngineEvent。
    pub fn spawn(self, mut rx: mpsc::UnboundedReceiver<PushEvent>) -> EngineHandle {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        let shutdown_for_task = Arc::clone(&shutdown);
        let task = tokio::spawn(async move {
            // WF-CUSTOM: M2-T11 最小接线——engine 启动时把会话挂到存储（read_head 重启恢复）；
            // 失败时 eprintln 诊断（只报错误类别，不含内容明文/路径敏感信息），不再静默 [M2-T11]
            if let Err(err) = self.session.attach_store(Arc::clone(&self.db)).await {
                eprintln!(
                    "engine: attach_store failed (category={})",
                    store_error_category(&err)
                );
            }
            loop {
                tokio::select! {
                    _ = shutdown_for_task.notified() => break,
                    event = rx.recv() => {
                        let Some(event) = event else { break };
                        for out in self.handle(event).await {
                            if event_tx.send(out).is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        });
        EngineHandle {
            task: Some(task),
            shutdown,
            events: event_rx,
        }
    }

    /// 事件分发：消息入库，其余事件原样转发。
    async fn handle(&self, event: PushEvent) -> Vec<EngineEvent> {
        match event {
            PushEvent::Message(message) => self.ingest(message).await,
            PushEvent::PullFailed(err) => vec![EngineEvent::PullFailed(err)],
            PushEvent::State(state) => vec![EngineEvent::State(state)],
            PushEvent::Kicked(reason) => vec![EngineEvent::Kicked(reason)],
        }
    }

    /// 入库：message_id=0 只发事件；正常 id 走 DB UNIQUE 幂等。
    async fn ingest(&self, message: Message) -> Vec<EngineEvent> {
        if message.message_id == 0 {
            return vec![EngineEvent::MessageStored {
                seq: None,
                message,
            }];
        }
        let stored = self.to_stored(&message);
        match MessageStore::insert(&self.db, &stored).await {
            Ok(Some(seq)) => vec![EngineEvent::MessageStored {
                seq: Some(seq),
                message,
            }],
            Ok(None) => vec![EngineEvent::Duplicate {
                message_id: message.message_id,
            }],
            Err(err) => vec![EngineEvent::StoreFailed(err)],
        }
    }

    /// pb Message -> 领域 StoredMessage（content_type 原样存，不在库内解释）。
    fn to_stored(&self, message: &Message) -> StoredMessage {
        StoredMessage {
            seq: None,
            message_id: Some(message.message_id),
            conv_type: message.conversation.r#type,
            target: message.conversation.target.clone(),
            line: message.conversation.line,
            from_user: message.from_user.clone(),
            to_user: message.to_user.clone(),
            content_type: message.content.r#type,
            searchable: message.content.searchable_content.clone(),
            push_content: message.content.push_content.clone(),
            raw_content: None,
            persist_flag: message.content.persist_flag,
            server_ts: message.server_timestamp,
            local_ts: self.config.clock.now_ms(),
            status: MsgStatus::Sent,
            error_code: None,
            is_from_self: message.from_user == self.config.self_user,
            gap_before: false,
        }
    }
}
