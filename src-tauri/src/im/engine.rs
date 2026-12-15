// WF-CUSTOM: 唯一入库编排层（消费 PushEvent -> 落库 -> 会话/未读/资料更新 -> 转发 EngineEvent） [M2-T12]
// 边界：engine 不直接操作 MQTT；MS 直投 message_id=0 不入库，只发事件（草案 §4 口径）。
// Batch E：T13 会话/未读、T14 gap 检测（ingest_batch 批次入口）、T15 资料缓存写库入口。
use std::collections::HashSet;
use std::sync::Arc;

use sqlx::Row;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;

use crate::im::clock::Clock;
// WF-CUSTOM: M3-T20 单聊对端归一（gap 键 == 入库键） [M3-T20]
use crate::im::convkey::person_peer;
use crate::im::error::ImError;
use crate::im::profile::ProfileCoordinator;
use crate::im::push::PushEvent;
use crate::im::session::ImSession;
use crate::im::state::ConnState;
use crate::pb::msgs::{Message, PullMessageResult};
use crate::store::conversation::{ConvKey, ConversationRow, ConversationStore};
use crate::store::db::{Db, META_GAP_EVENTS, META_GAP_LAST};
use crate::store::error::StoreError;
use crate::store::message::{MessageStore, MsgStatus, StoredMessage};
use crate::store::profile::{GroupProfile, ProfileStore, UserProfile};

/// 资料类型（T15 用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProfileKind {
    User,
    Group,
}

/// 资料拉取批次（engine 唯一写库入口消费）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProfileBatch {
    /// 用户资料批次
    Users(Vec<UserProfile>),
    /// 群资料批次
    Groups(Vec<GroupProfile>),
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
///
/// WF-CUSTOM: 保留大变体不装箱（clippy::large_enum_variant）——MessageStored 的 message
/// 是事件流主载荷，Box 化会改变契约用例（tests/contract/engine_ingest.rs、
/// d_independent.rs 的 `MessageStored { seq, message }` 解构）与 docs/proto-spec.md 固化
/// 的事件形状，且每条入库消息多一次堆分配；事件为内部类型，不涉及 wire/序列化语义。 [2026-12]
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineEvent {
    /// 消息已入库（seq=None 表示 MS 直投 message_id=0，未入库）
    MessageStored { seq: Option<i64>, message: Message },
    /// 重复消息（DB UNIQUE 命中）
    Duplicate { message_id: u64 },
    /// 会话摘要更新（T13）
    ConversationUpdated(ConversationRow),
    /// 资料缓存更新（T15）
    ProfileUpdated { kind: ProfileKind, ids: Vec<String> },
    /// 拉取失败
    PullFailed(ImError),
    /// 连接状态迁移
    State(ConnState),
    /// ROFL 被踢下线
    Kicked(String),
    /// 入库失败（错误需向上游传播，避免静默丢消息）
    StoreFailed(StoreError),
}

/// 引擎句柄（运行中引擎句柄 + 事件接收端 + 关闭信号）。
///
/// WF-CUSTOM: Batch G S1——句柄持有运行中 ImEngine 的 Arc，供 IPC refresh_profile 复用同一
/// ProfileCoordinator（消除临时 ImEngine::new 造成的双写缓存/TTL 失效） [2026-12]
pub struct EngineHandle {
    engine: Arc<ImEngine>,
    task: Option<JoinHandle<()>>,
    shutdown: Arc<Notify>,
    events: mpsc::UnboundedReceiver<EngineEvent>,
}

impl EngineHandle {
    /// WF-CUSTOM: Batch G S1 运行中引擎句柄（refresh_profile 复用同一 coordinator/TTL） [2026-12]
    pub fn engine(&self) -> Arc<ImEngine> {
        Arc::clone(&self.engine)
    }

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
pub(crate) fn store_error_category(err: &StoreError) -> String {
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
    profile_coordinator: ProfileCoordinator,
}

impl ImEngine {
    /// 构造引擎（冻结 §3 签名）。
    pub fn new(session: Arc<ImSession>, db: Arc<Db>, config: EngineConfig) -> Self {
        let profile_coordinator = ProfileCoordinator::new(
            Arc::clone(&session),
            Arc::clone(&db),
            Arc::clone(&config.clock),
        );
        Self {
            session,
            db,
            config,
            profile_coordinator,
        }
    }

    /// 会话引用（诊断/上层复用）。
    pub fn session(&self) -> &Arc<ImSession> {
        &self.session
    }

    /// 启动引擎：消费 PushEvent，产出 EngineEvent。
    ///
    /// WF-CUSTOM: Batch G S1——引擎本体包进 Arc，任务与 EngineHandle 共享同一实例；句柄可经
    /// engine() 取回运行中引擎供 refresh_profile 复用（不再临时 new 一份） [2026-12]
    pub fn spawn(self, mut rx: mpsc::UnboundedReceiver<PushEvent>) -> EngineHandle {
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let shutdown = Arc::new(Notify::new());
        let shutdown_for_task = Arc::clone(&shutdown);
        let engine = Arc::new(self);
        let engine_for_task = Arc::clone(&engine);
        let task = tokio::spawn(async move {
            // WF-CUSTOM: M2-T11 最小接线——engine 启动时把会话挂到存储（read_head 重启恢复）；
            // 失败时 eprintln 诊断（只报错误类别，不含内容明文/路径敏感信息），不再静默 [M2-T11]
            if let Err(err) = engine_for_task
                .session
                .attach_store(Arc::clone(&engine_for_task.db))
                .await
            {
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
                        for out in engine_for_task.handle(event).await {
                            if event_tx.send(out).is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        });
        EngineHandle {
            engine,
            task: Some(task),
            shutdown,
            events: event_rx,
        }
    }

    /// 事件分发：消息入库/会话更新，其余事件原样转发。
    async fn handle(&self, event: PushEvent) -> Vec<EngineEvent> {
        match event {
            PushEvent::Message(message) => self.ingest(message).await,
            PushEvent::PullFailed(err) => vec![EngineEvent::PullFailed(err)],
            PushEvent::State(state) => vec![EngineEvent::State(state)],
            PushEvent::Kicked(reason) => vec![EngineEvent::Kicked(reason)],
        }
    }

    /// 单条入库（spawn 路径；无批次边界，gap_before 保持 false）。
    async fn ingest(&self, message: Message) -> Vec<EngineEvent> {
        self.ingest_one(message, false).await
    }

    /// 批次入库（T14 gap 检测入口）：每个会话在本批的首条消息与本地 last_message_id 不连续时置 gap_before。
    ///
    /// WF-CUSTOM: 只标记不补齐（LRM 社区版不可用，E7）；连续性按计划口径取 last+1，
    /// 全局 message_id 增长快时可能多标记，gap_before 仅作 UI 提示（proto-spec §15 注记） [M2-T14]
    pub async fn ingest_batch(&self, messages: &[Message]) -> Vec<EngineEvent> {
        let mut seen: HashSet<ConvKey> = HashSet::new();
        let mut events = Vec::new();
        for message in messages {
            // WF-CUSTOM: M3-T20 gap 检测键与入库键一致——单聊 target==self 时取 from_user 归一 [M3-T20]
            let target = person_peer(
                message.conversation.r#type,
                &message.conversation.target,
                &message.from_user,
                &self.config.self_user,
            );
            let key = ConvKey::new(
                message.conversation.r#type,
                target,
                message.conversation.line,
            );
            let first_in_batch = seen.insert(key.clone());
            let gap_before = if first_in_batch && message.message_id != 0 {
                self.detect_gap(&key, message.message_id).await
            } else {
                false
            };
            events.extend(self.ingest_one(message.clone(), gap_before).await);
        }
        events
    }

    /// WF-CUSTOM: T18 headless ingest 生产接线——批次入库成功后才推进 read_head；
    /// D-07：入库失败轮次不推进 read_head（失败返回 Err，游标保持，重拉幂等） [M2-T18]
    pub async fn ingest_pulled(&self, result: PullMessageResult) -> Result<usize, StoreError> {
        let events = self.ingest_batch(&result.messages).await;
        let mut stored = 0usize;
        for event in events {
            match event {
                EngineEvent::StoreFailed(err) => return Err(err),
                EngineEvent::MessageStored { seq: Some(_), .. } => stored += 1,
                _ => {}
            }
        }
        self.session.advance_read_head(result.current);
        self.session.persist_read_head().await?;
        Ok(stored)
    }

    /// 入库单条：message_id=0 只发事件；正常 id 走 DB UNIQUE 幂等；新插入后更新会话/未读。
    async fn ingest_one(&self, message: Message, gap_before: bool) -> Vec<EngineEvent> {
        if message.message_id == 0 {
            return vec![EngineEvent::MessageStored { seq: None, message }];
        }
        let mut stored = self.to_stored(&message, gap_before);
        match MessageStore::insert(&self.db, &stored).await {
            Ok(Some(seq)) => {
                stored.seq = Some(seq);
                let mut events = vec![EngineEvent::MessageStored {
                    seq: Some(seq),
                    message,
                }];
                match ConversationStore::apply_message(
                    &self.db,
                    &stored,
                    &self.config.self_user,
                    self.config.clock.now_ms(),
                )
                .await
                {
                    Ok(row) => events.push(EngineEvent::ConversationUpdated(row)),
                    Err(err) => events.push(EngineEvent::StoreFailed(err)),
                }
                events
            }
            Ok(None) => {
                // WF-CUSTOM: F-1 Duplicate 分支会话补偿重放——「插入成功但 apply_message 失败」的消息
                // 在重拉轮次命中 message_id UNIQUE 走 Duplicate，此处按会话 last_seq 判定尚未计入后
                // 重放 apply_message，补齐摘要/未读；已计入则跳过（避免未读重复累加） [M2-F1]
                let mut events = vec![EngineEvent::Duplicate {
                    message_id: message.message_id,
                }];
                match self.replay_conversation(&message).await {
                    Ok(Some(row)) => events.push(EngineEvent::ConversationUpdated(row)),
                    Ok(None) => {}
                    Err(err) => events.push(EngineEvent::StoreFailed(err)),
                }
                events
            }
            Err(err) => vec![EngineEvent::StoreFailed(err)],
        }
    }

    /// WF-CUSTOM: F-1 会话补偿重放：按 message_id 取已入库行，会话缺失或 last_seq < seq 时重放
    /// apply_message（幂等补齐摘要/未读）；会话已计入该 seq 则返回 None 跳过。
    /// 边界：仅覆盖「插入成功但会话更新失败」的最新消息；更早的乱序消息若已被更新消息越过
    /// last_seq，本判定会跳过补偿（欠账登记，后续批次处理） [M2-F1]
    async fn replay_conversation(
        &self,
        message: &Message,
    ) -> Result<Option<ConversationRow>, StoreError> {
        let row = sqlx::query(
            "SELECT seq, conv_type, target, line, from_user, to_user, content_type, searchable, \
             push_content, persist_flag, server_ts, local_ts, status, error_code, is_from_self \
             FROM messages WHERE message_id = ?",
        )
        .bind(message.message_id as i64)
        .fetch_optional(self.db.pool())
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let seq: i64 = row.try_get("seq")?;
        let conv_type: i32 = row.try_get("conv_type")?;
        let target: String = row.try_get("target")?;
        let line: i32 = row.try_get("line")?;
        let key = ConvKey::new(conv_type, &target, line);
        if let Some(existing) = ConversationStore::get(&self.db, key.clone()).await?
            && existing.last_seq >= seq
        {
            return Ok(None);
        }
        let stored = StoredMessage {
            seq: Some(seq),
            message_id: Some(message.message_id),
            conv_type,
            target,
            line,
            from_user: row.try_get("from_user")?,
            to_user: row.try_get("to_user")?,
            content_type: row.try_get("content_type")?,
            searchable: row.try_get("searchable")?,
            push_content: row.try_get("push_content")?,
            raw_content: None,
            persist_flag: row.try_get("persist_flag")?,
            server_ts: row.try_get("server_ts")?,
            local_ts: row.try_get("local_ts")?,
            status: MsgStatus::from_i32(row.try_get("status")?),
            error_code: row.try_get("error_code")?,
            is_from_self: row.try_get::<i64, _>("is_from_self")? != 0,
            gap_before: false,
        };
        ConversationStore::apply_message(
            &self.db,
            &stored,
            &self.config.self_user,
            self.config.clock.now_ms(),
        )
        .await
        .map(Some)
    }

    /// T14 gap 检测：本会话首条消息的 message_id 与本地 last_message_id 不连续 -> 置位并记 meta。
    async fn detect_gap(&self, key: &ConvKey, message_id: u64) -> bool {
        let row = match ConversationStore::get(&self.db, key.clone()).await {
            Ok(Some(row)) => row,
            Ok(None) => return false,
            Err(_) => return false,
        };
        if row.last_message_id == 0 || message_id <= row.last_message_id {
            return false;
        }
        if message_id == row.last_message_id + 1 {
            return false;
        }
        // 记 meta 事件（只报计数与 conv|message_id，不含内容明文）
        let count = self
            .db
            .meta_get(META_GAP_EVENTS)
            .await
            .ok()
            .flatten()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        let _ = self.db.meta_set(META_GAP_EVENTS, &count.to_string()).await;
        let _ = self
            .db
            .meta_set(META_GAP_LAST, &format!("{key}|{message_id}"))
            .await;
        true
    }

    /// 资料批次写库（T15；engine 是唯一写库入口）。
    pub async fn apply_profiles(&self, batch: ProfileBatch) -> Vec<EngineEvent> {
        let now = self.config.clock.now_ms();
        match batch {
            ProfileBatch::Users(profiles) => {
                // WF-CUSTOM: 空 uid 不写缓存也不上报（畸形响应不产生 uid='' 行） [M2-E-J6]
                let ids: Vec<String> = profiles
                    .iter()
                    .filter(|profile| !profile.uid.is_empty())
                    .map(|profile| profile.uid.clone())
                    .collect();
                match ProfileStore::upsert_users(&self.db, &profiles, now).await {
                    Ok(()) => vec![EngineEvent::ProfileUpdated {
                        kind: ProfileKind::User,
                        ids,
                    }],
                    Err(err) => vec![EngineEvent::StoreFailed(err)],
                }
            }
            ProfileBatch::Groups(profiles) => {
                // WF-CUSTOM: 空 group_id 不写缓存也不上报（畸形响应不产生 group_id='' 行） [M2-E-J6]
                let ids: Vec<String> = profiles
                    .iter()
                    .filter(|profile| !profile.group_id.is_empty())
                    .map(|profile| profile.group_id.clone())
                    .collect();
                match ProfileStore::upsert_groups(&self.db, &profiles, now).await {
                    Ok(()) => vec![EngineEvent::ProfileUpdated {
                        kind: ProfileKind::Group,
                        ids,
                    }],
                    Err(err) => vec![EngineEvent::StoreFailed(err)],
                }
            }
        }
    }

    /// 拉取并写用户资料（T15；TTL 命中不发请求，批量 ≤100，debounce 200ms）。
    pub async fn refresh_users(&self, ids: &[String]) -> Result<Vec<UserProfile>, ImError> {
        let profiles = self.profile_coordinator.request_users(ids).await?;
        let now = self.config.clock.now_ms();
        ProfileStore::upsert_users(&self.db, &profiles, now)
            .await
            .map_err(|err| {
                // WF-CUSTOM: 只保留类别/操作，不透传 StoreError Display 全文（Io 文案含路径） [M2-E-J5]
                ImError::Protocol(format!(
                    "store: upsert_users {}",
                    store_error_category(&err)
                ))
            })?;
        Ok(profiles)
    }

    /// 拉取并写群资料（T15）。
    pub async fn refresh_groups(&self, ids: &[String]) -> Result<Vec<GroupProfile>, ImError> {
        let profiles = self.profile_coordinator.request_groups(ids).await?;
        let now = self.config.clock.now_ms();
        ProfileStore::upsert_groups(&self.db, &profiles, now)
            .await
            .map_err(|err| {
                // WF-CUSTOM: 只保留类别/操作，不透传 StoreError Display 全文（Io 文案含路径） [M2-E-J5]
                ImError::Protocol(format!(
                    "store: upsert_groups {}",
                    store_error_category(&err)
                ))
            })?;
        Ok(profiles)
    }

    /// pb Message -> 领域 StoredMessage（content_type 原样存，不在库内解释）。
    fn to_stored(&self, message: &Message, gap_before: bool) -> StoredMessage {
        StoredMessage {
            seq: None,
            message_id: Some(message.message_id),
            conv_type: message.conversation.r#type,
            // WF-CUSTOM: M3-T20 单聊对端归一——服务端投递/拉取不改写 target，接收侧 target 恒为本人 [M3-T20]
            target: person_peer(
                message.conversation.r#type,
                &message.conversation.target,
                &message.from_user,
                &self.config.self_user,
            )
            .to_string(),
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
            gap_before,
        }
    }
}
