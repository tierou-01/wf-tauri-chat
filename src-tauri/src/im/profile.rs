// WF-CUSTOM: 资料拉取编排（UPUI/GPGI 共用 PullUserRequest、批量 ≤100、debounce 200ms、失败退避） [M2-T15]
// 边界：本模块只发请求/解码/读缓存判定，不直接写库（写库入口在 im::engine）。
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::im::clock::Clock;
use crate::im::engine::store_error_category;
use crate::im::error::ImError;
use crate::im::session::ImSession;
use crate::im::profile_msgs::{
    GroupInfo, PullGroupInfoResult, PullUserRequest, PullUserResult, UserRequest,
};
use crate::store::db::Db;
use crate::store::profile::{
    GroupProfile, ProfileStore, UserProfile, GROUP_TTL_MS, USER_TTL_MS,
};

/// UPUI topic（批量拉用户资料）
pub const UPUI_TOPIC: &str = "UPUI";
/// GPGI topic（批量拉群资料；与 UPUI 共用 PullUserRequest）
pub const GPGI_TOPIC: &str = "GPGI";
/// 单批最大 id 数（R10：批量 ≤100）
pub const PROFILE_BATCH_MAX: usize = 100;
/// 渲染缺失合并 debounce（毫秒）
pub const PROFILE_DEBOUNCE_MS: u64 = 200;
/// 拉取失败退避（毫秒；R10 请求风暴保护）
pub const PROFILE_RETRY_BACKOFF_MS: i64 = 30_000;

/// 拉取用户资料（UPUI；批量 ≤100 分片；code 0/1/2 分别映射成功/NotFound/NotModified）。
pub async fn pull_users(
    session: &ImSession,
    uids: &[String],
) -> Result<Vec<UserProfile>, ImError> {
    let mut out = Vec::new();
    for chunk in uids.chunks(PROFILE_BATCH_MAX) {
        let requests: Vec<UserRequest> = chunk
            .iter()
            .map(|uid| UserRequest {
                uid: uid.clone(),
                update_dt: 0,
            })
            .collect();
        let request = PullUserRequest { requests };
        let buf = request.encode();
        let resp = session.request(UPUI_TOPIC, &buf).await?;
        let Some(data) = resp else {
            continue;
        };
        let result = PullUserResult::decode(&data)
            .map_err(|e| ImError::Protocol(format!("PullUserResult 解码失败: {e}")))?;
        for item in result.results {
            match item.code {
                0 => out.push(user_profile_from_info(item.user)),
                1 => out.push(UserProfile::not_found(item.user.uid, 0)),
                2 => out.push(UserProfile::not_modified(item.user.uid)),
                _ => {}
            }
        }
    }
    Ok(out)
}

/// 拉取群资料（GPGI；与 UPUI 共用 PullUserRequest；响应缺失的 id 记 NotFound 占位）。
pub async fn pull_groups(
    session: &ImSession,
    gids: &[String],
) -> Result<Vec<GroupProfile>, ImError> {
    let mut out = Vec::new();
    for chunk in gids.chunks(PROFILE_BATCH_MAX) {
        let requests: Vec<UserRequest> = chunk
            .iter()
            .map(|gid| UserRequest {
                uid: gid.clone(),
                update_dt: 0,
            })
            .collect();
        let request = PullUserRequest { requests };
        let buf = request.encode();
        let resp = session.request(GPGI_TOPIC, &buf).await?;
        let Some(data) = resp else {
            // WF-CUSTOM: PUBACK 无数据（resp=None）时整片缺失 id 同样记 NotFound 占位，
            // 与片内缺失 id 行为一致，避免下屏重复请求 [M2-E-J2]
            for gid in chunk {
                out.push(GroupProfile::not_found(gid.clone(), 0));
            }
            continue;
        };
        let result = PullGroupInfoResult::decode(&data)
            .map_err(|e| ImError::Protocol(format!("PullGroupInfoResult 解码失败: {e}")))?;
        let mut returned = std::collections::HashSet::new();
        for info in result.infos {
            returned.insert(info.target_id.clone());
            out.push(group_profile_from_info(info));
        }
        // WF-CUSTOM: GPGI 对 NotFound/NotModified 不返回条目（服务端只回 update_dt 更大的群），
        // 缺失 id 记 NotFound 占位，避免每屏重复请求 [M2-T15]
        for gid in chunk {
            if !returned.contains(gid) {
                out.push(GroupProfile::not_found(gid.clone(), 0));
            }
        }
    }
    Ok(out)
}

/// 资料协调器：debounce 合并 + TTL 命中不发请求 + 批量 ≤100 + 失败退避。
///
/// WF-CUSTOM: 并发请求在 200ms 窗口内合并到同一批（首个调用者处理，其余调用者等待后取空）；
/// 失败后 30s 内不再发请求（R10）；本模块只读缓存判定，写库由 engine 完成 [M2-T15]
pub struct ProfileCoordinator {
    session: Arc<ImSession>,
    db: Arc<Db>,
    clock: Arc<dyn Clock>,
    pending_users: Mutex<Vec<String>>,
    pending_groups: Mutex<Vec<String>>,
    process_lock: Mutex<()>,
    backoff_users_until_ms: std::sync::Mutex<i64>,
    backoff_groups_until_ms: std::sync::Mutex<i64>,
}

impl ProfileCoordinator {
    /// 构造协调器（不启动后台任务；请求时内联 debounce）。
    pub fn new(session: Arc<ImSession>, db: Arc<Db>, clock: Arc<dyn Clock>) -> Self {
        Self {
            session,
            db,
            clock,
            pending_users: Mutex::new(Vec::new()),
            pending_groups: Mutex::new(Vec::new()),
            process_lock: Mutex::new(()),
            backoff_users_until_ms: std::sync::Mutex::new(0),
            backoff_groups_until_ms: std::sync::Mutex::new(0),
        }
    }

    /// 请求用户资料：合并 200ms 内的缺失 id，TTL 命中不发请求，批量 ≤100。
    pub async fn request_users(
        &self,
        ids: &[String],
    ) -> Result<Vec<UserProfile>, ImError> {
        {
            let mut pending = self.pending_users.lock().await;
            pending.extend(ids.iter().cloned());
        }
        tokio::time::sleep(Duration::from_millis(PROFILE_DEBOUNCE_MS)).await;
        let _guard = self.process_lock.lock().await;
        let ids = {
            let mut pending = self.pending_users.lock().await;
            std::mem::take(&mut *pending)
        };
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = self.clock.now_ms();
        if now < self.backoff_users_until() {
            return Ok(Vec::new());
        }
        let missing = ProfileStore::users_missing(&self.db, &ids, USER_TTL_MS, now)
            .await
            .map_err(|err| {
                // WF-CUSTOM: 只保留类别/操作，不透传 StoreError Display 全文（Io 文案含路径） [M2-E-J5]
                ImError::Protocol(format!(
                    "store: users_missing {}",
                    store_error_category(&err)
                ))
            })?;
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        match pull_users(&self.session, &missing).await {
            Ok(profiles) => Ok(profiles),
            Err(err) => {
                self.set_backoff_users(now + PROFILE_RETRY_BACKOFF_MS);
                Err(err)
            }
        }
    }

    /// 请求群资料：合并 200ms 内的缺失 id，TTL 命中不发请求，批量 ≤100。
    pub async fn request_groups(
        &self,
        ids: &[String],
    ) -> Result<Vec<GroupProfile>, ImError> {
        {
            let mut pending = self.pending_groups.lock().await;
            pending.extend(ids.iter().cloned());
        }
        tokio::time::sleep(Duration::from_millis(PROFILE_DEBOUNCE_MS)).await;
        let _guard = self.process_lock.lock().await;
        let ids = {
            let mut pending = self.pending_groups.lock().await;
            std::mem::take(&mut *pending)
        };
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = self.clock.now_ms();
        if now < self.backoff_groups_until() {
            return Ok(Vec::new());
        }
        let missing = ProfileStore::groups_missing(&self.db, &ids, GROUP_TTL_MS, now)
            .await
            .map_err(|err| {
                // WF-CUSTOM: 只保留类别/操作，不透传 StoreError Display 全文（Io 文案含路径） [M2-E-J5]
                ImError::Protocol(format!(
                    "store: groups_missing {}",
                    store_error_category(&err)
                ))
            })?;
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        match pull_groups(&self.session, &missing).await {
            Ok(profiles) => Ok(profiles),
            Err(err) => {
                self.set_backoff_groups(now + PROFILE_RETRY_BACKOFF_MS);
                Err(err)
            }
        }
    }

    fn backoff_users_until(&self) -> i64 {
        match self.backoff_users_until_ms.lock() {
            Ok(guard) => *guard,
            Err(poisoned) => *poisoned.into_inner(),
        }
    }

    fn backoff_groups_until(&self) -> i64 {
        match self.backoff_groups_until_ms.lock() {
            Ok(guard) => *guard,
            Err(poisoned) => *poisoned.into_inner(),
        }
    }

    fn set_backoff_users(&self, until_ms: i64) {
        let mut guard = match self.backoff_users_until_ms.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = until_ms;
    }

    fn set_backoff_groups(&self, until_ms: i64) {
        let mut guard = match self.backoff_groups_until_ms.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = until_ms;
    }
}

/// UserInfo -> UserProfile（fetched_at 由 engine 写库时注入）。
fn user_profile_from_info(info: crate::im::profile_msgs::UserInfo) -> UserProfile {
    UserProfile {
        uid: info.uid,
        name: info.name,
        display_name: info.display_name,
        portrait: info.portrait,
        gender: info.gender,
        user_type: info.user_type,
        deleted: info.deleted != 0,
        update_dt: info.update_dt,
        fetched_at: 0,
        not_found: false,
        not_modified: false,
    }
}

/// GroupInfo -> GroupProfile（fetched_at 由 engine 写库时注入）。
fn group_profile_from_info(info: GroupInfo) -> GroupProfile {
    GroupProfile {
        group_id: info.target_id,
        name: info.name,
        portrait: info.portrait,
        owner: info.owner,
        member_count: info.member_count,
        group_type: info.group_type,
        update_dt: info.update_dt,
        fetched_at: 0,
        not_found: false,
        not_modified: false,
    }
}
