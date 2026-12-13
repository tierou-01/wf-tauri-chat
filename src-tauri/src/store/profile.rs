// WF-CUSTOM: 资料缓存仓储（users/groups upsert、TTL 过期判定、NotFound 占位） [M2-T15]
// 边界：本模块只读写缓存表，不发起网络请求；请求编排在 im::profile，写库入口在 im::engine。
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::store::db::Db;
use crate::store::error::StoreError;

/// 用户资料 TTL（24h）
pub const USER_TTL_MS: i64 = 24 * 60 * 60 * 1000;
/// 群资料 TTL（5min）
pub const GROUP_TTL_MS: i64 = 5 * 60 * 1000;
/// NotFound 占位 TTL（10min）
pub const NOT_FOUND_TTL_MS: i64 = 10 * 60 * 1000;

/// 用户资料（users 表映射；not_modified 为拉取结果瞬态，不入库）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserProfile {
    pub uid: String,
    pub name: String,
    pub display_name: String,
    pub portrait: String,
    pub gender: i32,
    pub user_type: i32,
    pub deleted: bool,
    pub update_dt: i64,
    pub fetched_at: i64,
    pub not_found: bool,
    pub not_modified: bool,
}

impl UserProfile {
    /// 构造成功拉取的资料（fetched_at 由调用方时钟注入）。
    pub fn new(uid: impl Into<String>, fetched_at: i64) -> Self {
        Self {
            uid: uid.into(),
            name: String::new(),
            display_name: String::new(),
            portrait: String::new(),
            gender: 0,
            user_type: 0,
            deleted: false,
            update_dt: 0,
            fetched_at,
            not_found: false,
            not_modified: false,
        }
    }

    /// NotFound 占位（name=uid，10min 内不再请求）。
    pub fn not_found(uid: impl Into<String>, fetched_at: i64) -> Self {
        let uid = uid.into();
        Self {
            uid: uid.clone(),
            name: uid,
            display_name: String::new(),
            portrait: String::new(),
            gender: 0,
            user_type: 0,
            deleted: false,
            update_dt: 0,
            fetched_at,
            not_found: true,
            not_modified: false,
        }
    }

    /// NotModified 瞬态（只刷 fetched_at，不覆盖缓存字段）。
    pub fn not_modified(uid: impl Into<String>) -> Self {
        Self {
            uid: uid.into(),
            name: String::new(),
            display_name: String::new(),
            portrait: String::new(),
            gender: 0,
            user_type: 0,
            deleted: false,
            update_dt: 0,
            fetched_at: 0,
            not_found: false,
            not_modified: true,
        }
    }

    /// UI 兜底显示名：display_name > name > uid。
    pub fn display_name_or_uid(&self) -> String {
        if !self.display_name.is_empty() {
            self.display_name.clone()
        } else if !self.name.is_empty() {
            self.name.clone()
        } else {
            self.uid.clone()
        }
    }
}

/// 群资料（groups 表映射；not_modified 为拉取结果瞬态，不入库）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupProfile {
    pub group_id: String,
    pub name: String,
    pub portrait: String,
    pub owner: String,
    pub member_count: i32,
    pub group_type: i32,
    pub update_dt: i64,
    pub fetched_at: i64,
    pub not_found: bool,
    pub not_modified: bool,
}

impl GroupProfile {
    /// 构造成功拉取的群资料。
    pub fn new(group_id: impl Into<String>, fetched_at: i64) -> Self {
        Self {
            group_id: group_id.into(),
            name: String::new(),
            portrait: String::new(),
            owner: String::new(),
            member_count: 0,
            group_type: 0,
            update_dt: 0,
            fetched_at,
            not_found: false,
            not_modified: false,
        }
    }

    /// NotFound 占位（name=group_id，10min 内不再请求）。
    pub fn not_found(group_id: impl Into<String>, fetched_at: i64) -> Self {
        let group_id = group_id.into();
        Self {
            group_id: group_id.clone(),
            name: group_id,
            portrait: String::new(),
            owner: String::new(),
            member_count: 0,
            group_type: 0,
            update_dt: 0,
            fetched_at,
            not_found: true,
            not_modified: false,
        }
    }

    /// NotModified 瞬态（只刷 fetched_at）。
    pub fn not_modified(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            name: String::new(),
            portrait: String::new(),
            owner: String::new(),
            member_count: 0,
            group_type: 0,
            update_dt: 0,
            fetched_at: 0,
            not_found: false,
            not_modified: true,
        }
    }

    /// UI 兜底显示名：name > group_id。
    pub fn display_name_or_id(&self) -> String {
        if !self.name.is_empty() {
            self.name.clone()
        } else {
            self.group_id.clone()
        }
    }
}

/// 资料仓储（关联函数风格，冻结 §3 store::profile::ProfileStore）。
pub struct ProfileStore;

impl ProfileStore {
    /// upsert 用户资料；not_modified 只刷 fetched_at（不覆盖缓存字段）。
    pub async fn upsert_users(
        db: &Db,
        profiles: &[UserProfile],
        now_ms: i64,
    ) -> Result<(), StoreError> {
        for profile in profiles {
            // WF-CUSTOM: 空 uid 不写缓存（畸形响应不产生 uid='' 行） [M2-E-J6]
            if profile.uid.is_empty() {
                continue;
            }
            if profile.not_modified {
                Self::touch_user(db, &profile.uid, now_ms).await?;
                continue;
            }
            sqlx::query(
                "INSERT INTO users (\
                    uid, name, display_name, portrait, gender, user_type, deleted, \
                    update_dt, fetched_at, not_found\
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON CONFLICT(uid) DO UPDATE SET \
                    name = excluded.name, display_name = excluded.display_name, \
                    portrait = excluded.portrait, gender = excluded.gender, \
                    user_type = excluded.user_type, deleted = excluded.deleted, \
                    update_dt = excluded.update_dt, fetched_at = excluded.fetched_at, \
                    not_found = excluded.not_found",
            )
            .bind(&profile.uid)
            .bind(&profile.name)
            .bind(&profile.display_name)
            .bind(&profile.portrait)
            .bind(profile.gender)
            .bind(profile.user_type)
            .bind(if profile.deleted { 1i64 } else { 0i64 })
            .bind(profile.update_dt)
            .bind(now_ms)
            .bind(if profile.not_found { 1i64 } else { 0i64 })
            .execute(db.pool())
            .await?;
        }
        Ok(())
    }

    /// upsert 群资料；not_modified 只刷 fetched_at。
    pub async fn upsert_groups(
        db: &Db,
        profiles: &[GroupProfile],
        now_ms: i64,
    ) -> Result<(), StoreError> {
        for profile in profiles {
            // WF-CUSTOM: 空 group_id 不写缓存（畸形响应不产生 group_id='' 行） [M2-E-J6]
            if profile.group_id.is_empty() {
                continue;
            }
            if profile.not_modified {
                Self::touch_group(db, &profile.group_id, now_ms).await?;
                continue;
            }
            sqlx::query(
                "INSERT INTO groups (\
                    group_id, name, portrait, owner, member_count, group_type, \
                    update_dt, fetched_at, not_found\
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON CONFLICT(group_id) DO UPDATE SET \
                    name = excluded.name, portrait = excluded.portrait, \
                    owner = excluded.owner, member_count = excluded.member_count, \
                    group_type = excluded.group_type, update_dt = excluded.update_dt, \
                    fetched_at = excluded.fetched_at, not_found = excluded.not_found",
            )
            .bind(&profile.group_id)
            .bind(&profile.name)
            .bind(&profile.portrait)
            .bind(&profile.owner)
            .bind(profile.member_count)
            .bind(profile.group_type)
            .bind(profile.update_dt)
            .bind(now_ms)
            .bind(if profile.not_found { 1i64 } else { 0i64 })
            .execute(db.pool())
            .await?;
        }
        Ok(())
    }

    /// 缺失用户：无行 / 正常行过期（ttl_ms）/ NotFound 占位过期（NOT_FOUND_TTL_MS）；去重保序。
    pub async fn users_missing(
        db: &Db,
        ids: &[String],
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<Vec<String>, StoreError> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for uid in ids {
            if !seen.insert(uid.clone()) {
                continue;
            }
            let row = sqlx::query("SELECT fetched_at, not_found FROM users WHERE uid = ?")
                .bind(uid)
                .fetch_optional(db.pool())
                .await?;
            let missing = match row {
                None => true,
                Some(row) => {
                    let fetched_at = row.try_get::<i64, _>("fetched_at")?;
                    let not_found = row.try_get::<i64, _>("not_found")? != 0;
                    let ttl = if not_found { NOT_FOUND_TTL_MS } else { ttl_ms };
                    now_ms.saturating_sub(fetched_at) >= ttl
                }
            };
            if missing {
                out.push(uid.clone());
            }
        }
        Ok(out)
    }

    /// 缺失群：无行 / 正常行过期（ttl_ms）/ NotFound 占位过期（NOT_FOUND_TTL_MS）；去重保序。
    pub async fn groups_missing(
        db: &Db,
        ids: &[String],
        ttl_ms: i64,
        now_ms: i64,
    ) -> Result<Vec<String>, StoreError> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for gid in ids {
            if !seen.insert(gid.clone()) {
                continue;
            }
            let row = sqlx::query("SELECT fetched_at, not_found FROM groups WHERE group_id = ?")
                .bind(gid)
                .fetch_optional(db.pool())
                .await?;
            let missing = match row {
                None => true,
                Some(row) => {
                    let fetched_at = row.try_get::<i64, _>("fetched_at")?;
                    let not_found = row.try_get::<i64, _>("not_found")? != 0;
                    let ttl = if not_found { NOT_FOUND_TTL_MS } else { ttl_ms };
                    now_ms.saturating_sub(fetched_at) >= ttl
                }
            };
            if missing {
                out.push(gid.clone());
            }
        }
        Ok(out)
    }

    /// 读取用户资料。
    pub async fn get_user(db: &Db, uid: &str) -> Result<Option<UserProfile>, StoreError> {
        let row = sqlx::query(
            "SELECT uid, name, display_name, portrait, gender, user_type, deleted, \
             update_dt, fetched_at, not_found FROM users WHERE uid = ?",
        )
        .bind(uid)
        .fetch_optional(db.pool())
        .await?;
        match row {
            Some(row) => Ok(Some(row_to_user(&row)?)),
            None => Ok(None),
        }
    }

    /// 读取群资料。
    pub async fn get_group(db: &Db, gid: &str) -> Result<Option<GroupProfile>, StoreError> {
        let row = sqlx::query(
            "SELECT group_id, name, portrait, owner, member_count, group_type, \
             update_dt, fetched_at, not_found FROM groups WHERE group_id = ?",
        )
        .bind(gid)
        .fetch_optional(db.pool())
        .await?;
        match row {
            Some(row) => Ok(Some(row_to_group(&row)?)),
            None => Ok(None),
        }
    }

    /// 只刷 fetched_at（NotModified）。
    pub async fn touch_user(db: &Db, uid: &str, now_ms: i64) -> Result<(), StoreError> {
        sqlx::query("UPDATE users SET fetched_at = ? WHERE uid = ?")
            .bind(now_ms)
            .bind(uid)
            .execute(db.pool())
            .await?;
        Ok(())
    }

    /// 只刷 fetched_at（NotModified）。
    pub async fn touch_group(db: &Db, gid: &str, now_ms: i64) -> Result<(), StoreError> {
        sqlx::query("UPDATE groups SET fetched_at = ? WHERE group_id = ?")
            .bind(now_ms)
            .bind(gid)
            .execute(db.pool())
            .await?;
        Ok(())
    }

    /// 用户缓存行数（自检/测试用）。
    pub async fn count_users(db: &Db) -> Result<u64, StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM users")
            .fetch_one(db.pool())
            .await?;
        Ok(count.max(0) as u64)
    }

    /// 群缓存行数（自检/测试用）。
    pub async fn count_groups(db: &Db) -> Result<u64, StoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM groups")
            .fetch_one(db.pool())
            .await?;
        Ok(count.max(0) as u64)
    }
}

fn row_to_user(row: &SqliteRow) -> Result<UserProfile, StoreError> {
    Ok(UserProfile {
        uid: row.try_get::<String, _>("uid")?,
        name: row.try_get::<String, _>("name")?,
        display_name: row.try_get::<String, _>("display_name")?,
        portrait: row.try_get::<String, _>("portrait")?,
        gender: row.try_get::<i32, _>("gender")?,
        user_type: row.try_get::<i32, _>("user_type")?,
        deleted: row.try_get::<i64, _>("deleted")? != 0,
        update_dt: row.try_get::<i64, _>("update_dt")?,
        fetched_at: row.try_get::<i64, _>("fetched_at")?,
        not_found: row.try_get::<i64, _>("not_found")? != 0,
        not_modified: false,
    })
}

fn row_to_group(row: &SqliteRow) -> Result<GroupProfile, StoreError> {
    Ok(GroupProfile {
        group_id: row.try_get::<String, _>("group_id")?,
        name: row.try_get::<String, _>("name")?,
        portrait: row.try_get::<String, _>("portrait")?,
        owner: row.try_get::<String, _>("owner")?,
        member_count: row.try_get::<i32, _>("member_count")?,
        group_type: row.try_get::<i32, _>("group_type")?,
        update_dt: row.try_get::<i64, _>("update_dt")?,
        fetched_at: row.try_get::<i64, _>("fetched_at")?,
        not_found: row.try_get::<i64, _>("not_found")? != 0,
        not_modified: false,
    })
}
