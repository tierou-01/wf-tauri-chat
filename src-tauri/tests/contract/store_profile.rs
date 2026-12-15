// WF-CUSTOM: M2-T15 资料缓存 TTL/NotFound 占位/NotModified 契约用例（无网络） [M2-T15]
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::profile::{
    GROUP_TTL_MS, GroupProfile, ProfileStore, USER_TTL_MS, UserProfile,
};

fn user(uid: &str, name: &str, fetched_at: i64) -> UserProfile {
    UserProfile {
        uid: uid.to_string(),
        name: name.to_string(),
        display_name: format!("display-{uid}"),
        portrait: format!("portrait-{uid}"),
        gender: 1,
        user_type: 2,
        deleted: false,
        update_dt: 10,
        fetched_at,
        not_found: false,
        not_modified: false,
    }
}

fn group(gid: &str, name: &str, fetched_at: i64) -> GroupProfile {
    GroupProfile {
        group_id: gid.to_string(),
        name: name.to_string(),
        portrait: format!("portrait-{gid}"),
        owner: "owner".to_string(),
        member_count: 5,
        group_type: 2,
        update_dt: 10,
        fetched_at,
        not_found: false,
        not_modified: false,
    }
}

/// upsert/get 用户资料。
#[tokio::test]
async fn upsert_and_get_user() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_users(&db, &[user("u1", "name1", 1000)], 1000)
        .await
        .expect("upsert");
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.uid, "u1");
    assert_eq!(stored.name, "name1");
    assert_eq!(stored.display_name, "display-u1");
    assert_eq!(stored.portrait, "portrait-u1");
    assert_eq!(stored.gender, 1);
    assert_eq!(stored.user_type, 2);
    assert_eq!(stored.update_dt, 10);
    assert_eq!(stored.fetched_at, 1000);
    assert!(!stored.not_found);
    assert_eq!(ProfileStore::count_users(&db).await.expect("count"), 1);
}

/// upsert/get 群资料。
#[tokio::test]
async fn upsert_and_get_group() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_groups(&db, &[group("g1", "group1", 1000)], 1000)
        .await
        .expect("upsert");
    let stored = ProfileStore::get_group(&db, "g1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.group_id, "g1");
    assert_eq!(stored.name, "group1");
    assert_eq!(stored.owner, "owner");
    assert_eq!(stored.member_count, 5);
    assert_eq!(stored.group_type, 2);
    assert_eq!(stored.fetched_at, 1000);
    assert_eq!(ProfileStore::count_groups(&db).await.expect("count"), 1);
}

/// users TTL 24h：命中不发请求，过期后缺失。
#[tokio::test]
async fn users_missing_ttl_24h() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_users(&db, &[user("u1", "name1", 1000)], 1000)
        .await
        .expect("upsert");
    let ids = vec!["u1".to_string()];
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, 1000 + 60 * 60 * 1000)
        .await
        .expect("missing");
    assert!(missing.is_empty(), "1h 内 TTL 命中");
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, 1000 + 25 * 60 * 60 * 1000)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["u1".to_string()], "25h 后过期");
}

/// NotFound 占位 10min：10min 内不再请求，过期后缺失。
#[tokio::test]
async fn not_found_placeholder_ttl_10min() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_users(&db, &[UserProfile::not_found("u1", 1000)], 1000)
        .await
        .expect("upsert");
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert!(stored.not_found);
    assert_eq!(stored.name, "u1", "占位行 name=uid");
    let ids = vec!["u1".to_string()];
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, 1000 + 5 * 60 * 1000)
        .await
        .expect("missing");
    assert!(missing.is_empty(), "10min 内占位命中");
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, 1000 + 11 * 60 * 1000)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["u1".to_string()], "10min 后占位过期");
}

/// groups TTL 5min。
#[tokio::test]
async fn groups_missing_ttl_5min() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_groups(&db, &[group("g1", "group1", 1000)], 1000)
        .await
        .expect("upsert");
    let ids = vec!["g1".to_string()];
    let missing = ProfileStore::groups_missing(&db, &ids, GROUP_TTL_MS, 1000 + 60 * 1000)
        .await
        .expect("missing");
    assert!(missing.is_empty(), "1min 内 TTL 命中");
    let missing = ProfileStore::groups_missing(&db, &ids, GROUP_TTL_MS, 1000 + 6 * 60 * 1000)
        .await
        .expect("missing");
    assert_eq!(missing, vec!["g1".to_string()], "6min 后过期");
}

/// NotModified 只刷 fetched_at，不覆盖缓存字段。
#[tokio::test]
async fn not_modified_touches_only_fetched_at() {
    let db = Db::open_in_memory().await.expect("open");
    ProfileStore::upsert_users(&db, &[user("u1", "name1", 1000)], 1000)
        .await
        .expect("upsert");
    ProfileStore::upsert_users(&db, &[UserProfile::not_modified("u1")], 2000)
        .await
        .expect("touch");
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.name, "name1", "NotModified 不覆盖缓存字段");
    assert_eq!(stored.display_name, "display-u1");
    assert_eq!(stored.fetched_at, 2000, "NotModified 只刷 fetched_at");
}

/// users_missing 去重保序。
#[tokio::test]
async fn users_missing_dedup_preserve_order() {
    let db = Db::open_in_memory().await.expect("open");
    let ids = vec![
        "a".to_string(),
        "b".to_string(),
        "a".to_string(),
        "c".to_string(),
        "b".to_string(),
    ];
    let missing = ProfileStore::users_missing(&db, &ids, USER_TTL_MS, 1000)
        .await
        .expect("missing");
    assert_eq!(
        missing,
        vec!["a".to_string(), "b".to_string(), "c".to_string()],
        "去重且保序"
    );
}

/// display_name 兜底：display_name > name > uid。
#[test]
fn display_name_fallback() {
    let mut profile = UserProfile::new("u1", 0);
    assert_eq!(profile.display_name_or_uid(), "u1");
    profile.name = "name".to_string();
    assert_eq!(profile.display_name_or_uid(), "name");
    profile.display_name = "display".to_string();
    assert_eq!(profile.display_name_or_uid(), "display");
    let group = GroupProfile::new("g1", 0);
    assert_eq!(group.display_name_or_id(), "g1");
}

/// 重启后资料缓存保留。
#[tokio::test]
async fn profile_cache_survives_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wf.db");
    let db = Db::open(&path).await.expect("open");
    ProfileStore::upsert_users(&db, &[user("u1", "name1", 1000)], 1000)
        .await
        .expect("upsert");
    ProfileStore::upsert_groups(&db, &[group("g1", "group1", 1000)], 1000)
        .await
        .expect("upsert");
    drop(db);
    let db = Db::open(&path).await.expect("reopen");
    assert!(
        ProfileStore::get_user(&db, "u1")
            .await
            .expect("get")
            .is_some()
    );
    assert!(
        ProfileStore::get_group(&db, "g1")
            .await
            .expect("get")
            .is_some()
    );
}
