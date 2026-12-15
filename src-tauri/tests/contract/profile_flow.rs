// WF-CUSTOM: M2-T15 UPUI/GPGI 编排（mock broker 回放）契约用例 [M2-T15]
// 覆盖：debounce 合并、批量 ≤100、TTL 命中不发请求、NotFound 占位、NotModified、失败退避、GPGI。
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;

use common::{BrokerConfig, MockBroker, test_connect_opts};

use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::LoginResult;
use wf_tauri_chat_lib::im::clock::FixedClock;
use wf_tauri_chat_lib::im::engine::{EngineConfig, ImEngine, ProfileBatch};
use wf_tauri_chat_lib::im::profile::ProfileCoordinator;
use wf_tauri_chat_lib::im::profile_msgs::{
    GroupInfo, PullGroupInfoResult, PullUserRequest, PullUserResult, UserInfo, UserResult,
};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::db::Db;
use wf_tauri_chat_lib::store::profile::{ProfileStore, UserProfile};

const SECRET: &str = "SYNTH-secret";

fn login() -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: SECRET.to_string(),
            db_secret: String::new(),
        },
    }
}

async fn session(broker: &MockBroker) -> Arc<ImSession> {
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let payload = if ack.payload.is_empty() {
        ConnectAckPayload::default()
    } else {
        ConnectAckPayload::decode(&ack.payload).expect("CONNACK 尾包解码")
    };
    Arc::new(ImSession::new(
        client,
        SECRET.to_string(),
        ack,
        payload,
        login(),
    ))
}

fn puback_with_data(data: &[u8]) -> Vec<u8> {
    let mut extra = vec![0x00];
    extra.extend_from_slice(&aes::encrypt(data, SECRET, aes::current_hour()));
    extra
}

fn user_response(results: Vec<UserResult>) -> Vec<u8> {
    puback_with_data(&PullUserResult { results }.encode())
}

fn group_response(infos: Vec<GroupInfo>) -> Vec<u8> {
    puback_with_data(&PullGroupInfoResult { infos }.encode())
}

fn success_user(uid: &str) -> UserResult {
    UserResult {
        user: UserInfo {
            uid: uid.to_string(),
            name: format!("name-{uid}"),
            display_name: format!("display-{uid}"),
            portrait: format!("portrait-{uid}"),
            update_dt: 10,
            gender: 1,
            user_type: 2,
            deleted: 0,
        },
        code: 0,
    }
}

fn not_found_user(uid: &str) -> UserResult {
    UserResult {
        user: UserInfo {
            uid: uid.to_string(),
            ..UserInfo::default()
        },
        code: 1,
    }
}

fn not_modified_user(uid: &str) -> UserResult {
    UserResult {
        user: UserInfo {
            uid: uid.to_string(),
            ..UserInfo::default()
        },
        code: 2,
    }
}

/// 统计 broker 收到的指定 topic PUBLISH 帧数。
fn publish_count(broker: &MockBroker, topic: &str) -> usize {
    broker
        .received_frames()
        .iter()
        .filter(|packet| matches!(packet, Packet::Publish(publish) if publish.topic == topic))
        .count()
}

/// 解码 broker 收到的指定 topic 请求体（AES 解密后）。
fn decode_request(broker: &MockBroker, topic: &str) -> Option<PullUserRequest> {
    for packet in broker.received_frames() {
        if let Packet::Publish(publish) = packet {
            if publish.topic == topic {
                let plain = aes::decrypt(&publish.payload, SECRET, aes::current_hour(), true)?;
                return PullUserRequest::decode(&plain).ok();
            }
        }
    }
    None
}

/// debounce 200ms：并发两次请求合并为一次 UPUI，请求体含两批 id。
#[tokio::test]
async fn debounce_merges_concurrent_requests() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "UPUI".to_string(),
            user_response(vec![success_user("u1"), success_user("u2")]),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000)),
    );
    let ids1 = ["u1".to_string()];
    let ids2 = ["u2".to_string()];
    let first = coordinator.request_users(&ids1);
    let second = coordinator.request_users(&ids2);
    let (first, second) = tokio::join!(first, second);
    first.expect("first request");
    second.expect("second request");
    assert_eq!(
        publish_count(&broker, "UPUI"),
        1,
        "200ms 内应合并为一次 UPUI"
    );
    let request = decode_request(&broker, "UPUI").expect("request body");
    let uids: Vec<String> = request
        .requests
        .iter()
        .map(|item| item.uid.clone())
        .collect();
    assert!(uids.contains(&"u1".to_string()));
    assert!(uids.contains(&"u2".to_string()));
}

/// 批量 ≤100：150 个 id 分两片（100 + 50）。
#[tokio::test]
async fn batch_limit_100_splits_requests() {
    let first: Vec<UserResult> = (0..100)
        .map(|index| success_user(&format!("u{index}")))
        .collect();
    let second: Vec<UserResult> = (100..150)
        .map(|index| success_user(&format!("u{index}")))
        .collect();
    let broker = MockBroker::start(BrokerConfig {
        puback_queue_by_topic: [(
            "UPUI".to_string(),
            vec![user_response(first), user_response(second)],
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000)),
    );
    let ids: Vec<String> = (0..150).map(|index| format!("u{index}")).collect();
    let profiles = coordinator.request_users(&ids).await.expect("request");
    assert_eq!(profiles.len(), 150);
    assert_eq!(
        publish_count(&broker, "UPUI"),
        2,
        "150 个 id 应分 100+50 两片"
    );
}

/// TTL 命中不发请求。
#[tokio::test]
async fn ttl_hit_does_not_request() {
    let broker = MockBroker::start(BrokerConfig::default()).await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    ProfileStore::upsert_users(
        &db,
        &[UserProfile {
            uid: "u1".to_string(),
            name: "name1".to_string(),
            display_name: String::new(),
            portrait: String::new(),
            gender: 0,
            user_type: 0,
            deleted: false,
            update_dt: 0,
            fetched_at: 1000,
            not_found: false,
            not_modified: false,
        }],
        1000,
    )
    .await
    .expect("upsert");
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000 + 60 * 60 * 1000)),
    );
    let profiles = coordinator
        .request_users(&["u1".to_string()])
        .await
        .expect("request");
    assert!(profiles.is_empty());
    assert_eq!(publish_count(&broker, "UPUI"), 0, "TTL 命中不应发 UPUI");
}

/// NotFound 占位 10min 内不再请求。
#[tokio::test]
async fn not_found_placeholder_avoids_second_request() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "UPUI".to_string(),
            user_response(vec![not_found_user("u1")]),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        Arc::clone(&session),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000)),
    );
    let profiles = coordinator
        .request_users(&["u1".to_string()])
        .await
        .expect("request");
    assert_eq!(profiles.len(), 1);
    assert!(profiles[0].not_found);
    engine.apply_profiles(ProfileBatch::Users(profiles)).await;
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert!(stored.not_found);
    assert_eq!(stored.name, "u1");

    // 5min 后仍在 10min 占位窗口内 -> 不发请求
    let coordinator2 = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000 + 5 * 60 * 1000)),
    );
    let profiles = coordinator2
        .request_users(&["u1".to_string()])
        .await
        .expect("request");
    assert!(profiles.is_empty());
    assert_eq!(
        publish_count(&broker, "UPUI"),
        1,
        "10min 占位内不应二次请求"
    );
}

/// NotModified 只刷 fetched_at。
#[tokio::test]
async fn not_modified_only_touches_fetched_at() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "UPUI".to_string(),
            user_response(vec![not_modified_user("u1")]),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    ProfileStore::upsert_users(
        &db,
        &[UserProfile {
            uid: "u1".to_string(),
            name: "cached".to_string(),
            display_name: "cached-display".to_string(),
            portrait: String::new(),
            gender: 0,
            user_type: 0,
            deleted: false,
            update_dt: 0,
            fetched_at: 1000,
            not_found: false,
            not_modified: false,
        }],
        1000,
    )
    .await
    .expect("upsert");
    let engine = ImEngine::new(
        Arc::clone(&session),
        Arc::clone(&db),
        EngineConfig::new(
            "SYNTH-user",
            Arc::new(FixedClock::new(1000 + 25 * 60 * 60 * 1000)),
        ),
    );
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000 + 25 * 60 * 60 * 1000)),
    );
    let profiles = coordinator
        .request_users(&["u1".to_string()])
        .await
        .expect("request");
    assert_eq!(profiles.len(), 1);
    assert!(profiles[0].not_modified);
    engine.apply_profiles(ProfileBatch::Users(profiles)).await;
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.name, "cached", "NotModified 不覆盖缓存字段");
    assert_eq!(stored.display_name, "cached-display");
    assert_eq!(stored.fetched_at, 1000 + 25 * 60 * 60 * 1000);
}

/// 失败退避：首次失败后 30s 内不再发请求。
#[tokio::test]
async fn failure_backoff_prevents_storm() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("UPUI".to_string(), vec![245])].into_iter().collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000)),
    );
    let first = coordinator.request_users(&["u1".to_string()]).await;
    assert!(first.is_err(), "服务端 245 应失败");
    let second = coordinator.request_users(&["u1".to_string()]).await;
    assert!(second.expect("backoff").is_empty());
    assert_eq!(publish_count(&broker, "UPUI"), 1, "退避窗口内不应二次请求");
}

/// GPGI 群资料流程（engine 写库）。
#[tokio::test]
async fn groups_flow_writes_cache() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "GPGI".to_string(),
            group_response(vec![GroupInfo {
                target_id: "g1".to_string(),
                name: "group1".to_string(),
                portrait: "p".to_string(),
                owner: "owner".to_string(),
                group_type: 2,
                member_count: 5,
                update_dt: 10,
            }]),
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        Arc::clone(&session),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let coordinator = ProfileCoordinator::new(
        Arc::clone(&session),
        Arc::clone(&db),
        Arc::new(FixedClock::new(1000)),
    );
    let profiles = coordinator
        .request_groups(&["g1".to_string()])
        .await
        .expect("request");
    assert_eq!(profiles.len(), 1);
    engine.apply_profiles(ProfileBatch::Groups(profiles)).await;
    let stored = ProfileStore::get_group(&db, "g1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.name, "group1");
    assert_eq!(stored.member_count, 5);
    assert_eq!(publish_count(&broker, "GPGI"), 1);
}

/// engine.refresh_users 端到端（请求 + 写库）。
#[tokio::test]
async fn engine_refresh_users_end_to_end() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [("UPUI".to_string(), user_response(vec![success_user("u1")]))]
            .into_iter()
            .collect(),
        ..BrokerConfig::default()
    })
    .await;
    let session = session(&broker).await;
    let db = Arc::new(Db::open_in_memory().await.expect("open"));
    let engine = ImEngine::new(
        Arc::clone(&session),
        Arc::clone(&db),
        EngineConfig::new("SYNTH-user", Arc::new(FixedClock::new(1000))),
    );
    let profiles = engine
        .refresh_users(&["u1".to_string()])
        .await
        .expect("refresh");
    assert_eq!(profiles.len(), 1);
    let stored = ProfileStore::get_user(&db, "u1")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(stored.name, "name-u1");
    assert_eq!(stored.display_name, "display-u1");
    assert_eq!(stored.fetched_at, 1000);
}
