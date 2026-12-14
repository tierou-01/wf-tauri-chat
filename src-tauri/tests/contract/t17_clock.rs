// WF-CUSTOM: M2-T17 FIND-1 时钟注入契约用例（AES hour / login token 校验不读系统时钟） [M2-T17]
#[path = "../common/mod.rs"]
mod common;

use std::sync::Arc;

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use httpmock::prelude::*;
use serde_json::json;

use common::{test_connect_opts, BrokerConfig, MockBroker};
use wf_tauri_chat_lib::config::{Config, PLATFORM_LINUX};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::{login_pwd_at, LoginResult};
use wf_tauri_chat_lib::im::clock::{Clock, FixedClock};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::cred::Cred;

/// 2018-01-01 00:00 UTC 的 Unix 秒（与 crypto::aes 的 hour 零点一致）。
const HOUR_EPOCH_SECS: i64 = 1_514_736_000;
/// 注入 hour（远离系统当前 hour，若读系统时钟则 check_time 必失败）。
const INJECTED_HOUR: u32 = 5;

fn injected_clock() -> Arc<FixedClock> {
    Arc::new(FixedClock::new(
        HOUR_EPOCH_SECS * 1000 + (INJECTED_HOUR as i64) * 3_600_000,
    ))
}

fn login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: ImToken {
            str_token: "SYNTH-strToken".to_string(),
            secret: secret.to_string(),
            db_secret: String::new(),
        },
    }
}

/// FixedClock 的 now_hour 与 AES hour 零点一致。
#[test]
fn fixed_clock_hour_matches_aes_epoch() {
    let clock = injected_clock();
    assert_eq!(clock.now_hour(), INJECTED_HOUR);
    assert_eq!(clock.now_ms(), HOUR_EPOCH_SECS * 1000 + 5 * 3_600_000);
}

/// ImSession::request 用注入时钟的 hour 加解密（若读系统时钟则 check_time 失败）。
#[tokio::test]
async fn session_request_uses_injected_clock() {
    let secret = "SYNTH-secret";
    let broker = MockBroker::start(BrokerConfig {
        puback_extra_by_topic: [(
            "UPUI".to_string(),
            {
                let mut extra = vec![0x00];
                extra.extend_from_slice(&aes::encrypt(b"SYNTH-resp", secret, INJECTED_HOUR));
                extra
            },
        )]
        .into_iter()
        .collect(),
        ..BrokerConfig::default()
    })
    .await;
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
    let session = ImSession::new(client, secret.to_string(), ack, payload, login(secret))
        .with_clock(injected_clock());
    let resp = session
        .request("UPUI", b"SYNTH-request")
        .await
        .expect("注入时钟下请求应成功");
    assert_eq!(resp.as_deref(), Some(b"SYNTH-resp".as_slice()));
}

/// login_pwd_at 用注入 hour 校验 token（24h 窗口不读系统时钟）。
#[tokio::test]
async fn login_pwd_at_uses_injected_hour() {
    let server = MockServer::start();
    let plain = "SYNTH-strToken|SYNTH-secret|SYNTH-db";
    let token = STANDARD.encode(aes::encrypt(plain.as_bytes(), "", INJECTED_HOUR));
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "message": "success",
            "result": {
                "userId": "SYNTH-user",
                "token": token,
                "userName": "SYNTH-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let cfg = Config {
        app_server: server.base_url(),
        im_host: "im.local".to_string(),
        im_port: 1883,
        platform: PLATFORM_LINUX,
        client_id_prefix: "wftauri".to_string(),
        aes_key_len: 16,
    };
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let result = login_pwd_at(&cfg, &cred, INJECTED_HOUR)
        .await
        .expect("注入 hour 下登录应成功");
    assert_eq!(result.im_token.str_token, "SYNTH-strToken");
    assert_eq!(result.im_token.secret, "SYNTH-secret");
    assert_eq!(result.im_token.db_secret, "SYNTH-db");
    mock.assert();
}
