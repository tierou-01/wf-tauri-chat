// WF-CUSTOM: T6 鉴权与连接编排契约用例（login_pwd/build_connect_password/request 配对/错误码） [M1-B2]
#[path = "../common/mod.rs"]
mod common;

use httpmock::prelude::*;
use serde_json::json;

use common::{BrokerConfig, MockBroker, synthetic_token, test_connect_opts};
use wf_tauri_chat_lib::config::{Config, PLATFORM_LINUX};
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::im::auth::{
    LoginResult, build_connect_password, build_connect_password_at, login_pwd,
};
use wf_tauri_chat_lib::im::error::{AuthError, ImError, server_message};
use wf_tauri_chat_lib::im::session::{GETTOKEN_TOPIC, ImSession};
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::ConnAck;
use wf_tauri_chat_lib::pb::msgs::ConnectAckPayload;
use wf_tauri_chat_lib::store::cred::{Cred, CredStore, InMemoryCredStore};

fn test_config(app_server: String) -> Config {
    Config {
        app_server,
        im_host: "im.local".to_string(),
        im_port: 1883,
        platform: PLATFORM_LINUX,
        client_id_prefix: "wftauri".to_string(),
        aes_key_len: 16,
    }
}

fn synthetic_login(secret: &str) -> LoginResult {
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

/// login_pwd：请求体字段 {mobile,password,clientId,platform} 与响应 token 三段解析
#[tokio::test]
async fn login_pwd_posts_expected_body_and_parses_token() {
    let server = MockServer::start();
    let token = synthetic_token("SYNTH-strToken", "SYNTH-secret", "SYNTH-db");
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd").json_body(json!({
            "mobile": "SYNTH-mobile",
            "password": "SYNTH-password",
            "clientId": "SYNTH-client",
            "platform": 7
        }));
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
    let cfg = test_config(server.base_url());
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let result = login_pwd(&cfg, &cred).await.expect("登录应成功");
    assert_eq!(result.user_id, "SYNTH-user");
    assert_eq!(result.user_name, "SYNTH-name");
    assert!(!result.register);
    assert_eq!(result.im_token.str_token, "SYNTH-strToken");
    assert_eq!(result.im_token.secret, "SYNTH-secret");
    assert_eq!(result.im_token.db_secret, "SYNTH-db");
    mock.assert();
}

/// login_pwd：app-server 非 0 code 映射协议错误（码空间与 im-server 不同）
#[tokio::test]
async fn login_pwd_maps_app_server_error() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 6,
            "message": "验证码或密码错误",
            "result": null
        }));
    });
    let cfg = test_config(server.base_url());
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("登录失败");
    match err {
        ImError::Protocol(reason) => assert!(reason.contains("code=6"), "实际 {reason}"),
        other => panic!("期望 Protocol，实际 {other:?}"),
    }
    mock.assert();
}

/// login_pwd：token 不是合法 base64 -> 协议错误（不 panic）
#[tokio::test]
async fn login_pwd_rejects_bad_token() {
    let server = MockServer::start();
    let mock = server.mock(|when, then| {
        when.method(POST).path("/login_pwd");
        then.status(200).json_body(json!({
            "code": 0,
            "result": {
                "userId": "SYNTH-user",
                "token": "not-base64!!!",
                "userName": "SYNTH-name",
                "portrait": "",
                "register": false
            }
        }));
    });
    let cfg = test_config(server.base_url());
    let cred = Cred::new("SYNTH-mobile", "SYNTH-password", "SYNTH-client");
    let err = login_pwd(&cfg, &cred).await.expect_err("坏 token 应失败");
    assert!(matches!(err, ImError::Protocol(_)), "实际 {err:?}");
    mock.assert();
}

/// build_connect_password == aes::encrypt(str_token, secret) 原始密文字节（非 base64）
#[test]
fn build_connect_password_matches_aes_encrypt() {
    let token = ImToken {
        str_token: "SYNTH-strToken".to_string(),
        secret: "SYNTH-secret".to_string(),
        db_secret: String::new(),
    };
    // WF-CUSTOM: 固定 hour 注入，消除小时翻转窗口的断言跳过 [B7]
    let hour = 12_345u32;
    let password = build_connect_password_at(&token, hour);
    let expected = aes::encrypt(token.str_token.as_bytes(), &token.secret, hour);
    assert_eq!(password, expected, "password 必须是原始密文字节");
    let plain = aes::decrypt(&password, &token.secret, hour, true).expect("password 应可解密");
    assert_eq!(plain, token.str_token.as_bytes());
    // 默认入口仍取当前 hour：check_time 允许 ±24h，可解回
    let password_now = build_connect_password(&token);
    let plain_now = aes::decrypt(&password_now, &token.secret, aes::current_hour(), true)
        .expect("默认入口 password 应可解密");
    assert_eq!(plain_now, token.str_token.as_bytes());
}

/// WF-CUSTOM: Debug 短值整体打码（ImToken.str_token <=6、Cred.mobile <=3） [B10]
#[test]
fn debug_masks_short_values_entirely() {
    let short_token = ImToken {
        str_token: "abc".to_string(),
        secret: "SYNTH-secret".to_string(),
        db_secret: String::new(),
    };
    let dbg = format!("{short_token:?}");
    assert!(dbg.contains("***"), "短 str_token 应整体打码: {dbg}");
    assert!(!dbg.contains("abc"), "短 str_token 不得显示前缀: {dbg}");

    let boundary_token = ImToken {
        str_token: "abcdef".to_string(),
        secret: "SYNTH-secret".to_string(),
        db_secret: String::new(),
    };
    let dbg = format!("{boundary_token:?}");
    assert!(!dbg.contains("abcdef"), "长度 6 也应整体打码: {dbg}");

    let long_token = ImToken {
        str_token: "abcdefg".to_string(),
        secret: "SYNTH-secret".to_string(),
        db_secret: String::new(),
    };
    let dbg = format!("{long_token:?}");
    assert!(dbg.contains("abcdef..."), "长度 >6 显示前 6 字符: {dbg}");

    let short_cred = Cred::new("138", "SYNTH-password", "SYNTH-client");
    let dbg = format!("{short_cred:?}");
    assert!(dbg.contains("***"), "短 mobile 应整体打码: {dbg}");
    assert!(!dbg.contains("138"), "短 mobile 不得显示前缀: {dbg}");

    let boundary_cred = Cred::new("1380", "SYNTH-password", "SYNTH-client");
    let dbg = format!("{boundary_cred:?}");
    assert!(dbg.contains("138***"), "长度 >3 显示前 3 位: {dbg}");
}

/// request：PUBLISH(topic, AESEncrypt(proto,secret), QoS1) 与 PUBACK 尾包 [code][AES] 配对
#[tokio::test]
async fn request_pairs_code_and_aes_response() {
    let secret = "SYNTH-secret";
    let response = aes::encrypt(b"SYNTH-resp", secret, aes::current_hour());
    let mut extra = vec![0x00];
    extra.extend_from_slice(&response);
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: extra,
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        secret.to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login(secret),
    );
    let resp = session.request("MP", b"SYNTH-req").await.expect("request");
    assert_eq!(resp.as_deref(), Some(&b"SYNTH-resp"[..]));

    let frames = broker.received_frames();
    let publish = frames
        .iter()
        .find_map(|p| match p {
            wf_tauri_chat_lib::mqtt::packet::Packet::Publish(p) if p.topic == "MP" => Some(p),
            _ => None,
        })
        .expect("broker 应收到 MP PUBLISH");
    assert_eq!(publish.qos, 1);
    let plain =
        aes::decrypt(&publish.payload, secret, aes::current_hour(), true).expect("请求体应可解密");
    assert_eq!(plain, b"SYNTH-req");
}

/// GETTOKEN 响应体用内置默认 key（user_key 传空串）
#[tokio::test]
async fn request_gettoken_uses_default_key() {
    let secret = "SYNTH-secret";
    let response = aes::encrypt(b"SYNTH-token", "", aes::current_hour());
    let mut extra = vec![0x00];
    extra.extend_from_slice(&response);
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: extra,
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        secret.to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login(secret),
    );
    let resp = session
        .request(GETTOKEN_TOPIC, b"")
        .await
        .expect("GETTOKEN");
    assert_eq!(resp.as_deref(), Some(&b"SYNTH-token"[..]));
}

/// 响应体解密失败 -> Auth(TokenExpired)
#[tokio::test]
async fn request_decrypt_failure_maps_token_expired() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: vec![0x00, 0x01, 0x02, 0x03],
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        "SYNTH-secret".to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login("SYNTH-secret"),
    );
    let err = session.request("MP", b"req").await.expect_err("解密失败");
    assert_eq!(err, ImError::Auth(AuthError::TokenExpired));
}

/// 非 0 errorCode -> Server(u8)，文案按 ERRORS 子集映射
#[tokio::test]
async fn request_nonzero_code_maps_server_error() {
    let broker = MockBroker::start(BrokerConfig {
        puback_extra: vec![245],
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    client
        .connect(test_connect_opts(broker.addr(), vec![0x01]))
        .await
        .expect("CONNECT");
    let session = ImSession::new(
        client,
        "SYNTH-secret".to_string(),
        ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new(),
        },
        ConnectAckPayload::default(),
        synthetic_login("SYNTH-secret"),
    );
    let err = session.request("MP", b"req").await.expect_err("245");
    assert_eq!(err, ImError::Server(245));
    assert!(err.to_string().contains("用户被封"));
}

/// code=0 且无响应体 -> Ok(None)；仅 code 字节也 Ok(None)
#[tokio::test]
async fn request_empty_response_returns_none() {
    for extra in [Vec::new(), vec![0x00]] {
        let broker = MockBroker::start(BrokerConfig {
            puback_extra: extra,
            ..BrokerConfig::default()
        })
        .await;
        let mut client = MqttClient::new();
        client
            .connect(test_connect_opts(broker.addr(), vec![0x01]))
            .await
            .expect("CONNECT");
        let session = ImSession::new(
            client,
            "SYNTH-secret".to_string(),
            ConnAck {
                ack_flags: 0,
                code: 0,
                payload: Vec::new(),
            },
            ConnectAckPayload::default(),
            synthetic_login("SYNTH-secret"),
        );
        let resp = session.request("MP", b"req").await.expect("request");
        assert!(resp.is_none());
    }
}

/// 错误码中文文案（照抄 ERRORS 245/246/249/250/251/253/254）
#[test]
fn error_display_maps_chinese_text() {
    assert_eq!(server_message(245), "用户被封(blocked)");
    assert_eq!(server_message(246), "在对方黑名单(in black list)");
    assert_eq!(server_message(249), "超时");
    assert_eq!(server_message(250), "频率超限");
    assert_eq!(server_message(251), "参数非法");
    assert_eq!(server_message(253), "不存在");
    assert_eq!(server_message(254), "未实现(not implement)");
    assert_eq!(server_message(1), "服务端错误");
    assert!(ImError::Server(249).to_string().contains("超时"));
    assert!(
        ImError::Auth(AuthError::TokenExpired)
            .to_string()
            .contains("token 过期")
    );
    assert!(
        ImError::Auth(AuthError::BadSecret)
            .to_string()
            .contains("密钥不匹配")
    );
    assert!(
        ImError::Auth(AuthError::Kicked)
            .to_string()
            .contains("被踢下线")
    );
}

/// CredStore：内存读写/清理，Debug 不输出明文口令
#[test]
fn cred_store_in_memory_and_redacted_debug() {
    let mut store = InMemoryCredStore::new();
    assert!(store.get().is_none());
    store.set(Cred::new("13800138000", "SYNTH-password", "SYNTH-client"));
    let cred = store.get().expect("应已写入");
    assert_eq!(cred.mobile, "13800138000");
    assert_eq!(cred.client_id, "SYNTH-client");
    let debug = format!("{cred:?}");
    assert!(!debug.contains("SYNTH-password"), "Debug 不得输出明文口令");
    assert!(debug.contains("***"));
    store.clear();
    assert!(store.get().is_none());
}
