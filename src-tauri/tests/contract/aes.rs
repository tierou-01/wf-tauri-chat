// WF-CUSTOM: crypto AES/token 契约用例（V1–V7，黄金向量来自 node 预言机） [M1-A1]
use std::fs;
use std::sync::Mutex;

use serde_json::Value;
use wf_tauri_chat_lib::crypto::{CryptoError, aes, token};

/// key_len 是进程级全局状态，用例串行执行避免互相污染
static KEY_LEN_LOCK: Mutex<()> = Mutex::new(());

fn fixture() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/aes.json");
    let text = fs::read_to_string(path).expect("读取 tests/fixtures/aes.json");
    serde_json::from_str(&text).expect("fixtures 不是合法 JSON")
}

fn fixed_hour(fx: &Value) -> u32 {
    fx["fixed_hour"].as_u64().expect("fixed_hour") as u32
}

fn hex_to_vec(s: &str) -> Vec<u8> {
    hex::decode(s).expect("hex 解码失败")
}

fn vector<'a>(fx: &'a Value, id: &str) -> &'a Value {
    fx["vectors"]
        .as_array()
        .expect("vectors")
        .iter()
        .find(|v| v["id"].as_str() == Some(id))
        .unwrap_or_else(|| panic!("缺少向量 {id}"))
}

/// V1：user_key 为空串 -> 内置默认 key 前 16B，密文与 node 输出全等
#[test]
fn v1_default_key() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    let default_key = hex_to_vec(fx["default_key_hex"].as_str().expect("default_key_hex"));

    aes::set_key_len(16).expect("set_key_len(16)");
    assert_eq!(aes::key_from_user_key(""), default_key[..16].to_vec());

    let v = vector(&fx, "v1_default_key");
    let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
    let cipher = aes::encrypt(&plain, "", hour);
    assert_eq!(
        hex::encode(&cipher),
        v["cipher_hex"].as_str().expect("cipher_hex")
    );
    assert_eq!(aes::decrypt(&cipher, "", hour, true), Some(plain));
}

/// V2：key_from_user_key 取前 N 个 char 的低位字节（U+4E2D & 0xff = 0x2d），不足补 0
#[test]
fn v2_cjk_low_byte() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);

    aes::set_key_len(16).expect("set_key_len(16)");
    let key = aes::key_from_user_key("中文key");
    assert_eq!(key.len(), 16);
    assert_eq!(key[0], 0x2d, "U+4E2D & 0xff");
    assert_eq!(key[1], 0x87, "U+6587 & 0xff");
    assert_eq!(key[2], b'k');
    assert_eq!(key[5], 0, "不足 key_len 的位补 0");

    let v = vector(&fx, "v2_cjk_low_byte");
    let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
    let cipher = aes::encrypt(&plain, "中文key", hour);
    assert_eq!(
        hex::encode(&cipher),
        v["cipher_hex"].as_str().expect("cipher_hex")
    );
    assert_eq!(aes::decrypt(&cipher, "中文key", hour, true), Some(plain));
}

/// V3：key_len=32 -> AES-256-CBC（IV 取 key 前 16B，对齐 im-server AES.java）
#[test]
fn v3_aes256() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    let user_key = "abcdefghijklmnopqrstuvwxyz012345";

    aes::set_key_len(32).expect("set_key_len(32)");
    assert_eq!(aes::key_from_user_key(user_key).len(), 32);
    assert_eq!(aes::key_from_user_key("").len(), 32);

    let v = vector(&fx, "v3_aes256");
    let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
    let cipher = aes::encrypt(&plain, user_key, hour);
    assert_eq!(
        hex::encode(&cipher),
        v["cipher_hex"].as_str().expect("cipher_hex")
    );
    assert_eq!(aes::decrypt(&cipher, user_key, hour, true), Some(plain));

    aes::set_key_len(16).expect("reset key_len");
    assert!(matches!(
        aes::set_key_len(24),
        Err(CryptoError::InvalidKeyLen(24))
    ));
}

/// V4：空明文 -> 仅 4B hour 前缀 + 16B 密文；解密 4B 空载荷返回 Some(vec![])（合法空报文）
#[test]
fn v4_empty_plain() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    aes::set_key_len(16).expect("set_key_len(16)");

    let cipher = aes::encrypt(&[], "", hour);
    // 明文只有 4B hour 前缀，PKCS7 补齐到 16B -> 密文恰为 1 个块
    assert_eq!(cipher.len(), 16, "仅 4B 前缀 + 16B 密文");
    let v = vector(&fx, "v4_empty_plain");
    assert_eq!(
        hex::encode(&cipher),
        v["cipher_hex"].as_str().expect("cipher_hex")
    );
    assert_eq!(aes::decrypt(&cipher, "", hour, true), Some(Vec::new()));
}

/// V5：hour 差 24 -> Some / 25 -> None；padding 错、长度非法 -> None；4B 空载荷 -> Some(empty)
#[test]
fn v5_hour_boundary_and_padding() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    aes::set_key_len(16).expect("set_key_len(16)");

    let plain = b"hour-boundary";
    let cipher = aes::encrypt(plain, "", hour);
    assert_eq!(
        aes::decrypt(&cipher, "", hour + 24, true),
        Some(plain.to_vec())
    );
    assert_eq!(aes::decrypt(&cipher, "", hour + 25, true), None);
    assert_eq!(
        aes::decrypt(&cipher, "", hour + 25, false),
        Some(plain.to_vec())
    );

    let mut bad_padding = cipher.clone();
    let last = bad_padding.len() - 1;
    bad_padding[last] ^= 0xff;
    assert_eq!(aes::decrypt(&bad_padding, "", hour, true), None);

    assert_eq!(
        aes::decrypt(&cipher[..cipher.len() - 1], "", hour, true),
        None
    );
    assert_eq!(aes::decrypt(&[], "", hour, true), None);
    assert_eq!(
        aes::decrypt(&aes::encrypt(&[], "", hour), "", hour, true),
        Some(Vec::new()),
        "4B 空载荷应返回 Some(empty)"
    );
}

/// V6：合成 token 三段解析；缺 db_secret -> 空串；段数 < 2 -> Err；过期/非法 base64 -> Err
#[test]
fn v6_token_three_segments() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    aes::set_key_len(16).expect("set_key_len(16)");

    let full = fx["tokens"]["full"]["b64"]
        .as_str()
        .expect("tokens.full.b64");
    let parsed = token::decode_im_token(full, hour).expect("三段 token 应解析成功");
    assert_eq!(parsed.str_token, "SYNTH-strToken-0001");
    assert_eq!(parsed.secret, "SYNTH-secret-0001");
    assert_eq!(parsed.db_secret, "SYNTH-dbSecret-0001");

    let no_db = fx["tokens"]["no_db_secret"]["b64"]
        .as_str()
        .expect("tokens.no_db_secret.b64");
    let parsed = token::decode_im_token(no_db, hour).expect("两段 token 应解析成功");
    assert_eq!(parsed.db_secret, "");

    let single = fx["tokens"]["single_segment"]["b64"]
        .as_str()
        .expect("tokens.single_segment.b64");
    assert!(matches!(
        token::decode_im_token(single, hour),
        Err(CryptoError::TokenFormat(1))
    ));

    assert!(matches!(
        token::decode_im_token(full, hour + 25),
        Err(CryptoError::TokenDecrypt)
    ));
    assert!(matches!(
        token::decode_im_token("!!!not-base64!!!", hour),
        Err(CryptoError::TokenBase64)
    ));
}

/// F4：ImToken Debug 脱敏（str_token 前 6 字符 + "..."，secret/db_secret 固定 "***"）
#[test]
fn token_debug_redacts_secrets() {
    let token = token::ImToken {
        str_token: "SYNTH-strToken-0001".to_string(),
        secret: "SYNTH-secret-0001".to_string(),
        db_secret: "SYNTH-dbSecret-0001".to_string(),
    };
    let dbg = format!("{token:?}");
    assert!(
        dbg.contains("SYNTH-..."),
        "str_token 只显示前 6 字符: {dbg}"
    );
    assert!(
        !dbg.contains("SYNTH-secret-0001"),
        "secret 不得出现在 Debug: {dbg}"
    );
    assert!(
        !dbg.contains("SYNTH-dbSecret-0001"),
        "db_secret 不得出现在 Debug: {dbg}"
    );
    assert!(dbg.contains("***"), "secret/db_secret 应显示 ***: {dbg}");
}

/// V7：与 node 输出 hex 全等（hour 固定注入），并逐条 round-trip
#[test]
fn v7_node_hex_equality() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);

    for v in fx["vectors"].as_array().expect("vectors") {
        let id = v["id"].as_str().expect("id");
        let key_len = v["key_len"].as_u64().expect("key_len") as u8;
        let user_key = v["user_key"].as_str().expect("user_key");
        let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
        aes::set_key_len(key_len).expect("set_key_len");

        let cipher = aes::encrypt(&plain, user_key, hour);
        assert_eq!(
            hex::encode(&cipher),
            v["cipher_hex"].as_str().expect("cipher_hex"),
            "向量 {id} 与 node 输出不一致"
        );

        let back = aes::decrypt(&cipher, user_key, hour, true);
        if plain.is_empty() {
            assert_eq!(back, Some(Vec::new()), "向量 {id} 空明文应返回 Some(empty)");
        } else {
            assert_eq!(back, Some(plain), "向量 {id} round-trip 失败");
        }
    }
    aes::set_key_len(16).expect("reset key_len");
}

/// current_hour 是 2018-01-01 起的小时数（2026 年应远大于 60000）
#[test]
fn current_hour_is_sane() {
    assert!(aes::current_hour() > 60_000);
}
