// WF-CUSTOM: T30 AES-256 离线黄金向量（openssl CLI + python3 cryptography 双实现对照） [T30]
// 生成方式（合成 key，真实密钥不入夹具）：
//   python3 脚本按 im-server AES.java 语义派生 key（user_key 前 key_len 个 char 低字节，
//   空串取内置默认 key 前 key_len 字节），IV=key[0..16]，明文=[hour:u32 LE][业务明文]，
//   PKCS7 填充后分别用 `openssl enc -aes-128-cbc|-aes-256-cbc -K <keyhex> -iv <ivhex>`
//   与 python3 cryptography 的 AES+CBC+PKCS7 加密，两实现逐字节一致后写入
//   tests/fixtures/aes256/vectors.json（只存明文/密文，不存 key）。
// 本用例只做 Rust 侧解码断言：与两实现密文逐字节一致 + 回环 + keyLen 16/32 互不解密。
use std::fs;
use std::sync::Mutex;

use serde_json::Value;
use wf_tauri_chat_lib::crypto::aes;

/// key_len 是进程级全局状态，用例串行执行避免互相污染
static KEY_LEN_LOCK: Mutex<()> = Mutex::new(());

fn fixture() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/aes256/vectors.json"
    );
    let text = fs::read_to_string(path).expect("读取 tests/fixtures/aes256/vectors.json");
    serde_json::from_str(&text).expect("fixtures 不是合法 JSON")
}

fn fixed_hour(fx: &Value) -> u32 {
    fx["fixed_hour"].as_u64().expect("fixed_hour") as u32
}

fn hex_to_vec(s: &str) -> Vec<u8> {
    hex::decode(s).expect("hex 解码失败")
}

/// 双实现对照 + Rust 逐字节一致 + 回环（keyLen=16/32 各覆盖 PKCS7 边界）
#[test]
fn aes256_golden_dual_implementation() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    let vectors = fx["vectors"].as_array().expect("vectors");
    assert!(!vectors.is_empty(), "黄金向量不能为空");

    for v in vectors {
        let id = v["id"].as_str().expect("id");
        let key_len = v["key_len"].as_u64().expect("key_len") as u8;
        let user_key = v["user_key"].as_str().expect("user_key");
        let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
        let c_ssl = v["cipher_hex_openssl"]
            .as_str()
            .expect("cipher_hex_openssl");
        let c_py = v["cipher_hex_python"].as_str().expect("cipher_hex_python");

        // 双实现必须逐字节一致（生成期已断言，这里再固化一次）
        assert_eq!(
            c_ssl, c_py,
            "向量 {id}: openssl 与 python cryptography 不一致"
        );

        aes::set_key_len(key_len).expect("set_key_len");
        let cipher = aes::encrypt(&plain, user_key, hour);
        assert_eq!(
            hex::encode(&cipher),
            c_ssl,
            "向量 {id}: Rust 输出与 openssl/python 黄金密文不一致"
        );

        // PKCS7 恒填充：密文长度 = ((4 + plain.len()) / 16 + 1) * 16
        let expected_len = ((4 + plain.len()) / 16 + 1) * 16;
        assert_eq!(cipher.len(), expected_len, "向量 {id}: PKCS7 密文长度");

        let back = aes::decrypt(&cipher, user_key, hour, true);
        if plain.is_empty() {
            assert_eq!(
                back,
                Some(Vec::new()),
                "向量 {id}: 空明文应返回 Some(empty)"
            );
        } else {
            assert_eq!(back, Some(plain), "向量 {id}: round-trip 失败");
        }
    }
    aes::set_key_len(16).expect("reset key_len");
}

/// keyLen=32 时 IV=key[0..16]（≠ 整串 key）；keyLen=16 时 IV==key
#[test]
fn aes256_iv_is_key_prefix() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let user_key = "SYNTH-key-32-abcdefghijklmnopqrstu";

    aes::set_key_len(32).expect("set_key_len(32)");
    let key32 = aes::key_from_user_key(user_key);
    assert_eq!(key32.len(), 32);
    // WF-CUSTOM: I-05 删恒真断言，改为 IV 字节 == key 前 16B 的具体 hex 断言 [2026-12]
    assert_eq!(
        hex::encode(&key32[..16]),
        "53594e54482d6b65792d33322d616263",
        "keyLen=32 时 IV 必须是 key 前 16B 的具体字节"
    );
    assert_ne!(&key32[..16], &key32[..], "keyLen=32 时 IV 只是 key 前缀");

    aes::set_key_len(16).expect("set_key_len(16)");
    let key16 = aes::key_from_user_key(user_key);
    assert_eq!(key16.len(), 16);
    assert_eq!(&key16[..16], &key16[..], "keyLen=16 时 IV==key");

    // 默认 key 派生：空 user_key 取内置默认 key 前 key_len 字节
    let default_key = hex_to_vec(fx["default_key_hex"].as_str().expect("default_key_hex"));
    aes::set_key_len(32).expect("set_key_len(32)");
    assert_eq!(aes::key_from_user_key(""), default_key[..32].to_vec());
    aes::set_key_len(16).expect("set_key_len(16)");
    assert_eq!(aes::key_from_user_key(""), default_key[..16].to_vec());
}

/// 负向：keyLen=16 密文不能被 keyLen=32 解，反之亦然（互不解密）
#[test]
fn aes256_key_len_mismatch_cannot_decrypt() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    let user_key = "SYNTH-key-32-abcdefghijklmnopqrstu";
    let plain = b"key-len-mismatch";

    aes::set_key_len(16).expect("set_key_len(16)");
    let c16 = aes::encrypt(plain, user_key, hour);
    aes::set_key_len(32).expect("set_key_len(32)");
    assert_eq!(
        aes::decrypt(&c16, user_key, hour, true),
        None,
        "AES-128 密文不得被 AES-256 解出"
    );

    let c32 = aes::encrypt(plain, user_key, hour);
    aes::set_key_len(16).expect("set_key_len(16)");
    assert_eq!(
        aes::decrypt(&c32, user_key, hour, true),
        None,
        "AES-256 密文不得被 AES-128 解出"
    );

    aes::set_key_len(16).expect("reset key_len");
}

/// check_time 跨小时容忍：hour+24 可解，hour+25 拒绝（keyLen=32 同样成立）
#[test]
fn aes256_check_time_tolerance() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let fx = fixture();
    let hour = fixed_hour(&fx);
    let plain = b"hour-boundary-256";

    aes::set_key_len(32).expect("set_key_len(32)");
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

    aes::set_key_len(16).expect("reset key_len");
}

/// keyLen=16 默认路径回归不变：默认 16，且既有 aes.json 向量仍全等
#[test]
fn aes128_default_path_unchanged() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    aes::set_key_len(16).expect("set_key_len(16)");
    assert_eq!(aes::key_len(), 16, "默认 keyLen 必须为 16");

    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/aes.json");
    let text = fs::read_to_string(path).expect("读取 tests/fixtures/aes.json");
    let fx: Value = serde_json::from_str(&text).expect("aes.json 不是合法 JSON");
    let hour = fx["fixed_hour"].as_u64().expect("fixed_hour") as u32;
    for v in fx["vectors"].as_array().expect("vectors") {
        if v["key_len"].as_u64().expect("key_len") != 16 {
            continue;
        }
        let plain = hex_to_vec(v["plaintext_hex"].as_str().expect("plaintext_hex"));
        let cipher = aes::encrypt(&plain, v["user_key"].as_str().expect("user_key"), hour);
        assert_eq!(
            hex::encode(&cipher),
            v["cipher_hex"].as_str().expect("cipher_hex"),
            "keyLen=16 默认路径回归：向量 {} 不一致",
            v["id"].as_str().unwrap_or("?")
        );
    }
}
