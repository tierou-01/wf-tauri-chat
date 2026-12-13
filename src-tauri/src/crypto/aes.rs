// WF-CUSTOM: AES-CBC/PKCS7，IV 取 key 前 16B，密文头 4B 小端 hour（2018-01-01 起的小时数） [M1-A1]
// 协议事实取自 im-server AES.java 与 wf-cli-chat/lib/aes.mjs 实测：
//   - 明文 = [hour:u32 LE][业务明文]，整段 PKCS7 填充后 AES-CBC 加密；
//   - IV 取 key 前 16B（keyLen=16 时 IV==key；keyLen=32 时 IV=key[0..16]，对齐 AES.java ivLen）；
//     user_key 为空串时用内置默认 key（取前 key_len 字节）；
//   - key_from_user_key 取 user_key 前 key_len 个 char 的低位字节（不足补 0）。
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use aes::{Aes128, Aes256};
use cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};

use crate::crypto::CryptoError;

/// 内置默认 key（协议事实，非机密；服务端 encrypt.use_aes256 打开时取前 32B）
const DEFAULT_KEY: [u8; 32] = [
    0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
    0x3a, 0x1f, 0x28, 0x39, 0x4f, 0x52, 0x68, 0x79, 0x71, 0x73, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
];

/// 2018-01-01 00:00:00 UTC 的 Unix 秒（hour 前缀的零点）
const HOUR_EPOCH_SECS: i64 = 1_514_736_000;

/// 当前 AES key 长度（16=AES-128，32=AES-256），全局可切换
static KEY_LEN: AtomicU8 = AtomicU8::new(16);

/// 设置 key 长度：只接受 16 或 32（对应服务端 encrypt.use_aes256 开关）。
pub fn set_key_len(len: u8) -> Result<(), CryptoError> {
    if len != 16 && len != 32 {
        return Err(CryptoError::InvalidKeyLen(len));
    }
    KEY_LEN.store(len, Ordering::Relaxed);
    Ok(())
}

/// 读取当前 key 长度。
pub fn key_len() -> u8 {
    KEY_LEN.load(Ordering::Relaxed)
}

/// 由 user_key 派生 AES key：空串用内置默认 key，否则取前 key_len 个 char 的低位字节。
/// 注意：JS 侧用 charCodeAt（UTF-16 码元），本实现用 Unicode 标量；BMP 字符逐字节一致，
/// 增补平面字符（代理对）会与 JS 不同，协议实际 key 均为 ASCII/BMP，故不影响互操作。
pub fn key_from_user_key(user_key: &str) -> Vec<u8> {
    let len = key_len() as usize;
    if user_key.is_empty() {
        return DEFAULT_KEY[..len].to_vec();
    }
    let mut key = vec![0u8; len];
    for (i, ch) in user_key.chars().take(len).enumerate() {
        key[i] = (ch as u32 & 0xff) as u8;
    }
    key
}

/// 加密：返回原始密文字节（不做 base64），头部 4B 为注入的 now_hour。
pub fn encrypt(plain: &[u8], user_key: &str, now_hour: u32) -> Vec<u8> {
    let key = key_from_user_key(user_key);
    let mut buf = Vec::with_capacity(plain.len() + 20);
    buf.extend_from_slice(&now_hour.to_le_bytes());
    buf.extend_from_slice(plain);
    let msg_len = buf.len();
    // cipher 的 padded API 要求缓冲区长度 >= msg_len + block_size
    buf.resize(msg_len + 16, 0);
    let iv = &key[..16];
    // WF-CUSTOM: 空 Vec 哨兵语义——key/iv 长度恒定合法，失败分支不应到达；debug 下立即暴露 [F7]
    match key.len() {
        32 => {
            let Ok(enc) = cbc::Encryptor::<Aes256>::new_from_slices(&key, iv) else {
                debug_assert!(false, "AES-256 key/iv 长度非法，encrypt 返回空 Vec 哨兵");
                return Vec::new();
            };
            match enc.encrypt_padded_mut::<Pkcs7>(&mut buf, msg_len) {
                Ok(ct) => ct.to_vec(),
                Err(_) => {
                    debug_assert!(false, "PKCS7 填充失败，encrypt 返回空 Vec 哨兵");
                    Vec::new()
                }
            }
        }
        _ => {
            let Ok(enc) = cbc::Encryptor::<Aes128>::new_from_slices(&key, iv) else {
                debug_assert!(false, "AES-128 key/iv 长度非法，encrypt 返回空 Vec 哨兵");
                return Vec::new();
            };
            match enc.encrypt_padded_mut::<Pkcs7>(&mut buf, msg_len) {
                Ok(ct) => ct.to_vec(),
                Err(_) => {
                    debug_assert!(false, "PKCS7 填充失败，encrypt 返回空 Vec 哨兵");
                    Vec::new()
                }
            }
        }
    }
}

/// 解密：失败（padding 错、长度非法、超时）返回 None，行为与服务端一致。
/// check_time=true 时校验 hour 前缀与 now_hour 的差值不超过 24。
///
/// WF-CUSTOM: 明文恰为 4B（仅 hour 前缀）是合法空载荷——服务端回空 protobuf 报文
/// （如空 PullGroupInfoResult/PullUserResult）时即此形态，返回 Some(vec![])；
/// 仅 < 4B 视为非法。真实 token 明文必含 `|`，空解码仍走 TokenFormat 错误 [M2-E-J1]
pub fn decrypt(cipher: &[u8], user_key: &str, now_hour: u32, check_time: bool) -> Option<Vec<u8>> {
    if cipher.is_empty() {
        return None;
    }
    let key = key_from_user_key(user_key);
    let mut buf = cipher.to_vec();
    let iv = &key[..16];
    let plain = match key.len() {
        32 => {
            let dec = cbc::Decryptor::<Aes256>::new_from_slices(&key, iv).ok()?;
            dec.decrypt_padded_mut::<Pkcs7>(&mut buf).ok()?.to_vec()
        }
        _ => {
            let dec = cbc::Decryptor::<Aes128>::new_from_slices(&key, iv).ok()?;
            dec.decrypt_padded_mut::<Pkcs7>(&mut buf).ok()?.to_vec()
        }
    };
    if plain.len() < 4 {
        return None;
    }
    if plain.len() == 4 {
        // WF-CUSTOM: 合法空载荷（仅 hour 前缀），不误判 TokenExpired [M2-E-J1]
        return Some(Vec::new());
    }
    if check_time {
        let hours = u32::from_le_bytes([plain[0], plain[1], plain[2], plain[3]]);
        if (now_hour as i64 - hours as i64).abs() > 24 {
            return None;
        }
    }
    Some(plain[4..].to_vec())
}

/// 当前 hour（2018-01-01 起的小时数，u32 回绕语义与 JS `>>> 0` 一致）。
pub fn current_hour() -> u32 {
    let secs = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(_) => 0,
    };
    (secs - HOUR_EPOCH_SECS).div_euclid(3600) as u32
}
