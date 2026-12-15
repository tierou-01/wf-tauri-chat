// WF-CUSTOM: app-server IM token 三段解析（AES 默认 key，明文 "strToken|secret|dbSecret"） [M1-A1]
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use crate::crypto::CryptoError;
use crate::crypto::aes;

/// IM token 三段结构；db_secret 缺失时为空串（与服务端一致）。
///
/// WF-CUSTOM: 去掉 Debug 派生，手写脱敏 Debug，避免 tracing {:?} 泄漏明文密钥 [F4]
#[derive(Clone, PartialEq, Eq)]
pub struct ImToken {
    pub str_token: String,
    pub secret: String,
    pub db_secret: String,
}

impl std::fmt::Debug for ImToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // WF-CUSTOM: str_token 长度 <= 6 时整体打码（不显示前缀）；否则只显示前 6 字符 + "..." [B10]
        let shown = if self.str_token.chars().count() <= 6 {
            "***".to_string()
        } else {
            format!("{}...", self.str_token.chars().take(6).collect::<String>())
        };
        f.debug_struct("ImToken")
            .field("str_token", &shown)
            .field("secret", &"***")
            .field("db_secret", &"***")
            .finish()
    }
}

/// 解析 app-server 下发的 IM token：base64 -> AES(默认 key) -> 三段。
pub fn decode_im_token(b64: &str, now_hour: u32) -> Result<ImToken, CryptoError> {
    let raw = STANDARD
        .decode(b64.trim())
        .map_err(|_| CryptoError::TokenBase64)?;
    let plain = aes::decrypt(&raw, "", now_hour, true).ok_or(CryptoError::TokenDecrypt)?;
    let text = String::from_utf8(plain).map_err(|_| CryptoError::TokenUtf8)?;
    // WF-CUSTOM: splitn(3) 防 secret 含 `|` 时错切 db_secret [F7]
    let parts: Vec<&str> = text.splitn(3, '|').collect();
    if parts.len() < 2 {
        return Err(CryptoError::TokenFormat(parts.len()));
    }
    Ok(ImToken {
        str_token: parts[0].to_string(),
        secret: parts[1].to_string(),
        db_secret: match parts.get(2) {
            Some(v) => v.to_string(),
            None => String::new(),
        },
    })
}
