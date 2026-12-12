// WF-CUSTOM: crypto 模块入口（AES-CBC/PKCS7 + IM token），禁止任何 IO 与业务语义 [M1-A1]
pub mod aes;
pub mod token;

/// 加密层错误（文案不含任何机密值）
#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    #[error("aes keyLen 只能是 16 或 32，当前 {0}")]
    InvalidKeyLen(u8),
    #[error("IM token 解密失败：AES 默认 key 不匹配或 token 已过期(>24h)")]
    TokenDecrypt,
    #[error("IM token base64 解码失败")]
    TokenBase64,
    #[error("IM token 明文不是合法 UTF-8")]
    TokenUtf8,
    #[error("IM token 明文格式异常: {0} 段")]
    TokenFormat(usize),
}
