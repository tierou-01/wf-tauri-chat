// WF-CUSTOM: IM 层错误码与中文文案（照抄 wf-cli-chat ERRORS 子集，只读参考） [M1-B2]
// 文案不含任何机密值；Server(u8) 只承载 im-server ErrorCode。
use std::fmt;

/// 鉴权类错误（CONNACK 4/5、token 过期、ROFL 被踢）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthError {
    /// IM token 过期（>24h）或响应解密失败
    TokenExpired,
    /// CONNACK 4/5：密钥不匹配 / 未授权
    BadSecret,
    /// ROFL：被踢下线
    Kicked,
}

/// IM 层统一错误（冻结签名 §3）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImError {
    /// TCP/HTTP 传输错误（文案不含凭据；可含配置面 URL，如 reqwest 错误 Display） [B11]
    Transport(String),
    /// 协议/格式错误
    Protocol(String),
    /// 鉴权失败
    Auth(AuthError),
    /// im-server ErrorCode（u8）
    Server(u8),
    /// 等待超时
    Timeout,
}

/// im-server ErrorCode 中文文案（照抄 wf-cli-chat/lib/wfc.mjs ERRORS 的指定子集）。
pub fn server_message(code: u8) -> &'static str {
    match code {
        245 => "用户被封(blocked)",
        246 => "在对方黑名单(in black list)",
        249 => "超时",
        250 => "频率超限",
        251 => "参数非法",
        253 => "不存在",
        254 => "未实现(not implement)",
        _ => "服务端错误",
    }
}

impl fmt::Display for ImError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ImError::Transport(reason) => write!(f, "传输错误: {reason}"),
            ImError::Protocol(reason) => write!(f, "协议错误: {reason}"),
            ImError::Auth(AuthError::TokenExpired) => write!(f, "鉴权失败: token 过期"),
            ImError::Auth(AuthError::BadSecret) => write!(f, "鉴权失败: 密钥不匹配"),
            ImError::Auth(AuthError::Kicked) => write!(f, "鉴权失败: 被踢下线"),
            ImError::Server(code) => write!(f, "服务端错误 {code}: {}", server_message(*code)),
            ImError::Timeout => write!(f, "超时"),
        }
    }
}

impl std::error::Error for ImError {}
