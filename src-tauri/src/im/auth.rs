// WF-CUSTOM: app-server 账号密码登录 + MQTT CONNECT password 组装 [M1-B2]
// 协议事实（只读核对 app-server AppController/LoginResponse 与 wf-cli-chat/lib/wfc.mjs）：
//   POST {app_server}/login_pwd  body={mobile,password,clientId,platform}
//   响应 RestResult{code,message,result:{userId,token,userName,portrait,register,resetCode}}
//   token = base64(AES(默认 key, "strToken|secret|dbSecret"))，24h 有效
//   MQTT password = AESEncrypt(strToken, secret) 原始密文字节（非 base64）
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::config::Config;
use crate::crypto::aes;
use crate::crypto::token::{decode_im_token, ImToken};
use crate::crypto::CryptoError;
use crate::im::clock::{Clock, SystemClock};
use crate::im::error::{AuthError, ImError};
use crate::store::cred::Cred;

/// app-server HTTP 超时（秒）；进具名常量，不散落硬编码
pub const HTTP_TIMEOUT_SECS: u64 = 10;

/// 登录成功结果（token 字段脱敏，不实现明文 Debug）
#[derive(Clone, PartialEq, Eq)]
pub struct LoginResult {
    pub user_id: String,
    pub token: String,
    pub user_name: String,
    pub portrait: String,
    pub register: bool,
    pub im_token: ImToken,
}

impl fmt::Debug for LoginResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoginResult")
            .field("user_id", &self.user_id)
            .field("token", &"***")
            .field("user_name", &self.user_name)
            .field("portrait", &self.portrait)
            .field("register", &self.register)
            .field("im_token", &self.im_token)
            .finish()
    }
}

/// /login_pwd 请求体（字段名与 app-server UserPasswordLoginRequestWithSlideVerify 对齐）
#[derive(Serialize)]
struct LoginPwdRequest<'a> {
    mobile: &'a str,
    password: &'a str,
    #[serde(rename = "clientId")]
    client_id: &'a str,
    platform: u8,
}

/// app-server RestResult 外壳
#[derive(Deserialize)]
struct RestResult {
    code: i32,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    result: Option<LoginResponse>,
}

/// app-server LoginResponse（camelCase）
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginResponse {
    user_id: String,
    token: String,
    #[serde(default)]
    user_name: Option<String>,
    #[serde(default)]
    portrait: Option<String>,
    #[serde(default)]
    register: Option<bool>,
}

/// 账号密码登录：POST /login_pwd -> 解 IM token -> LoginResult。
pub async fn login_pwd(cfg: &Config, cred: &Cred) -> Result<LoginResult, ImError> {
    login_pwd_at(cfg, cred, SystemClock.now_hour()).await
}

/// WF-CUSTOM: FIND-1 可注入 now_hour 的登录变体（固定时钟/测试用，token 24h 校验不读系统时钟） [M2-T17]
pub async fn login_pwd_at(
    cfg: &Config,
    cred: &Cred,
    now_hour: u32,
) -> Result<LoginResult, ImError> {
    let url = format!("{}/login_pwd", cfg.app_server.trim_end_matches('/'));
    let body = LoginPwdRequest {
        mobile: &cred.mobile,
        password: &cred.password,
        client_id: &cred.client_id,
        platform: cfg.platform,
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
        .build()
        .map_err(|e| ImError::Transport(e.to_string()))?;
    let resp = client
        .post(&url)
        .json(&body)
        .send()
        .await
        .map_err(|e| ImError::Transport(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(ImError::Transport(format!(
            "app-server /login_pwd HTTP {}",
            resp.status()
        )));
    }
    let parsed: RestResult = resp
        .json()
        .await
        .map_err(|e| ImError::Protocol(format!("登录响应不是合法 JSON: {e}")))?;
    if parsed.code != 0 {
        // app-server RestCode 与 im-server ErrorCode 是两个码空间，这里按协议错误上报
        let message = parsed.message.unwrap_or_default();
        return Err(ImError::Protocol(format!(
            "app-server 登录失败: code={} {}",
            parsed.code, message
        )));
    }
    let result = parsed
        .result
        .ok_or_else(|| ImError::Protocol("登录响应缺少 result".to_string()))?;
    let im_token = decode_im_token(&result.token, now_hour).map_err(|e| match e {
        CryptoError::TokenDecrypt => ImError::Auth(AuthError::TokenExpired),
        other => ImError::Protocol(other.to_string()),
    })?;
    Ok(LoginResult {
        user_id: result.user_id,
        token: result.token,
        user_name: result.user_name.unwrap_or_default(),
        portrait: result.portrait.unwrap_or_default(),
        register: result.register.unwrap_or(false),
        im_token,
    })
}

/// MQTT CONNECT password：AESEncrypt(strToken, secret) 原始密文字节（非 base64）。
pub fn build_connect_password(token: &ImToken) -> Vec<u8> {
    build_connect_password_at(token, aes::current_hour())
}

/// WF-CUSTOM: 可注入 now_hour 的变体（固定时钟/测试用），消除小时翻转窗口的断言跳过 [B7]
/// WF-CUSTOM: 收敛公开 API 面——保留 pub 供集成测试使用，但标记 doc(hidden) [R4]
#[doc(hidden)]
pub fn build_connect_password_at(token: &ImToken, now_hour: u32) -> Vec<u8> {
    aes::encrypt(token.str_token.as_bytes(), &token.secret, now_hour)
}
