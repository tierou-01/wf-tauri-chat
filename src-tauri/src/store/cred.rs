// WF-CUSTOM: 凭据内存存储（M1 不落盘、不进日志、Debug 脱敏） [M1-B2]
// 凭据纪律：只从环境变量 WF_TEST_* / 0600 文件读取；本模块不实现任何持久化。
use std::fmt;

/// 登录凭据（mobile/password/client_id）。Debug 只输出脱敏摘要。
#[derive(Clone, PartialEq, Eq)]
pub struct Cred {
    pub mobile: String,
    pub password: String,
    pub client_id: String,
}

impl Cred {
    pub fn new(
        mobile: impl Into<String>,
        password: impl Into<String>,
        client_id: impl Into<String>,
    ) -> Self {
        Self {
            mobile: mobile.into(),
            password: password.into(),
            client_id: client_id.into(),
        }
    }
}

impl fmt::Debug for Cred {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // WF-CUSTOM: mobile 长度 <= 3 时整体打码（不显示前缀）；否则只保留前 3 位；
        // password 固定 "***"；client_id 非机密可显示 [B10]
        let shown = if self.mobile.chars().count() <= 3 {
            "***".to_string()
        } else {
            format!("{}***", self.mobile.chars().take(3).collect::<String>())
        };
        f.debug_struct("Cred")
            .field("mobile", &shown)
            .field("password", &"***")
            .field("client_id", &self.client_id)
            .finish()
    }
}

/// 凭据存储抽象（M1 只有内存实现；M3 换 keyring 不动上层）。
pub trait CredStore {
    fn get(&self) -> Option<&Cred>;
    fn set(&mut self, cred: Cred);
    fn clear(&mut self);
}

/// 进程内凭据存储（不落盘）。
#[derive(Debug, Default)]
pub struct InMemoryCredStore {
    cred: Option<Cred>,
}

impl InMemoryCredStore {
    pub fn new() -> Self {
        Self { cred: None }
    }
}

impl CredStore for InMemoryCredStore {
    fn get(&self) -> Option<&Cred> {
        self.cred.as_ref()
    }

    fn set(&mut self, cred: Cred) {
        self.cred = Some(cred);
    }

    fn clear(&mut self) {
        self.cred = None;
    }
}
