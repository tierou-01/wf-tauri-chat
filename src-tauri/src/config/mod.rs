// WF-CUSTOM: 三级配置（内置默认 < 0600 配置文件 < WF_* 环境变量）与官方演示环境自检 [M1-A1]
// 优先级：内置 default < ~/.config/wf-tauri-chat/config.json(0600) < WF_* 环境变量。
// 密钥/口令不进代码、不进仓库；本模块只处理地址与平台等非机密配置。
use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// 配置目录名（位于 dirs::config_dir()，Linux 即 ~/.config）
pub const CONFIG_DIR_NAME: &str = "wf-tauri-chat";
/// 配置文件名
pub const CONFIG_FILE_NAME: &str = "config.json";
/// 官方演示环境域名后缀（启动自检拒绝）
pub const DEMO_HOST_SUFFIX: &str = ".wildfirechat.cn";
/// 官方演示环境裸域名（启动自检拒绝）
pub const DEMO_HOST: &str = "wildfirechat.cn";

/// 平台常量：Windows=3 / Linux=7（协议事实，见计划 §3）
pub const PLATFORM_WINDOWS: u8 = 3;
pub const PLATFORM_LINUX: u8 = 7;

/// 生效配置（三级合并后的结果）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub app_server: String,
    pub im_host: String,
    pub im_port: u16,
    pub platform: u8,
    pub client_id_prefix: String,
}

/// 配置文件里的键（camelCase，与 wf-cli-chat/config.mjs 的键名一致）
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileConfig {
    app_server: Option<String>,
    im_host: Option<String>,
    im_port: Option<u16>,
    platform: Option<u8>,
    client_id_prefix: Option<String>,
}

/// 配置错误（错误文案不含任何机密值）
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("配置文件读取失败: {path}")]
    ReadFile { path: PathBuf },
    #[error("配置文件不是合法 JSON: {path}")]
    ParseFile { path: PathBuf },
    #[error("配置文件权限 {mode:o} 对其他用户可读，请执行 chmod 600 {path}")]
    InsecureMode { path: PathBuf, mode: u32 },
    #[error("环境变量 {key} 的值不是合法数字")]
    InvalidEnvNumber { key: &'static str },
    #[error("拒绝官方演示环境（{host}）：请指向自建 im-server")]
    DemoEnvironment { host: String },
    #[error("im_host 不能为空")]
    EmptyHost,
    #[error("im_port 不能为 0")]
    ZeroPort,
    #[error("platform 只能是 3(Windows) 或 7(Linux)，当前 {0}")]
    InvalidPlatform(u8),
}

impl Default for Config {
    fn default() -> Self {
        Self {
            app_server: "http://127.0.0.1:8888".to_string(),
            im_host: "im.local".to_string(),
            im_port: 1883,
            platform: if cfg!(windows) {
                PLATFORM_WINDOWS
            } else {
                PLATFORM_LINUX
            },
            client_id_prefix: "wftauri".to_string(),
        }
    }
}

impl Config {
    /// 按三级优先级加载并自检（生产入口）。
    pub fn load() -> Result<Self, ConfigError> {
        // WF-CUSTOM: 用 vars_os + to_string_lossy，避免非 UTF-8 环境变量触发 panic；只收集 WF_ 前缀键 [F3]
        let env: HashMap<String, String> = std::env::vars_os()
            .filter_map(|(k, v)| {
                let key = k.to_string_lossy().into_owned();
                if key.starts_with("WF_") {
                    Some((key, v.to_string_lossy().into_owned()))
                } else {
                    None
                }
            })
            .collect();
        Self::load_from(config_file_path().as_deref(), &env)
    }

    /// 可注入文件路径与环境变量的加载入口（测试用，不读真实环境）。
    pub fn load_from(file: Option<&Path>, env: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let mut cfg = Self::default();
        if let Some(path) = file {
            if path.exists() {
                check_file_mode(path)?;
                let text = std::fs::read_to_string(path).map_err(|_| ConfigError::ReadFile {
                    path: path.to_path_buf(),
                })?;
                let file_cfg: FileConfig = serde_json::from_str(&text).map_err(|_| ConfigError::ParseFile {
                    path: path.to_path_buf(),
                })?;
                cfg.apply_file(file_cfg);
            }
        }
        cfg.apply_env(env)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn apply_file(&mut self, file_cfg: FileConfig) {
        if let Some(v) = file_cfg.app_server {
            self.app_server = v;
        }
        if let Some(v) = file_cfg.im_host {
            self.im_host = v;
        }
        if let Some(v) = file_cfg.im_port {
            self.im_port = v;
        }
        if let Some(v) = file_cfg.platform {
            self.platform = v;
        }
        if let Some(v) = file_cfg.client_id_prefix {
            self.client_id_prefix = v;
        }
    }

    fn apply_env(&mut self, env: &HashMap<String, String>) -> Result<(), ConfigError> {
        if let Some(v) = env.get("WF_APP_SERVER").filter(|v| !v.is_empty()) {
            self.app_server = v.clone();
        }
        if let Some(v) = env.get("WF_IM_HOST").filter(|v| !v.is_empty()) {
            self.im_host = v.clone();
        }
        if let Some(v) = env.get("WF_IM_PORT").filter(|v| !v.is_empty()) {
            self.im_port = v
                .parse::<u16>()
                .map_err(|_| ConfigError::InvalidEnvNumber { key: "WF_IM_PORT" })?;
        }
        if let Some(v) = env.get("WF_PLATFORM").filter(|v| !v.is_empty()) {
            self.platform = v
                .parse::<u8>()
                .map_err(|_| ConfigError::InvalidEnvNumber { key: "WF_PLATFORM" })?;
        }
        if let Some(v) = env.get("WF_CLIENT_ID_PREFIX").filter(|v| !v.is_empty()) {
            self.client_id_prefix = v.clone();
        }
        Ok(())
    }

    /// 启动自检：拒绝官方演示环境，并校验端口/平台。
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.im_host.trim().is_empty() {
            return Err(ConfigError::EmptyHost);
        }
        if is_demo_host(&self.im_host) || is_demo_host(&self.app_server) {
            return Err(ConfigError::DemoEnvironment {
                host: self.im_host.clone(),
            });
        }
        if self.im_port == 0 {
            return Err(ConfigError::ZeroPort);
        }
        if self.platform != PLATFORM_WINDOWS && self.platform != PLATFORM_LINUX {
            return Err(ConfigError::InvalidPlatform(self.platform));
        }
        Ok(())
    }
}

/// 配置文件路径：dirs::config_dir()/wf-tauri-chat/config.json
pub fn config_file_path() -> Option<PathBuf> {
    dirs::config_dir().map(|d| d.join(CONFIG_DIR_NAME).join(CONFIG_FILE_NAME))
}

/// 官方演示环境判定（*.wildfirechat.cn 或裸 wildfirechat.cn）
///
/// WF-CUSTOM: 手写提取 host（不引入 url crate），防 URL/带端口形态绕过自检 [F2]
/// 步骤：trim + 小写 -> 去掉 `://` 前缀 -> 截断到首个 `:` `/` `?` `#` 之前 -> 后缀/相等判定。
fn is_demo_host(value: &str) -> bool {
    let lowered = value.trim().to_ascii_lowercase();
    let after_scheme = match lowered.find("://") {
        Some(i) => &lowered[i + 3..],
        None => lowered.as_str(),
    };
    let host = after_scheme
        .split(|c: char| c == ':' || c == '/' || c == '?' || c == '#')
        .next()
        .unwrap_or("");
    host.ends_with(DEMO_HOST_SUFFIX) || host == DEMO_HOST
}

/// 配置文件权限自检：存在组/其他用户位即拒绝（要求 0600）。
#[cfg(unix)]
fn check_file_mode(path: &Path) -> Result<(), ConfigError> {
    use std::os::unix::fs::PermissionsExt;
    let meta = std::fs::metadata(path).map_err(|_| ConfigError::ReadFile {
        path: path.to_path_buf(),
    })?;
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(ConfigError::InsecureMode {
            path: path.to_path_buf(),
            mode,
        });
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_file_mode(_path: &Path) -> Result<(), ConfigError> {
    Ok(())
}
