// WF-CUSTOM: 野火IM 桌面集成平台抽象（托盘/通知/自启/缓存目录/诊断导出） [2026-12]
// 边界（DP4/§2）：只做桌面能力，不含消息语义/DB 访问；平台差异收敛到本模块，对外一个 trait。
// stub 供单测（记录调用、返回 Ok），linux 实装，windows 本批仅编译通过（cfg(windows) 本机不可验）。
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
pub mod linux;
pub mod stub;
#[cfg(target_os = "windows")]
pub mod windows;

/// 平台错误（类别化文案，不含路径/内容明文）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlatformError {
    /// 平台不支持该能力
    Unsupported(String),
    /// IO 失败（文案只含类别，不含路径）
    Io(String),
    /// 托盘创建/更新失败
    Tray(String),
    /// 系统通知发送失败
    Notify(String),
    /// 开机自启注册/移除失败
    Autostart(String),
    /// 诊断导出失败
    Diagnostics(String),
}

impl std::fmt::Display for PlatformError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PlatformError::Unsupported(reason) => write!(formatter, "unsupported: {reason}"),
            PlatformError::Io(reason) => write!(formatter, "io: {reason}"),
            PlatformError::Tray(reason) => write!(formatter, "tray: {reason}"),
            PlatformError::Notify(reason) => write!(formatter, "notify: {reason}"),
            PlatformError::Autostart(reason) => write!(formatter, "autostart: {reason}"),
            PlatformError::Diagnostics(reason) => write!(formatter, "diagnostics: {reason}"),
        }
    }
}

impl std::error::Error for PlatformError {}

/// WF-CUSTOM: T24 文件缓存骨架——媒体缓存目录约定（V1 只做目录/路径管理，下载逻辑 M4） [2026-12]
/// 目录布局：`<cache_dir>/avatars`（头像）、`<cache_dir>/media`（图片/语音/视频）、
/// `<cache_dir>/tmp`（下载中间文件，可清理）。返回 media 目录（未来下载落点）。
pub fn media_cache_dir(base: &Path) -> PathBuf {
    base.join("media")
}

/// WF-CUSTOM: T24 缓存目录落位——创建 avatars/media/tmp 三个约定子目录（幂等） [2026-12]
pub fn ensure_cache_layout(base: &Path) -> Result<(), PlatformError> {
    for name in ["avatars", "media", "tmp"] {
        let dir = base.join(name);
        std::fs::create_dir_all(&dir)
            .map_err(|err| PlatformError::Io(format!("缓存目录创建失败: {err}")))?;
    }
    Ok(())
}

/// 桌面集成 trait（§3 冻结签名；trait 对象注入，stub 供单测）。
pub trait DesktopIntegration: Send + Sync {
    /// 创建托盘：未读数角标 + 菜单（打开主窗/退出）。
    fn setup_tray(&self, app: &tauri::AppHandle, unread: u32) -> Result<(), PlatformError>;
    /// 发送系统通知（silent=true 时不发声/不弹横幅，平台尽力而为）。
    fn notify(
        &self,
        app: &tauri::AppHandle,
        title: &str,
        body: &str,
        silent: bool,
    ) -> Result<(), PlatformError>;
    /// 开机自启开关（幂等）。
    fn set_autostart(&self, enable: bool) -> Result<(), PlatformError>;
    /// 缓存目录（头像/未来媒体；V1 只做目录规范）。
    fn cache_dir(&self) -> PathBuf;
    /// 诊断导出（脱敏 JSON；返回导出文件路径）。
    fn export_diagnostics(&self, into: &Path) -> Result<PathBuf, PlatformError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T24 缓存骨架：目录落位幂等 + media 路径约定。
    #[test]
    fn cache_layout_creates_media_dirs() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let base = tmp.path().join("cache");
        ensure_cache_layout(&base).expect("首次创建");
        assert!(base.join("avatars").is_dir(), "avatars 目录应存在");
        assert!(base.join("media").is_dir(), "media 目录应存在");
        assert!(base.join("tmp").is_dir(), "tmp 目录应存在");
        assert_eq!(media_cache_dir(&base), base.join("media"));
        ensure_cache_layout(&base).expect("幂等重复创建");
    }
}
