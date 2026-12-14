// WF-CUSTOM: Linux 桌面集成实装（托盘 tray-icon/libayatana-appindicator、通知 libnotify、
// 自启 .desktop、缓存目录、诊断导出） [2026-12]
// 边界：只做桌面能力；失败一律返回 PlatformError（调用方记日志继续运行，绝不 panic）。
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use tauri::menu::{Menu, MenuItem};
use tauri::Manager;
use tauri::tray::TrayIconBuilder;
use tauri_plugin_autostart::ManagerExt;
use tauri_plugin_notification::NotificationExt;

use crate::platform::{DesktopIntegration, PlatformError};

/// Linux 桌面集成（托盘/通知/自启/缓存/诊断）。
pub struct LinuxPlatform {
    cache_dir: PathBuf,
    /// setup_tray 时捕获 AppHandle（autostart 管理器需要 Manager 句柄）。
    app: Mutex<Option<tauri::AppHandle>>,
}

impl LinuxPlatform {
    /// 构造（缓存目录：XDG cache/wf-tauri-chat）。
    pub fn new() -> Self {
        let cache_dir = dirs::cache_dir()
            .unwrap_or_else(|| PathBuf::from("."))
            .join("wf-tauri-chat");
        Self {
            cache_dir,
            app: Mutex::new(None),
        }
    }
}

impl Default for LinuxPlatform {
    fn default() -> Self {
        Self::new()
    }
}

impl DesktopIntegration for LinuxPlatform {
    fn setup_tray(&self, app: &tauri::AppHandle, unread: u32) -> Result<(), PlatformError> {
        // WF-CUSTOM: 捕获 AppHandle 供 set_autostart 使用（trait 签名无 app 参数） [2026-12]
        {
            let mut guard = self
                .app
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *guard = Some(app.clone());
        }
        let show = MenuItem::with_id(app, "show", "打开主窗", true, None::<&str>)
            .map_err(|err| PlatformError::Tray(err.to_string()))?;
        let quit = MenuItem::with_id(app, "quit", "退出", true, None::<&str>)
            .map_err(|err| PlatformError::Tray(err.to_string()))?;
        let menu = Menu::with_items(app, &[&show, &quit])
            .map_err(|err| PlatformError::Tray(err.to_string()))?;
        let mut builder = TrayIconBuilder::new()
            .menu(&menu)
            .tooltip(format!("野火IM 未读 {unread}"))
            .title(format!("{unread}"))
            .show_menu_on_left_click(false)
            .on_menu_event(|app, event| match event.id.as_ref() {
                "show" => {
                    if let Some(window) = app.get_webview_window("main") {
                        let _ = window.show();
                        let _ = window.set_focus();
                    }
                }
                "quit" => app.exit(0),
                _ => {}
            });
        if let Some(icon) = app.default_window_icon().cloned() {
            builder = builder.icon(icon);
        }
        builder
            .build(app)
            .map_err(|err| PlatformError::Tray(err.to_string()))?;
        Ok(())
    }

    fn notify(
        &self,
        app: &tauri::AppHandle,
        title: &str,
        body: &str,
        silent: bool,
    ) -> Result<(), PlatformError> {
        let mut builder = app.notification().builder().title(title).body(body);
        if silent {
            builder = builder.silent();
        }
        builder
            .show()
            .map_err(|err| PlatformError::Notify(err.to_string()))
    }

    fn set_autostart(&self, enable: bool) -> Result<(), PlatformError> {
        let app = {
            let guard = self
                .app
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.clone()
        };
        let Some(app) = app else {
            return Err(PlatformError::Autostart("平台未初始化".to_string()));
        };
        let manager = app.autolaunch();
        if enable {
            manager
                .enable()
                .map_err(|err| PlatformError::Autostart(err.to_string()))
        } else {
            manager
                .disable()
                .map_err(|err| PlatformError::Autostart(err.to_string()))
        }
    }

    fn cache_dir(&self) -> PathBuf {
        self.cache_dir.clone()
    }

    fn export_diagnostics(&self, into: &Path) -> Result<PathBuf, PlatformError> {
        std::fs::create_dir_all(into)
            .map_err(|err| PlatformError::Diagnostics(err.to_string()))?;
        let path = into.join(format!("wf-diagnostics-{}.json", now_ms()));
        // WF-CUSTOM: 脱敏——只写版本/平台/缓存目录，不含 token/secret/内容明文 [2026-12]
        let payload = serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "platform": "linux",
            "cache_dir": self.cache_dir.to_string_lossy(),
        });
        let text = serde_json::to_string_pretty(&payload)
            .map_err(|err| PlatformError::Diagnostics(err.to_string()))?;
        std::fs::write(&path, text)
            .map_err(|err| PlatformError::Diagnostics(err.to_string()))?;
        Ok(path)
    }
}

/// 当前毫秒（诊断文件名用）。
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T24 platform::export_diagnostics 实装：基础快照落盘（版本/平台/缓存目录），无敏感词。
    #[test]
    fn export_diagnostics_writes_base_snapshot() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let platform = LinuxPlatform::new();
        let path = platform
            .export_diagnostics(tmp.path())
            .expect("export_diagnostics");
        assert!(path.exists(), "诊断基础快照应落盘");
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(text.contains("version"), "快照应含版本");
        assert!(text.contains("platform"), "快照应含平台");
        assert!(text.contains("cache_dir"), "快照应含缓存目录");
        let lower = text.to_lowercase();
        for banned in ["token", "password", "secret", "credential"] {
            assert!(!lower.contains(banned), "快照不得含敏感词 {banned}");
        }
    }
}
