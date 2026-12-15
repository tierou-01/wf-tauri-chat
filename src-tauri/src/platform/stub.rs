// WF-CUSTOM: 桌面集成 stub（记录调用、返回 Ok；供单测与非桌面构建） [2026-12]
// 边界：不触达真实桌面环境；只记录调用序列，便于断言托盘/通知/自启/诊断代码路径。
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::platform::{DesktopIntegration, PlatformError};

/// stub 调用记录（断言用）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StubCall {
    SetupTray {
        unread: u32,
    },
    Notify {
        title: String,
        body: String,
        silent: bool,
    },
    SetAutostart {
        enable: bool,
    },
    CacheDir,
    ExportDiagnostics {
        into: PathBuf,
    },
}

/// stub 平台实现（记录调用、返回 Ok）。
pub struct StubPlatform {
    calls: Mutex<Vec<StubCall>>,
    cache_dir: PathBuf,
    autostart: Mutex<bool>,
}

impl StubPlatform {
    /// 构造（给定缓存目录）。
    pub fn new(cache_dir: PathBuf) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            cache_dir,
            autostart: Mutex::new(false),
        }
    }

    /// 已记录的调用序列。
    pub fn calls(&self) -> Vec<StubCall> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 记录托盘调用（不经 AppHandle，供单测直接调用）。
    pub fn record_tray(&self, unread: u32) {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(StubCall::SetupTray { unread });
    }

    /// 记录通知调用（不经 AppHandle，供单测直接调用）。
    pub fn record_notify(&self, title: &str, body: &str, silent: bool) {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(StubCall::Notify {
                title: title.to_string(),
                body: body.to_string(),
                silent,
            });
    }

    /// 当前自启状态（stub 内存态）。
    pub fn autostart_enabled(&self) -> bool {
        *self
            .autostart
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl DesktopIntegration for StubPlatform {
    fn setup_tray(&self, _app: &tauri::AppHandle, unread: u32) -> Result<(), PlatformError> {
        self.record_tray(unread);
        Ok(())
    }

    fn notify(
        &self,
        _app: &tauri::AppHandle,
        title: &str,
        body: &str,
        silent: bool,
    ) -> Result<(), PlatformError> {
        self.record_notify(title, body, silent);
        Ok(())
    }

    fn set_autostart(&self, enable: bool) -> Result<(), PlatformError> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(StubCall::SetAutostart { enable });
        *self
            .autostart
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = enable;
        Ok(())
    }

    fn cache_dir(&self) -> PathBuf {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(StubCall::CacheDir);
        self.cache_dir.clone()
    }

    fn export_diagnostics(&self, into: &Path) -> Result<PathBuf, PlatformError> {
        self.calls
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(StubCall::ExportDiagnostics {
                into: into.to_path_buf(),
            });
        Ok(into.join("wf-diagnostics-stub.json"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// stub 记录调用并返回 Ok：托盘/通知/自启幂等/缓存目录/诊断导出。
    #[test]
    fn stub_records_calls_and_returns_ok() {
        let platform = StubPlatform::new(PathBuf::from("/tmp/wf-stub-cache"));
        assert!(platform.set_autostart(true).is_ok());
        assert!(platform.autostart_enabled(), "自启开启后状态应为 true");
        assert!(platform.set_autostart(false).is_ok());
        assert!(!platform.autostart_enabled(), "自启关闭后状态应为 false");
        assert_eq!(
            platform.cache_dir(),
            PathBuf::from("/tmp/wf-stub-cache"),
            "cache_dir 应返回构造目录"
        );
        let exported = platform
            .export_diagnostics(Path::new("/tmp/wf-stub-diag"))
            .expect("export_diagnostics");
        assert_eq!(
            exported,
            PathBuf::from("/tmp/wf-stub-diag/wf-diagnostics-stub.json")
        );
        platform.record_tray(7);
        platform.record_notify("野火IM", "hello", true);
        let calls = platform.calls();
        assert!(calls.contains(&StubCall::SetupTray { unread: 7 }));
        assert!(calls.contains(&StubCall::Notify {
            title: "野火IM".to_string(),
            body: "hello".to_string(),
            silent: true,
        }));
        assert!(calls.contains(&StubCall::SetAutostart { enable: true }));
        assert!(calls.contains(&StubCall::SetAutostart { enable: false }));
        assert!(calls.contains(&StubCall::CacheDir));
        assert!(
            calls
                .iter()
                .any(|call| matches!(call, StubCall::ExportDiagnostics { .. }))
        );
    }

    /// stub 自启开关幂等：重复 enable/disable 不报错、状态稳定。
    #[test]
    fn stub_autostart_idempotent() {
        let platform = StubPlatform::new(PathBuf::from("/tmp/wf-stub-cache"));
        assert!(platform.set_autostart(true).is_ok());
        assert!(platform.set_autostart(true).is_ok());
        assert!(platform.autostart_enabled());
        assert!(platform.set_autostart(false).is_ok());
        assert!(platform.set_autostart(false).is_ok());
        assert!(!platform.autostart_enabled());
    }
}
