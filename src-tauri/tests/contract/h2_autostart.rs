// WF-CUSTOM: Batch H-part2 T24 自启开关幂等（H 门禁④） [2026-12]
// 机制：tauri-plugin-autostart 底层即 auto-launch 0.6（XDG Autostart 模式），本用例直接驱动
// 同一机制，避免依赖 AppHandle。隔离：临时 HOME + XDG_CONFIG_HOME（auto-launch 0.6 的
// get_xdg_autostart_dir 走 dirs::home_dir()，故 HOME 必须一并隔离；XDG_CONFIG_HOME 也置临时值，
// 确保不触碰真实自启目录）。本文件为独立测试进程，环境变量改动不影响其他用例。
use std::path::PathBuf;

/// 开→关→开状态一致；重复 enable/disable 幂等；.desktop 生成/删除；真实自启目录零写入。
#[test]
fn autostart_toggle_idempotent_under_temp_xdg() {
    // 先记录真实自启目录状态（改 HOME 前），用于断言零写入。
    let real_desktop = dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".config")
        .join("autostart")
        .join("wf-tauri-chat.desktop");
    let real_existed = real_desktop.exists();

    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path().join("home");
    let xdg = tmp.path().join("xdg");
    std::fs::create_dir_all(&home).expect("home");
    std::fs::create_dir_all(&xdg).expect("xdg");
    // SAFETY: 本测试二进制只含一个用例（单线程），改环境变量不会与其他线程竞态。
    unsafe {
        std::env::set_var("HOME", &home);
        std::env::set_var("XDG_CONFIG_HOME", &xdg);
    }

    let launch = auto_launch::AutoLaunch::new(
        "wf-tauri-chat",
        "/tmp/wf-tauri-chat",
        auto_launch::LinuxLaunchMode::XdgAutostart,
        &[] as &[&str],
    );
    let desktop = home
        .join(".config")
        .join("autostart")
        .join("wf-tauri-chat.desktop");

    // 开：.desktop 生成
    launch.enable().expect("enable");
    assert!(desktop.exists(), "enable 后 .desktop 应生成");
    assert!(launch.is_enabled().expect("is_enabled"));
    // 重复开：幂等
    launch.enable().expect("enable again");
    assert!(desktop.exists(), "重复 enable 应幂等");
    // 关：.desktop 删除
    launch.disable().expect("disable");
    assert!(!desktop.exists(), "disable 后 .desktop 应删除");
    assert!(!launch.is_enabled().expect("is_enabled"));
    // 重复关：幂等
    launch.disable().expect("disable again");
    assert!(!desktop.exists(), "重复 disable 应幂等");
    // 再开：状态一致（开→关→开）
    launch.enable().expect("enable third");
    assert!(desktop.exists(), "开→关→开后 .desktop 应重新生成");
    assert!(launch.is_enabled().expect("is_enabled"));

    // 真实自启目录零写入（临时 HOME 隔离）。
    if !real_existed {
        assert!(
            !real_desktop.exists(),
            "不得写真实自启目录: {}",
            real_desktop.display()
        );
    }
    // XDG_CONFIG_HOME 下不应有残留（auto-launch 走 HOME/.config/autostart）。
    assert!(
        !xdg.join("autostart").exists(),
        "XDG_CONFIG_HOME 下不应有残留"
    );
}
