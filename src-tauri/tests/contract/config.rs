// WF-CUSTOM: config 三级优先级与官方演示环境自检契约用例 [M1-A1]
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use tempfile::tempdir;
use wf_tauri_chat_lib::config::{AES_KEY_LEN_128, AES_KEY_LEN_256, Config, ConfigError};

fn write_config(dir: &Path, body: &str, mode: u32) -> PathBuf {
    let path = dir.join("config.json");
    fs::write(&path, body).expect("写配置文件");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("chmod");
    }
    let _ = mode;
    path
}

fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

/// 无文件无环境变量 -> 内置默认值
#[test]
fn defaults_when_no_file_or_env() {
    let cfg = Config::load_from(None, &HashMap::new()).expect("默认配置应通过自检");
    assert_eq!(cfg, Config::default());
    assert_eq!(cfg.im_port, 1883);
    assert!(cfg.platform == 3 || cfg.platform == 7);
}

/// 文件不存在 -> 回落内置默认值
#[test]
fn missing_file_falls_back_to_defaults() {
    let dir = tempdir().expect("tempdir");
    let missing = dir.path().join("nope.json");
    let cfg = Config::load_from(Some(&missing), &HashMap::new()).expect("缺文件应回落默认");
    assert_eq!(cfg, Config::default());
}

/// 0600 配置文件覆盖内置默认值
#[test]
fn file_overrides_default() {
    let dir = tempdir().expect("tempdir");
    let path = write_config(
        dir.path(),
        r#"{"appServer":"http://127.0.0.1:8899","imHost":"im.example.com","imPort":1884,"platform":3,"clientIdPrefix":"wft"}"#,
        0o600,
    );
    let cfg = Config::load_from(Some(&path), &HashMap::new()).expect("0600 配置应通过");
    assert_eq!(cfg.app_server, "http://127.0.0.1:8899");
    assert_eq!(cfg.im_host, "im.example.com");
    assert_eq!(cfg.im_port, 1884);
    assert_eq!(cfg.platform, 3);
    assert_eq!(cfg.client_id_prefix, "wft");
}

/// WF_* 环境变量覆盖配置文件
#[test]
fn env_overrides_file() {
    let dir = tempdir().expect("tempdir");
    let path = write_config(
        dir.path(),
        r#"{"imHost":"im.file.example","imPort":1884,"platform":3}"#,
        0o600,
    );
    let cfg = Config::load_from(
        Some(&path),
        &env(&[
            ("WF_IM_HOST", "im.env.example"),
            ("WF_IM_PORT", "1885"),
            ("WF_PLATFORM", "7"),
            ("WF_CLIENT_ID_PREFIX", "envpfx"),
        ]),
    )
    .expect("环境变量应覆盖文件");
    assert_eq!(cfg.im_host, "im.env.example");
    assert_eq!(cfg.im_port, 1885);
    assert_eq!(cfg.platform, 7);
    assert_eq!(cfg.client_id_prefix, "envpfx");
}

/// 配置文件权限非 0600（组/其他用户可读）-> 拒绝
#[test]
fn insecure_file_mode_rejected() {
    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"imHost":"im.example.com"}"#, 0o644);
    let err = Config::load_from(Some(&path), &HashMap::new()).expect_err("0644 应被拒绝");
    assert!(matches!(err, ConfigError::InsecureMode { .. }));
}

/// 官方演示环境（*.wildfirechat.cn）来自文件 -> 拒绝
#[test]
fn demo_host_rejected_from_file() {
    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"imHost":"im.wildfirechat.cn"}"#, 0o600);
    let err = Config::load_from(Some(&path), &HashMap::new()).expect_err("演示环境应被拒绝");
    assert!(matches!(err, ConfigError::DemoEnvironment { .. }));
}

/// 官方演示环境来自环境变量 -> 拒绝
#[test]
fn demo_host_rejected_from_env() {
    let err = Config::load_from(None, &env(&[("WF_IM_HOST", "demo.wildfirechat.cn")]))
        .expect_err("演示环境应被拒绝");
    assert!(matches!(err, ConfigError::DemoEnvironment { .. }));
}

/// F2：URL/带端口形态的演示环境均判 demo（手写 host 提取，不引入 url crate）
#[test]
fn demo_host_url_forms_rejected() {
    for host in [
        "http://demo.wildfirechat.cn",
        "http://demo.wildfirechat.cn:8888",
        "demo.wildfirechat.cn:1883",
        "https://x.wildfirechat.cn/a/b",
    ] {
        let err = Config::load_from(None, &env(&[("WF_IM_HOST", host)]))
            .expect_err("URL 形态演示环境应被拒绝");
        assert!(
            matches!(err, ConfigError::DemoEnvironment { .. }),
            "{host} 应判 demo"
        );
    }
}

/// F2：非演示 host（含 URL/端口形态）不误判；空串走 EmptyHost 而非 DemoEnvironment
#[test]
fn non_demo_host_not_rejected() {
    for host in ["im.wf-im.local", "http://im.wf-im.local:8888"] {
        let cfg =
            Config::load_from(None, &env(&[("WF_IM_HOST", host)])).expect("非演示 host 应通过");
        assert_eq!(cfg.im_host, host);
    }

    // 空串：is_demo_host 不误判，validate 走 EmptyHost
    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"imHost":""}"#, 0o600);
    let err = Config::load_from(Some(&path), &HashMap::new()).expect_err("空 host 应被拒绝");
    assert!(matches!(err, ConfigError::EmptyHost));
}

/// 非法端口/平台 -> 拒绝
#[test]
fn invalid_env_number_rejected() {
    let err =
        Config::load_from(None, &env(&[("WF_IM_PORT", "abc")])).expect_err("非法端口应被拒绝");
    assert!(matches!(
        err,
        ConfigError::InvalidEnvNumber { key: "WF_IM_PORT" }
    ));

    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"platform":5}"#, 0o600);
    let err = Config::load_from(Some(&path), &HashMap::new()).expect_err("非法平台应被拒绝");
    assert!(matches!(err, ConfigError::InvalidPlatform(5)));
}

/// WF-CUSTOM: T30 AES key 长度开关——默认 16（AES-128），env/config 只接受 16/32 [T30]
#[test]
fn aes_key_len_default_is_16() {
    let cfg = Config::load_from(None, &HashMap::new()).expect("默认配置应通过自检");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);
    assert_eq!(cfg.aes_key_len, 16);
}

/// WF-CUSTOM: T30 WF_AES_KEY_LEN=32 覆盖默认；非法值 fail-fast（InvalidEnvNumber） [T30]
#[test]
fn aes_key_len_env_switch_and_fail_fast() {
    let cfg = Config::load_from(None, &env(&[("WF_AES_KEY_LEN", "32")]))
        .expect("WF_AES_KEY_LEN=32 应通过");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_256);

    // WF-CUSTOM: DEF-I-I02 字符串白名单——+16/016 等 u8 parse 宽容字面也必须拒绝 [2026-12]
    for bad in ["24", "0", "128", "abc", "-1", "+16", "016", " 16", "16 "] {
        let err = Config::load_from(None, &env(&[("WF_AES_KEY_LEN", bad)]))
            .expect_err("非法 WF_AES_KEY_LEN 应被拒绝");
        assert!(
            matches!(
                err,
                ConfigError::InvalidEnvNumber {
                    key: "WF_AES_KEY_LEN"
                }
            ),
            "{bad} 应走 InvalidEnvNumber(WF_AES_KEY_LEN)"
        );
    }
}

/// WF-CUSTOM: T30 config.json 字段 aesKeyLen 只接受 16/32；env 优先级高于文件 [T30]
#[test]
fn aes_key_len_file_and_env_precedence() {
    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"aesKeyLen":32}"#, 0o600);
    let cfg = Config::load_from(Some(&path), &HashMap::new()).expect("aesKeyLen=32 应通过");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_256);

    let cfg = Config::load_from(Some(&path), &env(&[("WF_AES_KEY_LEN", "16")]))
        .expect("env 覆盖文件应通过");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);

    let bad = write_config(dir.path(), r#"{"aesKeyLen":24}"#, 0o600);
    let err = Config::load_from(Some(&bad), &HashMap::new()).expect_err("aesKeyLen=24 应被拒绝");
    assert!(matches!(
        err,
        ConfigError::InvalidEnvNumber { key: "aesKeyLen" }
    ));

    // WF-CUSTOM: DEF-I-I03 文件值以 i64 承接——负数/256+ 越界统一 InvalidEnvNumber{aesKeyLen}，
    // 字符串类型错误仍走 ParseFile [2026-12]
    for body in [
        r#"{"aesKeyLen":-1}"#,
        r#"{"aesKeyLen":256}"#,
        r#"{"aesKeyLen":9999}"#,
    ] {
        let path = write_config(dir.path(), body, 0o600);
        let err =
            Config::load_from(Some(&path), &HashMap::new()).expect_err(&format!("{body} 应被拒绝"));
        assert!(
            matches!(err, ConfigError::InvalidEnvNumber { key: "aesKeyLen" }),
            "{body} 应走 InvalidEnvNumber(aesKeyLen)，实际 {err:?}"
        );
    }
    let path = write_config(dir.path(), r#"{"aesKeyLen":"32"}"#, 0o600);
    let err = Config::load_from(Some(&path), &HashMap::new()).expect_err("字符串应 ParseFile");
    assert!(matches!(err, ConfigError::ParseFile { .. }));
}
