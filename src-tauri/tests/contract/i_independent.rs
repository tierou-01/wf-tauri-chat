// WF-CUSTOM: Batch I tester 独立验证补充用例（6 方向：keyLen 配置矩阵 / 全局 KEY_LEN 隔离面 /
// AES-256 向量边界 / mock 回环 ROFL+CONNACK / T29 回归面 / 子进程编排健壮性） [T30][2026-12]
// 约束：进程内为主、禁网络；key_len 是进程级全局态——本文件所有触碰/依赖它的用例
//       持同一把锁串行，结束一律复位 16；mock 回环沿用 coder 的子进程隔离模式
//       （父进程只编排），并补正/负/零匹配三向控制验证编排健壮性。
#[path = "../common/mod.rs"]
#[allow(dead_code)] // 本文件只用 common 的 broker/connect 助手，synthetic_token 等留给他文件
mod common;

use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tempfile::tempdir;
use tokio::process::Command as TokCommand;
use tokio::time::timeout;

use common::{BrokerConfig, MockBroker, test_connect_opts};
use wf_tauri_chat_lib::config::{AES_KEY_LEN_128, AES_KEY_LEN_256, Config, ConfigError};
use wf_tauri_chat_lib::crypto::token::ImToken;
use wf_tauri_chat_lib::crypto::{CryptoError, aes};
use wf_tauri_chat_lib::im::auth::{LoginResult, build_connect_password_at};
use wf_tauri_chat_lib::im::push::{PushDispatcher, PushEvent};
use wf_tauri_chat_lib::im::session::ImSession;
use wf_tauri_chat_lib::im::state::ConnState;
use wf_tauri_chat_lib::ipc::dto::MsgReceivedDto;
use wf_tauri_chat_lib::mqtt::client::MqttClient;
use wf_tauri_chat_lib::mqtt::packet::Packet;
use wf_tauri_chat_lib::pb::msgs::{ConnectAckPayload, Conversation, Message, MessageContent};

/// key_len 全局态串行锁（同 aes256_golden.rs 的做法）
static KEY_LEN_LOCK: Mutex<()> = Mutex::new(());

fn envmap(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn write_config(dir: &Path, body: &str) -> std::path::PathBuf {
    let path = dir.join("config.json");
    fs::write(&path, body).expect("写 config.json");
    fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod 600");
    path
}

fn synth_token(str_token: &str, secret: &str) -> ImToken {
    ImToken {
        str_token: str_token.to_string(),
        secret: secret.to_string(),
        db_secret: String::new(),
    }
}

fn synth_login(secret: &str) -> LoginResult {
    LoginResult {
        user_id: "SYNTH-user".to_string(),
        token: "***".to_string(),
        user_name: "SYNTH-name".to_string(),
        portrait: String::new(),
        register: false,
        im_token: synth_token("SYNTH-strToken", secret),
    }
}

// ---------------------------------------------------------------------------
// 方向 1：keyLen 配置矩阵（WF_AES_KEY_LEN / aesKeyLen / 两入口失败路径）
// ---------------------------------------------------------------------------

/// WF_AES_KEY_LEN=16/32/缺省/空串 → 解析口径；0/15/64/24/128/abc/-1/带空白/前导零/加号 → fail-fast
/// （DEF-I-I02：字符串白名单只认 "16"/"32"，不再走 u8 parse 宽容口径）
#[test]
fn i1_env_key_len_matrix() {
    // 合法与缺省口径：DEF-I-I02 改字符串白名单，只认 "16"/"32" 两个字面
    for (raw, expect) in [("16", AES_KEY_LEN_128), ("32", AES_KEY_LEN_256)] {
        let cfg = Config::load_from(None, &envmap(&[("WF_AES_KEY_LEN", raw)]))
            .unwrap_or_else(|e| panic!("WF_AES_KEY_LEN={raw} 应通过: {e:?}"));
        assert_eq!(cfg.aes_key_len, expect, "WF_AES_KEY_LEN={raw}");
    }
    // 缺省 → 默认 16；空串 → filter 忽略 → 默认 16
    let cfg = Config::load_from(None, &HashMap::new()).expect("缺省应通过");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);
    let cfg = Config::load_from(None, &envmap(&[("WF_AES_KEY_LEN", "")])).expect("空串应被忽略");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);

    // 非法值 fail-fast：错误形状固定为 InvalidEnvNumber{WF_AES_KEY_LEN}
    // DEF-I-I02：+16/016 等 u8 parse 宽容字面也必须拒绝（字符串白名单）
    for bad in [
        "0", "15", "64", "24", "128", "abc", "-1", " 16", "16 ", "16.0", "016", "+16",
    ] {
        let err = Config::load_from(None, &envmap(&[("WF_AES_KEY_LEN", bad)]))
            .expect_err(&format!("WF_AES_KEY_LEN={bad} 应被拒绝"));
        assert!(
            matches!(
                err,
                ConfigError::InvalidEnvNumber {
                    key: "WF_AES_KEY_LEN"
                }
            ),
            "{bad} 应走 InvalidEnvNumber(WF_AES_KEY_LEN)，实际 {err:?}"
        );
    }
}

/// config.json aesKeyLen 与 WF_AES_KEY_LEN 等价性；文件非法值/类型错误；env > file 优先级
#[test]
fn i1_file_key_equivalence_and_invalid() {
    let dir = tempdir().expect("tempdir");

    // 等价性：文件 16/32 与 env 16/32、缺省三方同结果
    for (body, raw, expect) in [
        (r#"{"aesKeyLen":16}"#, None, AES_KEY_LEN_128),
        (r#"{"aesKeyLen":32}"#, None, AES_KEY_LEN_256),
        (r#"{}"#, Some("32"), AES_KEY_LEN_256),
    ] {
        let path = write_config(dir.path(), body);
        let env = match raw {
            Some(v) => envmap(&[("WF_AES_KEY_LEN", v)]),
            None => HashMap::new(),
        };
        let cfg = Config::load_from(Some(&path), &env)
            .unwrap_or_else(|e| panic!("body={body} env={raw:?} 应通过: {e:?}"));
        assert_eq!(cfg.aes_key_len, expect, "body={body} env={raw:?}");
    }

    // 文件非法数值：DEF-I-I03 以 i64 承接后自校验，0/15/64/255 与越界值
    // （负数 -1、256、9999）统一走 InvalidEnvNumber{aesKeyLen}，不再误报 ParseFile
    for bad in ["0", "15", "64", "255", "-1", "256", "9999"] {
        let path = write_config(dir.path(), &format!(r#"{{"aesKeyLen":{bad}}}"#));
        let err = Config::load_from(Some(&path), &HashMap::new())
            .expect_err(&format!("aesKeyLen={bad} 应被拒绝"));
        assert!(
            matches!(err, ConfigError::InvalidEnvNumber { key: "aesKeyLen" }),
            "aesKeyLen={bad} 应走 InvalidEnvNumber(aesKeyLen)，实际 {err:?}"
        );
    }

    // 文件类型错误：字符串/浮点 → ParseFile（serde 反序列化失败，属类型错误而非越界）
    for body in [r#"{"aesKeyLen":"32"}"#, r#"{"aesKeyLen":16.5}"#] {
        let path = write_config(dir.path(), body);
        let err = Config::load_from(Some(&path), &HashMap::new())
            .expect_err(&format!("body={body} 应 ParseFile"));
        assert!(
            matches!(err, ConfigError::ParseFile { .. }),
            "body={body} 应走 ParseFile，实际 {err:?}"
        );
    }

    // 优先级双向：env 覆盖文件
    let p32 = write_config(dir.path(), r#"{"aesKeyLen":32}"#);
    let cfg =
        Config::load_from(Some(&p32), &envmap(&[("WF_AES_KEY_LEN", "16")])).expect("env 覆盖");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);
    let p16 = write_config(dir.path(), r#"{"aesKeyLen":16}"#);
    let cfg =
        Config::load_from(Some(&p16), &envmap(&[("WF_AES_KEY_LEN", "32")])).expect("env 覆盖");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_256);
}

/// wf-headless 单次运行结果（env_clear 后仅注入 HOME/PATH/LD_PRELOAD 与显式变量）。
struct HeadlessRun {
    code: i32,
    stdout: String,
    stderr: String,
}

async fn run_headless(extra_envs: &[(&str, &str)], args: &[&str]) -> HeadlessRun {
    let home = tempdir().expect("tempdir");
    let mut cmd = TokCommand::new(env!("CARGO_BIN_EXE_wf-headless"));
    cmd.args(args)
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    // gui feature 下 headless 链接 webkit，需透传 gst 垫片（同 f_independent.rs 做法）
    if let Ok(preload) = std::env::var("LD_PRELOAD") {
        cmd.env("LD_PRELOAD", preload);
    }
    for (key, value) in extra_envs {
        cmd.env(key, value);
    }
    let child = cmd.spawn().expect("wf-headless 应可启动");
    let output = timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .expect("wf-headless 应在 60s 内退出")
        .expect("wait_with_output");
    HeadlessRun {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// 入口一（headless）：非法 WF_AES_KEY_LEN 在读凭据之前 fail-fast → EXIT_USAGE(6)，无凭据泄漏
#[tokio::test]
async fn i1_headless_exit_usage_on_invalid_key_len() {
    for bad in ["abc", "0", "15", "64"] {
        let run = run_headless(&[("WF_AES_KEY_LEN", bad)], &["login"]).await;
        assert_eq!(
            run.code, 6,
            "WF_AES_KEY_LEN={bad} 应 EXIT_USAGE(6)：stdout={} stderr={}",
            run.stdout, run.stderr
        );
        assert!(
            run.stderr.contains("配置错误") && run.stderr.contains("WF_AES_KEY_LEN"),
            "stderr 应含配置错误与键名：{}",
            run.stderr
        );
        // 凭据尚未读取：输出不得出现任何凭据形状（SYNTH- 前缀是本套件凭据标记）
        assert!(
            !run.stdout.contains("SYNTH-") && !run.stderr.contains("SYNTH-"),
            "配置失败路径不得泄漏凭据：{} / {}",
            run.stdout,
            run.stderr
        );
    }
}

/// 入口一（headless）：合法 WF_AES_KEY_LEN=32 越过配置门到达凭据检查（无凭据 → EXIT_AUTH(2)），
/// 证明 32 被放行且 set_key_len 接线在 Config 校验之后生效
#[tokio::test]
async fn i1_headless_valid_32_passes_config_gate() {
    let run = run_headless(&[("WF_AES_KEY_LEN", "32")], &["login"]).await;
    assert_eq!(
        run.code, 2,
        "合法 32 应越过配置门、因无凭据 EXIT_AUTH(2)：stdout={} stderr={}",
        run.stdout, run.stderr
    );
    assert!(
        run.stderr.contains("未提供凭据"),
        "应走到凭据检查：{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains("配置错误"),
        "合法 32 不得报配置错误：{}",
        run.stderr
    );
}

/// 入口二（AppState::new，gui 门控私有构造，无法直接链接）——按其实现语义做等价契约：
/// cfg.aes_key_len ∈ {16,32} 时 set_key_len 必成功且 key_len 生效；越界值（Config 校验后
/// 不可达，防御分支）set_key_len 报 InvalidKeyLen 且不改变当前全局态。
/// 注：AppState::new 对 set_key_len 失败只 eprintln 吞错（GUI 降级语义），headless 则
/// fail-fast——两入口不对称是设计选择，此处固化 set_key_len 本身的可观测行为。
#[test]
fn i1_app_state_wiring_contract() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for len in [AES_KEY_LEN_128, AES_KEY_LEN_256] {
        aes::set_key_len(len).unwrap_or_else(|e| panic!("set_key_len({len}) 应成功: {e}"));
        assert_eq!(aes::key_len(), len, "接线后 key_len 应等于 cfg.aes_key_len");
    }
    // 防御分支：越界输入被拒且全局态保持
    aes::set_key_len(32).expect("预置 32");
    for bad in [0u8, 15, 17, 24, 64, 255] {
        let err = aes::set_key_len(bad).expect_err(&format!("set_key_len({bad}) 应被拒"));
        assert!(
            matches!(err, CryptoError::InvalidKeyLen(v) if v == bad),
            "{bad} 应走 InvalidKeyLen({bad})，实际 {err:?}"
        );
        assert_eq!(aes::key_len(), 32, "被拒后全局态不得变化");
    }
    aes::set_key_len(AES_KEY_LEN_128).expect("复位 16");
}

// ---------------------------------------------------------------------------
// 方向 2：全局 KEY_LEN 隔离面（进程内切换语义 + 子进程编排健壮性三向控制）
// ---------------------------------------------------------------------------

/// set_key_len(32)→(16) 进程内切换语义：切换真实生效、旧密文随即不可解（非粘滞）
#[test]
fn i2_set_key_len_switch_semantics() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let plain = b"switch-semantics-probe";
    let hour = 60_000u32;

    aes::set_key_len(32).expect("set 32");
    assert_eq!(aes::key_len(), 32);
    let c32 = aes::encrypt(plain, "SYNTH-key-32-abcdefghijklmnopqrstu", hour);
    assert_eq!(
        aes::decrypt(&c32, "SYNTH-key-32-abcdefghijklmnopqrstu", hour, true),
        Some(plain.to_vec())
    );

    aes::set_key_len(16).expect("set 16");
    assert_eq!(aes::key_len(), 16);
    // 切回 16 后：旧 32 密文立即不可解（切换非粘滞），新加密走 AES-128
    assert_eq!(
        aes::decrypt(&c32, "SYNTH-key-32-abcdefghijklmnopqrstu", hour, true),
        None,
        "切回 16 后旧 AES-256 密文不得可解"
    );
    let c16 = aes::encrypt(plain, "SYNTH-key-32-abcdefghijklmnopqrstu", hour);
    assert_ne!(hex::encode(&c16), hex::encode(&c32), "切换后密文必须不同");
    assert_eq!(
        aes::decrypt(&c16, "SYNTH-key-32-abcdefghijklmnopqrstu", hour, true),
        Some(plain.to_vec())
    );

    // 再切回 32：旧 32 密文恢复可解（双向切换幂等）
    aes::set_key_len(32).expect("set 32 again");
    assert_eq!(
        aes::decrypt(&c32, "SYNTH-key-32-abcdefghijklmnopqrstu", hour, true),
        Some(plain.to_vec())
    );
    aes::set_key_len(16).expect("复位 16");
}

/// set_key_len 非法值拒绝矩阵：拒绝后全局态保持不变（已在 i1 契约覆盖部分值，此处独立固化）
#[test]
fn i2_set_key_len_rejects_invalid_keeps_state() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    aes::set_key_len(16).expect("预置 16");
    for bad in [0u8, 15, 17, 31, 33, 64, 128, 255] {
        assert!(
            aes::set_key_len(bad).is_err(),
            "set_key_len({bad}) 应被拒绝"
        );
        assert_eq!(aes::key_len(), 16, "被拒后 key_len 保持 16");
    }
}

/// 子进程编排三向控制（复验 coder 在 mock_broker.rs 的隔离模式健壮性）：
/// ① 正控：子用例真实通过 → 父进程观测 success；
/// ② 负控：子用例真实失败 → 父进程必须断言失败（不得误绿）；
/// ③ 零匹配：--exact 拼错/用例被改名 → libtest 跑 0 个用例仍 exit 0 —— 固化该假绿窗口
///    （DEF-I-I01：父编排无法区分「子用例通过」与「子用例零匹配」）。
#[test]
fn i2_child_orchestration_controls() {
    let exe = std::env::current_exe().expect("current_exe");

    // ① 正控：子用例真实通过 → 父进程观测 success，且 stdout 含目标用例名与
    // "1 passed; 0 failed"（I-10/DEF-I-I01：消除 --exact 零匹配假绿）
    let out = Command::new(&exe)
        .args(["--exact", "i2_child_probe", "--ignored", "--test-threads=1"])
        .env("WF_I_CHILD", "1")
        .output()
        .expect("spawn 正控子进程");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "正控：子用例应通过。stdout={stdout}");
    assert!(
        stdout.contains("i2_child_probe") && stdout.contains("1 passed; 0 failed"),
        "正控：父编排必须观测到目标用例真实执行（非零匹配）：stdout={stdout}"
    );

    // ② 负控：子用例 panic → 非零退出，父进程必须观测到失败
    let out = Command::new(&exe)
        .args([
            "--exact",
            "i2_child_failing_probe",
            "--ignored",
            "--test-threads=1",
        ])
        .env("WF_I_CHILD", "1")
        .output()
        .expect("spawn 负控子进程");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        !out.status.success(),
        "负控：子用例失败时父进程必须断言失败（不得误绿）：stdout={stdout}"
    );
    assert!(
        stdout.contains("i2_child_failing_probe") && stdout.contains("1 failed"),
        "负控：父编排必须观测到目标用例真实执行且失败：stdout={stdout}"
    );

    // ③ 零匹配窗口：不存在的 --exact 名 → exit 0 + "running 0 tests"；
    // 父编排断言 stdout 不含 "1 passed; 0 failed"，证明零匹配不会被误判为通过
    let out = Command::new(&exe)
        .args([
            "--exact",
            "i2_no_such_test__definitely_missing__",
            "--test-threads=1",
        ])
        .output()
        .expect("spawn 零匹配子进程");
    assert!(
        out.status.success(),
        "libtest 对零匹配应 exit 0（本断言固化现状）"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("running 0 tests"),
        "零匹配应输出 running 0 tests：{stdout}"
    );
    assert!(
        !stdout.contains("1 passed; 0 failed"),
        "零匹配不得出现 1 passed; 0 failed（父编排据此拒绝假绿）：{stdout}"
    );
}

/// 正控子用例：仅在 WF_I_CHILD=1 时真实执行（子进程内独立触碰全局 key_len）
/// I-10/DEF-I-I01：#[ignore] 子进程专用；无 env 哨兵时 panic 提示须经编排用例运行。
#[ignore]
#[test]
fn i2_child_probe() {
    if std::env::var_os("WF_I_CHILD").is_none() {
        panic!("i2_child_probe 须经编排用例 i2_child_orchestration_controls 运行");
    }
    aes::set_key_len(32).expect("子进程 set 32");
    assert_eq!(aes::key_len(), 32, "子进程内切换应生效");
    aes::set_key_len(16).expect("子进程复位");
}

/// 负控子用例：仅在 WF_I_CHILD=1 时故意 panic（验证父进程能观测子进程失败）
/// I-10/DEF-I-I01：#[ignore] 子进程专用；无 env 哨兵时 panic 提示须经编排用例运行。
#[ignore]
#[test]
fn i2_child_failing_probe() {
    if std::env::var_os("WF_I_CHILD").is_none() {
        panic!("i2_child_failing_probe 须经编排用例 i2_child_orchestration_controls 运行");
    }
    panic!("子进程故意失败：编排负控（正常套件因 #[ignore] 不运行本用例）");
}

// ---------------------------------------------------------------------------
// 方向 3：AES-256 向量边界补充（空载荷 / ±24h / 非 ASCII key 派生 / 互解密必败矩阵）
// ---------------------------------------------------------------------------

/// keyLen=32 空 payload（len==4 hour-only，J1 语义在 AES-256 下成立）；短/空密文必败
#[test]
fn i3_aes256_empty_payload_and_short_cipher() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let hour = 60_000u32;
    for len in [16u8, 32] {
        aes::set_key_len(len).expect("set_key_len");
        // 空明文：密文 16B（4B hour + PKCS7 整块填充），解回 Some(vec![])（J1 空载荷语义）
        let cipher = aes::encrypt(b"", "", hour);
        assert_eq!(cipher.len(), 16, "keyLen={len} 空明文密文应为 16B");
        assert_eq!(
            aes::decrypt(&cipher, "", hour, true),
            Some(Vec::new()),
            "keyLen={len} 空载荷应返回 Some(empty) 而非 None（J1）"
        );
        // 短/空密文：长度非法必败（确定性分支）
        assert_eq!(
            aes::decrypt(&[], "", hour, true),
            None,
            "keyLen={len} 空密文"
        );
        assert_eq!(
            aes::decrypt(&cipher[..1], "", hour, true),
            None,
            "keyLen={len} 1B 密文"
        );
        assert_eq!(
            aes::decrypt(&cipher[..12], "", hour, true),
            None,
            "keyLen={len} 非块对齐密文"
        );
    }
    aes::set_key_len(16).expect("复位 16");
}

/// 跨 hour check_time 容忍边界 ±24h（keyLen=16/32 双口径；负向差值同规则）
#[test]
fn i3_check_time_boundary_pm24() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let hour = 60_000u32;
    let plain = b"hour-boundary-probe";
    for len in [16u8, 32] {
        aes::set_key_len(len).expect("set_key_len");
        let cipher = aes::encrypt(plain, "", hour);
        assert_eq!(
            aes::decrypt(&cipher, "", hour, true),
            Some(plain.to_vec()),
            "keyLen={len} 同 hour"
        );
        assert_eq!(
            aes::decrypt(&cipher, "", hour + 24, true),
            Some(plain.to_vec()),
            "keyLen={len} +24 容忍"
        );
        assert_eq!(
            aes::decrypt(&cipher, "", hour + 25, true),
            None,
            "keyLen={len} +25 拒绝"
        );
        assert_eq!(
            aes::decrypt(&cipher, "", hour - 24, true),
            Some(plain.to_vec()),
            "keyLen={len} -24 容忍"
        );
        assert_eq!(
            aes::decrypt(&cipher, "", hour - 25, true),
            None,
            "keyLen={len} -25 拒绝"
        );
        assert_eq!(
            aes::decrypt(&cipher, "", hour + 25, false),
            Some(plain.to_vec()),
            "keyLen={len} check_time=false 关闭校验"
        );
    }
    aes::set_key_len(16).expect("复位 16");
}

/// 非 ASCII key 派生：低字节截断（charCodeAt 语义）、超长截断到 key_len、短 key 补 0
#[test]
fn i3_non_ascii_key_low_byte_derivation() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    // 低字节截断：Ā=U+0100→0x00，ÿ=U+00FF→0xFF，野=U+91CE→0xCE
    aes::set_key_len(32).expect("set 32");
    let key = aes::key_from_user_key("Āÿ野");
    assert_eq!(key.len(), 32);
    assert_eq!(&key[..3], &[0x00, 0xFF, 0xCE], "低字节截断口径");
    assert!(key[3..].iter().all(|b| *b == 0), "不足 key_len 补 0");
    aes::set_key_len(16).expect("set 16");
    let key16 = aes::key_from_user_key("Āÿ野");
    assert_eq!(key16.len(), 16);
    assert_eq!(&key16[..3], &[0x00, 0xFF, 0xCE]);

    // 超长截断：40 字符只取前 key_len 个；第 33+ 字符变化不影响 keyLen=32 的 key
    aes::set_key_len(32).expect("set 32");
    let long40 = "a".repeat(40);
    let long32 = "a".repeat(32);
    assert_eq!(
        aes::key_from_user_key(&long40),
        aes::key_from_user_key(&long32),
        "超长截断到 32"
    );
    let mut variant = long40.clone();
    variant.replace_range(32.., "b".repeat(8).as_str());
    assert_eq!(
        aes::key_from_user_key(&variant),
        aes::key_from_user_key(&long32),
        "第 33+ 字符不得影响 keyLen=32 派生"
    );

    // 增补平面字符（代理对分歧点，源码已声明协议 key 均为 ASCII/BMP）：锁定 Rust 标量口径
    // '𝄞'=U+1D11E → Rust as u32 & 0xff = 0x1E（JS charCodeAt 取代理对 0xD834→0x34，两端口径不同，
    // 协议实际不使用增补平面 key，此处仅固化本端行为防漂移）
    let key = aes::key_from_user_key("𝄞");
    assert_eq!(
        key[0], 0x1E,
        "Rust 侧按 Unicode 标量低字节（非 JS 代理对口径）"
    );

    aes::set_key_len(16).expect("复位 16");
}

/// keyLen 16/32 互解密必败矩阵扩充：{默认 key, 合成 key} × {空载荷, 非空载荷} × 双向，全 None；
/// 同 keyLen 回环为正控
#[test]
fn i3_mutual_decrypt_fail_matrix() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let hour = 60_000u32;
    let keys = ["", "SYNTH-key-32-abcdefghijklmnopqrstu"];
    let payloads: [&[u8]; 2] = [b"", b"matrix-probe-16/32"];
    for key in keys {
        for plain in payloads {
            aes::set_key_len(16).expect("set 16");
            let c16 = aes::encrypt(plain, key, hour);
            aes::set_key_len(32).expect("set 32");
            let c32 = aes::encrypt(plain, key, hour);
            assert_ne!(
                hex::encode(&c16),
                hex::encode(&c32),
                "key={key:?} 两口径密文必须不同"
            );
            // 互解必败（双向 × 两 key × 两载荷 = 8 组负向）
            assert_eq!(
                aes::decrypt(&c16, key, hour, true),
                None,
                "key={key:?} AES-128 密文不得被 AES-256 解出"
            );
            aes::set_key_len(16).expect("set 16");
            assert_eq!(
                aes::decrypt(&c32, key, hour, true),
                None,
                "key={key:?} AES-256 密文不得被 AES-128 解出"
            );
            // 正控：同 keyLen 回环（空载荷 → Some(empty)）
            let expect: Option<Vec<u8>> = if plain.is_empty() {
                Some(Vec::new())
            } else {
                Some(plain.to_vec())
            };
            assert_eq!(
                aes::decrypt(&c16, key, hour, true),
                expect,
                "key={key:?} 16 回环"
            );
            aes::set_key_len(32).expect("set 32");
            assert_eq!(
                aes::decrypt(&c32, key, hour, true),
                expect,
                "key={key:?} 32 回环"
            );
        }
    }
    aes::set_key_len(16).expect("复位 16");
}

// ---------------------------------------------------------------------------
// 方向 4：mock 回环扩展（keyLen=32 下 ROFL 被踢 + CONNACK 尾包解码一致性；子进程隔离）
// ---------------------------------------------------------------------------

/// 父进程编排：子进程 --test-threads=1 单独执行 keyLen=32 回环（全局态隔离）；
/// 子进程失败必须让本用例红（负控见 i2_child_orchestration_controls）
#[test]
fn i4_aes256_rofl_connack_loopback_isolated() {
    if std::env::var_os("WF_I_AES256_CHILD").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current_exe");
    // WF-CUSTOM: I-10/DEF-I-I01 父编排断言 stdout 含目标用例名与 "1 passed; 0 failed"，
    // 消除 --exact 零匹配仍 exit 0 的假绿窗口 [2026-12]
    let out = Command::new(exe)
        .args([
            "--exact",
            "i4_aes256_rofl_connack_loopback",
            "--ignored",
            "--test-threads=1",
        ])
        .env("WF_I_AES256_CHILD", "1")
        .output()
        .expect("spawn 子进程回环");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "子进程 AES-256 ROFL/CONNACK 回环失败：stdout={stdout} stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout.contains("i4_aes256_rofl_connack_loopback") && stdout.contains("1 passed; 0 failed"),
        "父编排必须观测到目标用例真实执行（非零匹配）：stdout={stdout}"
    );
}

/// keyLen=32 会话：CONNECT password AES-256 → CONNACK 尾包解码一致 → ROFL 被踢（Kicked 事件 +
/// ConnState::Kicked + 主动断开 + 分发器自行退出）。coder 已覆盖 send MS PUBLISH/PUBACK，
/// 本用例补 ROFL 与 CONNACK payload 两路径。
/// I-10/DEF-I-I01：#[ignore] 子进程专用；无 env 哨兵时 panic 提示须经编排用例运行。
#[ignore]
#[tokio::test]
async fn i4_aes256_rofl_connack_loopback() {
    if std::env::var_os("WF_I_AES256_CHILD").is_none() {
        panic!(
            "i4_aes256_rofl_connack_loopback 须经编排用例 i4_aes256_rofl_connack_loopback_isolated 运行"
        );
    }
    let secret = "SYNTH-secret-256-rofl";
    let hour = aes::current_hour();
    aes::set_key_len(32).expect("set_key_len(32)");

    // CONNECT password：AES-256 密文按块对齐，broker 侧同实现可解回 str_token
    let token = synth_token("SYNTH-strToken-256-rofl", secret);
    let password = build_connect_password_at(&token, hour);
    assert_eq!(password.len() % 16, 0, "AES-256 密文按块对齐");

    // CONNACK 尾包（ConnectAckPayload protobuf，非加密）：keyLen=32 会话下解码一致性
    let tail = ConnectAckPayload {
        msg_head: 4242,
        friend_head: 7,
        friend_rq_head: 8,
        setting_head: 9,
        node_addr: "SYNTH-node-256".to_string(),
        node_port: 1883,
        server_time: 1_797_112_323,
    }
    .encode();
    let broker = MockBroker::start(BrokerConfig {
        connack_payload: tail.clone(),
        ..BrokerConfig::default()
    })
    .await;
    let mut client = MqttClient::new();
    let ack = client
        .connect(test_connect_opts(broker.addr(), password.clone()))
        .await
        .expect("CONNECT");
    assert_eq!(ack.code, 0, "CONNACK 返回码必须为 0");
    assert_eq!(ack.payload, tail, "CONNACK 尾包必须原样保留");
    let decoded = ConnectAckPayload::decode(&ack.payload).expect("CONNACK 尾包解码");
    assert_eq!(decoded.msg_head, 4242);
    assert_eq!(decoded.node_addr, "SYNTH-node-256");
    assert_eq!(decoded.node_port, 1883);
    assert_eq!(decoded.server_time, 1_797_112_323);

    // broker 侧：CONNECT password 用 AES-256 解回 str_token
    let frames = broker.received_frames();
    let connect = frames
        .iter()
        .find_map(|p| match p {
            Packet::Connect(c) => Some(c),
            _ => None,
        })
        .expect("broker 应收到 CONNECT");
    let plain = aes::decrypt(
        connect.password.as_ref().expect("CONNECT password"),
        secret,
        hour,
        true,
    )
    .expect("CONNECT password 应可 AES-256 解密");
    assert_eq!(plain, token.str_token.as_bytes());

    // 会话 + 分发器：ROFL 直投 → Kicked 事件/状态/断开，分发器自行退出（不靠 abort）
    let session = Arc::new(ImSession::new(
        client,
        secret.to_string(),
        ack,
        decoded,
        synth_login(secret),
    ));
    let events = session.take_events().await;
    let (dispatcher, mut push_rx) = PushDispatcher::new(session.clone(), events);
    let handle = tokio::spawn(dispatcher.run());

    broker.publish("ROFL", b"SYNTH-kick-256");
    let event = tokio::time::timeout(Duration::from_secs(2), push_rx.recv())
        .await
        .expect("2s 内应收到推送事件")
        .expect("push 通道不应关闭");
    assert_eq!(event, PushEvent::Kicked("SYNTH-kick-256".to_string()));
    assert_eq!(
        session.state().conn,
        ConnState::Kicked,
        "ROFL 后状态必须保持 Kicked"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while session.is_connected().await && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!session.is_connected().await, "ROFL 后应主动断开");
    // 分发器在 ROFL 后应自行退出（handle_push 返回 false → run 结束），3s 兜底
    let finished = timeout(Duration::from_secs(3), handle).await;
    assert!(finished.is_ok(), "分发器应在 ROFL 后自行退出");
    assert!(finished.expect("joined").is_ok(), "分发器任务不应 panic");

    aes::set_key_len(16).expect("复位 16");
}

// ---------------------------------------------------------------------------
// 方向 5：T29 回归面（auth 黄金默认 keyLen=16 零回归 / config 契约第二道网 / DTO 快照形状）
// ---------------------------------------------------------------------------

/// auth.rs 黄金用例在默认 keyLen=16 下零回归：build_connect_password_at == aes::encrypt 原始字节，
/// 且默认配置（Config::default / load_from 空输入）的 aes_key_len 恒为 16（接线输入不变）
#[test]
fn i5_auth_golden_default_keylen16_zero_regression() {
    let _guard = KEY_LEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    aes::set_key_len(AES_KEY_LEN_128).expect("显式默认 16");
    assert_eq!(aes::key_len(), 16, "默认口径 keyLen 必须为 16");

    let token = synth_token("SYNTH-strToken", "SYNTH-secret");
    let hour = 12_345u32;
    let password = build_connect_password_at(&token, hour);
    assert_eq!(
        password,
        aes::encrypt(token.str_token.as_bytes(), &token.secret, hour),
        "auth 黄金等价在默认 keyLen 下不得变化"
    );
    assert_eq!(
        aes::decrypt(&password, &token.secret, hour, true),
        Some(token.str_token.as_bytes().to_vec()),
        "默认 keyLen 下 password 必须可解回"
    );

    // 默认配置 → 默认 keyLen（headless/AppState 两入口的接线输入零变化）
    assert_eq!(Config::default().aes_key_len, AES_KEY_LEN_128);
    let cfg = Config::load_from(None, &HashMap::new()).expect("默认配置应通过自检");
    assert_eq!(cfg.aes_key_len, AES_KEY_LEN_128);
}

/// config.rs aesKeyLen 契约的第二道独立回归网（防契约漂移；与 config.rs 用例有意少量重叠）
#[test]
fn i5_config_aeskeylen_contract_surface() {
    // 默认 16 / env 32 / 文件 32 / env>file
    assert_eq!(
        Config::load_from(None, &HashMap::new())
            .expect("默认")
            .aes_key_len,
        16
    );
    assert_eq!(
        Config::load_from(None, &envmap(&[("WF_AES_KEY_LEN", "32")]))
            .expect("env 32")
            .aes_key_len,
        32
    );
    let dir = tempdir().expect("tempdir");
    let path = write_config(dir.path(), r#"{"aesKeyLen":32}"#);
    assert_eq!(
        Config::load_from(Some(&path), &HashMap::new())
            .expect("文件 32")
            .aes_key_len,
        32
    );
    assert_eq!(
        Config::load_from(Some(&path), &envmap(&[("WF_AES_KEY_LEN", "16")]))
            .expect("env 覆盖文件")
            .aes_key_len,
        16
    );
    // 非法形状（env 与文件两路）
    assert!(matches!(
        Config::load_from(None, &envmap(&[("WF_AES_KEY_LEN", "24")]),),
        Err(ConfigError::InvalidEnvNumber {
            key: "WF_AES_KEY_LEN"
        })
    ));
    let bad = write_config(dir.path(), r#"{"aesKeyLen":24}"#);
    assert!(matches!(
        Config::load_from(Some(&bad), &HashMap::new()),
        Err(ConfigError::InvalidEnvNumber { key: "aesKeyLen" })
    ));
}

/// ipc.rs DTO 快照适配复核：aes_key_len 新增 Config 字段不触碰 DTO JSON 形状——
/// MsgReceivedDto 顶层/嵌套键集合冻结 + u64 字段仍为字符串
#[test]
fn i5_ipc_dto_snapshot_keys_unchanged() {
    let message = Message {
        conversation: Conversation {
            r#type: 1,
            target: "SYNTH-user".to_string(),
            line: 0,
        },
        from_user: "SYNTH-from".to_string(),
        content: MessageContent {
            r#type: 0,
            searchable_content: "SYNTH-text".to_string(),
            push_content: "SYNTH-push".to_string(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: 4_611_686_018_427_387_905,
        server_timestamp: 1_760_000_000,
        to_user: "SYNTH-to".to_string(),
        to: Vec::new(),
    };
    let value = serde_json::to_value(MsgReceivedDto::from(message)).expect("DTO 应可序列化");
    let obj = value.as_object().expect("DTO 顶层必须是对象");
    let mut keys: Vec<&String> = obj.keys().collect();
    keys.sort();
    let frozen = [
        "content",
        "conversation",
        "from_user",
        "message_id",
        "server_timestamp",
        "to",
        "to_user",
    ];
    let actual: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
    assert_eq!(
        actual, frozen,
        "MsgReceivedDto 顶层键集合冻结（T29 快照适配复核）"
    );

    let conv = obj["conversation"].as_object().expect("conversation 对象");
    let mut conv_keys: Vec<&str> = conv.keys().map(|s| s.as_str()).collect();
    conv_keys.sort();
    assert_eq!(
        conv_keys,
        ["conv_type", "line", "target"],
        "ConversationDto 键集合冻结"
    );

    let content = obj["content"].as_object().expect("content 对象");
    let mut content_keys: Vec<&str> = content.keys().map(|s| s.as_str()).collect();
    content_keys.sort();
    assert_eq!(
        content_keys,
        [
            "content_type",
            "persist_flag",
            "push_content",
            "searchable_content"
        ],
        "MessageContentDto 键集合冻结"
    );

    assert_eq!(
        obj["message_id"], "4611686018427387905",
        "message_id 仍为字符串"
    );
    assert_eq!(
        obj["server_timestamp"], "1760000000",
        "server_timestamp 仍为字符串"
    );
}
