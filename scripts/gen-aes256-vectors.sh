#!/usr/bin/env bash
# WF-CUSTOM: AES-256 黄金向量生成脚本（openssl CLI + python3 cryptography 双实现） [2026-12]
#
# 口径 = im-server AES.java（与 src-tauri/src/crypto/aes.rs 一致）：
#   - key 派生：user_key 前 key_len 个 char 的低字节；空串取 DEFAULT_KEY 前 key_len 字节；
#   - IV = key[0..16]；明文 = [hour:u32 LE][业务明文]；整段 PKCS7 填充后 AES-CBC 加密；
#   - 只用合成 key（SYNTH- 前缀）与协议常量 DEFAULT_KEY，真实密钥不入夹具。
#
# 用法：
#   bash scripts/gen-aes256-vectors.sh          # 重生成 vectors.json（与现文件逐字节一致）
#   bash scripts/gen-aes256-vectors.sh --check  # CI 幂等校验（除 generated_at/generators 外逐字节一致）
#
# 说明：generated_at 固定为首次落盘值，保证重生成逐字节一致；--check 忽略
# generated_at/generators（openssl/python 版本随环境漂移，不参与幂等判定）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="$ROOT/src-tauri/tests/fixtures/aes256/vectors.json"
CHECK=0
for arg in "$@"; do
    case "$arg" in
        --check) CHECK=1 ;;
        *) echo "未知参数: $arg（仅支持 --check）" >&2; exit 2 ;;
    esac
done

python3 - "$TARGET" "$CHECK" <<'PY'
import json
import os
import shutil
import subprocess
import sys
import tempfile

try:
    import cryptography
    from cryptography.hazmat.primitives import padding
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
except ImportError as exc:  # pragma: no cover - 环境缺失时明确失败
    print(f"python3 cryptography 不可用: {exc}", file=sys.stderr)
    sys.exit(2)

TARGET = sys.argv[1]
CHECK = sys.argv[2] == "1"

# 协议常量（非机密）：内置默认 key，服务端 encrypt.use_aes256 打开时取前 32B
DEFAULT_KEY_HEX = "001122334455667778797a7b7c7d7e7f3a1f28394f52687971737a7b7c7d7e7f"
FIXED_HOUR = 60000
HOUR_EPOCH_SECS = 1514736000
# 首次落盘时间固定，保证重生成逐字节一致（--check 忽略该字段）
GENERATED_AT = "2026-12-14T11:42:50.800921Z"


def derive_key(user_key, key_len):
    """im-server AES.java：user_key 前 key_len 个 char 低字节；空串取默认 key 前缀。"""
    if user_key == "":
        return bytes.fromhex(DEFAULT_KEY_HEX)[:key_len]
    key = bytearray(key_len)
    for i, ch in enumerate(user_key[:key_len]):
        key[i] = ord(ch) & 0xFF
    return bytes(key)


def plaintext_bytes(plain, hour):
    return hour.to_bytes(4, "little") + plain.encode("utf-8")


def py_encrypt(key, iv, data):
    padder = padding.PKCS7(128).padder()
    padded = padder.update(data) + padder.finalize()
    enc = Cipher(algorithms.AES(key), modes.CBC(iv)).encryptor()
    return enc.update(padded) + enc.finalize()


def openssl_encrypt(key, iv, data, key_len):
    algo = "aes-128-cbc" if key_len == 16 else "aes-256-cbc"
    with tempfile.NamedTemporaryFile(delete=False) as fin:
        fin.write(data)
        in_path = fin.name
    out_path = in_path + ".out"
    try:
        subprocess.run(
            ["openssl", "enc", "-" + algo, "-K", key.hex(), "-iv", iv.hex(),
             "-in", in_path, "-out", out_path],
            check=True,
        )
        with open(out_path, "rb") as f:
            return f.read()
    finally:
        os.unlink(in_path)
        if os.path.exists(out_path):
            os.unlink(out_path)


if shutil.which("openssl") is None:
    print("openssl CLI 不可用", file=sys.stderr)
    sys.exit(2)

# 向量矩阵：keyLen 16/32 × 默认 key / 合成 key × PKCS7 边界 / CJK
VECTORS = [
    ("v16_default_empty", 16, "", ""),
    ("v16_default_hello", 16, "", "hello-wf"),
    ("v16_synth_pad16", 16, "SYNTH-key-16-001", "0123456789ab"),
    ("v16_synth_pad15", 16, "SYNTH-key-16-001", "0123456789abc"),
    ("v16_synth_pad13", 16, "SYNTH-key-16-001", "0123456789abcde"),
    ("v16_synth_pad12", 16, "SYNTH-key-16-001", "0123456789abcdef"),
    ("v16_synth_pad11", 16, "SYNTH-key-16-001", "0123456789abcdefg"),
    ("v16_synth_pad1", 16, "SYNTH-key-16-001", "0123456789abcdefghijklmnopqrstu"),
    ("v16_synth_cjk", 16, "SYNTH-key-16-001", "野火IM 协议底座"),
    ("v32_default_empty", 32, "", ""),
    ("v32_default_hello", 32, "", "hello-wf"),
    ("v32_synth_pad16", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789ab"),
    ("v32_synth_pad15", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789abc"),
    ("v32_synth_pad13", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789abcde"),
    ("v32_synth_pad12", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789abcdef"),
    ("v32_synth_pad11", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789abcdefg"),
    ("v32_synth_pad1", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "0123456789abcdefghijklmnopqrstu"),
    ("v32_synth_cjk", 32, "SYNTH-key-32-abcdefghijklmnopqrstu", "野火IM 协议底座"),
]

vectors = []
for vid, key_len, user_key, plain in VECTORS:
    key = derive_key(user_key, key_len)
    iv = key[:16]
    data = plaintext_bytes(plain, FIXED_HOUR)
    c_ssl = openssl_encrypt(key, iv, data, key_len)
    c_py = py_encrypt(key, iv, data)
    if c_ssl != c_py:
        print(f"双实现不一致: {vid} openssl={c_ssl.hex()} python={c_py.hex()}", file=sys.stderr)
        sys.exit(1)
    vectors.append({
        "id": vid,
        "key_len": key_len,
        "user_key": user_key,
        "plaintext": plain,
        "plaintext_hex": plain.encode("utf-8").hex(),
        "cipher_hex_openssl": c_ssl.hex(),
        "cipher_hex_python": c_py.hex(),
    })

out = {
    "generated_at": GENERATED_AT,
    "fixed_hour": FIXED_HOUR,
    "hour_epoch_secs": HOUR_EPOCH_SECS,
    "default_key_hex": DEFAULT_KEY_HEX,
    "generators": {
        "openssl": subprocess.run(
            ["openssl", "version"], capture_output=True, text=True, check=True
        ).stdout.strip(),
        "python_cryptography": cryptography.__version__,
    },
    "vectors": vectors,
}
text = json.dumps(out, indent=2, ensure_ascii=False) + "\n"


def canonical(raw):
    obj = json.loads(raw)
    obj.pop("generated_at", None)
    obj.pop("generators", None)
    return json.dumps(obj, sort_keys=True, ensure_ascii=False)


if CHECK:
    existing = ""
    if os.path.exists(TARGET):
        with open(TARGET, encoding="utf-8") as f:
            existing = f.read()
    if canonical(existing) != canonical(text):
        print(f"幂等检查失败：{TARGET} 与重生成结果不一致", file=sys.stderr)
        sys.exit(1)
    print(f"幂等检查通过：{TARGET}（{len(vectors)} 向量）")
else:
    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    with open(TARGET, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"已写入 {TARGET}（{len(vectors)} 向量）")
PY
