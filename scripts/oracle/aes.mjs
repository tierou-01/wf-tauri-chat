// WF-CUSTOM: 野火IM wf-tauri-chat golden 交叉验证 oracle（AES） [2026-12]
// 来源仓库：~/projects/wf-cli-chat/lib/aes.mjs（拷贝日期 2026-12-16，逐字节一致，sha256 见下）
// 用途：scripts/gen-golden.mjs 生成/校验 AES 黄金向量时的只读预言机；仅依赖 node:crypto 内置模块。
// 维护：本副本随仓库走，CI checkout 不依赖 wf-cli-chat；更新上游实现时需同步重拷并重跑 gen-golden --check。
// 上游文件 sha256：56c62669b2f17150b0d28d4699531ab7991cf7df1523944e42922d721c4f56d6
// WF-CUSTOM: 自研社区版客户端的 AES 实现，逐行对齐 im-server
// broker/src/main/java/io/moquette/spi/impl/security/AES.java
// AES/CBC/PKCS5Padding，IV == key，明文前 4 字节是「2018-01-01 0:0:0 起的小时数」(小端)
import crypto from 'node:crypto';

const DEFAULT_KEY = Buffer.from([
  0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
  0x78, 0x79, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
  0x3a, 0x1f, 0x28, 0x39, 0x4f, 0x52, 0x68, 0x79,
  0x71, 0x73, 0x7a, 0x7b, 0x7c, 0x7d, 0x7e, 0x7f,
]);

// 服务端 encrypt.use_aes256 打开时改成 32（默认 16）
export let KEY_LEN = 16;
export function setKeyLen(len) {
  if (len !== 16 && len !== 32) throw new Error('aes keyLen 只能是 16 或 32');
  KEY_LEN = len;
}

// Java 侧 convertUserKey: 取 userKey 前 keyLen 个 char 的低位字节
function keyFromUserKey(userKey) {
  if (userKey === undefined || userKey === null || userKey === '') {
    return DEFAULT_KEY.subarray(0, KEY_LEN);
  }
  const key = Buffer.alloc(KEY_LEN);
  for (let i = 0; i < KEY_LEN; i++) {
    key[i] = (userKey.charCodeAt(i) ?? 0) & 0xff;
  }
  return key;
}

function cipherName() {
  return KEY_LEN === 32 ? 'aes-256-cbc' : 'aes-128-cbc';
}

function currentHour() {
  return Math.floor((Date.now() / 1000 - 1514736000) / 3600) >>> 0;
}

/** 明文 -> 密文（原始字节，不做 base64；与 MQTT 线上格式一致） */
export function aesEncrypt(data, userKey = '') {
  const buf = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
  const key = keyFromUserKey(userKey);
  const head = Buffer.alloc(4);
  head.writeUInt32LE(currentHour(), 0);
  const c = crypto.createCipheriv(cipherName(), key, key); // IV == key
  return Buffer.concat([c.update(Buffer.concat([head, buf])), c.final()]);
}

/**
 * 密文 -> 明文。失败（padding 错误或超时 24 小时）返回 null，行为与服务端一致。
 * @param {Buffer} data 原始密文字节
 * @param {string} userKey 空串表示内置默认 key
 * @param {boolean} checkTime 是否校验小时数
 */
export function aesDecrypt(data, userKey = '', checkTime = true) {
  if (!data || data.length === 0) return null;
  const key = keyFromUserKey(userKey);
  try {
    const d = crypto.createDecipheriv(cipherName(), key, key);
    const original = Buffer.concat([d.update(data), d.final()]);
    if (original.length <= 4) return null;
    if (checkTime) {
      const hours = original.readUInt32LE(0);
      if (Math.abs(currentHour() - hours) > 24) return null;
    }
    return original.subarray(4);
  } catch {
    return null;
  }
}
