#!/usr/bin/env node
// WF-CUSTOM: 用 scripts/oracle/ 内的只读预言机副本生成 AES/pb/mqtt 黄金向量 [M1-A1]
// 约定：
//   1) 预言机随仓库走（scripts/oracle/，源自 wf-cli-chat/lib/ 的逐字节拷贝），
//      CI checkout 不依赖跨仓库路径；路径可用 WF_ORACLE_AES/PB/MQTT 覆盖；
//   2) 只用合成 key / 合成 token（前缀 SYNTH-），真实密钥不进任何文件；
//   3) hour 固定注入（覆盖 Date.now），保证向量可复现；
//   4) 写盘前跑密钥正则自检，命中即退出码 1。
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const FIXED_HOUR = 60000;
const FIXED_MS = (FIXED_HOUR * 3600 + 1514736000) * 1000;

// 固定时钟注入：预言机内部 currentHour() 走 Date.now()，注入后 hour 恒定
Date.now = () => FIXED_MS;

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '..');
// WF-CUSTOM: 预言机默认路径内化为仓库内副本 scripts/oracle/（CI 干净 checkout 可用），
// WF_ORACLE_* 环境变量仍优先覆盖（本地可指向 wf-cli-chat 上游实现做交叉验证）。 [2026-12]
const oracleDir = path.join(scriptDir, 'oracle');
const oraclePath = process.env.WF_ORACLE_AES || path.join(oracleDir, 'aes.mjs');
const aes = await import(pathToFileURL(oraclePath).href);

// WF-CUSTOM: pb / mqtt 黄金向量预言机（只读 import，不复制代码） [M1-A2]
const pbPath = process.env.WF_ORACLE_PB || path.join(oracleDir, 'pb.mjs');
const mqttPath = process.env.WF_ORACLE_MQTT || path.join(oracleDir, 'mqtt.mjs');
const pb = await import(pathToFileURL(pbPath).href);
const mqtt = await import(pathToFileURL(mqttPath).href);

// 协议常量（非机密）：内置默认 key，服务端 encrypt.use_aes256 打开时取前 32B
const DEFAULT_KEY_HEX =
  '001122334455667778797a7b7c7d7e7f3a1f28394f52687971737a7b7c7d7e7f';

// WF-CUSTOM: 预言机构造参数（仅构造参数，不发起连接） [F7]
// MqttClient 构造需要 host/port，但 _encodeConnect 是纯函数，不触网。
const MQTT_CONSTRUCT_HOST = '127.0.0.1';
const MQTT_CONSTRUCT_PORT = 1883;

const toHex = (buf) => Buffer.from(buf).toString('hex');
const utf8 = (s) => Buffer.from(s, 'utf8');

// WF-CUSTOM: 幂等检查模式（--check）：除 generated_at/node_version 外与现有 fixtures
// 逐字节一致；用于 CI/本地回归，避免预言机漂移被静默覆盖 [M1-C2]
const CHECK_MODE = process.argv.includes('--check');

function canonicalFixture(text) {
  try {
    const obj = JSON.parse(text);
    delete obj.generated_at;
    delete obj.node_version;
    return JSON.stringify(obj);
  } catch (_) {
    return text;
  }
}

function writeFixture(target, obj, label) {
  const text = JSON.stringify(obj, null, 2) + '\n';
  if (CHECK_MODE) {
    const existing = fs.existsSync(target) ? fs.readFileSync(target, 'utf8') : '';
    if (canonicalFixture(existing) !== canonicalFixture(text)) {
      console.error(`幂等检查失败（${label}）：除 generated_at/node_version 外存在差异`);
      process.exit(1);
    }
    console.log(`幂等检查通过（${label}）`);
    return;
  }
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, text, 'utf8');
}

/**
 * AES-256 向量按 im-server AES.java 语义生成：keyLen=32 时 IV 取 key 前 16B。
 * 预言机 aes.mjs 把整段 32B key 当 IV，Node 会抛 ERR_CRYPTO_INVALID_IV，
 * 故此处按 Java 源码语义用 node:crypto 直接生成（不复制预言机代码）。
 */
function aes256EncryptJava(data, userKey) {
  const key = Buffer.alloc(32);
  for (let i = 0; i < 32; i++) key[i] = (userKey.charCodeAt(i) ?? 0) & 0xff;
  const iv = key.subarray(0, 16);
  const head = Buffer.alloc(4);
  head.writeUInt32LE(FIXED_HOUR, 0);
  const c = crypto.createCipheriv('aes-256-cbc', key, iv);
  return Buffer.concat([c.update(Buffer.concat([head, data])), c.final()]);
}

const vectors = [
  { id: 'v1_default_key', user_key: '', key_len: 16, plaintext: 'hello-wf' },
  { id: 'v2_cjk_low_byte', user_key: '中文key', key_len: 16, plaintext: '中文测试' },
  {
    id: 'v3_aes256',
    user_key: 'abcdefghijklmnopqrstuvwxyz012345',
    key_len: 32,
    plaintext: 'aes-256-cbc',
  },
  { id: 'v4_empty_plain', user_key: '', key_len: 16, plaintext: '' },
  { id: 'v7_matrix_ascii_1', user_key: 'k1', key_len: 16, plaintext: 'x' },
  { id: 'v7_matrix_ascii_15', user_key: 'k1', key_len: 16, plaintext: '0123456789abcde' },
  { id: 'v7_matrix_ascii_16', user_key: 'k1', key_len: 16, plaintext: '0123456789abcdef' },
  { id: 'v7_matrix_ascii_17', user_key: 'k1', key_len: 16, plaintext: '0123456789abcdefg' },
  {
    id: 'v7_matrix_cjk_100',
    user_key: '中文key',
    key_len: 16,
    plaintext: '野火IM 协议底座 '.repeat(10),
  },
  {
    id: 'v7_matrix_aes256_33',
    user_key: 'abcdefghijklmnopqrstuvwxyz012345',
    key_len: 32,
    plaintext: '0123456789abcdefghijklmnopqrstuvwxyz0123456789',
  },
];

const tokenPlains = {
  full: 'SYNTH-strToken-0001|SYNTH-secret-0001|SYNTH-dbSecret-0001',
  no_db_secret: 'SYNTH-strToken-0002|SYNTH-secret-0002',
  single_segment: 'SYNTH-strToken-0003',
};

const out = {
  generated_at: new Date().toISOString(),
  node_version: process.version,
  oracle: 'wf-cli-chat/lib/aes.mjs',
  fixed_hour: FIXED_HOUR,
  default_key_hex: DEFAULT_KEY_HEX,
  vectors: [],
  tokens: {},
};

for (const v of vectors) {
  aes.setKeyLen(v.key_len);
  const cipher =
    v.key_len === 32
      ? aes256EncryptJava(utf8(v.plaintext), v.user_key)
      : aes.aesEncrypt(utf8(v.plaintext), v.user_key);
  out.vectors.push({
    id: v.id,
    user_key: v.user_key,
    key_len: v.key_len,
    plaintext: v.plaintext,
    plaintext_hex: toHex(utf8(v.plaintext)),
    cipher_hex: toHex(cipher),
  });
}

aes.setKeyLen(16);
for (const [name, plain] of Object.entries(tokenPlains)) {
  const cipher = aes.aesEncrypt(utf8(plain), '');
  out.tokens[name] = {
    plaintext: plain,
    b64: Buffer.from(cipher).toString('base64'),
  };
}

// 自检时跳过「已由本脚本生成」的字段：hex 密文/明文、合成明文、合成 user_key
// WF-CUSTOM: tokens 子树单独扫描（不套 SKIP_KEYS），恢复 plaintext SYNTH- 检查语义 [F6]
const SKIP_KEYS = new Set([
  'id',
  'plaintext',
  'plaintext_hex',
  'cipher_hex',
  'user_key',
  'default_key_hex',
  'generated_at',
  'node_version',
  'oracle',
  'fixed_hour',
  'tokens',
]);

// tokens 子树不跳过任何键：plaintext 必须带 SYNTH-，b64 必须不是真实 IM token
const TOKENS_SKIP_KEYS = new Set();

/**
 * 用默认 key 试解密 b64（AES-128/256-CBC，IV=key[0..16]），
 * 解出 `strToken|secret|dbSecret` 三段结构即视为 IM token。
 * 合成 token 明文带 SYNTH- 标记（允许）；否则视为真实 token 混入。
 */
function looksLikeRealImToken(b64) {
  const raw = Buffer.from(b64, 'base64');
  if (raw.length === 0 || raw.length % 16 !== 0) return false;
  for (const keyLen of [16, 32]) {
    const key = Buffer.from(DEFAULT_KEY_HEX, 'hex').subarray(0, keyLen);
    const iv = key.subarray(0, 16);
    try {
      const algo = keyLen === 16 ? 'aes-128-cbc' : 'aes-256-cbc';
      const c = crypto.createDecipheriv(algo, key, iv);
      const plain = Buffer.concat([c.update(raw), c.final()]);
      if (plain.length <= 4) continue;
      const text = plain.subarray(4).toString('utf8');
      const parts = text.split('|');
      if (parts.length >= 2 && parts[0].length > 0 && parts[1].length > 0) {
        if (!text.includes('SYNTH-')) return true;
      }
    } catch (_) {
      // padding 错：不是该 key 长度加密的，继续尝试
    }
  }
  return false;
}

/**
 * 密钥正则自检：
 *   - 拒绝私钥标记与 api key 形状；
 *   - 合成 token 明文必须带 SYNTH- 标记；
 *   - b64 用默认 key 试解密，解出三段结构且无 SYNTH- 标记视为真实 token 混入。
 */
function scanSecrets(value, at = '$', key = '', skipKeys = SKIP_KEYS) {
  const hits = [];
  if (typeof value === 'string') {
    if (/-----BEGIN/.test(value)) hits.push(`${at}: private key marker`);
    if (/(?:sk|pk)_[A-Za-z0-9]{20,}/.test(value)) hits.push(`${at}: api key shape`);
    if (key === 'plaintext' && !value.includes('SYNTH-')) {
      hits.push(`${at}: synthetic plaintext missing SYNTH marker`);
    }
    if (key === 'b64' && looksLikeRealImToken(value)) {
      hits.push(`${at}: base64 decrypts to real IM token (strToken|secret|dbSecret)`);
    }
  } else if (Array.isArray(value)) {
    value.forEach((v, i) => hits.push(...scanSecrets(v, `${at}[${i}]`, key, skipKeys)));
  } else if (value && typeof value === 'object') {
    for (const k of Object.keys(value)) {
      if (skipKeys.has(k)) continue;
      hits.push(...scanSecrets(value[k], `${at}.${k}`, k, skipKeys));
    }
  }
  return hits;
}

/** 聚合自检：任一命中即退出非零（写盘前调用） */
function assertNoSecrets(obj, label, skipKeys = SKIP_KEYS) {
  const hits = scanSecrets(obj, '$', '', skipKeys);
  if (hits.length > 0) {
    console.error(`密钥自检失败（${label}），拒绝写盘：`);
    for (const h of hits) console.error(`  - ${h}`);
    process.exit(1);
  }
}

// aes 段：主树（跳过 tokens）+ tokens 子树单独扫描
assertNoSecrets(out, 'aes');
assertNoSecrets(out.tokens, 'aes.tokens', TOKENS_SKIP_KEYS);

const target = path.join(repoRoot, 'src-tauri', 'tests', 'fixtures', 'aes.json');
writeFixture(target, out, 'aes');

console.log(
  `golden ok: ${out.vectors.length} vectors, ${Object.keys(out.tokens).length} tokens, ` +
    `fixed_hour=${FIXED_HOUR}, node=${process.version}, out=${path.relative(repoRoot, target)}`
);

// ---------- pb 黄金向量（T3） ----------
// 字段号唯一权威：im-server WFCMessage.java；此处只生成合成报文，不含任何真实密钥。
const pbOut = {
  generated_at: new Date().toISOString(),
  node_version: process.version,
  oracle: 'wf-cli-chat/lib/pb.mjs',
  varints: [],
  tags: [],
  required: {},
  message_id_precision: {},
  messages: [],
};

const VARINT_VALUES = [0n, 1n, 127n, 128n, 300n, 4294967296n, 18446744073709551615n];
for (const v of VARINT_VALUES) {
  pbOut.varints.push({
    value: v.toString(),
    field_hex: toHex(new pb.PbWriter().varintReq(1, v).finish()),
  });
}

for (const no of [15, 16]) {
  const w = new pb.PbWriter();
  w._tag(no, 0);
  pbOut.tags.push({ no, wire: 0, tag_hex: toHex(w.finish()) });
}

pbOut.required = {
  pull_message_request_zero: toHex(
    pb.encodePullMessageRequest({ id: 0, type: 0 })
  ),
  conversation_zero: toHex(
    pb.encodeConversation({ type: 0, target: '', line: 0 }).finish()
  ),
  message_empty: toHex(
    pb
      .encodeMessage({
        conversation: { type: 0, target: '', line: 0 },
        fromUser: '',
        content: { type: 0, persistFlag: 0 },
        messageId: 0,
        serverTimestamp: 0,
        toUser: '',
      })
      .finish()
  ),
  message_content_zero: toHex(
    pb.encodeMessageContent({ type: 0, persistFlag: 0 }).finish()
  ),
};

const PRECISION_ID = 4611686018427387905n; // 2^62 + 1
pbOut.message_id_precision = {
  value: PRECISION_ID.toString(),
  field_hex: toHex(new pb.PbWriter().varintReq(4, PRECISION_ID).finish()),
};

// 脱敏合成报文（MN/MS/MP/CONNACK 尾包），全部带 SYNTH- 标记
const conv = { type: 1, target: 'SYNTH-user-0001', line: 0 };
const content = {
  type: 0,
  searchableContent: 'SYNTH 文本',
  pushContent: 'SYNTH push',
  content: 'SYNTH 文本',
  persistFlag: 3,
  mentionedTargets: ['SYNTH-user-0002'],
};
const msg1 = {
  conversation: conv,
  fromUser: 'SYNTH-user-0001',
  content,
  messageId: PRECISION_ID,
  serverTimestamp: 1760000000,
  toUser: 'SYNTH-user-0002',
};
const msg2 = {
  conversation: { type: 0, target: 'SYNTH-user-0002', line: 1 },
  fromUser: 'SYNTH-user-0002',
  content: { type: 0, searchableContent: 'SYNTH 回包', persistFlag: 3 },
  messageId: 4611686018427387904n,
  serverTimestamp: 1760000001,
  toUser: 'SYNTH-user-0001',
};

const mn = new pb.PbWriter()
  .varintReq(1, 1)
  .varintReq(2, 1234567890123n)
  .string(3, 'SYNTH-user-0001')
  .finish();

const mp = new pb.PbWriter();
mp.message(1, pb.encodeMessage(msg1));
mp.message(1, pb.encodeMessage(msg2));
mp.varintReq(2, PRECISION_ID);
mp.varintReq(3, 4611686018427387904n);

// 注意：optional 字段用 number 0 传入（预言机对 BigInt 0n 会误判为非 0 而上线，
// 与 Java protobuf 的 optional 0 省略语义不一致）。
const cap = new pb.PbWriter()
  .varint(1, PRECISION_ID)
  .varint(2, 0)
  .varint(3, 0)
  .varint(4, 0)
  .string(5, 'SYNTH-node')
  .varint(6, 1883)
  .varint(7, 1760000000)
  .finish();

pbOut.messages = [
  { id: 'mn_notify', hex: toHex(mn) },
  { id: 'ms_message', hex: toHex(pb.encodeMessage(msg1).finish()) },
  { id: 'mp_pull_result', hex: toHex(mp.finish()) },
  { id: 'connect_ack_payload', hex: toHex(cap) },
];

// WF-CUSTOM: pb 段写盘前统一密钥自检 [F6]
assertNoSecrets(pbOut, 'pb');
const pbTarget = path.join(repoRoot, 'src-tauri', 'tests', 'fixtures', 'pb.json');
writeFixture(pbTarget, pbOut, 'pb');

// ---------- mqtt 黄金向量（T4） ----------
// CONNECT 直接调用预言机 _encodeConnect；剩余长度按 MQTT 3.1.1 规范算法生成
// （预言机未导出 encodeLen，故此处按规范实现，仅用于长度字段黄金）。
const mqttOut = {
  generated_at: new Date().toISOString(),
  node_version: process.version,
  oracle: 'wf-cli-chat/lib/mqtt.mjs',
  lengths_source: 'mqtt-3.1.1-spec',
  connects: [],
  lengths: [],
};

const connectCases = [
  {
    id: 'connect_user_pass_clean',
    opts: {
      clientId: 'wfpc-SYNTH-user-0001-host-1234',
      username: 'SYNTH-user-0001',
      passwordHex: '0102030405060708090a0b0c0d0e0f10',
      keepalive: 120,
      clean: true,
    },
  },
  {
    id: 'connect_no_auth',
    opts: {
      clientId: 'wfpc-SYNTH-user-0002-host-1234',
      keepalive: 60,
      clean: true,
    },
  },
  {
    id: 'connect_will',
    opts: {
      clientId: 'wfpc-SYNTH-user-0003-host-1234',
      username: 'SYNTH-user-0003',
      passwordHex: '11121314151617181a1b1c1d1e1f20',
      keepalive: 30,
      clean: true,
      will: { topic: 'SYNTH/will', payload: 'SYNTH-offline', qos: 1, retain: false },
    },
  },
];

for (const c of connectCases) {
  const client = new mqtt.MqttClient({
    host: MQTT_CONSTRUCT_HOST,
    port: MQTT_CONSTRUCT_PORT,
    clientId: c.opts.clientId,
    username: c.opts.username,
    password: c.opts.passwordHex
      ? Buffer.from(c.opts.passwordHex, 'hex')
      : undefined,
    keepalive: c.opts.keepalive,
    clean: c.opts.clean,
    will: c.opts.will,
  });
  mqttOut.connects.push({
    id: c.id,
    opts: c.opts,
    hex: toHex(client._encodeConnect()),
  });
}

function encodeLenSpec(n) {
  const out = [];
  do {
    let b = n % 128;
    n = Math.floor(n / 128);
    if (n) b |= 0x80;
    out.push(b);
  } while (n);
  return Buffer.from(out);
}

for (const n of [0, 127, 128, 16383, 16384, 268435455]) {
  mqttOut.lengths.push({ value: n, hex: toHex(encodeLenSpec(n)) });
}

// WF-CUSTOM: mqtt 段写盘前统一密钥自检 [F6]
assertNoSecrets(mqttOut, 'mqtt');
const mqttTarget = path.join(repoRoot, 'src-tauri', 'tests', 'fixtures', 'mqtt.json');
writeFixture(mqttTarget, mqttOut, 'mqtt');

console.log(
  `golden pb ok: ${pbOut.varints.length} varints, ${pbOut.messages.length} messages, out=${path.relative(repoRoot, pbTarget)}`
);
console.log(
  `golden mqtt ok: ${mqttOut.connects.length} connects, ${mqttOut.lengths.length} lengths, out=${path.relative(repoRoot, mqttTarget)}`
);
