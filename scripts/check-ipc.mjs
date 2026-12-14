#!/usr/bin/env node
// WF-CUSTOM: Rust/TS IPC 契约比对（命令名/事件名/DTO 字段名与类型；u64/i64 一律 string） [M3-T22]
// 用法: node scripts/check-ipc.mjs；不通过时打印明确 diff 并以 1 退出。
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const root = dirname(fileURLToPath(import.meta.url));
const rustDto = readFileSync(join(root, "../src-tauri/src/ipc/dto.rs"), "utf8");
const rustCommands = readFileSync(
  join(root, "../src-tauri/src/ipc/commands.rs"),
  "utf8",
);
const rustTauri = readFileSync(
  join(root, "../src-tauri/src/ipc/tauri.rs"),
  "utf8",
);
const rustEvents = readFileSync(
  join(root, "../src-tauri/src/ipc/events.rs"),
  "utf8",
);
const tsSource = readFileSync(join(root, "../src/lib/dto.ts"), "utf8");

function parseRustStructs(source) {
  const structs = {};
  const re = /pub struct (\w+)\s*\{([\s\S]*?)\n\}/g;
  let match;
  while ((match = re.exec(source))) {
    const name = match[1];
    const body = match[2];
    const fields = [];
    for (const rawLine of body.split("\n")) {
      const line = rawLine.trim();
      if (!line || line.startsWith("#[")) continue;
      const fieldMatch = line.match(/^pub (\w+):\s*(.+),$/);
      if (fieldMatch) {
        fields.push({ name: fieldMatch[1], type: fieldMatch[2].trim() });
      }
    }
    structs[name] = fields;
  }
  return structs;
}

function parseTsInterfaces(source) {
  const interfaces = {};
  const re = /export interface (\w+)\s*\{([\s\S]*?)\n\}/g;
  let match;
  while ((match = re.exec(source))) {
    const name = match[1];
    const body = match[2];
    const fields = [];
    for (const rawLine of body.split("\n")) {
      const line = rawLine.trim();
      if (!line) continue;
      const fieldMatch = line.match(/^(\w+)(\?)?:\s*(.+);$/);
      if (fieldMatch) {
        fields.push({
          name: fieldMatch[1],
          optional: Boolean(fieldMatch[2]),
          type: fieldMatch[3].trim(),
        });
      }
    }
    interfaces[name] = fields;
  }
  return interfaces;
}

function rustTypeToTs(type) {
  const trimmed = type.trim();
  if (trimmed.startsWith("Option<")) {
    const inner = trimmed.slice("Option<".length, -1).trim();
    return { type: rustTypeToTs(inner).type, optional: true };
  }
  if (trimmed.startsWith("Vec<")) {
    const inner = trimmed.slice("Vec<".length, -1).trim();
    return { type: `${rustTypeToTs(inner).type}[]`, optional: false };
  }
  if (trimmed === "String") return { type: "string", optional: false };
  if (trimmed === "bool") return { type: "boolean", optional: false };
  if (
    ["i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f32", "f64"].includes(
      trimmed,
    )
  ) {
    return { type: "number", optional: false };
  }
  return { type: trimmed, optional: false };
}

const rustStructs = {
  ...parseRustStructs(rustDto),
  ...parseRustStructs(rustCommands),
  ...parseRustStructs(rustTauri),
};
const tsInterfaces = parseTsInterfaces(tsSource);

const failures = [];

function compareStruct(name) {
  const rustFields = rustStructs[name];
  const tsFields = tsInterfaces[name];
  if (!rustFields) {
    failures.push(`Rust 缺少 struct ${name}`);
    return;
  }
  if (!tsFields) {
    failures.push(`TS 缺少 interface ${name}`);
    return;
  }
  const rustNames = rustFields.map((field) => field.name);
  const tsNames = tsFields.map((field) => field.name);
  const missingInTs = rustNames.filter((field) => !tsNames.includes(field));
  const extraInTs = tsNames.filter((field) => !rustNames.includes(field));
  if (missingInTs.length > 0) {
    failures.push(`${name}: TS 缺少字段 ${missingInTs.join(", ")}`);
  }
  if (extraInTs.length > 0) {
    failures.push(`${name}: TS 多出字段 ${extraInTs.join(", ")}`);
  }
  for (const rustField of rustFields) {
    const tsField = tsFields.find((field) => field.name === rustField.name);
    if (!tsField) continue;
    const expected = rustTypeToTs(rustField.type);
    if (expected.type !== tsField.type) {
      failures.push(
        `${name}.${rustField.name}: Rust ${rustField.type} -> 期望 TS ${expected.type}，实际 ${tsField.type}`,
      );
    }
    if (expected.optional !== tsField.optional) {
      failures.push(
        `${name}.${rustField.name}: Rust ${rustField.type} -> 期望 optional=${expected.optional}，实际 optional=${tsField.optional}`,
      );
    }
  }
}

const dtoNames = [
  "ConnStateDto",
  "ConversationDto",
  "MessageContentDto",
  "MsgReceivedDto",
  "MsgSentDto",
  "MsgFailedDto",
  "LogErrorDto",
  "ConversationRowDto",
  "StoredMessageDto",
  "HistoryPageDto",
  "UnreadDto",
  "ProfileCountDto",
  "ProfileUpdatedDto",
  "IpcError",
  "LoginReply",
  "ConnectReply",
  "SendTextReply",
  "AppStateDto",
  "LoginReplyDto",
  "ProfileDto",
  "ExportReply",
];
for (const name of dtoNames) compareStruct(name);

const rustCommandMatch = rustTauri.match(
  /pub const COMMANDS: \[&str; \d+\] = \[([\s\S]*?)\];/,
);
const tsCommandMatch = tsSource.match(
  /export const COMMANDS = \[([\s\S]*?)\] as const;/,
);
if (!rustCommandMatch) failures.push("Rust 缺少 COMMANDS 常量");
if (!tsCommandMatch) failures.push("TS 缺少 COMMANDS 常量");
if (rustCommandMatch && tsCommandMatch) {
  const rustCommands = [...rustCommandMatch[1].matchAll(/"([^"]+)"/g)].map(
    (match) => match[1],
  );
  const tsCommands = [...tsCommandMatch[1].matchAll(/"([^"]+)"/g)].map(
    (match) => match[1],
  );
  const missing = rustCommands.filter((cmd) => !tsCommands.includes(cmd));
  const extra = tsCommands.filter((cmd) => !rustCommands.includes(cmd));
  if (missing.length > 0) failures.push(`COMMANDS: TS 缺少 ${missing.join(", ")}`);
  if (extra.length > 0) failures.push(`COMMANDS: TS 多出 ${extra.join(", ")}`);
  if (rustCommands.length !== tsCommands.length) {
    failures.push(
      `COMMANDS: Rust ${rustCommands.length} 个，TS ${tsCommands.length} 个`,
    );
  }
}

const rustEventNames = [...rustEvents.matchAll(/pub const (\w+): &str = "([^"]+)";/g)]
  .map((match) => match[2])
  .sort();
const tsEventMatch = tsSource.match(/export const EVENTS = \{([\s\S]*?)\} as const;/);
if (!tsEventMatch) failures.push("TS 缺少 EVENTS 常量");
if (tsEventMatch) {
  const tsEventNames = [...tsEventMatch[1].matchAll(/:\s*"([^"]+)"/g)]
    .map((match) => match[1])
    .sort();
  const missing = rustEventNames.filter((name) => !tsEventNames.includes(name));
  const extra = tsEventNames.filter((name) => !rustEventNames.includes(name));
  if (missing.length > 0) failures.push(`EVENTS: TS 缺少 ${missing.join(", ")}`);
  if (extra.length > 0) failures.push(`EVENTS: TS 多出 ${extra.join(", ")}`);
  if (rustEventNames.length !== tsEventNames.length) {
    failures.push(
      `EVENTS: Rust ${rustEventNames.length} 个，TS ${tsEventNames.length} 个`,
    );
  }
}

// ===== Batch G tester 扩展（方向 7）：u64 注入面固化 + 15 command 快照 [2026-12] =====

// 7a. u64/i64 注入面：Rust DTO 字段一律不得出现原生 u64/i64 类型（必须 String 化，
// 否则 JS Number 精度丢失 >2^53；u64::MAX/负数/浮点注入会静默截断）。
for (const [structName, fields] of Object.entries(rustStructs)) {
  for (const field of fields) {
    if (/^(u64|i64)$/.test(field.type)) {
      failures.push(
        `${structName}.${field.name}: Rust 原生 ${field.type} 禁止出现在 IPC DTO（必须 String 化，u64::MAX/负数/浮点注入才安全）`,
      );
    }
  }
}

// 7b. TS 侧 64 位语义字段（seq/ts/id/expires）必须是 string，不得是 number。
const U64_NAME_RE = /(_seq|_ts|_id|message_id|expires_ts|before_seq|read_seq|last_seq|last_ts|last_message_id|server_timestamp|updated_at)$/;
for (const [structName, fields] of Object.entries(tsInterfaces)) {
  for (const field of fields) {
    if (U64_NAME_RE.test(field.name) && field.type === "number") {
      failures.push(
        `${structName}.${field.name}: TS number 承载 64 位字段（u64::MAX 精度丢失），必须 string`,
      );
    }
  }
}

// 7c. number 字段快照（负数/浮点注入面固化）：TS 侧允许 number 的 (struct.field) 必须与
// 冻结清单完全一致——新增 number 字段必须显式改本清单（<2^53 评审）。
const NUMERIC_ALLOWLIST = [
  "ConnStateDto.attempt",
  "ConversationDto.conv_type",
  "ConversationDto.line",
  "MessageContentDto.content_type",
  "MessageContentDto.persist_flag",
  "ConversationRowDto.conv_type",
  "ConversationRowDto.line",
  "ConversationRowDto.last_content_type",
  "ConversationRowDto.unread",
  "StoredMessageDto.content_type",
  "StoredMessageDto.persist_flag",
  "StoredMessageDto.status",
  "UnreadDto.total",
  "ProfileCountDto.users",
  "ProfileCountDto.groups",
  "MsgFailedDto.code",
];
const actualNumeric = [];
for (const [structName, fields] of Object.entries(tsInterfaces)) {
  for (const field of fields) {
    if (field.type === "number") actualNumeric.push(`${structName}.${field.name}`);
  }
}
actualNumeric.sort();
const allowlistSorted = [...NUMERIC_ALLOWLIST].sort();
for (const entry of actualNumeric) {
  if (!allowlistSorted.includes(entry)) {
    failures.push(`number 字段快照漂移：${entry} 不在冻结清单（负数/浮点注入面需评审）`);
  }
}
for (const entry of allowlistSorted) {
  if (!actualNumeric.includes(entry)) {
    failures.push(`number 字段快照漂移：冻结清单中的 ${entry} 已不存在，请更新清单`);
  }
}

// 7d. 15 command 清单快照（含 refresh_profile，固化现状供评审对照 DP3）。
const FROZEN_COMMANDS = [
  "app_state",
  "login",
  "connect",
  "disconnect",
  "send_text",
  "resend_message",
  "list_conversations",
  "list_messages",
  "mark_read",
  "set_active",
  "set_flags",
  "total_unread",
  "get_profile",
  "refresh_profile",
  "export_diagnostics",
];
if (rustCommandMatch) {
  const rustCmds = [...rustCommandMatch[1].matchAll(/"([^"]+)"/g)].map((m) => m[1]);
  if (rustCmds.length !== 15) {
    failures.push(`COMMANDS 快照：期望 15 个（DP3 14 行清单），实际 ${rustCmds.length} 个`);
  }
  if (!rustCmds.includes("refresh_profile")) {
    failures.push("COMMANDS 快照：缺少 refresh_profile");
  }
  for (const frozen of FROZEN_COMMANDS) {
    if (!rustCmds.includes(frozen)) {
      failures.push(`COMMANDS 快照：缺少冻结命令 ${frozen}`);
    }
  }
  for (const cmd of rustCmds) {
    if (!FROZEN_COMMANDS.includes(cmd)) {
      failures.push(`COMMANDS 快照：出现清单外命令 ${cmd}（需评审对照 DP3 后更新快照）`);
    }
  }
}

// 7e. 事件数快照：8 个（M2 冻结，不新增名字）。
if (rustEventNames.length !== 8) {
  failures.push(`EVENTS 快照：期望 8 个事件，实际 ${rustEventNames.length} 个`);
}

if (failures.length > 0) {
  console.error("IPC 契约比对失败：");
  for (const failure of failures) console.error(`  - ${failure}`);
  process.exit(1);
}
console.log(
  `IPC 契约比对通过：${dtoNames.length} 个 DTO、${rustCommandMatch ? [...rustCommandMatch[1].matchAll(/"([^"]+)"/g)].length : 0} 个命令、${rustEventNames.length} 个事件、number 注入面 ${actualNumeric.length} 处固化`,
);
