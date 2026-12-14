// WF-CUSTOM: 野火IM 桌面客户端 IPC DTO（与 src-tauri/src/ipc/{dto,commands,tauri}.rs 一一对应） [M3-T22]
// 规则（§3）：u64/i64 一律 string（seq/message_id/before_seq/expires_ts/server_ts/local_ts/
// last_seq/last_message_id/last_ts/read_seq/updated_at）；conv_type/unread/status 等 <2^53 用 number。
// 字段名保持 Rust serde 的 snake_case（M2 DTO 冻结形状），前端按同名访问。

export interface ConnStateDto {
  state: string;
  attempt?: number;
}

export interface ConversationDto {
  conv_type: number;
  target: string;
  line: number;
}

export interface MessageContentDto {
  content_type: number;
  searchable_content: string;
  push_content: string;
  persist_flag: number;
}

export interface MsgReceivedDto {
  message_id: string;
  conversation: ConversationDto;
  from_user: string;
  content: MessageContentDto;
  server_timestamp: string;
  to_user: string;
  to: string[];
}

export interface MsgSentDto {
  message_id: string;
  timestamp: string;
}

export interface MsgFailedDto {
  message_id?: string;
  reason: string;
  code?: number;
}

export interface LogErrorDto {
  level: string;
  message: string;
}

export interface ConversationRowDto {
  conv_type: number;
  target: string;
  line: number;
  last_seq: string;
  last_message_id: string;
  last_from_user: string;
  last_content_type: number;
  last_summary: string;
  last_ts: string;
  unread: number;
  top: boolean;
  mute: boolean;
  read_seq: string;
  updated_at: string;
}

export interface StoredMessageDto {
  seq: string;
  message_id?: string;
  conversation: ConversationDto;
  from_user: string;
  to_user: string;
  content_type: number;
  searchable_content: string;
  push_content: string;
  persist_flag: number;
  server_ts: string;
  local_ts: string;
  status: number;
  error_code?: string;
  is_from_self: boolean;
  gap_before: boolean;
}

export interface HistoryPageDto {
  messages: StoredMessageDto[];
  has_more: boolean;
}

export interface UnreadDto {
  total: number;
}

export interface ProfileCountDto {
  users: number;
  groups: number;
}

export interface ProfileUpdatedDto {
  kind: string;
  ids: string[];
}

export interface IpcError {
  code: string;
  message: string;
}

export interface LoginReply {
  user_id: string;
  user_name: string;
}

export interface ConnectReply {
  last_active_time: string;
  server_time: string;
}

export interface SendTextReply {
  message_id: string;
  timestamp: string;
}

export interface AppStateDto {
  conn: ConnStateDto;
  version: string;
  self_user_id: string;
  data_dir: string;
  // WF-CUSTOM: G-4 非持久模式标志（Db::open 失败降级内存库时 true） [2026-12]
  degraded: boolean;
}

export interface LoginReplyDto {
  user_id: string;
  user_name: string;
  expires_ts: string;
}

export interface ProfileDto {
  kind: string;
  id: string;
  name: string;
  display_name: string;
  portrait: string;
  not_found: boolean;
  not_modified: boolean;
  display_name_or_id: string;
}

export interface ExportReply {
  path: string;
}

// 14 行 command 清单（DP3；get_profile/refresh_profile 同属一行，共 15 个命令名）。
export const COMMANDS = [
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
] as const;

// 8 个事件名（沿用 M2 ipc::events 常量表）。
export const EVENTS = {
  CONN_STATE: "conn/state",
  MSG_RECEIVED: "msg/received",
  MSG_SENT: "msg/sent",
  MSG_FAILED: "msg/failed",
  LOG_ERROR: "log/error",
  CONVERSATION_UPDATED: "conversation/updated",
  MSG_STORED: "msg/stored",
  PROFILE_UPDATED: "profile/updated",
} as const;
