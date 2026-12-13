-- WF-CUSTOM: M2-T11 初始表结构（meta/messages/conversations；forward-only，已发布脚本不得修改） [M2-T11]
CREATE TABLE meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE messages (
  seq              INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id       INTEGER UNIQUE,
  conv_type        INTEGER NOT NULL,
  target           TEXT    NOT NULL,
  line             INTEGER NOT NULL,
  from_user        TEXT    NOT NULL,
  to_user          TEXT    NOT NULL DEFAULT '',
  content_type     INTEGER NOT NULL,
  searchable       TEXT    NOT NULL DEFAULT '',
  push_content     TEXT    NOT NULL DEFAULT '',
  raw_content      BLOB,
  persist_flag     INTEGER NOT NULL DEFAULT 3,
  server_ts        INTEGER NOT NULL DEFAULT 0,
  local_ts         INTEGER NOT NULL,
  status           INTEGER NOT NULL DEFAULT 1,
  error_code       TEXT,
  is_from_self     INTEGER NOT NULL DEFAULT 0,
  gap_before       INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE conversations (
  conv_type INTEGER NOT NULL,
  target TEXT NOT NULL,
  line INTEGER NOT NULL,
  last_seq INTEGER NOT NULL DEFAULT 0,
  last_message_id INTEGER NOT NULL DEFAULT 0,
  last_from_user TEXT NOT NULL DEFAULT '',
  last_content_type INTEGER NOT NULL DEFAULT 0,
  last_summary TEXT NOT NULL DEFAULT '',
  last_ts INTEGER NOT NULL DEFAULT 0,
  unread INTEGER NOT NULL DEFAULT 0,
  top INTEGER NOT NULL DEFAULT 0,
  mute INTEGER NOT NULL DEFAULT 0,
  read_seq INTEGER NOT NULL DEFAULT 0,
  updated_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (conv_type, target, line)
);
