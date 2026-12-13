-- WF-CUSTOM: M2-T15 资料缓存表（users/groups；forward-only，已发布脚本不得修改） [M2-T15]
-- conversations 表已在 0001_init.sql 建好（Batch D 交付），本脚本只追加资料缓存表与索引。
CREATE TABLE users (
  uid TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  display_name TEXT NOT NULL DEFAULT '',
  portrait TEXT NOT NULL DEFAULT '',
  gender INTEGER NOT NULL DEFAULT 0,
  user_type INTEGER NOT NULL DEFAULT 0,
  deleted INTEGER NOT NULL DEFAULT 0,
  update_dt INTEGER NOT NULL DEFAULT 0,
  fetched_at INTEGER NOT NULL DEFAULT 0,
  not_found INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE groups (
  group_id TEXT PRIMARY KEY,
  name TEXT NOT NULL DEFAULT '',
  portrait TEXT NOT NULL DEFAULT '',
  owner TEXT NOT NULL DEFAULT '',
  member_count INTEGER NOT NULL DEFAULT 0,
  group_type INTEGER NOT NULL DEFAULT 0,
  update_dt INTEGER NOT NULL DEFAULT 0,
  fetched_at INTEGER NOT NULL DEFAULT 0,
  not_found INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_users_fetched ON users(fetched_at);
CREATE INDEX idx_groups_fetched ON groups(fetched_at);
