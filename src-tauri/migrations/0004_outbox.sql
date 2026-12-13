-- WF-CUSTOM: M2-T16 发送队列元数据（retry_count；forward-only，已发布脚本不得修改） [M2-T16]
-- 边界：outbox 只存发送队列的附加元数据；消息本体仍在 messages（status/message_id/error_code）。
CREATE TABLE outbox (
  seq INTEGER PRIMARY KEY REFERENCES messages(seq) ON DELETE CASCADE,
  retry_count INTEGER NOT NULL DEFAULT 0
);
