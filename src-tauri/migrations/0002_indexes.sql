-- WF-CUSTOM: M2-T11 索引（消息分页/保留期清理/状态扫描/会话排序；forward-only） [M2-T11]
CREATE INDEX idx_msg_conv_seq ON messages(conv_type, target, line, seq DESC);
CREATE INDEX idx_msg_local_ts ON messages(local_ts);
CREATE INDEX idx_msg_status ON messages(status) WHERE status <> 1;
CREATE INDEX idx_conv_sort ON conversations(top DESC, last_ts DESC);
