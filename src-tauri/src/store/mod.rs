// WF-CUSTOM: store 模块入口（M1 内存凭据 + M2 SQLite 骨架/消息/会话领域结构） [M2-T11]
pub mod conversation;
pub mod cred;
pub mod db;
pub mod error;
pub mod message;
// WF-CUSTOM: M3-T20 单聊会话对端一次性历史修正 [M3-T20]
pub mod normalize;
pub mod outbox;
pub mod profile;
