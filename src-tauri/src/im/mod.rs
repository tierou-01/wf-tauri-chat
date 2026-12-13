// WF-CUSTOM: im 模块入口（鉴权编排、topic 请求-响应配对、推送分发、拉取、发送） [M1-C1]
// Batch C1 交付 T7：push/pull/send + SessionState/ConnState（M1 内存态）。
pub mod auth;
pub mod clock;
// WF-CUSTOM: M3-T20 单聊会话对端归一纯函数模块 [M3-T20]
pub mod convkey;
pub mod engine;
pub mod error;
pub mod profile;
pub mod profile_msgs;
pub mod pull;
pub mod push;
pub mod send;
pub mod session;
pub mod state;
