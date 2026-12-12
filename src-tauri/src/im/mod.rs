// WF-CUSTOM: im 模块入口（鉴权编排、topic 请求-响应配对、连接编排） [M1-B2]
// Batch C（push/pull/send）按计划延后，本批次只交付 T6。
pub mod auth;
pub mod error;
pub mod session;
