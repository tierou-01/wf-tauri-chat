// WF-CUSTOM: 野火IM 会话内存态（M1 不建库；read_head 进程内推进） [M1-C1]
// 计划 §4 数据模型：SessionState{read_head,server_time,node_addr,node_port,conn}；
// ConnState 含 Kicked（ROFL 被踢下线）。M2 才落 SQLite，本模块只做进程内状态。
use std::fmt;

/// 连接状态（计划 §4；M1 内存态）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    /// 未连接
    Disconnected,
    /// 正在建立连接
    Connecting,
    /// 已连接（CONNACK code=0）
    Connected,
    /// 重连退避中（attempt 为第几次重连）
    Reconnecting { attempt: u32 },
    /// ROFL 被踢下线
    Kicked,
    /// 鉴权失败（token 过期/密钥不匹配）
    Unauthenticated,
}

impl fmt::Display for ConnState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnState::Disconnected => write!(f, "disconnected"),
            ConnState::Connecting => write!(f, "connecting"),
            ConnState::Connected => write!(f, "connected"),
            ConnState::Reconnecting { attempt } => write!(f, "reconnecting({attempt})"),
            ConnState::Kicked => write!(f, "kicked"),
            ConnState::Unauthenticated => write!(f, "unauthenticated"),
        }
    }
}

/// 会话内存态（M1 只存进程内；M2 建 meta/messages 表）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionState {
    /// 已拉取到的消息游标（u64 全链路；IPC 转 string）
    pub read_head: u64,
    /// 服务端时间（CONNACK 尾包 server_time）
    pub server_time: i64,
    /// 节点地址（CONNACK 尾包 node_addr）
    pub node_addr: String,
    /// 节点端口（CONNACK 尾包 node_port）
    pub node_port: u16,
    /// 当前连接状态
    pub conn: ConnState,
}

impl Default for SessionState {
    fn default() -> Self {
        Self {
            read_head: 0,
            server_time: 0,
            node_addr: String::new(),
            node_port: 0,
            conn: ConnState::Disconnected,
        }
    }
}
