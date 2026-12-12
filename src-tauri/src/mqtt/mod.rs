// WF-CUSTOM: mqtt 模块入口（帧编解码纯函数层 + TCP 传输/会话状态机，禁 rumqttc） [M1-A2]
// 为什么自研：野火 im-server 把 IM 响应塞进 PUBACK payload、把 ConnectAckPayload
// 塞进 CONNACK 尾部，标准库会判 malformed 或丢响应体（见 im-server MqttEncoder.java）。
pub mod client;
pub mod codec;
pub mod packet;
pub mod transport;

/// MQTT 帧层错误（文案不含任何机密值）
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MqttError {
    #[error("剩余长度超过 MQTT 上限 268435455: {0}")]
    RemainingLengthTooLarge(u32),
    #[error("剩余长度字段超过 4 字节")]
    RemainingLengthTooLong,
    #[error("帧不完整：缓冲区提前结束")]
    Truncated,
    #[error("未知报文类型 {0}")]
    UnknownPacketType(u8),
    #[error("报文头 flags 非法: type={0} flags={1}")]
    InvalidFlags(u8, u8),
    #[error("协议名不是 MQTT")]
    InvalidProtocolName,
    #[error("协议级别不是 4（MQTT 3.1.1）: {0}")]
    InvalidProtocolLevel(u8),
    #[error("UTF-8 非法")]
    InvalidUtf8,
    #[error("CONNACK 长度不足 2 字节")]
    ShortConnAck,
    #[error("ACK 包缺少 packetId")]
    ShortAck,
    // WF-CUSTOM: packetId 空间耗尽（Pending 表占满 1..=0xffff） [B2]
    #[error("packetId 空间耗尽（Pending 表已满）")]
    PacketIdExhausted,
    // WF-CUSTOM: T5 传输层错误（IO/超时/对端关闭），文案不含地址与凭据 [M1-B1]
    #[error("TCP 传输错误: {0}")]
    Io(String),
    #[error("等待报文超时")]
    Timeout,
    #[error("连接已被对端关闭")]
    Closed,
}
