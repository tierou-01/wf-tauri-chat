// WF-CUSTOM: pb 模块入口（protobuf wire + 野火报文结构体，禁 prost） [M1-A2]
// 字段号唯一权威：im-server/common/src/main/java/cn/wildfirechat/proto/WFCMessage.java
// 野火用 proto2：required 字段即使值为 0/空串也必须上线，否则服务端 parseFrom 抛
// "Message missing required fields" 并返回 code 2 (INVALID_DATA)。
pub mod msgs;
pub mod wire;

/// protobuf wire 层错误（文案不含任何机密值）
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PbError {
    #[error("varint 截断：缓冲区提前结束")]
    TruncatedVarint,
    #[error("varint 超过 64 位")]
    VarintOverflow,
    #[error("非法字段号 0")]
    FieldNumberZero,
    #[error("字段号超出 u32 范围: {0}")]
    FieldNumberTooLarge(u64),
    #[error("长度越界：字段声明长度超出缓冲区")]
    LengthOutOfRange,
    #[error("fixed 字段截断")]
    TruncatedFixed,
    #[error("不支持的 group wire type {0}")]
    GroupWireType(u8),
    #[error("未知 wire type {0}")]
    UnknownWireType(u8),
}
