// WF-CUSTOM: protobuf wire 编解码（proto2 required 强制上线） [M1-A2]
// 语义对齐 wf-cli-chat/lib/pb.mjs 实测：
//   - varint/string 在值为 0/空串时不上线（optional 语义）；
//   - varint_req/string_req 无论值是否为 0/空串都上线（proto2 required 语义）；
//   - bytes 只要调用就上线（空 buffer 也上线），message 永远上线（空子报文也上线）。
use crate::pb::PbError;

/// wire type：varint
pub const WIRE_VARINT: u8 = 0;
/// wire type：64 位定长
pub const WIRE_FIXED64: u8 = 1;
/// wire type：长度前缀字节串
pub const WIRE_BYTES: u8 = 2;
/// wire type：32 位定长
pub const WIRE_FIXED32: u8 = 5;

/// 字段值（按 wire type 区分）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldValue {
    Varint(u64),
    Fixed64(u64),
    Bytes(Vec<u8>),
    Fixed32(u32),
}

/// 解出的单个字段
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub no: u32,
    pub wire: u8,
    pub value: FieldValue,
}

impl Field {
    /// varint 字段值（非 varint 返回 None）
    pub fn as_varint(&self) -> Option<u64> {
        match self.value {
            FieldValue::Varint(v) => Some(v),
            _ => None,
        }
    }

    /// 长度前缀字段的原始字节（非 bytes 返回 None）
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match &self.value {
            FieldValue::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    /// 长度前缀字段按 UTF-8 解释（非法 UTF-8 用替换字符，对齐预言机 toString('utf8')）
    pub fn as_str(&self) -> Option<String> {
        self.as_bytes()
            .map(|b| String::from_utf8_lossy(b).into_owned())
    }
}

/// protobuf 写入器（链式调用，finish 取字节）
#[derive(Debug, Default, Clone)]
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// optional varint：值为 0 时不上线
    pub fn varint(&mut self, no: u32, value: u64) -> &mut Self {
        if value != 0 {
            self.tag(no, WIRE_VARINT);
            self.raw_varint(value);
        }
        self
    }

    /// required varint：即使值为 0 也必须上线（proto2 required）
    pub fn varint_req(&mut self, no: u32, value: u64) -> &mut Self {
        self.tag(no, WIRE_VARINT);
        self.raw_varint(value);
        self
    }

    /// optional string：空串不上线
    pub fn string(&mut self, no: u32, s: &str) -> &mut Self {
        if !s.is_empty() {
            self.bytes(no, s.as_bytes());
        }
        self
    }

    /// required string：即使空串也必须上线（proto2 required）
    pub fn string_req(&mut self, no: u32, s: &str) -> &mut Self {
        self.bytes(no, s.as_bytes());
        self
    }

    /// 长度前缀字节串：调用即上线（空串也上线）
    pub fn bytes(&mut self, no: u32, b: &[u8]) -> &mut Self {
        self.tag(no, WIRE_BYTES);
        self.raw_varint(b.len() as u64);
        self.buf.extend_from_slice(b);
        self
    }

    /// 嵌套报文：永远上线（空子报文也上线，required message 语义）
    pub fn message(&mut self, no: u32, w: Writer) -> &mut Self {
        let body = w.finish();
        self.bytes(no, &body)
    }

    /// 取最终字节
    pub fn finish(self) -> Vec<u8> {
        self.buf
    }

    /// 借用当前字节（未 finish 时用于断言）
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    fn tag(&mut self, no: u32, wire: u8) {
        self.raw_varint(((no as u64) << 3) | wire as u64);
    }

    fn raw_varint(&mut self, mut v: u64) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                self.buf.push(b | 0x80);
            } else {
                self.buf.push(b);
                break;
            }
        }
    }
}

/// 解包成字段列表；截断 / wire type 3|4 / 字段号 0 / 长度越界均返回 Err（不 panic）
pub fn read_fields(buf: &[u8]) -> Result<Vec<Field>, PbError> {
    let mut fields = Vec::new();
    let mut p = 0usize;
    while p < buf.len() {
        let key = read_varint(buf, &mut p)?;
        let no = key >> 3;
        let wire = (key & 7) as u8;
        if no == 0 {
            return Err(PbError::FieldNumberZero);
        }
        if no > u32::MAX as u64 {
            return Err(PbError::FieldNumberTooLarge(no));
        }
        let no = no as u32;
        let value = match wire {
            WIRE_VARINT => FieldValue::Varint(read_varint(buf, &mut p)?),
            WIRE_BYTES => {
                let len = read_varint(buf, &mut p)?;
                let len = usize::try_from(len).map_err(|_| PbError::LengthOutOfRange)?;
                let end = p.checked_add(len).ok_or(PbError::LengthOutOfRange)?;
                if end > buf.len() {
                    return Err(PbError::LengthOutOfRange);
                }
                let v = buf[p..end].to_vec();
                p = end;
                FieldValue::Bytes(v)
            }
            WIRE_FIXED32 => {
                if p + 4 > buf.len() {
                    return Err(PbError::TruncatedFixed);
                }
                let v = u32::from_le_bytes([buf[p], buf[p + 1], buf[p + 2], buf[p + 3]]);
                p += 4;
                FieldValue::Fixed32(v)
            }
            WIRE_FIXED64 => {
                if p + 8 > buf.len() {
                    return Err(PbError::TruncatedFixed);
                }
                let mut b = [0u8; 8];
                b.copy_from_slice(&buf[p..p + 8]);
                p += 8;
                FieldValue::Fixed64(u64::from_le_bytes(b))
            }
            3 | 4 => return Err(PbError::GroupWireType(wire)),
            other => return Err(PbError::UnknownWireType(other)),
        };
        fields.push(Field { no, wire, value });
    }
    Ok(fields)
}

/// 读一个 varint（最多 10 字节，超长/截断均 Err）
fn read_varint(buf: &[u8], p: &mut usize) -> Result<u64, PbError> {
    let mut result = 0u64;
    let mut shift = 0u32;
    let mut count = 0u32;
    loop {
        if *p >= buf.len() {
            return Err(PbError::TruncatedVarint);
        }
        let b = buf[*p];
        *p += 1;
        count += 1;
        if count > 10 {
            return Err(PbError::VarintOverflow);
        }
        if shift == 63 && (b & 0x7e) != 0 {
            // 第 10 个字节只有最低位能落在 bit63，其余位溢出
            return Err(PbError::VarintOverflow);
        }
        result |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err(PbError::VarintOverflow);
        }
    }
}
