// WF-CUSTOM: MQTT 流式帧解码（处理粘包/分片，纯函数无 IO） [M1-A2]
// 设计要点：
//   - 缓冲区只保留未成帧的字节，push 返回本次已解出的全部结果；
//   - 剩余长度最多 4 字节，第 5 个续行字节即判 Err 并丢弃该帧头（可继续解析后续字节）；
//   - 帧体解析失败时丢弃整帧并继续，保证「逐字节喂入」与「一次性喂入」结果序列一致。
use crate::mqtt::MqttError;
use crate::mqtt::packet::{
    ConnAck, Connect, Packet, PubAck, PubRel, Publish, SubAck, Subscribe, UnsubAck, Unsubscribe,
    Will,
};

/// 流式解码器：push 任意切片，返回已完成的帧
#[derive(Debug, Default)]
pub struct Decoder {
    buf: Vec<u8>,
}

impl Decoder {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// 当前未成帧的缓冲字节数（用于断言读循环不空转）
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// 喂入一段字节，返回本次解出的帧（可能为空）
    pub fn push(&mut self, chunk: &[u8]) -> Vec<Result<Packet, MqttError>> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        'parse: loop {
            if self.buf.len() < 2 {
                break;
            }
            // 解析剩余长度（最多 4 字节）
            let mut len: u32 = 0;
            let mut mul: u32 = 1;
            let mut pos = 1usize;
            let mut byte;
            loop {
                if pos >= self.buf.len() {
                    return out; // 长度字段还没收全
                }
                byte = self.buf[pos];
                pos += 1;
                len = len.wrapping_add(((byte & 0x7f) as u32).wrapping_mul(mul));
                if byte & 0x80 == 0 {
                    break;
                }
                if pos >= 5 {
                    // WF-CUSTOM: 畸形帧丢弃后继续解析剩余缓冲，保持一次性/逐字节喂入全等 [F1]
                    // 已读 4 个长度字节仍续行：非法，丢弃帧头与已读长度字节，
                    // 然后 continue 外层解析循环（而非提前 return），避免同 chunk 后续合法帧滞留。
                    out.push(Err(MqttError::RemainingLengthTooLong));
                    self.buf.drain(0..pos);
                    continue 'parse;
                }
                mul = mul.wrapping_mul(128);
            }
            let total = pos + len as usize;
            if self.buf.len() < total {
                return out; // 帧体还没收全
            }
            let header = self.buf[0];
            let body = self.buf[pos..total].to_vec();
            self.buf.drain(0..total);
            out.push(parse_frame(header, &body));
        }
        out
    }
}

fn parse_frame(header: u8, body: &[u8]) -> Result<Packet, MqttError> {
    let ptype = header >> 4;
    let flags = header & 0x0f;
    match ptype {
        1 => parse_connect(body),
        2 => parse_connack(body),
        3 => parse_publish(flags, body),
        4 => Ok(Packet::PubAck(parse_ack(body)?)),
        5 => Ok(Packet::PubRec(parse_ack(body)?)),
        6 => {
            if flags != 0x02 {
                return Err(MqttError::InvalidFlags(ptype, flags));
            }
            Ok(Packet::PubRel(parse_pubrel(body)?))
        }
        7 => Ok(Packet::PubComp(parse_ack(body)?)),
        8 => parse_subscribe(body),
        9 => parse_suback(body),
        10 => parse_unsubscribe(body),
        11 => parse_unsuback(body),
        12 => Ok(Packet::PingReq),
        13 => Ok(Packet::PingResp),
        14 => Ok(Packet::Disconnect),
        _ => Err(MqttError::UnknownPacketType(ptype)),
    }
}

fn parse_connect(body: &[u8]) -> Result<Packet, MqttError> {
    let mut r = Reader::new(body);
    let proto = r.read_string()?;
    if proto != "MQTT" {
        return Err(MqttError::InvalidProtocolName);
    }
    let level = r.read_u8()?;
    if level != 4 {
        return Err(MqttError::InvalidProtocolLevel(level));
    }
    let flags = r.read_u8()?;
    let keepalive = r.read_u16()?;
    let client_id = r.read_string()?;
    let will = if flags & 0x04 != 0 {
        let topic = r.read_string()?;
        let payload = r.read_bytes()?;
        Some(Will {
            topic,
            payload,
            qos: (flags >> 3) & 0x03,
            retain: flags & 0x20 != 0,
        })
    } else {
        None
    };
    let username = if flags & 0x80 != 0 {
        Some(r.read_string()?)
    } else {
        None
    };
    let password = if flags & 0x40 != 0 {
        Some(r.read_bytes()?)
    } else {
        None
    };
    Ok(Packet::Connect(Connect {
        client_id,
        username,
        password,
        keepalive,
        clean_session: flags & 0x02 != 0,
        will,
    }))
}

fn parse_connack(body: &[u8]) -> Result<Packet, MqttError> {
    if body.len() < 2 {
        return Err(MqttError::ShortConnAck);
    }
    Ok(Packet::ConnAck(ConnAck {
        ack_flags: body[0],
        code: body[1],
        payload: body[2..].to_vec(),
    }))
}

fn parse_publish(flags: u8, body: &[u8]) -> Result<Packet, MqttError> {
    let mut r = Reader::new(body);
    let topic = r.read_string()?;
    let qos = (flags >> 1) & 0x03;
    let packet_id = if qos > 0 { Some(r.read_u16()?) } else { None };
    Ok(Packet::Publish(Publish {
        topic,
        packet_id,
        payload: r.remaining().to_vec(),
        qos,
        dup: flags & 0x08 != 0,
        retain: flags & 0x01 != 0,
    }))
}

fn parse_ack(body: &[u8]) -> Result<PubAck, MqttError> {
    if body.len() < 2 {
        return Err(MqttError::ShortAck);
    }
    Ok(PubAck {
        packet_id: u16::from_be_bytes([body[0], body[1]]),
        extra: body[2..].to_vec(),
    })
}

fn parse_pubrel(body: &[u8]) -> Result<PubRel, MqttError> {
    if body.len() < 2 {
        return Err(MqttError::ShortAck);
    }
    Ok(PubRel {
        packet_id: u16::from_be_bytes([body[0], body[1]]),
    })
}

fn parse_subscribe(body: &[u8]) -> Result<Packet, MqttError> {
    let mut r = Reader::new(body);
    let packet_id = r.read_u16()?;
    let topic = r.read_string()?;
    let qos = r.read_u8()?;
    Ok(Packet::Subscribe(Subscribe {
        packet_id,
        topic,
        qos,
    }))
}

fn parse_suback(body: &[u8]) -> Result<Packet, MqttError> {
    if body.len() < 2 {
        return Err(MqttError::ShortAck);
    }
    Ok(Packet::SubAck(SubAck {
        packet_id: u16::from_be_bytes([body[0], body[1]]),
        codes: body[2..].to_vec(),
    }))
}

fn parse_unsubscribe(body: &[u8]) -> Result<Packet, MqttError> {
    let mut r = Reader::new(body);
    let packet_id = r.read_u16()?;
    let topic = r.read_string()?;
    Ok(Packet::Unsubscribe(Unsubscribe { packet_id, topic }))
}

fn parse_unsuback(body: &[u8]) -> Result<Packet, MqttError> {
    if body.len() < 2 {
        return Err(MqttError::ShortAck);
    }
    Ok(Packet::UnsubAck(UnsubAck {
        packet_id: u16::from_be_bytes([body[0], body[1]]),
    }))
}

/// 帧体顺序读取器（越界一律 Err，不 panic）
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, MqttError> {
        if self.pos >= self.buf.len() {
            return Err(MqttError::Truncated);
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn read_u16(&mut self) -> Result<u16, MqttError> {
        if self.pos + 2 > self.buf.len() {
            return Err(MqttError::Truncated);
        }
        let v = u16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, MqttError> {
        let n = self.read_u16()? as usize;
        if self.pos + n > self.buf.len() {
            return Err(MqttError::Truncated);
        }
        let v = self.buf[self.pos..self.pos + n].to_vec();
        self.pos += n;
        Ok(v)
    }

    fn read_string(&mut self) -> Result<String, MqttError> {
        let b = self.read_bytes()?;
        String::from_utf8(b).map_err(|_| MqttError::InvalidUtf8)
    }

    fn remaining(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }
}
