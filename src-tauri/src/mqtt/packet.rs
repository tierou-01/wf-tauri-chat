// WF-CUSTOM: MQTT 3.1.1 帧编码（纯函数，无 async/IO） [M1-A2]
// 对齐 wf-cli-chat/lib/mqtt.mjs 实测：
//   - CONNECT：protocol level=4、flags=0xC2（username+password+clean_session）、
//     clientId/username/password 顺序，password 为原始密文字节（非 base64）；
//   - CONNACK：body[0]=ack flags、body[1]=code、body[2..]=野火 ConnectAckPayload 尾包；
//   - PUBACK/PUBREC/PUBCOMP：body[2..] 为野火响应体（extra），0 长也保留；
//   - PUBLISH QoS1：flags=0x02（qos<<1）。
use crate::mqtt::MqttError;

/// MQTT 剩余长度上限（4 字节 varint 的最大值）
pub const MAX_REMAINING_LEN: u32 = 268_435_455;

/// 遗嘱报文（CONNECT flags 的 will 位）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Will {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
}

/// CONNECT 报文
#[derive(Clone, PartialEq, Eq)]
pub struct Connect {
    pub client_id: String,
    pub username: Option<String>,
    /// 原始密文字节（AES 密文，非 base64）
    pub password: Option<Vec<u8>>,
    pub keepalive: u16,
    pub clean_session: bool,
    pub will: Option<Will>,
}

impl std::fmt::Debug for Connect {
    /// WF-CUSTOM: 手写脱敏 Debug，password 固定 "***"，避免 {:?} 泄漏 AES 密文字节 [B3]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connect")
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &"***")
            .field("keepalive", &self.keepalive)
            .field("clean_session", &self.clean_session)
            .field("will", &self.will)
            .finish()
    }
}

/// CONNACK 报文（保留野火尾包）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnAck {
    /// body[0]：ack flags（bit0 = session present）
    pub ack_flags: u8,
    /// body[1]：返回码
    pub code: u8,
    /// body[2..]：野火 ConnectAckPayload（protobuf）
    pub payload: Vec<u8>,
}

impl ConnAck {
    pub fn session_present(&self) -> bool {
        self.ack_flags & 1 == 1
    }
}

/// PUBLISH 报文
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    pub topic: String,
    pub packet_id: Option<u16>,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub dup: bool,
    pub retain: bool,
}

/// PUBACK/PUBREC/PUBCOMP 报文（extra 为野火响应体）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubAck {
    pub packet_id: u16,
    pub extra: Vec<u8>,
}

/// PUBREL 报文（仅 packetId）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubRel {
    pub packet_id: u16,
}

/// SUBSCRIBE 报文
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscribe {
    pub packet_id: u16,
    pub topic: String,
    pub qos: u8,
}

/// SUBACK 报文
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubAck {
    pub packet_id: u16,
    pub codes: Vec<u8>,
}

/// UNSUBSCRIBE 报文
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsubscribe {
    pub packet_id: u16,
    pub topic: String,
}

/// UNSUBACK 报文
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubAck {
    pub packet_id: u16,
}

/// M1 帧层报文集合（覆盖预言机涉及的全部类型）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Packet {
    Connect(Connect),
    ConnAck(ConnAck),
    Publish(Publish),
    PubAck(PubAck),
    PubRec(PubAck),
    PubRel(PubRel),
    PubComp(PubAck),
    Subscribe(Subscribe),
    SubAck(SubAck),
    Unsubscribe(Unsubscribe),
    UnsubAck(UnsubAck),
    PingReq,
    PingResp,
    Disconnect,
}

impl Packet {
    /// 报文类型名（错误文案只用类型名，避免整包 Debug 泄漏 payload/凭据） [B3]
    pub fn type_name(&self) -> &'static str {
        match self {
            Packet::Connect(_) => "CONNECT",
            Packet::ConnAck(_) => "CONNACK",
            Packet::Publish(_) => "PUBLISH",
            Packet::PubAck(_) => "PUBACK",
            Packet::PubRec(_) => "PUBREC",
            Packet::PubRel(_) => "PUBREL",
            Packet::PubComp(_) => "PUBCOMP",
            Packet::Subscribe(_) => "SUBSCRIBE",
            Packet::SubAck(_) => "SUBACK",
            Packet::Unsubscribe(_) => "UNSUBSCRIBE",
            Packet::UnsubAck(_) => "UNSUBACK",
            Packet::PingReq => "PINGREQ",
            Packet::PingResp => "PINGRESP",
            Packet::Disconnect => "DISCONNECT",
        }
    }
}

/// 编码一个完整帧（header + 剩余长度 + body）
pub fn encode(packet: &Packet) -> Vec<u8> {
    let (header, body) = encode_parts(packet);
    let mut out = Vec::with_capacity(1 + 4 + body.len());
    out.push(header);
    out.extend_from_slice(&encode_len_bytes(body.len() as u32));
    out.extend_from_slice(&body);
    out
}

/// 编码剩余长度字段；超过 4 字节上限返回 Err
pub fn encode_len(n: u32) -> Result<Vec<u8>, MqttError> {
    if n > MAX_REMAINING_LEN {
        return Err(MqttError::RemainingLengthTooLarge(n));
    }
    Ok(encode_len_bytes(n))
}

fn encode_len_bytes(mut n: u32) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n != 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
    out
}

fn encode_parts(packet: &Packet) -> (u8, Vec<u8>) {
    match packet {
        Packet::Connect(c) => (0x10, encode_connect_body(c)),
        Packet::ConnAck(a) => {
            let mut body = Vec::with_capacity(2 + a.payload.len());
            body.push(a.ack_flags);
            body.push(a.code);
            body.extend_from_slice(&a.payload);
            (0x20, body)
        }
        Packet::Publish(p) => {
            let mut body = Vec::new();
            push_string(&mut body, &p.topic);
            if p.qos > 0 {
                let id = p.packet_id.unwrap_or(0);
                body.extend_from_slice(&id.to_be_bytes());
            }
            body.extend_from_slice(&p.payload);
            let mut header = 0x30u8;
            if p.dup {
                header |= 0x08;
            }
            header |= (p.qos & 0x03) << 1;
            if p.retain {
                header |= 0x01;
            }
            (header, body)
        }
        Packet::PubAck(a) => (0x40, encode_ack_body(a)),
        Packet::PubRec(a) => (0x50, encode_ack_body(a)),
        Packet::PubRel(r) => (0x62, r.packet_id.to_be_bytes().to_vec()),
        Packet::PubComp(a) => (0x70, encode_ack_body(a)),
        Packet::Subscribe(s) => {
            let mut body = Vec::new();
            body.extend_from_slice(&s.packet_id.to_be_bytes());
            push_string(&mut body, &s.topic);
            body.push(s.qos);
            (0x82, body)
        }
        Packet::SubAck(s) => {
            let mut body = Vec::with_capacity(2 + s.codes.len());
            body.extend_from_slice(&s.packet_id.to_be_bytes());
            body.extend_from_slice(&s.codes);
            (0x90, body)
        }
        Packet::Unsubscribe(u) => {
            let mut body = Vec::new();
            body.extend_from_slice(&u.packet_id.to_be_bytes());
            push_string(&mut body, &u.topic);
            (0xA2, body)
        }
        Packet::UnsubAck(u) => (0xB0, u.packet_id.to_be_bytes().to_vec()),
        Packet::PingReq => (0xC0, Vec::new()),
        Packet::PingResp => (0xD0, Vec::new()),
        Packet::Disconnect => (0xE0, Vec::new()),
    }
}

fn encode_connect_body(c: &Connect) -> Vec<u8> {
    let mut body = Vec::new();
    push_string(&mut body, "MQTT");
    let mut flags = 0u8;
    if c.username.is_some() {
        flags |= 0x80;
    }
    if c.password.is_some() {
        flags |= 0x40;
    }
    if let Some(will) = &c.will {
        flags |= 0x04;
        flags |= (will.qos & 0x03) << 3;
        if will.retain {
            flags |= 0x20;
        }
    }
    if c.clean_session {
        flags |= 0x02;
    }
    body.push(4); // protocol level: 4 == MQTT 3.1.1
    body.push(flags);
    body.extend_from_slice(&c.keepalive.to_be_bytes());
    push_string(&mut body, &c.client_id);
    if let Some(will) = &c.will {
        push_string(&mut body, &will.topic);
        push_bytes(&mut body, &will.payload);
    }
    if let Some(u) = &c.username {
        push_string(&mut body, u);
    }
    if let Some(p) = &c.password {
        push_bytes(&mut body, p);
    }
    body
}

fn encode_ack_body(a: &PubAck) -> Vec<u8> {
    let mut body = Vec::with_capacity(2 + a.extra.len());
    body.extend_from_slice(&a.packet_id.to_be_bytes());
    body.extend_from_slice(&a.extra);
    body
}

fn push_string(out: &mut Vec<u8>, s: &str) {
    push_bytes(out, s.as_bytes());
}

fn push_bytes(out: &mut Vec<u8>, b: &[u8]) {
    let len = b.len() as u16;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(b);
}

/// packetId 分配器：1..=0xffff，0xffff 之后回绕到 1（对齐预言机 _packetId）
#[derive(Debug, Clone)]
pub struct PacketIdAllocator {
    next: u16,
}

impl PacketIdAllocator {
    pub fn new() -> Self {
        Self { next: 1 }
    }

    /// 分配 packetId：回绕扫描并跳过 `in_use` 判定为占用的 id（如 Pending 表中未完成
    /// PUBACK 的 id）；1..=0xffff 全部占用时返回 `MqttError::PacketIdExhausted`。 [B2]
    pub fn next_id<F>(&mut self, in_use: F) -> Result<u16, MqttError>
    where
        F: Fn(u16) -> bool,
    {
        let mut candidate = self.next;
        for _ in 0..0xffff {
            let id = candidate;
            // WF-CUSTOM: u16 上界即 0xffff，`>= 0xffff` 与 `== 0xffff` 等价（clippy
            // absurd_extreme_comparisons）；回绕语义不变。 [2026-12]
            candidate = if candidate == 0xffff {
                1
            } else {
                candidate + 1
            };
            if !in_use(id) {
                self.next = candidate;
                return Ok(id);
            }
        }
        Err(MqttError::PacketIdExhausted)
    }
}

impl Default for PacketIdAllocator {
    fn default() -> Self {
        Self::new()
    }
}
