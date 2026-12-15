// WF-CUSTOM: MQTT TCP 传输层（tokio），读循环 await 不忙等 [M1-B1]
// 职责边界：只认 bytes（帧层 Packet），不碰业务 topic / AES / protobuf。
// 读半与写半分离：读循环独占 OwnedReadHalf，写半由会话层用异步锁串行化。
use std::collections::VecDeque;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::mqtt::MqttError;
use crate::mqtt::codec::Decoder;
use crate::mqtt::packet::{Packet, encode};

/// 单次 TCP 读取的缓冲区大小（字节）
pub const READ_CHUNK_BYTES: usize = 4096;

/// TCP 传输连接（读写两半 + 流式解码器）
pub struct Transport {
    reader: TransportReader,
    writer: TransportWriter,
}

impl Transport {
    /// 建立 TCP 连接（带超时；超时映射 MqttError::Timeout）。
    pub async fn connect(host: &str, port: u16, timeout: Duration) -> Result<Self, MqttError> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect((host, port)))
            .await
            .map_err(|_| MqttError::Timeout)?
            .map_err(|e| MqttError::Io(e.to_string()))?;
        // 交互式 IM 客户端：关闭 Nagle，降低小包延迟（失败不影响协议语义）
        let _ = stream.set_nodelay(true);
        let (read_half, write_half) = stream.into_split();
        Ok(Self {
            reader: TransportReader::new(read_half),
            writer: TransportWriter::new(write_half),
        })
    }

    /// 拆出读半/写半，供会话层分别持有。
    pub fn split(self) -> (TransportReader, TransportWriter) {
        (self.reader, self.writer)
    }
}

/// 读半：流式解码 + 带超时的单帧读取
pub struct TransportReader {
    reader: OwnedReadHalf,
    decoder: Decoder,
    ready: VecDeque<Result<Packet, MqttError>>,
    buf: Vec<u8>,
}

impl TransportReader {
    fn new(reader: OwnedReadHalf) -> Self {
        Self {
            reader,
            decoder: Decoder::new(),
            ready: VecDeque::new(),
            buf: vec![0u8; READ_CHUNK_BYTES],
        }
    }

    /// 读取下一个完整帧；无数据时 await（不忙等）。
    pub async fn read_packet(&mut self) -> Result<Packet, MqttError> {
        loop {
            if let Some(frame) = self.ready.pop_front() {
                return frame;
            }
            let n = self
                .reader
                .read(&mut self.buf)
                .await
                .map_err(|e| MqttError::Io(e.to_string()))?;
            if n == 0 {
                return Err(MqttError::Closed);
            }
            self.ready.extend(self.decoder.push(&self.buf[..n]));
        }
    }

    /// 带超时的单帧读取（CONNECT 阶段等待 CONNACK / 测试用）。
    pub async fn read_packet_timeout(&mut self, timeout: Duration) -> Result<Packet, MqttError> {
        tokio::time::timeout(timeout, self.read_packet())
            .await
            .map_err(|_| MqttError::Timeout)?
    }
}

/// 写半：帧编码 + 整帧写出
pub struct TransportWriter {
    writer: OwnedWriteHalf,
}

impl TransportWriter {
    fn new(writer: OwnedWriteHalf) -> Self {
        Self { writer }
    }

    /// 编码并写出一个完整帧。
    pub async fn write_packet(&mut self, packet: &Packet) -> Result<(), MqttError> {
        let bytes = encode(packet);
        self.writer
            .write_all(&bytes)
            .await
            .map_err(|e| MqttError::Io(e.to_string()))
    }

    /// 关闭写半（发送 DISCONNECT 后调用）。
    pub async fn shutdown(&mut self) -> Result<(), MqttError> {
        self.writer
            .shutdown()
            .await
            .map_err(|e| MqttError::Io(e.to_string()))
    }
}
