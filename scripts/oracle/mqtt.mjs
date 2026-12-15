// WF-CUSTOM: 野火IM wf-tauri-chat golden 交叉验证 oracle（MQTT 3.1.1） [2026-12]
// 来源仓库：~/projects/wf-cli-chat/lib/mqtt.mjs（拷贝日期 2026-12-16，逐字节一致，sha256 见下）
// 用途：scripts/gen-golden.mjs 生成/校验 mqtt 黄金向量时的只读预言机；仅依赖 node:net / node:events 内置模块。
// 维护：本副本随仓库走，CI checkout 不依赖 wf-cli-chat；更新上游实现时需同步重拷并重跑 gen-golden --check。
// 上游文件 sha256：103edac22135e3610e9fa93208d60663d70087f786e1f5996fb344d6764f1aa1
// WF-CUSTOM: 自研 MQTT 3.1.1 客户端（零依赖）。
// 为什么不用现成库：野火 im-server 把 IM 请求的响应塞进了 PUBACK 的 payload、
// 并把 ConnectAckPayload 塞进 CONNACK 尾部（见 im-server 的
// io/netty/handler/codec/mqtt/MqttEncoder.java 与 ModifiedMqttPubAckMessage.java），
// 这不符合 MQTT 规范，标准库会把包判为 malformed 或丢掉响应体。
import net from 'node:net';
import { EventEmitter } from 'node:events';

const PKT = {
  CONNECT: 1, CONNACK: 2, PUBLISH: 3, PUBACK: 4, PUBREC: 5, PUBREL: 6,
  PUBCOMP: 7, SUBSCRIBE: 8, SUBACK: 9, UNSUBSCRIBE: 10, UNSUBACK: 11,
  PINGREQ: 12, PINGRESP: 13, DISCONNECT: 14,
};

function encodeLen(n) {
  const out = [];
  do {
    let b = n % 128;
    n = Math.floor(n / 128);
    if (n) b |= 0x80;
    out.push(b);
  } while (n);
  return Buffer.from(out);
}

function strBuf(s) {
  const b = Buffer.from(String(s), 'utf8');
  const o = Buffer.alloc(2 + b.length);
  o.writeUInt16BE(b.length, 0);
  b.copy(o, 2);
  return o;
}

export class MqttClient extends EventEmitter {
  constructor({ host, port, clientId, username, password, keepalive = 120, clean = true, will }) {
    super();
    this.host = host;
    this.port = port;
    this.clientId = clientId;
    this.username = username;
    this.password = password; // Buffer
    this.keepalive = keepalive;
    this.clean = clean;
    this.will = will;
    this.sock = null;
    this.connected = false;
    this.nextId = 1;
    this.pending = new Map(); // packetId -> {resolve, reject, timer}
    this.buf = Buffer.alloc(0);
    this.pingTimer = null;
    this.closedByUser = false;
  }

  _packetId() {
    const id = this.nextId;
    this.nextId = this.nextId >= 0xffff ? 1 : this.nextId + 1;
    return id;
  }

  connect(timeoutMs = 10000) {
    return new Promise((resolve, reject) => {
      const sock = net.createConnection({ host: this.host, port: this.port });
      this.sock = sock;
      sock.on('error', (err) => {
        if (!this.connected) reject(err);
        else this.emit('error', err);
      });

      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          sock.destroy();
          reject(new Error('等待 CONNACK 超时'));
        }
      }, timeoutMs);

      this.once('connack', (code, payload) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (code !== 0) {
          this.destroy();
          reject(new Error(`CONNACK 返回码 ${code}（4=密码错误 5=未授权 2=clientId 被拒 6/7=会话或版本问题）`));
          return;
        }
        this.connected = true;
        this._startPing();
        resolve(payload);
      });

      sock.on('data', (d) => this._onData(d));
      sock.on('close', () => {
        this.connected = false;
        this._stopPing();
        for (const { reject: r } of this.pending.values()) r(new Error('连接已关闭'));
        this.pending.clear();
        this.emit('close');
      });

      sock.on('connect', () => sock.write(this._encodeConnect()));
    });
  }

  _encodeConnect() {
    const vars = [];
    vars.push(strBuf('MQTT'));
    let flags = 0;
    if (this.username) flags |= 0x80;
    if (this.password) flags |= 0x40;
    if (this.will) {
      flags |= 0x04;
      flags |= (this.will.qos ?? 0) << 3;
      if (this.will.retain) flags |= 0x20;
    }
    if (this.clean) flags |= 0x02;
    const ka = Buffer.alloc(4);
    ka.writeUInt8(4, 0); // protocol level: 4 == MQTT 3.1.1
    ka.writeUInt8(flags, 1);
    ka.writeUInt16BE(this.keepalive, 2);
    vars.push(ka, strBuf(this.clientId));
    if (this.will) {
      vars.push(strBuf(this.will.topic), strBuf(this.will.payload ?? ''));
    }
    if (this.username) vars.push(strBuf(this.username));
    if (this.password) {
      const p = Buffer.isBuffer(this.password) ? this.password : Buffer.from(String(this.password), 'utf8');
      const pb = Buffer.alloc(2 + p.length);
      pb.writeUInt16BE(p.length, 0);
      p.copy(pb, 2);
      vars.push(pb);
    }
    const body = Buffer.concat(vars);
    return Buffer.concat([Buffer.from([PKT.CONNECT << 4]), encodeLen(body.length), body]);
  }

  _startPing() {
    this._stopPing();
    this.pingTimer = setInterval(() => {
      if (this.connected) this.send(PKT.PINGREQ, Buffer.alloc(0));
    }, Math.max(10, Math.floor(this.keepalive * 0.5)) * 1000);
    this.pingTimer.unref?.();
  }

  _stopPing() {
    if (this.pingTimer) clearInterval(this.pingTimer);
    this.pingTimer = null;
  }

  send(type, body, flags = 0) {
    if (!this.sock || this.sock.destroyed) throw new Error('MQTT 未连接');
    this.sock.write(Buffer.concat([Buffer.from([(type << 4) | flags]), encodeLen(body.length), body]));
  }

  /**
   * QoS1 发布。野火的服务端在 PUBACK 里回响应体，resolve 出该 payload（可能为 0 长度）。
   */
  publish(topic, payload, qos = 1, timeoutMs = 10000) {
    return new Promise((resolve, reject) => {
      if (!this.connected) return reject(new Error('MQTT 未连接'));
      const parts = [strBuf(topic)];
      let id = 0;
      if (qos > 0) {
        id = this._packetId();
        const b = Buffer.alloc(2);
        b.writeUInt16BE(id, 0);
        parts.push(b);
      }
      const body = Buffer.concat([...parts, Buffer.isBuffer(payload) ? payload : Buffer.from(payload)]);
      if (qos === 0) {
        this.send(PKT.PUBLISH, body);
        return resolve(Buffer.alloc(0));
      }
      const timer = setTimeout(() => {
        if (this.pending.delete(id)) reject(new Error(`topic ${topic} 等待 PUBACK 超时`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      });
      this.send(PKT.PUBLISH, body, (qos << 1));
    });
  }

  subscribe(topic, qos = 1) {
    // 社区版服务端推送是「按 clientId 直投」的（PersistentQueueMessageSender.sendPublish），
    // 不依赖订阅；这里保留 SUBSCRIBE 只是让连接更标准，便于抓包对比。
    const id = this._packetId();
    const body = Buffer.concat([
      (() => {
        const b = Buffer.alloc(2);
        b.writeUInt16BE(id, 0);
        return b;
      })(),
      strBuf(topic),
      Buffer.from([qos]),
    ]);
    this.send(PKT.SUBSCRIBE, body, 0x02);
    return Promise.resolve(id);
  }

  disconnect() {
    this.closedByUser = true;
    try {
      if (this.connected) this.send(PKT.DISCONNECT, Buffer.alloc(0));
    } catch {
      /* ignore */
    }
    this.destroy();
  }

  destroy() {
    this.connected = false;
    this._stopPing();
    if (this.sock) this.sock.destroy();
  }

  _onData(chunk) {
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
    for (;;) {
      if (this.buf.length < 2) return;
      let len = 0;
      let mul = 1;
      let pos = 1;
      let byte;
      do {
        if (pos >= this.buf.length) return; // 长度还没收全
        byte = this.buf[pos++];
        len += (byte & 0x7f) * mul;
        mul *= 128;
        if (mul > 128 * 128 * 128 * 128) {
          this.emit('error', new Error('MQTT 剩余长度字段非法'));
          this.destroy();
          return;
        }
      } while (byte & 0x80);
      if (this.buf.length < pos + len) return;

      const type = this.buf[0] >> 4;
      const flags = this.buf[0] & 0x0f;
      const body = this.buf.subarray(pos, pos + len);
      this.buf = this.buf.subarray(pos + len);
      try {
        this._handle(type, flags, body);
      } catch (e) {
        this.emit('error', e);
      }
    }
  }

  _handle(type, flags, body) {
    switch (type) {
      case PKT.CONNACK: {
        // 标准 CONNACK 是 2 字节；野火在尾部追加 ConnectAckPayload(protobuf)
        const sessionPresent = body.length > 0 ? (body[0] & 1) === 1 : false;
        const code = body.length > 1 ? body[1] : 0;
        this.emit('connack', code, { sessionPresent, payload: body.subarray(2) });
        break;
      }
      case PKT.PUBLISH: {
        const qos = (flags >> 1) & 3;
        const topicLen = body.readUInt16BE(0);
        const topic = body.subarray(2, 2 + topicLen).toString('utf8');
        let off = 2 + topicLen;
        let packetId = 0;
        if (qos > 0) {
          packetId = body.readUInt16BE(off);
          off += 2;
        }
        const payload = body.subarray(off);
        if (qos === 1) {
          const ack = Buffer.alloc(2);
          ack.writeUInt16BE(packetId, 0);
          this.send(PKT.PUBACK, ack);
        } else if (qos === 2) {
          const ack = Buffer.alloc(2);
          ack.writeUInt16BE(packetId, 0);
          this.send(PKT.PUBREC, ack);
        }
        this.emit('message', topic, payload);
        break;
      }
      case PKT.PUBACK:
      case PKT.PUBREC:
      case PKT.PUBREL:
      case PKT.PUBCOMP: {
        if (body.length < 2) {
          this.emit('error', new Error('ACK 包缺少 messageId'));
          return;
        }
        const id = body.readUInt16BE(0);
        const extra = body.subarray(2); // 野火：IM 响应体在这里
        if (type === PKT.PUBREL) {
          const ack = Buffer.alloc(2);
          ack.writeUInt16BE(id, 0);
          this.send(PKT.PUBCOMP, ack);
          return;
        }
        const p = this.pending.get(id);
        if (p) {
          this.pending.delete(id);
          p.resolve(extra);
        } else {
          this.emit('stray', type, id, extra);
        }
        break;
      }
      case PKT.SUBACK: {
        this.emit('suback', body.readUInt16BE(0), Array.from(body.subarray(2)));
        break;
      }
      case PKT.UNSUBACK:
        this.emit('unsuback', body.readUInt16BE(0));
        break;
      case PKT.PINGRESP:
        this.emit('pingresp');
        break;
      case PKT.DISCONNECT:
        this.emit('serverdisconnect');
        break;
      default:
        this.emit('unknown', type, body);
    }
  }
}
