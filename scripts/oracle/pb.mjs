// WF-CUSTOM: 野火IM wf-tauri-chat golden 交叉验证 oracle（protobuf wire） [2026-12]
// 来源仓库：~/projects/wf-cli-chat/lib/pb.mjs（拷贝日期 2026-12-16，逐字节一致，sha256 见下）
// 用途：scripts/gen-golden.mjs 生成/校验 pb 黄金向量时的只读预言机；零第三方依赖（纯 JS）。
// 维护：本副本随仓库走，CI checkout 不依赖 wf-cli-chat；更新上游实现时需同步重拷并重跑 gen-golden --check。
// 上游文件 sha256：baa14c99275c54ed661dd0830212e211d4def23f7b874608be36b3b802d7ff29
// WF-CUSTOM: 最小 protobuf wire-format 编解码。
// 野火 IM 的 .proto 没有随社区版仓库发布（只有生成物 WFCMessage.java），
// 字段号取自 im-server/common/src/main/java/cn/wildfirechat/proto/WFCMessage.java。
// 只实现本客户端用到的报文，避免引入 protoc 依赖。

export class PbWriter {
  constructor() {
    this.parts = [];
  }

  _varint(v) {
    let n = typeof v === 'bigint' ? v : BigInt(v);
    const bytes = [];
    do {
      let b = Number(n & 0x7fn);
      n >>= 7n;
      if (n) b |= 0x80;
      bytes.push(b);
    } while (n);
    this.parts.push(Buffer.from(bytes));
  }

  _tag(no, wire) {
    this._varint((no << 3) | wire);
  }

  varint(no, value) {
    if (value === undefined || value === null || value === 0) return this;
    this._tag(no, 0);
    this._varint(value);
    return this;
  }

  // WF-CUSTOM: 野火用 proto2，部分字段是 required。required 字段即使值为 0 / "" 也必须上线，
  // 否则服务端 parseFrom 直接抛 "Message missing required fields"，返回 code 2 (INVALID_DATA)。
  // 已实测 required 清单：Conversation{type,target,line} Message{conversation,from_user,content}
  //   MessageContent{type} PullMessageRequest{id,type} UserRequest{uid}
  //   CreateGroupRequest{group} Group{group_info} GroupInfo{name,type} GroupMember{member_id,type}
  varintReq(no, value) {
    this._tag(no, 0);
    this._varint(value ?? 0);
    return this;
  }

  stringReq(no, s) {
    return this.bytes(no, Buffer.from(s == null ? '' : String(s), 'utf8'));
  }

  bytes(no, buf) {
    if (buf === undefined || buf === null) return this;
    const b = Buffer.isBuffer(buf) ? buf : Buffer.from(buf);
    this._tag(no, 2);
    this._varint(b.length);
    this.parts.push(b);
    return this;
  }

  string(no, s) {
    if (s === undefined || s === null || s === '') return this;
    return this.bytes(no, Buffer.from(String(s), 'utf8'));
  }

  message(no, w) {
    return this.bytes(no, w instanceof PbWriter ? w.finish() : w);
  }

  finish() {
    return Buffer.concat(this.parts);
  }
}

/** 解包成 [{no, wire, value}]，value: bigint(varint) / Buffer(bytes) / number(fixed) */
export function pbReadFields(buf) {
  const fields = [];
  let p = 0;
  const readVarint = () => {
    let r = 0n;
    let shift = 0n;
    for (;;) {
      if (p >= buf.length) throw new Error('pb: varint 越界');
      const b = buf[p++];
      r |= BigInt(b & 0x7f) << shift;
      if (!(b & 0x80)) break;
      shift += 7n;
    }
    return r;
  };
  while (p < buf.length) {
    const key = readVarint();
    const no = Number(key >> 3n);
    const wire = Number(key & 7n);
    if (no === 0) throw new Error('pb: 非法字段号 0');
    if (wire === 0) fields.push({ no, wire, value: readVarint() });
    else if (wire === 2) {
      const len = Number(readVarint());
      if (p + len > buf.length) throw new Error('pb: 长度越界');
      fields.push({ no, wire, value: buf.subarray(p, p + len) });
      p += len;
    } else if (wire === 5) {
      fields.push({ no, wire, value: buf.readUInt32LE(p) });
      p += 4;
    } else if (wire === 1) {
      fields.push({ no, wire, value: buf.readBigUInt64LE(p) });
      p += 8;
    } else if (wire === 3 || wire === 4) {
      throw new Error('pb: 不支持的 group wire type');
    } else {
      throw new Error('pb: 未知 wire type ' + wire);
    }
  }
  return fields;
}

const first = (fields, no) => fields.find((f) => f.no === no);
export const pStr = (fields, no) => {
  const f = first(fields, no);
  return f && f.wire === 2 ? f.value.toString('utf8') : '';
};
export const pNum = (fields, no) => {
  const f = first(fields, no);
  if (!f) return 0;
  if (typeof f.value === 'bigint') return Number(f.value);
  if (Buffer.isBuffer(f.value)) return 0;
  return Number(f.value);
};
export const pBig = (fields, no) => {
  const f = first(fields, no);
  return f && typeof f.value === 'bigint' ? f.value : 0n;
};
export const pBuf = (fields, no) => {
  const f = first(fields, no);
  return f && f.wire === 2 ? f.value : Buffer.alloc(0);
};
export const pSubs = (fields, no) => fields.filter((f) => f.no === no && f.wire === 2).map((f) => f.value);

// ---------- 野火报文 ----------
// Conversation{type=1, target=2, line=3}
export function encodeConversation({ type = 0, target = '', line = 0 }) {
  return new PbWriter().varintReq(1, type).stringReq(2, target).varintReq(3, line);
}
export function decodeConversation(buf) {
  const f = pbReadFields(buf);
  return { type: pNum(f, 1), target: pStr(f, 2), line: pNum(f, 3) };
}

// MessageContent{type=1, searchable_content=2, push_content=3, content=4, data=5,
//   media_type=6, remote_media_url=7, persist_flag=8, expire_duration=9,
//   mentioned_type=10, mentioned_target=11, extra=12, push_data=13}
export function encodeMessageContent(c) {
  const w = new PbWriter();
  w.varintReq(1, c.type);
  w.string(2, c.searchableContent);
  w.string(3, c.pushContent);
  w.string(4, c.content);
  w.bytes(5, c.data);
  w.varint(6, c.mediaType);
  w.string(7, c.remoteMediaUrl);
  w.varint(8, c.persistFlag ?? 3);
  w.varint(9, c.expireDuration);
  w.varint(10, c.mentionedType);
  for (const t of c.mentionedTargets ?? []) w.string(11, t);
  w.string(12, c.extra);
  w.bytes(13, c.pushData);
  return w;
}
export function decodeMessageContent(buf) {
  const f = pbReadFields(buf);
  return {
    type: pNum(f, 1),
    searchableContent: pStr(f, 2),
    pushContent: pStr(f, 3),
    content: pStr(f, 4),
    data: pBuf(f, 5),
    mediaType: pNum(f, 6),
    remoteMediaUrl: pStr(f, 7),
    persistFlag: pNum(f, 8),
    expireDuration: pNum(f, 9),
    mentionedType: pNum(f, 10),
    mentionedTargets: pSubs(f, 11).map((b) => b.toString('utf8')),
    extra: pStr(f, 12),
    pushData: pBuf(f, 13),
  };
}

// Message{conversation=1, from_user=2, content=3, message_id=4, server_timestamp=5, to_user=6, to=7}
export function encodeMessage(m) {
  const w = new PbWriter();
  w.message(1, encodeConversation(m.conversation));
  // from_user 是 required：即使服务端会用连接身份覆盖，也必须出现在线上（空串也算有值）
  w.stringReq(2, m.fromUser ?? '');
  w.bytes(3, encodeMessageContent(m.content).finish());
  w.varint(4, m.messageId);
  w.varint(5, m.serverTimestamp);
  w.string(6, m.toUser);
  return w;
}
export function decodeMessage(buf) {
  const f = pbReadFields(buf);
  return {
    conversation: f.find((x) => x.no === 1) ? decodeConversation(pBuf(f, 1)) : { type: 0, target: '', line: 0 },
    fromUser: pStr(f, 2),
    content: f.find((x) => x.no === 3) ? decodeMessageContent(pBuf(f, 3)) : null,
    messageId: pBig(f, 4), // 64 位消息 ID，用 Number 会掉精度
    serverTimestamp: pNum(f, 5),
    toUser: pStr(f, 6),
  };
}

// PullMessageRequest{id=1, type=2, delay=3}  —— id、type 均为 required
export function encodePullMessageRequest({ id = 0, type = 0, delay = 0 }) {
  return new PbWriter().varintReq(1, id).varintReq(2, type).varint(3, delay).finish();
}

// PullMessageResult{message=1(repeated), current=2, head=3}
export function decodePullMessageResult(buf) {
  const f = pbReadFields(buf);
  return {
    messages: pSubs(f, 1).map(decodeMessage),
    current: pBig(f, 2),
    head: pBig(f, 3),
  };
}

// NotifyMessage{type=1, head=2, target=3}
export function decodeNotifyMessage(buf) {
  const f = pbReadFields(buf);
  return { type: pNum(f, 1), head: pBig(f, 2), target: pStr(f, 3) };
}

// ConnectAckPayload{msg_head=1, friend_head=2, friend_rq_head=3, setting_head=4, node_addr=5, node_port=6, server_time=7}
export function decodeConnectAckPayload(buf) {
  const f = pbReadFields(buf);
  return {
    msgHead: pBig(f, 1),
    friendHead: pBig(f, 2),
    friendRqHead: pBig(f, 3),
    settingHead: pBig(f, 4),
    nodeAddr: pStr(f, 5),
    nodePort: pNum(f, 6),
    serverTime: pNum(f, 7),
  };
}
