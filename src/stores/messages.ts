// WF-CUSTOM: 消息流 Pinia store（分页 before_seq 游标、has_more、收发状态） [M3-T22]
import { defineStore } from "pinia";
import { call } from "../lib/ipc";
import type {
  HistoryPageDto,
  MsgFailedDto,
  MsgReceivedDto,
  MsgSentDto,
  StoredMessageDto,
} from "../lib/dto";

interface PendingMessage {
  text: string;
  status: "sending" | "sent" | "failed";
  seq?: string;
  // WF-CUSTOM: G-8 发送 ack 的 message_id（精确关联 pending 条目） [2026-12]
  message_id?: string;
  // WF-CUSTOM: G-8 终态 sent 时转成消息流条目所需会话键 [2026-12]
  conversation?: { conv_type: number; target: string; line: number };
}

interface MessagesState {
  byConv: Record<string, StoredMessageDto[]>;
  hasMore: Record<string, boolean>;
  loading: Record<string, boolean>;
  pending: Record<string, PendingMessage[]>;
}

function keyOf(conv: { conv_type: number; target: string; line: number }): string {
  return `${conv.conv_type}:${conv.target}:${conv.line}`;
}

// WF-CUSTOM: G-2 翻页游标取列表内最小真实 seq（合成占位 seq 为负数，一律过滤） [2026-12]
function minRealSeq(list: StoredMessageDto[]): string | null {
  let min: number | null = null;
  for (const message of list) {
    const seq = Number(message.seq);
    if (!Number.isFinite(seq) || seq <= 0) continue;
    if (min === null || seq < min) min = seq;
  }
  return min === null ? null : String(min);
}

export const useMessagesStore = defineStore("messages", {
  state: (): MessagesState => ({
    byConv: {},
    hasMore: {},
    loading: {},
    pending: {},
  }),
  actions: {
    async load(conv: { conv_type: number; target: string; line: number }) {
      const key = keyOf(conv);
      this.loading[key] = true;
      try {
        const page = await call<HistoryPageDto>("list_messages", {
          convType: conv.conv_type,
          target: conv.target,
          line: conv.line,
          limit: 50,
        });
        this.byConv[key] = page.messages;
        this.hasMore[key] = page.has_more;
      } finally {
        this.loading[key] = false;
      }
    },
    async loadMore(conv: { conv_type: number; target: string; line: number }) {
      const key = keyOf(conv);
      const current = this.byConv[key] ?? [];
      if (!this.hasMore[key] || current.length === 0) return;
      // WF-CUSTOM: G-2 游标取最小真实 seq（不再用 current[0].seq——合成 "0"/负数会拉错页） [2026-12]
      const beforeSeq = minRealSeq(current);
      if (beforeSeq === null) return;
      const page = await call<HistoryPageDto>("list_messages", {
        convType: conv.conv_type,
        target: conv.target,
        line: conv.line,
        beforeSeq,
        limit: 50,
      });
      this.byConv[key] = [...page.messages, ...current];
      this.hasMore[key] = page.has_more;
    },
    appendReceived(payload: MsgReceivedDto, selfUserId = "") {
      const key = keyOf(payload.conversation);
      const list = this.byConv[key] ?? [];
      // WF-CUSTOM: G-2 按 message_id 去重——msg/received 与 msg/stored 双路投递同一消息时
      // 只保留一条（已存条目由 appendStored 用真实 seq 替换） [2026-12]
      if (list.some((m) => m.message_id === payload.message_id)) return;
      const stored: StoredMessageDto = {
        // WF-CUSTOM: G-2 合成占位 seq 用负数（真实 seq 恒 >0）：:key 唯一，翻页游标过滤非正数 [2026-12]
        seq: String(-(list.length + 1)),
        message_id: payload.message_id,
        conversation: payload.conversation,
        from_user: payload.from_user,
        to_user: payload.to_user,
        content_type: payload.content.content_type,
        searchable_content: payload.content.searchable_content,
        push_content: payload.content.push_content,
        persist_flag: payload.content.persist_flag,
        server_ts: payload.server_timestamp,
        local_ts: payload.server_timestamp,
        status: 1,
        // WF-CUSTOM: G-2 自回声按 from_user == selfUserId 判定（不再硬编码 false） [2026-12]
        is_from_self: payload.from_user === selfUserId,
        gap_before: false,
      };
      this.byConv[key] = [...list, stored];
    },
    appendStored(payload: StoredMessageDto) {
      const key = keyOf(payload.conversation);
      const list = this.byConv[key] ?? [];
      // WF-CUSTOM: G-2 同 message_id 的合成条目用真实 seq 替换（消除双路重复渲染） [2026-12]
      const synthetic = list.findIndex(
        (m) => m.message_id === payload.message_id && Number(m.seq) <= 0,
      );
      if (synthetic >= 0) {
        const next = [...list];
        next[synthetic] = payload;
        this.byConv[key] = next;
        return;
      }
      if (list.some((m) => m.seq === payload.seq)) return;
      this.byConv[key] = [...list, payload];
    },
    markSent(payload: MsgSentDto) {
      // WF-CUSTOM: G-8 按 payload.message_id 精确关联；无匹配时回退最早 sending 条目（FIFO）。
      // 终态 sent 后从 pending 移除——真实消息经 msg/stored 渲染，避免 pending 与 stored 双显 [2026-12]
      const keys = Object.keys(this.pending);
      const key =
        keys.find((k) =>
          this.pending[k].some((m) => m.message_id === payload.message_id),
        ) ?? keys.find((k) => this.pending[k].some((m) => m.status === "sending"));
      if (!key) return;
      const list = this.pending[key];
      const item =
        list.find((m) => m.message_id === payload.message_id) ??
        list.find((m) => m.status === "sending");
      if (!item) return;
      item.message_id = payload.message_id;
      item.seq = payload.message_id;
      item.status = "sent";
      // WF-CUSTOM: G-8 终态 sent 从 pending 移除，但自发消息不经 push 回投（无 msg/stored），
      // 故先落一条合成消息流条目（seq 负数占位），保证发送后仍可见；若后续 msg/stored
      // 到达则按 message_id 替换为真实 seq [2026-12]
      if (item.conversation) {
        const flow = this.byConv[key] ?? [];
        const synthetic: StoredMessageDto = {
          seq: String(-(flow.length + 1)),
          message_id: payload.message_id,
          conversation: item.conversation,
          from_user: "",
          to_user: "",
          content_type: 0,
          searchable_content: item.text,
          push_content: item.text,
          persist_flag: 3,
          server_ts: payload.timestamp,
          local_ts: payload.timestamp,
          status: 1,
          is_from_self: true,
          gap_before: false,
        };
        this.byConv[key] = [...flow, synthetic];
      }
      this.pending[key] = list.filter((m) => m !== item);
    },
    markFailed(payload: MsgFailedDto) {
      // WF-CUSTOM: G-8 按 payload.message_id 精确关联（缺 id 时回退最早 sending 条目）；
      // failed 保留在 pending 供 UI 展示失败态（终态 sent 才移除） [2026-12]
      const keys = Object.keys(this.pending);
      const key =
        (payload.message_id
          ? keys.find((k) =>
              this.pending[k].some((m) => m.message_id === payload.message_id),
            )
          : undefined) ??
        keys.find((k) => this.pending[k].some((m) => m.status === "sending"));
      if (!key) return;
      const list = this.pending[key];
      const item =
        (payload.message_id
          ? list.find((m) => m.message_id === payload.message_id)
          : undefined) ?? list.find((m) => m.status === "sending");
      if (!item) return;
      if (payload.message_id) item.message_id = payload.message_id;
      item.status = "failed";
    },
    addPending(
      conv: { conv_type: number; target: string; line: number },
      text: string,
    ) {
      const key = keyOf(conv);
      const list = this.pending[key] ?? [];
      // WF-CUSTOM: G-8 记录会话键，供 markSent 终态转成消息流条目 [2026-12]
      list.push({ text, status: "sending", conversation: conv });
      this.pending[key] = list;
    },
  },
});
