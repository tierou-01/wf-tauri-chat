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
      const beforeSeq = current[0].seq;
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
    appendReceived(payload: MsgReceivedDto) {
      const key = keyOf(payload.conversation);
      const list = this.byConv[key] ?? [];
      const stored: StoredMessageDto = {
        seq: "0",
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
        is_from_self: false,
        gap_before: false,
      };
      this.byConv[key] = [...list, stored];
    },
    appendStored(payload: StoredMessageDto) {
      const key = keyOf(payload.conversation);
      const list = this.byConv[key] ?? [];
      if (list.some((m) => m.seq === payload.seq)) return;
      this.byConv[key] = [...list, payload];
    },
    markSent(payload: MsgSentDto) {
      for (const key of Object.keys(this.pending)) {
        for (const item of this.pending[key]) {
          if (item.status === "sending") {
            item.status = "sent";
            item.seq = payload.message_id;
          }
        }
      }
    },
    markFailed(_payload: MsgFailedDto) {
      for (const key of Object.keys(this.pending)) {
        for (const item of this.pending[key]) {
          if (item.status === "sending") {
            item.status = "failed";
          }
        }
      }
    },
    addPending(
      conv: { conv_type: number; target: string; line: number },
      text: string,
    ) {
      const key = keyOf(conv);
      const list = this.pending[key] ?? [];
      list.push({ text, status: "sending" });
      this.pending[key] = list;
    },
  },
});
