// WF-CUSTOM: 会话列表 Pinia store（排序 top>last_ts、未读徽标、置顶/免打扰、mark_read 门控） [M3-T22]
import { defineStore } from "pinia";
import { call } from "../lib/ipc";
import type { ConversationRowDto, UnreadDto } from "../lib/dto";

interface ConversationsState {
  rows: ConversationRowDto[];
  totalUnread: number;
  activeKey: string | null;
}

function keyOf(row: { conv_type: number; target: string; line: number }): string {
  return `${row.conv_type}:${row.target}:${row.line}`;
}

export const useConversationsStore = defineStore("conversations", {
  state: (): ConversationsState => ({
    rows: [],
    totalUnread: 0,
    activeKey: null,
  }),
  getters: {
    sortedRows(state): ConversationRowDto[] {
      return [...state.rows].sort((a, b) => {
        if (a.top !== b.top) return a.top ? -1 : 1;
        return Number(b.last_ts) - Number(a.last_ts);
      });
    },
  },
  actions: {
    async load() {
      this.rows = await call<ConversationRowDto[]>("list_conversations");
      await this.refreshUnread();
    },
    async refreshUnread() {
      const unread = await call<UnreadDto>("total_unread");
      this.totalUnread = unread.total;
    },
    async handleUpdated(row: ConversationRowDto) {
      const key = keyOf(row);
      const index = this.rows.findIndex((r) => keyOf(r) === key);
      if (index >= 0) {
        this.rows[index] = row;
      } else {
        this.rows.push(row);
      }
      // WF-CUSTOM: S8 totalUnread 统一走 total_unread 命令口径（不再本地求和覆盖，
      // 避免与后端未读不变式漂移） [2026-12]
      await this.refreshUnread();
    },
    async markRead(row: ConversationRowDto) {
      // E-OBS-1：只有打开会话才 mark_read（调用点由 Chat.vue 的 openConversation 门控）。
      await call<unknown>("mark_read", {
        convType: row.conv_type,
        target: row.target,
        line: row.line,
        readSeq: row.last_seq,
      });
      row.unread = 0;
      await this.refreshUnread();
    },
    async setActive(row: ConversationRowDto | null) {
      if (row) {
        this.activeKey = keyOf(row);
        await call<unknown>("set_active", {
          convType: row.conv_type,
          target: row.target,
          line: row.line,
        });
      } else {
        this.activeKey = null;
        await call<unknown>("set_active", {});
      }
    },
    async setFlags(row: ConversationRowDto, top?: boolean, mute?: boolean) {
      await call<unknown>("set_flags", {
        convType: row.conv_type,
        target: row.target,
        line: row.line,
        top,
        mute,
      });
      if (top !== undefined) row.top = top;
      if (mute !== undefined) row.mute = mute;
    },
  },
});
