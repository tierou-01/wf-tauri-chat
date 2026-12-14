<script setup lang="ts">
// WF-CUSTOM: IM 主干（会话列表 + 消息流 + 输入发送；分页 before_seq、未读清零门控） [M3-T22]
import { computed, onMounted, ref } from "vue";
import { useConversationsStore } from "../stores/conversations";
import { useMessagesStore } from "../stores/messages";
import { useProfilesStore } from "../stores/profiles";
import { call } from "../lib/ipc";
import type { ConversationRowDto, SendTextReply } from "../lib/dto";

const conversations = useConversationsStore();
const messages = useMessagesStore();
const profiles = useProfilesStore();

const draft = ref("");

const activeRow = computed<ConversationRowDto | null>(() => {
  if (!conversations.activeKey) return null;
  return conversations.rows.find(
    (row) =>
      `${row.conv_type}:${row.target}:${row.line}` === conversations.activeKey,
  ) ?? null;
});

const activeKey = computed(() => {
  if (!activeRow.value) return "";
  const row = activeRow.value;
  return `${row.conv_type}:${row.target}:${row.line}`;
});

const activeMessages = computed(() => messages.byConv[activeKey.value] ?? []);
const activePending = computed(() => messages.pending[activeKey.value] ?? []);
const hasMore = computed(() => messages.hasMore[activeKey.value] ?? false);

function displayName(row: ConversationRowDto): string {
  return profiles.displayName(row.conv_type, row.target);
}

async function openConversation(row: ConversationRowDto) {
  await conversations.setActive(row);
  await messages.load(row);
  // E-OBS-1：只有打开会话才 mark_read（UI 层门控）。
  await conversations.markRead(row);
  await profiles.load([row.target], row.conv_type === 0 ? "user" : "group");
}

async function loadMore() {
  if (activeRow.value) await messages.loadMore(activeRow.value);
}

async function send() {
  if (!activeRow.value || !draft.value.trim()) return;
  const row = activeRow.value;
  const text = draft.value.trim();
  draft.value = "";
  messages.addPending(row, text);
  try {
    const reply = await call<SendTextReply>("send_text", {
      convType: row.conv_type,
      target: row.target,
      line: row.line,
      text,
    });
    messages.markSent({ message_id: reply.message_id, timestamp: reply.timestamp });
  } catch (err) {
    messages.markFailed({ reason: String(err) });
  }
}

onMounted(async () => {
  await conversations.load();
  if (conversations.sortedRows.length > 0) {
    await openConversation(conversations.sortedRows[0]);
  }
});
</script>

<template>
  <div class="chat" data-testid="chat-page">
    <aside class="conversations">
      <div class="conv-header">
        <span>会话</span>
        <span class="unread-total" data-testid="total-unread">
          {{ conversations.totalUnread }}
        </span>
      </div>
      <button
        v-for="row in conversations.sortedRows"
        :key="`${row.conv_type}:${row.target}:${row.line}`"
        class="conv-row"
        :class="{ active: `${row.conv_type}:${row.target}:${row.line}` === conversations.activeKey }"
        data-testid="conversation-row"
        @click="openConversation(row)"
      >
        <span class="conv-name">{{ displayName(row) }}</span>
        <span class="conv-summary">{{ row.last_summary }}</span>
        <span class="conv-badges">
          <span v-if="row.top" title="置顶">📌</span>
          <span v-if="row.mute" title="免打扰">🔕</span>
          <span v-if="row.unread > 0" class="badge">{{ row.unread }}</span>
        </span>
      </button>
    </aside>

    <section class="messages" data-testid="message-flow">
      <div class="messages-header" v-if="activeRow">
        <strong>{{ displayName(activeRow) }}</strong>
        <span class="conv-meta">{{ activeRow.conv_type === 0 ? "单聊" : "群聊" }}</span>
      </div>
      <button v-if="hasMore" class="load-more" data-testid="load-more" @click="loadMore">
        加载更早
      </button>
      <div class="message-list">
        <div
          v-for="message in activeMessages"
          :key="message.seq"
          class="message"
          :class="{ self: message.is_from_self }"
          data-testid="message-row"
        >
          <div class="message-meta">
            <span>{{ message.is_from_self ? "我" : message.from_user }}</span>
            <span class="ts">{{ message.server_ts }}</span>
          </div>
          <div class="message-body">{{ message.searchable_content }}</div>
        </div>
        <div
          v-for="(pending, index) in activePending"
          :key="`pending-${index}`"
          class="message self pending"
          data-testid="pending-row"
        >
          <div class="message-meta">
            <span>我</span>
            <span class="status">{{ pending.status }}</span>
          </div>
          <div class="message-body">{{ pending.text }}</div>
        </div>
      </div>
      <div class="composer" v-if="activeRow">
        <input
          v-model="draft"
          data-testid="message-input"
          placeholder="输入消息…"
          @keyup.enter="send"
        />
        <button data-testid="send-button" @click="send">发送</button>
      </div>
      <p v-else class="empty">请选择会话</p>
    </section>
  </div>
</template>

<style scoped>
.chat {
  display: flex;
  height: 100%;
  min-height: 0;
}
.conversations {
  width: 280px;
  border-right: 1px solid #e5e5e5;
  display: flex;
  flex-direction: column;
  background: #fafafa;
}
.conv-header {
  display: flex;
  justify-content: space-between;
  padding: 12px 14px;
  font-weight: 600;
  border-bottom: 1px solid #e5e5e5;
}
.unread-total {
  background: #2f6fed;
  color: #fff;
  border-radius: 10px;
  padding: 0 8px;
  font-size: 12px;
}
.conv-row {
  display: grid;
  grid-template-columns: 1fr auto;
  grid-template-rows: auto auto;
  gap: 2px 8px;
  padding: 10px 14px;
  border: none;
  background: transparent;
  text-align: left;
  cursor: pointer;
  border-bottom: 1px solid #eee;
}
.conv-row.active {
  background: #eaf1ff;
}
.conv-name {
  font-size: 14px;
  font-weight: 600;
}
.conv-summary {
  grid-column: 1 / 2;
  font-size: 12px;
  color: #777;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.conv-badges {
  grid-column: 2 / 3;
  grid-row: 1 / 3;
  display: flex;
  align-items: center;
  gap: 4px;
}
.badge {
  background: #e74c3c;
  color: #fff;
  border-radius: 10px;
  padding: 0 6px;
  font-size: 11px;
}
.messages {
  flex: 1;
  display: flex;
  flex-direction: column;
  min-width: 0;
}
.messages-header {
  display: flex;
  align-items: baseline;
  gap: 8px;
  padding: 12px 16px;
  border-bottom: 1px solid #e5e5e5;
}
.conv-meta {
  font-size: 12px;
  color: #888;
}
.load-more {
  margin: 8px 16px;
  padding: 6px 10px;
  border: 1px solid #d0d0d0;
  border-radius: 6px;
  background: #fff;
  cursor: pointer;
}
.message-list {
  flex: 1;
  overflow-y: auto;
  padding: 12px 16px;
  display: flex;
  flex-direction: column;
  gap: 10px;
}
.message {
  max-width: 70%;
  padding: 8px 10px;
  border-radius: 8px;
  background: #f1f1f1;
}
.message.self {
  align-self: flex-end;
  background: #dce9ff;
}
.message.pending {
  opacity: 0.8;
}
.message-meta {
  display: flex;
  justify-content: space-between;
  gap: 12px;
  font-size: 11px;
  color: #777;
}
.message-body {
  margin-top: 4px;
  font-size: 14px;
  white-space: pre-wrap;
  word-break: break-word;
}
.composer {
  display: flex;
  gap: 8px;
  padding: 12px 16px;
  border-top: 1px solid #e5e5e5;
}
.composer input {
  flex: 1;
  padding: 8px 10px;
  border: 1px solid #d0d0d0;
  border-radius: 6px;
}
.composer button {
  padding: 8px 14px;
  border: none;
  border-radius: 6px;
  background: #2f6fed;
  color: #fff;
  cursor: pointer;
}
.empty {
  margin: auto;
  color: #999;
}
</style>
