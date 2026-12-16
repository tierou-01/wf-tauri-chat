<script setup lang="ts">
// WF-CUSTOM: IM 主干（会话列表 + 消息流 + 输入发送；分页 before_seq、未读清零门控） [M3-T22]
import { computed, onMounted, ref } from "vue";
import { useConversationsStore } from "../stores/conversations";
import { useMessagesStore } from "../stores/messages";
import { useProfilesStore } from "../stores/profiles";
import { useSessionStore } from "../stores/session";
import { call } from "../lib/ipc";
import type { ConversationRowDto, SendTextReply } from "../lib/dto";

const conversations = useConversationsStore();
const messages = useMessagesStore();
const profiles = useProfilesStore();
const session = useSessionStore();

const draft = ref("");

// WF-CUSTOM: 新会话模式（纯 UI 缺口补齐：后端 send_text 支持任意目标，但会话行只在收到
// 消息时产生，全新账号无法先开口）。状态仅在本组件内，登出/切换会话即清 [2026-12-17]
const newTarget = ref("");
const newChatMode = ref(false);
const newChatTarget = ref("");
const newChatError = ref("");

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

// WF-CUSTOM: 新会话模式下没有 activeRow，消息流/待发区按 0:{target}:0 键渲染 [2026-12-17]
const newChatKey = computed(() => `0:${newChatTarget.value}:0`);
const displayKey = computed(() =>
  newChatMode.value ? newChatKey.value : activeKey.value,
);

const activeMessages = computed(() => messages.byConv[displayKey.value] ?? []);
const activePending = computed(() => messages.pending[displayKey.value] ?? []);
const hasMore = computed(() => messages.hasMore[displayKey.value] ?? false);

function displayName(row: ConversationRowDto): string {
  return profiles.displayName(row.conv_type, row.target);
}

async function openConversation(row: ConversationRowDto) {
  // WF-CUSTOM: 切换会话即退出新会话模式（状态只在本组件内） [2026-12-17]
  newChatMode.value = false;
  newChatError.value = "";
  await conversations.setActive(row);
  // WF-CUSTOM: ghost 会话行（last_message_id==="0"，仅前端乐观插入、DB 无会话行）跳过
  // messages.load——否则 DB 空页会覆盖 byConv 里刚发送成功的合成条目，消息从界面消失。
  // 这是对「自发消息不落库」M3 缺口的前端缓解；根治需后端 send_text 落库（另开工单） [2026-12-17]
  if (row.last_message_id !== "0") {
    await messages.load(row);
  }
  // E-OBS-1：只有打开会话才 mark_read（UI 层门控）。
  await conversations.markRead(row);
  await profiles.load([row.target], row.conv_type === 0 ? "user" : "group");
}

async function loadMore() {
  if (activeRow.value) await messages.loadMore(activeRow.value);
}

// WF-CUSTOM: 发起会话入口——校验目标非空且非本人，进入新会话模式（convType=0/line=0） [2026-12-17]
function startNewChat() {
  const target = newTarget.value.trim();
  if (!target) {
    newChatError.value = "请输入对方 userId";
    return;
  }
  if (target === session.selfUserId) {
    newChatError.value = "不能与自己发起会话";
    return;
  }
  // WF-CUSTOM: 目标 userId 长度上限 64（后端 userId 契约上限），超长直接提示不发送 [2026-12-17]
  if (target.length > 64) {
    newChatError.value = "对方 userId 过长（≤64 字符）";
    return;
  }
  newChatError.value = "";
  newChatTarget.value = target;
  newChatMode.value = true;
  newTarget.value = "";
}

function cancelNewChat() {
  newChatMode.value = false;
  newChatTarget.value = "";
  newChatError.value = "";
}

// WF-CUSTOM: 发送成功后刷新会话列表并激活该会话。后端 send_text 不写会话行
// （src-tauri/src/ipc/commands.rs:158 只调 session.send_text；会话行仅由
// src-tauri/src/im/engine.rs:287/367 的 ConversationStore::apply_message 在收到消息时产生），
// 故 list_conversations 不会返回该会话——此处前端乐观 unshift 一行（字段对齐 ConversationRowDto） [2026-12-17]
async function finishNewChat(target: string) {
  // WF-CUSTOM: 发送在途期间用户可能已点开其他会话或已登出——开头快照判定，不满足时
  // 只刷新列表，不 setActive、不强制拉回新会话（避免覆盖用户选择/向已 $reset 的 store 写残留） [2026-12-17]
  const keepActive =
    newChatMode.value && session.loggedIn && newChatTarget.value === target;
  try {
    await conversations.load();
    if (!keepActive) return;
    const key = `0:${target}:0`;
    let row = conversations.rows.find(
      (r) => `${r.conv_type}:${r.target}:${r.line}` === key,
    );
    if (!row) {
      row = {
        conv_type: 0,
        target,
        line: 0,
        last_seq: "0",
        last_message_id: "0",
        last_from_user: "",
        last_content_type: 0,
        last_summary: "",
        last_ts: "0",
        unread: 0,
        top: false,
        mute: false,
        read_seq: "0",
        updated_at: "0",
      };
      conversations.rows.unshift(row);
    }
    await conversations.setActive(row);
  } catch (err) {
    // WF-CUSTOM: 列表刷新/setActive 失败只记日志，不推翻已成功的消息终态（sent） [2026-12-17]
    console.error("finishNewChat 刷新会话列表失败", err);
  } finally {
    if (keepActive) {
      newChatMode.value = false;
      newChatTarget.value = "";
    }
  }
}

async function send() {
  const text = draft.value.trim();
  if (!text) return;
  // WF-CUSTOM: 新会话模式发送分支——convType=0/line=0/target=新目标；消息终态与列表刷新
  // 解耦（finishNewChat 自带 catch），刷新失败不推翻已成功的 sent 终态 [2026-12-17]
  if (newChatMode.value) {
    const conv = { conv_type: 0, target: newChatTarget.value, line: 0 };
    draft.value = "";
    messages.addPending(conv, text);
    let reply: SendTextReply | undefined;
    try {
      reply = await call<SendTextReply>("send_text", {
        convType: conv.conv_type,
        target: conv.target,
        line: conv.line,
        text,
      });
      messages.markSent({ message_id: reply.message_id, timestamp: reply.timestamp });
    } catch (err) {
      // WF-CUSTOM: 带上已知 message_id 精确关联 pending（IPC 失败时无 id，仍走 store 回退） [2026-12-17]
      messages.markFailed({ reason: String(err), message_id: reply?.message_id });
    }
    if (reply) await finishNewChat(conv.target);
    return;
  }
  if (!activeRow.value) return;
  const row = activeRow.value;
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
      <!-- WF-CUSTOM: 发起会话入口（会话行只在收到消息时产生，全新账号需能先开口） [2026-12-17] -->
      <div class="new-chat">
        <input
          v-model="newTarget"
          data-testid="new-target-input"
          placeholder="对方 userId（如 wftest003）"
          @keyup.enter="startNewChat"
        />
        <button data-testid="new-chat-button" @click="startNewChat">发起会话</button>
      </div>
      <p v-if="newChatError" class="new-chat-error">{{ newChatError }}</p>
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
      <!-- WF-CUSTOM: 新会话模式提示条（发送目标 = 新会话目标，可取消） [2026-12-17] -->
      <div class="messages-header new-chat-header" v-else-if="newChatMode">
        <strong>新会话 → {{ newChatTarget }}</strong>
        <span class="conv-meta">单聊</span>
        <button class="cancel" @click="cancelNewChat">取消</button>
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
      <!-- WF-CUSTOM: composer 在新会话模式下也显示（无 activeRow 时仍可发送到新目标） [2026-12-17] -->
      <div class="composer" v-if="activeRow || newChatMode">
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
.new-chat {
  display: flex;
  gap: 6px;
  padding: 8px 14px;
  border-bottom: 1px solid #e5e5e5;
}
.new-chat input {
  flex: 1;
  min-width: 0;
  padding: 6px 8px;
  border: 1px solid #d0d0d0;
  border-radius: 6px;
  font-size: 12px;
}
.new-chat button {
  padding: 6px 10px;
  border: none;
  border-radius: 6px;
  background: #2f6fed;
  color: #fff;
  cursor: pointer;
  font-size: 12px;
}
.new-chat-error {
  margin: 0;
  padding: 6px 14px;
  color: #c0392b;
  font-size: 12px;
}
.new-chat-header .cancel {
  margin-left: auto;
  border: none;
  background: transparent;
  color: #2f6fed;
  cursor: pointer;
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
