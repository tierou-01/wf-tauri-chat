<script setup lang="ts">
// WF-CUSTOM: 野火IM 桌面客户端主界面（连接状态条 + 登录/会话主干 + 事件订阅） [M3-T22]
import { onMounted, onUnmounted, ref } from "vue";
import { useSessionStore } from "./stores/session";
import { useConversationsStore } from "./stores/conversations";
import { useMessagesStore } from "./stores/messages";
import { useProfilesStore } from "./stores/profiles";
import { listenAll } from "./lib/events";
import { EVENTS } from "./lib/dto";
import type {
  ConnStateDto,
  ConversationRowDto,
  LogErrorDto,
  MsgFailedDto,
  MsgReceivedDto,
  MsgSentDto,
  ProfileUpdatedDto,
  StoredMessageDto,
} from "./lib/dto";
import Login from "./views/Login.vue";
import Chat from "./views/Chat.vue";
import Settings from "./views/Settings.vue";

const session = useSessionStore();
const conversations = useConversationsStore();
const messages = useMessagesStore();
const profiles = useProfilesStore();

const showSettings = ref(false);
let unlisteners: (() => void)[] = [];

onMounted(async () => {
  await session.refreshAppState();
  unlisteners = await listenAll({
    [EVENTS.CONN_STATE]: (payload) =>
      session.handleConnState(payload as ConnStateDto),
    [EVENTS.MSG_RECEIVED]: (payload) =>
      messages.appendReceived(payload as MsgReceivedDto),
    [EVENTS.MSG_STORED]: (payload) =>
      messages.appendStored(payload as StoredMessageDto),
    [EVENTS.MSG_SENT]: (payload) => messages.markSent(payload as MsgSentDto),
    [EVENTS.MSG_FAILED]: (payload) =>
      messages.markFailed(payload as MsgFailedDto),
    [EVENTS.CONVERSATION_UPDATED]: (payload) =>
      conversations.handleUpdated(payload as ConversationRowDto),
    [EVENTS.PROFILE_UPDATED]: (payload) =>
      profiles.handleUpdated(payload as ProfileUpdatedDto),
    [EVENTS.LOG_ERROR]: (payload) => {
      const log = payload as LogErrorDto;
      console.error(log.level, log.message);
      // 工作区红线：keymismatch/tokenincorrect/logout 强制跳登录页。
      if (/keymismatch|tokenincorrect|logout/i.test(log.message)) {
        session.forceLogout();
      }
    },
  });
});

onUnmounted(() => {
  for (const unlisten of unlisteners) unlisten();
  unlisteners = [];
});

async function logout() {
  await session.disconnect();
}
</script>

<template>
  <div class="app">
    <header class="topbar">
      <span class="brand">野火IM</span>
      <span class="conn" data-testid="conn-status">
        {{ session.conn.state }}
        <template v-if="session.conn.attempt">({{ session.conn.attempt }})</template>
      </span>
      <span class="spacer" />
      <button v-if="session.loggedIn" class="link" @click="showSettings = !showSettings">
        设置
      </button>
      <button v-if="session.loggedIn" class="link" @click="logout">退出</button>
    </header>
    <main class="main">
      <Login v-if="!session.loggedIn" />
      <template v-else>
        <Chat />
        <Settings v-if="showSettings" />
      </template>
    </main>
  </div>
</template>

<style scoped>
.app {
  display: flex;
  flex-direction: column;
  height: 100vh;
  background: #f6f6f6;
}
.topbar {
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 10px 16px;
  background: #ffffff;
  border-bottom: 1px solid #e5e5e5;
}
.brand {
  font-weight: 700;
}
.conn {
  font-size: 12px;
  color: #2f6fed;
  background: #eaf1ff;
  border-radius: 10px;
  padding: 2px 8px;
}
.spacer {
  flex: 1;
}
.link {
  border: none;
  background: transparent;
  color: #2f6fed;
  cursor: pointer;
  font-size: 13px;
}
.main {
  flex: 1;
  display: flex;
  min-height: 0;
}
</style>
