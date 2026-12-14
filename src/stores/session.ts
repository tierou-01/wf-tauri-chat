// WF-CUSTOM: 会话/连接状态 Pinia store（登录、连接、断连、状态事件） [M3-T22]
import { defineStore } from "pinia";
import { call } from "../lib/ipc";
import type { AppStateDto, ConnStateDto, IpcError, LoginReplyDto } from "../lib/dto";
import { useConversationsStore } from "./conversations";
import { useMessagesStore } from "./messages";
import { useProfilesStore } from "./profiles";

interface SessionState {
  conn: ConnStateDto;
  version: string;
  selfUserId: string;
  dataDir: string;
  loginReply: LoginReplyDto | null;
  loggedIn: boolean;
  busy: boolean;
  error: IpcError | null;
  // WF-CUSTOM: G-4 非持久模式（Db 降级内存库）标志，UI 横幅告警 [2026-12]
  degraded: boolean;
}

export const useSessionStore = defineStore("session", {
  state: (): SessionState => ({
    conn: { state: "disconnected" },
    version: "",
    selfUserId: "",
    dataDir: "",
    loginReply: null,
    loggedIn: false,
    busy: false,
    error: null,
    degraded: false,
  }),
  actions: {
    async refreshAppState() {
      const state = await call<AppStateDto>("app_state");
      this.conn = state.conn;
      this.version = state.version;
      this.selfUserId = state.self_user_id;
      this.dataDir = state.data_dir;
      this.degraded = state.degraded;
    },
    async login(mobile: string, password: string, clientId: string) {
      this.busy = true;
      this.error = null;
      try {
        const reply = await call<LoginReplyDto>("login", {
          mobile,
          password,
          clientId,
        });
        this.loginReply = reply;
        this.selfUserId = reply.user_id;
        return reply;
      } catch (err) {
        this.error = err as IpcError;
        throw err;
      } finally {
        this.busy = false;
      }
    },
    async connect() {
      this.busy = true;
      this.error = null;
      try {
        await call<unknown>("connect");
        this.loggedIn = true;
        await this.refreshAppState();
      } catch (err) {
        this.error = err as IpcError;
        throw err;
      } finally {
        this.busy = false;
      }
    },
    async disconnect() {
      try {
        await call<unknown>("disconnect");
      } catch {
        // disconnect 幂等：后端未连接/已断开时仍按登出清前端态。
      }
      this.loggedIn = false;
      this.loginReply = null;
      this.conn = { state: "disconnected" };
      // WF-CUSTOM: G-3 登出清三 store，避免重登录看到前账号会话/消息/资料残留 [2026-12]
      this.resetPeerStores();
    },
    resetPeerStores() {
      useConversationsStore().$reset();
      useMessagesStore().$reset();
      useProfilesStore().$reset();
    },
    handleConnState(payload: ConnStateDto) {
      this.conn = payload;
      // 工作区红线：keymismatch/tokenincorrect/logout 由 unauthenticated/kicked 表达，
      // 前端强制跳登录页并清内存态（conn/state 为主判定）。
      if (payload.state === "unauthenticated" || payload.state === "kicked") {
        void this.forceLogout();
      }
    },
    async forceLogout() {
      // WF-CUSTOM: G-3 forceLogout 改 async——先 await disconnect 拆后端 session/泵，
      // 再 $reset 三 store；log/error 正则降为兜底（S6） [2026-12]
      await this.disconnect();
      const degraded = this.degraded;
      this.$reset();
      this.degraded = degraded;
    },
  },
});
