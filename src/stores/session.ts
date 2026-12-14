// WF-CUSTOM: 会话/连接状态 Pinia store（登录、连接、断连、状态事件） [M3-T22]
import { defineStore } from "pinia";
import { call } from "../lib/ipc";
import type { AppStateDto, ConnStateDto, IpcError, LoginReplyDto } from "../lib/dto";

interface SessionState {
  conn: ConnStateDto;
  version: string;
  selfUserId: string;
  dataDir: string;
  loginReply: LoginReplyDto | null;
  loggedIn: boolean;
  busy: boolean;
  error: IpcError | null;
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
  }),
  actions: {
    async refreshAppState() {
      const state = await call<AppStateDto>("app_state");
      this.conn = state.conn;
      this.version = state.version;
      this.selfUserId = state.self_user_id;
      this.dataDir = state.data_dir;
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
      await call<unknown>("disconnect");
      this.loggedIn = false;
      this.conn = { state: "disconnected" };
    },
    handleConnState(payload: ConnStateDto) {
      this.conn = payload;
      // 工作区红线：keymismatch/tokenincorrect/logout 由 unauthenticated/kicked 表达，
      // 前端强制跳登录页并清内存态。
      if (payload.state === "unauthenticated" || payload.state === "kicked") {
        this.forceLogout();
      }
    },
    forceLogout() {
      this.loggedIn = false;
      this.loginReply = null;
      this.conn = { state: "disconnected" };
    },
  },
});
