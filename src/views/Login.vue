<script setup lang="ts">
// WF-CUSTOM: 登录页（mobile+password，走 login command；token 不下发前端） [M3-T22]
import { ref } from "vue";
import { useSessionStore } from "../stores/session";

const session = useSessionStore();
const mobile = ref("");
const password = ref("");
const clientId = ref("wftauri-ui");

async function submit() {
  try {
    await session.login(mobile.value, password.value, clientId.value);
    await session.connect();
  } catch {
    // 错误已写入 session.error，模板展示。
  }
}
</script>

<template>
  <div class="login" data-testid="login-page">
    <h1>野火IM 桌面客户端</h1>
    <form @submit.prevent="submit">
      <label>
        手机号
        <input v-model="mobile" data-testid="login-mobile" autocomplete="username" />
      </label>
      <label>
        密码
        <input
          v-model="password"
          data-testid="login-password"
          type="password"
          autocomplete="current-password"
        />
      </label>
      <label>
        Client ID
        <input v-model="clientId" data-testid="login-client-id" />
      </label>
      <button type="submit" data-testid="login-submit" :disabled="session.busy">
        登录
      </button>
    </form>
    <p v-if="session.error" class="error" data-testid="login-error">
      {{ session.error.code }}: {{ session.error.message }}
    </p>
  </div>
</template>

<style scoped>
.login {
  max-width: 420px;
  margin: 8vh auto;
  padding: 24px;
  background: #ffffff;
  border-radius: 12px;
  box-shadow: 0 8px 30px rgba(0, 0, 0, 0.08);
}
h1 {
  font-size: 20px;
  margin: 0 0 16px;
}
form {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
label {
  display: flex;
  flex-direction: column;
  gap: 4px;
  font-size: 13px;
  color: #555;
}
input {
  padding: 8px 10px;
  border: 1px solid #d0d0d0;
  border-radius: 6px;
  font-size: 14px;
}
button {
  margin-top: 8px;
  padding: 10px;
  border: none;
  border-radius: 6px;
  background: #2f6fed;
  color: #fff;
  font-size: 14px;
  cursor: pointer;
}
button:disabled {
  opacity: 0.6;
  cursor: default;
}
.error {
  margin-top: 12px;
  color: #c0392b;
  font-size: 13px;
}
</style>
