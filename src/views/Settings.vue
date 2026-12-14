<script setup lang="ts">
// WF-CUSTOM: 设置页（自启/通知/日志导出；DP4 插件 spike 级接入） [M3-T22]
import { onMounted, ref } from "vue";
import { disable, enable, isEnabled } from "@tauri-apps/plugin-autostart";
import {
  isPermissionGranted,
  requestPermission,
} from "@tauri-apps/plugin-notification";
import { open } from "@tauri-apps/plugin-dialog";
import { call } from "../lib/ipc";
import type { ExportReply } from "../lib/dto";

const autostart = ref(false);
const notification = ref(false);
const exportPath = ref("");
const error = ref("");

onMounted(async () => {
  try {
    autostart.value = await isEnabled();
    notification.value = await isPermissionGranted();
  } catch (err) {
    error.value = String(err);
  }
});

async function toggleAutostart() {
  try {
    if (autostart.value) await disable();
    else await enable();
    autostart.value = await isEnabled();
    // WF-CUSTOM: T24 自启本地态同步——切换后调 app_state 回写 meta desktop_autostart
    // （不新增 IPC 命令，保持 15 command 冻结快照） [2026-12]
    await call("app_state");
  } catch (err) {
    error.value = String(err);
  }
}

async function toggleNotification() {
  try {
    if (!notification.value) {
      const granted = await requestPermission();
      notification.value = granted === "granted";
    }
  } catch (err) {
    error.value = String(err);
  }
}

async function exportDiagnostics() {
  try {
    const dir = await open({ directory: true, multiple: false });
    if (typeof dir === "string") {
      const reply = await call<ExportReply>("export_diagnostics", { dir });
      exportPath.value = reply.path;
    }
  } catch (err) {
    error.value = String(err);
  }
}
</script>

<template>
  <div class="settings" data-testid="settings-page">
    <h2>设置</h2>
    <label class="row">
      <span>开机自启</span>
      <input type="checkbox" :checked="autostart" @change="toggleAutostart" />
    </label>
    <label class="row">
      <span>系统通知</span>
      <input type="checkbox" :checked="notification" @change="toggleNotification" />
    </label>
    <button class="export" @click="exportDiagnostics">导出诊断</button>
    <p v-if="exportPath" class="path">{{ exportPath }}</p>
    <p v-if="error" class="error">{{ error }}</p>
  </div>
</template>

<style scoped>
.settings {
  padding: 16px;
  background: #fff;
  border-left: 1px solid #e5e5e5;
  width: 260px;
}
h2 {
  font-size: 16px;
  margin: 0 0 12px;
}
.row {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 8px 0;
  font-size: 14px;
}
.export {
  margin-top: 12px;
  padding: 8px 12px;
  border: 1px solid #d0d0d0;
  border-radius: 6px;
  background: #fff;
  cursor: pointer;
}
.path {
  font-size: 11px;
  color: #555;
  word-break: break-all;
}
.error {
  color: #c0392b;
  font-size: 12px;
}
</style>
