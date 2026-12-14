// WF-CUSTOM: IPC invoke 封装（唯一 @tauri-apps/api/core 引用点） [M3-T22]
// 前端只通过本模块调用 Rust command；错误按 IpcError{code,message} 分支。
import { invoke } from "@tauri-apps/api/core";
import type { IpcError } from "./dto";

export async function call<T>(
  cmd: string,
  args?: Record<string, unknown>,
): Promise<T> {
  try {
    return await invoke<T>(cmd, args);
  } catch (err) {
    throw normalizeIpcError(err);
  }
}

export function normalizeIpcError(err: unknown): IpcError {
  if (typeof err === "object" && err !== null) {
    const maybe = err as { code?: unknown; message?: unknown };
    if (typeof maybe.code === "string" && typeof maybe.message === "string") {
      return { code: maybe.code, message: maybe.message };
    }
  }
  return { code: "unknown", message: String(err) };
}
