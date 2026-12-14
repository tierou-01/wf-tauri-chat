// WF-CUSTOM: IPC 事件订阅封装（唯一 @tauri-apps/api/event 引用点） [M3-T22]
// 事件名单一来源仍是 src/lib/dto.ts 的 EVENTS 常量表。
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import { EVENTS } from "./dto";

export type EventHandler<T> = (payload: T) => void;

export async function onEvent<T>(
  event: string,
  handler: EventHandler<T>,
): Promise<UnlistenFn> {
  return listen<T>(event, (eventPayload) => handler(eventPayload.payload as T));
}

export async function listenAll(
  handlers: Partial<Record<string, EventHandler<unknown>>>,
): Promise<UnlistenFn[]> {
  const unlisteners: UnlistenFn[] = [];
  for (const event of Object.values(EVENTS)) {
    const handler = handlers[event];
    if (handler) {
      unlisteners.push(await onEvent(event, handler));
    }
  }
  return unlisteners;
}
