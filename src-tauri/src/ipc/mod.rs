// WF-CUSTOM: IPC 契约层入口（DTO/事件/命令；M1 只做 Rust API 形态，不引入 tauri） [M1-C2]
// 边界：ipc 只做 command/event DTO（u64 -> String），不含业务逻辑；
// tauri::command 宏包装留 M2/M3 接线，保持本模块可独立编译（headless 不链 tauri）。
pub mod commands;
// WF-CUSTOM: T24 诊断导出包（脱敏；非 gui 可测，供 H 门禁⑧） [2026-12]
pub mod diagnostics;
pub mod dto;
pub mod events;

// WF-CUSTOM: M3-T21 Tauri 适配层（全仓唯一 tauri 宏/emit 出现处；gui feature 门控） [M3-T21]
#[cfg(feature = "gui")]
pub mod tauri;
