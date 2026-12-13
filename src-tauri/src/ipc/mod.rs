// WF-CUSTOM: IPC 契约层入口（DTO/事件/命令；M1 只做 Rust API 形态，不引入 tauri） [M1-C2]
// 边界：ipc 只做 command/event DTO（u64 -> String），不含业务逻辑；
// tauri::command 宏包装留 M2/M3 接线，保持本模块可独立编译（headless 不链 tauri）。
pub mod commands;
pub mod dto;
pub mod events;
