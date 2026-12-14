// WF-CUSTOM: 桌面入口（tauri 只在 gui feature 开启时编译；default 不启用） [M2-T10]
// WF-CUSTOM: M3-T21 入口改为 ipc::tauri::build_handler（command + plugin + 事件泵） [M3-T21]
// Prevents additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[cfg(feature = "gui")]
#[cfg(not(test))]
fn main() {
    wf_tauri_chat_lib::ipc::tauri::build_handler()
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

// WF-CUSTOM: 未启用 gui 时保留可编译的 bin 入口（headless/契约测试构建不链 tauri） [M2-T10]
#[cfg(not(feature = "gui"))]
fn main() {
    eprintln!("wf-tauri-chat: gui feature 未启用（桌面入口需 --features gui 构建）");
}
