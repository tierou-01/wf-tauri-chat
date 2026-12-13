// WF-CUSTOM: 桌面入口（tauri 只在 gui feature 开启时编译；default 不启用） [M2-T10]
// Prevents additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

// Learn more about Tauri commands at https://tauri.app/develop/calling-rust/
#[cfg(feature = "gui")]
#[cfg(not(test))]
#[tauri::command]
fn greet(name: &str) -> String {
    format!("Hello, {}! You've been greeted from Rust!", name)
}

#[cfg(feature = "gui")]
#[cfg(not(test))]
#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .invoke_handler(tauri::generate_handler![greet])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

#[cfg(feature = "gui")]
#[cfg(not(test))]
fn main() {
    run()
}

// WF-CUSTOM: 未启用 gui 时保留可编译的 bin 入口（headless/契约测试构建不链 tauri） [M2-T10]
#[cfg(not(feature = "gui"))]
fn main() {
    eprintln!("wf-tauri-chat: gui feature 未启用（桌面入口需 --features gui 构建）");
}
