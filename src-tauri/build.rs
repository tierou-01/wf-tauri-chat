// WF-CUSTOM: M2-T10 gui feature 门控——未启用 gui 时不运行 tauri-build（避免 DEP_TAURI_DEV 缺失 panic） [M2-T10]
fn main() {
    if std::env::var_os("CARGO_FEATURE_GUI").is_some() {
        tauri_build::build()
    }
}
