// WF-CUSTOM: 野火IM 桌面客户端协议底座模块树（M1 只做纯函数层） [M1-A1]
// 注意：lib 目标不引用 tauri，避免契约测试二进制链接 libwebkit2gtk
// （本机 EPEL webkit 2.54.3 与 gst 1.26 的符号缺口会让测试进程启动即崩）。
pub mod config;
pub mod crypto;
pub mod im;
pub mod ipc;
pub mod mqtt;
pub mod pb;
pub mod store;
