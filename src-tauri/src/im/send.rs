// WF-CUSTOM: MS 发送文本（MessageContent/Message 组装 + MS ack 双 BE64 解析） [M1-C1]
// 协议事实（只读核对 im-server SendMessageHandler/Qos1PublishHandler 与 wf-cli-chat/lib/wfc.mjs）：
//   - 请求 topic=MS，体为 Message{conversation, from_user, content}（3 个 proto2 required 全上线）；
//   - MessageContent{type=0, searchable_content, push_content<=60, persist_flag=3}（content 留空）；
//   - MS ack 响应体（AES 解密后）= BE64 messageId + BE64 timestamp（16B）；
//   - 非 0 errorCode 由 ImSession::request 映射 ImError::Server(u8)，文案见 im/error.rs。
use crate::im::error::ImError;
use crate::im::session::ImSession;
use crate::pb::msgs::{Conversation, Message, MessageContent};

/// MS topic（发送消息）
pub const SEND_TOPIC: &str = "MS";

/// 文本消息内容类型（ProtoConstants.ContentType.Text）
pub const TEXT_CONTENT_TYPE: i32 = 0;

/// 文本消息持久化标志（PersistFlag.Persist_And_Count = 3）
pub const TEXT_PERSIST_FLAG: i32 = 3;

/// push_content 最大字符数（计划 §7.3：push_content<=60 截断）
pub const PUSH_CONTENT_MAX_CHARS: usize = 60;

/// MS ack 响应体长度（BE64 messageId + BE64 timestamp）
pub const MS_ACK_LEN: usize = 16;

/// 发送成功结果（冻结签名 send_text(..)->Sent）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sent {
    /// 服务端分配的消息 id（u64 全链路；IPC 转 string）
    pub message_id: u64,
    /// 服务端时间戳（毫秒）
    pub server_timestamp: i64,
}

/// 截断 push_content 到 <=60 字符（按字符而非字节，避免 UTF-8 边界截断）。
pub fn truncate_push_content(text: &str) -> String {
    text.chars().take(PUSH_CONTENT_MAX_CHARS).collect()
}

/// 组装文本 Message（供 send_text 与黄金用例共用）。
///
/// WF-CUSTOM: from_user 是 proto2 required，服务端会用连接身份覆盖；这里填登录 userId
/// 只为满足 required 校验。正文契约位置是 searchable_content（oracle sendText 不设
/// content，官方生态 decode 只读 searchableContent）；content 留空，避免 64KB 限额三份计入 [M1-C1]
pub fn build_text_message(
    conv_type: i32,
    target: &str,
    from_user: &str,
    text: &str,
    line: i32,
) -> Message {
    let content = MessageContent {
        r#type: TEXT_CONTENT_TYPE,
        searchable_content: text.to_string(),
        push_content: truncate_push_content(text),
        content: String::new(),
        persist_flag: TEXT_PERSIST_FLAG,
        ..MessageContent::default()
    };
    Message {
        conversation: Conversation {
            r#type: conv_type,
            target: target.to_string(),
            line,
        },
        from_user: from_user.to_string(),
        content,
        ..Message::default()
    }
}

impl ImSession {
    /// 发送文本消息（冻结签名 send_text(..)->Sent）。
    ///
    /// WF-CUSTOM: MS ack 响应体为 AES 解密后的 16B（BE64 messageId + BE64 timestamp）；
    /// 非 0 code 已在 request() 映射 Server(u8)，此处只处理成功路径 [M1-C1]
    pub async fn send_text(
        &self,
        conv_type: i32,
        target: &str,
        text: &str,
        line: i32,
    ) -> Result<Sent, ImError> {
        let message = build_text_message(
            conv_type,
            target,
            &self.login_result().user_id,
            text,
            line,
        );
        let buf = message.encode();
        let resp = self.request(SEND_TOPIC, &buf).await?;
        let data = resp.ok_or_else(|| {
            ImError::Protocol("MS ack 缺少响应体（期望 16B 双 BE64）".to_string())
        })?;
        if data.len() < MS_ACK_LEN {
            return Err(ImError::Protocol(format!(
                "MS ack 长度不足: {}（期望 {}B）",
                data.len(),
                MS_ACK_LEN
            )));
        }
        let mut id_bytes = [0u8; 8];
        id_bytes.copy_from_slice(&data[0..8]);
        let mut ts_bytes = [0u8; 8];
        ts_bytes.copy_from_slice(&data[8..16]);
        Ok(Sent {
            message_id: u64::from_be_bytes(id_bytes),
            server_timestamp: i64::from_be_bytes(ts_bytes),
        })
    }
}
