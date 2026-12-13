// WF-CUSTOM: MS 发送文本（MessageContent/Message 组装 + MS ack 双 BE64 解析） [M1-C1]
// 协议事实（只读核对 im-server SendMessageHandler/Qos1PublishHandler 与 wf-cli-chat/lib/wfc.mjs）：
//   - 请求 topic=MS，体为 Message{conversation, from_user, content}（3 个 proto2 required 全上线）；
//   - MessageContent{type=0, searchable_content, push_content<=60, persist_flag=3}（content 留空）；
//   - MS ack 响应体（AES 解密后）= BE64 messageId + BE64 timestamp（16B）；
//   - 非 0 errorCode 由 ImSession::request 映射 ImError::Server(u8)，文案见 im/error.rs。
use crate::im::engine::store_error_category;
use crate::im::error::ImError;
use crate::im::session::ImSession;
use crate::pb::msgs::{Conversation, Message, MessageContent};
use crate::store::db::Db;
use crate::store::error::StoreError;
use crate::store::message::{MsgStatus, StoredMessage};
use crate::store::outbox::{OutboxEntry, OutboxStore};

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

/// ImError -> outbox.error_code（类别化文案，不含 token/secret/内容明文）。
pub fn error_code_of(err: &ImError) -> String {
    match err {
        ImError::Auth(_) => "auth".to_string(),
        ImError::Protocol(_) => "protocol".to_string(),
        ImError::Server(code) => format!("server:{code}"),
        ImError::Transport(_) => "transport".to_string(),
        ImError::Timeout => "timeout".to_string(),
    }
}

/// StoreError -> ImError（只保留类别，不透传 Io 文案里的路径）。
fn store_to_im(err: StoreError) -> ImError {
    ImError::Protocol(format!("store: {}", store_error_category(&err)))
}

/// pb Message -> 发送占位 StoredMessage（message_id 强制 None，status=Sending）。
fn stored_from_message(message: &Message, local_ts: i64) -> StoredMessage {
    StoredMessage {
        seq: None,
        message_id: None,
        conv_type: message.conversation.r#type,
        target: message.conversation.target.clone(),
        line: message.conversation.line,
        from_user: message.from_user.clone(),
        to_user: message.to_user.clone(),
        content_type: message.content.r#type,
        searchable: message.content.searchable_content.clone(),
        push_content: message.content.push_content.clone(),
        raw_content: None,
        persist_flag: message.content.persist_flag,
        server_ts: message.server_timestamp,
        local_ts,
        status: MsgStatus::Sending,
        error_code: None,
        is_from_self: true,
        gap_before: false,
    }
}

/// outbox 条目 -> 重发用 pb Message（保留原会话/正文/persist_flag）。
fn message_from_entry(entry: &OutboxEntry) -> Message {
    Message {
        conversation: Conversation {
            r#type: entry.conv_type,
            target: entry.target.clone(),
            line: entry.line,
        },
        from_user: entry.from_user.clone(),
        content: MessageContent {
            r#type: entry.content_type,
            searchable_content: entry.searchable.clone(),
            push_content: entry.push_content.clone(),
            content: String::new(),
            persist_flag: entry.persist_flag,
            ..MessageContent::default()
        },
        message_id: 0,
        server_timestamp: 0,
        to_user: entry.to_user.clone(),
        to: Vec::new(),
    }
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
        self.send_message_raw(&message).await
    }

    /// 发送任意 pb Message（MS ack 双 BE64 解析；send_text/resend 共用）。
    async fn send_message_raw(&self, message: &Message) -> Result<Sent, ImError> {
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

    /// 带发送队列的文本发送（T16）：prepare 占位 -> MS -> ack 回填 / 失败标记。
    ///
    /// WF-CUSTOM: 不改 M1 冻结签名 send_text；本方法为 M2 新增包装，失败只标记不自动重试
    /// （重试策略属 M3，由 UI 显式调用 resend_message） [M2-T16]
    pub async fn send_text_with_store(
        &self,
        db: &Db,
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
        let stored = stored_from_message(&message, self.clock().now_ms());
        let seq = OutboxStore::prepare(db, &stored).await.map_err(store_to_im)?;
        match self.send_message_raw(&message).await {
            Ok(sent) => {
                OutboxStore::attach_ack(db, seq, sent.message_id, sent.server_timestamp)
                    .await
                    .map_err(store_to_im)?;
                Ok(sent)
            }
            Err(err) => {
                let _ = OutboxStore::mark_failed(db, seq, &error_code_of(&err)).await;
                Err(err)
            }
        }
    }

    /// 重发 outbox 条目（T16）：retry_count+1 后按原会话/正文重发，ack 回填或失败标记。
    pub async fn resend_message(&self, db: &Db, seq: i64) -> Result<Sent, ImError> {
        let entry = OutboxStore::resend_take(db, seq).await.map_err(store_to_im)?;
        let message = message_from_entry(&entry);
        match self.send_message_raw(&message).await {
            Ok(sent) => {
                OutboxStore::attach_ack(db, seq, sent.message_id, sent.server_timestamp)
                    .await
                    .map_err(store_to_im)?;
                Ok(sent)
            }
            Err(err) => {
                let _ = OutboxStore::mark_failed(db, seq, &error_code_of(&err)).await;
                Err(err)
            }
        }
    }
}
