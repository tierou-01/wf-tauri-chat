// WF-CUSTOM: 单聊会话对端归一（服务端投递/拉取均不改写 conversation.target） [M3-T20]
// 依据（M3 计划 DP2）：服务端存储的单聊 target 是「发送方视角」的对端；接收方拉取/投递
// 到的报文 conversation.target 恒等于接收者本人，端上必须自行归一，否则所有对端单聊
// 会塌成 (0, self) 一个会话。官方各端 SDK 同样在端上做此归一。

/// 单聊会话类型（ConversationType_Private = 0）。
pub const CONV_TYPE_PERSON: i32 = 0;

/// 单聊会话对端归一：`conv_type == Person(0) && target == self_user` 时取 `from_user`，
/// 其余（群聊/聊天室/频道/自发多端同步/自聊）原样返回 `target`。
///
/// 护栏（DP2 R18）：`from_user` 为空串（异常报文）不归一，避免生成空 target 会话；
/// 自聊（`target == self_user && from_user == self_user`）归一后仍是 `(0, self)`，语义正确。
/// 纯函数、无 IO、可单测；`line` 不参与判定。
pub fn person_peer<'a>(
    conv_type: i32,
    target: &'a str,
    from_user: &'a str,
    self_user: &str,
) -> &'a str {
    if conv_type != CONV_TYPE_PERSON {
        return target;
    }
    // WF-CUSTOM: DEF-G-01 护栏——self_user 为空说明登录态未知，禁止归一（否则 ""=="" 会把
    // 空 target 归一成 from_user，生成伪造对端键） [2026-12]
    if self_user.is_empty() {
        return target;
    }
    if target != self_user {
        return target;
    }
    // WF-CUSTOM: DEF-G-02 护栏——from_user trim 后判空（纯空白串不归一，避免 " " 会话键）；
    // 归一结果仍借用原 from_user（不改变 id 字节语义） [2026-12]
    let trimmed = from_user.trim();
    if trimmed.is_empty() || trimmed == self_user {
        return target;
    }
    from_user
}
