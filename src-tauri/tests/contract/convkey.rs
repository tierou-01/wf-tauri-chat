// WF-CUSTOM: M3-T20 单聊会话对端归一纯函数矩阵（收/发/自聊/群聊/聊天室/频道/护栏） [M3-T20]
use wf_tauri_chat_lib::im::convkey::{person_peer, CONV_TYPE_PERSON};

const SELF: &str = "self-user";

/// 单聊接收：target==self -> from_user（对端）。
#[test]
fn person_receive_uses_from_user() {
    assert_eq!(person_peer(0, SELF, "peer-a", SELF), "peer-a");
}

/// 单聊发送：target==peer（发送方视角）-> 原样透传。
#[test]
fn person_send_keeps_target() {
    assert_eq!(person_peer(0, "peer-a", SELF, SELF), "peer-a");
}

/// 自聊：target==self && from_user==self -> 保持 (0,self)。
#[test]
fn person_self_chat_stays_self() {
    assert_eq!(person_peer(0, SELF, SELF, SELF), SELF);
}

/// 群聊不受影响：conv_type=1，target 是 group id。
#[test]
fn group_untouched() {
    assert_eq!(person_peer(1, "group-1", "member-a", SELF), "group-1");
}

/// 聊天室不受影响：conv_type=2。
#[test]
fn chatroom_untouched() {
    assert_eq!(person_peer(2, "room-1", "member-a", SELF), "room-1");
}

/// 频道不受影响：conv_type=4。
#[test]
fn channel_untouched() {
    assert_eq!(person_peer(4, "channel-1", "member-a", SELF), "channel-1");
}

/// 多端自发（from_user==self、target==peer）不触发归一。
#[test]
fn multi_device_self_sync_untouched() {
    assert_eq!(person_peer(0, "peer-a", SELF, SELF), "peer-a");
}

/// R18 护栏：from_user 为空串（异常报文）不归一。
#[test]
fn empty_from_user_guard() {
    assert_eq!(person_peer(0, SELF, "", SELF), SELF);
}

/// 非本人 target 的单聊（异常/第三方视角）原样透传。
#[test]
fn non_self_target_untouched() {
    assert_eq!(person_peer(0, "peer-a", "peer-b", SELF), "peer-a");
}

/// 常量口径：Person == 0。
#[test]
fn person_conv_type_is_zero() {
    assert_eq!(CONV_TYPE_PERSON, 0);
}
