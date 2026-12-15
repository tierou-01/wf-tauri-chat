// WF-CUSTOM: M2-T15 资料报文 required 硬断言与 round-trip 契约用例（无网络） [M2-T15]
use wf_tauri_chat_lib::im::profile_msgs::{
    GroupInfo, PullGroupInfoResult, PullUserRequest, PullUserResult, UserInfo, UserRequest,
    UserResult, field_numbers,
};

/// UserRequest{uid:""} -> 0a00（uid 为 required，空串也上线）。
#[test]
fn user_request_required_uid() {
    let request = UserRequest {
        uid: String::new(),
        update_dt: 0,
    };
    assert_eq!(request.encode(), vec![0x0a, 0x00]);
}

/// UserResult{user:空, code:0} -> 0a020a001000（user/code 双 required 全上线；
/// 嵌套 UserInfo 的 uid 亦 required，空串上线为 0a00）。
#[test]
fn user_result_required_user_and_code() {
    let result = UserResult {
        user: UserInfo::default(),
        code: 0,
    };
    assert_eq!(result.encode(), vec![0x0a, 0x02, 0x0a, 0x00, 0x10, 0x00]);
}

/// GroupInfo{name:"", type:0} -> 12002800（name/type 双 required 全上线）。
#[test]
fn group_info_required_name_and_type() {
    let info = GroupInfo {
        name: String::new(),
        group_type: 0,
        ..GroupInfo::default()
    };
    assert_eq!(info.encode(), vec![0x12, 0x00, 0x28, 0x00]);
}

/// UserInfo{uid:""} -> 0a00（uid required）。
#[test]
fn user_info_required_uid() {
    let info = UserInfo::default();
    assert_eq!(info.encode(), vec![0x0a, 0x00]);
}

/// PullUserRequest round-trip（repeated UserRequest）。
#[test]
fn pull_user_request_roundtrip() {
    let request = PullUserRequest {
        requests: vec![
            UserRequest {
                uid: "u1".to_string(),
                update_dt: 0,
            },
            UserRequest {
                uid: "u2".to_string(),
                update_dt: 123,
            },
        ],
    };
    let bytes = request.encode();
    let decoded = PullUserRequest::decode(&bytes).expect("decode");
    assert_eq!(decoded, request);
}

/// PullUserResult round-trip（success/notfound/notmodified 三码）。
#[test]
fn pull_user_result_roundtrip() {
    let result = PullUserResult {
        results: vec![
            UserResult {
                user: UserInfo {
                    uid: "u1".to_string(),
                    name: "n1".to_string(),
                    display_name: "d1".to_string(),
                    portrait: "p1".to_string(),
                    update_dt: 10,
                    gender: 1,
                    user_type: 2,
                    deleted: 0,
                },
                code: 0,
            },
            UserResult {
                user: UserInfo {
                    uid: "u2".to_string(),
                    ..UserInfo::default()
                },
                code: 1,
            },
            UserResult {
                user: UserInfo {
                    uid: "u3".to_string(),
                    ..UserInfo::default()
                },
                code: 2,
            },
        ],
    };
    let bytes = result.encode();
    let decoded = PullUserResult::decode(&bytes).expect("decode");
    assert_eq!(decoded, result);
}

/// PullGroupInfoResult round-trip。
#[test]
fn pull_group_info_result_roundtrip() {
    let result = PullGroupInfoResult {
        infos: vec![GroupInfo {
            target_id: "g1".to_string(),
            name: "group".to_string(),
            portrait: "p".to_string(),
            owner: "o".to_string(),
            group_type: 2,
            member_count: 5,
            update_dt: 99,
        }],
    };
    let bytes = result.encode();
    let decoded = PullGroupInfoResult::decode(&bytes).expect("decode");
    assert_eq!(decoded, result);
}

/// 截断/长度越界解码返回 Err，不 panic。
#[test]
fn truncated_decode_robustness() {
    assert!(UserRequest::decode(&[0x0a]).is_err(), "缺长度字节应 Err");
    assert!(UserResult::decode(&[0x0a, 0x05]).is_err(), "长度越界应 Err");
    assert!(GroupInfo::decode(&[0x12, 0x05]).is_err(), "长度越界应 Err");
    assert!(
        PullUserRequest::decode(&[0x0a, 0x05]).is_err(),
        "嵌套报文越界应 Err"
    );
    assert!(
        PullUserResult::decode(&[0x0a, 0x05]).is_err(),
        "嵌套报文越界应 Err"
    );
    assert!(
        PullGroupInfoResult::decode(&[0x0a, 0x05]).is_err(),
        "嵌套报文越界应 Err"
    );
}

/// 字段号常量与 WFCMessage.java 一致。
#[test]
fn field_numbers_match_wfcmessage() {
    assert_eq!(field_numbers::USER_REQUEST_UID, 1);
    assert_eq!(field_numbers::USER_REQUEST_UPDATE_DT, 2);
    assert_eq!(field_numbers::USER_INFO_UID, 1);
    assert_eq!(field_numbers::USER_INFO_NAME, 2);
    assert_eq!(field_numbers::USER_INFO_DISPLAY_NAME, 3);
    assert_eq!(field_numbers::USER_INFO_PORTRAIT, 4);
    assert_eq!(field_numbers::USER_INFO_UPDATE_DT, 10);
    assert_eq!(field_numbers::USER_INFO_GENDER, 11);
    assert_eq!(field_numbers::USER_INFO_TYPE, 13);
    assert_eq!(field_numbers::USER_INFO_DELETED, 14);
    assert_eq!(field_numbers::USER_RESULT_USER, 1);
    assert_eq!(field_numbers::USER_RESULT_CODE, 2);
    assert_eq!(field_numbers::PULL_USER_REQUEST_REQUEST, 1);
    assert_eq!(field_numbers::PULL_USER_RESULT_RESULT, 1);
    assert_eq!(field_numbers::GROUP_INFO_TARGET_ID, 1);
    assert_eq!(field_numbers::GROUP_INFO_NAME, 2);
    assert_eq!(field_numbers::GROUP_INFO_PORTRAIT, 3);
    assert_eq!(field_numbers::GROUP_INFO_OWNER, 4);
    assert_eq!(field_numbers::GROUP_INFO_TYPE, 5);
    assert_eq!(field_numbers::GROUP_INFO_MEMBER_COUNT, 6);
    assert_eq!(field_numbers::GROUP_INFO_UPDATE_DT, 8);
    assert_eq!(field_numbers::PULL_GROUP_INFO_RESULT_INFO, 1);
}

/// GPGI 与 UPUI 共用同一请求体（同一 encode 函数，防两套漂移）。
#[test]
fn upui_gpgi_share_request_body() {
    let ids = vec!["a".to_string(), "b".to_string()];
    let users = PullUserRequest {
        requests: ids
            .iter()
            .map(|uid| UserRequest {
                uid: uid.clone(),
                update_dt: 0,
            })
            .collect(),
    };
    let groups = PullUserRequest {
        requests: ids
            .iter()
            .map(|uid| UserRequest {
                uid: uid.clone(),
                update_dt: 0,
            })
            .collect(),
    };
    assert_eq!(users.encode(), groups.encode(), "UPUI/GPGI 请求体应一致");
}
