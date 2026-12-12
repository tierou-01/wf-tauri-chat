// WF-CUSTOM: pb wire/msgs 契约用例（T3：varint/tag/required 硬断言/解码健壮性/精度） [M1-A2]
use std::fs;

use serde_json::Value;
use wf_tauri_chat_lib::pb::msgs::{
    ConnectAckPayload, Conversation, Message, MessageContent, NotifyMessage, PullMessageRequest,
    PullMessageResult,
};
use wf_tauri_chat_lib::pb::wire::{read_fields, FieldValue, Writer};
use wf_tauri_chat_lib::pb::PbError;

fn fixture() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pb.json");
    let text = fs::read_to_string(path).expect("读取 tests/fixtures/pb.json");
    serde_json::from_str(&text).expect("fixtures 不是合法 JSON")
}

fn hex_of(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

/// varint 边界：0/1/127/128/300/2^32/u64::MAX 与 node 预言机逐字节一致
#[test]
fn varint_boundaries_match_oracle() {
    let fx = fixture();
    let list = fx["varints"].as_array().expect("varints");
    assert_eq!(list.len(), 7);
    for item in list {
        let value: u64 = item["value"]
            .as_str()
            .expect("value")
            .parse()
            .expect("value 不是 u64");
        let mut w = Writer::new();
        w.varint_req(1, value);
        assert_eq!(
            hex_of(&w.finish()),
            item["field_hex"].as_str().expect("field_hex"),
            "varint {value} 编码不一致"
        );
    }
}

/// tag：字段号 15 单字节、16 双字节
#[test]
fn tag_field_number_15_and_16() {
    let fx = fixture();
    let tags = fx["tags"].as_array().expect("tags");
    let t15 = tags
        .iter()
        .find(|t| t["no"].as_u64() == Some(15))
        .expect("tag 15");
    let t16 = tags
        .iter()
        .find(|t| t["no"].as_u64() == Some(16))
        .expect("tag 16");

    let mut w15 = Writer::new();
    w15.varint_req(15, 0);
    let b15 = w15.finish();
    assert_eq!(hex_of(&b15[..1]), t15["tag_hex"].as_str().expect("tag_hex"));
    assert_eq!(b15[0], 0x78, "字段号 15 的 tag 是单字节");

    let mut w16 = Writer::new();
    w16.varint_req(16, 0);
    let b16 = w16.finish();
    assert_eq!(hex_of(&b16[..2]), t16["tag_hex"].as_str().expect("tag_hex"));
    assert_eq!(&b16[..2], &[0x80, 0x01], "字段号 16 的 tag 是双字节");
}

/// required 硬断言：proto2 required 字段即使值为 0/空也必须上线
#[test]
fn required_fields_always_emitted() {
    let fx = fixture();
    let req = &fx["required"];

    // PullMessageRequest{id=0,type=0} -> 08001000（id、type 均 required）
    let pull = PullMessageRequest {
        id: 0,
        r#type: 0,
        delay: 0,
    };
    assert_eq!(
        hex_of(&pull.encode()),
        req["pull_message_request_zero"].as_str().expect("pull")
    );
    assert_eq!(hex_of(&pull.encode()), "08001000");

    // Conversation{type=0,target="",line=0} -> 080012001800（3 个 required）
    let conv = Conversation {
        r#type: 0,
        target: String::new(),
        line: 0,
    };
    assert_eq!(
        hex_of(&conv.encode()),
        req["conversation_zero"].as_str().expect("conv")
    );
    assert_eq!(hex_of(&conv.encode()), "080012001800");

    // MessageContent{type=0} -> 0800（1 个 required）
    let content = MessageContent {
        r#type: 0,
        persist_flag: 0,
        ..MessageContent::default()
    };
    assert_eq!(
        hex_of(&content.encode()),
        req["message_content_zero"].as_str().expect("content")
    );
    assert_eq!(hex_of(&content.encode()), "0800");

    // Message 空值 -> conversation/from_user/content 三个 required 全部上线
    let msg = Message {
        conversation: Conversation::default(),
        from_user: String::new(),
        content: MessageContent::default(),
        message_id: 0,
        server_timestamp: 0,
        to_user: String::new(),
        to: Vec::new(),
    };
    assert_eq!(
        hex_of(&msg.encode()),
        req["message_empty"].as_str().expect("message")
    );
    // conversation 空值也带 3 个 required -> 080012001800；from_user 空串 -> 1200；
    // content 空值带 1 个 required -> 0800
    assert_eq!(hex_of(&msg.encode()), "0a0608001200180012001a020800");
}

/// required 字段数量与字段号核对（以 WFCMessage.java 的 required 标注为准）
#[test]
fn required_field_counts_and_numbers() {
    // Message：conversation=1 / from_user=2 / content=3 共 3 个 required
    let msg = Message::default();
    let fields = read_fields(&msg.encode()).expect("Message 编码可解");
    let required: Vec<u32> = fields
        .iter()
        .filter(|f| matches!(f.no, 1 | 2 | 3))
        .map(|f| f.no)
        .collect();
    assert_eq!(required, vec![1, 2, 3], "Message required 字段号");
    assert_eq!(required.len(), 3, "Message required 字段数量");

    // MessageContent：type=1 共 1 个 required
    let content = MessageContent::default();
    let fields = read_fields(&content.encode()).expect("MessageContent 编码可解");
    let required: Vec<u32> = fields
        .iter()
        .filter(|f| f.no == 1)
        .map(|f| f.no)
        .collect();
    assert_eq!(required, vec![1], "MessageContent required 字段号");
    assert_eq!(required.len(), 1, "MessageContent required 字段数量");
}

/// 解码健壮性：截断 / wire type 3|4 / 字段号 0 -> Err 且不 panic
#[test]
fn decode_rejects_malformed_input() {
    // 截断的 varint（只有 tag 没有值）
    assert_eq!(read_fields(&[0x08]), Err(PbError::TruncatedVarint));
    // 截断的长度前缀
    assert_eq!(
        read_fields(&[0x12, 0x05, 0x61]),
        Err(PbError::LengthOutOfRange)
    );
    // wire type 3 / 4（group）
    assert_eq!(read_fields(&[0x0b]), Err(PbError::GroupWireType(3)));
    assert_eq!(read_fields(&[0x0c]), Err(PbError::GroupWireType(4)));
    // 字段号 0
    assert_eq!(read_fields(&[0x00]), Err(PbError::FieldNumberZero));
    // 未知 wire type 6/7
    assert_eq!(read_fields(&[0x0e]), Err(PbError::UnknownWireType(6)));
    assert_eq!(read_fields(&[0x0f]), Err(PbError::UnknownWireType(7)));
    // 超长 varint（11 个续行字节）
    let long = [0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01];
    assert_eq!(read_fields(&long), Err(PbError::VarintOverflow));
}

/// 未知字段跳过：追加字段号 99 的 varint 不影响 Conversation 解码
#[test]
fn decode_skips_unknown_fields() {
    let conv = Conversation {
        r#type: 1,
        target: "SYNTH-user-0001".to_string(),
        line: 2,
    };
    let mut bytes = conv.encode();
    // 字段号 99 wire 0：tag = (99<<3)|0 = 792 -> 0x98 0x06
    bytes.extend_from_slice(&[0x98, 0x06, 0x2a]);
    let decoded = Conversation::decode(&bytes).expect("未知字段应跳过");
    assert_eq!(decoded, conv);
}

/// F5：同字段号异 wire type 时按字段号+wire type 双匹配，不依赖出现顺序
#[test]
fn decode_matches_field_number_and_wire_type() {
    // 字段号 2 先出现 varint（错误 wire type），再出现 bytes（正确 wire type）；
    // Conversation.target 是 bytes 字段，应取 bytes 值而非先出现的 varint。
    let mut bytes = Vec::new();
    // 字段 2 wire 0 varint: tag = (2<<3)|0 = 0x10, value 0x2a
    bytes.extend_from_slice(&[0x10, 0x2a]);
    // 字段 2 wire 2 bytes: tag = (2<<3)|2 = 0x12, len 3, "SYN"
    bytes.extend_from_slice(&[0x12, 0x03, b'S', b'Y', b'N']);
    // 字段 1 wire 0 varint: tag 0x08, value 1
    bytes.extend_from_slice(&[0x08, 0x01]);
    // 字段 3 wire 0 varint: tag 0x18, value 2
    bytes.extend_from_slice(&[0x18, 0x02]);

    let conv = Conversation::decode(&bytes).expect("双 wire type 应可解");
    assert_eq!(conv.target, "SYN", "应取 bytes 字段而非 varint");
    assert_eq!(conv.r#type, 1);
    assert_eq!(conv.line, 2);
}

/// messageId = 2^62 + 1 round-trip 不掉精度
#[test]
fn message_id_precision_round_trip() {
    let fx = fixture();
    let precision = &fx["message_id_precision"];
    let value: u64 = precision["value"]
        .as_str()
        .expect("value")
        .parse()
        .expect("value 不是 u64");
    assert_eq!(value, 4_611_686_018_427_387_905);

    let mut w = Writer::new();
    w.varint_req(4, value);
    assert_eq!(
        hex_of(&w.finish()),
        precision["field_hex"].as_str().expect("field_hex")
    );

    let msg = Message {
        message_id: value,
        ..Message::default()
    };
    let decoded = Message::decode(&msg.encode()).expect("Message 解码");
    assert_eq!(decoded.message_id, value);
}

/// 脱敏合成 MN/MS/MP/CONNACK 尾包：decode -> re-encode 字节全等
#[test]
fn sanitized_messages_decode_reencode() {
    let fx = fixture();
    let list = fx["messages"].as_array().expect("messages");
    for item in list {
        let id = item["id"].as_str().expect("id");
        let bytes = hex::decode(item["hex"].as_str().expect("hex")).expect("hex");
        let reencoded = match id {
            "mn_notify" => NotifyMessage::decode(&bytes).expect("MN 解码").encode(),
            "ms_message" => Message::decode(&bytes).expect("MS 解码").encode(),
            "mp_pull_result" => PullMessageResult::decode(&bytes)
                .expect("MP 解码")
                .encode(),
            "connect_ack_payload" => ConnectAckPayload::decode(&bytes)
                .expect("CONNACK 尾包解码")
                .encode(),
            other => panic!("未知报文 {other}"),
        };
        assert_eq!(hex_of(&reencoded), hex_of(&bytes), "{id} re-encode 不一致");
    }
}

/// 字段值类型断言：varint 字段解出 Varint，长度前缀字段解出 Bytes
#[test]
fn field_value_types() {
    let fields = read_fields(&[0x08, 0x2a, 0x12, 0x01, 0x61]).expect("read_fields");
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].no, 1);
    assert_eq!(fields[0].value, FieldValue::Varint(42));
    assert_eq!(fields[1].no, 2);
    assert_eq!(fields[1].value, FieldValue::Bytes(vec![b'a']));
}
