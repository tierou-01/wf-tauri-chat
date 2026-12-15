// WF-CUSTOM: 独立验证补充用例 [2026-12]
// tester 对 Batch A（T1–T4）的独立验证补测，只调用既有公开 API，不改 src/。
// 覆盖缺口（对照 M1 计划 §7 T2/T3/T4 向量清单的评审结论）：
//   G1  AES round-trip 随机数据 property test（既有 V1–V7 全部是固定向量）；
//   G2  Decoder 半包+粘包混合序列 + 帧体错误后继续解析（既有 proptest 只生成
//       合法帧，「帧体解析失败丢弃整帧并继续」的实现声明无用例佐证）；
//   G3  pb 未知字段（varint/bytes/fixed32/fixed64/嵌套 message）跳过后已知
//       字段集不变、re-encode 逐字节一致（既有用例只测 Conversation + varint 型）。
use std::sync::Mutex;

use proptest::prelude::*;
use wf_tauri_chat_lib::crypto::aes;
use wf_tauri_chat_lib::mqtt::MqttError;
use wf_tauri_chat_lib::mqtt::codec::Decoder;
use wf_tauri_chat_lib::mqtt::packet::{Packet, Publish, encode};
use wf_tauri_chat_lib::pb::msgs::{Conversation, Message, MessageContent};
use wf_tauri_chat_lib::pb::wire::{
    FieldValue, WIRE_BYTES, WIRE_FIXED32, WIRE_FIXED64, WIRE_VARINT, Writer, read_fields,
};

/// aes::set_key_len 是进程级全局状态，本文件内用例串行执行避免互相污染
static KEY_LEN_LOCK: Mutex<()> = Mutex::new(());

fn concat_parts(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in parts {
        out.extend_from_slice(p);
    }
    out
}

proptest! {
    /// G1：随机明文/密钥/hour/key_len 下验证 AES round-trip、密文长度公式、
    /// key 派生性质与 hour ±24/25 双向边界（强化 V2/V5/V7）。
    #[test]
    fn aes_round_trip_random_data(
        plain in prop::collection::vec(any::<u8>(), 1..=512),
        user_key in "[a-zA-Z0-9]{0,24}",
        hour in 100u32..(u32::MAX - 100),
        key_len in prop::sample::select(vec![16u8, 32u8]),
    ) {
        let _guard = KEY_LEN_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        aes::set_key_len(key_len).expect("set_key_len");

        // key 派生性质（强化 V2）：前 key_len 个 char 取低位字节，不足补 0；
        // 空 user_key 走内置默认 key（字节值由 V1 黄金向量覆盖，这里只验非全零）
        let key = aes::key_from_user_key(&user_key);
        prop_assert_eq!(key.len(), key_len as usize);
        if user_key.is_empty() {
            prop_assert!(key.iter().any(|&b| b != 0), "默认 key 不应全零");
        } else {
            for (i, ch) in user_key.chars().enumerate() {
                if i < key_len as usize {
                    prop_assert_eq!(key[i], (ch as u32 & 0xff) as u8);
                }
            }
            for i in user_key.chars().count()..key_len as usize {
                prop_assert_eq!(key[i], 0, "不足 key_len 的位应补 0");
            }
        }

        let cipher = aes::encrypt(&plain, &user_key, hour);
        // 密文长度公式：4B hour 前缀 + 明文 + PKCS7 填充（已对齐块时补整块 16B）
        let padded = 4 + plain.len();
        let pad = 16 - padded % 16;
        prop_assert_eq!(cipher.len(), padded + pad, "密文长度不符合 4B 前缀 + PKCS7 公式");

        // round-trip（强化 V7：随机数据）
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour, true), Some(plain.clone()));

        // hour 边界（强化 V5，随机数据 + 双向）：±24 -> Some，±25 -> None；
        // check_time=false 时超界仍可解
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour + 24, true), Some(plain.clone()));
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour + 25, true), None);
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour - 24, true), Some(plain.clone()));
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour - 25, true), None);
        prop_assert_eq!(aes::decrypt(&cipher, &user_key, hour + 25, false), Some(plain.clone()));
    }
}

/// G2：半包 + 粘包 + 错误帧混合序列。
/// 帧序列：正常 PUBLISH / 短 CONNACK(Err) / 非 UTF-8 topic PUBLISH(Err) /
/// PINGREQ+PINGRESP 粘包 / 正常 PUBLISH / 超长剩余长度(Err，置于流尾)。
/// 以「一次性」「混合分片」「逐字节」三种喂入方式验证结果序列一致，
/// 并验证帧体解析错误（ShortConnAck/InvalidUtf8）后解码器继续解析后续帧。
#[test]
fn decoder_mixed_fragment_sticky_and_error_recovery() {
    let publish1 = Publish {
        topic: "SYNTH/frag".to_string(),
        packet_id: Some(1),
        payload: b"SYNTH-p1".to_vec(),
        qos: 1,
        dup: false,
        retain: false,
    };
    let publish2 = Publish {
        topic: "SYNTH/sticky".to_string(),
        packet_id: Some(2),
        payload: b"SYNTH-p2".to_vec(),
        qos: 1,
        dup: false,
        retain: false,
    };
    let p1 = encode(&Packet::Publish(publish1.clone()));
    // 短 CONNACK：body 只有 1B -> ShortConnAck（帧体解析错误，应丢帧继续）
    let e1_short_connack: [u8; 3] = [0x20, 0x01, 0x00];
    // QoS0 PUBLISH，topic 含非法 UTF-8 字节 0xFF -> InvalidUtf8（帧体解析错误）
    let e2_bad_utf8: [u8; 9] = [0x30, 0x07, 0x00, 0x03, 0x61, 0xFF, 0x62, 0x01, 0x02];
    let k1 = encode(&Packet::PingReq);
    let k2 = encode(&Packet::PingResp);
    let p2 = encode(&Packet::Publish(publish2.clone()));
    // 4 字节剩余长度仍续行 -> RemainingLengthTooLong（置于流尾，原因见缺陷清单 DEF-1）
    let e3_overlong: [u8; 5] = [0x30, 0x81, 0x81, 0x81, 0x81];

    let stream = concat_parts(&[
        &p1,
        &e1_short_connack,
        &e2_bad_utf8,
        &k1,
        &k2,
        &p2,
        &e3_overlong,
    ]);

    let expected = vec![
        Ok(Packet::Publish(publish1)),
        Err(MqttError::ShortConnAck),
        Err(MqttError::InvalidUtf8),
        Ok(Packet::PingReq),
        Ok(Packet::PingResp),
        Ok(Packet::Publish(publish2)),
        Err(MqttError::RemainingLengthTooLong),
    ];

    // 一次性喂入
    let mut dec = Decoder::new();
    let once = dec.push(&stream);
    assert_eq!(once, expected, "一次性喂入结果序列");
    assert_eq!(dec.buffered(), 0, "一次性喂入后缓冲应清空");

    // 混合喂入：p1 拆 3 段（半包）-> e1+e2+k1+k2 一把喂（粘包+错误恢复）-> p2+e3 一把喂
    let mut dec = Decoder::new();
    let mut got = Vec::new();
    got.extend(dec.push(&p1[..3]));
    assert!(got.is_empty(), "半包阶段不应出帧");
    got.extend(dec.push(&p1[3..5]));
    assert!(got.is_empty(), "半包阶段不应出帧");
    got.extend(dec.push(&p1[5..]));
    assert_eq!(got.len(), 1, "p1 收全后恰出一帧");
    got.extend(dec.push(&concat_parts(&[&e1_short_connack, &e2_bad_utf8, &k1, &k2])));
    got.extend(dec.push(&concat_parts(&[&p2, &e3_overlong])));
    assert_eq!(got, expected, "混合分片/粘包喂入结果序列");
    assert_eq!(dec.buffered(), 0, "混合喂入后缓冲应清空");

    // 逐字节喂入与一次性一致
    let mut dec = Decoder::new();
    let mut bytewise = Vec::new();
    for b in &stream {
        bytewise.extend(dec.push(&[*b]));
    }
    assert_eq!(bytewise, expected, "逐字节喂入结果序列");
    assert_eq!(dec.buffered(), 0, "逐字节喂入后缓冲应清空");
}

/// G3：未知字段（varint/bytes/fixed32/fixed64/嵌套 message）跳过后，
/// 已知字段完整保留、re-encode 与原始编码逐字节一致（字段集不变）。
#[test]
fn pb_unknown_fields_skipped_reencode_field_set_stable() {
    let original = Message {
        conversation: Conversation {
            r#type: 1,
            target: "SYNTH-user-0001".to_string(),
            line: 2,
        },
        from_user: "SYNTH-user-0001".to_string(),
        content: MessageContent {
            r#type: 0,
            content: "SYNTH 文本".to_string(),
            persist_flag: 3,
            ..MessageContent::default()
        },
        message_id: 4_611_686_018_427_387_905,
        server_timestamp: 1_760_000_000,
        to_user: "SYNTH-user-0002".to_string(),
        to: vec!["SYNTH-user-0003".to_string()],
    };
    let base = original.encode();

    // 追加 5 个未知字段：varint / bytes / fixed32 / fixed64 / 嵌套 message
    let mut aug = base.clone();
    let mut w = Writer::new();
    w.varint_req(100, 0xdead_beef);
    w.bytes(101, b"SYNTH-unknown");
    aug.extend_from_slice(&w.finish());
    // 字段 102 wire 5（fixed32）：tag = (102<<3)|5 = 821 -> B5 06，值 0x12345678 LE
    aug.extend_from_slice(&[0xB5, 0x06, 0x78, 0x56, 0x34, 0x12]);
    // 字段 103 wire 1（fixed64）：tag = (103<<3)|1 = 825 -> B9 06，值 0x0807060504030201 LE
    aug.extend_from_slice(&[0xB9, 0x06, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]);
    // 字段 104 wire 2：嵌套 message，内容为 varint 字段 1 = 9
    let mut nested = Writer::new();
    nested.varint_req(1, 9);
    let mut w2 = Writer::new();
    w2.bytes(104, &nested.finish());
    aug.extend_from_slice(&w2.finish());

    // 1) 结构体解码：未知字段全部跳过，已知字段完整保留
    let decoded = Message::decode(&aug).expect("含未知字段的 Message 应可解");
    assert_eq!(decoded, original, "未知字段跳过后已知字段应完整保留");

    // 2) re-encode 字段集不变：与原始编码逐字节一致（未知字段不回流、已知字段不丢）
    assert_eq!(decoded.encode(), base, "re-encode 应与原始编码逐字节一致");

    // 3) wire 层视角：前缀字段与原始完全一致，尾部恰为 5 个未知字段且 wire type 正确
    let base_fields = read_fields(&base).expect("原始编码可解");
    let aug_fields = read_fields(&aug).expect("追加未知字段后仍可解");
    assert_eq!(
        aug_fields.len(),
        base_fields.len() + 5,
        "尾部应恰有 5 个未知字段"
    );
    assert_eq!(
        &aug_fields[..base_fields.len()],
        base_fields.as_slice(),
        "已知字段前缀不应变化"
    );
    let tail = &aug_fields[base_fields.len()..];
    assert_eq!(tail[0].no, 100);
    assert_eq!(tail[0].wire, WIRE_VARINT);
    assert_eq!(tail[0].value, FieldValue::Varint(0xdead_beef));
    assert_eq!(tail[1].no, 101);
    assert_eq!(tail[1].wire, WIRE_BYTES);
    assert_eq!(tail[1].as_bytes(), Some(b"SYNTH-unknown".as_slice()));
    assert_eq!(tail[2].no, 102);
    assert_eq!(tail[2].wire, WIRE_FIXED32);
    assert_eq!(tail[2].value, FieldValue::Fixed32(0x1234_5678));
    assert_eq!(tail[3].no, 103);
    assert_eq!(tail[3].wire, WIRE_FIXED64);
    assert_eq!(tail[3].value, FieldValue::Fixed64(0x0807_0605_0403_0201));
    assert_eq!(tail[4].no, 104);
    assert_eq!(tail[4].wire, WIRE_BYTES);
    let nested_fields =
        read_fields(tail[4].as_bytes().expect("嵌套 message 字节")).expect("嵌套可解");
    assert_eq!(nested_fields.len(), 1);
    assert_eq!(nested_fields[0].value, FieldValue::Varint(9));

    // 4) MessageContent：未知字段不得污染 Option 字段（data/push_data 仍为 None）
    let content = MessageContent {
        r#type: 5,
        content: "SYNTH".to_string(),
        ..MessageContent::default()
    };
    let mc_base = content.encode();
    let mut mc_aug = mc_base.clone();
    let mut w3 = Writer::new();
    w3.bytes(200, b"SYNTH-x");
    mc_aug.extend_from_slice(&w3.finish());
    let mc = MessageContent::decode(&mc_aug).expect("含未知字段的 MessageContent 应可解");
    assert_eq!(mc.data, None, "未知字段不得误入 data");
    assert_eq!(mc.push_data, None, "未知字段不得误入 push_data");
    assert_eq!(mc, content);
    assert_eq!(
        mc.encode(),
        mc_base,
        "MessageContent re-encode 应逐字节一致"
    );

    // 5) Conversation：bytes 型未知字段跳过（既有用例只测了 varint 型）
    let conv = Conversation {
        r#type: 1,
        target: "SYNTH-user-0001".to_string(),
        line: 2,
    };
    let conv_base = conv.encode();
    let mut conv_aug = conv_base.clone();
    let mut w4 = Writer::new();
    w4.bytes(99, b"SYNTH-u");
    conv_aug.extend_from_slice(&w4.finish());
    let conv_decoded = Conversation::decode(&conv_aug).expect("含 bytes 型未知字段应可解");
    assert_eq!(conv_decoded, conv);
    assert_eq!(
        conv_decoded.encode(),
        conv_base,
        "Conversation re-encode 应逐字节一致"
    );
}
