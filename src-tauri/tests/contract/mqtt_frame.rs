// WF-CUSTOM: mqtt 帧层契约用例（T4：CONNECT 黄金字节/剩余长度/尾包/流式解码/proptest） [M1-A2]
use std::fs;

use proptest::prelude::*;
use serde_json::Value;
use wf_tauri_chat_lib::mqtt::MqttError;
use wf_tauri_chat_lib::mqtt::codec::Decoder;
use wf_tauri_chat_lib::mqtt::packet::{
    ConnAck, Connect, Packet, PacketIdAllocator, PubAck, Publish, Will, encode, encode_len,
};

fn fixture() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mqtt.json");
    let text = fs::read_to_string(path).expect("读取 tests/fixtures/mqtt.json");
    serde_json::from_str(&text).expect("fixtures 不是合法 JSON")
}

fn hex_of(bytes: &[u8]) -> String {
    hex::encode(bytes)
}

fn connect_from_opts(opts: &Value) -> Connect {
    let will = opts.get("will").and_then(|w| {
        w.as_object().map(|w| Will {
            topic: w["topic"].as_str().unwrap_or_default().to_string(),
            payload: w["payload"]
                .as_str()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
            qos: w["qos"].as_u64().unwrap_or(0) as u8,
            retain: w["retain"].as_bool().unwrap_or(false),
        })
    });
    Connect {
        client_id: opts["clientId"].as_str().unwrap_or_default().to_string(),
        username: opts["username"].as_str().map(|s| s.to_string()),
        password: opts["passwordHex"]
            .as_str()
            .map(|h| hex::decode(h).expect("passwordHex")),
        keepalive: opts["keepalive"].as_u64().unwrap_or(0) as u16,
        clean_session: opts["clean"].as_bool().unwrap_or(false),
        will,
    }
}

/// CONNECT 与 node _encodeConnect 输出 hex 全等（level=4、flags=0xC2、password 原始密文字节）
#[test]
fn connect_matches_oracle_hex() {
    let fx = fixture();
    let list = fx["connects"].as_array().expect("connects");
    assert_eq!(list.len(), 3);
    for item in list {
        let id = item["id"].as_str().expect("id");
        let connect = connect_from_opts(&item["opts"]);
        let bytes = encode(&Packet::Connect(connect));
        assert_eq!(
            hex_of(&bytes),
            item["hex"].as_str().expect("hex"),
            "{id} CONNECT 与预言机不一致"
        );
    }

    // 显式断言 flags=0xC2（username+password+clean_session）
    let item = list
        .iter()
        .find(|i| i["id"].as_str() == Some("connect_user_pass_clean"))
        .expect("connect_user_pass_clean");
    let bytes = encode(&Packet::Connect(connect_from_opts(&item["opts"])));
    assert_eq!(bytes[0], 0x10, "CONNECT 报文头");
    // body 从 index 2 开始：[00 04 "MQTT"][level][flags][keepalive BE16]...
    assert_eq!(
        bytes[2..8],
        [0x00, 0x04, b'M', b'Q', b'T', b'T'],
        "协议名 MQTT"
    );
    assert_eq!(bytes[8], 4, "protocol level = 4");
    assert_eq!(bytes[9], 0xC2, "flags = username+password+clean_session");
    // password 段是原始密文字节（非 base64），长度前缀 0x0010
    let password_hex = item["opts"]["passwordHex"].as_str().expect("passwordHex");
    assert!(
        hex_of(&bytes).contains(password_hex),
        "password 必须是原始密文字节"
    );
}

/// 剩余长度编码 0/127/128/16383/16384/268435455；超过上限 -> Err
#[test]
fn remaining_length_encoding() {
    let fx = fixture();
    let list = fx["lengths"].as_array().expect("lengths");
    assert_eq!(list.len(), 6);
    for item in list {
        let value = item["value"].as_u64().expect("value") as u32;
        let bytes = encode_len(value).expect("合法长度");
        assert_eq!(
            hex_of(&bytes),
            item["hex"].as_str().expect("hex"),
            "剩余长度 {value} 编码不一致"
        );
    }
    assert_eq!(
        encode_len(268_435_456),
        Err(MqttError::RemainingLengthTooLarge(268_435_456))
    );
}

/// 剩余长度 >4 字节续行 -> Err（不 panic，且丢弃帧头后可继续解析）
#[test]
fn decoder_rejects_overlong_remaining_length() {
    let mut dec = Decoder::new();
    let results = dec.push(&[0x30, 0x81, 0x81, 0x81, 0x81]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], Err(MqttError::RemainingLengthTooLong));
    assert_eq!(dec.buffered(), 0, "非法帧头应被丢弃");
}

/// F1：畸形帧（4 字节续行长度）后跟合法 CONNECT，一次性 push 应产出 [Err, Ok] 且缓冲清空；
/// 逐字节喂入结果与一次性喂入全等（修复前同 chunk 后续合法帧会滞留缓冲）。
#[test]
fn decoder_malformed_frame_then_valid_frame_same_chunk() {
    let connect = Connect {
        client_id: "SYNTH-client".to_string(),
        username: None,
        password: None,
        keepalive: 60,
        clean_session: true,
        will: None,
    };
    let valid = encode(&Packet::Connect(connect.clone()));
    let malformed: [u8; 5] = [0x30, 0x81, 0x81, 0x81, 0x81];

    let mut stream = Vec::new();
    stream.extend_from_slice(&malformed);
    stream.extend_from_slice(&valid);

    let mut dec = Decoder::new();
    let results = dec.push(&stream);
    assert_eq!(results.len(), 2, "畸形帧后应继续解析合法帧");
    assert_eq!(results[0], Err(MqttError::RemainingLengthTooLong));
    assert_eq!(
        results[1].as_ref().expect("CONNECT"),
        &Packet::Connect(connect)
    );
    assert_eq!(dec.buffered(), 0, "一次性喂入后缓冲应清空");

    // 逐字节喂入与一次性喂入全等
    let mut dec = Decoder::new();
    let mut bytewise = Vec::new();
    for b in &stream {
        bytewise.extend(dec.push(&[*b]));
    }
    assert_eq!(bytewise, results, "逐字节喂入应与一次性喂入全等");
    assert_eq!(dec.buffered(), 0, "逐字节喂入后缓冲应清空");
}

/// CONNACK 解析保留 body[0]（ack flags）/body[1]（code）/body[2..]（野火尾包）
#[test]
fn connack_preserves_ack_flags_code_and_tail() {
    // 0x20 header, len=5, ack_flags=0x01, code=0x00, tail=0a0b0c
    let mut dec = Decoder::new();
    let results = dec.push(&[0x20, 0x05, 0x01, 0x00, 0x0a, 0x0b, 0x0c]);
    assert_eq!(results.len(), 1);
    let packet = results[0].as_ref().expect("CONNACK 应解析成功");
    match packet {
        Packet::ConnAck(ack) => {
            assert_eq!(ack.ack_flags, 0x01);
            assert!(ack.session_present());
            assert_eq!(ack.code, 0x00);
            assert_eq!(ack.payload, vec![0x0a, 0x0b, 0x0c]);
        }
        other => panic!("期望 CONNACK，实际 {other:?}"),
    }
    // 编码回写一致
    let ack = ConnAck {
        ack_flags: 0x01,
        code: 0x00,
        payload: vec![0x0a, 0x0b, 0x0c],
    };
    assert_eq!(hex_of(&encode(&Packet::ConnAck(ack))), "200501000a0b0c");
}

/// PUBACK 保留 extra 字节（含 0 长）
#[test]
fn puback_preserves_extra() {
    let mut dec = Decoder::new();
    let results = dec.push(&[0x40, 0x04, 0x00, 0x01, 0x0a, 0x0b]);
    assert_eq!(results.len(), 1);
    match results[0].as_ref().expect("PUBACK") {
        Packet::PubAck(ack) => {
            assert_eq!(ack.packet_id, 1);
            assert_eq!(ack.extra, vec![0x0a, 0x0b]);
        }
        other => panic!("期望 PUBACK，实际 {other:?}"),
    }

    // 0 长 extra
    let mut dec = Decoder::new();
    let results = dec.push(&[0x40, 0x02, 0x00, 0x01]);
    assert_eq!(results.len(), 1);
    match results[0].as_ref().expect("PUBACK 0 长") {
        Packet::PubAck(ack) => {
            assert_eq!(ack.packet_id, 1);
            assert!(ack.extra.is_empty());
        }
        other => panic!("期望 PUBACK，实际 {other:?}"),
    }

    // 编码回写一致
    let ack = PubAck {
        packet_id: 1,
        extra: vec![0x0a, 0x0b],
    };
    assert_eq!(hex_of(&encode(&Packet::PubAck(ack))), "400400010a0b");
}

/// PUBLISH QoS1 flags=0x02；QoS0 不带 packetId
#[test]
fn publish_qos1_flags() {
    let publish = Publish {
        topic: "SYNTH/topic".to_string(),
        packet_id: Some(7),
        payload: b"SYNTH-payload".to_vec(),
        qos: 1,
        dup: false,
        retain: false,
    };
    let bytes = encode(&Packet::Publish(publish.clone()));
    assert_eq!(bytes[0], 0x32, "PUBLISH QoS1 flags = 0x02");

    let mut dec = Decoder::new();
    let results = dec.push(&bytes);
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].as_ref().expect("PUBLISH"),
        &Packet::Publish(publish)
    );

    let qos0 = Publish {
        topic: "SYNTH/topic".to_string(),
        packet_id: None,
        payload: b"SYNTH-payload".to_vec(),
        qos: 0,
        dup: false,
        retain: false,
    };
    let bytes = encode(&Packet::Publish(qos0.clone()));
    assert_eq!(bytes[0], 0x30, "PUBLISH QoS0 flags = 0x00");
    let mut dec = Decoder::new();
    let results = dec.push(&bytes);
    assert_eq!(
        results[0].as_ref().expect("PUBLISH QoS0"),
        &Packet::Publish(qos0)
    );
}

/// packetId 分配 0xffff -> 1 回绕
#[test]
fn packet_id_wraps_after_ffff() {
    let mut alloc = PacketIdAllocator::new();
    for expected in 1u16..=0xfffe {
        assert_eq!(alloc.next_id(|_| false).expect("分配"), expected);
    }
    assert_eq!(alloc.next_id(|_| false).expect("分配"), 0xffff);
    assert_eq!(
        alloc.next_id(|_| false).expect("分配"),
        1,
        "0xffff 之后回绕到 1"
    );
    assert_eq!(alloc.next_id(|_| false).expect("分配"), 2);
}

/// WF-CUSTOM: 分配跳过 Pending 占用 id（回绕扫描），表满返回 PacketIdExhausted [B2]
#[test]
fn packet_id_skips_in_use_and_reports_exhaustion() {
    let mut alloc = PacketIdAllocator::new();
    // 1 被 Pending 占用 -> 跳过到 2
    let id = alloc.next_id(|id| id == 1).expect("应跳过占用 id");
    assert_eq!(id, 2);
    // 回绕后 1 仍占用 -> 跳过到 2（2 未被占用）
    let mut alloc = PacketIdAllocator::new();
    for _ in 0..0xffff {
        alloc.next_id(|_| false).expect("分配");
    }
    // 此时 next 已回绕到 1；1 占用 -> 应跳过到 2
    assert_eq!(alloc.next_id(|id| id == 1).expect("回绕后跳过"), 2);
    // 表满：1..=0xffff 全部占用 -> 报错
    assert_eq!(
        PacketIdAllocator::new().next_id(|_| true),
        Err(MqttError::PacketIdExhausted)
    );
}

/// WF-CUSTOM: Packet::Connect Debug 脱敏 password，错误文案只用报文类型名 [B3]
#[test]
fn connect_debug_redacts_password_and_type_name_is_stable() {
    let connect = Connect {
        client_id: "SYNTH-client".to_string(),
        username: Some("SYNTH-user".to_string()),
        password: Some(vec![0xDE, 0xAD, 0xBE, 0xEF]),
        keepalive: 120,
        clean_session: true,
        will: None,
    };
    let dbg = format!("{:?}", Packet::Connect(connect.clone()));
    assert!(dbg.contains("***"), "password 应显示 ***: {dbg}");
    assert!(!dbg.contains("222"), "password 字节不得出现: {dbg}");
    assert!(!dbg.contains("173"), "password 字节不得出现: {dbg}");
    assert!(
        dbg.contains("SYNTH-client"),
        "client_id 非机密可显示: {dbg}"
    );
    assert_eq!(Packet::Connect(connect).type_name(), "CONNECT");
    assert_eq!(
        Packet::ConnAck(ConnAck {
            ack_flags: 0,
            code: 0,
            payload: Vec::new()
        })
        .type_name(),
        "CONNACK"
    );
}

/// 粘包：一次 push 两个帧 -> 两个结果
#[test]
fn decoder_handles_sticky_packets() {
    let mut stream = Vec::new();
    stream.extend_from_slice(&encode(&Packet::PingReq));
    stream.extend_from_slice(&encode(&Packet::PingResp));
    let mut dec = Decoder::new();
    let results = dec.push(&stream);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].as_ref().expect("PINGREQ"), &Packet::PingReq);
    assert_eq!(results[1].as_ref().expect("PINGRESP"), &Packet::PingResp);
    assert_eq!(dec.buffered(), 0);
}

/// 分片：帧未收全时不出结果，收全后恰好出一个
#[test]
fn decoder_handles_fragmentation() {
    let publish = Publish {
        topic: "SYNTH/topic".to_string(),
        packet_id: Some(9),
        payload: b"SYNTH-payload".to_vec(),
        qos: 1,
        dup: false,
        retain: false,
    };
    let bytes = encode(&Packet::Publish(publish.clone()));
    let mut dec = Decoder::new();
    let mut results = Vec::new();
    for (i, chunk) in bytes.chunks(2).enumerate() {
        let out = dec.push(chunk);
        if i + 1 < bytes.chunks(2).count() {
            assert!(out.is_empty(), "帧未收全不应出结果");
        } else {
            results.extend(out);
        }
    }
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].as_ref().expect("PUBLISH"),
        &Packet::Publish(publish)
    );
}

fn packet_strategy() -> impl Strategy<Value = Packet> {
    prop_oneof![
        Just(Packet::PingReq),
        Just(Packet::PingResp),
        (any::<u16>(), prop::collection::vec(any::<u8>(), 0..16)).prop_map(|(id, extra)| {
            Packet::PubAck(PubAck {
                packet_id: id,
                extra,
            })
        }),
        (
            any::<u16>(),
            "[a-zA-Z0-9/._-]{1,12}",
            prop::collection::vec(any::<u8>(), 0..32)
        )
            .prop_map(|(id, topic, payload)| Packet::Publish(Publish {
                topic,
                packet_id: Some(id),
                payload,
                qos: 1,
                dup: false,
                retain: false,
            })),
        (
            any::<u8>(),
            any::<u8>(),
            prop::collection::vec(any::<u8>(), 0..16)
        )
            .prop_map(|(ack_flags, code, payload)| Packet::ConnAck(ConnAck {
                ack_flags,
                code,
                payload,
            })),
    ]
}

proptest! {
    /// 随机切片逐字节喂入 Decoder 结果与一次性喂入一致
    #[test]
    fn decoder_chunking_is_deterministic(
        packets in prop::collection::vec(packet_strategy(), 0..8),
        chunks in prop::collection::vec(1usize..=8, 0..16),
    ) {
        let mut stream = Vec::new();
        for p in &packets {
            stream.extend_from_slice(&encode(p));
        }

        let mut once_dec = Decoder::new();
        let once = once_dec.push(&stream);

        // 随机切片
        let mut chunk_dec = Decoder::new();
        let mut chunked = Vec::new();
        let mut idx = 0usize;
        let mut ci = 0usize;
        while idx < stream.len() {
            let n = chunks
                .get(ci % chunks.len().max(1))
                .copied()
                .unwrap_or(1)
                .max(1);
            ci += 1;
            let end = (idx + n).min(stream.len());
            chunked.extend(chunk_dec.push(&stream[idx..end]));
            idx = end;
        }

        // 逐字节
        let mut byte_dec = Decoder::new();
        let mut bytewise = Vec::new();
        for b in &stream {
            bytewise.extend(byte_dec.push(&[*b]));
        }

        prop_assert_eq!(once.clone(), chunked);
        prop_assert_eq!(once, bytewise);
    }

    /// F1：畸形字节前缀（0xFF x5）掺入序列后，一次性/逐字节喂入结果全等且缓冲清空
    #[test]
    fn decoder_malformed_prefix_chunking_is_deterministic(
        packets in prop::collection::vec(packet_strategy(), 0..8),
    ) {
        let mut stream = vec![0xFFu8; 5];
        for p in &packets {
            stream.extend_from_slice(&encode(p));
        }

        let mut once_dec = Decoder::new();
        let once = once_dec.push(&stream);

        let mut byte_dec = Decoder::new();
        let mut bytewise = Vec::new();
        for b in &stream {
            bytewise.extend(byte_dec.push(&[*b]));
        }

        prop_assert_eq!(once.clone(), bytewise);
        prop_assert_eq!(once_dec.buffered(), 0);
        prop_assert_eq!(byte_dec.buffered(), 0);
    }
}
