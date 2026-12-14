# 野火IM 协议规格（wf-tauri-chat）

> WF-CUSTOM: 占位文档，T3/T9 逐步补齐；取证来源为 im-server 源码与 wf-cli-chat 实测，全程只读。 [M1-A1]

## 0. 状态

- 本文件为 M1 协议事实固化：T2（AES/token）、T3（protobuf）、T4（MQTT 帧层）、
  T5（传输/会话状态机）、T6（鉴权/连接编排）、T7（推送分发/MP/MS）、T8（IPC 骨架/headless）、
  T9（规格固化/契约回归）已固化。
- T9 补齐：§13 topic 表与鉴权流、§14 契约回归入口；§4/§5/§7/§8/§12 的 required 清单、
  尾包格式、默认 key 事实已复核齐备。

## 1. AES 事实（T2 已固化）

- 算法：AES/CBC/PKCS5Padding（等价 PKCS7），密文为原始字节，不做 base64。
- 明文结构：`[hour:u32 小端][业务明文]`，hour = 2018-01-01 00:00:00 UTC 起的小时数。
- IV：取 key 前 16B（keyLen=16 时 IV==key；keyLen=32 时 IV=key[0..16]）。
- key 派生：`user_key` 为空串时用内置默认 key（32B 常量，取前 keyLen 字节）；
  否则取 `user_key` 前 keyLen 个 char 的低位字节，不足补 0。
- keyLen：默认 16（AES-128）；服务端 `encrypt.use_aes256=true` 时为 32（AES-256）。
- 解密校验：明文长度 <= 4B 返回失败；`check_time` 时 hour 与当前 hour 差值 > 24 返回失败。
- 内置默认 key 属协议事实，非机密（见 `src-tauri/src/crypto/aes.rs`）。

## 2. IM token 事实（T2 已固化）

- app-server `/login_pwd` 返回 `token` = base64(AES(默认 key, `strToken|secret|dbSecret`))。
- 客户端用内置默认 key 解密，按 `|` 切三段；`dbSecret` 缺失时为空串；段数 < 2 视为格式错误。
- token 有效期 24h（hour 前缀校验），过期需重新登录。

## 3. 黄金向量

- `src-tauri/tests/fixtures/aes.json` 由 `scripts/gen-golden.mjs` 生成，
  预言机为 `wf-cli-chat/lib/aes.mjs`（只读 import，不复制代码），hour 固定注入。
- AES-256 向量按 im-server `AES.java` 语义生成（预言机对 32B IV 会抛 Node 错误）。

## 4. protobuf 字段号与 required 清单（T3 已固化）

> 唯一权威：`im-server/common/src/main/java/cn/wildfirechat/proto/WFCMessage.java`（逐字段核对）。
> 野火用 proto2：required 字段即使值为 0/空串也必须上线，否则服务端 parseFrom 抛
> "Message missing required fields" 并返回 code 2 (INVALID_DATA)。

| 报文 | 字段号（required 标 *） |
|---|---|
| Conversation | type=1*, target=2*, line=3* |
| MessageContent | type=1*, searchable_content=2, push_content=3, content=4, data=5, mediaType=6, remoteMediaUrl=7, persist_flag=8, expire_duration=9, mentioned_type=10, mentioned_target=11(repeated), extra=12, push_data=13 |
| Message | conversation=1*, from_user=2*, content=3*, message_id=4, server_timestamp=5, to_user=6, to=7(repeated) |
| PullMessageRequest | id=1*, type=2*, delay=3 |
| PullMessageResult | message=1(repeated), current=2*, head=3* |
| NotifyMessage | type=1*, head=2*, target=3 |
| ConnectAckPayload | msg_head=1, friend_head=2, friend_rq_head=3, setting_head=4, node_addr=5, node_port=6, server_time=7（全 optional） |

- required 数量核对：Conversation 3、MessageContent 1、Message 3、PullMessageRequest 2、
  PullMessageResult 2、NotifyMessage 2、ConnectAckPayload 0。
- 硬断言（`tests/contract/pb.rs`）：`PullMessageRequest{0,0}`=`08001000`、
  `Conversation{0,"",0}`=`080012001800`、`MessageContent{type=0}`=`0800`、
  `Message 空值`=`0a0608001200180012001a020800`（3 个 required 全部上线）。
- 计划 §7-T3 写「Message 必现字段 2 个」，与 WFCMessage.java 实测（conversation/from_user/content
  共 3 个 required）不符；按红线以 WFCMessage.java 为准，取 3。
- 64 位 id 全链路 u64：`messageId=2^62+1`（4611686018427387905）round-trip 不掉精度。
- 解码健壮性：截断 varint / 长度越界 / wire type 3|4 / 字段号 0 / 未知 wire type 均返回
  `PbError`，不 panic；未知字段跳过。

## 5. MQTT 帧层事实（T4 已固化）

- CONNECT：protocol level=4（MQTT 3.1.1）、flags=0xC2（username 0x80 + password 0x40 +
  clean_session 0x02）、字段顺序 protocolName/clientId/will/username/password；
  password 为原始 AES 密文字节（非 base64），2 字节长度前缀。
- 剩余长度：0/127/128/16383/16384/268435455 编码见 `tests/fixtures/mqtt.json`；
  超过 268435455 或第 5 个续行字节 -> `MqttError`。
- CONNACK：body[0]=ack flags（bit0=session present）、body[1]=code、body[2..]=野火
  ConnectAckPayload（protobuf）尾包，全部保留。
- PUBACK/PUBREC/PUBCOMP：body[0..2]=packetId、body[2..]=野火响应体（extra），0 长也保留。
- PUBLISH QoS1：flags=0x02（qos<<1）；QoS0 不带 packetId。
- packetId 分配：1..=0xffff，0xffff 之后回绕到 1。
- 流式 Decoder：粘包/分片/逐字节喂入结果与一次性喂入一致（proptest 常跑）。
- 帧层为纯函数，无 async/IO；不引入 rumqttc。

## 6. 已知差异（T5 对接注意）

- **ConnectAckPayload 显式 optional 0 值字段 re-encode 时丢失**：proto2 optional 语义下
  0 值字段不上线，decode 后 re-encode 会省略这些字段；对端按缺省值（0）解释，行为等价。
  T5 对接时如遇字段缺失按此条处理，不要当作解码错误。

## 7. 传输与会话状态机事实（T5 已固化）

- CONNECT：`clientId`=登录 clientId、`username`=userId、`password`=AESEncrypt(strToken, secret)
  原始密文字节（非 base64）；protocol level=4、flags=0xC2、keepalive 可配（默认 120s）。
- CONNACK：`body[0]`=ack flags（bit0=session present）、`body[1]`=code、`body[2..]`=ConnectAckPayload
  （protobuf，全 optional）。客户端必须原样保留尾包并交给 `pb::msgs::ConnectAckPayload::decode`。
- CONNACK 返回码映射：4/5 -> `Auth(BadSecret)`；7 -> `Auth(TokenExpired)`；8 -> `Auth(BadSecret)`；
  1/2/6 -> `Protocol`；3 -> `Transport`；其余非 0 -> `Protocol`。
- PUBACK：`body[0..2]`=packetId、`body[2..]`=野火响应体（extra）。QoS1 publish 以 packetId 维护
  Pending 表（packetId -> oneshot），PUBACK 尾包回填响应体；超时 -> `Timeout` 且清理 Pending 表项。
- keepalive：每 keepalive/2 发 PINGREQ；连续 2 次无 PINGRESP 判半开，主动断开并触发重连。
- 重连退避：1,2,4,8,16,30s ±20% 抖动；超出表长按最后一档 30s。
- 读循环：无数据时 `read().await`，不得空转 CPU（`read_polls` 诊断计数空闲期应为 0）。
- 服务端直投 PUBLISH（QoS0）payload 为明文 protobuf，经 `events()` 转发给会话层。

## 8. 鉴权与连接编排事实（T6 已固化）

- app-server `/login_pwd`：POST `{app_server}/login_pwd`，请求体
  `{mobile,password,clientId,platform}`；platform 常量 Linux=7 / Windows=3。
  响应 `RestResult{code,message,result:{userId,token,userName,portrait,register}}`。
- `token` = base64(AES(默认 key, `strToken|secret|dbSecret`))，24h 有效；客户端用
  `crypto::token::decode_im_token` 解三段。
- MQTT CONNECT password = `aes::encrypt(strToken, secret)` 原始密文字节（非 base64）。
- 业务请求：`PUBLISH(topic, AESEncrypt(proto, secret), QoS1)`；响应在 PUBACK 尾包
  `[errorCode 1B][AES(data, secret)]`。仅 `GETTOKEN` 用内置默认 key（user_key 传空串）；
  响应体解密失败 -> `Auth(TokenExpired)`；非 0 errorCode -> `Server(u8)`。
- 错误码文案（照抄 wf-cli-chat ERRORS 子集）：245 用户被封(blocked)、246 在对方黑名单(in black list)、
  249 超时、250 频率超限、251 参数非法、253 不存在、254 未实现(not implement)。
- MS ack：`code + BE64 messageId + BE64 timestamp`；Batch C1 已实现，见 §12.2。
- 凭据纪律：测试凭据只从 `WF_TEST_MOBILE`/`WF_TEST_PASSWORD` 或 0600 文件读取；
  缺省时用例打印提示后跳过；禁止 argv 传凭据、禁止硬编码、禁止写入仓库文件。

## 9. CONNACK 返回码取证结论（Batch B 修复补充）

> 取证来源（只读）：`im-server/broker/src/main/java/io/moquette/spi/impl/ProtocolProcessor.java`
> 与 `MemorySessionStore.java`；行号为基线 25fab58 对应源码。

| code | 语义 | 发送点 |
|---|---|---|
| 1 | 协议版本不支持 | `ProtocolProcessor.java` L192（`CONNECTION_REFUSED_UNACCEPTABLE_PROTOCOL_VERSION`） |
| 2 | **混合语义**：空 clientId 与用户被封共用同一码 | 空 clientId：L201；用户被封：`failedBlocked` L478（由 `login()` L331 的 `UserStatus.Forbidden` 分支触发） |
| 3 | 服务不可用 | 社区版无发送点 |
| 4 | 凭据错误（密码解密失败/未提供密码/authenticator 拒绝/未提供 username） | L483（`failedCredentials`），调用点 L364、L388、L394、L401 |
| 5 | 未授权 | 社区版无发送点 |
| 6 | 客户端标识未授权 | 社区版无发送点 |
| 7 | **混合语义**：会话不存在 / 密钥不匹配 / 被踢下线 | L488（`failedNoSession`）；`MemorySessionStore.java` L526-560 的 `loadActiveSession` 返回 `KICKED_OFF` 或 `SECRECT_KEY_MISMATCH` |
| 8 | APK 签名不匹配（Android/APad 平台） | L493（`failedBadSignature`） |

- 3/5/6 在社区版没有发送点，客户端映射到 `Protocol`/`Transport` 仅为防御性兜底。
- 被踢下线的**精确**识别不走 CONNACK 7，而是走 ROFL topic（Batch C 实现）。

## 10. code 2 混合语义的映射现状与后续可选项

- 现状：`map_connack_code(2)` -> `ImError::Protocol("CONNACK 拒绝码 2")`。由于 code 2 同时承载
  「空 clientId」与「账号被封」，本客户端当前**丢失账号被封语义**（只报协议错误）。
- 后续可选项（Batch C 评估）：新增 `AuthError::Blocked`，在 code 2 且 clientId 非空时映射为
  `Auth(Blocked)`；空 clientId 属本地构造错误，应在 CONNECT 前拦截，不必依赖服务端码。
- 在未引入 `AuthError::Blocked` 前，上层不得把 code 2 当作可重试错误（重试会持续被拒）。

## 11. M1 AES 部署约束

- M1 仅支持 **AES-128** 部署（社区版默认 `encrypt.use_aes256=false`，keyLen=16）。
- 服务端开启 `use_aes256=true` 时，客户端需接线 `aes::set_key_len(32)`（当前 `crypto::aes`
  已具备该开关与 AES-256 分支，但 M1 未在启动路径接线）；留待后续批次。
- 未接线时若服务端为 AES-256，token 解密与 CONNECT password 均会失败（表现为
  `Auth(TokenExpired)` 或 CONNACK 4），属部署配置不匹配，不是协议缺陷。

## 12. 推送分发与 MP/MS 事实（T7 已固化）

> 取证来源（只读）：`im-server/broker/src/main/java/io/moquette/spi/impl/MessagesPublisher.java`、
> `PullMessageHandler.java`、`SendMessageHandler.java`、`Qos1PublishHandler.java`、
> `win/liyufan/im/IMTopic.java`，以及 `wf-cli-chat/lib/wfc.mjs` 实测。

### 12.1 topic 与分发语义

| topic | 方向 | 语义 |
|---|---|---|
| MP | 客户端 -> 服务端 | 增量拉取（PullMessageRequest/PullMessageResult） |
| MS | 双向 | 客户端发消息；服务端直投透传消息（明文 protobuf Message） |
| MN | 服务端 -> 客户端 | NotifyMessage{type,head,target}，通知有新消息 |
| MGS/GMN | 服务端 -> 客户端 | 群组通知，等价 PullType::Group |
| ROFL | 服务端 -> 客户端 | 被踢下线通知（payload 为原因串，社区版为 "1"） |

- MN 的 `NotifyMessage.type`：0=Pull_Normal、1=Pull_ChatRoom、2=Pull_Group；
  MGS/GMN 一律按 PullType::Group 处理。
- 单飞拉取：并发 notify 合并为单飞；首个拉取在途时到达的 notify 只置 pullAgain，
  拉取完成后续拉一次（`MAX_PULL_ROUNDS=64` 防拉取风暴）。
- pullAgain 续拉条件：期间有新 notify，或响应 `current < head`。
- MS 直投：payload 为明文 protobuf `Message`；透传消息 `messageId=0`，不写入 SeenLru、
  不去重错杀；正常 id 按 SeenLru（5000 条，溢出清理最旧）去重。
- ROFL：`ConnState::Kicked` + `PushEvent::Kicked` + 主动断开。
  社区版同 clientId 二次 CONNECT 会复用 session、不触发 kickoffSession；ROFL 的实际触发
  是同平台不同 clientId 登录（`MemorySessionStore.updateOrCreateUserSession` 踢旧端）。
- read_head：初值取 CONNACK 尾包 `msg_head`；拉取后仅当 `current > read_head` 才推进，
  防服务端回退导致游标倒退。

### 12.2 MS ack 双 BE64

- PUBACK 尾包 = `[errorCode 1B][AES(data, secret)]`；MS 成功时 `data` 为 16B：
  `BE64 messageId` + `BE64 timestamp`（毫秒）。
- 非 0 errorCode -> `ImError::Server(u8)`，中文文案见 `im/error.rs`（245/246/249/250/251/253/254）。
- `send_text` 组装：`MessageContent{type=0, searchable_content=全文, push_content=前 60 字符,
  persist_flag=3}`（content 留空）；`Message{conversation, from_user, content}` 3 个 required 全上线。
- `content` 留空对齐 oracle：正文契约位置是 `searchable_content`（wf-cli-chat `sendText` 不设
  content，官方生态 decode 只读 searchableContent）；空串属 proto2 optional，不上线，
  避免 64KB 限额三份计入。
- `push_content` 按字符截断（非字节），避免 UTF-8 边界截断。

### 12.3 PINGRESP 计数代次隔离（R5）

- keepalive 的 PINGRESP 计数按连接代次隔离（watch 值 = `(generation, count)`）；
  旧连接迟到的 PINGRESP 不得掩盖新连接的 miss。

### 12.4 事件流与 MS ack 宽容语义（C1 修复注记）

- **O1 初始连接不发 State(Connected)**：首次 `connect()` 成功只返回 CONNACK，不经事件流
  发 `ClientEvent::Connected`/`PushEvent::State(Connected)`；仅重连路径（`reconnect_loop`
  的 `establish` 成功）发 `Connected`。上层读取初始态一律用 `session.state()`，
  不得等待事件流首帧。固化该语义，避免上层把「无 Connected 事件」误判为未连接。
- **O2 MS ack 超长体宽容解析**：MS ack 响应体（AES 解密后）按前 16B 解析
  `BE64 messageId + BE64 timestamp`，长度 >16B 时尾部忽略、不报错；长度 <16B 才报
  `Protocol`。固化宽容语义，避免服务端追加字段导致客户端误判失败。

## 13. topic 表与鉴权流（T9 固化）

> 取证来源（只读）：`im-server/broker/src/main/java/win/liyufan/im/IMTopic.java`、
> `io/moquette/imhandler/{GetTokenHandler,GetUserInfoHandler,CreateGroupHandler}.java`、
> `io/moquette/spi/impl/{MessagesPublisher,Qos1PublishHandler}.java`，以及
> `wf-cli-chat/lib/wfc.mjs` 实测。topic 名以 `IMTopic.java` 为唯一权威。

### 13.1 topic 表（M1 相关子集）

| topic | 方向 | 语义 | 报文/响应 |
|---|---|---|---|
| MP | 客户端 -> 服务端 | 增量拉取消息 | `PullMessageRequest{id,type,delay}` -> `PullMessageResult{message,current,head}` |
| MS | 双向 | 客户端发消息；服务端直投透传消息 | 请求 `Message{conversation,from_user,content}`；直投明文 `Message`（透传 `messageId=0`） |
| MN | 服务端 -> 客户端 | 新消息通知 | `NotifyMessage{type,head,target}`；`type` 对齐 PullType（0 Normal / 1 ChatRoom / 2 Group） |
| MGS/GMN | 客户端兼容处理 | 群组通知别名（客户端按 `PullType::Group` 处理）；im-server 社区版未见发布路径（`IMTopic.java` 无此二 topic），群组通知实际经 MN `type=Pull_Group=2`（`MessagesPublisher.java` L330-341） | 通知体（客户端只触发群组拉取） |
| ROFL | 服务端 -> 客户端 | 被踢下线/离线通知 | 原因串（社区版为 `"1"`）；客户端置 `ConnState::Kicked` 并断开 |
| GETTOKEN | 客户端 -> 服务端 | 获取 IM token | `GetTokenRequest` -> 明文 `strToken|secret|dbSecret`（响应体用内置默认 key 解密） |
| UPUI | 客户端 -> 服务端 | 批量拉用户资料 | `PullUserRequest` -> `PullUserResult`（用于 uid 显示昵称） |
| GC | 客户端 -> 服务端 | 建群 | `CreateGroupRequest` -> 明文 `targetId`（仍被 AES 包裹） |

- 完整 topic 全集见 `IMTopic.java`（含群组/好友/聊天室/频道等）；M1 只实现上表子集。
- 业务请求统一为 `PUBLISH(topic, AESEncrypt(proto, secret), QoS1)`；响应在 PUBACK 尾包。
- 仅 `GETTOKEN` 用内置默认 key（`user_key` 传空串）；其它 topic 一律 session secret。

### 13.2 鉴权流（login_pwd -> token -> CONNECT -> 尾包）

1. `POST {app_server}/login_pwd`，请求体 `{mobile,password,clientId,platform}`
   （platform Linux=7 / Windows=3）；响应 `RestResult{code,message,result:{userId,token,...}}`。
2. `token` = `base64(AES(默认 key, "strToken|secret|dbSecret"))`，24h 有效；
   客户端用 `crypto::token::decode_im_token` 解三段（`db_secret` 缺失为空串，段数 <2 为格式错误）。
3. MQTT CONNECT：`clientId`=登录 clientId、`username`=userId、
   `password`=`AESEncrypt(strToken, secret)` 原始密文字节（非 base64）；
   protocol level=4、flags=0xC2、keepalive 可配（默认 120s）。
4. CONNACK：`body[0]`=ack flags（bit0=session present）、`body[1]`=code、
   `body[2..]`=`ConnectAckPayload`（protobuf，全 optional）尾包；客户端必须原样保留并解码。
5. 业务请求：`PUBLISH(topic, AESEncrypt(proto, secret), QoS1)`；响应在 PUBACK 尾包
   `[errorCode 1B][AES(data, secret)]`；非 0 errorCode -> `ImError::Server(u8)`。
6. MS ack：`code + BE64 messageId + BE64 timestamp`（16B；>16B 尾部忽略，<16B 报 Protocol）。

### 13.3 required 清单 / 尾包格式 / 默认 key 复核

- required 数量（§4 已固化）：Conversation 3、MessageContent 1、Message 3、
  PullMessageRequest 2、PullMessageResult 2、NotifyMessage 2、ConnectAckPayload 0。
- 尾包格式（§5/§7/§8 已固化）：CONNACK `body[2..]`=ConnectAckPayload；
  PUBACK `body[2..]`=`[errorCode 1B][AES(data, secret)]`；GETTOKEN 用默认 key。
- 默认 key（§1 已固化）：内置 32B 常量，`user_key` 为空串时取前 keyLen 字节；
  keyLen=16（AES-128）为社区版默认，keyLen=32（AES-256）需服务端 `encrypt.use_aes256=true`。
- 结论：§4/§5/§7/§8/§12 已覆盖上述事实，T9 只做查漏补缺与 topic/鉴权流补齐，无新增协议事实。

## 14. 契约回归入口（T9 记录偏差）

- **唯一入口**：`cargo test`（在 `src-tauri/` 下执行）为 M1 契约回归唯一入口；
  `tests/contract/*` 以独立 `[[test]]` 目标注册（`contract_config`/`contract_aes`/`contract_pb`/
  `contract_mqtt_frame`/`contract_auth`/`contract_ipc` 等），由 cargo 并行调度，失败定位快。
- **对计划的有记录偏差**：计划 §7.3-T9 原文写「tests/contract/mod.rs 汇总」；实际保留独立
  `contract_*` 目标结构更优（并行、失败定位快），**不做目录重构**。此为编排者预批准的偏差。
- 真机用例（`tests/live.rs`）全部 `#[ignore]`，默认不跑；CI 只跑纯函数与 mock broker 用例。
- 黄金 fixtures 由 `scripts/gen-golden.mjs` 生成；`--check` 模式断言除 `generated_at`/
  `node_version` 外与现有 fixtures 逐字节一致（幂等）。
- **FIND-1（时钟注入）**：C2 评估放弃（改动面 >30 行，需注入时钟抽象），M2-T17 已结清：
  `im::clock::{Clock,SystemClock,FixedClock}` 注入 `ImSession`（AES hour 加解密）、
  `login_pwd_at`（token 24h 校验）、engine `local_ts`/资料 TTL（`EngineConfig.clock`）；
  重连退避由 tokio 虚拟时钟驱动（`start_paused` 可测），`reconnect_delay_at` 提供确定性抖动入口。
  生产默认 `SystemClock`，单测/基准一律 `FixedClock`，不读系统时钟。

## 15. M2 存储事实与 R4 注记（Batch D 固化）

### 15.1 R4 content_type 口径（结案）

- 编排者预言机取证（`wf-cli-chat/lib/wfc.mjs` `sendText` L191-196）：发送体为
  `type:0 + searchableContent + pushContent<=60 + persistFlag:3`；M1 `build_text_message`
  与 oracle 一致，**type 保持 0，不改**。
- 服务端 `ProtoConstants.ContentType.Text=1` 是服务端常量口径，客户端发送仍对齐 oracle/官方
  生态（正文契约位置 `searchable_content`）。若后续确认需改 1，属客户端常量单点改动，
  需回归黄金用例并与 Android 端人工互发（M3 验收项），本批不改。

### 15.2 SQLite 是唯一历史源（D3）

- 服务端历史实测不可用（`message.roaming=0`、`message.remote_history_message=0`），
  M2 起本地 SQLite（`~/.local/share/wf-tauri-chat/wf.db`，`WF_DATA_DIR` 可覆盖）是唯一历史源；
  删库即回到「无历史」状态，协议功能不受影响。
- 迁移 forward-only：`src-tauri/migrations/0001_init.sql`、`0002_indexes.sql` 编译期嵌入，
  自管 `_wf_migrations` 表 + FNV-1a checksum；已发布脚本不得修改（R8）。
- 迁移前自动备份 `wf.db.bak.<version>`；WAL + `busy_timeout(5s)`；启动 `PRAGMA integrity_check`
  失败返回 `StoreError::Corrupt`（M3 落地只读提示 UI）。
- 目录 0700 / 文件 0600；DB 不落任何凭据（凭据仍走 CredStore/keyring，M3 接线）。

### 15.3 消息幂等与直投口径

- `messages.seq INTEGER PRIMARY KEY AUTOINCREMENT` 为本地分页游标（IPC string）；
  `message_id INTEGER UNIQUE` 可空（本地未 ack 占位为 NULL，SQLite 多 NULL 合法）。
- 幂等权威 = DB UNIQUE + `ON CONFLICT(message_id) DO NOTHING`；`SeenLru` 降级为事件快速路径。
- MS 直投 `message_id=0`：不入库，只发事件（避免 0 值互相挤占 UNIQUE）。
- `content_type` 原样存库，不在库内解释（E12）；`raw_content` 预留非文本原文（V1 不渲染）。

### 15.4 依赖与 feature 门控（T10）

- `sqlx 0.9.1`：`default-features=false` + `runtime-tokio`/`sqlite`/`migrate`；**不开 macros**
  （不用 `query!`/offline/.sqlx 离线缓存），仓储一律运行时 `sqlx::query` + 手写行映射。
- `libsqlite3-sys` 随 `sqlite` 特性 bundled（gcc 14.3.1 编译，跨发行版可复现）。
- `tauri`/`tauri-plugin-opener` 改 optional + `[features] gui`；**default 不启用**（任务书口径，
  与草案 §5 `default=["gui"]` 有偏差，以任务书为准）；桌面入口 `src/main.rs` 仅在
  `--features gui` 时编译，headless/契约测试构建不链 tauri 全树。
- 依赖源：本机 `~/.cargo/config.toml` 原不存在（E13），T10 补一份 gitignore 的机器环境配置
  （sparse `https://rsproxy.cn/index/`，实测 200）；镜像配置不进仓库、不写口令。

## 16. M2 Batch E 存储与资料事实（T13–T15 固化）

### 16.1 会话列表与未读（T13）

- `conversations` 表在 `0001_init.sql` 建好（Batch D），`0003_profile_cache.sql` 只追加
  `users`/`groups` 资料表与索引（forward-only，已发布脚本未改）。
- 摘要列随最新消息更新：`last_seq/last_message_id/last_from_user/last_content_type/last_summary/last_ts`
  仅在消息更新（`server_ts`/`local_ts` 更大，或同 ts 且 `seq` 更大）时覆盖；迟到旧消息不回退摘要。
- 非文本消息摘要：有 `push_content` 取 `push_content`，否则占位 `[暂不支持的消息类型]`。
- 未读唯一变更路径是 `ConversationStore::apply_message` 单事务：规则
  `from != self && persist_flag == 3 && 非当前打开会话`；重复消息（insert 返回 None）不计数。
- 当前打开会话用 meta 三键 `active_conv_type/active_conv_target/active_conv_line` 记录；
  `mark_read` 清零未读、写 `read_seq`（只前进不回退）并置 active；`set_active(None)` 关闭。
- 注记（E-OBS-1）：`mark_read` 无论 `read_seq` 新旧均清零 unread 并置 active——这是客户端本机
  意图语义（用户打开会话即视为已读），`read_seq` 本身只前进不回退；后续产品如需按 `read_seq`
  门控未读，在 M3 UI 层处理，不在存储层加条件。
- 注记（E-OBS-1 收口，T26）：UI 门控已落地——仅用户主动打开会话时调用 `mark_read`；后台批量
  清未读禁止复用 `mark_read`（IPC 层 DEF-G-07 ghost 校验：不存在会话 Ok no-op 且不写 active_conv）。
- 排序 `top DESC, last_ts DESC, last_seq DESC`（同 ts 用 seq 兜底）；`total_unread == Σ unread`。
- 置顶/免打扰 M2 仅本地位（`top`/`mute` 列），UP/UG 服务端同步裁剪（E11，V1.1 评估）。

### 16.2 历史分页与空洞标记（T14）

- 分页游标 = 本地 `messages.seq`（IPC `beforeSeq` string）；`before_seq=None` 取最新页，
  内部 `DESC+LIMIT` 后反转升序；只向前翻页。
- gap 检测入口 `ImEngine::ingest_batch`：每个会话在本批的首条消息 `message_id` 与本地
  `conversations.last_message_id` 不连续（`!= last+1` 且 `> last`）时置 `gap_before=1`，
  并记 meta `gap_events`/`gap_last`；**只标记不补齐**（LRM 社区版不可用，E7）。
- 注记：服务端 `message_id` 是全局 id（`MemoryMessagesStore` 注释：全局 id 增长速度远大于
  个人 seq），按 `last+1` 判定在真实环境可能多标记；`gap_before` 仅作 UI 提示，不阻断分页。
- 断线重连后 MP 增量经 engine 直接落库，与分页游标互不干扰（seq 自增，分页只读）。
- 跟踪项（L1）：`ingest_batch` 的生产接线属 T18（headless ingest）；gap 置位验收入 T18 清单，
  M2 仅提供批次入口与契约用例。

### 16.3 资料缓存 UPUI/GPGI 与 TTL（T15）

- 报文（字段号以 `WFCMessage.java` 为准）：
  - `UserRequest{uid=1 required, update_dt=2}`；
  - `UserInfo{uid=1 required, name=2, display_name=3, portrait=4, update_dt=10, gender=11, type=13, deleted=14}`；
  - `UserResult{user=1 required message, code=2 required int32}`（0 成功 / 1 NotFound / 2 NotModified）；
  - `PullUserRequest{request=1 repeated UserRequest}`（UPUI/GPGI 共用同一请求体）；
  - `PullUserResult{result=1 repeated UserResult}`；
  - `GroupInfo{target_id=1, name=2 required, portrait=3, owner=4, type=5 required, member_count=6, update_dt=8}`；
  - `PullGroupInfoResult{info=1 repeated GroupInfo}`。
- required 硬断言：`UserRequest{uid:""}`=`0a00`；`UserResult{user:空,code:0}`=`0a020a001000`；
  `GroupInfo{name:"",type:0}`=`12002800`。
- TTL：users 24h / groups 5min / NotFound 占位 10min（具名常量 `USER_TTL_MS`/`GROUP_TTL_MS`/
  `NOT_FOUND_TTL_MS`）；`code=1` 写 `not_found=1` 占位（name=uid），10min 内不再请求；
  `code=2 NotModified` 只刷 `fetched_at`，不覆盖缓存字段。
- 拉取时机：会话首屏批量补齐 + 打开会话补缺 + 渲染缺失 debounce 200ms 合并，单批 ≤100；
  GPGI 与 UPUI 共用 `PullUserRequest`（同一 encode 函数，防两套漂移）。
- 请求风暴保护（R10）：debounce 合并 + 批量上限 + 失败退避 30s；TTL 命中不发请求。
- GPGI 对 NotFound/NotModified 不返回条目（服务端只回 `update_dt` 更大的群），客户端对缺失
  id 记 NotFound 占位，避免每屏重复请求。
- 资料缺失时 UI 兜底：`UserProfile::display_name_or_uid`（display_name > name > uid）、
  `GroupProfile::display_name_or_id`（name > group_id）。

### 16.4 I2 全量归一（搭车）

- `store::error::From<sqlx::Error>` 对 sqlite 主码 11(SQLITE_CORRUPT)/26(SQLITE_NOTADB)
  全路径归一 `StoreError::Corrupt`；`store::db::normalize_sql_error` 收敛为薄封装。

## 17. M2 Batch F 事实（T16–T18 固化）

### 17.1 发送队列与消息状态（T16）

- `messages.status`：0 Sending / 1 Sent / 2 Failed；`outbox.retry_count` 由 `0004_outbox.sql`
  追加（forward-only，已发布脚本未改）。
- `OutboxStore::prepare` 落占位：`message_id IS NULL` + `status=0`（SQLite 多 NULL 合法，
  多个本地占位可共存）；`attach_ack` 回填 `message_id/server_ts` 且 `status=1`；
  `mark_failed` 记 `error_code` 且 `status=2`；`pending()` 只返回 status∈{0,2}。
- R3 幂等：ack 回填与 MP 回灌同 id 时，权威仍是 `messages.message_id UNIQUE +
  ON CONFLICT(message_id) DO NOTHING`；占位行在 ack 回填时删除合并，不产生第二行。
- `resend_message` 取原 outbox 项（仅 status 0/2）重发并 `retry_count+1`；**禁止自动重试策略**
  （M3 由 UI 显式触发）；`send_text_with_store` 为 M2 新增包装，M1 冻结签名
  `send_text(..)->Sent` 不变。

### 17.2 并发改造（T17）

- **L2 双单飞通道**：`im/push.rs` 的单一 `pending_type: AtomicU8` 拆为 Normal/Group 两个
  独立单飞槽（各自 `pull_again`/`notify`/`pending_type`）；MN type=0/1 落 Normal 槽，
  MN type=2 与 MGS/GMN 落 Group 槽。并发 MN(type=0)+MN(type=2) 两类各 ≤2 次 MP，互不覆盖。
- **S3 锁收窄**：`ImSession::request()` 改为「持锁写帧（`publish_begin`）→ 释放锁 →
  等 PUBACK（`PublishTicket::wait`）」；并发 3 请求（MP+UPUI+GPGI）不串行、无死锁、
  pending 不泄漏。
- R5：M1 行为零回归（全量用例 + live 6/6）；T17 改动独立可 revert。

### 17.3 headless 与基准（T18）

- `wf-headless` 新增 `conversations|history|unread|profile|ingest <n>`；退出码
  0 成功 / 2 鉴权 / 3 协议 / 4 网络 / 5 存储 / 6 用法错误（5 由用法改为存储，用法移至 6）。
- **L1 生产接线**：`headless ingest <n>` = MP 拉取（`pull_messages_raw` 不推进游标）→
  `ImEngine::ingest_pulled`（`ingest_batch` + 成功后才 `advance_read_head`/落库）。
  **D-07**：入库失败轮次不推进 `read_head`（返回 Err，游标保持，重拉幂等）。
- 基准 B1–B4（`tests/store_bench.rs`，release 跑；debug 自动 ignore）：B1 单会话 500 条
  `list_messages(50)×100` P95<15ms；B2 10 会话×500 条单事务入库 <300ms；B3
  `list_conversations(200)×100` P95<10ms；B4 500 条逐条入库含 20% 重复 <1.5s 且无 UNIQUE
  冲突错误。R9：首次以记录读数为准，未达标报读数与差距。
- CI：新增 `store_bench --release` job 与 migrations 不变性检查（历史脚本 diff 为空，R8）。

### 17.4 UG/UP 事实与裁剪结论

- `IMTopic.java`：`UG`=GetUserSettingTopic（拉用户设置）、`UP`=PutUserSettingTopic
  （写用户设置）、`UN`=NotifyUserSettingTopic（设置变更通知）；报文为
  `GetUserSettingRequest`/`ModifyUserSettingRequest`，属用户设置同步，不是资料/群资料。
- 裁剪结论（E11）：M2 不做 UG/UP/UN 设置同步（置顶/免打扰仅本地位，`top`/`mute` 列）；
  服务端设置同步留 V1.1/M3 评估，不进入 M2 验收清单。
- content_type 口径（E12/R4 结案）：客户端发送 `type:0` 与 oracle `sendText` 一致，
  **不改**；服务端 `ProtoConstants.ContentType.Text=1` 是服务端常量口径，正文契约位置仍是
  `searchable_content`。
