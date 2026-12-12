// WF-CUSTOM: IM 会话编排（登录 -> CONNECT -> topic 请求-响应配对） [M1-B2]
// 协议事实（只读核对 im-server 与 wf-cli-chat/lib/wfc.mjs）：
//   - 业务请求：PUBLISH(topic, AESEncrypt(proto, secret), QoS1)，响应在 PUBACK 尾包；
//   - PUBACK 尾包 = [errorCode 1B][AES(data, secret)]，仅 GETTOKEN 用内置默认 key；
//   - CONNACK 尾包 = ConnectAckPayload（protobuf，全 optional）。
// Batch C（pull_messages/send_text）按计划延后，本批次不实现半成品。
use bytes::Bytes;

use crate::config::Config;
use crate::crypto::aes;
use crate::im::auth::{build_connect_password, login_pwd, LoginResult};
use crate::im::error::{AuthError, ImError};
use crate::mqtt::client::{ClientEvent, ConnectOpts, MqttClient};
use crate::mqtt::packet::ConnAck;
use crate::pb::msgs::ConnectAckPayload;
use crate::store::cred::Cred;

/// GETTOKEN topic：响应体用内置默认 key 解密（user_key 传空串）
pub const GETTOKEN_TOPIC: &str = "GETTOKEN";

/// IM 会话：持有 MQTT 客户端、session secret 与 CONNACK 尾包。
pub struct ImSession {
    client: MqttClient,
    secret: String,
    conn_ack: ConnAck,
    connect_ack_payload: ConnectAckPayload,
    login: LoginResult,
}

impl ImSession {
    /// 连接编排：/login_pwd -> 解 IM token -> CONNECT -> CONNACK 尾包解码。
    pub async fn connect(cfg: &Config, cred: &Cred) -> Result<Self, ImError> {
        let login = login_pwd(cfg, cred).await?;
        let password = build_connect_password(&login.im_token);
        let opts = ConnectOpts::new(
            cfg.im_host.clone(),
            cfg.im_port,
            cred.client_id.clone(),
            login.user_id.clone(),
            password,
        );
        let mut client = MqttClient::new();
        let conn_ack = client.connect(opts).await?;
        let connect_ack_payload = if conn_ack.payload.is_empty() {
            ConnectAckPayload::default()
        } else {
            ConnectAckPayload::decode(&conn_ack.payload)
                .map_err(|e| ImError::Protocol(format!("CONNACK 尾包解码失败: {e}")))?
        };
        Ok(Self {
            client,
            secret: login.im_token.secret.clone(),
            conn_ack,
            connect_ack_payload,
            login,
        })
    }

    /// 已建连会话的构造入口（测试/上层复用；不触发登录）。
    pub fn new(
        client: MqttClient,
        secret: String,
        conn_ack: ConnAck,
        connect_ack_payload: ConnectAckPayload,
        login: LoginResult,
    ) -> Self {
        Self {
            client,
            secret,
            conn_ack,
            connect_ack_payload,
            login,
        }
    }

    /// 业务请求：PUBLISH(topic, AESEncrypt(data, secret), QoS1) -> PUBACK 尾包配对。
    /// 返回 Ok(None) 表示 code=0 且无响应体；非 0 code 映射 Server(u8)。
    pub async fn request(&self, topic: &str, data: &[u8]) -> Result<Option<Bytes>, ImError> {
        let payload = aes::encrypt(data, &self.secret, aes::current_hour());
        let resp = self.client.publish(topic, &payload, 1).await?;
        if resp.is_empty() {
            return Ok(None);
        }
        let code = resp[0];
        if code != 0 {
            return Err(ImError::Server(code));
        }
        if resp.len() == 1 {
            return Ok(None);
        }
        // 只有 GETTOKEN 用根密钥；其它一律 session secret
        let key = if topic == GETTOKEN_TOPIC {
            ""
        } else {
            self.secret.as_str()
        };
        let plain = aes::decrypt(&resp[1..], key, aes::current_hour(), true)
            .ok_or(ImError::Auth(AuthError::TokenExpired))?;
        Ok(Some(Bytes::from(plain)))
    }

    pub fn conn_ack(&self) -> &ConnAck {
        &self.conn_ack
    }

    pub fn connect_ack_payload(&self) -> &ConnectAckPayload {
        &self.connect_ack_payload
    }

    pub fn login_result(&self) -> &LoginResult {
        &self.login
    }

    pub fn client(&self) -> &MqttClient {
        &self.client
    }

    pub fn events(&mut self) -> &mut tokio::sync::mpsc::UnboundedReceiver<ClientEvent> {
        self.client.events()
    }
}
