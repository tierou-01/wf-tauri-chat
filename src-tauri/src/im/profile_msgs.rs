// WF-CUSTOM: M2-T15 资料报文（UPUI/GPGI 7 类，required 强制；写域限 im/**，故不落 pb/msgs.rs） [M2-T15]
// 字段号以 WFCMessage.java 为唯一权威；UPUI/GPGI 共用 PullUserRequest（E10）。
use crate::pb::PbError;
use crate::pb::wire::{Field, WIRE_BYTES, WIRE_VARINT, Writer, read_fields};

fn first(fields: &[Field], no: u32, wire: u8) -> Option<&Field> {
    fields.iter().find(|f| f.no == no && f.wire == wire)
}

fn varint_of(fields: &[Field], no: u32) -> u64 {
    first(fields, no, WIRE_VARINT)
        .and_then(|f| f.as_varint())
        .unwrap_or(0)
}

fn str_of(fields: &[Field], no: u32) -> String {
    first(fields, no, WIRE_BYTES)
        .and_then(|f| f.as_str())
        .unwrap_or_default()
}

fn subs(fields: &[Field], no: u32) -> Vec<Vec<u8>> {
    fields
        .iter()
        .filter(|f| f.no == no && f.wire == WIRE_BYTES)
        .filter_map(|f| f.as_bytes().map(|b| b.to_vec()))
        .collect()
}

/// UserRequest{uid=1 required, update_dt=2}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserRequest {
    pub uid: String,
    pub update_dt: i64,
}

impl UserRequest {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.string_req(1, &self.uid);
        w.varint(2, self.update_dt as u64);
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            uid: str_of(&f, 1),
            update_dt: varint_of(&f, 2) as i64,
        })
    }
}

/// UserInfo{uid=1 required, name=2, display_name=3, portrait=4, update_dt=10,
///   gender=11, type=13, deleted=14}（WFCMessage.java User）
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserInfo {
    pub uid: String,
    pub name: String,
    pub display_name: String,
    pub portrait: String,
    pub update_dt: i64,
    pub gender: i32,
    pub user_type: i32,
    pub deleted: i32,
}

impl UserInfo {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.string_req(1, &self.uid);
        w.string(2, &self.name);
        w.string(3, &self.display_name);
        w.string(4, &self.portrait);
        w.varint(10, self.update_dt as u64);
        w.varint(11, self.gender as u64);
        w.varint(13, self.user_type as u64);
        w.varint(14, self.deleted as u64);
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            uid: str_of(&f, 1),
            name: str_of(&f, 2),
            display_name: str_of(&f, 3),
            portrait: str_of(&f, 4),
            update_dt: varint_of(&f, 10) as i64,
            gender: varint_of(&f, 11) as i32,
            user_type: varint_of(&f, 13) as i32,
            deleted: varint_of(&f, 14) as i32,
        })
    }
}

/// UserResult{user=1 required message, code=2 required int32}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserResult {
    pub user: UserInfo,
    pub code: i32,
}

impl UserResult {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        // required message：message() 永远上线（空子报文也上线）
        w.message(1, self.user.to_writer());
        w.varint_req(2, self.code as u64);
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let user = match first(&f, 1, WIRE_BYTES).and_then(|x| x.as_bytes()) {
            Some(b) => UserInfo::decode(b)?,
            None => UserInfo::default(),
        };
        Ok(Self {
            user,
            code: varint_of(&f, 2) as i32,
        })
    }
}

/// PullUserRequest{request=1 repeated UserRequest}（UPUI/GPGI 共用请求体）
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullUserRequest {
    pub requests: Vec<UserRequest>,
}

impl PullUserRequest {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        for request in &self.requests {
            w.message(1, request.to_writer());
        }
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let mut requests = Vec::new();
        for b in subs(&f, 1) {
            requests.push(UserRequest::decode(&b)?);
        }
        Ok(Self { requests })
    }
}

/// PullUserResult{result=1 repeated UserResult}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullUserResult {
    pub results: Vec<UserResult>,
}

impl PullUserResult {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        for result in &self.results {
            w.message(1, result.to_writer());
        }
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let mut results = Vec::new();
        for b in subs(&f, 1) {
            results.push(UserResult::decode(&b)?);
        }
        Ok(Self { results })
    }
}

/// GroupInfo{target_id=1, name=2 required, portrait=3, owner=4, type=5 required,
///   member_count=6, update_dt=8}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupInfo {
    pub target_id: String,
    pub name: String,
    pub portrait: String,
    pub owner: String,
    pub group_type: i32,
    pub member_count: i32,
    pub update_dt: i64,
}

impl GroupInfo {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        w.string(1, &self.target_id);
        w.string_req(2, &self.name);
        w.string(3, &self.portrait);
        w.string(4, &self.owner);
        w.varint_req(5, self.group_type as u64);
        w.varint(6, self.member_count as u64);
        w.varint(8, self.update_dt as u64);
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        Ok(Self {
            target_id: str_of(&f, 1),
            name: str_of(&f, 2),
            portrait: str_of(&f, 3),
            owner: str_of(&f, 4),
            group_type: varint_of(&f, 5) as i32,
            member_count: varint_of(&f, 6) as i32,
            update_dt: varint_of(&f, 8) as i64,
        })
    }
}

/// PullGroupInfoResult{info=1 repeated GroupInfo}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PullGroupInfoResult {
    pub infos: Vec<GroupInfo>,
}

impl PullGroupInfoResult {
    pub fn to_writer(&self) -> Writer {
        let mut w = Writer::new();
        for info in &self.infos {
            w.message(1, info.to_writer());
        }
        w
    }

    pub fn encode(&self) -> Vec<u8> {
        self.to_writer().finish()
    }

    pub fn decode(buf: &[u8]) -> Result<Self, PbError> {
        let f = read_fields(buf)?;
        let mut infos = Vec::new();
        for b in subs(&f, 1) {
            infos.push(GroupInfo::decode(&b)?);
        }
        Ok(Self { infos })
    }
}

/// 供测试/上层复用的字段号常量（与 WFCMessage.java 一一对应）
pub mod field_numbers {
    pub const USER_REQUEST_UID: u32 = 1;
    pub const USER_REQUEST_UPDATE_DT: u32 = 2;

    pub const USER_INFO_UID: u32 = 1;
    pub const USER_INFO_NAME: u32 = 2;
    pub const USER_INFO_DISPLAY_NAME: u32 = 3;
    pub const USER_INFO_PORTRAIT: u32 = 4;
    pub const USER_INFO_UPDATE_DT: u32 = 10;
    pub const USER_INFO_GENDER: u32 = 11;
    pub const USER_INFO_TYPE: u32 = 13;
    pub const USER_INFO_DELETED: u32 = 14;

    pub const USER_RESULT_USER: u32 = 1;
    pub const USER_RESULT_CODE: u32 = 2;

    pub const PULL_USER_REQUEST_REQUEST: u32 = 1;
    pub const PULL_USER_RESULT_RESULT: u32 = 1;

    pub const GROUP_INFO_TARGET_ID: u32 = 1;
    pub const GROUP_INFO_NAME: u32 = 2;
    pub const GROUP_INFO_PORTRAIT: u32 = 3;
    pub const GROUP_INFO_OWNER: u32 = 4;
    pub const GROUP_INFO_TYPE: u32 = 5;
    pub const GROUP_INFO_MEMBER_COUNT: u32 = 6;
    pub const GROUP_INFO_UPDATE_DT: u32 = 8;

    pub const PULL_GROUP_INFO_RESULT_INFO: u32 = 1;
}
