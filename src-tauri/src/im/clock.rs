// WF-CUSTOM: 时钟抽象（FIND-1 最小版：engine 的 local_ts 与 TTL 判定可注入；T17 完整改造留后批） [M2-T12]
// 单测/基准用 FixedClock，不读系统时钟；生产用 SystemClock。
use std::time::{SystemTime, UNIX_EPOCH};

/// 2018-01-01 00:00（东八区）起的小时数零点（与 crypto::aes::current_hour 一致）
const HOUR_EPOCH_SECS: i64 = 1_514_736_000;

/// 时钟抽象（Send + Sync，供 engine/仓储注入）。
pub trait Clock: Send + Sync {
    /// 当前毫秒（Unix epoch）。
    fn now_ms(&self) -> i64;
    /// 当前 AES hour（2018-01-01 起的小时数）。
    fn now_hour(&self) -> u32;
}

/// 系统时钟。
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0)
    }

    fn now_hour(&self) -> u32 {
        crate::crypto::aes::current_hour()
    }
}

/// 固定时钟（测试/基准用）。
#[derive(Debug, Clone, Copy)]
pub struct FixedClock {
    ms: i64,
}

impl FixedClock {
    /// 以固定毫秒构造。
    pub fn new(ms: i64) -> Self {
        Self { ms }
    }
}

impl Clock for FixedClock {
    fn now_ms(&self) -> i64 {
        self.ms
    }

    fn now_hour(&self) -> u32 {
        if self.ms <= 0 {
            return 0;
        }
        let hours = (self.ms / 3_600_000).saturating_sub(HOUR_EPOCH_SECS / 3_600);
        hours as u32
    }
}
