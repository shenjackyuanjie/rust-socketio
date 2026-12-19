use std::time::{Duration, Instant};

// `Instant` 文档建议跨平台加法使用约 100 年以内的时长。这里只限制
// 提交给计时器的范围，不为 Engine.IO 协商字段另设协议上限。
const MAX_TIMER_WAIT_MS: u64 = 100 * 365 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy)]
pub(crate) struct HeartbeatTimeout(u64);

impl HeartbeatTimeout {
    pub(crate) fn new(ping_interval_ms: u64, ping_timeout_ms: u64) -> Self {
        Self(
            ping_interval_ms
                .saturating_add(ping_timeout_ms)
                .min(MAX_TIMER_WAIT_MS),
        )
    }

    pub(crate) fn remaining(self, now: Instant, last_ping: Instant) -> Duration {
        let Some(elapsed) = now.checked_duration_since(last_ping) else {
            return Duration::ZERO;
        };
        // 沿用整毫秒计时；若已过期，剩余期限保持为零，不截断回绕。
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let wait = Duration::from_millis(self.0.saturating_sub(elapsed_ms));
        // 为 Tokio 向上取整计时点留出余量。时钟仍无法表示期限时，
        // 使用零等待，不把不可表示的期限退化成无限等待。
        if now.checked_add(wait + Duration::from_millis(1)).is_some() {
            wait
        } else {
            Duration::ZERO
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiated_heartbeat_expiry_includes_interval_and_grace_period() {
        let heartbeat = HeartbeatTimeout::new(25_000, 20_000);
        let last_ping = Instant::now();
        // 进入超时宽限期后仍可等待，尚未满一毫秒的部分不提前扣除。
        assert_eq!(
            heartbeat.remaining(last_ping + Duration::from_micros(30_001_500), last_ping),
            Duration::from_millis(14_999),
        );
        assert_eq!(
            heartbeat.remaining(last_ping + Duration::from_secs(46), last_ping),
            Duration::ZERO,
        );
    }
}
