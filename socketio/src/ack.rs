use std::{
    sync::atomic::{AtomicI32, Ordering},
    time::Duration,
};

/// 分配下一个 ACK id：单调递增，到达 `i32::MAX` 后回绕到 0。
///
/// 同步与异步客户端共用同一套分配规则。此前的同步实现用 `random_range(0..999)`
/// 取随机 id，未完成请求稍多就会撞号，响应可能被错误的回调收到。
pub(crate) fn next_ack_id(next_ack_id: &AtomicI32) -> i32 {
    // `fetch_update` 被改名为 `try_update`，但后者要到 Rust 1.95 才稳定；这里保持旧名字，
    // 以免为一个改名把整个 crate 的最低 Rust 版本拉到 1.95。
    #[allow(deprecated)]
    next_ack_id
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            Some(if current == i32::MAX { 0 } else { current + 1 })
        })
        .unwrap_or(0)
}

/// 待确认的 ACK 在表里需要对外暴露的信息。
pub(crate) trait AckEntry {
    fn id(&self) -> i32;

    fn remaining(&self) -> Duration;

    /// 已经超过请求方给的期限：此时再收到响应也不会回调。
    fn is_expired(&self) -> bool {
        self.remaining().is_zero()
    }
}

/// 清掉已经超时的 ACK。
///
/// 没有这一步，一直等不到响应的请求会永久留在表里，长跑进程越积越多。
pub(crate) fn prune_expired<T: AckEntry>(acks: &mut Vec<T>) {
    acks.retain(|ack| !ack.is_expired());
}

/// Reapers drop callbacks after releasing the queue lock.
pub(crate) fn extract_expired<T: AckEntry>(acks: &mut Vec<T>) -> Vec<T> {
    acks.extract_if(.., |ack| ack.is_expired()).collect()
}

pub(crate) fn next_expiry<T: AckEntry>(acks: &[T]) -> Option<Duration> {
    // Bound the timer input even if the caller supplied a duration near Duration::MAX.
    acks.iter()
        .map(|ack| ack.remaining())
        .min()
        .map(|wait| wait.min(Duration::from_secs(3600)))
}

/// 取走指定 id 的 ACK；已经超时的先被清掉，当作不存在。
pub(crate) fn take<T: AckEntry>(acks: &mut Vec<T>, id: i32) -> Option<T> {
    prune_expired(acks);
    acks.iter()
        .position(|ack| ack.id() == id)
        .map(|index| acks.remove(index))
}
