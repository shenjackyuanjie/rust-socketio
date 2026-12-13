use std::sync::atomic::{AtomicI32, Ordering};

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
