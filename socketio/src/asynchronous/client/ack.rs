use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use crate::asynchronous::client::callback::Callback;
use tokio::time::Instant;

use super::callback::DynAsyncCallback;

/// Represents an `Ack` as given back to the caller. Holds the internal `id` as
/// well as the current ack'ed state. Holds data which will be accessible as
/// soon as the ack'ed state is set to true. An `Ack` that didn't get ack'ed
/// won't contain data.
#[derive(Debug)]
pub(crate) struct Ack {
    pub id: i32,
    pub timeout: Duration,
    pub time_started: Instant,
    pub callback: Callback<DynAsyncCallback>,
    pub cancelled: Arc<AtomicBool>,
}
impl crate::ack::AckEntry for Ack {
    fn id(&self) -> i32 {
        self.id
    }

    fn remaining(&self) -> Duration {
        if self.cancelled.load(Ordering::Acquire) {
            Duration::ZERO
        } else {
            self.timeout.saturating_sub(self.time_started.elapsed())
        }
    }
}
