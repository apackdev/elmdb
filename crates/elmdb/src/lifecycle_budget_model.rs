//! Model-only bounded yield stand-in for `Condvar::wait_timeout` under Loom/Shuttle,
//! which have no simulated wall-clock timers.

use std::time::Duration;

pub(super) struct ModelTimeoutBudget(usize);

impl ModelTimeoutBudget {
    pub(super) fn new(timeout: Option<Duration>) -> Self {
        Self(match timeout {
            None => 0,
            Some(d) if d.is_zero() => 0,
            Some(_) => 2,
        })
    }

    pub(super) fn take_yield(&mut self) -> bool {
        if self.0 == 0 {
            false
        } else {
            self.0 -= 1;
            true
        }
    }
}
