use super::*;

// ---------------------------------------------------------------------------
// Lock-hierarchy-compliant Queue & Oneshot built on `elmdb_storage::locks::sync`
// ---------------------------------------------------------------------------

pub(super) struct QueueInner<T> {
    pub(super) items: VecDeque<T>,
    pub(super) closed: bool,
}

pub(super) struct Queue<T> {
    pub(super) state: Mutex<QueueInner<T>>,
    pub(super) cv: Condvar,
}

impl<T> Queue<T> {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self { state: Mutex::new(QueueInner { items: VecDeque::new(), closed: false }), cv: Condvar::new() })
    }

    pub(super) fn try_send(&self, item: T) -> Result<(), (T, StorageError)> {
        self.try_send_after(None, item)
    }

    /// Sends `before` and `item` together, so that the other thread wakes once for both.
    fn try_send_after(&self, before: Option<T>, item: T) -> Result<(), (T, StorageError)> {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.closed {
                return Err((item, StorageError::Closed));
            }
            guard.items.extend(before);
            guard.items.push_back(item);
        }
        crate::op_counts::record_actor_hop();
        self.cv.notify_one();
        Ok(())
    }

    pub(super) fn send(&self, item: T) -> Result<(), StorageError> {
        self.try_send(item).map_err(|(_unsent, err)| err)
    }

    /// Locks the oneshot reply mutex BEFORE exposing `tx` to the actor thread so the caller
    /// deterministically enters `cv.wait` before the actor writes the reply, eliminating both
    /// reply-mutex contention and fast-path/slow-path scheduling jitter.
    pub(super) fn call<R>(&self, build: impl FnOnce(ReplyTx<R>) -> T) -> Result<R, StorageError> {
        self.call_after(None, build)
    }

    /// [`Self::call`] with `before` sent ahead of it.
    pub(super) fn call_after<R>(
        &self,
        before: Option<T>,
        build: impl FnOnce(ReplyTx<R>) -> T,
    ) -> Result<R, StorageError> {
        let (tx, rx) = oneshot();
        let mut rx_guard = rx.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Err((unsent, err)) = self.try_send_after(before, build(tx)) {
            drop(rx_guard);
            drop(unsent);
            return Err(err);
        }
        loop {
            if let Some(val) = rx_guard.value.take() {
                return Ok(val);
            }
            if rx_guard.closed {
                return Err(StorageError::Closed);
            }
            rx_guard = rx.inner.cv.wait(rx_guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn recv(&self) -> Option<T> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(item) = guard.items.pop_front() {
                return Some(item);
            }
            if guard.closed {
                return None;
            }
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn send_and_close(&self, item: T) -> bool {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.closed {
                return false;
            }
            guard.items.push_back(item);
            guard.closed = true;
        }
        self.cv.notify_all();
        true
    }

    pub(super) fn close(&self) {
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
        }
        self.cv.notify_all();
    }

    pub(super) fn close_and_drain(&self) -> Vec<T> {
        let drained: Vec<T> = {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.closed = true;
            guard.items.drain(..).collect()
        };
        self.cv.notify_all();
        drained
    }
}

pub(super) struct OneshotState<T> {
    pub(super) value: Option<T>,
    pub(super) closed: bool,
}

pub(super) struct Oneshot<T> {
    pub(super) state: Mutex<OneshotState<T>>,
    pub(super) cv: Condvar,
}

pub(super) struct ReplyTx<T> {
    pub(super) inner: Arc<Oneshot<T>>,
    pub(super) sent: bool,
}

pub(super) struct ReplyRx<T> {
    pub(super) inner: Arc<Oneshot<T>>,
}

pub(super) fn oneshot<T>() -> (ReplyTx<T>, ReplyRx<T>) {
    let inner =
        Arc::new(Oneshot { state: Mutex::new(OneshotState { value: None, closed: false }), cv: Condvar::new() });
    (ReplyTx { inner: Arc::clone(&inner), sent: false }, ReplyRx { inner })
}

impl<T> ReplyTx<T> {
    pub(super) fn send(mut self, val: T) {
        {
            let mut guard = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.value = Some(val);
            guard.closed = true;
        }
        self.inner.cv.notify_one();
        self.sent = true;
    }
}

impl<T> Drop for ReplyTx<T> {
    fn drop(&mut self) {
        if !self.sent {
            {
                let mut guard = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.closed = true;
            }
            self.inner.cv.notify_one();
        }
    }
}

impl<T> ReplyRx<T> {
    pub(super) fn recv(self) -> Result<T, StorageError> {
        let mut guard = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(val) = guard.value.take() {
                return Ok(val);
            }
            if guard.closed {
                return Err(StorageError::Closed);
            }
            guard = self.inner.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn recv_timeout(self, timeout: Duration) -> Result<T, StorageError> {
        self.recv_within(timeout)?.ok_or(StorageError::Closed)
    }

    /// Waits at most `timeout`. `None` is no answer yet, and what is answered later goes nowhere.
    pub(super) fn recv_within(self, timeout: Duration) -> Result<Option<T>, StorageError> {
        let deadline = Instant::now().checked_add(timeout);
        let mut guard = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(val) = guard.value.take() {
                return Ok(Some(val));
            }
            if guard.closed {
                return Err(StorageError::Closed);
            }
            let Some(dl) = deadline else {
                return Ok(None);
            };
            let now = Instant::now();
            if now >= dl {
                return Ok(None);
            }
            let (next_guard, _) =
                self.inner.cv.wait_timeout(guard, dl.saturating_duration_since(now)).unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
    }
}
