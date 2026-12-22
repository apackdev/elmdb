//! Threads that serve what is read away from the owner thread.
//!
//! A `hardwood::Db` stays on the thread that opened it, and a snapshot is read by one thread from its beginning to its
//! end. If the owner thread's actor served the snapshots of every worker, one long query, check or backup would hold up
//! each write queued behind it. These threads open the database for themselves, so the actor is free to write while
//! they read.

use super::*;

/// How many worker snapshots and backups run at once. Another waits for one of them to end, and never for a writer.
pub(super) const MAX_READER_THREADS: usize = 4;

pub(super) enum ReaderCmd {
    Read { ro_queue: Arc<Queue<RoCmd>>, reply: ReplyTx<Result<u64, StorageError>> },
    Backup { target_dir: PathBuf, reply: ReplyTx<Result<BackupReceipt, HardwoodError>> },
}

/// What each reader thread opens, and the state it shares with the actor.
pub(super) struct ReaderSource {
    pub(super) dir: PathBuf,
    pub(super) feed_cap_segments: Option<u64>,
    pub(super) test_no_sync: bool,
    pub(super) registry: Arc<RwLock<SubDbRegistry>>,
    pub(super) known_trimmed_through: Arc<Mutex<Option<Seq>>>,
    pub(super) epoch_gen: Arc<AtomicU64>,
}

struct ReaderThreads {
    joins: Vec<JoinHandle<()>>,
    /// Commands given to the queue and not finished: one more than there are threads is worth another thread.
    unfinished: usize,
    closed: bool,
}

pub(super) struct ReaderPool {
    source: ReaderSource,
    queue: Arc<Queue<ReaderCmd>>,
    threads: Mutex<ReaderThreads>,
    /// Shared by each command as it runs and exclusive to a replacement, which retires the sub-database handles that a
    /// snapshot still open would go on using.
    replacement: RwLock<()>,
}

impl ReaderPool {
    pub(super) fn new(source: ReaderSource) -> Arc<Self> {
        Arc::new(Self {
            source,
            queue: Queue::new(),
            threads: Mutex::new(ReaderThreads { joins: Vec::new(), unfinished: 0, closed: false }),
            replacement: RwLock::new(()),
        })
    }

    /// Queues `cmd`, starting another thread if every one there is has work and the bound allows it.
    pub(super) fn submit(self: &Arc<Self>, cmd: ReaderCmd) -> Result<(), StorageError> {
        let mut threads = self.threads.lock().unwrap_or_else(|e| e.into_inner());
        if threads.closed {
            return Err(StorageError::Closed);
        }
        if threads.unfinished >= threads.joins.len() && threads.joins.len() < MAX_READER_THREADS {
            let pool = Arc::clone(self);
            match std::thread::Builder::new().name("elmdb-hw-reader".to_owned()).spawn(move || pool.run()) {
                Ok(join) => threads.joins.push(join),
                // The threads already there will get to it.
                Err(_) if !threads.joins.is_empty() => {}
                Err(err) => return Err(StorageError::Io(err)),
            }
        }
        self.queue.send(cmd)?;
        threads.unfinished += 1;
        Ok(())
    }

    /// Waits for every command in progress to end and holds back those behind it until the guard is dropped.
    pub(super) fn pause(&self) -> elmdb_storage::locks::sync::RwLockWriteGuard<'_, ()> {
        self.replacement.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Finishes what was queued, stops the threads and closes what they opened. Refuses everything after.
    pub(super) fn shutdown(&self) {
        let joins = {
            let mut threads = self.threads.lock().unwrap_or_else(|e| e.into_inner());
            threads.closed = true;
            self.queue.close();
            std::mem::take(&mut threads.joins)
        };
        for join in joins {
            let _ = join.join();
        }
    }

    fn run(&self) {
        // Opened by the first command, so a failure to open is that command's answer and the next one tries again.
        let mut store: Option<HardwoodStore> = None;
        while let Some(cmd) = self.queue.recv() {
            let served = {
                let _in_progress = self.replacement.read().unwrap_or_else(|e| e.into_inner());
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.serve(&mut store, cmd)))
            };
            if served.is_err() {
                // The caller was told `Closed` as its reply unwound. What the panic left of this handle is not reused.
                store = None;
            }
            self.threads.lock().unwrap_or_else(|e| e.into_inner()).unfinished -= 1;
        }
    }

    fn serve(&self, slot: &mut Option<HardwoodStore>, cmd: ReaderCmd) {
        if slot.is_none() {
            match self.open() {
                Ok(store) => *slot = Some(store),
                Err(err) => {
                    match cmd {
                        ReaderCmd::Read { reply, .. } => reply.send(Err(StorageError::from(err))),
                        ReaderCmd::Backup { reply, .. } => reply.send(Err(err)),
                    }
                    return;
                }
            }
        }
        let store = slot.as_ref().expect("opened above");
        match cmd {
            // Kept, so a write that commits while this reads never takes its snapshot away.
            ReaderCmd::Read { ro_queue, reply } => serve_read(store, true, &ro_queue, reply, &self.source.epoch_gen),
            ReaderCmd::Backup { target_dir, reply } => reply.send(store.backup_to(&target_dir, &[])),
        }
    }

    fn open(&self) -> Result<HardwoodStore, HardwoodError> {
        HardwoodStore::open_sharing_catalog(
            &self.source.dir,
            store_options(self.source.feed_cap_segments, self.source.test_no_sync),
            self.source.test_no_sync,
            Arc::clone(&self.source.registry),
            Arc::clone(&self.source.known_trimmed_through),
        )
    }
}

/// The options every handle of one database is opened with.
pub(super) fn store_options(feed_cap_segments: Option<u64>, test_no_sync: bool) -> hardwood::Options {
    let mut options = hardwood::Options::default();
    if let Some(cap) = feed_cap_segments {
        options = options.feed_cap_segments(cap);
    }
    if test_no_sync {
        options = options.test_no_sync();
    }
    options
}

/// A caller still sending to a snapshot whose thread is gone would wait for an answer that never comes.
struct CloseOnExit<'a>(&'a Queue<RoCmd>);

impl Drop for CloseOnExit<'_> {
    fn drop(&mut self) {
        let _ = self.0.close_and_drain();
    }
}

/// Serves one snapshot from its beginning to the caller's `EndRead`.
pub(super) fn serve_read(
    store: &HardwoodStore,
    kept: bool,
    ro_queue: &Queue<RoCmd>,
    reply: ReplyTx<Result<u64, StorageError>>,
    epoch_gen: &AtomicU64,
) {
    let _close = CloseOnExit(ro_queue);
    let mut reply_slot = Some(reply);
    let mut end_reply_slot: Option<ReplyTx<Result<(), StorageError>>> = None;
    crate::op_counts::record_snapshot();
    let run_body = |snap: &mut Snap<'_>| -> Result<(), HardwoodError> {
        let snap_seq = snap.seq()?;
        let txnid = seq_to_js_safe(snap_seq)?;
        if let Some(r) = reply_slot.take() {
            r.send(Ok(txnid));
        }
        end_reply_slot = run_ro_loop(snap, store, snap_seq, ro_queue);
        crate::op_counts::record_reads(snap);
        Ok(())
    };
    let res = if kept { store.read_kept(run_body) } else { store.read(run_body) };
    match res {
        Ok(((), _seq)) => {
            if let Some(er) = end_reply_slot.take() {
                er.send(Ok(()));
            }
        }
        Err(err) => {
            if matches!(err, HardwoodError::SnapshotExpired(_)) {
                epoch_gen.fetch_add(1, Ordering::Release);
            }
            let se = StorageError::from(err);
            if let Some(r) = reply_slot.take() {
                r.send(Err(se));
            } else if let Some(er) = end_reply_slot.take() {
                er.send(Err(se));
            }
        }
    }
}
