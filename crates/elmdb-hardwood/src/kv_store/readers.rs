//! Threads that serve what is read away from the owner thread.
//!
//! A `hardwood::Db` stays on the thread that opened it, and a snapshot is read by one thread from its beginning to its
//! end. If the owner thread's actor served the snapshots of every worker, one long query, check or backup would hold up
//! each write queued behind it, and each question about the newest commit. These threads open the database for
//! themselves, so the actor is free while they read.

use super::*;
use crate::journal::LastReading;

/// How many worker snapshots and backups run at once. Another waits for one of them to end, and never for a writer.
pub(super) const MAX_READER_THREADS: usize = 4;

pub(super) enum ReaderCmd {
    Read { ro_queue: Arc<Queue<RoCmd>>, reply: ReplyTx<Result<u64, StorageError>> },
    Backup { target_dir: PathBuf, reply: ReplyTx<Result<BackupReceipt, HardwoodError>> },
    Durable { seq: Seq, settled: Arc<SettledEpochs>, reply: ReplyTx<Result<Durability, HardwoodError>> },
    FreePages { reply: ReplyTx<Result<Option<u64>, HardwoodError>> },
}

/// What each reader thread opens, and the state it shares with the actor.
#[derive(Clone)]
pub(super) struct ReaderSource {
    pub(super) dir: PathBuf,
    pub(super) read_only: bool,
    pub(super) feed_cap_segments: Option<u64>,
    pub(super) test_no_sync: bool,
    pub(super) registry: Arc<RwLock<SubDbRegistry>>,
    pub(super) known_trimmed_through: Arc<Mutex<Option<Seq>>>,
    pub(super) last_reading: Arc<LastReading>,
    pub(super) epoch_gen: Arc<AtomicU64>,
    pub(super) newest_shown: Arc<NewestShown>,
}

/// The newest commit that a read-only handle of this database has shown.
///
/// Such a handle keeps to the snapshot it was opened at. One that is behind opens another before it reads, so a caller
/// that asks on one thread after the other never goes back in time.
#[derive(Default)]
pub(super) struct NewestShown(AtomicU64);

impl NewestShown {
    /// Brings a handle at `head` up to what others have shown. `reopen` gives it the newest snapshot there is.
    pub(super) fn keep_up<E>(&self, head: Seq, reopen: impl FnOnce() -> Result<Seq, E>) -> Result<(), E> {
        let shown = self.0.load(Ordering::Acquire);
        let mut head = seq_to_u64(head);
        if head < shown {
            head = seq_to_u64(reopen()?);
            // mutant-skip: replace < with <= in NewestShown::keep_up
            // At `shown` either way leaves it as it is.
            if head < shown {
                // An older copy of the database has taken its place.
                let _ = self.0.compare_exchange(shown, head, Ordering::AcqRel, Ordering::Relaxed);
                return Ok(());
            }
        }
        self.0.fetch_max(head, Ordering::AcqRel);
        Ok(())
    }
}

/// What a reader thread has open.
struct OpenStore {
    store: HardwoodStore,
    /// The [`ReaderSource::epoch_gen`] from before it was opened, or brought up to date.
    epoch_gen: u64,
}

struct ReaderThreads {
    joins: Vec<JoinHandle<()>>,
    /// Commands given to the queue and not finished: one more than there are threads is worth another thread.
    unfinished: usize,
    closed: bool,
}

pub(super) struct ReaderPool {
    source: ReaderSource,
    max_threads: usize,
    queue: Arc<Queue<ReaderCmd>>,
    threads: Mutex<ReaderThreads>,
    /// Shared by each command as it runs and exclusive to a replacement, which retires the sub-database handles that a
    /// snapshot still open would go on using.
    replacement: RwLock<()>,
}

impl ReaderPool {
    pub(super) fn new(source: ReaderSource, max_threads: usize) -> Arc<Self> {
        Arc::new(Self {
            source,
            max_threads,
            queue: Queue::new(),
            threads: Mutex::new(ReaderThreads { joins: Vec::new(), unfinished: 0, closed: false }),
            replacement: RwLock::new(()),
        })
    }

    /// Queues `cmd`, starting another thread if every one there is has work and the bound allows it.
    ///
    /// Not a method, as `self` cannot be a model checker's `Arc`.
    pub(super) fn submit(pool: &Arc<Self>, cmd: ReaderCmd) -> Result<(), StorageError> {
        let mut threads = pool.threads.lock().unwrap_or_else(|e| e.into_inner());
        if threads.closed {
            return Err(StorageError::Closed);
        }
        if threads.unfinished >= threads.joins.len() && threads.joins.len() < pool.max_threads {
            let pool = Arc::clone(pool);
            match std::thread::Builder::new().name("elmdb-hw-reader".to_owned()).spawn(move || pool.run()) {
                Ok(join) => threads.joins.push(join),
                // The threads already there will get to it.
                Err(_) if !threads.joins.is_empty() => {}
                Err(err) => return Err(StorageError::Io(err)),
            }
        }
        pool.queue.send(cmd)?;
        threads.unfinished += 1;
        Ok(())
    }

    fn is_idle(&self) -> bool {
        self.threads.lock().unwrap_or_else(|e| e.into_inner()).unfinished == 0
    }

    /// Waits for every command in progress to end and holds back those behind it until the guard is dropped.
    pub(super) fn pause(&self) -> elmdb_storage::locks::sync::RwLockWriteGuard<'_, ()> {
        self.replacement.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Finishes what was queued, stops the threads and closes what they opened. Refuses everything after.
    pub(super) fn shutdown(&self) {
        for join in self.close() {
            let _ = join.join();
        }
    }

    /// Refuses everything after what was queued. Each thread ends once that is done.
    fn close(&self) -> Vec<JoinHandle<()>> {
        let mut threads = self.threads.lock().unwrap_or_else(|e| e.into_inner());
        threads.closed = true;
        self.queue.close();
        std::mem::take(&mut threads.joins)
    }

    fn run(&self) {
        // Opened by the first command, so a failure to open is that command's answer and the next one tries again.
        let mut store: Option<OpenStore> = None;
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

    fn serve(&self, slot: &mut Option<OpenStore>, cmd: ReaderCmd) {
        let store = match self.current(slot) {
            Ok(store) => store,
            Err(err) => {
                match cmd {
                    ReaderCmd::Read { reply, .. } => reply.send(Err(StorageError::from(err))),
                    ReaderCmd::Backup { reply, .. } => reply.send(Err(err)),
                    ReaderCmd::Durable { reply, .. } => reply.send(Err(err)),
                    ReaderCmd::FreePages { reply } => reply.send(Err(err)),
                }
                return;
            }
        };
        match cmd {
            // Kept, so a write that commits while this reads never takes its snapshot away.
            ReaderCmd::Read { ro_queue, reply } => serve_read(store, true, &ro_queue, reply, &self.source.epoch_gen),
            ReaderCmd::Backup { target_dir, reply } => reply.send(store.backup_to(&target_dir, &[])),
            ReaderCmd::Durable { seq, settled, reply } => {
                let answer = store.durable(seq);
                if let Ok(answer) = answer {
                    settled.record(seq, answer);
                }
                reply.send(answer);
            }
            ReaderCmd::FreePages { reply } => reply.send(store.free_pages()),
        }
    }

    /// The handle of this thread, opened if it has none. A read-only one shows what was committed by the time that the
    /// database was last asked for its newest commit.
    fn current<'s>(&self, slot: &'s mut Option<OpenStore>) -> Result<&'s HardwoodStore, HardwoodError> {
        let epoch_gen = self.source.epoch_gen.load(Ordering::Acquire);
        let open = match slot {
            Some(open) => open,
            None => slot.insert(OpenStore { store: self.open()?, epoch_gen }),
        };
        if self.source.read_only {
            let store = &open.store;
            if open.epoch_gen != epoch_gen {
                store.refresh_read_only()?;
                open.epoch_gen = epoch_gen;
            }
            self.source.newest_shown.keep_up(store.committed()?, || {
                store.refresh_read_only()?;
                store.committed()
            })?;
        }
        Ok(&open.store)
    }

    fn open(&self) -> Result<HardwoodStore, HardwoodError> {
        let source = &self.source;
        let store = if source.read_only {
            HardwoodStore::open_read_only_with_no_sync(&source.dir, source.test_no_sync)?
        } else {
            let options = store_options(source.feed_cap_segments, source.test_no_sync);
            let mode = OpenMode::OpenExisting;
            HardwoodStore::open_with_mode_options_and_no_sync(&source.dir, mode, options, source.test_no_sync)?
        };
        Ok(store.sharing_catalog(
            Arc::clone(&source.registry),
            Arc::clone(&source.known_trimmed_through),
            Arc::clone(&source.last_reading),
        ))
    }
}

/// How long a caller waits for an answer that needs the writer lock. Nobody else holding it, the answer takes far less.
const ANSWER_WITHIN: Duration = Duration::from_millis(250);

/// Questions hardwood answers with the writer lock held: how many pages are free, and whether a commit of an earlier
/// epoch is durable. A write in another process may keep that lock for as long as it runs, so they are asked on a
/// thread of their own and a caller who gets no answer in time is told so.
pub(super) struct LockedQuestions {
    thread: Arc<ReaderPool>,
    settled: Arc<SettledEpochs>,
    /// The last caller gave up, and the thread may still be waiting for the lock.
    gave_up: AtomicBool,
}

impl LockedQuestions {
    pub(super) fn new(source: ReaderSource) -> Self {
        Self {
            thread: ReaderPool::new(source, 1),
            settled: Arc::new(SettledEpochs::default()),
            gave_up: AtomicBool::new(false),
        }
    }

    /// Stops the thread, unless it is waiting for a writer. Closing a database never waits for one, so that thread is
    /// left to close its own handle once it has the lock.
    pub(super) fn shutdown(&self) {
        let joins = self.thread.close();
        if self.gave_up.load(Ordering::Acquire) && !self.thread.is_idle() {
            return;
        }
        for join in joins {
            let _ = join.join();
        }
    }

    /// What is already known of a commit of an earlier epoch, with nothing asked.
    pub(super) fn settled(&self, seq: Seq) -> Option<Durability> {
        self.settled.answer(seq)
    }

    /// Whether a commit of an earlier epoch is durable, or `None` while the writer lock is not to be had.
    pub(super) fn durable(&self, seq: Seq) -> Result<Option<Durability>, HardwoodError> {
        let settled = Arc::clone(&self.settled);
        self.ask(|reply| ReaderCmd::Durable { seq, settled, reply })
    }

    /// How many pages are free, or `None` while the writer lock is not to be had.
    pub(super) fn free_pages(&self) -> Result<Option<u64>, HardwoodError> {
        Ok(self.ask(|reply| ReaderCmd::FreePages { reply })?.flatten())
    }

    fn ask<T>(
        &self,
        question: impl FnOnce(ReplyTx<Result<T, HardwoodError>>) -> ReaderCmd,
    ) -> Result<Option<T>, HardwoodError> {
        // One caller waits its time out for a lock that is held. Those after it do not until the thread is past it.
        if self.gave_up.load(Ordering::Acquire) {
            if !self.thread.is_idle() {
                return Ok(None);
            }
            self.gave_up.store(false, Ordering::Release);
        }
        let (tx, rx) = oneshot();
        ReaderPool::submit(&self.thread, question(tx)).map_err(|_| HardwoodError::Closed)?;
        let answer = rx.recv_within(ANSWER_WITHIN).map_err(|_| HardwoodError::Closed)?;
        if answer.is_none() {
            self.gave_up.store(true, Ordering::Release);
        }
        answer.transpose()
    }
}

/// What is known for good of commits of earlier epochs. Within an epoch the durable commits come before the lost ones.
#[derive(Default)]
pub(super) struct SettledEpochs(Mutex<HashMap<u32, SettledEpoch>>);

#[derive(Clone, Copy, Default)]
struct SettledEpoch {
    durable_through: Option<u32>,
    lost_from: Option<u32>,
}

impl SettledEpochs {
    fn answer(&self, seq: Seq) -> Option<Durability> {
        let epoch = *self.0.lock().unwrap_or_else(|e| e.into_inner()).get(&seq.epoch())?;
        if epoch.durable_through.is_some_and(|place| seq.place() <= place) {
            Some(Durability::Durable)
        } else if epoch.lost_from.is_some_and(|place| seq.place() >= place) {
            Some(Durability::Lost)
        } else {
            None
        }
    }

    fn record(&self, seq: Seq, answer: Durability) {
        if answer == Durability::NotYet {
            return;
        }
        let mut epochs = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let epoch = epochs.entry(seq.epoch()).or_default();
        match answer {
            Durability::Durable => epoch.durable_through = epoch.durable_through.max(Some(seq.place())),
            Durability::Lost => {
                epoch.lost_from = Some(epoch.lost_from.map_or(seq.place(), |place| place.min(seq.place())));
            }
            Durability::NotYet => unreachable!("returned above"),
        }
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

/// A caller still sending to a snapshot or a write whose thread is gone would wait for an answer that never comes.
pub(super) struct CloseOnExit<'a, T>(pub(super) &'a Queue<T>);

impl<T> Drop for CloseOnExit<'_, T> {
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

#[cfg(all(test, not(any(loom, shuttle))))]
mod tests {
    use super::*;

    fn source(store: &HardwoodStore) -> ReaderSource {
        ReaderSource {
            dir: store.dir().to_path_buf(),
            read_only: store.is_read_only(),
            feed_cap_segments: None,
            test_no_sync: false,
            registry: Arc::clone(store.registry()),
            known_trimmed_through: store.known_trimmed_through_handle(),
            last_reading: Arc::clone(store.last_reading()),
            epoch_gen: Arc::default(),
            newest_shown: Arc::default(),
        }
    }

    /// The answer, asked again while a slow machine takes longer over it than a caller waits.
    fn answered<T>(ask: impl Fn() -> Result<Option<T>, HardwoodError>) -> T {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(answer) = ask().unwrap() {
                return answer;
            }
            assert!(Instant::now() < until, "nobody holds the writer lock, so there is an answer");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn what_is_settled_of_one_commit_answers_for_those_on_its_side() {
        let settled = SettledEpochs::default();
        let at = |place| Seq::new(3, place);
        let answers = |settled: &SettledEpochs| [1, 4, 5, 6, 8, 9, 10].map(|place| settled.answer(at(place)));
        const D: Option<Durability> = Some(Durability::Durable);
        const L: Option<Durability> = Some(Durability::Lost);
        settled.record(at(4), Durability::NotYet);
        assert_eq!(answers(&settled), [None; 7]);
        settled.record(at(5), Durability::Durable);
        settled.record(at(4), Durability::Durable);
        assert_eq!(answers(&settled), [D, D, D, None, None, None, None]);
        settled.record(at(9), Durability::Lost);
        settled.record(at(10), Durability::Lost);
        assert_eq!(answers(&settled), [D, D, D, None, None, L, L]);
        assert_eq!(settled.answer(Seq::new(2, 4)), None, "another epoch");
    }

    #[test]
    fn a_read_only_handle_opens_again_only_if_another_has_shown_more() {
        let shown = NewestShown::default();
        // By where the handle is and what it finds when it opens again: whether it did, and what is newest then.
        for (at, found, opens, newest) in
            [(5, 9, false, 5), (5, 9, false, 5), (4, 5, true, 5), (4, 7, true, 7), (6, 2, true, 2), (2, 9, false, 2)]
        {
            let mut opened = false;
            let reopen = || {
                opened = true;
                Ok::<_, HardwoodError>(Seq::new(1, found))
            };
            shown.keep_up(Seq::new(1, at), reopen).unwrap();
            assert_eq!((opened, shown.0.load(Ordering::Acquire)), (opens, seq_to_u64(Seq::new(1, newest))), "at {at}");
        }
        let failed = shown.keep_up(Seq::NONE, || Err(HardwoodError::Closed));
        assert!(matches!(failed, Err(HardwoodError::Closed)));
    }

    #[test]
    fn a_read_only_handle_keeps_its_snapshot_until_the_database_looks_again() {
        let dir = tempfile::tempdir().unwrap();
        let writer = HardwoodStore::open(dir.path()).unwrap();
        let commit = |value: &[u8]| {
            let (_, commit) = writer.write(|tx| tx.put(b"items", b"k", value).map_err(HardwoodError::from)).unwrap();
            commit.seq
        };
        let first = commit(b"1");
        let pool = ReaderPool::new(source(&HardwoodStore::open_read_only(dir.path()).unwrap()), 1);
        let mut slot = None;
        let mut shows = || pool.current(&mut slot).unwrap().committed().unwrap();
        assert_eq!(shows(), first);
        let second = commit(b"2");
        assert_eq!(shows(), first);
        pool.source.epoch_gen.fetch_add(1, Ordering::AcqRel);
        assert_eq!(shows(), second);
        commit(b"3");
        assert_eq!(shows(), second);
    }

    #[test]
    fn a_question_is_answered_by_the_database_and_what_is_settled_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let large = vec![7u8; 512 << 10];
        store.write(|tx| tx.put(b"items", b"k", &large).map_err(HardwoodError::from)).unwrap();
        let (_, commit) = store.write(|tx| tx.delete(b"items", b"k").map_err(HardwoodError::from)).unwrap();
        store.wait_durable(commit.seq).unwrap();
        store.close();

        // What a new epoch says of the one before it counts once it is durable itself, and the pages of the deleted
        // value are free to be written again in the epoch after that.
        let next_epoch = || {
            let store = HardwoodStore::open(dir.path()).unwrap();
            let (_, first) = store.write(|tx| tx.put(b"items", b"k", b"v").map_err(HardwoodError::from)).unwrap();
            store.wait_durable(first.seq).unwrap();
            store
        };
        next_epoch().close();
        let store = next_epoch();
        let questions = LockedQuestions::new(source(&store));
        let never = Seq::new(commit.seq.epoch(), commit.seq.place() + 100);
        for (seq, answer) in [(commit.seq, Durability::Durable), (never, Durability::Lost)] {
            assert_eq!(questions.settled(seq), None);
            assert_eq!(answered(|| questions.durable(seq)), answer);
            assert_eq!(questions.settled(seq), Some(answer));
        }

        let free = store.free_pages().unwrap();
        assert!(free.is_some_and(|pages| pages > 1), "the deleted value left {free:?} pages");
        assert_eq!(Some(answered(|| questions.free_pages())), free);
        questions.shutdown();
        assert!(matches!(questions.free_pages(), Err(HardwoodError::Closed)));
    }

    #[test]
    fn only_a_question_that_was_given_up_is_left_behind_at_the_end() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        for gave_up in [false, true] {
            let questions = LockedQuestions::new(source(&store));
            // A snapshot that nobody ends yet keeps the thread busy, as a writer elsewhere would.
            let snapshot: Arc<Queue<RoCmd>> = Queue::new();
            let (reply, begun) = oneshot();
            let read = ReaderCmd::Read { ro_queue: Arc::clone(&snapshot), reply };
            ReaderPool::submit(&questions.thread, read).unwrap();
            begun.recv().unwrap().unwrap();
            questions.gave_up.store(gave_up, Ordering::Release);

            std::thread::scope(|scope| {
                let ending = scope.spawn(|| questions.shutdown());
                if gave_up {
                    ending.join().unwrap();
                    assert!(!questions.thread.is_idle(), "the end does not wait for that thread");
                } else {
                    std::thread::sleep(Duration::from_millis(100));
                    assert!(!ending.is_finished(), "the end waits for a thread that will answer");
                }
                let (reply, ended) = oneshot();
                snapshot.send(RoCmd::EndRead { reply: Some(reply) }).unwrap();
                ended.recv().unwrap().unwrap();
            });
            // A caller that comes later finds the pool closed, whichever way it ended.
            assert!(matches!(questions.free_pages(), Ok(None) | Err(HardwoodError::Closed)));
        }
    }
}
