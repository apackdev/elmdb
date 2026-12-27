//! What the engine reports about its operations while they run, as [`tracing`](https://docs.rs/tracing) spans
//! (`docs/architecture/testing.md`, Diagnostics).
//!
//! Spans are coarse — one per operation, never one per row — and carry phases, counts, durations, and outcomes:
//! schema names, never entity values, IDs, query payloads, or filesystem paths. The engine never installs a
//! collector; the embedding program does — [`Collector`] is one — or nothing is collected.
//!
//! Without the `diagnostics` feature (off by default), `tracing` is not a dependency and [`Op`] is empty, so
//! every call compiles to nothing. With it and no collector, an [`Op`] is `None` after one cached check of its
//! callsite, with zero clock reads and zero allocations (`scripts/diagnostics-overhead.py` enforces that bound).

#[cfg(feature = "diagnostics")]
use std::cell::Cell;
#[cfg(feature = "diagnostics")]
use std::time::Instant;

#[cfg(feature = "diagnostics")]
use elmdb_wire::ElmdbError;
use elmdb_wire::Result;

/// The target every span is reported under, for a collector to filter on.
pub const TARGET: &str = "elmdb";

/// Span and field names emitted by the engine and checked by `tests/diagnostics.rs`.
pub mod names {
    /// A standalone atomic batch write (`Database::execute_batch`).
    pub const WRITE: &str = "write";
    /// A scoped transaction (`Database::transact` / `Database::transact_scoped`).
    pub const TRANSACT: &str = "transact";
    /// A rebuild of one index or every index (`Database::rebuild`).
    pub const REBUILD: &str = "rebuild";

    /// Operation outcome: `durable` (explicitly synced), `committed`, `failed`, or `abandoned`.
    pub const OUTCOME: &str = "outcome";
    /// A failed operation's `ErrorCode` wire string (matching JS `error.code`).
    pub const ERROR: &str = "error";
    /// Microseconds elapsed from span start to span end.
    pub const ELAPSED_US: &str = "elapsed_us";
    /// Legacy zero-growth counter name (the file grows on its own, so there is nothing to retry).
    pub const GROWTHS: &str = "growths";
}

/// Spans drained from [`Collector::take`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Taken {
    pub spans: Vec<String>,
    pub dropped: u64,
}

/// One operation being reported: zero-sized without `diagnostics`, and `None` inside when nothing collects it.
pub(crate) struct Op {
    #[cfg(feature = "diagnostics")]
    live: Option<LiveOp>,
}

#[cfg(feature = "diagnostics")]
struct LiveOp {
    span: tracing::Span,
    started: Instant,
    durable: Cell<bool>,
    growths: Cell<u64>,
}

impl Op {
    #[cfg(feature = "diagnostics")]
    fn live(span: tracing::Span, durable: bool) -> Self {
        // A span nobody collects is disabled after its callsite's cached check: no clock is read for it.
        Self {
            live: (!span.is_disabled()).then(|| LiveOp {
                span,
                started: Instant::now(),
                durable: Cell::new(durable),
                growths: Cell::new(0),
            }),
        }
    }

    #[inline(always)]
    pub(crate) fn write(durable: bool) -> Self {
        #[cfg(feature = "diagnostics")]
        {
            use tracing::field::Empty;
            Self::live(
                tracing::info_span!(
                    target: TARGET,
                    "write",
                    durable,
                    growths = Empty,
                    outcome = Empty,
                    error = Empty,
                    elapsed_us = Empty
                ),
                durable,
            )
        }
        #[cfg(not(feature = "diagnostics"))]
        {
            let _ = durable;
            Self {}
        }
    }

    #[inline(always)]
    pub(crate) fn transact(durable: bool) -> Self {
        #[cfg(feature = "diagnostics")]
        {
            use tracing::field::Empty;
            Self::live(
                tracing::info_span!(
                    target: TARGET,
                    "transact",
                    durable,
                    growths = Empty,
                    outcome = Empty,
                    error = Empty,
                    elapsed_us = Empty
                ),
                durable,
            )
        }
        #[cfg(not(feature = "diagnostics"))]
        {
            let _ = durable;
            Self {}
        }
    }

    #[inline(always)]
    pub(crate) fn rebuild(durable: bool) -> Self {
        #[cfg(feature = "diagnostics")]
        {
            use tracing::field::Empty;
            Self::live(
                tracing::info_span!(
                    target: TARGET,
                    "rebuild",
                    entity_type = "",
                    index = "",
                    outcome = Empty,
                    error = Empty,
                    elapsed_us = Empty
                ),
                durable,
            )
        }
        #[cfg(not(feature = "diagnostics"))]
        {
            let _ = durable;
            Self {}
        }
    }

    /// Records the validated schema `(entity_type, index)` names on a `rebuild` span once resolved.
    #[inline(always)]
    pub(crate) fn record_rebuild_target(&self, entity_type: &str, index: &str) {
        #[cfg(feature = "diagnostics")]
        if let Some(live) = &self.live {
            live.span.record("entity_type", entity_type);
            live.span.record("index", index);
        }
        #[cfg(not(feature = "diagnostics"))]
        {
            let _ = (entity_type, index);
        }
    }

    /// Tells whether the commit is durable. An operation that asked for a sync stands even if that sync failed.
    #[inline(always)]
    pub(crate) fn record_durable(&self, durable: bool) {
        #[cfg(feature = "diagnostics")]
        if let Some(live) = &self.live {
            live.durable.set(live.durable.get() && durable);
        }
        #[cfg(not(feature = "diagnostics"))]
        {
            let _ = durable;
        }
    }

    /// Runs `f` inside the span when collected, so child spans inherit it as parent.
    #[inline(always)]
    pub(crate) fn in_scope<T>(&self, f: impl FnOnce() -> T) -> T {
        #[cfg(feature = "diagnostics")]
        let _entered = self.live.as_ref().map(|live| live.span.enter());
        f()
    }

    /// Increments the map-growth counter when this span is actively collected.
    #[cfg(all(test, feature = "diagnostics"))]
    #[inline(always)]
    pub(crate) fn record_growth(&self) {
        #[cfg(feature = "diagnostics")]
        if let Some(live) = &self.live {
            live.growths.set(live.growths.get().saturating_add(1));
        }
    }

    /// Ends the span from `result` and returns `result` unchanged.
    #[inline(always)]
    #[allow(unused_mut)]
    pub(crate) fn ended<T>(mut self, result: Result<T>) -> Result<T> {
        #[cfg(feature = "diagnostics")]
        if let Some(live) = self.live.take() {
            let growths = live.growths.get();
            if growths > 0 {
                live.span.record(names::GROWTHS, growths);
            }
            match &result {
                Ok(_) => {
                    live.span.record(names::OUTCOME, if live.durable.get() { "durable" } else { "committed" });
                }
                Err(error) => {
                    live.span.record(names::OUTCOME, "failed");
                    live.span.record(names::ERROR, error_code_str(error));
                }
            }
            live.span.record(names::ELAPSED_US, micros(&live.started));
        }
        result
    }
}

#[cfg(feature = "diagnostics")]
impl Drop for Op {
    fn drop(&mut self) {
        if let Some(live) = self.live.take() {
            let growths = live.growths.get();
            if growths > 0 {
                live.span.record(names::GROWTHS, growths);
            }
            live.span.record(names::OUTCOME, "abandoned");
            live.span.record(names::ELAPSED_US, micros(&live.started));
        }
    }
}

#[cfg(feature = "diagnostics")]
fn micros(started: &Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

#[cfg(feature = "diagnostics")]
fn error_code_str(error: &ElmdbError) -> &'static str {
    error.code.as_str()
}

#[cfg(feature = "diagnostics")]
mod active {
    use std::cell::RefCell;
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use serde_json::{Map, Value};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    use super::{TARGET, Taken};

    struct Open {
        name: &'static str,
        parent: Option<(u64, &'static str)>,
        fields: Map<String, Value>,
        handles: usize,
    }

    /// Bounded in-memory subscriber that records closed `elmdb` spans as JSON lines.
    pub struct Collector {
        instance: u64,
        kept: usize,
        open: Mutex<HashMap<u64, Open>>,
        next: AtomicU64,
        closed: Mutex<VecDeque<String>>,
        dropped: AtomicU64,
    }

    static INSTANCES: AtomicU64 = AtomicU64::new(0);

    thread_local! {
        static ENTERED: RefCell<Vec<(u64, u64)>> = const { RefCell::new(Vec::new()) };
    }

    impl Collector {
        /// Creates a collector keeping at most `kept` closed spans between calls to [`Self::take`].
        pub fn new(kept: usize) -> Self {
            Self {
                instance: INSTANCES.fetch_add(1, Ordering::Relaxed),
                kept,
                open: Mutex::default(),
                next: AtomicU64::new(0),
                closed: Mutex::default(),
                dropped: AtomicU64::new(0),
            }
        }

        /// Drains all closed spans kept since the last call, oldest first, along with the dropped count.
        pub fn take(&self) -> Taken {
            let mut closed = self.closed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let spans = std::mem::take(&mut *closed);
            Taken { spans: spans.into(), dropped: self.dropped.swap(0, Ordering::Relaxed) }
        }
    }

    struct Fields<'a>(&'a mut Map<String, Value>);

    impl Visit for Fields<'_> {
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.0.insert(field.name().to_owned(), value.into());
        }
        fn record_bool(&mut self, field: &Field, value: bool) {
            self.0.insert(field.name().to_owned(), value.into());
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.0.insert(field.name().to_owned(), value.into());
        }
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().to_owned(), format!("{value:?}").into());
        }
    }

    impl Subscriber for Collector {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target() == TARGET
        }

        fn new_span(&self, attributes: &Attributes<'_>) -> Id {
            let mut fields = Map::new();
            attributes.record(&mut Fields(&mut fields));
            let mut open = self.open.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let parent = if let Some(parent) = attributes.parent() {
                Some(parent.into_u64())
            } else if attributes.is_root() {
                None
            } else {
                ENTERED.with(|entered| {
                    entered.borrow().iter().rev().find(|(instance, _)| *instance == self.instance).map(|(_, id)| *id)
                })
            };
            let parent = parent.and_then(|at| open.get(&at).map(|p| (at, p.name)));
            let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
            open.insert(id, Open { name: attributes.metadata().name(), parent, fields, handles: 1 });
            Id::from_u64(id)
        }

        fn record(&self, span: &Id, values: &Record<'_>) {
            let mut open = self.open.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = open.get_mut(&span.into_u64()) {
                values.record(&mut Fields(&mut entry.fields));
            }
        }

        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, _: &Event<'_>) {}

        fn enter(&self, span: &Id) {
            ENTERED.with(|entered| entered.borrow_mut().push((self.instance, span.into_u64())));
        }

        fn exit(&self, span: &Id) {
            let exited = (self.instance, span.into_u64());
            ENTERED.with(|entered| {
                let mut entered = entered.borrow_mut();
                if let Some(at) = entered.iter().rposition(|e| *e == exited) {
                    entered.remove(at);
                }
            });
        }

        fn clone_span(&self, span: &Id) -> Id {
            let mut open = self.open.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = open.get_mut(&span.into_u64()) {
                entry.handles += 1;
            }
            span.clone()
        }

        fn try_close(&self, span: Id) -> bool {
            let mut open = self.open.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(held) = open.get_mut(&span.into_u64()) else {
                return false;
            };
            held.handles -= 1;
            if held.handles > 0 {
                return false;
            }
            let Open { name, parent, mut fields, .. } = open.remove(&span.into_u64()).expect("present");
            drop(open);
            fields.insert("span".into(), name.into());
            fields.insert("id".into(), span.into_u64().into());
            if let Some((id, parent)) = parent {
                fields.insert("parent".into(), parent.into());
                fields.insert("parent_id".into(), id.into());
            }
            let text = Value::Object(fields).to_string();
            let mut closed = self.closed.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.kept == 0 {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            } else {
                if closed.len() >= self.kept {
                    closed.pop_front();
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                }
                closed.push_back(text);
            }
            true
        }
    }
}

#[cfg(feature = "diagnostics")]
pub use active::Collector;

#[cfg(test)]
mod tests {
    #[cfg(feature = "diagnostics")]
    mod active_tests {
        use std::sync::Arc;
        use std::time::Duration;

        use elmdb_wire::{ElmdbError, ErrorCode};
        use serde_json::Value;

        use super::super::{Collector, Op, TARGET, names};

        fn heard(collector: &Collector) -> Vec<Value> {
            collector.take().spans.iter().map(|s| serde_json::from_str(s).unwrap()).collect()
        }

        #[test]
        fn an_operation_is_durable_only_if_it_asked_for_a_sync_that_succeeded() {
            for (asked, synced, outcome) in
                [(true, true, "durable"), (true, false, "committed"), (false, true, "committed")]
            {
                let collector = Arc::new(Collector::new(1));
                tracing::subscriber::with_default(Arc::clone(&collector), || {
                    let op = Op::transact(asked);
                    op.record_durable(synced);
                    op.ended(Ok(())).unwrap();
                });
                assert_eq!(heard(&collector)[0][names::OUTCOME], outcome, "asked {asked}, synced {synced}");
            }
        }

        #[test]
        fn dropped_and_ended_ops_omit_zero_growths_and_measure_micros() {
            let collector = Arc::new(Collector::new(16));
            tracing::subscriber::with_default(Arc::clone(&collector), || {
                let abandoned_with_growth = Op::write(false);
                abandoned_with_growth.record_growth();
                drop(abandoned_with_growth);

                let abandoned_zero_growth = Op::write(false);
                drop(abandoned_zero_growth);

                let ended_zero_growth = Op::write(false);
                std::thread::sleep(Duration::from_millis(2));
                let _ = ended_zero_growth.ended(Ok(()));

                let ended_with_growth = Op::write(false);
                ended_with_growth.record_growth();
                let _ = ended_with_growth.ended(Ok(()));
            });
            let spans = heard(&collector);
            assert_eq!(spans.len(), 4);
            assert_eq!((&spans[3][names::OUTCOME], &spans[3][names::GROWTHS]), (&"committed".into(), &1.into()));
            assert_eq!(spans[0]["span"], names::WRITE);
            assert_eq!(spans[0][names::OUTCOME], "abandoned");
            assert_eq!(spans[0][names::GROWTHS], 1);
            assert!(spans[0].get(names::ELAPSED_US).is_some());

            assert_eq!(spans[1][names::OUTCOME], "abandoned");
            assert!(spans[1].get(names::GROWTHS).is_none(), "zero growths must not be recorded on drop");

            assert_eq!(spans[2][names::OUTCOME], "committed");
            assert!(spans[2].get(names::GROWTHS).is_none(), "zero growths must not be recorded on end");
            let elapsed = spans[2][names::ELAPSED_US].as_u64().unwrap();
            assert!(elapsed >= 1_000, "expected >= 1000us after 2ms sleep, got {elapsed}");
        }

        #[test]
        fn collector_tracks_parents_exit_clones_debug_fields_and_bounds_capacity() {
            // 1. Implicit/explicit/root parenting, debug fields, and still-open exit semantics.
            let collector = Arc::new(Collector::new(32));
            tracing::subscriber::with_default(Arc::clone(&collector), || {
                let outer = tracing::info_span!(target: TARGET, "outer", dbg_val = ?42u32);
                let _outer_clone = outer.clone();
                outer.in_scope(|| {
                    let inner = tracing::info_span!(target: TARGET, "inner");
                    inner.in_scope(|| {});
                    // After exiting `inner`, `outer` must STILL be active on ENTERED so `after_inner` inherits `outer`.
                    drop(tracing::info_span!(target: TARGET, "after_inner"));
                    drop(tracing::info_span!(target: TARGET, parent: None, "root_child"));
                    tracing::info_span!(target: "other", "ignored").in_scope(|| {});
                });
                // `outer` is still open (held by `outer` and `_outer_clone`), so if `exit` failed to pop it,
                // `after_exit` would wrongly inherit `outer` as its parent!
                drop(tracing::info_span!(target: TARGET, "after_exit"));
                drop(outer);
                // `_outer_clone` still holds one handle; `outer` must NOT close yet!
                let mid = heard(&collector);
                assert!(
                    !mid.iter().any(|s| s["span"] == "outer"),
                    "cloned span must remain open until last handle drops"
                );
                assert!(
                    !mid.iter().any(|s| s["span"] == "ignored"),
                    "Collector::enabled must filter non-elmdb targets"
                );
                drop(_outer_clone);
            });
            let spans = heard(&collector);
            let by_name = |name: &str| spans.iter().find(|s| s["span"] == name).cloned();
            let outer = by_name("outer").expect("outer closed after clone dropped");
            assert_eq!(outer["dbg_val"], "42");
            let outer_id = outer["id"].as_u64().unwrap();

            // Re-run with a single fresh take to check all parent relationships together.
            let c2 = Arc::new(Collector::new(32));
            tracing::subscriber::with_default(Arc::clone(&c2), || {
                let a = tracing::info_span!(target: TARGET, "a");
                a.in_scope(|| {
                    let b = tracing::info_span!(target: TARGET, "b");
                    b.in_scope(|| {
                        drop(tracing::info_span!(target: TARGET, "inside_b"));
                    });
                    drop(tracing::info_span!(target: TARGET, "after_b"));
                    drop(b);
                });
                // `a` is still open here after leaving `in_scope`; `after_a` must have NO parent.
                drop(tracing::info_span!(target: TARGET, "after_a"));
                drop(a);
            });
            let s2 = heard(&c2);
            let get = |name: &str| s2.iter().find(|s| s["span"] == name).unwrap();
            let a_id = get("a")["id"].as_u64().unwrap();
            let b_id = get("b")["id"].as_u64().unwrap();
            assert_eq!(get("inside_b")["parent"], "b");
            assert_eq!(get("inside_b")["parent_id"], b_id);
            assert_eq!(get("after_b")["parent"], "a");
            assert_eq!(get("after_b")["parent_id"], a_id);
            assert!(get("after_a").get("parent").is_none(), "after exiting still-open `a`, `after_a` must be root");
            assert!(outer_id >= 1);

            // 2. Two collectors on the same thread must not cross-link parent IDs.
            let c_first = Arc::new(Collector::new(16));
            let c_second = Arc::new(Collector::new(16));
            tracing::subscriber::with_default(Arc::clone(&c_first), || {
                let first = tracing::info_span!(target: TARGET, "first");
                first.in_scope(|| {
                    tracing::subscriber::with_default(Arc::clone(&c_second), || {
                        drop(tracing::info_span!(target: TARGET, "second_root"));
                    });
                });
            });
            let second_spans = heard(&c_second);
            assert_eq!(second_spans.len(), 1);
            assert!(second_spans[0].get("parent").is_none(), "must not inherit parent from a different collector");

            // 3. Capacity overflow and `kept == 0`.
            let bounded = Arc::new(Collector::new(2));
            tracing::subscriber::with_default(Arc::clone(&bounded), || {
                let outer = Op::transact(true);
                outer.in_scope(|| {
                    let inner = Op::write(true);
                    let _ = inner.ended(Err::<(), _>(ElmdbError::new(ErrorCode::UnknownIndex, "missing")));
                });
                let _ = outer.ended(Ok(()));
                let third = Op::rebuild(false);
                third.record_rebuild_target("Doc", "tags");
                let _ = third.ended(Ok(()));
            });
            let taken = bounded.take();
            assert_eq!(taken.dropped, 1);
            assert_eq!(taken.spans.len(), 2);
            let parsed: Vec<Value> = taken.spans.iter().map(|s| serde_json::from_str(s).unwrap()).collect();
            assert_eq!(parsed[0]["span"], names::TRANSACT);
            assert_eq!(parsed[0][names::OUTCOME], "durable");
            assert_eq!(parsed[1]["span"], names::REBUILD);
            assert_eq!(parsed[1]["entity_type"], "Doc");
            assert_eq!(parsed[1]["index"], "tags");
            assert_eq!(parsed[1][names::OUTCOME], "committed");

            let zero = Arc::new(Collector::new(0));
            tracing::subscriber::with_default(Arc::clone(&zero), || {
                let _ = Op::write(false).ended(Ok(()));
            });
            let taken_zero = zero.take();
            assert_eq!(taken_zero.spans.len(), 0);
            assert_eq!(taken_zero.dropped, 1);
        }
    }
}
