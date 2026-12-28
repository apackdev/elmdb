//! What a page holds, in which order, and what it costs to find.

use super::super::score::tests::{Docs, held, value_index};
use super::*;
use elmdb_engine::{RawFieldKind, RawIndexKind};
use elmdb_storage::{KvBytes, StorageError};
use std::cell::RefCell;

type Stored<T> = std::result::Result<T, StorageError>;

fn int(value: i64) -> CanonicalValue {
    CanonicalValue::Int(value)
}

fn text(value: &str) -> CanonicalValue {
    CanonicalValue::String(value.into())
}

fn by(field: FieldId, dir: OrderDir) -> OrderSpec {
    OrderSpec::Field { field, dir, locale: None }
}

fn page(input: LogicalNode, order: OrderSpec, after: Option<Cursor>, limit: Option<u64>) -> LogicalNode {
    LogicalNode::OrderSlice { input: Box::new(input), order, after, limit }
}

fn ids(terminal: LogicalNode) -> LogicalPlan {
    LogicalPlan::new(LogicalNode::Terminal { input: Box::new(terminal), terminal: TerminalSpec::Ids })
}

#[test]
fn a_page_holds_what_comes_after_its_cursor() {
    let docs = Docs::new([("at", RawFieldKind::Integer)], []);
    let keys = docs.add([-2, -1, -2, 0, -1].map(|at| [("at", int(at))]));
    let field = docs.field("at");
    // Each halves for every millisecond before 0.
    let scores = [0.25, 0.5, 0.25, 1.0, 0.5];
    let input = LogicalNode::Score {
        input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys([3, 1, 4, 0, 2].map(|n| keys[n]).into()))),
        spec: ScoreSpec::RecencyDecay { field, now_ms: 0, half_life_ms: 1.0 },
    };
    use OrderDir::{Asc, Desc};
    for (order, expected) in [
        (OrderSpec::EntityKey(Asc), [0, 1, 2, 3, 4]),
        (OrderSpec::EntityKey(Desc), [4, 3, 2, 1, 0]),
        (OrderSpec::ExternalId(Asc), [0, 1, 2, 3, 4]),
        (OrderSpec::ExternalId(Desc), [4, 3, 2, 1, 0]),
        // Equal values keep the order of their keys, or its reverse.
        (by(field, Asc), [0, 2, 1, 4, 3]),
        (by(field, Desc), [3, 4, 1, 2, 0]),
        // Equal scores are in the order of their keys either way.
        (OrderSpec::Score(Asc), [0, 2, 1, 4, 3]),
        (OrderSpec::Score(Desc), [3, 1, 4, 0, 2]),
    ] {
        let at = |n: usize| match order {
            OrderSpec::EntityKey(_) => Cursor::EntityKey(keys[n]),
            OrderSpec::ExternalId(_) => Cursor::Field { value: text(&format!("doc{n:04}")), key: keys[n] },
            OrderSpec::Score(_) => Cursor::Score { score: scores[n], key: keys[n] },
            _ => Cursor::Field { value: int([-2, -1, -2, 0, -1][n]), key: keys[n] },
        };
        for start in 0..=expected.len() {
            let after = start.checked_sub(1).map(|last| at(expected[last]));
            for limit in [None, Some(2), Some(5)] {
                let rest = expected[start..].iter().map(|&n| keys[n]);
                let expected = QueryResult::Ids(rest.take(limit.unwrap_or(5) as usize).collect());
                for mode in [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan] {
                    let page = page(input.clone(), order.clone(), after.clone(), limit);
                    let output = docs.try_run(page, TerminalSpec::Ids, mode).unwrap();
                    assert_eq!(output.result, expected, "{order:?} after {after:?} up to {limit:?} {mode:?}");
                }
            }
        }
    }
}

/// A page may end between two of the same ID. The next one goes on with the rest of them.
#[test]
fn pages_of_repeated_ids_leave_none_out_and_give_none_twice() {
    let docs = Docs::new([("at", RawFieldKind::Integer)], []);
    let keys = docs.add([1, 2, 3].map(|at| [("at", int(at))]));
    let given = [1, 0, 1, 2, 1, 0, 1, 2, 1].map(|n| keys[n]);
    let mut ascending = given;
    ascending.sort_unstable();
    let mut descending = ascending;
    descending.reverse();
    let at = docs.field("at");
    for (order, expected) in [
        (OrderSpec::EntityKey(OrderDir::Asc), ascending),
        (OrderSpec::EntityKey(OrderDir::Desc), descending),
        (by(at, OrderDir::Asc), ascending),
        (by(at, OrderDir::Desc), descending),
    ] {
        for (size, mode) in [1, 2, 3, 4]
            .into_iter()
            .flat_map(|size| [ExecMode::Optimized, ExecMode::ForceUnoptimizedScan].map(|mode| (size, mode)))
        {
            let mut after = None;
            for chunk in expected.chunks(size) {
                let input = LogicalNode::Source(SourceSpec::LiteralKeys(given.into()));
                let page = page(input, order.clone(), after.take(), Some(size as u64));
                let output = docs.try_run(page, TerminalSpec::Ids, mode).unwrap();
                assert_eq!(output.result, QueryResult::Ids(chunk.into()), "{order:?} by {size} {mode:?}");
                after = output.next_cursor;
            }
        }
    }
}

#[test]
fn a_full_sort_charges_for_every_value_it_compares() {
    let docs = Docs::new([("at", RawFieldKind::Integer), ("title", RawFieldKind::String)], []);
    docs.add(["", "four", "sixteen letters."].map(|title| [("at", int(1)), ("title", text(title))]));
    let sorted = |order| {
        held(&docs.try_run(page(docs.all(), order, None, None), TerminalSpec::Count, ExecMode::Optimized).unwrap())
    };
    let keys = sorted(OrderSpec::Score(OrderDir::Asc));
    // Two positions are for the sort.
    let entry = size_of::<EntityKey>() + size_of::<f64>() + 8 + 2 * size_of::<usize>();
    // A number takes 16 bytes. A string takes 24 and its letters.
    assert_eq!(sorted(by(docs.field("at"), OrderDir::Asc)), keys + 3 * (entry + 16));
    assert_eq!(sorted(by(docs.field("title"), OrderDir::Asc)), keys + 3 * (entry + 24) + 4 + 16);
}

/// A snapshot that notes the part of an index each count is for, or cannot count at all.
struct Counting<'a, R> {
    txn: &'a R,
    able: bool,
    counted: RefCell<Vec<Vec<u8>>>,
}

impl<R: KvRead> KvRead for Counting<'_, R> {
    type Cursor<'c>
        = R::Cursor<'c>
    where
        Self: 'c;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Stored<Option<KvBytes<'_>>> {
        self.txn.get(db, key)
    }

    fn cursor(&self, db: SubDbHandle) -> Stored<Self::Cursor<'_>> {
        self.txn.cursor(db)
    }

    fn entries(&self, db: SubDbHandle) -> Stored<u64> {
        self.txn.entries(db)
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Stored<Option<u64>> {
        let (Bound::Included(first) | Bound::Excluded(first)) = start else { panic!("a count of a whole tree") };
        self.counted.borrow_mut().push(first.to_vec());
        if self.able { self.txn.count_in(db, start, end) } else { Ok(None) }
    }

    fn txnid(&self) -> u64 {
        self.txn.txnid()
    }

    fn is_read_only(&self) -> bool {
        self.txn.is_read_only()
    }

    fn open_subdb_existing(&self, name: &str, flags: elmdb_storage::DbFlags) -> Stored<Option<SubDbHandle>> {
        self.txn.open_subdb_existing(name, flags)
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Stored<bool> {
        self.txn.is_integer_key(db)
    }
}

/// Documents without a title come first, and are a part of their own in the index.
#[test]
fn an_offset_uses_the_index_if_the_part_it_starts_in_can_be_counted() {
    let docs = Docs::new(
        [("title", RawFieldKind::String)],
        [("titles", RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: true })],
    );
    let untitled = docs.add([[], []]);
    let titled = docs.add(["b", "a", "c"].map(|title| [("title", text(title))]));
    let ascending = [untitled[0], untitled[1], titled[1], titled[0], titled[2]];
    let descending = ascending.map(|key| key).into_iter().rev().collect::<Vec<_>>();
    for (dir, expected, part) in
        [(OrderDir::Asc, &ascending[..], order::TAG_MISSING), (OrderDir::Desc, &descending[..], order::TAG_ORDER)]
    {
        let order = OrderSpec::Field { field: docs.field("title"), dir, locale: Some("en".into()) };
        for offset in 0..=expected.len() {
            for able in [true, false] {
                let plan = ids(page(docs.all(), order.clone(), Some(Cursor::Offset(offset as u64)), Some(2)));
                let (output, counted) = docs
                    .engine
                    .with_read_pinned(|txn, schema| {
                        let txn = Counting { txn, able, counted: RefCell::default() };
                        let output = docs.queries.execute_with_dbs(
                            &txn,
                            docs.engine.dbs(),
                            schema,
                            &plan,
                            ExecBudgets::default(),
                            &mut NoopReadRecorder,
                            ExecMode::Optimized,
                        )?;
                        Ok((output, txn.counted.into_inner()))
                    })
                    .unwrap();
                let rest = expected[offset..].iter().copied().take(2).collect();
                assert_eq!(output.result, QueryResult::Ids(rest), "{dir:?} from {offset}, able to count: {able}");
                assert_eq!(output.explain.order_pushdown.is_some(), offset == 0 || able, "{dir:?} from {offset}");
                assert_eq!(counted.is_empty(), offset == 0);
                assert!(counted.iter().all(|start| start == &[part]), "{dir:?} from {offset} counted {counted:?}");
            }
        }
    }
}

/// 100 documents in the order of `at`, of which those that `open` picks are open.
fn tasks(open: impl Fn(i64) -> bool) -> (Docs, Vec<EntityKey>) {
    let docs = Docs::new(
        [("at", RawFieldKind::Integer), ("state", RawFieldKind::String)],
        [("ats", value_index("at")), ("states", value_index("state"))],
    );
    let state = |at| text(if open(at) { "open" } else { "done" });
    let keys = docs.add((0..100).map(|at| [("at", int(at)), ("state", state(at))]));
    (docs, keys)
}

fn first_open(docs: &Docs, after: Option<Cursor>, limit: u64, terminal: TerminalSpec) -> QueryOutput {
    let open =
        LogicalNode::Filter { input: Box::new(docs.all()), expr: FilterExpr::Eq(docs.field("state"), text("open")) };
    docs.run(page(open, by(docs.field("at"), OrderDir::Asc), after, Some(limit)), terminal)
}

/// With 60 of 100 documents open, the first open one is looked for in twice as many documents each time,
/// from 2 up to 30 in all.
#[test]
fn a_probe_looks_through_twice_as_many_documents_each_time() {
    for (first, batches) in [(0, 1), (1, 1), (2, 2), (5, 2), (6, 3), (13, 3), (14, 4), (29, 4)] {
        let (docs, keys) = tasks(|at| at == first || at > 40);
        let output = first_open(&docs, None, 1, TerminalSpec::Ids);
        assert_eq!(output.result, QueryResult::Ids(vec![keys[first as usize]]));
        assert_eq!(output.explain.access_path, "ValueIndex(ats)");
        // The page itself is a batch, and its cursor needs the value of its last document.
        let looked_at = first as u64 + 1;
        assert_eq!((output.explain.batches_pulled, output.explain.rows_scanned), (batches + 1, looked_at + 1));
    }
}

#[test]
fn a_probe_with_nothing_left_to_look_at_pulls_no_batch() {
    let (docs, keys) = tasks(|at| at >= 40);
    let last = Cursor::Field { value: int(99), key: keys[99] };
    let output = first_open(&docs, Some(last), 1, TerminalSpec::Ids);
    assert_eq!(output.result, QueryResult::Ids(vec![]));
    assert_eq!(output.explain.access_path, "ValueIndex(ats)");
    assert_eq!((output.explain.batches_pulled, output.explain.rows_scanned), (0, 0));
}

#[test]
fn a_probe_that_gives_up_holds_nothing_of_what_it_found() {
    // The second of two open documents comes after the 30 that are looked at.
    let [some, none] = [5, 40].map(|first| {
        let (docs, keys) = tasks(|at| at == first || at > 40);
        let output = first_open(&docs, None, 2, TerminalSpec::Ids);
        assert_eq!(output.result, QueryResult::Ids(vec![keys[first as usize], keys[41]]));
        assert_eq!(output.explain.access_path, "ValueIndex(states)");
        held(&output)
    });
    assert_eq!(some, none);
}

/// The last document of a watched page is remembered with its value, which the index already gave.
#[test]
fn a_watched_page_of_an_index_reads_no_document() {
    #[derive(Default)]
    struct Boundary(Vec<(CanonicalValue, EntityKey)>);
    impl QueryReadRecorder for Boundary {
        fn record_topk_watermark(
            &mut self,
            _: TypeId,
            _: FieldId,
            _: OrderDir,
            value: &CanonicalValue,
            key: EntityKey,
        ) {
            self.0.push((value.clone(), key));
        }
    }

    let docs = Docs::new([("at", RawFieldKind::Integer)], [("ats", value_index("at"))]);
    let keys = docs.add([30, 10, 20].map(|at| [("at", int(at))]));
    for (dir, found, last) in [(OrderDir::Asc, [keys[1], keys[2]], 20), (OrderDir::Desc, [keys[0], keys[2]], 20)] {
        let plan = ids(page(docs.all(), by(docs.field("at"), dir), None, Some(2)));
        let mut boundary = Boundary::default();
        let output = docs.queries.execute_tracked(&docs.engine, &plan, ExecBudgets::default(), &mut boundary).unwrap();
        assert_eq!(output.result, QueryResult::Ids(found.into()));
        assert_eq!(boundary.0, [(int(last), found[1])]);
        assert_eq!(output.explain.rows_scanned, 0);
    }
}

#[test]
fn positions_are_sorted_as_the_standard_sort_does_it() {
    use std::cell::Cell;
    let mut rng = elmdb_sim::SimRng::seeded(7);
    let run = SORT_RUN;
    for len in [0, 1, 2, run - 1, run, run + 1, 2 * run, 2 * run + 1, 3 * run, 5 * run + 7, 8 * run] {
        for values in [3, len as u64 + 1] {
            let values: Vec<u64> = (0..len).map(|_| rng.next_u64() % values).collect();
            let mut expected: Vec<usize> = (0..len).collect();
            expected.sort_by_key(|&at| values[at]);
            let sorted = sorted_positions(len, |a, b| values[a].cmp(&values[b]), || Ok(())).unwrap();
            assert_eq!(sorted, expected, "{len}");
        }
        // Each row is compared with its neighbour, and once more for each merge.
        let compared = Cell::new(0);
        let count = |a: usize, b: usize| {
            compared.set(compared.get() + 1);
            a.cmp(&b)
        };
        let sorted = sorted_positions(len, count, || Ok(())).unwrap();
        assert!(sorted.into_iter().eq(0..len));
        assert!(compared.get() <= len, "{} comparisons of {len} sorted rows", compared.get());
    }
}

#[test]
fn a_sort_looks_for_a_cancel_once_a_run() {
    let looks = |len: usize| {
        let looks = std::cell::Cell::new(0);
        let look = || {
            looks.set(looks.get() + 1);
            Ok(())
        };
        assert!(sorted_positions(len, |a, b| b.cmp(&a), look).unwrap().into_iter().eq((0..len).rev()));
        looks.get()
    };
    // Each run once, then each pair of them, then each run that a pair puts in order row by row.
    assert_eq!(looks(SORT_RUN), 1);
    assert_eq!(looks(2 * SORT_RUN), 2 + 1 + 1);
    assert_eq!(looks(4 * SORT_RUN), 4 + (2 + 2) + (1 + 2));
}

#[test]
fn a_cancelled_sort_stops_within_a_run() {
    use std::cell::Cell;
    let len = 16 * SORT_RUN;
    let mix = |at: usize| at.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(17);
    let compared = Cell::new(0usize);
    let sort = |cancel_at: usize| {
        compared.set(0);
        sorted_positions(
            len,
            |a, b| {
                compared.set(compared.get() + 1);
                mix(a).cmp(&mix(b))
            },
            || match compared.get() >= cancel_at {
                true => Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled")),
                false => Ok(()),
            },
        )
    };
    sort(usize::MAX).unwrap();
    let all = compared.get();
    for part in 0..20 {
        let cancel_at = all * part / 20;
        assert_eq!(sort(cancel_at).unwrap_err().code, ErrorCode::Cancelled);
        // Sorting a run of 256 takes about 8 comparisons for each of its rows.
        assert!(compared.get() - cancel_at <= 10 * SORT_RUN, "{} after {cancel_at}", compared.get());
    }
}

/// Rows of a filter may be far more than a page holds. What the page returns decides whose IDs are kept.
#[test]
fn a_page_of_ids_fits_where_a_page_of_rows_does() {
    let docs = Docs::new(
        [("at", RawFieldKind::Integer), ("state", RawFieldKind::String), ("title", RawFieldKind::String)],
        [("states", value_index("state")), ("titles", value_index("title"))],
    );
    let many = 6000;
    let keys = docs.add((0..many).map(|at| {
        [("at", int(many - at)), ("state", text(["open", "done"][at as usize % 8 / 7])), ("title", text("label"))]
    }));
    let open = |expr| LogicalNode::Filter { input: Box::new(docs.all()), expr };
    let state = docs.field("state");
    let filters = [
        FilterExpr::Eq(state, text("open")),
        FilterExpr::In(state, vec![text("open"), text("absent")]),
        FilterExpr::Range { field: state, low: Some((text("e"), true)), high: None },
        FilterExpr::StartsWith(state, "op".into()),
    ];
    let score = ScoreSpec::FuzzyLabel { field: docs.field("title"), query: "label".into(), max_distance: 0 };
    let scored = LogicalNode::Score { input: Box::new(docs.all()), spec: score };
    use OrderDir::{Asc, Desc};
    let orders = [OrderSpec::EntityKey(Desc), OrderSpec::EntityKey(Asc), by(docs.field("at"), Asc)];
    let mut pages: Vec<LogicalNode> = Vec::new();
    for filter in &filters {
        for order in &orders {
            pages.push(page(open(filter.clone()), order.clone(), None, Some(3)));
        }
    }
    pages.push(page(scored, OrderSpec::Score(Desc), None, Some(3)));
    for input in pages {
        let run = |terminal, max_heap_bytes| {
            let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(input.clone()), terminal });
            let budgets = ExecBudgets { max_heap_bytes, ..ExecBudgets::default() };
            docs.queries.execute_with_mode(&docs.engine, &plan, budgets, ExecMode::Optimized)
        };
        let whole = run(TerminalSpec::Ids, DEFAULT_MAX_HEAP_BYTES).unwrap();
        assert!(
            matches!(&whole.result, QueryResult::Ids(ids) if ids.len() == 3 && ids.iter().all(|id| keys.contains(id)))
        );
        // IDs of all rows would take 48 bytes and their text for each.
        let little = many as usize * 45;
        let output = run(TerminalSpec::Ids, little).unwrap_or_else(|e| panic!("{e:?}: {input:?}"));
        assert_eq!(output.result, whole.result);
        assert!(output.resolved_ext_ids.len() <= PAGE_EXT_IDS);
    }
}

/// The filter's index gives the IDs of a page, unless far more rows match than the page returns.
#[test]
fn a_page_has_its_ids_from_the_index_unless_many_more_rows_match() {
    let docs =
        Docs::new([("at", RawFieldKind::Integer), ("state", RawFieldKind::String)], [("states", value_index("state"))]);
    let keys = docs.add((0..PAGE_EXT_IDS as i64 + 10).map(|at| [("at", int(at)), ("state", text("open"))]));
    let open =
        LogicalNode::Filter { input: Box::new(docs.all()), expr: FilterExpr::Eq(docs.field("state"), text("open")) };
    let ids_of = |rows: u64, dir| {
        let output = docs.run(page(open.clone(), by(docs.field("at"), dir), None, Some(rows)), TerminalSpec::Ids);
        let QueryResult::Ids(found) = &output.result else { panic!() };
        let known = found.iter().filter(|key| output.resolved_ext_ids.contains_key(key)).count();
        (found.len(), known, output.resolved_ext_ids.len())
    };
    // The page of the greatest numbers ends the rows that the index has.
    assert_eq!(ids_of(5, OrderDir::Asc), (5, 5, PAGE_EXT_IDS));
    assert_eq!(ids_of(5, OrderDir::Desc), (5, 0, PAGE_EXT_IDS));
    // Eight for each row that the page may return.
    let rows = PAGE_EXT_IDS as u64 / 8 + 2;
    assert_eq!(ids_of(rows, OrderDir::Desc), (rows as usize, rows as usize, keys.len()));
    // Without a limit every row is part of the answer.
    let all = docs.run(open.clone(), TerminalSpec::Ids);
    assert_eq!(all.resolved_ext_ids.len(), keys.len());
}

#[test]
fn a_heap_holds_the_page_and_what_its_offset_skips() {
    let largest = TOP_K_HEAP_THRESHOLD as u64;
    let fits = |offset: Option<u64>, limit| fits_top_k_heap(offset.map(Cursor::Offset).as_ref(), limit);
    assert!(fits(None, Some(largest)) && !fits(None, Some(largest + 1)) && !fits(None, None));
    assert!(fits(Some(1), Some(largest - 1)) && !fits(Some(1), Some(largest)));
    assert!(!fits(Some(u64::MAX), Some(1)) && !fits(Some(1), None));
    // A place in the order skips nothing.
    assert!(fits_top_k_heap(Some(&Cursor::EntityKey(EntityKey(7))), Some(largest)));

    let docs = Docs::new([("at", RawFieldKind::Integer)], []);
    docs.add([5, 1, 4, 2, 3].map(|at| [("at", int(at))]));
    let source = LogicalNode::Source(SourceSpec::Type { type_id: docs.type_id, include_trashed: false });
    let sorted_by = |offset, limit| {
        let order =
            page(source.clone(), by(docs.field("at"), OrderDir::Asc), Some(Cursor::Offset(offset)), Some(limit));
        docs.run(order, TerminalSpec::Ids).explain.pushed_filters
    };
    // Plans are cached by shape, so the same one runs first with an offset that fits and then with one that does not.
    assert_eq!(sorted_by(1, 2), ["TopKHeap"]);
    assert!(sorted_by(largest, 2).is_empty());
    assert_eq!(sorted_by(2, 2), ["TopKHeap"]);
}
