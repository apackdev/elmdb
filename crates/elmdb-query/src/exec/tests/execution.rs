//! What each operator answers, reads, records and charges, one behaviour at a time.

use std::cell::RefCell;

use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_sim::{SimClock, SimKvStore};
use elmdb_storage::StorageError;
use elmdb_wire::{CanonicalValue as V, EntityTarget, WireOp};

use super::*;

type Snapshot<'a> = <SimKvStore as KvStore>::RoTxn<'a>;

struct Fixture {
    eng: Engine<SimKvStore, SimClock>,
    qe: QueryEngine,
}

impl Fixture {
    fn new<const N: usize>(types: [(&str, RawType); N]) -> Self {
        let registry = ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange);
        let eng =
            Engine::open_with_projections(SimKvStore::default(), SimClock::new(1), Arc::new(registry) as _).unwrap();
        let types = types.into_iter().map(|(name, ty)| (name.to_owned(), ty)).collect();
        let relations = [("LINK".to_owned(), Default::default())].into();
        eng.set_schema(&RawSchema { types, relations }).unwrap();
        Self { eng, qe: QueryEngine::default() }
    }

    fn apply(&self, ops: impl IntoIterator<Item = WireOp>) {
        self.eng.execute_batch(&ops.into_iter().collect::<Vec<_>>()).unwrap();
    }

    fn key(&self, id: &str) -> EntityKey {
        self.eng.get_row(id).unwrap().unwrap().key
    }

    fn keys<const N: usize>(&self, ids: [&str; N]) -> Vec<EntityKey> {
        ids.map(|id| self.key(id)).to_vec()
    }

    fn type_id(&self, name: &str) -> TypeId {
        self.eng.schema().type_by_name(name).unwrap().id
    }

    fn field(&self, name: &str) -> FieldId {
        self.eng.schema().type_by_name("Item").unwrap().field_by_name(name).unwrap().id
    }

    fn index(&self, name: &str) -> IndexId {
        self.eng.schema().indexes.iter().find(|def| def.name == name).unwrap().id
    }

    fn items(&self) -> LogicalNode {
        LogicalNode::Source(SourceSpec::Type { type_id: self.type_id("Item"), include_trashed: false })
    }

    fn items_where(&self, expr: FilterExpr) -> LogicalNode {
        LogicalNode::Filter { input: Box::new(self.items()), expr }
    }

    fn rows(&self, fields: &[&str]) -> TerminalSpec {
        TerminalSpec::Rows { fields: Some(self.mask(fields)), preview_fields: BTreeMap::new() }
    }

    fn mask(&self, fields: &[&str]) -> FieldMask {
        let mut mask = FieldMask::empty();
        fields.iter().for_each(|name| mask.insert(self.field(name)));
        mask
    }

    fn run(&self, input: LogicalNode, terminal: TerminalSpec) -> QueryOutput {
        self.qe.execute(&self.eng, &plan(input, terminal), ExecBudgets::default()).unwrap()
    }

    /// The answer, what it depends on, and how often each tree was read for it.
    fn observe(&self, input: LogicalNode, terminal: TerminalSpec) -> (QueryOutput, Vec<Dependency>, Reads) {
        let (txn, schema) = self.eng.begin_read_pinned().unwrap();
        let spy = Spy::new(&txn);
        let mut recorder = Recorder::default();
        let plan = plan(input, terminal);
        let out =
            self.qe.execute_in_txn(&self.eng, &spy, &schema, &plan, ExecBudgets::default(), &mut recorder).unwrap();
        (out, recorder.0, spy.reads.into_inner())
    }

    fn reads(&self, input: LogicalNode, terminal: TerminalSpec) -> (QueryOutput, Reads) {
        let (txn, schema) = self.eng.begin_read_pinned().unwrap();
        let spy = Spy::new(&txn);
        let plan = plan(input, terminal);
        let budgets = ExecBudgets::default();
        let out = self.qe.execute_in_txn(&self.eng, &spy, &schema, &plan, budgets, &mut NoopReadRecorder).unwrap();
        (out, spy.reads.into_inner())
    }

    fn with_ctx<T>(&self, test: impl FnOnce(&mut ExecCtx<'_, Snapshot<'_>>) -> T) -> T {
        let (txn, schema) = self.eng.begin_read_pinned().unwrap();
        test(&mut ExecCtx {
            txn: &txn,
            dbs: self.eng.dbs(),
            schema: &schema,
            scope: None,
            recorder: &mut NoopReadRecorder,
            budgets: ExecBudgets::default(),
            collators: &CollatorCache::default(),
            csr_cache: None,
            meta_cache: None,
            force_unoptimized: false,
            heap_used: 0,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            resolved_ext_ids: FxHashMap::default(),
            ext_ids: Default::default(),
            cache_raw_rows: false,
            regex_cache: FxHashMap::default(),
            cached_strategy: None,
            order_plan_consumed: false,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
            explain: ExplainPlan::default(),
        })
    }
}

/// Point reads and scans of each tree.
#[derive(Debug, Default)]
struct Reads {
    gets: BTreeMap<SubDbHandle, usize>,
    scans: BTreeMap<SubDbHandle, usize>,
}

impl Reads {
    fn gets_of(&self, db: SubDbHandle) -> usize {
        self.gets.get(&db).copied().unwrap_or(0)
    }

    fn scans_of(&self, db: SubDbHandle) -> usize {
        self.scans.get(&db).copied().unwrap_or(0)
    }
}

/// A snapshot that counts how it is read, and can say something else about itself.
struct Spy<'a, R> {
    inner: &'a R,
    reads: RefCell<Reads>,
    read_only: bool,
    tracks_reads: bool,
    txnid: u64,
}

impl<'a, R: KvRead> Spy<'a, R> {
    fn new(inner: &'a R) -> Self {
        let (read_only, tracks_reads, txnid) = (inner.is_read_only(), inner.tracks_reads(), inner.txnid());
        Self { inner, reads: RefCell::default(), read_only, tracks_reads, txnid }
    }
}

impl<R: KvRead> KvRead for Spy<'_, R> {
    type Cursor<'b>
        = R::Cursor<'b>
    where
        Self: 'b;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
        *self.reads.borrow_mut().gets.entry(db).or_default() += 1;
        self.inner.get(db, key)
    }

    fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        *self.reads.borrow_mut().scans.entry(db).or_default() += 1;
        self.inner.cursor(db)
    }

    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        self.inner.entries(db)
    }

    fn open_subdb_existing(
        &self,
        name: &str,
        flags: DbFlags,
    ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
        self.inner.open_subdb_existing(name, flags)
    }

    fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
        self.inner.is_integer_key(db)
    }

    fn txnid(&self) -> u64 {
        self.txnid
    }

    fn is_read_only(&self) -> bool {
        self.read_only
    }

    fn tracks_reads(&self) -> bool {
        self.tracks_reads
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Dependency {
    /// Every row with this value, by its hash.
    Value(IndexId, u64),
    /// Every entry of the index between two keys.
    Range(IndexId, Vec<u8>, Vec<u8>),
    /// Every row before the last one of a page.
    Page(FieldId, OrderDir, V, EntityKey),
}

impl Dependency {
    fn range_holds(&self, id: IndexId, values: &[&V]) -> bool {
        let entry = value::main_key_prefix(&value::encode_compound_values(values).payload);
        matches!(self, Self::Range(index, low, high) if *index == id && *low <= entry && entry < *high)
    }
}

#[derive(Default)]
struct Recorder(Vec<Dependency>);

impl QueryReadRecorder for Recorder {
    fn record_indexed_eq(&mut self, id: IndexId, hash: u64) {
        self.0.push(Dependency::Value(id, hash));
    }

    fn record_subdb_range(&mut self, id: IndexId, low: &[u8], high: &[u8]) {
        self.0.push(Dependency::Range(id, low.to_vec(), high.to_vec()));
    }

    fn record_topk_watermark(&mut self, _: TypeId, field: FieldId, dir: OrderDir, value: &V, key: EntityKey) {
        self.0.push(Dependency::Page(field, dir, value.clone(), key));
    }
}

/// A type whose fields can be left out but hold no null.
fn item<const F: usize, const I: usize>(fields: [(&str, RawFieldKind); F], indexes: [(&str, RawIndex); I]) -> RawType {
    let field = |kind| RawField { kind, optional: true, nullable: false };
    RawType {
        fields: fields.into_iter().map(|(name, kind)| (name.to_owned(), field(kind))).collect(),
        indexes: indexes.into_iter().map(|(name, index)| (name.to_owned(), index)).collect(),
        ..Default::default()
    }
}

/// An index that stores each row's ID, and the values of `include`.
fn index(fields: &[&str], include: &[&str]) -> RawIndex {
    let names = |names: &[&str]| names.iter().map(|&name| name.to_owned()).collect();
    RawIndex {
        kind: RawIndexKind::Value {
            fields: names(fields),
            unique: false,
            store_ext_id: true,
            include: names(include),
            preview_field: None,
        },
    }
}

fn bare_index(fields: &[&str]) -> RawIndex {
    let mut bare = index(fields, &[]);
    if let RawIndexKind::Value { store_ext_id, .. } = &mut bare.kind {
        *store_ext_id = false;
    }
    bare
}

fn create<'a>(ty: &str, id: &str, fields: impl IntoIterator<Item = (&'a str, V)>) -> WireOp {
    let fields = fields.into_iter().map(|(name, value)| (name.to_owned(), value)).collect();
    WireOp::Create { type_name: ty.to_owned(), external_id: Some(id.to_owned()), fields }
}

fn trash(id: &str) -> WireOp {
    WireOp::Trash { target: EntityTarget::ExternalId(id.to_owned()) }
}

fn link(from: &str, to: &str) -> WireOp {
    let [source, target] = [from, to].map(|id| EntityTarget::ExternalId(id.to_owned()));
    WireOp::Link { source, target, rel_kind: "LINK".to_owned(), weight: None, info: None }
}

fn text(s: &str) -> V {
    V::String(s.to_owned())
}

fn plan(input: LogicalNode, terminal: TerminalSpec) -> LogicalPlan {
    LogicalPlan::new(LogicalNode::Terminal { input: Box::new(input), terminal })
}

fn literal(keys: Vec<EntityKey>) -> LogicalNode {
    LogicalNode::Source(SourceSpec::LiteralKeys(keys))
}

fn slice(input: LogicalNode, order: OrderSpec, after: Option<Cursor>, limit: Option<u64>) -> LogicalNode {
    LogicalNode::OrderSlice { input: Box::new(input), order, after, limit }
}

fn by(field: FieldId, dir: OrderDir) -> OrderSpec {
    OrderSpec::Field { field, dir, locale: None }
}

fn rows_of(out: QueryOutput) -> Vec<ProjectedRow> {
    let QueryResult::Rows(rows) = out.result else { panic!("expected rows") };
    rows
}

fn heap_of(out: &QueryOutput) -> usize {
    DEFAULT_MAX_HEAP_BYTES - out.remaining_heap_bytes
}

// Rows answered by an index alone.

/// Every index here could find the rows. One of them holds what is asked for and nothing more.
#[test]
fn covering_rows_come_from_the_narrowest_index_that_holds_them() {
    use RawFieldKind::String;
    let fx = Fixture::new([(
        "Item",
        item(
            [("k", String), ("v", String), ("w", String), ("x", String)],
            [
                ("a_longer_key", index(&["k", "x"], &["v"])),
                ("b_without_v", index(&["k"], &[])),
                ("c_with_w", index(&["k"], &["v", "w"])),
                ("d_exact", index(&["k"], &["v"])),
                ("e_same_as_d", index(&["k"], &["v"])),
            ],
        ),
    )]);
    let row = |id, k| create("Item", id, [("k", text(k)), ("v", text(id)), ("w", text("w")), ("x", text("x"))]);
    fx.apply([row("one", "same"), row("two", "same")]);

    let (k, v) = (fx.field("k"), fx.field("v"));
    let filtered = fx.items_where(FilterExpr::Eq(k, text("same")));
    let ordered = slice(fx.items(), by(k, OrderDir::Asc), None, Some(10));
    for input in [filtered, ordered] {
        let out = fx.run(input, fx.rows(&["v"]));
        assert_eq!(out.explain.chosen_indexes, ["d_exact"]);
        assert_eq!(out.explain.access_path, "ValueIndex(d_exact)");
        assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
        let rows: Vec<_> = rows_of(out).into_iter().map(|row| (row.id, row.fields)).collect();
        assert_eq!(rows, ["one", "two"].map(|id| (id.to_owned(), BTreeMap::from([(v, text(id))]))));
    }
}

/// The page boundary lies inside the group of rows that have no `a`.
#[test]
fn covering_pages_continue_within_the_rows_that_lack_a_field() {
    let fields = [("a", RawFieldKind::String), ("b", RawFieldKind::Int64)];
    let fx = Fixture::new([("Item", item(fields, [("byAB", index(&["a", "b"], &[]))]))]);
    let ids = ["n0", "n1", "n2", "n3", "n4"];
    fx.apply(ids.iter().zip(0..).map(|(id, b)| create("Item", id, [("b", V::Int(b))])));
    fx.apply([create("Item", "other", [("a", text("x")), ("b", V::Int(2))])]);

    let (a, b) = (fx.field("a"), fx.field("b"));
    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let mut after = None;
        let mut pages = Vec::new();
        for _ in 0..4 {
            let page = slice(fx.items_where(FilterExpr::IsNull(a)), by(b, dir), after.take(), Some(2));
            let mut out = fx.run(page, fx.rows(&["b"]));
            assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
            after = out.next_cursor.take();
            pages.push(rows_of(out).into_iter().map(|row| row.id).collect::<Vec<_>>());
        }
        let expected = match dir {
            OrderDir::Asc => [vec!["n0", "n1"], vec!["n2", "n3"], vec!["n4"], vec![]],
            OrderDir::Desc => [vec!["n4", "n3"], vec!["n2", "n1"], vec!["n0"], vec![]],
        };
        assert_eq!(pages, expected);
    }
}

#[test]
fn a_covering_row_has_its_id_whether_or_not_the_index_stores_it() {
    let fields = [("bare", RawFieldKind::Int64), ("full", RawFieldKind::Int64)];
    let indexes = [("byBare", bare_index(&["bare"])), ("byFull", index(&["full"], &[]))];
    let fx = Fixture::new([("Item", item(fields, indexes))]);
    let ids = ["one", "two", "three"];
    fx.apply(ids.map(|id| create("Item", id, [("bare", V::Int(7)), ("full", V::Int(7))])));

    let entities = fx.eng.dbs().entities;
    for (name, primary_reads) in [("bare", ids.len()), ("full", 0)] {
        let field = fx.field(name);
        let (out, reads) = fx.reads(fx.items_where(FilterExpr::Eq(field, V::Int(7))), fx.rows(&[name]));
        assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
        let expected = ids.map(|id| ProjectedRow {
            key: fx.key(id),
            id: id.to_owned(),
            type_id: fx.type_id("Item"),
            trashed: false,
            fields: [(field, V::Int(7))].into(),
            extra: BTreeMap::new(),
        });
        assert_eq!(rows_of(out), expected);
        assert_eq!(reads.gets_of(entities), primary_reads, "{name}");
    }
}

/// A row's undeclared fields are in the row alone, so it is read only when they are asked for and it has some.
#[test]
fn undeclared_fields_are_fetched_for_a_whole_row_and_no_other() {
    let mut ty = item([("k", RawFieldKind::String), ("v", RawFieldKind::Int64)], [("byK", index(&["k"], &["v"]))]);
    ty.additional_fields = true;
    let fx = Fixture::new([("Item", ty)]);
    fx.apply([
        create("Item", "plain", [("k", text("plain")), ("v", V::Int(1))]),
        create("Item", "more", [("k", text("more")), ("v", V::Int(2)), ("note", text("extra"))]),
    ]);

    let whole = || TerminalSpec::Rows { fields: None, preview_fields: BTreeMap::new() };
    let note = BTreeMap::from([("note".to_owned(), text("extra"))]);
    for (id, terminal, extra, primary_reads) in [
        ("plain", whole(), BTreeMap::new(), 0),
        ("more", whole(), note, 1),
        ("plain", fx.rows(&["v"]), BTreeMap::new(), 0),
        ("more", fx.rows(&["v"]), BTreeMap::new(), 0),
    ] {
        let (out, reads) = fx.reads(fx.items_where(FilterExpr::Eq(fx.field("k"), text(id))), terminal.clone());
        assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
        let [row] = rows_of(out).try_into().unwrap();
        assert_eq!((row.id.as_str(), &row.extra), (id, &extra), "{terminal:?}");
        assert_eq!(reads.gets_of(fx.eng.dbs().entities), primary_reads, "{id} {terminal:?}");
    }
}

/// The second row's `body` is too long for the index, and it has undeclared fields. Both come from the row.
#[test]
fn a_covering_row_is_charged_for_every_value_it_holds() {
    let mut ty = item([("tag", RawFieldKind::String), ("body", RawFieldKind::String)], []);
    ty.indexes.insert("byTag".to_owned(), index(&["tag"], &["body"]));
    ty.additional_fields = true;
    let fx = Fixture::new([("Item", ty)]);
    let long = "b".repeat(2_000);
    fx.apply([
        create("Item", "short", [("tag", text("s")), ("body", text("body"))]),
        create("Item", "long", [("tag", text("l")), ("body", text(&long)), ("note", text("hello")), ("n", V::Int(5))]),
    ]);

    // A row costs 64 bytes and its ID, a declared value 16 and an undeclared one 24 and its name. The value
    // itself costs 16 as a number, and 24 and its length as a string.
    let tag = 16 + 24 + 1;
    let short = 64 + "short".len() + tag + (16 + 24 + "body".len());
    let extra = (24 + "note".len() + 24 + "hello".len()) + (24 + "n".len() + 16);
    let full = 64 + "long".len() + tag + (16 + 24 + long.len()) + extra;
    for (value, bytes) in [("s", short), ("l", full)] {
        let input = fx.items_where(FilterExpr::Eq(fx.field("tag"), text(value)));
        let out = fx.run(input, TerminalSpec::Rows { fields: None, preview_fields: BTreeMap::new() });
        assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
        assert_eq!(heap_of(&out), bytes, "{value}");
    }
}

#[test]
fn a_watched_page_takes_its_last_value_from_the_index() {
    let fx = Fixture::new([("Item", item([("k", RawFieldKind::Int64)], [("byK", index(&["k"], &[]))]))]);
    fx.apply(["one", "two", "three"].iter().zip(1..).map(|(id, k)| create("Item", id, [("k", V::Int(k))])));

    let k = fx.field("k");
    // The middle row ends a page of two from either side.
    for dir in [OrderDir::Asc, OrderDir::Desc] {
        let (out, dependencies, reads) = fx.observe(slice(fx.items(), by(k, dir), None, Some(2)), fx.rows(&["k"]));
        assert!(out.explain.pushed_filters.iter().any(|step| step == "CoveringRows"));
        assert_eq!(out.explain.rows_scanned, 2);
        assert_eq!(dependencies, [Dependency::Page(k, dir, V::Int(2), fx.key("two"))]);
        assert_eq!(reads.gets_of(fx.eng.dbs().entities), 0);
    }
}

// What an execution keeps in memory.

#[test]
fn raw_rows_are_kept_within_a_size_a_count_and_half_the_budget() {
    let fx = Fixture::new([("Item", item([], []))]);
    let kept = |rows: Vec<Vec<u8>>, max_heap_bytes| {
        fx.with_ctx(|ctx| {
            ctx.cache_raw_rows = true;
            ctx.budgets.max_heap_bytes = max_heap_bytes;
            for (key, raw) in (1..).map(EntityKey).zip(rows) {
                ctx.cache_raw_row(key, raw.into());
            }
            (ctx.raw_row_cache.len(), ctx.heap_used)
        })
    };
    let slot = 48;
    let largest = 16_384;
    let plenty = DEFAULT_MAX_HEAP_BYTES;
    assert_eq!(kept(vec![vec![0; largest]], plenty), (1, largest + slot));
    assert_eq!(kept(vec![vec![0; largest + 1]], plenty), (0, 0));
    assert_eq!(kept(vec![vec![0; 1]; 4_096], plenty), (4_096, 4_096 * (1 + slot)));
    assert_eq!(kept(vec![vec![0; 1]; 4_097], plenty), (4_096, 4_096 * (1 + slot)));
    let two_rows = 2 * (100 + slot);
    assert_eq!(kept(vec![vec![0; 100]; 3], 2 * two_rows), (2, two_rows));
    assert_eq!(kept(vec![vec![0; 100]; 3], 2 * two_rows - 1), (1, two_rows / 2));
}

/// Rows that a filter has read are not fetched again to be answered.
#[test]
fn a_filtered_row_is_fetched_once() {
    let fx = Fixture::new([("Item", item([("n", RawFieldKind::Int64)], []))]);
    fx.apply(["a", "b", "c", "d"].iter().zip(0..).map(|(id, n)| create("Item", id, [("n", V::Int(n % 2))])));
    let odd = || fx.items_where(FilterExpr::Eq(fx.field("n"), V::Int(1)));
    let entities = fx.eng.dbs().entities;

    let (out, reads) = fx.reads(odd(), fx.rows(&["n"]));
    assert_eq!(rows_of(out).iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), ["b", "d"]);
    assert_eq!(reads.gets_of(entities), 4);

    let hits = |fields| TerminalSpec::Hits { fields, highlights: false };
    let (out, reads) = fx.reads(odd(), hits(Some(fx.mask(&["n"]))));
    assert!(matches!(&out.result, QueryResult::Hits(hits) if hits.iter().all(|hit| hit.row.is_some())));
    assert_eq!(reads.gets_of(entities), 4);
}

#[test]
fn an_external_id_is_counted_as_a_read_until_it_is_kept() {
    let fx = Fixture::new([("Item", item([], []))]);
    fx.apply([create("Item", "one", []), create("Item", "two", [])]);
    let (one, two) = (fx.key("one"), fx.key("two"));
    fx.with_ctx(|ctx| {
        ctx.ext_ids = ExtIdRoom::ALL;
        let read = |ctx: &mut ExecCtx<'_, _>, key| {
            let id = ctx.read_external_id(key).unwrap();
            (id, ctx.explain.rows_scanned)
        };
        assert_eq!(read(ctx, one), ("one".to_owned(), 1));
        assert_eq!(read(ctx, two), ("two".to_owned(), 2));
        ctx.record_resolved_ext_id(one, Some("one")).unwrap();
        assert_eq!(read(ctx, one), ("one".to_owned(), 2));
    });
}

#[test]
fn an_object_owns_its_slots_its_names_and_what_its_values_own() {
    let slot = size_of::<(String, V)>();
    let entries = vec![("ab".to_owned(), text("hello")), ("c".to_owned(), V::Int(1)), ("def".to_owned(), text("x"))];
    assert_eq!(value_payload_bytes(&V::Object(entries)), 3 * slot + (2 + 5) + 1 + (3 + 1));
    let nested = V::Object(vec![("in".to_owned(), V::Object(vec![("k".to_owned(), text("value"))]))]);
    assert_eq!(value_payload_bytes(&nested), slot + 2 + slot + 1 + 5);
    assert_eq!(value_payload_bytes(&V::Object(vec![])), 0);
}

// What a filter reads and depends on.

/// A value that an index holds in full is watched by itself. Anything else is watched as a range of the index.
#[test]
fn a_filter_depends_on_a_value_or_on_a_range() {
    let fields = ["a", "b", "c"].map(|name| (name, RawFieldKind::String));
    let fx = Fixture::new([("Item", item(fields, [("byA", index(&["a"], &[])), ("byBC", index(&["b", "c"], &[]))]))]);
    let long = "x".repeat(300);
    fx.apply([
        create("Item", "one", [("a", text("x")), ("b", text("x")), ("c", text("y"))]),
        create("Item", "two", [("a", text(&long)), ("b", text("z"))]),
    ]);
    let (a, b, c) = (fx.field("a"), fx.field("b"), fx.field("c"));
    let (by_a, by_bc) = (fx.index("byA"), fx.index("byBC"));

    let (_, seen, _) = fx.observe(fx.items_where(FilterExpr::Eq(a, text("x"))), TerminalSpec::Ids);
    assert_eq!(seen, [Dependency::Value(by_a, hash_canonical_value(&text("x")))]);

    let from_x = FilterExpr::Range { field: a, low: Some((text("x"), true)), high: None };
    let both = FilterExpr::And(vec![FilterExpr::Eq(b, text("x")), FilterExpr::Eq(c, text("y"))]);
    let (x, y, w) = (&text("x"), &text("y"), &text("w"));
    // What was asked, and a value on either side of the edge of its range.
    for (expr, terminal, id, inside, outside) in [
        (FilterExpr::Eq(a, text(&long)), TerminalSpec::Ids, by_a, vec![&text(&long)], vec![x]),
        (from_x, TerminalSpec::Exists, by_a, vec![y], vec![w]),
        (FilterExpr::Eq(b, text("x")), TerminalSpec::Exists, by_bc, vec![x, w], vec![y, w]),
        (both, TerminalSpec::Ids, by_bc, vec![x, y], vec![x, w]),
    ] {
        let (_, seen, _) = fx.observe(fx.items_where(expr.clone()), terminal);
        let [range] = seen.as_slice() else { panic!("{expr:?} depends on {seen:?}") };
        assert!(range.range_holds(id, &inside), "{expr:?} depends on {range:?}");
        assert!(!range.range_holds(id, &outside), "{expr:?} depends on {range:?}");
    }
}

/// Two indexes are intersected. An index holds 240 bytes of a long value, so rows that share those are told apart
/// by reading them.
#[test]
fn each_side_of_an_intersection_is_exact_and_watched_by_value_or_range() {
    let fields = ["a", "b"].map(|name| (name, RawFieldKind::String));
    let fx = Fixture::new([("Item", item(fields, [("byA", index(&["a"], &[])), ("byB", index(&["b"], &[]))]))]);
    let [first, second] = ["1", "2"].map(|end| "p".repeat(240) + end);
    fx.apply([
        create("Item", "first", [("a", text(&first)), ("b", text("y"))]),
        create("Item", "second", [("a", text(&second)), ("b", text("y"))]),
        create("Item", "short", [("a", text("s")), ("b", text("y"))]),
        create("Item", "elsewhere", [("a", text("s")), ("b", text("n"))]),
    ]);
    let (a, b) = (fx.field("a"), fx.field("b"));
    let (by_a, by_b) = (fx.index("byA"), fx.index("byB"));

    for (value, id, is_long) in [(text("s"), "short", false), (text(&first), "first", true)] {
        for left in [FilterExpr::Eq(a, value.clone()), FilterExpr::In(a, vec![value.clone()])] {
            let expr = FilterExpr::And(vec![left, FilterExpr::Eq(b, text("y"))]);
            // Listing takes the IDs from the index, and counting takes the keys alone.
            for (terminal, answer) in
                [(TerminalSpec::Ids, QueryResult::Ids(fx.keys([id]))), (TerminalSpec::Count, QueryResult::Count(1))]
            {
                let (out, seen, _) = fx.observe(fx.items_where(expr.clone()), terminal);
                assert_eq!(out.result, answer, "{expr:?}");
                assert!(seen.contains(&Dependency::Value(by_b, hash_canonical_value(&text("y")))), "{seen:?}");
                let exact = Dependency::Value(by_a, hash_canonical_value(&value));
                assert_eq!(seen.contains(&exact), !is_long, "{expr:?} depends on {seen:?}");
                assert_eq!(seen.iter().any(|dep| dep.range_holds(by_a, &[&value])), is_long, "{seen:?}");
            }
        }
    }
}

/// A row kept for the answer is still counted each time a step looks at it.
#[test]
fn a_filter_counts_the_kept_rows_it_looks_at() {
    let fx = Fixture::new([("Item", item([("n", RawFieldKind::Int64)], []))]);
    fx.apply(["a", "b", "c"].iter().zip(0..).map(|(id, n)| create("Item", id, [("n", V::Int(n))])));
    let input = LogicalNode::Filter {
        input: Box::new(literal(fx.keys(["a", "b", "c"]))),
        expr: FilterExpr::Ne(fx.field("n"), V::Int(1)),
    };
    let (out, reads) = fx.reads(input, fx.rows(&["n"]));
    assert_eq!(reads.gets_of(fx.eng.dbs().entities), 3);
    assert_eq!(out.explain.rows_scanned, 3 + 2, "three rows checked and two answered");
    assert_eq!(rows_of(out).iter().map(|row| row.id.as_str()).collect::<Vec<_>>(), ["a", "c"]);
}

// Snapshots, counts and continuations of the whole query.

/// What is learned about indexes on one snapshot is kept for the next query on it, and for no other kind of read.
#[test]
fn index_facts_are_shared_only_between_queries_on_one_ordinary_snapshot() {
    let fx = Fixture::new([("Item", item([], []))]);
    let scope = fx.eng.store_lock_scope_id();
    let (txn, schema) = fx.eng.begin_read_pinned().unwrap();
    let dbs = fx.eng.dbs();
    let facts = |scope, spy: &Spy<'_, _>| fx.qe.snapshot_meta_for(scope, spy, &dbs, &schema).unwrap();

    let snapshot = Spy::new(&txn);
    let first = facts(Some(scope), &snapshot).expect("an ordinary snapshot");
    let second = facts(Some(scope), &snapshot).expect("an ordinary snapshot");
    assert!(Arc::ptr_eq(&first, &second));

    assert!(facts(None, &snapshot).is_none(), "no store to tell this snapshot from another's");
    assert!(facts(Some(scope), &Spy { read_only: false, ..Spy::new(&txn) }).is_none(), "a writer changes its view");
    assert!(facts(Some(scope), &Spy { tracks_reads: true, ..Spy::new(&txn) }).is_none(), "each read must be made");
    assert!(facts(Some(scope), &Spy { txnid: 0, ..Spy::new(&txn) }).is_none(), "a snapshot without an identity");
    let later = facts(Some(scope), &Spy { txnid: txn.txnid() + 1, ..Spy::new(&txn) }).expect("another snapshot");
    assert!(!Arc::ptr_eq(&first, &later));
}

#[test]
fn a_count_of_one_value_is_read_from_the_index_at_once() {
    let fx = Fixture::new([("Item", item([("n", RawFieldKind::Int64)], [("byN", index(&["n"], &[]))]))]);
    fx.apply([create("Item", "a", [("n", V::Int(1))]), create("Item", "b", [("n", V::Int(1))])]);
    fx.apply([create("Item", "c", [("n", V::Int(2))]), create("Item", "d", []), create("Item", "e", [])]);
    let (n, by_n) = (fx.field("n"), fx.index("byN"));
    let absent = || FilterExpr::IsNull(n);
    for (expr, access_path, value, count) in [
        (FilterExpr::Eq(n, V::Int(1)), "O1CountPushdown(byN)", V::Int(1), 2),
        (FilterExpr::Eq(n, V::Int(3)), "O1CountPushdown(byN)", V::Int(3), 0),
        (absent(), "O1CountPushdown(byN)", V::Null, 2),
        // The same question in a form that the shortcut doesn't know.
        (FilterExpr::And(vec![absent()]), "ValueIndex(byN)", V::Null, 2),
    ] {
        let (out, seen, reads) = fx.observe(fx.items_where(expr.clone()), TerminalSpec::Count);
        assert_eq!(out.result, QueryResult::Count(count), "{expr:?}");
        assert_eq!(out.explain.access_path, access_path, "{expr:?}");
        assert!(out.explain.count_pushdown);
        assert_eq!(seen, [Dependency::Value(by_n, hash_canonical_value(&value))]);
        assert_eq!(reads.gets_of(fx.eng.dbs().entities), 0);
    }
}

/// The inner slice leaves its own boundary behind. The outer one goes on from its own last row and field.
#[test]
fn an_outer_slice_continues_from_its_own_last_row() {
    let fields = [("k", RawFieldKind::Int64), ("u", RawFieldKind::Int64)];
    let fx = Fixture::new([("Item", item(fields, [("byK", index(&["k"], &[]))]))]);
    let row = |id, k, u| create("Item", id, [("k", V::Int(k)), ("u", V::Int(u))]);
    fx.apply([row("one", 1, 10), row("two", 2, 20), row("three", 3, 30), row("four", 4, 5)]);

    let (k, u) = (fx.field("k"), fx.field("u"));
    let inner = || slice(fx.items(), by(k, OrderDir::Asc), None, Some(3));
    // Too large a page to be kept in a heap while it is sorted.
    let page = Some(TOP_K_HEAP_THRESHOLD as u64 + 1);
    for (order, ids, value) in [
        (by(u, OrderDir::Asc), ["one", "two", "three"], 30),
        (by(u, OrderDir::Desc), ["three", "two", "one"], 10),
        (by(k, OrderDir::Desc), ["three", "two", "one"], 1),
    ] {
        let out = fx.run(slice(inner(), order.clone(), None, page), TerminalSpec::Ids);
        assert_eq!(out.result, QueryResult::Ids(fx.keys(ids)), "{order:?}");
        let last = Cursor::Field { value: V::Int(value), key: fx.key(ids[2]) };
        assert_eq!(out.next_cursor, Some(last), "{order:?}");
    }
}

/// No operator scores a row so today. A continuation holds a finite score, or there is none.
#[test]
fn a_page_that_ends_on_a_score_that_is_not_finite_has_no_continuation() {
    let fx = Fixture::new([("Item", item([], []))]);
    let key = EntityKey(1);
    let root = plan(slice(literal(vec![key]), OrderSpec::Score(OrderDir::Desc), None, Some(1)), TerminalSpec::Ids).root;
    for (score, expected) in [
        (0.5, Some(Cursor::Score { score: 0.5, key })),
        (f64::MAX, Some(Cursor::Score { score: f64::MAX, key })),
        (f64::INFINITY, None),
        (f64::NAN, None),
    ] {
        fx.with_ctx(|ctx| {
            ctx.last_emitted_pair = Some((key, score));
            assert_eq!(compute_next_cursor(ctx, &root).unwrap(), expected, "{score}");
        });
    }
}

// Sources.

/// A tree that has been read to its end is not read again to learn that nothing follows.
#[test]
fn a_scan_by_external_id_stops_at_the_end_of_the_tree() {
    let fx = Fixture::new([("Item", item([], []))]);
    let ids = ["a", "b", "c"];
    fx.apply(ids.map(|id| create("Item", id, [])));
    let everything = LogicalNode::Source(SourceSpec::AllEntities { include_trashed: true });
    let (out, reads) = fx.reads(slice(everything, OrderSpec::ExternalId(OrderDir::Asc), None, None), TerminalSpec::Ids);
    assert_eq!(out.result, QueryResult::Ids(fx.keys(ids)));
    assert_eq!(out.explain.order_pushdown.as_deref(), Some("ext_id"));
    assert_eq!(reads.scans_of(fx.eng.dbs().ext_id), 1);
}

/// The first visible ID follows 255 hidden ones: windows of 1, 2, 4 and so on to 128 pass them, and one more finds it.
#[test]
fn a_scan_by_external_id_doubles_its_window_past_hidden_rows() {
    let fx = Fixture::new([("Item", item([], []))]);
    let id = |i: usize| format!("{i:03}");
    fx.apply((0..300).map(|i| create("Item", &id(i), [])));
    fx.apply((0..255).map(|i| trash(&id(i))));
    let live = LogicalNode::Source(SourceSpec::AllEntities { include_trashed: false });
    let first = slice(live, OrderSpec::ExternalId(OrderDir::Asc), None, Some(1));
    let (out, reads) = fx.reads(first, TerminalSpec::Ids);
    assert_eq!(out.result, QueryResult::Ids(vec![fx.key(&id(255))]));
    assert_eq!(out.explain.order_pushdown.as_deref(), Some("ext_id"));
    assert_eq!(reads.scans_of(fx.eng.dbs().ext_id), 9);
}

/// Each type holds more rows than one batch, and the keys of the two alternate.
#[test]
fn a_union_of_types_is_merged_in_key_order_over_many_batches() {
    let fx = Fixture::new([("Item", item([], [])), ("Other", item([], []))]);
    // One in three is of the other type, which makes more than two batches of each.
    let n = 7 * BATCH_SIZE;
    fx.apply((0..n).map(|i| create(if i % 3 == 0 { "Other" } else { "Item" }, &format!("{i}"), [])));
    let mut keys: Vec<_> = (0..n).map(|i| fx.key(&format!("{i}"))).collect();
    assert!(keys.is_sorted());
    let union = || {
        let type_ids = vec![fx.type_id("Item"), fx.type_id("Other")];
        LogicalNode::Source(SourceSpec::Types { type_ids, include_trashed: false })
    };
    assert_eq!(fx.run(union(), TerminalSpec::Ids).result, QueryResult::Ids(keys.clone()));
    for dir in [OrderDir::Asc, OrderDir::Desc] {
        if dir == OrderDir::Desc {
            keys.reverse();
        }
        let run = |after, limit| fx.run(slice(union(), OrderSpec::EntityKey(dir), after, limit), TerminalSpec::Ids);
        assert_eq!(run(None, None).result, QueryResult::Ids(keys.clone()));
        // A page smaller than a batch asks each type for no more than it needs.
        for (start, limit) in [(0, 5), (4, 5), (n - 3, 5), (0, 300)] {
            let after = start.checked_sub(1).map(|i: usize| Cursor::EntityKey(keys[i]));
            let expected = keys[start..n.min(start + limit)].to_vec();
            assert_eq!(run(after, Some(limit as u64)).result, QueryResult::Ids(expected), "{dir:?} from {start}");
        }
    }
}

// Answers.

#[test]
fn an_analysis_of_nothing_finds_nothing() {
    let fx = Fixture::new([("Item", item([], []))]);
    let key = EntityKey(1);
    let ppr = |scores| QueryResult::GraphPpr(PprResult { scores, converged: true, iterations: 1 });
    let topo = |order| QueryResult::GraphTopo(TopoResult { order, cycles: 0 });
    let hit = HitOutput { key, score: 1.0, row: None, highlights: None };
    for (found, empty) in [
        (ppr(vec![(key, 1.0)]), ppr(vec![])),
        (topo(vec![key]), topo(vec![])),
        (QueryResult::GraphGroups(vec![vec![key]]), QueryResult::GraphGroups(vec![])),
        (QueryResult::Hits(vec![hit]), QueryResult::Hits(vec![])),
    ] {
        for (analysis, exists) in [(found, true), (empty, false)] {
            let answer = fx.with_ctx(|ctx| project_graph_terminal(ctx, analysis, &TerminalSpec::Exists)).unwrap();
            assert_eq!(answer, QueryResult::Exists(exists));
        }
    }
}

#[test]
fn similar_nodes_carry_a_row_when_fields_are_asked_for() {
    let fx = Fixture::new([("Item", item([("n", RawFieldKind::Int64)], []))]);
    fx.apply(["seed", "like", "shared"].iter().zip(1..).map(|(id, n)| create("Item", id, [("n", V::Int(n))])));
    fx.apply([link("seed", "shared"), link("like", "shared")]);
    let similar = || LogicalNode::GraphAnalyze {
        input: Box::new(fx.items()),
        spec: GraphAnalyzeSpec::Jaccard { rel_kinds: vec![], dir: EdgeDir::Out, seed: fx.key("seed"), top_k: 10 },
    };
    for fields in [None, Some(fx.mask(&["n"]))] {
        let expected = fields.as_ref().map(|_| BTreeMap::from([(fx.field("n"), V::Int(2))]));
        let out = fx.run(similar(), TerminalSpec::Hits { fields, highlights: false });
        let QueryResult::Hits(hits) = out.result else { panic!("expected hits") };
        let [hit] = hits.try_into().unwrap();
        assert_eq!((hit.key, hit.score), (fx.key("like"), 1.0));
        assert_eq!(hit.row.map(|row| row.fields), expected);
    }
}

/// Grouping by a field without an index keeps each value once, with its key and the members of its group.
#[test]
fn groups_are_charged_for_their_value_and_members() {
    let fx = Fixture::new([("Item", item([("tag", RawFieldKind::String)], []))]);
    let tagged = |id, tag| create("Item", id, [("tag", text(tag))]);
    fx.apply([tagged("a", "red"), tagged("b", "blue"), tagged("c", "red"), create("Item", "d", [])]);
    let group = |counts_only| TerminalSpec::GroupBy { field: fx.field("tag"), counts_only };

    // A string's key is a tag, an 8-byte length and the text. The value costs 24 bytes and the text, or 16 for null.
    let value = |len: usize| (1 + 8 + len) + (24 + len);
    let values = (1 + 16) + value("red".len()) + value("blue".len());
    let counts = fx.run(fx.items(), group(true));
    let expected = [(V::Null, 1), (text("blue"), 1), (text("red"), 2)];
    assert_eq!(counts.result, QueryResult::GroupCounts(expected.to_vec()));
    assert_eq!(heap_of(&counts), 3 * 48 + values);

    let groups = fx.run(fx.items(), group(false));
    let expected = [(V::Null, fx.keys(["d"])), (text("blue"), fx.keys(["b"])), (text("red"), fx.keys(["a", "c"]))];
    assert_eq!(groups.result, QueryResult::Groups(expected.to_vec()));
    assert_eq!(heap_of(&groups), 3 * 64 + 8 + values, "a group starts with room for one member");
}

/// Every link is read, and only the ones to live nodes make up the degree.
#[test]
fn a_degree_counts_live_neighbors_and_explains_every_link_it_read() {
    let fx = Fixture::new([("Item", item([], []))]);
    fx.apply(["hub", "a", "b", "gone"].map(|id| create("Item", id, [])));
    fx.apply([link("a", "hub"), link("b", "hub"), link("gone", "hub"), link("hub", "a")]);
    fx.apply([trash("gone")]);
    for (dir, degree, links) in [(EdgeDir::Out, 1, 1), (EdgeDir::In, 2, 3), (EdgeDir::Both, 3, 4)] {
        let hub = fx.key("hub");
        let out = fx.run(literal(vec![hub]), TerminalSpec::Degrees { rel_kinds: vec![], dir });
        assert_eq!(out.result, QueryResult::Degrees(vec![(hub, degree)]), "{dir:?}");
        assert_eq!(out.explain.links_scanned, links, "{dir:?}");
    }
}

#[test]
fn intervals_that_hold_nothing_are_dropped_before_merging() {
    let interval = |(low, high): (&str, &str)| (low.as_bytes().to_vec(), high.as_bytes().to_vec());
    let merge = |list: &[(&str, &str)]| merge_disjoint_intervals(list.iter().copied().map(interval).collect());
    assert_eq!(merge(&[("c", "c")]), []);
    assert_eq!(merge(&[("f", "d"), ("a", "b"), ("c", "c")]), [interval(("a", "b"))]);
    assert_eq!(merge(&[("c", "d"), ("a", "b"), ("b", "c")]), [interval(("a", "d"))]);
}

/// An index on `a` then `b` counts a condition on `a` with one on `b`, and never takes one on `c` for either.
#[test]
fn an_index_counts_only_the_conditions_on_its_own_fields() {
    let fields = ["a", "b", "c"].map(|name| (name, RawFieldKind::Int64));
    let fx = Fixture::new([("Item", item(fields, [("byAB", index(&["a", "b"], &[]))]))]);
    // Every mix of nothing, 1 and 2, in numbers that differ by field, so that none can pass for another.
    let mut rows = Vec::new();
    for (a, b, c) in (0..27).map(|i| (i / 9, i / 3 % 3, i % 3)) {
        rows.extend(std::iter::repeat_n([a, b, c], 1 + a + 2 * b + 4 * c));
    }
    fx.apply(rows.iter().enumerate().map(|(i, row)| {
        let set = ["a", "b", "c"].into_iter().zip(row).filter(|&(_, &n)| n > 0);
        create("Item", &format!("{i}"), set.map(|(name, &n)| (name, V::Int(n as i64))))
    }));

    let (a, b, c) = (fx.field("a"), fx.field("b"), fx.field("c"));
    let eq = |field, n| FilterExpr::Eq(field, V::Int(n));
    let not = |field, n| FilterExpr::Ne(field, V::Int(n));
    let list = |field| FilterExpr::In(field, vec![V::Int(1), V::Int(2)]);
    type Matches = fn(&[usize; 3]) -> bool;
    let cases: [(FilterExpr, FilterExpr, bool, Matches); 8] = [
        (eq(a, 1), not(b, 2), true, |&[a, b, _]| a == 1 && b != 2),
        (FilterExpr::IsNull(a), not(b, 2), true, |&[a, b, _]| a == 0 && b != 2),
        (eq(a, 1), list(b), true, |&[a, b, _]| a == 1 && b > 0),
        (eq(c, 1), not(b, 2), false, |&[_, b, c]| c == 1 && b != 2),
        (FilterExpr::IsNull(c), not(b, 2), false, |&[_, b, c]| c == 0 && b != 2),
        (eq(a, 1), not(c, 2), false, |&[a, _, c]| a == 1 && c != 2),
        (eq(a, 1), list(c), false, |&[a, _, c]| a == 1 && c > 0),
        (eq(a, 1), FilterExpr::IsPresent(c), false, |&[a, _, c]| a == 1 && c > 0),
    ];
    for (first, second, by_index, matches) in cases {
        let expr = FilterExpr::And(vec![first, second]);
        let out = fx.run(fx.items_where(expr.clone()), TerminalSpec::Count);
        let expected = rows.iter().filter(|row| matches(row)).count() as u64;
        assert_eq!((out.result, out.explain.count_pushdown), (QueryResult::Count(expected), by_index), "{expr:?}");
    }
}

// Traversal.

#[test]
fn a_traversal_answers_each_node_once() {
    let fx = Fixture::new([("Item", item([], []))]);
    fx.apply(["a", "b", "c", "gone"].map(|id| create("Item", id, [])));
    // A ring, so that the walk comes back to where it began.
    fx.apply([link("a", "b"), link("b", "c"), link("c", "a"), link("gone", "a")]);
    fx.apply([trash("gone")]);
    let walk = |seeds, min_hops| LogicalNode::Traverse {
        input: Box::new(literal(seeds)),
        spec: TraverseSpec::Hops { rel_kinds: vec![], dir: EdgeDir::Out, min_hops, max_hops: 5 },
    };
    let ids = |seeds, min_hops| fx.run(walk(seeds, min_hops), TerminalSpec::Ids).result;
    assert_eq!(ids(fx.keys(["a"]), 1), QueryResult::Ids(fx.keys(["b", "c"])));
    assert_eq!(ids(fx.keys(["a", "a"]), 0), QueryResult::Ids(fx.keys(["a", "b", "c"])));
    assert_eq!(ids(fx.keys(["gone", "gone"]), 0), QueryResult::Ids(vec![]));

    // A repeated seed, visible or not, costs its place in the source and in the list of seeds, and no more.
    let place = 2 * size_of::<(EntityKey, f64)>();
    for id in ["a", "gone"] {
        let heap = |seeds| heap_of(&fx.run(walk(seeds, 1), TerminalSpec::Count));
        assert_eq!(heap(fx.keys([id, id])) - heap(fx.keys([id])), place, "{id}");
    }
}

// Values.

/// FNV-1a over a tag, then a string's length and bytes. The answers are worked out apart from the code.
#[test]
fn a_value_hashes_to_a_known_number() {
    for (value, hash) in [
        (V::Null, 0xaf63_bd4c_8601_b7df),
        (V::Bool(true), 0x082f_2307_b4e8_8e77),
        (text("a"), 0xa51e_1167_85bb_137b),
        (text("abc"), 0xb8e6_5392_2ae8_000e),
    ] {
        assert_eq!(hash_canonical_value(&value), hash, "{value:?}");
    }
}

#[test]
fn numbers_are_equal_by_value_and_not_by_type() {
    for (left, right, equal) in [
        (V::Int(1), V::Float(1.0), true),
        (V::Int(1), V::Int(1), true),
        (V::Int(1), V::Int(2), false),
        (V::Int(1), V::Float(1.5), false),
        (V::Int(1), text("1"), false),
        (text("1"), text("1"), true),
    ] {
        assert_eq!(values_equal(&left, &right), equal, "{left:?} and {right:?}");
        assert_eq!(values_equal(&right, &left), equal, "{right:?} and {left:?}");
    }
}
