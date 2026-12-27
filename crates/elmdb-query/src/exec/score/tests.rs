//! What a score answers, what it reads and what it holds.

use super::*;
use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_sim::{SimClock, SimKvStore};
use elmdb_wire::WireOp;

/// A store of one type, `Doc`, whose fields are all optional.
pub(in crate::exec) struct Docs {
    pub(in crate::exec) engine: Engine<SimKvStore, SimClock>,
    pub(in crate::exec) queries: QueryEngine,
    pub(in crate::exec) type_id: TypeId,
}

pub(in crate::exec) fn value_index(field: &str) -> RawIndexKind {
    RawIndexKind::Value {
        fields: vec![field.into()],
        unique: false,
        store_ext_id: true,
        include: vec![],
        preview_field: None,
    }
}

impl Docs {
    pub(in crate::exec) fn new<const F: usize, const I: usize>(
        fields: [(&str, RawFieldKind); F],
        indexes: [(&str, RawIndexKind); I],
    ) -> Self {
        let projections = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let engine = Engine::open_with_projections(SimKvStore::default(), SimClock::new(1), projections as _).unwrap();
        let field = |(name, kind): (&str, _)| (name.to_owned(), RawField { kind, optional: true, nullable: false });
        let doc = RawType {
            fields: fields.map(field).into(),
            indexes: indexes.map(|(name, kind)| (name.to_owned(), RawIndex { kind })).into(),
            ..Default::default()
        };
        let schema = RawSchema {
            types: [("Doc".to_owned(), doc)].into(),
            relations: [("CITES".to_owned(), RawRelation::default())].into(),
        };
        let (schema, _) = engine.set_schema(&schema).unwrap();
        Self { engine, queries: QueryEngine::default(), type_id: schema.type_by_name("Doc").unwrap().id }
    }

    /// Adds one document for each list of fields. Their keys ascend.
    pub(in crate::exec) fn add<const F: usize>(
        &self,
        docs: impl IntoIterator<Item = [(&'static str, CanonicalValue); F]>,
    ) -> Vec<EntityKey> {
        let first = self.engine.with_read_pinned(|txn, _| Ok(txn.entries(self.engine.dbs().entities)?)).unwrap();
        let ids = |n: usize| format!("doc{:04}", first + n as u64);
        let creates: Vec<_> = docs
            .into_iter()
            .enumerate()
            .map(|(n, fields)| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(ids(n)),
                fields: fields.map(|(name, value)| (name.to_owned(), value)).into(),
            })
            .collect();
        self.engine.execute_batch(&creates).unwrap();
        (0..creates.len()).map(|n| self.engine.get_row(&ids(n)).unwrap().unwrap().key).collect()
    }

    pub(in crate::exec) fn field(&self, name: &str) -> FieldId {
        self.engine.schema().type_by_name("Doc").unwrap().field_by_name(name).unwrap().id
    }

    pub(in crate::exec) fn index(&self, name: &str) -> IndexId {
        self.engine.schema().indexes.iter().find(|index| index.name == name).unwrap().id
    }

    pub(in crate::exec) fn all(&self) -> LogicalNode {
        LogicalNode::Source(SourceSpec::Type { type_id: self.type_id, include_trashed: false })
    }

    pub(in crate::exec) fn try_run(
        &self,
        input: LogicalNode,
        terminal: TerminalSpec,
        mode: ExecMode,
    ) -> Result<QueryOutput> {
        let plan = LogicalPlan::new(LogicalNode::Terminal { input: Box::new(input), terminal });
        self.queries.execute_with_mode(&self.engine, &plan, ExecBudgets::default(), mode)
    }

    pub(in crate::exec) fn run(&self, input: LogicalNode, terminal: TerminalSpec) -> QueryOutput {
        self.try_run(input, terminal, ExecMode::Optimized).unwrap()
    }
}

/// The bytes a query still held when it answered.
pub(in crate::exec) fn held(output: &QueryOutput) -> usize {
    DEFAULT_MAX_HEAP_BYTES - output.remaining_heap_bytes
}

fn literal(keys: &[EntityKey]) -> LogicalNode {
    LogicalNode::Source(SourceSpec::LiteralKeys(keys.to_vec()))
}

fn scored(input: LogicalNode, spec: ScoreSpec) -> LogicalNode {
    LogicalNode::Score { input: Box::new(input), spec }
}

fn best(limit: u64, input: LogicalNode, spec: ScoreSpec) -> LogicalNode {
    LogicalNode::OrderSlice {
        input: Box::new(scored(input, spec)),
        order: OrderSpec::Score(OrderDir::Desc),
        after: None,
        limit: Some(limit),
    }
}

fn words(index_id: IndexId, query: &str) -> ScoreSpec {
    ScoreSpec::Bm25f { index_id, query: query.into(), require_all: false, prefix: false, phrase: None, top_k: None }
}

fn text(value: &str) -> CanonicalValue {
    CanonicalValue::String(value.into())
}

/// Halves the score for every millisecond of a time before 0.
fn halving(field: FieldId) -> ScoreSpec {
    ScoreSpec::RecencyDecay { field, now_ms: 0, half_life_ms: 1.0 }
}

const HITS: TerminalSpec = TerminalSpec::Hits { fields: None, highlights: false };

fn scores(output: QueryOutput) -> Vec<(EntityKey, f64)> {
    let QueryResult::Hits(hits) = output.result else { panic!("expected hits") };
    hits.into_iter().map(|hit| (hit.key, hit.score)).collect()
}

#[test]
fn an_id_given_twice_is_scored_twice_in_a_row() {
    let docs = Docs::new([("at", RawFieldKind::Integer)], []);
    let keys = docs.add([-2, 0, -1].map(|at| [("at", CanonicalValue::Int(at))]));
    let [old, new, middle] = keys[..] else { panic!("three documents") };
    let input = literal(&[old, new, new, middle, middle, middle]);
    let output = docs.run(scored(input, halving(docs.field("at"))), HITS);
    let expected = [(new, 1.0), (new, 1.0), (middle, 0.5), (middle, 0.5), (middle, 0.5), (old, 0.25)];
    assert_eq!(scores(output), expected);
}

#[test]
fn a_time_may_have_a_fraction_and_only_a_time_has_an_age() {
    use CanonicalValue::{Bool, Float, Int, Timestamp};
    let docs = Docs::new([("at", RawFieldKind::Any)], []);
    let scored_times = [
        (Int(-2), 0.25),
        (Float(-1.5), libm::pow(0.5, 1.5)),
        (Float(-1.25), libm::pow(0.5, 1.25)),
        (Timestamp { ms: -1, ns: 0 }, 0.5),
        (Float(0.5), 1.0),
        (Float(1e300), 1.0),
        (Float(-1e300), 0.0),
    ];
    let keys = docs.add(scored_times.clone().map(|(at, _)| [("at", at)]));
    docs.add([Bool(true), text("-1")].map(|at| [("at", at)]));
    docs.add([[]]);
    let mut found = scores(docs.run(scored(docs.all(), halving(docs.field("at"))), HITS));
    found.sort_by_key(|&(key, _)| key);
    assert_eq!(found, keys.into_iter().zip(scored_times.map(|(_, score)| score)).collect::<Vec<_>>());
}

#[test]
fn a_text_search_of_a_type_starts_at_its_index() {
    let docs = Docs::new(
        [("title", RawFieldKind::String)],
        [("words", RawIndexKind::Text { fields: vec![("title".into(), 1)] })],
    );
    let keys = docs.add(["red", "blue", "green"].map(|title| [("title", text(title))]));
    let output = docs.run(scored(docs.all(), words(docs.index("words"), "blue")), TerminalSpec::Ids);
    assert_eq!(output.result, QueryResult::Ids(vec![keys[1]]));
    assert_eq!((output.explain.access_path.as_str(), output.explain.rows_scanned), ("TextIndex(words)", 0));
}

#[test]
fn a_phrase_finds_words_of_up_to_128_bytes() {
    let docs = Docs::new(
        [("title", RawFieldKind::String)],
        [("words", RawIndexKind::Text { fields: vec![("title".into(), 1)] })],
    );
    let titles = [127, 128, 129].map(|len| "x".repeat(len));
    let keys = docs.add(titles.iter().map(|title| [("title", text(title))]));
    for (title, found) in titles.iter().zip([Some(keys[0]), Some(keys[1]), None]) {
        let mut spec = words(docs.index("words"), "");
        let ScoreSpec::Bm25f { phrase, .. } = &mut spec else { unreachable!() };
        *phrase = Some(vec![title.clone()]);
        let output = docs.run(scored(docs.all(), spec), TerminalSpec::Ids);
        assert_eq!(output.result, QueryResult::Ids(found.into_iter().collect()), "{} bytes", title.len());
    }
}

/// A state of the automaton takes 1 KiB. The estimate is made before it is built and is what is charged,
/// unless the automaton turns out larger.
#[test]
fn a_fuzzy_search_charges_for_its_automaton() {
    let docs = Docs::new([("title", RawFieldKind::String)], []);
    let title = docs.field("title");
    for (query, max_distance, states) in [
        // Two states for each byte and the end, but an exact match takes at least 5 more than it has bytes.
        ("", 0, 5),
        ("ab", 0, 7),
        ("abc", 0, 8),
        ("abcd", 0, 5 * 2),
        ("abc", 1, 4 * 12),
        ("abc", 2, 4 * 68),
        // Letters of several bytes: 2 times as many states, and once more for each distinct first byte.
        ("éé", 1, 5 * 12 * 3),
        ("éж", 1, 5 * 12 * 4),
    ] {
        let spec = ScoreSpec::FuzzyLabel { field: title, query: query.into(), max_distance };
        let output = docs.run(scored(literal(&[]), spec), TerminalSpec::Count);
        assert_eq!(output.result, QueryResult::Count(0));
        assert_eq!(held(&output), states * 1024, "{query:?} within {max_distance}");
        let automaton = cached_levenshtein_builder(max_distance).build_dfa(query);
        assert!(automaton.num_states() <= states, "{query:?} within {max_distance}");
    }
}

/// The index holds the first 240 bytes of a value. Only a longer value whose first bytes can still match is read.
#[test]
fn a_fuzzy_search_reads_only_the_long_values_that_can_match() {
    let docs = Docs::new([("title", RawFieldKind::String)], [("titles", value_index("title"))]);
    let long = |start: &str, end: &str| format!("{start}{}{end}", "a".repeat(240));
    let keys = docs.add([long("", "b"), long("", "xyz"), long("xyz", "b")].map(|title| [("title", text(&title))]));
    let search = |query: String| {
        let spec = ScoreSpec::FuzzyLabel { field: docs.field("title"), query, max_distance: 1 };
        let output = docs.run(scored(docs.all(), spec), HITS);
        assert_eq!(output.explain.pushed_filters, ["GuidedFuzzyDfa"]);
        (output.explain.rows_scanned, scores(output))
    };
    assert_eq!(search("quite another title".into()), (0, vec![]));
    assert_eq!(search(long("", "c")), (2, vec![(keys[0], 0.5)]));
}

#[test]
fn a_fused_fuzzy_search_of_many_documents_finds_what_a_scan_finds() {
    let docs = Docs::new([("title", RawFieldKind::String)], [("titles", value_index("title"))]);
    // The index is searched in place of the documents when there are more than 256 of them.
    let keys = docs.add((0..257).map(|n| [("title", text(["other", "label", "labels"][n % 3]))]));
    let fuzzy = ScoreSpec::FuzzyLabel { field: docs.field("title"), query: "label".into(), max_distance: 1 };
    let fused = ScoreSpec::Fuse { inputs: vec![(fuzzy, 1.0)], method: FuseMethod::LinearNormalized };
    let expected: Vec<_> = [(1, 1.0), (2, 0.0)]
        .into_iter()
        .flat_map(|(label, score)| keys.iter().skip(label).step_by(3).map(move |&key| (key, score)))
        .collect();
    for (mode, by) in [(ExecMode::Optimized, vec!["GuidedFuzzyDfa"]), (ExecMode::ForceUnoptimizedScan, vec![])] {
        let output = docs.try_run(scored(docs.all(), fused.clone()), HITS, mode).unwrap();
        assert_eq!(output.explain.pushed_filters, by);
        assert_eq!(scores(output), expected);
    }
}

#[test]
fn a_half_life_and_a_rank_constant_are_positive_and_finite() {
    let docs = Docs::new([("at", RawFieldKind::Integer)], []);
    let keys = docs.add([[("at", CanonicalValue::Int(0))]]);
    let field = docs.field("at");
    let decay = |half_life_ms| ScoreSpec::RecencyDecay { field, now_ms: 0, half_life_ms };
    let fuse = |k| ScoreSpec::Fuse { inputs: vec![(halving(field), 1.0)], method: FuseMethod::Rrf { k } };
    for value in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        for spec in [decay(value), fuse(value)] {
            let result = docs.try_run(scored(literal(&keys), spec), HITS, ExecMode::Optimized);
            assert_eq!(result.unwrap_err().code, ErrorCode::InvalidArgument, "{value}");
        }
    }
    assert_eq!(scores(docs.run(scored(literal(&keys), decay(f64::MIN_POSITIVE)), HITS)), [(keys[0], 1.0)]);
    assert_eq!(scores(docs.run(scored(literal(&keys), fuse(1.0)), HITS)), [(keys[0], 0.5)]);
}

#[test]
fn a_fusion_charges_for_each_document_once() {
    let docs = Docs::new(["at", "seen", "never"].map(|name| (name, RawFieldKind::Integer)), []);
    let mut keys = docs.add([-1, -2].map(|n| [("at", CanonicalValue::Int(n)), ("seen", CanonicalValue::Int(n))]));
    keys.extend(docs.add([[("seen", CanonicalValue::Int(-3))]]));
    let [at, seen, never] = ["at", "seen", "never"].map(|name| halving(docs.field(name)));
    let search = |spec| {
        let output = docs.run(scored(literal(&keys), spec), TerminalSpec::Count);
        (held(&output), output.result)
    };
    let (reading, none) = search(never);
    assert_eq!(none, QueryResult::Count(0));
    let pair = size_of::<(EntityKey, f64)>();
    for method in [FuseMethod::Rrf { k: 60.0 }, FuseMethod::LinearNormalized] {
        for (parts, hits, found) in
            [(vec![&at], 2, 2), (vec![&at, &at], 2 + 2, 2), (vec![&at, &seen], 2 + 3, 3), (vec![&seen, &at], 3 + 2, 3)]
        {
            let inputs = parts.into_iter().map(|part| (part.clone(), 1.0)).collect();
            let (held, count) = search(ScoreSpec::Fuse { inputs, method });
            assert_eq!(count, QueryResult::Count(found as u64));
            // Every part holds its own hits. Each document found has one sum and one result.
            assert_eq!(held, reading + hits * pair + found * (24 + pair), "{method:?}");
        }
    }
}

#[test]
fn linear_fusion_stretches_each_part_from_its_lowest_to_its_highest_score() {
    let docs = Docs::new([("at", RawFieldKind::Integer), ("seen", RawFieldKind::Integer)], []);
    // The score of 2,000 halvings is less than the smallest number, so it is 0.
    let keys = docs.add(
        [(0, -2_000), (-1, -2_000), (-2, -2_000)]
            .map(|(at, seen)| [("at", CanonicalValue::Int(at)), ("seen", CanonicalValue::Int(seen))]),
    );
    let [at, seen] = ["at", "seen"].map(|name| halving(docs.field(name)));
    let fuse = |inputs: Vec<(ScoreSpec, f64)>, keys: &[EntityKey]| {
        let spec = ScoreSpec::Fuse { inputs, method: FuseMethod::LinearNormalized };
        scores(docs.run(scored(literal(keys), spec), HITS))
    };
    // Scores of 1, 1/2 and 1/4 are 3/4 apart.
    let stretched = [(keys[0], 3.0), (keys[1], 3.0 * (0.25 / 0.75)), (keys[2], 0.0)];
    assert_eq!(fuse(vec![(at.clone(), 3.0)], &keys), stretched);
    // Parts that score every document alike give all of them their whole weight, or nothing when that score is 0.
    assert_eq!(fuse(vec![(at, 3.0)], &keys[1..2]), [(keys[1], 3.0)]);
    assert_eq!(fuse(vec![(seen, 3.0)], &keys), [0, 1, 2].map(|n| (keys[n], 0.0)));
}

/// A search that had to look further than its first window holds only its page, like one that had not.
#[test]
fn a_fused_page_holds_the_same_however_far_it_was_searched() {
    let docs = Docs::new(
        [("title", RawFieldKind::String)],
        [
            ("words", RawIndexKind::Text { fields: vec![("title".into(), 1)] }),
            ("cited", RawIndexKind::Rank { relations: vec!["CITES".into()], weighted: false }),
        ],
    );
    // Nobody cites anyone, so documents rank by key.
    let keys = docs.add(
        (0..300)
            .map(|n| [("title", text(["other", "first", "last"][usize::from(n == 0) + 2 * usize::from(n == 299)]))]),
    );
    let cited = docs.index("cited");
    elmdb_projections::rank::flush_rank(&docs.engine, cited).unwrap();
    let rank = || ScoreSpec::RankIndex { index_id: cited };
    let page = |inputs: Vec<(ScoreSpec, f64)>| {
        let spec = ScoreSpec::Fuse { inputs, method: FuseMethod::Rrf { k: 60.0 } };
        let output = docs.run(best(1, docs.all(), spec), HITS);
        (held(&output), scores(output))
    };
    let (once, hits) = page(vec![(rank(), 1.0)]);
    assert_eq!(hits, [(keys[0], 1.0 / 61.0)]);
    // Every share of the smallest number is 0, so nothing is settled until the last document is seen.
    assert_eq!(page(vec![(rank(), f64::from_bits(1))]), (once, vec![(keys[0], 0.0)]));

    // The first window holds 256 documents. The rank of the last one is looked up by itself.
    let search = |word| words(docs.index("words"), word);
    let first = page(vec![(search("first"), 100.0), (rank(), 1.0)]);
    assert_eq!(first, (once, vec![(keys[0], 100.0 / 61.0 + 1.0 / 61.0)]));
    let last = page(vec![(search("last"), 100.0), (rank(), 1.0)]);
    assert_eq!(last, (once, vec![(keys[299], 100.0 / 61.0 + 1.0 / 360.0)]));
}
