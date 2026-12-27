//! Text search as a caller sees it: which notes a query finds and in what order. The expected results come from
//! the notes themselves, never from the index.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use elmdb_engine::{Engine, RawSchema};
use elmdb_projections::{BuildPolicy, ProjectionRegistry, text};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvRead};
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};

const BODY_WEIGHT: u32 = 2;

struct Notes {
    engine: Engine<SimKvStore, SimClock>,
    registry: Arc<ProjectionRegistry<SimKvStore>>,
    bodies: BTreeMap<String, String>,
}

impl Notes {
    fn new() -> Self {
        let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let store = SimKvStore::new(SimKvConfig::default());
        let clock = SimClock::new(1_700_000_000_000);
        let engine = Engine::open_with_projections(store, clock, Arc::clone(&registry) as _).unwrap();
        let schema: RawSchema = serde_json::from_value(serde_json::json!({"types": {"Note": {
            "fields": {"body": {"type": "string"}},
            "indexes": {"words": {"kind": "text", "fields": [["body", BODY_WEIGHT]]}},
        }}}))
        .unwrap();
        engine.set_schema(&schema).unwrap();
        Self { engine, registry, bodies: BTreeMap::new() }
    }

    fn with(bodies: &[(&str, &str)]) -> Self {
        let mut notes = Self::new();
        for (id, body) in bodies {
            notes.set(id, body);
        }
        notes
    }

    fn set(&mut self, id: &str, body: &str) {
        let fields = vec![("body".to_owned(), CanonicalValue::String(body.to_owned()))];
        let op = if self.bodies.insert(id.to_owned(), body.to_owned()).is_some() {
            WireOp::Patch { target: EntityTarget::ExternalId(id.to_owned()), fields }
        } else {
            WireOp::Create { type_name: "Note".to_owned(), external_id: Some(id.to_owned()), fields }
        };
        self.engine.execute_batch(&[op]).unwrap();
    }

    fn destroy(&mut self, id: &str) {
        if self.bodies.remove(id).is_some() {
            self.engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId(id.to_owned()) }]).unwrap();
        }
    }

    fn assert_clean(&self) {
        let report = self.registry.check(&self.engine, None).unwrap();
        assert!(report.is_ok(), "{:?}", report.mismatches);
    }

    /// Hits as `(note, score)`, best first.
    fn search(&self, search: &Search<'_>) -> Vec<(String, f64)> {
        self.engine
            .with_read_pinned(|txn, schema| {
                let db = txn.open_subdb_existing(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?.unwrap();
                let phrase: Option<Vec<String>> = search.phrase.map(|p| p.iter().map(|s| (*s).to_owned()).collect());
                let phrase = phrase.map(|p| text::analyze_phrase(&p));
                let (hits, _) = text::search_bmw_full(
                    txn,
                    db,
                    search.query,
                    search.top_k,
                    search.require_all,
                    search.prefix,
                    phrase.as_deref(),
                    None,
                )?;
                hits.into_iter()
                    .map(|hit| {
                        let row = elmdb_engine::read_row_header(txn, &self.engine.dbs(), hit.key)?.unwrap();
                        Ok((row.ext_id, hit.score))
                    })
                    .collect()
            })
            .unwrap()
    }

    fn ids(&self, search: &Search<'_>) -> BTreeSet<String> {
        self.search(search).into_iter().map(|(id, _)| id).collect()
    }

    /// Notes that contain `phrase`, by way of a query for one of its words.
    fn with_phrase(&self, query: &str, phrase: &[&str]) -> BTreeSet<String> {
        self.ids(&Search { query, phrase: Some(phrase), ..Search::any("") })
    }
}

#[derive(Clone, Copy)]
struct Search<'a> {
    query: &'a str,
    top_k: usize,
    require_all: bool,
    prefix: bool,
    phrase: Option<&'a [&'a str]>,
}

impl<'a> Search<'a> {
    fn any(query: &'a str) -> Self {
        Self { query, top_k: 100, require_all: false, prefix: false, phrase: None }
    }
    fn all(query: &'a str) -> Self {
        Self { require_all: true, ..Self::any(query) }
    }
    fn prefixes(self) -> Self {
        Self { prefix: true, ..self }
    }
}

fn set(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// The tokenizer cuts these differently within a longer text.
#[test]
fn a_word_that_begins_with_digits_is_found_after_words_in_another_script() {
    let notes = Notes::with(&[
        ("ru", "печать 3d модели"),
        ("ja", "印刷 3d"),
        ("ko", "프린트 3D"),
        ("id", "заказ 12ab34cd-5ef6"),
        ("en", "print 3d models"),
        ("other", "печать 3 модели"),
    ]);
    notes.assert_clean();
    assert_eq!(notes.ids(&Search::all("3d")), set(&["en", "ja", "ko", "ru"]));
    assert_eq!(notes.ids(&Search::all("печать 3d")), set(&["ru"]));
    assert_eq!(notes.ids(&Search::all("12ab34cd")), set(&["id"]));
    assert_eq!(notes.ids(&Search::all("5ef6")), set(&["id"]));
}

#[test]
fn a_camel_case_word_is_found_in_any_casing() {
    for (camel, plain, part) in [
        ("JavaScript", "javascript", "script"),
        ("GitHub", "github", "hub"),
        ("iPhone", "iphone", "phone"),
        ("McDonald", "mcdonald", "donald"),
        ("readOnly", "readonly", "only"),
        ("MongoDBError", "mongodberror", "db"),
    ] {
        let notes = Notes::with(&[
            ("camel", &format!("we met {camel} yesterday")),
            ("plain", &format!("we met {plain} yesterday")),
            ("other", "we met nobody yesterday"),
        ]);
        notes.assert_clean();
        for query in [camel, plain, &plain.to_uppercase()] {
            for query in [query.to_owned(), format!("{query} yesterday"), format!("yesterday {query}")] {
                assert_eq!(notes.ids(&Search::all(&query)), set(&["camel", "plain"]), "{query}");
            }
            assert_eq!(notes.ids(&Search::any(query)), set(&["camel", "plain"]), "{query}");
        }
        assert_eq!(notes.ids(&Search::all(part)), set(&["camel"]), "{part}: a part still finds the word");
    }
}

#[test]
fn a_camel_case_query_still_finds_its_parts_and_ranks_the_word_first() {
    let mut notes = Notes::with(&[
        ("java", "java coffee from an island"),
        ("parts", "the java runtime has a script engine"),
        ("camel", "a guide to JavaScript for everyone here"),
        ("plain", "a guide to javascript for everyone here"),
    ]);
    for i in 0..20 {
        notes.set(&format!("filler{i}"), "nothing of interest in this note");
    }
    let ranked: Vec<String> = notes.search(&Search::any("JavaScript")).into_iter().map(|(id, _)| id).collect();
    assert_eq!(ranked.len(), 4);
    assert_eq!(BTreeSet::from_iter(ranked[..2].to_vec()), set(&["camel", "plain"]), "{ranked:?}");
    assert_eq!(ranked[3], "java");
    assert_eq!(notes.ids(&Search::all("JavaScript")), set(&["camel", "plain", "parts"]));
}

#[test]
fn a_phrase_matches_a_camel_case_word_anywhere_in_it() {
    let notes = Notes::with(&[
        ("camel", "I use JavaScript daily at work"),
        ("plain", "I use javascript daily at work"),
        ("twice", "I use javascript javascript daily"),
        ("apart", "I use java or script daily"),
    ]);
    for phrase in [
        &["use", "javascript", "daily"][..],
        &["use", "JavaScript", "daily"],
        &["use JavaScript daily at"],
        &["JAVASCRIPT", "daily", "at"],
        &["I", "use", "Javascript", "daily"],
    ] {
        assert_eq!(notes.with_phrase("use", phrase), set(&["camel", "plain"]), "{phrase:?}");
    }
    assert_eq!(notes.with_phrase("use", &["use", "javascript"]), set(&["camel", "plain", "twice"]));
    assert_eq!(notes.with_phrase("use", &["javascript", "javascript", "daily"]), set(&["twice"]));
    // Its parts are still words of the text.
    assert_eq!(notes.with_phrase("use", &["java", "script", "daily"]), set(&["camel"]));
    assert_eq!(notes.with_phrase("use", &["script", "daily"]), set(&["camel", "apart"]));
    for phrase in [&["use", "daily"][..], &["javascript", "use"], &["use", "script"], &["javascript", "at"]] {
        assert_eq!(notes.with_phrase("use", phrase), set(&[]), "{phrase:?}");
    }
}

#[test]
fn a_phrase_skips_elements_without_a_word() {
    let notes = Notes::with(&[
        ("and", "watch Tom & Jerry tonight"),
        ("plain", "watch tom\u{2026} jerry tonight"),
        ("apart", "watch Tom and Jerry tonight"),
        ("reverse", "watch Jerry & Tom tonight"),
    ]);
    for phrase in [
        &["Tom", "&", "Jerry"][..],
        &["Tom", "Jerry"],
        &["Tom & Jerry"],
        &["-", "Tom", "", " ", "Jerry", "!?"],
        &["\u{201c}Tom", "&", "Jerry\u{201d}", "\u{2026}", "tonight"],
    ] {
        assert_eq!(notes.with_phrase("watch", phrase), set(&["and", "plain"]), "{phrase:?}");
    }
    // Symbols that are words of the text stay part of a phrase.
    let notes = Notes::with(&[("arrow", "ship \u{1f680} now"), ("words", "ship it now")]);
    assert_eq!(notes.with_phrase("ship", &["ship", "\u{1f680}", "now"]), set(&["arrow"]));
    assert_eq!(notes.with_phrase("ship", &["ship", "now"]), set(&[]));
    // A phrase without any word asks for nothing.
    assert_eq!(notes.with_phrase("ship", &["&", "..."]), set(&["arrow", "words"]));
}

#[test]
fn codes_are_found_with_and_without_a_camel_case_name() {
    let notes = Notes::with(&[
        ("code", "see THR-12 for details"),
        ("apart", "see thr and 12 for details"),
        ("camel", "see ProjectX fooBar-12 for details"),
        ("plain", "see projectx foobar-12 for details"),
    ]);
    for query in ["THR-12", "thr-12"] {
        assert_eq!(notes.ids(&Search::all(query)), set(&["code"]), "{query}");
        assert_eq!(notes.with_phrase("see", &["see", query, "for"]), set(&["code"]), "{query}");
    }
    for query in ["fooBar-12", "foobar-12", "FOOBAR-12"] {
        assert_eq!(notes.ids(&Search::all(query)), set(&["camel", "plain"]), "{query}");
        assert_eq!(notes.with_phrase("see", &[query, "for"]), set(&["camel", "plain"]), "{query}");
    }
    assert_eq!(notes.ids(&Search::all("Bar-12")), set(&["camel"]));
}

#[test]
fn a_joined_word_too_long_to_index_is_still_found_by_its_parts() {
    let long = "aB".repeat(200_000);
    let notes = Notes::with(&[("blob", &format!("before {long}Needle after")), ("other", "before after")]);
    assert_eq!(notes.ids(&Search::all("needle")), set(&["blob"]));
    assert_eq!(notes.with_phrase("before", &["needle", "after"]), set(&["blob"]));
    let name = format!("{}Needle", "Long".repeat(40));
    assert_eq!(text::analyze_phrase(&[name]).last().unwrap(), &("needle".to_owned(), 40));
}

#[test]
fn highlights_cover_a_camel_case_word_whatever_the_casing_of_the_query() {
    let notes = Notes::with(&[("camel", "né: JavaScript, javascript and scripts")]);
    let marked = |query: &str, phrase: Option<&[&str]>, prefix: bool| -> Vec<String> {
        notes
            .engine
            .with_read_pinned(|txn, schema| {
                let dbs = notes.engine.dbs();
                let key = elmdb_engine::lookup_ext_id_in_txn(txn, &dbs, "camel")?.unwrap();
                let row = elmdb_engine::read_packed_row(txn, &dbs, key)?.unwrap();
                let field = schema.type_by_name("Note").unwrap().field_by_name("body").unwrap().id;
                let phrase: Option<Vec<String>> = phrase.map(|p| p.iter().map(|s| (*s).to_owned()).collect());
                let spans = text::compute_highlights(&row, &[(field, "body")], query, phrase.as_deref(), prefix);
                let utf16: Vec<u16> = notes.bodies["camel"].encode_utf16().collect();
                let spans = spans.get("body").cloned().unwrap_or_default();
                Ok(spans.into_iter().map(|(_, s, e)| String::from_utf16(&utf16[s..e]).unwrap()).collect())
            })
            .unwrap()
    };
    for prefix in [false, true] {
        assert_eq!(marked("javascript", None, prefix), ["JavaScript", "javascript"]);
        assert_eq!(marked("JavaScript", None, false), ["JavaScript", "javascript"]);
        assert_eq!(marked("", Some(&["javascript", "javascript", "and"]), prefix), ["JavaScript, javascript and"]);
    }
    assert_eq!(marked("script", None, false), ["Script"]);
    assert_eq!(marked("scr", None, false), [""; 0]);
    assert_eq!(marked("scr", None, true), ["Script", "scripts"]);
    assert_eq!(marked("jav an", None, true), ["JavaScript", "javascript", "and"]);
}

// ---------------------------------------------------------------------------
// Ranking against BM25F computed from the notes
// ---------------------------------------------------------------------------

/// Splits a word of `VOCABULARY` into its parts.
fn parts(word: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for c in word.chars() {
        if c.is_uppercase() || out.is_empty() {
            out.push(String::new());
        }
        out.last_mut().unwrap().extend(c.to_lowercase());
    }
    out
}

/// Terms of a note with their counts, and its number of words.
fn terms(body: &str) -> (BTreeMap<String, u32>, usize) {
    let mut counts = BTreeMap::new();
    let mut words = 0;
    for word in body.split_whitespace() {
        let parts = parts(word);
        words += parts.len();
        if parts.len() > 1 {
            *counts.entry(parts.concat()).or_default() += 1;
        }
        for part in parts {
            *counts.entry(part).or_default() += 1;
        }
    }
    (counts, words)
}

/// The score of every note that `search` finds, without its `top_k`.
fn expected(notes: &Notes, search: &Search<'_>) -> BTreeMap<String, f64> {
    let docs: Vec<(&String, BTreeMap<String, u32>, f64)> = notes
        .bodies
        .iter()
        .map(|(id, body)| {
            let (counts, words) = terms(body);
            (id, counts, (words as f64 * f64::from(BODY_WEIGHT)).max(1.0))
        })
        .collect();
    let average = (docs.iter().map(|(_, _, len)| len).sum::<f64>() / docs.len() as f64).max(1.0);
    let mut holders: BTreeMap<&str, f64> = BTreeMap::new();
    for term in docs.iter().flat_map(|(_, counts, _)| counts.keys()) {
        *holders.entry(term).or_default() += 1.0;
    }
    let score = |term: &str, counts: &BTreeMap<String, u32>, len: f64| {
        let matching =
            |(found, _): &(&String, &u32)| if search.prefix { found.starts_with(term) } else { *found == term };
        let score_of = |(found, count): (&String, &u32)| {
            let tf = f64::from(count * BODY_WEIGHT);
            let holders = holders[found.as_str()];
            let idf = (1.0 + (docs.len() as f64 - holders + 0.5) / (holders + 0.5)).ln();
            idf * tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * len / average))
        };
        counts.iter().filter(matching).map(score_of).reduce(f64::max)
    };
    let require_all = search.require_all;
    let words: BTreeSet<&str> = search.query.split_whitespace().collect();
    let mut out = BTreeMap::new();
    for (id, counts, len) in &docs {
        let scores: Vec<f64> = words
            .iter()
            .filter_map(|word| {
                let parts = parts(word);
                let whole = score(&parts.concat(), counts, *len).map(|s| s * parts.len() as f64);
                if parts.len() == 1 {
                    return whole;
                }
                let found: Vec<f64> = parts.iter().filter_map(|part| score(part, counts, *len)).collect();
                let enough = found.len() == parts.len() || (!require_all && !found.is_empty());
                whole.into_iter().chain(enough.then(|| found.iter().sum())).reduce(f64::max)
            })
            .collect();
        if !scores.is_empty() && (!require_all || scores.len() == words.len()) {
            out.insert((*id).clone(), scores.iter().sum());
        }
    }
    out
}

const VOCABULARY: [&str; 14] = [
    "the",
    "the",
    "the",
    "note",
    "note",
    "java",
    "script",
    "javascript",
    "JavaScript",
    "gitHub",
    "github",
    "hub",
    "readOnlyMode",
    "rare",
];

fn random_text(rng: &mut SimRng, words: usize) -> String {
    let words: Vec<&str> = (0..words).map(|_| VOCABULARY[rng.gen_range(VOCABULARY.len())]).collect();
    words.join(" ")
}

fn assert_brute_force_ranking(notes: &Notes, search: &Search<'_>, context: &str) {
    let expected = expected(notes, search);
    let mut best: Vec<f64> = expected.values().copied().collect();
    best.sort_by(|a, b| b.total_cmp(a));
    for top_k in [1, 3, 10, 1_000] {
        let hits = notes.search(&Search { top_k, ..*search });
        let context = format!("{context}, require_all {}, prefix {}, top_k {top_k}", search.require_all, search.prefix);
        assert_eq!(hits.len(), top_k.min(best.len()), "{context}");
        for ((id, score), best) in hits.iter().zip(&best) {
            assert!((score - best).abs() < 1e-9, "{context}: got {score}, expected {best}");
            assert!((score - expected[id]).abs() < 1e-9, "{context}: {id}");
        }
    }
}

#[test]
fn ranking_equals_brute_force_through_updates_and_deletes() {
    let mut rng = SimRng::seeded(17);
    let mut notes = Notes::new();
    for i in 0..300 {
        let words = 1 + rng.gen_range(40);
        notes.set(&format!("n{i}"), &random_text(&mut rng, words));
    }
    for round in 0..6 {
        for _ in 0..60 {
            let id = format!("n{}", rng.gen_range(320));
            match (rng.gen_range(4), notes.bodies.get(&id).cloned()) {
                (0, _) => notes.destroy(&id),
                // Longer and shorter versions of the same note, so its length changes under kept words.
                (1, Some(body)) => notes.set(&id, &format!("{body} {}", random_text(&mut rng, 3))),
                (2, Some(body)) => notes.set(&id, body.split_whitespace().next().unwrap()),
                _ => {
                    let words = 1 + rng.gen_range(40);
                    notes.set(&id, &random_text(&mut rng, words));
                }
            }
        }
        notes.assert_clean();
        for query in [
            "the",
            "rare",
            "JavaScript",
            "javascript",
            "java script",
            "the JavaScript",
            "gitHub rare",
            "readOnlyMode the",
            "JavaScript gitHub note",
            "hub github",
            "missing the",
            "readOnlyMode missing",
        ] {
            for search in [Search::any(query), Search::all(query), Search::any(query).prefixes()] {
                assert_brute_force_ranking(&notes, &search, &format!("round {round}, {query:?}"));
            }
        }
    }
}

/// The `i`th of many different words that start with `start`.
fn numbered_word(start: &str, mut i: usize) -> String {
    let mut word = start.to_owned();
    for _ in 0..3 {
        word.push(char::from(b'a' + (i % 26) as u8));
        i /= 26;
    }
    word
}

#[test]
fn a_prefix_finds_every_word_that_starts_with_it() {
    for words in [1, 63, 64, 65, 66, 501] {
        let mut notes = Notes::new();
        for i in 0..words {
            // The first words are in many notes, so a choice of the most common ones would drop the others.
            for copy in 0..if i < 3 { 40 } else { 1 } {
                notes.set(&format!("note{i}-{copy}"), &format!("about {}", numbered_word("con", i)));
            }
        }
        let last = numbered_word("con", words - 1);
        notes.set("zebra", &format!("zebra {last}"));
        let every: BTreeSet<String> = notes.bodies.keys().cloned().collect();
        let search = |search: Search<'_>| notes.ids(&Search { top_k: 10_000, ..search });
        assert_eq!(search(Search::any("con").prefixes()), every, "{words} words");
        assert_eq!(search(Search::all("con").prefixes()), every, "{words} words");
        assert_eq!(search(Search::all("zebra con").prefixes()), set(&["zebra"]), "{words} words");
        assert_eq!(search(Search::all("con zeb").prefixes()), set(&["zebra"]), "{words} words");
        assert_eq!(search(Search::any("con")), set(&[]), "without prefix a word stands for itself");
    }
}

#[test]
fn prefix_ranking_equals_brute_force_on_both_sides_of_the_cursor_limit() {
    let mut rng = SimRng::seeded(23);
    let mut notes = Notes::new();
    let text = |rng: &mut SimRng| -> String {
        // About 40 words start with "few" and 700 with "ma".
        let words = (0..1 + rng.gen_range(12)).map(|_| match rng.gen_range(4) {
            0 => numbered_word("few", rng.gen_range(40)),
            1 => "common".to_owned(),
            2 => format!("ma{}", numbered_word("N", rng.gen_range(300)).to_lowercase()),
            _ => numbered_word("ma", rng.gen_range(400)),
        });
        words.collect::<Vec<_>>().join(" ")
    };
    for i in 0..600 {
        // Entities of other notes in between leave gaps in the key range.
        notes.set(&format!("n{i}"), &text(&mut rng));
    }
    for i in (0..600).filter(|i| i % 7 == 0 || (130..260).contains(i)) {
        notes.destroy(&format!("n{i}"));
    }
    for i in 0..100 {
        notes.set(&format!("n{}", i * 5), &text(&mut rng));
    }
    notes.assert_clean();
    for query in [
        "ma",
        "few",
        "m",
        "man",
        "maa",
        "common ma",
        "few ma",
        "ma few common",
        "fewa man",
        "missing ma",
        "maN",
        "commonMa",
    ] {
        for search in [Search::any(query).prefixes(), Search::all(query).prefixes()] {
            assert_brute_force_ranking(&notes, &search, &format!("{query:?}"));
        }
    }
}

#[test]
fn a_prefix_too_broad_for_the_memory_budget_fails_instead_of_dropping_words() {
    let mut notes = Notes::new();
    for i in 0..500 {
        notes.set(&format!("n{i}"), &numbered_word("con", i));
    }
    let search = |max_bytes: usize| {
        notes.engine.with_read_pinned(|txn, schema| {
            let db = txn.open_subdb_existing(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?.unwrap();
            let mut used = 0;
            let mut budget = elmdb_projections::ScanBudget::new(&mut used, max_bytes, None);
            text::search_bmw_full_budgeted(txn, db, "con", 1_000, false, true, None, None, &mut budget)
        })
    };
    assert_eq!(search(10_000).unwrap_err().code, elmdb_wire::ErrorCode::ResourceLimit);
    assert_eq!(search(100_000).unwrap().0.len(), 500);
}
