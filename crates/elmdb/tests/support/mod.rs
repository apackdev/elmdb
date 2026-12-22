//! Deterministic maintenance and graph workloads shared by Criterion benchmarks, the isolated
//! `dhat` heap-growth gate, and Callgrind instruction counts.

use std::collections::BTreeMap;

use elmdb::protocol::{
    FieldDefinition, FieldSpec, IndexDefinition, ProtocolCardinality, QueryAnswerBody, QueryFilter, QueryScore,
    QuerySource, QuerySpec, QueryStep, QueryTerminal, RelationDefinition, Schema, TypeDefinition,
};
use elmdb::{BuildPolicy, CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, WireOp};
use serde_json::json;

pub struct Fixture {
    // Close the database before removing its files, also on Windows.
    pub db: Database,
    pub directory: tempfile::TempDir,
    pub rows: usize,
}

/// Which documents a benchmark graph's links reach.
#[derive(Clone, Copy)]
enum Links {
    /// Far across the graph, every document linked about as often, so all their scores are alike.
    Spread,
    /// The documents just after it.
    Near,
    /// Earlier documents far more often than later ones, a few of them hubs.
    Hubs,
    /// Mostly within its group of `CLUSTER`, as documents on one subject link, one link in twenty anywhere.
    Clustered,
}

/// How many documents a clustered graph's groups hold.
#[allow(dead_code)]
pub const CLUSTER: usize = 100;

fn hub_target(i: usize, j: usize, rows: usize, seed: u64) -> usize {
    let mut z = (((i as u64) << 16 | j as u64) ^ (seed << 48)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    let uniform = ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64;
    ((uniform.powi(4) * rows as f64) as usize).min(rows - 1)
}

fn clustered_target(i: usize, j: usize, rows: usize) -> usize {
    let mut z = ((i as u64) << 16 | j as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    if z.is_multiple_of(20) {
        (z >> 8) as usize % rows
    } else {
        (i / CLUSTER * CLUSTER + (z >> 8) as usize % CLUSTER).min(rows - 1)
    }
}

fn open_bench_db(dir: &std::path::Path, schema: &Schema) -> Database {
    let db = Database::open(dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .unwrap();
    db.set_schema(schema).unwrap();
    db
}

fn seed_in_chunks(db: &Database, ops: &[WireOp]) {
    for chunk in ops.chunks(500) {
        db.execute_batch(chunk).unwrap();
    }
}

impl Fixture {
    /// Eight 96-byte indexed values per entity, optional text with 16 distinct words per document,
    /// and optional 8 KiB relation payloads. Seeding and initial derivation happen outside all
    /// measurement windows.
    #[allow(dead_code)]
    pub fn new(rows: usize, text: bool, relations: bool) -> Self {
        Self::with_tags(rows, 96, text, relations)
    }

    /// The same, each value `tag_bytes` long (`tag0` indexed as `"tags"`, and when `tag_bytes > 96`,
    /// seven additional value indexes `tag1..tag7` so full rebuild/check stresses multi-index spill).
    #[allow(dead_code)]
    pub fn with_tags(rows: usize, tag_bytes: usize, text: bool, relations: bool) -> Self {
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "tags".into(),
            IndexDefinition::Value {
                fields: vec!["tag0".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        );
        let multi_tag_indexes = tag_bytes > 96;
        if multi_tag_indexes {
            for j in 1..8 {
                indexes.insert(
                    format!("tag{j}"),
                    IndexDefinition::Value {
                        fields: vec![format!("tag{j}")],
                        unique: false,
                        store_ext_id: true,
                        include: vec![],
                        preview_field: None,
                    },
                );
            }
        }
        if text {
            indexes.insert("text".into(), IndexDefinition::Text { fields: vec![("body".into(), 100)] });
        }
        let mut fields = BTreeMap::new();
        fields.insert("tag0".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        if multi_tag_indexes {
            for j in 1..8 {
                fields.insert(
                    format!("tag{j}"),
                    FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false },
                );
            }
        }
        fields.insert(
            "tags".into(),
            FieldDefinition {
                kind: FieldSpec::List { of: Box::new(FieldSpec::String) },
                optional: false,
                nullable: false,
            },
        );
        fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        let mut types = BTreeMap::new();
        types.insert("Doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
        let mut rels = BTreeMap::new();
        rels.insert(
            "refs".into(),
            RelationDefinition { cardinality: ProtocolCardinality::ManyToMany, ..Default::default() },
        );
        let schema = Schema { dollar_schema: None, types, relations: rels };

        let directory = tempfile::tempdir().unwrap();
        let db = open_bench_db(directory.path(), &schema);

        let word = |mut n: usize| {
            let mut out = String::from("word");
            for _ in 0..6 {
                out.push((b'a' + (n % 26) as u8) as char);
                n /= 26;
            }
            out
        };

        let pad = "x".repeat(tag_bytes.saturating_sub(5));
        let tag_strings: Vec<String> = (0..8).map(|j| format!("tag{j:02}{pad}")).collect();
        let mut ops = Vec::with_capacity(rows);
        for i in 0..rows {
            let body = if text {
                (0..16).map(|j| word(i * 16 + j)).collect::<Vec<_>>().join(" ")
            } else {
                "body ".repeat(200)
            };
            let tags: Vec<CanonicalValue> = tag_strings.iter().cloned().map(CanonicalValue::String).collect();
            let mut row_fields = vec![
                ("tag0".into(), CanonicalValue::String(tag_strings[0].clone())),
                ("tags".into(), CanonicalValue::Array(tags)),
                ("body".into(), CanonicalValue::String(body)),
            ];
            if multi_tag_indexes {
                for (j, tag) in tag_strings.iter().enumerate().skip(1) {
                    row_fields.push((format!("tag{j}"), CanonicalValue::String(tag.clone())));
                }
            }
            ops.push(WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("Doc-{i:08}")),
                fields: row_fields,
            });
        }
        seed_in_chunks(&db, &ops);
        drop(ops);

        if relations {
            let payload = "r".repeat(8192);
            let rel_ops: Vec<WireOp> = (0..rows)
                .map(|i| WireOp::Link {
                    source: EntityTarget::ExternalId(format!("Doc-{i:08}")),
                    rel_kind: "refs".into(),
                    target: EntityTarget::ExternalId(format!("Doc-{:08}", (i + 1) % rows)),
                    weight: None,
                    info: Some(CanonicalValue::String(payload.clone())),
                })
                .collect();
            seed_in_chunks(&db, &rel_ops);
        }

        Self { db, directory, rows }
    }

    /// One document per entity, each embedded in a `dims`-dimension SQ8 HNSW vector index.
    #[allow(dead_code)]
    pub fn with_vectors(rows: usize, dims: usize) -> Self {
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "meaning".into(),
            IndexDefinition::Vector { fields: vec!["body".into()], dims: dims as u32, quantization: "sq8".into() },
        );
        let mut fields = BTreeMap::new();
        fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        let mut types = BTreeMap::new();
        types.insert("Doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
        let schema = Schema { dollar_schema: None, types, relations: BTreeMap::new() };

        let directory = tempfile::tempdir().unwrap();
        let db = open_bench_db(directory.path(), &schema);

        let ops: Vec<WireOp> = (0..rows)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("Doc-{i:08}")),
                fields: vec![("body".into(), CanonicalValue::String(format!("document {i}")))],
            })
            .collect();
        seed_in_chunks(&db, &ops);
        const EMB_BATCH: usize = 500;
        for chunk_start in (0..rows).step_by(EMB_BATCH) {
            let chunk_end = (chunk_start + EMB_BATCH).min(rows);
            let owned: Vec<(String, [Vec<f32>; 1])> = (chunk_start..chunk_end)
                .map(|i| {
                    let vector: Vec<f32> = (0..dims).map(|d| ((i * dims + d) as f32 * 0.618).sin()).collect();
                    (format!("Doc-{i:08}"), [vector])
                })
                .collect();
            let batch: Vec<(&str, &str, &[Vec<f32>])> =
                owned.iter().map(|(id, vecs)| ("meaning", id.as_str(), vecs.as_slice())).collect();
            db.set_embeddings_batch(&batch).unwrap();
        }
        Self { db, directory, rows }
    }

    /// Documents each linked to `degree` others by `refs`, chosen deterministically.
    #[allow(dead_code)]
    pub fn graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, false, false, Links::Spread)
    }

    /// The same graph with a `Rank` index (`docRank`).
    #[allow(dead_code)]
    pub fn ranked_graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, false, true, Links::Spread)
    }

    /// A graph whose links stay near (each document links the `degree` after it), with `docRank`.
    #[allow(dead_code)]
    pub fn ranked_local_graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, false, true, Links::Near)
    }

    /// A power-law hub graph with `docRank`.
    #[allow(dead_code)]
    pub fn ranked_hub_graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, false, true, Links::Hubs)
    }

    /// A clustered topic graph with `docRank`.
    #[allow(dead_code)]
    pub fn ranked_clustered_graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, false, true, Links::Clustered)
    }

    /// The same graph with `refs` declared weighted, each edge weighing 1..=4.
    #[allow(dead_code)]
    pub fn weighted_graph(rows: usize, degree: usize) -> Self {
        Self::graph_of(rows, degree, true, false, Links::Spread)
    }

    fn graph_of(rows: usize, degree: usize, weighted: bool, ranked: bool, links: Links) -> Self {
        let make_schema = |with_rank: bool| {
            let mut indexes = BTreeMap::new();
            if with_rank {
                indexes.insert("docRank".into(), IndexDefinition::Rank { relations: vec!["refs".into()], weighted });
            }
            let mut fields = BTreeMap::new();
            fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
            let mut types = BTreeMap::new();
            types.insert("Doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
            let mut relations = BTreeMap::new();
            relations.insert(
                "refs".into(),
                RelationDefinition { cardinality: ProtocolCardinality::ManyToMany, weighted, ..Default::default() },
            );
            Schema { dollar_schema: None, types, relations }
        };

        let directory = tempfile::tempdir().unwrap();
        // Seed entities and edges before attaching `docRank` so the rank index builds once over the
        // completed graph rather than running 100+ incremental push passes during fixture setup.
        let db = open_bench_db(directory.path(), &make_schema(false));

        let creates: Vec<WireOp> = (0..rows)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("Doc-{i:08}")),
                fields: vec![("body".into(), CanonicalValue::String("d".into()))],
            })
            .collect();
        seed_in_chunks(&db, &creates);
        drop(creates);

        let mut link_ops = Vec::with_capacity(rows * degree);
        for i in 0..rows {
            let target = |j: usize| match links {
                Links::Spread => (i * 31 + j * 977) % rows,
                Links::Near => (i + j) % rows,
                Links::Clustered => clustered_target(i, j, rows),
                Links::Hubs => hub_target(i, j, rows, 0),
            };
            let mut targets: Vec<usize> = (1..=degree).map(target).filter(|&t| t != i).collect();
            targets.sort_unstable();
            targets.dedup();
            for t in targets {
                link_ops.push(WireOp::Link {
                    source: EntityTarget::ExternalId(format!("Doc-{i:08}")),
                    rel_kind: "refs".into(),
                    target: EntityTarget::ExternalId(format!("Doc-{t:08}")),
                    weight: weighted.then_some((((i + t) % 4 + 1) as f64).to_bits()),
                    info: None,
                });
            }
        }
        seed_in_chunks(&db, &link_ops);
        if ranked {
            db.set_schema(&make_schema(true)).unwrap();
        }
        while db.drive_background_work(10_000).unwrap() {}
        Self { db, directory, rows }
    }

    /// A graph read over every document matching the benchmark case names on `main`.
    #[allow(dead_code)]
    pub fn graph_read(&self, read: &str) -> QuerySpec {
        let source = QuerySource::Type { type_name: "Doc".into(), include_trashed: false };
        match read {
            "rank" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["refs".into()],
                    weighted: false,
                    seeds: vec![],
                    damping: 0.85,
                    iterations: 100,
                    tolerance: 1e-6,
                }],
                terminal: None,
                explain: false,
            },
            "rankWeighted" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["refs".into()],
                    weighted: true,
                    seeds: vec![],
                    damping: 0.85,
                    iterations: 100,
                    tolerance: 1e-6,
                }],
                terminal: None,
                explain: false,
            },
            "rankCounted" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["refs".into()],
                    weighted: false,
                    seeds: vec![],
                    damping: 0.85,
                    iterations: 100,
                    tolerance: 1e-6,
                }],
                terminal: Some(QueryTerminal::Count),
                explain: false,
            },
            "ranked" => QuerySpec {
                source,
                steps: vec![
                    QueryStep::Score { spec: QueryScore::RankIndex { index: "docRank".into() } },
                    QueryStep::OrderSlice {
                        by: "score".into(),
                        field: None,
                        dir: "desc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: None,
                        offset: None,
                        limit: Some(10),
                    },
                ],
                terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
                explain: false,
            },
            "personalized" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["refs".into()],
                    weighted: false,
                    seeds: vec![("Doc-00000000".into(), 1.0)],
                    damping: 0.85,
                    iterations: 100,
                    tolerance: 1e-6,
                }],
                terminal: None,
                explain: false,
            },
            "communities" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphLeiden {
                    rel_kinds: vec!["refs".into()],
                    weighted: false,
                    resolution: 1.0,
                    seed: 42,
                    iterations: 10,
                }],
                terminal: None,
                explain: false,
            },
            "topological" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphTopoSort { rel_kinds: vec!["refs".into()] }],
                terminal: None,
                explain: false,
            },
            "similar" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphJaccard {
                    rel_kinds: vec!["refs".into()],
                    dir: "both".into(),
                    seed_id: "Doc-00000000".into(),
                    top_k: 10,
                }],
                terminal: None,
                explain: false,
            },
            "similarAdamicAdar" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphAdamicAdar {
                    rel_kinds: vec!["refs".into()],
                    dir: "both".into(),
                    seed_id: "Doc-00000000".into(),
                    top_k: 10,
                }],
                terminal: None,
                explain: false,
            },
            "strongComponents" => QuerySpec {
                source,
                steps: vec![QueryStep::GraphScc { rel_kinds: vec!["refs".into()] }],
                terminal: None,
                explain: false,
            },
            _ => QuerySpec {
                source,
                steps: vec![QueryStep::GraphWeakComponents { rel_kinds: vec!["refs".into()] }],
                terminal: None,
                explain: false,
            },
        }
    }

    /// Verifies a graph read's answer before timing it.
    #[allow(dead_code)]
    pub fn assert_graph_read(&self, read: &str) {
        let answer = self.db.execute_query_spec(&self.graph_read(read), ExecBudgets::default()).unwrap();
        match (read, answer.body) {
            ("rankCounted", QueryAnswerBody::Count { count }) => {
                assert_eq!(count as usize, self.rows);
            }
            ("topological", QueryAnswerBody::GraphTopo { order, .. }) => {
                assert_eq!(
                    order.len(),
                    self.rows,
                    "topological: expected all {} rows in condensation order",
                    self.rows
                );
            }
            ("weakComponents" | "strongComponents" | "communities", QueryAnswerBody::GraphGroups { groups }) => {
                let total: usize = groups.iter().map(Vec::len).sum();
                assert_eq!(total, self.rows, "{read}: expected all {} rows in groups", self.rows);
            }
            ("similar" | "similarAdamicAdar", QueryAnswerBody::Hits { hits }) => {
                assert!(!hits.is_empty() && hits.len() <= 10, "{read}: unexpected hits len {}", hits.len());
                assert!(hits.windows(2).all(|w| w[0].score >= w[1].score) && hits.iter().all(|h| h.score > 0.0));
            }
            ("ranked", QueryAnswerBody::Hits { hits }) => {
                assert_eq!(hits.len(), 10.min(self.rows));
                assert!(hits.windows(2).all(|w| w[0].score >= w[1].score));
            }
            ("rank" | "rankWeighted" | "personalized", QueryAnswerBody::GraphPpr { scores, converged, .. }) => {
                assert_eq!(scores.len(), self.rows);
                assert!(converged, "{read}: PPR did not converge");
            }
            (_, other) => panic!("unexpected answer body for graph read '{read}': {other:?}"),
        }
    }

    #[allow(dead_code)]
    pub fn limited_query(&self) -> QuerySpec {
        QuerySpec {
            source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
            steps: vec![
                QueryStep::Filter {
                    expr: QueryFilter::Eq { field: "tag0".into(), value: json!(format!("tag00{}", "x".repeat(91))) },
                },
                QueryStep::OrderSlice {
                    by: "id".into(),
                    field: None,
                    dir: "asc".into(),
                    locale: None,
                    after_id: None,
                    after_score: None,
                    after_value: None,
                    after_cursor: None,
                    offset: None,
                    limit: Some(50),
                },
            ],
            terminal: Some(QueryTerminal::Ids),
            explain: false,
        }
    }

    #[allow(dead_code)]
    pub fn assert_limited_query(&self) {
        let answer = self.db.execute_query_spec(&self.limited_query(), ExecBudgets::default()).unwrap();
        let expected: Vec<String> = (0..self.rows.min(50)).map(|i| format!("Doc-{i:08}")).collect();
        match answer.body {
            QueryAnswerBody::Ids { ids } => assert_eq!(ids, expected),
            other => panic!("expected Ids answer, got {other:?}"),
        }
    }
}
