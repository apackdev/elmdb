use super::*;

pub(super) struct RecorderGraphSink<'a, 'r> {
    recorder: &'a mut dyn QueryReadRecorder,
    rel_kinds: &'r [RelKindId],
    empty_mask: FieldMask,
    recording: bool,
    rows: u64,
    links: u64,
}

impl<'a, 'r> RecorderGraphSink<'a, 'r> {
    fn new(recorder: &'a mut dyn QueryReadRecorder, rel_kinds: &'r [RelKindId]) -> Self {
        let recording = !recorder.is_noop();
        Self { recorder, rel_kinds, empty_mask: FieldMask::empty(), recording, rows: 0, links: 0 }
    }
}

impl GraphReadSink for RecorderGraphSink<'_, '_> {
    #[inline]
    fn on_adj_read(&mut self, node: EntityKey, dir: EdgeDir) {
        if self.recording {
            self.recorder.record_edge_adj(node, self.rel_kinds, dir);
        }
    }

    #[inline]
    fn on_links_read(&mut self, links: usize) {
        self.links += links as u64;
    }

    #[inline]
    fn on_entity_read(&mut self, entity: EntityKey) {
        self.rows += 1;
        if self.recording {
            self.recorder.record_point_entity(entity, &self.empty_mask);
        }
    }
}

pub(super) fn build_tracked_csr<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    nodes: Vec<EntityKey>,
    rel_kinds: &[RelKindId],
    weighted: bool,
    opts: &GraphBuildOpts<'_>,
) -> Result<Arc<CsrGraph>> {
    let mut sink = RecorderGraphSink::new(ctx.recorder, rel_kinds);
    let g = CsrGraph::build_tracked_with_sink(ctx.txn, &ctx.dbs, nodes, rel_kinds, weighted, opts, &mut sink)?;
    ctx.explain.rows_scanned += sink.rows;
    ctx.explain.links_scanned += sink.links;
    ctx.charge_heap(g.heap_bytes())?;
    Ok(Arc::new(g))
}

/// Fetches or builds an immutable `Arc<CsrGraph>`, using the epoch-keyed `CsrCache` when running
/// on an immutable RO MVCC snapshot (`ctx.txn.is_read_only() && !ctx.force_unoptimized`).
pub(super) fn get_or_build_csr<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    rel_kinds: &[RelKindId],
    weighted: bool,
    opts: &GraphBuildOpts<'_>,
) -> Result<Arc<CsrGraph>> {
    let can_cache = !ctx.force_unoptimized && ctx.txn.is_read_only() && ctx.csr_cache.is_some();

    // Fast path: direct `Source(Type)` can hit the CSR cache BEFORE scanning `type_idx`!
    if can_cache
        && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed }) = input
        && let (Some(cache), Some(scope)) = (ctx.csr_cache, ctx.scope)
    {
        let commit_seq = read_commit_seq(ctx.txn, &ctx.dbs)?;
        let cache_key = CsrCacheKey {
            scope,
            schema_epoch: ctx.schema.epoch,
            commit_seq,
            txnid: ctx.txn.txnid(),
            source: CsrSourceKey::Type { type_id: *type_id, include_trashed: *include_trashed },
            rel_kinds: rel_kinds.to_vec(),
            weighted,
        };
        if let Some(cached) = cache.get(&cache_key) {
            ctx.recorder.record_type_scan(*type_id);
            if !ctx.recorder.is_noop() {
                for &u in &cached.keys {
                    ctx.recorder.record_edge_adj(u, rel_kinds, EdgeDir::Out);
                }
            }
            ctx.starts_at("GraphCache");
            ctx.explain.pushed_filters.push("CsrCacheHit".to_string());
            ctx.charge_heap(cached.heap_bytes())?;
            return Ok(cached);
        }
        let stream = eval_stream(ctx, input, None)?;
        let nodes = collect_all_keys(ctx, stream, BATCH_SIZE as u16)?;
        // `eval_source(Type)` already filtered trashed rows when `!include_trashed`, so avoid
        // repeating 50k redundant `is_entity_live` lookups inside `CsrGraph::build_tracked`.
        let build_opts =
            GraphBuildOpts { max_heap_bytes: ctx.remaining_heap(), cancel: opts.cancel, include_trashed: true };
        let g = build_tracked_csr(ctx, nodes, rel_kinds, weighted, &build_opts)?;
        cache.put(cache_key, Arc::clone(&g));
        return Ok(g);
    }

    let stream = eval_stream(ctx, input, None)?;
    let mut nodes = collect_all_keys(ctx, stream, BATCH_SIZE as u16)?;
    if can_cache && let (Some(cache), Some(scope)) = (ctx.csr_cache, ctx.scope) {
        nodes.sort_unstable();
        nodes.dedup();
        let commit_seq = read_commit_seq(ctx.txn, &ctx.dbs)?;
        if let Some(cached) = cache.get_by_nodes(
            scope,
            ctx.schema.epoch,
            commit_seq,
            ctx.txn.txnid(),
            opts.include_trashed,
            &nodes,
            rel_kinds,
            weighted,
        ) {
            if !ctx.recorder.is_noop() {
                if !opts.include_trashed {
                    for &u in &nodes {
                        ctx.recorder.record_point_entity(u, &FieldMask::empty());
                    }
                }
                for &u in &cached.keys {
                    ctx.recorder.record_edge_adj(u, rel_kinds, EdgeDir::Out);
                }
            }
            ctx.starts_at("GraphCache");
            ctx.explain.pushed_filters.push("CsrCacheHit".to_string());
            ctx.charge_heap(cached.heap_bytes())?;
            return Ok(cached);
        }
        let key_bytes = nodes
            .len()
            .saturating_mul(std::mem::size_of::<EntityKey>())
            .saturating_add(rel_kinds.len().saturating_mul(std::mem::size_of::<RelKindId>()));
        // Only clone `nodes` for the CSR cache key when remaining heap covers both the clone and
        // the CSR node table (`12 B/node`), avoiding both unbudgeted clones and spurious budget errors.
        let cache_key = if key_bytes.saturating_add(nodes.len().saturating_mul(12)) <= ctx.remaining_heap() {
            Some(CsrCacheKey {
                scope,
                schema_epoch: ctx.schema.epoch,
                commit_seq,
                txnid: ctx.txn.txnid(),
                source: CsrSourceKey::Nodes { include_trashed: opts.include_trashed, nodes: nodes.clone() },
                rel_kinds: rel_kinds.to_vec(),
                weighted,
            })
        } else {
            None
        };
        let build_max_heap =
            if cache_key.is_some() { ctx.remaining_heap().saturating_sub(key_bytes) } else { ctx.remaining_heap() };
        let build_opts = GraphBuildOpts { max_heap_bytes: build_max_heap, ..*opts };
        match build_tracked_csr(ctx, nodes, rel_kinds, weighted, &build_opts) {
            Ok(g) => {
                if let Some(key) = cache_key {
                    cache.put(key, Arc::clone(&g));
                }
                return Ok(g);
            }
            Err(e) if e.code == ErrorCode::ResourceLimit => {
                if let Some(CsrCacheKey { source: CsrSourceKey::Nodes { nodes: retry_nodes, .. }, .. }) = cache_key {
                    // Drop `cache_key` (reclaiming `key_bytes`) and retry once uncached so cache-key
                    // cloning never creates a non-monotonic ResourceLimit cliff when `!include_trashed`
                    // filters out trashed/missing input keys.
                    let retry_opts = GraphBuildOpts { max_heap_bytes: ctx.remaining_heap(), ..*opts };
                    return build_tracked_csr(ctx, retry_nodes, rel_kinds, weighted, &retry_opts);
                }
                return Err(e);
            }
            Err(e) => return Err(e),
        }
    }

    let build_opts = GraphBuildOpts { max_heap_bytes: ctx.remaining_heap(), ..*opts };
    build_tracked_csr(ctx, nodes, rel_kinds, weighted, &build_opts)
}

/// Classifies single-relation, single-direction Jaccard cardinality for exact fast paths:
/// - `OneToOne(Out|In)`, `OneToMany(Out)`, `ManyToOne(In)` -> [`JaccardCardinalityHint::AlwaysEmpty`]
/// - `ManyToOne(Out)`, `OneToMany(In)` -> [`JaccardCardinalityHint::SinglePeerUnique`]
/// - everything else -> [`JaccardCardinalityHint::General`]
pub(super) fn jaccard_cardinality_hint(
    schema: &CompiledSchema,
    rel_kinds: &[RelKindId],
    dir: EdgeDir,
) -> JaccardCardinalityHint {
    if dir == EdgeDir::Both || rel_kinds.len() != 1 {
        return JaccardCardinalityHint::General;
    }
    let Some(r) = schema.relation_by_id(rel_kinds[0]) else {
        return JaccardCardinalityHint::General;
    };
    match (r.cardinality, dir) {
        (Cardinality::OneToOne, EdgeDir::Out | EdgeDir::In)
        | (Cardinality::OneToMany, EdgeDir::Out)
        | (Cardinality::ManyToOne, EdgeDir::In) => JaccardCardinalityHint::AlwaysEmpty,
        (Cardinality::ManyToOne, EdgeDir::Out) | (Cardinality::OneToMany, EdgeDir::In) => {
            JaccardCardinalityHint::SinglePeerUnique
        }
        _ => JaccardCardinalityHint::General,
    }
}

pub(super) fn eval_graph_analyze<R: KvRead>(
    ctx: &mut ExecCtx<'_, R>,
    input: &LogicalNode,
    spec: &GraphAnalyzeSpec,
) -> Result<QueryResult> {
    let opts = GraphBuildOpts {
        max_heap_bytes: ctx.remaining_heap(),
        cancel: ctx.budgets.cancel,
        include_trashed: source_includes_trashed(input),
    };

    match spec {
        GraphAnalyzeSpec::WeakComponents { rel_kinds } => {
            let g = get_or_build_csr(ctx, input, rel_kinds, false, &opts)?;
            let work_bytes = g.node_count().saturating_mul(12);
            ctx.charge_heap(work_bytes)?;
            let comps = weak_components_cancellable(&g, ctx.budgets.cancel)?;
            ctx.explain.rows_returned = comps.len() as u64;
            Ok(QueryResult::GraphGroups(comps))
        }
        GraphAnalyzeSpec::Scc { rel_kinds } => {
            let g = get_or_build_csr(ctx, input, rel_kinds, false, &opts)?;
            let work_bytes = g.node_count().saturating_mul(32);
            ctx.charge_heap(work_bytes)?;
            let comps = scc_cancellable(&g, ctx.budgets.cancel)?;
            ctx.explain.rows_returned = comps.len() as u64;
            Ok(QueryResult::GraphGroups(comps))
        }
        GraphAnalyzeSpec::TopoSort { rel_kinds } => {
            let g = get_or_build_csr(ctx, input, rel_kinds, false, &opts)?;
            let work_bytes = g.node_count().saturating_mul(48).saturating_add(g.targets.len().saturating_mul(8));
            ctx.charge_heap(work_bytes)?;
            let res = topo_sort_cancellable(&g, ctx.budgets.cancel)?;
            ctx.explain.rows_returned = res.order.len() as u64;
            Ok(QueryResult::GraphTopo(res))
        }
        GraphAnalyzeSpec::Ppr { rel_kinds, weighted, seeds, damping, iterations, tolerance } => {
            let g = get_or_build_csr(ctx, input, rel_kinds, *weighted, &opts)?;
            let work_bytes = g.node_count().saturating_mul(32);
            ctx.charge_heap(work_bytes)?;
            let res = ppr_cancellable(&g, seeds, *damping, *iterations, *tolerance, ctx.budgets.cancel)?;
            ctx.explain.rows_returned = res.scores.len() as u64;
            Ok(QueryResult::GraphPpr(res))
        }
        GraphAnalyzeSpec::Leiden { rel_kinds, weighted, resolution, seed, iterations } => {
            let g = get_or_build_csr(ctx, input, rel_kinds, *weighted, &opts)?;
            let work_bytes = g.node_count().saturating_mul(64).saturating_add(g.targets.len().saturating_mul(24));
            ctx.charge_heap(work_bytes)?;
            ctx.check_cancel()?;
            let groups = leiden_communities(&g, *resolution, *seed, *iterations, ctx.budgets.cancel)?;
            ctx.explain.rows_returned = groups.len() as u64;
            Ok(QueryResult::GraphGroups(groups))
        }
        GraphAnalyzeSpec::Jaccard { rel_kinds, dir, seed, top_k }
        | GraphAnalyzeSpec::AdamicAdar { rel_kinds, dir, seed, top_k } => {
            let is_adamic = matches!(spec, GraphAnalyzeSpec::AdamicAdar { .. });
            let mut materialized: Option<FxHashSet<EntityKey>> = None;
            let filter = if !ctx.force_unoptimized {
                match input {
                    LogicalNode::Source(SourceSpec::Type { type_id, .. }) => {
                        ctx.recorder.record_type_scan(*type_id);
                        SimilarityCandidates::Type(*type_id)
                    }
                    LogicalNode::Source(SourceSpec::AllEntities { .. }) => {
                        ctx.recorder.record_all_entities();
                        SimilarityCandidates::Any
                    }
                    LogicalNode::Source(SourceSpec::Types { .. } | SourceSpec::LiteralKeys(_))
                    | LogicalNode::Filter { .. }
                    | LogicalNode::Score { .. }
                    | LogicalNode::Traverse { .. }
                    | LogicalNode::Distinct { .. }
                    | LogicalNode::OrderSlice { .. }
                    | LogicalNode::GraphAnalyze { .. }
                    | LogicalNode::Terminal { .. } => {
                        let stream = eval_stream(ctx, input, None)?;
                        let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
                        let cand: FxHashSet<EntityKey> = pairs.into_iter().map(|(k, _)| k).collect();
                        ctx.charge_heap(cand.len().saturating_mul(16))?;
                        SimilarityCandidates::Set(materialized.insert(cand))
                    }
                }
            } else {
                let stream = eval_stream(ctx, input, None)?;
                let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
                let cand: FxHashSet<EntityKey> = pairs.into_iter().map(|(k, _)| k).collect();
                ctx.charge_heap(cand.len().saturating_mul(16))?;
                SimilarityCandidates::Set(materialized.insert(cand))
            };
            ctx.starts_at("Links");
            // Snapshot remaining heap AFTER any candidate collection so similarity respects the post-collection budget.
            let sim_opts = GraphBuildOpts {
                max_heap_bytes: ctx.remaining_heap(),
                cancel: ctx.budgets.cancel,
                include_trashed: opts.include_trashed,
            };
            let hits = {
                let hint = if is_adamic || ctx.force_unoptimized {
                    JaccardCardinalityHint::General
                } else {
                    jaccard_cardinality_hint(ctx.schema, rel_kinds, *dir)
                };
                let mut sink = RecorderGraphSink::new(ctx.recorder, rel_kinds);
                let hits = if is_adamic {
                    adamic_adar_similar_with_sink(
                        ctx.txn, &ctx.dbs, filter, rel_kinds, *dir, *seed, *top_k, &sim_opts, &mut sink,
                    )?
                } else {
                    jaccard_similar_with_sink(
                        ctx.txn, &ctx.dbs, filter, rel_kinds, *dir, *seed, *top_k, hint, &sim_opts, &mut sink,
                    )?
                };
                ctx.explain.rows_scanned += sink.rows;
                ctx.explain.links_scanned += sink.links;
                hits
            };
            ctx.charge_heap(hits.len().saturating_mul(std::mem::size_of::<HitOutput>()))?;
            ctx.explain.rows_returned = hits.len() as u64;
            Ok(QueryResult::Hits(
                hits.into_iter().map(|(key, score)| HitOutput { key, score, row: None, highlights: None }).collect(),
            ))
        }
    }
}
