use super::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RankMeta {
    pub damping: f64,
    pub epsilon: f64,
    pub node_count: u64,
}

impl Default for RankMeta {
    fn default() -> Self {
        Self { damping: DEFAULT_DAMPING, epsilon: DEFAULT_EPSILON, node_count: 0 }
    }
}

impl RankMeta {
    pub(super) fn encode(self) -> [u8; 24] {
        let mut buf = [0u8; 24];
        buf[0..8].copy_from_slice(&self.damping.to_le_bytes());
        buf[8..16].copy_from_slice(&self.epsilon.to_le_bytes());
        buf[16..24].copy_from_slice(&self.node_count.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<(Self, RankBudget)> {
        let layout = match raw.len() {
            24 | 40 => RankLayout::Legacy,
            41 if raw[40] == 1 => RankLayout::Bucketed,
            49 if raw[40] == 2 => {
                return Err(ElmdbError::new(
                    ErrorCode::Corrupted,
                    "unsupported preview rank layout v2, rebuild the rank index",
                ));
            }
            49.. if matches!(raw[40], CELLS_SCORED | CELLS_UNSCORED) => {
                RankLayout::Cells(u64::from_le_bytes(raw[41..49].try_into().expect("8")))
            }
            _ => return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt rank meta")),
        };
        let damping = f64::from_le_bytes(raw[0..8].try_into().expect("8"));
        let epsilon = f64::from_le_bytes(raw[8..16].try_into().expect("8"));
        let node_count = u64::from_le_bytes(raw[16..24].try_into().expect("8"));
        if !damping.is_finite() || !(0.0..1.0).contains(&damping) || !epsilon.is_finite() || epsilon <= 0.0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid rank meta parameters"));
        }
        let meta = Self { damping, epsilon, node_count };
        let balance = raw.get(24..40).map(|bytes| i128::from_le_bytes(bytes.try_into().expect("16")));
        let mut counts = [0; 64];
        if let RankLayout::Cells(mut bits) = layout {
            if raw.len() != 49 + 8 * bits.count_ones() as usize {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid rank cell count table"));
            }
            for &bytes in raw[49..].as_chunks::<8>().0 {
                let count = u64::from_le_bytes(bytes);
                if count == 0 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "empty marked rank cell"));
                }
                counts[bits.trailing_zeros() as usize] = count;
                bits &= bits - 1;
            }
        }
        let scored = raw.get(40) != Some(&CELLS_UNSCORED);
        Ok((meta, RankBudget { rate: RankBudget::rate(damping), balance, layout, counts, scored }))
    }
}

/// Layout byte of an index with score cells, and whether it has been [`RankBudget::scored`].
const CELLS_SCORED: u8 = 3;
const CELLS_UNSCORED: u8 = 4;

/// An unversioned index keeps its physical keys and metadata width until
/// an explicit rebuild. No bounded mutation ever has to rewrite the tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RankLayout {
    Legacy,
    Bucketed,
    Cells(u64),
}

impl RankLayout {
    pub(super) fn bucketed(self) -> bool {
        self != Self::Legacy
    }
}

/// For R = sum |r| and S = sum x, the normalized L1 error is at most
/// 2R / ((1 - damping) S). Track R - rate * S as one additive balance, where
/// rate = tolerance * (1 - damping) / 2. Round per-node costs up and credits
/// down on a fixed-point grid. Updating by old/new contributions then has
/// exactly zero drift, including across commits, deletion and cancellation.
///
/// A legacy 24-byte index keeps its per-node drain until rebuilt. This avoids
/// an unbounded scan of the existing graph in an otherwise bounded write.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct RankBudget {
    rate: f64,
    balance: Option<i128>,
    pub(super) layout: RankLayout,
    // Live exceptions per mask slot. Only occupied slots go on disk.
    pub(super) counts: [u64; 64],
    /// A drain or an eager build has settled the scores of some nodes since the index was built. It stays set when
    /// those nodes are gone, so that an app which deletes everything and starts over keeps its ranking.
    pub(super) scored: bool,
}

impl RankBudget {
    const SCALE: f64 = (1_u64 << 48) as f64;

    pub(super) fn rate(damping: f64) -> f64 {
        (DEFAULT_TOLERANCE * (1.0 - damping) * 0.5).next_down()
    }

    pub(super) fn new(meta: RankMeta) -> Self {
        Self {
            rate: Self::rate(meta.damping),
            balance: Some(0),
            layout: RankLayout::Cells(0),
            counts: [0; 64],
            scored: false,
        }
    }

    #[inline]
    pub(super) fn settled(&self) -> bool {
        self.balance.is_some_and(|balance| balance <= 0)
    }

    /// See [`is_unscored`]. An index within its error bound can be read whoever brought it there.
    pub(super) fn unscored(&self, meta: RankMeta) -> bool {
        meta.node_count > 0 && !self.scored && !self.settled()
    }

    #[inline]
    fn cost(&self, x: f64, r: f64) -> i128 {
        let credit = (x * self.rate * Self::SCALE).next_down().max(0.0);
        (r.abs() * Self::SCALE).ceil() as i128 - credit as i128
    }

    #[inline]
    pub(super) fn replace(&mut self, x: f64, r: f64, new_x: f64, new_r: f64) -> Result<()> {
        if let Some(balance) = self.balance {
            self.balance = Some(
                balance
                    .checked_sub(self.cost(x, r))
                    .and_then(|v| v.checked_add(self.cost(new_x, new_r)))
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "rank budget overflow"))?,
            );
        }
        Ok(())
    }

    /// The estimate is unchanged on a neighbor update, so its credit cancels.
    #[inline]
    pub(super) fn add_residual(&mut self, node: &mut RankNode, mass: f64) -> Result<()> {
        let updated = node.r + mass;
        self.replace(0.0, node.r, 0.0, updated)?;
        node.r = updated;
        Ok(())
    }

    pub(super) fn save<W: KvMut>(&self, txn: &mut W, db: SubDbHandle, meta: RankMeta) -> Result<()> {
        if let Some(balance) = self.balance {
            let mut raw = [0; 49 + 64 * 8];
            raw[..24].copy_from_slice(&meta.encode());
            raw[24..40].copy_from_slice(&balance.to_le_bytes());
            let bytes = match self.layout {
                RankLayout::Legacy => &raw[..40],
                RankLayout::Bucketed => {
                    raw[40] = 1;
                    &raw[..41]
                }
                RankLayout::Cells(changed) => {
                    raw[40] = if self.scored { CELLS_SCORED } else { CELLS_UNSCORED };
                    raw[41..49].copy_from_slice(&changed.to_le_bytes());
                    let mut bits = changed;
                    let mut end = 49;
                    while bits != 0 {
                        let count = self.counts[bits.trailing_zeros() as usize];
                        raw[end..end + 8].copy_from_slice(&count.to_le_bytes());
                        end += 8;
                        bits &= bits - 1;
                    }
                    &raw[..end]
                }
            };
            txn.put(db, &[TAG_META], bytes)?;
        } else {
            txn.put(db, &[TAG_META], &meta.encode())?;
        }
        Ok(())
    }

    pub(super) fn matches(self, actual: Self) -> bool {
        self.balance.is_none() || self.balance == actual.balance
    }
}

pub(super) fn load_rank_state<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<(RankMeta, RankBudget)> {
    let meta = RankMeta::default();
    Ok(txn.get_with(db, &[TAG_META], RankMeta::decode)?.unwrap_or((meta, RankBudget::new(meta))))
}

/// Whether the index holds nodes whose scores have never been computed.
pub(crate) fn is_unscored<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<bool> {
    let (meta, budget) = load_rank_state(txn, db)?;
    Ok(budget.unscored(meta))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RankNode {
    pub x: f64,
    pub r: f64,
    /// Sum of the weights of all edges to live nodes, at most `f64::MAX`. 0 without such edges.
    pub out_weight: f64,
}

impl RankNode {
    pub(super) fn encode(self) -> [u8; 24] {
        let mut buf = [0u8; 24];
        buf[0..8].copy_from_slice(&self.x.to_le_bytes());
        buf[8..16].copy_from_slice(&self.r.to_le_bytes());
        buf[16..24].copy_from_slice(&self.out_weight.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 24 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt rank node"));
        }
        let x = f64::from_le_bytes(raw[0..8].try_into().expect("8"));
        let r = f64::from_le_bytes(raw[8..16].try_into().expect("8"));
        let out_weight = f64::from_le_bytes(raw[16..24].try_into().expect("8"));
        if !x.is_finite() || !r.is_finite() || !out_weight.is_finite() || out_weight < 0.0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "non-finite rank node values"));
        }
        Ok(Self { x, r, out_weight })
    }
}

#[inline]
pub(super) fn inv_sortable_f64(val: f64) -> [u8; 8] {
    let norm = if val == 0.0 { 0.0 } else { val };
    let bits = norm.to_bits();
    let ordered = if (bits >> 63) != 0 { !bits } else { bits ^ (1u64 << 63) };
    (!ordered).to_be_bytes()
}

#[inline]
pub(super) fn decode_inv_sortable_f64(bytes: [u8; 8]) -> Result<f64> {
    let ordered = !u64::from_be_bytes(bytes);
    let bits = if (ordered >> 63) != 0 { ordered ^ (1u64 << 63) } else { !ordered };
    let val = f64::from_bits(bits);
    if !val.is_finite() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt non-finite rank order score"));
    }
    Ok(val)
}

pub(super) fn node_key(key: EntityKey) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = TAG_NODES;
    k[1..9].copy_from_slice(&key.to_be_bytes());
    k
}

pub(super) fn order_key(x: f64, key: EntityKey) -> [u8; 17] {
    let mut k = [0u8; 17];
    k[0] = TAG_ORDER;
    k[1..9].copy_from_slice(&inv_sortable_f64(x));
    k[9..17].copy_from_slice(&key.to_be_bytes());
    k
}

/// An inverted exponent and the first five significand bits give 32
/// buckets per octave. Ties are ordered by the big-endian entity key.
#[inline]
pub(super) fn inv_dirty_bucket(r: f64) -> u16 {
    !((r.abs().to_bits() >> 47) as u16)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DirtyKey {
    Legacy([u8; 9]),
    Bucketed([u8; 11]),
}

impl DirtyKey {
    pub(super) fn new(layout: RankLayout, key: EntityKey, r: f64) -> Self {
        if layout.bucketed() {
            let mut raw = [TAG_DIRTY; 11];
            raw[1..3].copy_from_slice(&inv_dirty_bucket(r).to_be_bytes());
            raw[3..].copy_from_slice(&key.to_be_bytes());
            Self::Bucketed(raw)
        } else {
            let mut raw = [TAG_DIRTY; 9];
            raw[1..].copy_from_slice(&key.to_be_bytes());
            Self::Legacy(raw)
        }
    }

    pub(super) fn bytes(&self) -> &[u8] {
        match self {
            Self::Legacy(raw) => raw,
            Self::Bucketed(raw) => raw,
        }
    }

    pub(super) fn parse(layout: RankLayout, raw: &[u8]) -> Result<EntityKey> {
        let suffix = match (layout.bucketed(), raw) {
            (true, [TAG_DIRTY, _, _, tail @ ..]) | (false, [TAG_DIRTY, tail @ ..]) => tail,
            _ => &[][..],
        };
        suffix
            .try_into()
            .map(EntityKey::from_be_bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt dirty rank key"))
    }

    pub(super) fn queued(layout: RankLayout, key: EntityKey, r: f64, epsilon: f64) -> Option<Self> {
        (r.abs() > epsilon).then(|| Self::new(layout, key, r))
    }
}

/// Both mutation paths compare physical keys, so neither an unchanged
/// bucket nor a sign flip of equal magnitude needs a secondary-index write.
pub(super) fn update_dirty<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    old: Option<DirtyKey>,
    new: Option<DirtyKey>,
    repair: bool,
) -> Result<()> {
    if old != new || repair {
        if let Some(key) = old {
            txn.remove(db, key.bytes())?;
        }
        if let Some(key) = new {
            txn.put(db, key.bytes(), &[])?;
        }
    }
    Ok(())
}

#[inline]
pub(super) fn effective_weight(raw: f64, weighted: bool) -> f64 {
    if !weighted {
        1.0
    } else if raw.is_finite() && raw > 0.0 {
        raw
    } else {
        0.0
    }
}

pub(super) fn load_meta<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<RankMeta> {
    Ok(load_rank_state(txn, db)?.0)
}

/// The original score locates the physical key until a cell crossing.
/// Keep this bookkeeping out of the public RankNode and the common 24-byte value.
#[derive(Clone, Copy, Debug)]
pub(super) struct StoredNode {
    pub(super) node: RankNode,
    pub(super) indexed_x: f64,
}

impl std::ops::Deref for StoredNode {
    type Target = RankNode;
    fn deref(&self) -> &RankNode {
        &self.node
    }
}

impl StoredNode {
    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() == 32 {
            let node = RankNode::decode(&raw[..24])?;
            let indexed_x = f64::from_le_bytes(raw[24..].try_into().expect("8"));
            if !indexed_x.is_finite() || !cells::same(indexed_x, node.x) || indexed_x == node.x {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid indexed rank score"));
            }
            return Ok(Self { node, indexed_x });
        }
        let node = RankNode::decode(raw)?;
        Ok(Self { node, indexed_x: node.x })
    }
}

pub(super) fn load_node<R: KvRead>(txn: &R, db: SubDbHandle, key: EntityKey) -> Result<Option<StoredNode>> {
    txn.get_with(db, &node_key(key), StoredNode::decode)
}

pub(super) fn save_node<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    key: EntityKey,
    old: Option<StoredNode>,
    node: RankNode,
    epsilon: f64,
    budget: &mut RankBudget,
) -> Result<()> {
    if !node.x.is_finite() || !node.r.is_finite() || !node.out_weight.is_finite() || node.out_weight < 0.0 {
        return Err(ElmdbError::new(ErrorCode::Internal, "non-finite Push PageRank node state"));
    }
    cells::write(txn, db, budget, key, old.map(|n| (n.indexed_x, n.x)), node)?;
    let before = old.and_then(|n| DirtyKey::queued(budget.layout, key, n.r, epsilon));
    update_dirty(txn, db, before, DirtyKey::queued(budget.layout, key, node.r, epsilon), false)
}

/// Computes overflow- and underflow-proof normalized transition probabilities `(dst, prob)` summing to `1.0`,
/// coalescing parallel edges to the same destination in deterministic ascending key order,
/// plus the sum of the weights (see [`RankNode::out_weight`]).
pub(super) fn normalized_transitions<K: Copy + Ord>(edges: &[(K, f64)]) -> (Vec<(K, f64)>, f64) {
    let max_w = edges.iter().map(|(_, w)| *w).fold(0.0f64, f64::max);
    if max_w <= 0.0 || !max_w.is_finite() {
        return (Vec::new(), 0.0);
    }
    let mut scaled: Vec<(K, f64)> = Vec::with_capacity(edges.len());
    let mut norm_sum = 0.0f64;
    for &(dst, w) in edges {
        let sw = w / max_w;
        norm_sum += sw;
        scaled.push((dst, sw));
    }
    if norm_sum <= 0.0 || !norm_sum.is_finite() {
        return (Vec::new(), 0.0);
    }
    // Coalesce parallel edges (e.g. multiple tracked relation kinds to the same `dst`) so each push
    // updates every neighbor at most once. `norm_sum > 0.0` guarantees `scaled` is non-empty.
    scaled.sort_unstable_by_key(|(dst, _)| *dst);
    let mut write = 0usize;
    for read in 1..scaled.len() {
        if scaled[read].0 == scaled[write].0 {
            scaled[write].1 += scaled[read].1;
        } else {
            write += 1;
            scaled[write] = scaled[read];
        }
    }
    scaled.truncate(write + 1);
    for (_, sw) in &mut scaled {
        *sw /= norm_sum;
    }
    (scaled, total_weight(norm_sum, max_w))
}

/// The sum of weights whose largest is `max_w` and which add up to `norm_sum` in units of it.
pub(super) fn total_weight(norm_sum: f64, max_w: f64) -> f64 {
    (norm_sum * max_w).min(f64::MAX)
}

pub(super) fn live_out_edges<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    src: EntityKey,
    relations: &[RelKindId],
    weighted: bool,
) -> Result<Vec<(EntityKey, f64)>> {
    let raw = scan_adj_out_raw(txn, dbs, src, relations)?;
    let mut out = Vec::with_capacity(raw.len());
    for (dst, w, _) in raw {
        let ew = effective_weight(w, weighted);
        if ew > 0.0 && txn.get(db, &node_key(dst))?.is_some() {
            out.push((dst, ew));
        }
    }
    Ok(out)
}
