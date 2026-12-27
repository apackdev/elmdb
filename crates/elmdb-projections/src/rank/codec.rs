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
        if raw.len() < 49 || raw[40] > 1 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt rank meta"));
        }
        let damping = f64::from_le_bytes(raw[0..8].try_into().expect("8"));
        let epsilon = f64::from_le_bytes(raw[8..16].try_into().expect("8"));
        let node_count = u64::from_le_bytes(raw[16..24].try_into().expect("8"));
        if !damping.is_finite() || !(0.0..1.0).contains(&damping) || !epsilon.is_finite() || epsilon <= 0.0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid rank meta parameters"));
        }
        let meta = Self { damping, epsilon, node_count };
        let balance = i128::from_le_bytes(raw[24..40].try_into().expect("16"));
        let scored = raw[40] == 1;
        let changed = u64::from_le_bytes(raw[41..49].try_into().expect("8"));
        let mut counts = [0; 64];
        if raw.len() != 49 + 8 * changed.count_ones() as usize {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid rank cell count table"));
        }
        let mut bits = changed;
        for &bytes in raw[49..].as_chunks::<8>().0 {
            let count = u64::from_le_bytes(bytes);
            if count == 0 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "empty marked rank cell"));
            }
            counts[bits.trailing_zeros() as usize] = count;
            bits &= bits - 1;
        }
        Ok((meta, RankBudget { rate: RankBudget::rate(damping), balance, changed, counts, scored }))
    }
}

/// For R = sum |r| and S = sum x, the normalized L1 error is at most
/// 2R / ((1 - damping) S). Track R - rate * S as one additive balance, where
/// rate = tolerance * (1 - damping) / 2. Round per-node costs up and credits
/// down on a fixed-point grid. Updating by old/new contributions then has
/// exactly zero drift, including across commits, deletion and cancellation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct RankBudget {
    rate: f64,
    balance: i128,
    /// The mask slots of cells that hold a node whose score has moved since its order key was written.
    pub(super) changed: u64,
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
        Self { rate: Self::rate(meta.damping), balance: 0, changed: 0, counts: [0; 64], scored: false }
    }

    #[inline]
    pub(super) fn settled(&self) -> bool {
        self.balance <= 0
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
        self.balance = self
            .balance
            .checked_sub(self.cost(x, r))
            .and_then(|v| v.checked_add(self.cost(new_x, new_r)))
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "rank budget overflow"))?;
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
        let mut raw = [0; 49 + 64 * 8];
        raw[..24].copy_from_slice(&meta.encode());
        raw[24..40].copy_from_slice(&self.balance.to_le_bytes());
        raw[40] = u8::from(self.scored);
        raw[41..49].copy_from_slice(&self.changed.to_le_bytes());
        let mut bits = self.changed;
        let mut end = 49;
        while bits != 0 {
            let count = self.counts[bits.trailing_zeros() as usize];
            raw[end..end + 8].copy_from_slice(&count.to_le_bytes());
            end += 8;
            bits &= bits - 1;
        }
        Ok(txn.put(db, &[TAG_META], &raw[..end])?)
    }

    pub(super) fn matches(self, actual: Self) -> bool {
        self.balance == actual.balance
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
    /// How far `out_weight` may be from the exact sum, at most. 0 if it is exact, as every count of edges is.
    pub weight_error: f64,
}

impl RankNode {
    /// All but `weight_error`. See [`StoredNode`].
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
        Ok(Self { x, r, out_weight, weight_error: 0.0 })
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

pub(super) type DirtyKey = [u8; 11];

pub(super) fn dirty_key(r: f64, key: EntityKey) -> DirtyKey {
    let mut k = [TAG_DIRTY; 11];
    k[1..3].copy_from_slice(&inv_dirty_bucket(r).to_be_bytes());
    k[3..].copy_from_slice(&key.to_be_bytes());
    k
}

/// The key a node is queued under, if its residual has to be pushed.
pub(super) fn queued_key(r: f64, key: EntityKey, epsilon: f64) -> Option<DirtyKey> {
    (r.abs() > epsilon).then(|| dirty_key(r, key))
}

pub(super) fn parse_dirty_key(raw: &[u8]) -> Result<EntityKey> {
    let [TAG_DIRTY, _, _, key @ ..] = raw else {
        return Err(corrupt_dirty_key());
    };
    key.try_into().map(EntityKey::from_be_bytes).map_err(|_| corrupt_dirty_key())
}

fn corrupt_dirty_key() -> ElmdbError {
    ElmdbError::new(ErrorCode::Corrupted, "corrupt dirty rank key")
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
            txn.remove(db, &key)?;
        }
        if let Some(key) = new {
            txn.put(db, &key, &[])?;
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
/// A value of 32 bytes ends with the original score where it differs, and one of 40 bytes with the original score
/// and the error of an inexact out weight.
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
        let inexact = raw.len() == 40;
        if !inexact && raw.len() != 32 {
            let node = RankNode::decode(raw)?;
            return Ok(Self { node, indexed_x: node.x });
        }
        let mut node = RankNode::decode(&raw[..24])?;
        let indexed_x = f64::from_le_bytes(raw[24..32].try_into().expect("8"));
        if !indexed_x.is_finite() || !cells::same(indexed_x, node.x) || (indexed_x == node.x && !inexact) {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid indexed rank score"));
        }
        if inexact {
            node.weight_error = f64::from_le_bytes(raw[32..].try_into().expect("8"));
            if !node.weight_error.is_finite() || node.weight_error <= 0.0 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid error of a rank node's out weight"));
            }
        }
        Ok(Self { node, indexed_x })
    }

    pub(super) fn save<W: KvMut>(self, txn: &mut W, db: SubDbHandle, key: EntityKey) -> Result<()> {
        let mut raw = [0; 40];
        raw[..24].copy_from_slice(&self.node.encode());
        raw[24..32].copy_from_slice(&self.indexed_x.to_le_bytes());
        raw[32..].copy_from_slice(&self.node.weight_error.to_le_bytes());
        let len = match (self.node.weight_error == 0.0, self.indexed_x == self.node.x) {
            (true, true) => 24,
            (true, false) => 32,
            (false, _) => 40,
        };
        Ok(txn.put(db, &node_key(key), &raw[..len])?)
    }
}

/// Adds weights up and bounds how far the result is from their exact sum.
///
/// Sums of whole numbers are exact up to 2^53. For others the bound grows with every addition that has to round, and
/// stays after most of the sum has been subtracted again.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct WeightSum {
    sum: f64,
    /// What rounding has taken from `sum`.
    lost: f64,
    error: f64,
}

impl WeightSum {
    pub(super) fn of(weights: impl IntoIterator<Item = f64>) -> (f64, f64) {
        let mut sum = Self::default();
        weights.into_iter().for_each(|weight| sum.add(weight));
        sum.total()
    }

    /// Goes on from the out weight of `node`.
    pub(super) fn after(node: &RankNode) -> Self {
        Self { sum: node.out_weight, lost: 0.0, error: node.weight_error }
    }

    pub(super) fn add(&mut self, weight: f64) {
        let (sum, lost) = add_exactly(self.sum, weight);
        self.sum = sum;
        self.lost += lost;
        // Adding `lost` up rounds by half of this at most.
        self.error += self.lost.abs() * f64::EPSILON;
    }

    /// The sum and the most it may be off. One that overflows is `f64::MAX`, and may be off by as much.
    pub(super) fn total(self) -> (f64, f64) {
        let (total, lost) = add_exactly(self.sum, self.lost);
        // Not finite either if the total is not.
        let error = self.error + lost.abs();
        if error.is_finite() { (total, error) } else { (f64::MAX, f64::MAX) }
    }
}

/// `a + b` and what is missing from it to the exact sum (Knuth's TwoSum). The second is not finite if the sum overflows.
fn add_exactly(a: f64, b: f64) -> (f64, f64) {
    let sum = a + b;
    let added = sum - a;
    (sum, (a - (sum - added)) + (b - added))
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
    let before = old.and_then(|n| queued_key(n.r, key, epsilon));
    update_dirty(txn, db, before, queued_key(node.r, key, epsilon), false)
}

/// Computes overflow- and underflow-proof normalized transition probabilities `(dst, prob)` summing to `1.0`,
/// coalescing parallel edges to the same destination in deterministic ascending key order.
pub(super) fn normalized_transitions<K: Copy + Ord>(edges: &[(K, f64)]) -> Vec<(K, f64)> {
    let max_w = edges.iter().map(|(_, w)| *w).fold(0.0f64, f64::max);
    let mut scaled: Vec<(K, f64)> = Vec::with_capacity(edges.len());
    let mut norm_sum = 0.0f64;
    for &(dst, w) in edges {
        let sw = w / max_w;
        norm_sum += sw;
        scaled.push((dst, sw));
    }
    // Not a number if all weights are 0 or one is infinite. No edges leave 0 here and nothing to divide by it.
    if norm_sum.is_nan() {
        return Vec::new();
    }
    // Coalesce parallel edges (e.g. multiple tracked relation kinds to the same `dst`) so each push
    // updates every neighbor at most once.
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
    scaled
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
