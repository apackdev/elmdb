use super::*;

const HNSW_META_LEN: usize = 120;
/// Bytes before the quantized vector: entity, chunk, vec_gen, level, shared, parent, children.
pub(super) const NODE_HEADER_LEN: usize = 27;
/// Stands for "no node" in a stored node ID.
const NO_NODE: u32 = u32::MAX;
/// The top bit of a node ID tells which of the two graphs an index can have at a time it belongs to.
const GRAPH_BIT: u32 = 1 << 31;

/// An embedding: its entity and chunk.
pub type VectorKey = (EntityKey, u32);

/// Metadata of one graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Graph {
    /// Its top bit is that of every node in this graph.
    pub next_node_id: u32,
    pub entry_point: Option<u32>,
    pub max_level: u8,
    /// Nodes with at least one live vector. Equal vectors share a node.
    pub live_nodes: u64,
    /// Nodes whose vectors are all gone.
    pub dead_nodes: u64,
    /// Live vectors in the graph, which is `live_nodes` plus every further vector on a shared node.
    pub live_vectors: u64,
}

impl Graph {
    pub(super) fn new(half: usize) -> Self {
        Self {
            next_node_id: if half == 0 { 0 } else { GRAPH_BIT },
            entry_point: None,
            max_level: 0,
            live_nodes: 0,
            dead_nodes: 0,
            live_vectors: 0,
        }
    }

    /// 0 or 1: the half of all node IDs that this graph uses.
    pub(super) fn half(&self) -> usize {
        half_of(self.next_node_id)
    }

    pub(super) fn allocate_node_id(&mut self) -> Result<u32> {
        let id = self.next_node_id;
        if id | GRAPH_BIT == NO_NODE {
            return Err(ElmdbError::new(ErrorCode::StorageFull, "HNSW NodeId space exhausted; compact required"));
        }
        self.next_node_id += 1;
        Ok(id)
    }

    fn encode(&self, buf: &mut [u8]) {
        buf[0..4].copy_from_slice(&self.next_node_id.to_le_bytes());
        buf[4..8].copy_from_slice(&self.entry_point.unwrap_or(NO_NODE).to_le_bytes());
        buf[8] = self.max_level;
        buf[9..17].copy_from_slice(&self.live_nodes.to_le_bytes());
        buf[17..25].copy_from_slice(&self.dead_nodes.to_le_bytes());
        buf[25..33].copy_from_slice(&self.live_vectors.to_le_bytes());
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        let entry_point = u32::from_le_bytes(raw[4..8].try_into().expect("4"));
        let max_level = raw[8];
        if max_level > HNSW_MAX_LEVEL {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw meta bounds check failed"));
        }
        Ok(Self {
            next_node_id: u32::from_le_bytes(raw[0..4].try_into().expect("4")),
            entry_point: (entry_point != NO_NODE).then_some(entry_point),
            max_level,
            live_nodes: u64::from_le_bytes(raw[9..17].try_into().expect("8")),
            dead_nodes: u64::from_le_bytes(raw[17..25].try_into().expect("8")),
            live_vectors: u64::from_le_bytes(raw[25..33].try_into().expect("8")),
        })
    }
}

/// 0 or 1: the graph that `node_id` belongs to.
pub(super) fn half_of(node_id: u32) -> usize {
    usize::from(node_id & GRAPH_BIT != 0)
}

/// How far the removal of dead nodes has come. [`compact_step`] does it a few vectors at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compaction {
    Idle,
    /// The live vectors are being copied into a second graph, in key order. Searches use the first one.
    ///
    /// The second graph also gets every change to a vector it has: those up to `copied_to`, and those after
    /// `end`, the last vector there was at the start. A vector in between is still to be copied.
    Copying {
        graph: Graph,
        copied_to: Option<VectorKey>,
        end: VectorKey,
    },
    /// Searches use the second graph, and the first one is being deleted.
    Clearing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswMeta {
    pub dims: u32,
    pub quantization: Quantization,
    pub seed: u64,
    pub next_vec_gen: u64,
    pub pending_count: u64,
    /// The graph that searches use.
    pub graph: Graph,
    pub compaction: Compaction,
}

impl HnswMeta {
    pub fn new(dims: u32, quantization: Quantization, seed: u64) -> Self {
        Self {
            dims,
            quantization,
            seed,
            next_vec_gen: 1,
            pending_count: 0,
            graph: Graph::new(0),
            compaction: Compaction::Idle,
        }
    }

    /// Whether [`compact_step`] has work to do.
    pub fn should_compact(&self) -> bool {
        let total = self.graph.live_nodes.saturating_add(self.graph.dead_nodes);
        self.compaction != Compaction::Idle
            || (total > COMPACT_MIN_NODES && self.graph.dead_nodes.saturating_mul(4) >= total)
    }

    /// Whether changes to `vector` must also reach the graph under construction.
    pub(super) fn is_copied(&self, vector: VectorKey) -> bool {
        matches!(self.compaction, Compaction::Copying { copied_to, end, .. }
            if copied_to.is_some_and(|last| vector <= last) || vector > end)
    }

    /// Exchanges `self.graph` with the graph under construction, if there is one.
    pub(super) fn swap_graphs(&mut self) {
        if let Compaction::Copying { graph, .. } = &mut self.compaction {
            std::mem::swap(&mut self.graph, graph);
        }
    }

    /// Runs `change` with `self.graph` as each graph that has `vector`, or gets it before the other vectors
    /// are copied.
    pub(super) fn in_each_graph(
        &mut self,
        vector: VectorKey,
        mut change: impl FnMut(&mut Self) -> Result<()>,
    ) -> Result<()> {
        change(self)?;
        if self.is_copied(vector) {
            self.swap_graphs();
            change(self)?;
            self.swap_graphs();
        }
        Ok(())
    }

    pub(super) fn encode(self) -> [u8; HNSW_META_LEN] {
        let mut buf = [0u8; HNSW_META_LEN];
        buf[0..4].copy_from_slice(&self.dims.to_le_bytes());
        buf[4] = self.quantization.tag();
        buf[5..13].copy_from_slice(&self.seed.to_le_bytes());
        buf[13..21].copy_from_slice(&self.next_vec_gen.to_le_bytes());
        buf[21..29].copy_from_slice(&self.pending_count.to_le_bytes());
        self.graph.encode(&mut buf[29..62]);
        match self.compaction {
            Compaction::Idle => {}
            Compaction::Copying { graph, copied_to, end } => {
                buf[62] = if copied_to.is_some() { 2 } else { 1 };
                graph.encode(&mut buf[63..96]);
                let (entity, chunk) = copied_to.unwrap_or((EntityKey(0), 0));
                buf[96..104].copy_from_slice(&entity.0.to_le_bytes());
                buf[104..108].copy_from_slice(&chunk.to_le_bytes());
                buf[108..116].copy_from_slice(&end.0.0.to_le_bytes());
                buf[116..120].copy_from_slice(&end.1.to_le_bytes());
            }
            Compaction::Clearing => buf[62] = 3,
        }
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != HNSW_META_LEN {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt hnsw meta"));
        }
        let vector_at = |at: usize| -> VectorKey {
            let entity = u64::from_le_bytes(raw[at..at + 8].try_into().expect("8"));
            (EntityKey(entity), u32::from_le_bytes(raw[at + 8..at + 12].try_into().expect("4")))
        };
        let dims = u32::from_le_bytes(raw[0..4].try_into().expect("4"));
        let next_vec_gen = u64::from_le_bytes(raw[13..21].try_into().expect("8"));
        let graph = Graph::decode(&raw[29..62])?;
        let compaction = match raw[62] {
            0 => Compaction::Idle,
            tag @ (1 | 2) => Compaction::Copying {
                graph: Graph::decode(&raw[63..96])?,
                copied_to: (tag == 2).then(|| vector_at(96)),
                end: vector_at(108),
            },
            3 => Compaction::Clearing,
            other => return Err(ElmdbError::new(ErrorCode::Corrupted, format!("corrupt compaction state {other}"))),
        };
        if dims == 0 || dims > 16_384 || next_vec_gen == 0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw meta bounds check failed"));
        }
        if matches!(compaction, Compaction::Copying { graph: other, .. } if other.half() == graph.half()) {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "both hnsw graphs use the same node IDs"));
        }
        Ok(Self {
            dims,
            quantization: Quantization::from_tag(raw[4])?,
            seed: u64::from_le_bytes(raw[5..13].try_into().expect("8")),
            next_vec_gen,
            pending_count: u64::from_le_bytes(raw[21..29].try_into().expect("8")),
            graph,
            compaction,
        })
    }
}

/// One distinct quantized vector in the graph.
///
/// Vectors that quantize to the same bytes share one node. Were each to get its own, more than
/// `HNSW_M0` of them would fill one another's neighbor lists and leave no edge to the rest of the graph.
///
/// `parent` and `children` form a spanning tree over layer 0 whose edges pruning never drops, in either
/// direction. Every node is therefore reachable from every other along layer-0 edges.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct PackedHnswNode {
    /// The node's vector while `shared` is false. A shared node lists its vectors under `TAG_MEMBERS`.
    pub(super) entity: EntityKey,
    pub(super) chunk: u32,
    pub(super) vec_gen: u64,
    pub(super) level: u8,
    pub(super) shared: bool,
    /// `None` only for the first node of the graph.
    pub(super) parent: Option<u32>,
    pub(super) children: u8,
    pub(super) vec: QuantVec,
    pub(super) neighbors: Vec<Vec<u32>>,
}

impl PackedHnswNode {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.vec.encoded_len());
        out.extend_from_slice(&self.entity.0.to_le_bytes());
        out.extend_from_slice(&self.chunk.to_le_bytes());
        out.extend_from_slice(&self.vec_gen.to_le_bytes());
        out.push(self.level);
        out.push(u8::from(self.shared));
        out.extend_from_slice(&self.parent.unwrap_or(NO_NODE).to_le_bytes());
        out.push(self.children);
        self.vec.encode(&mut out);
        out.push(self.neighbors.len() as u8);
        for layer in &self.neighbors {
            out.extend_from_slice(&(layer.len() as u16).to_le_bytes());
            for &nid in layer {
                out.extend_from_slice(&nid.to_le_bytes());
            }
        }
        out
    }

    pub(super) fn decode(raw: &[u8], expected_dims: usize) -> Result<Self> {
        let view = BorrowedHnswNode::decode(raw, expected_dims)?;
        let mut neighbors = Vec::with_capacity((view.level as usize) + 1);
        for l in 0..=(view.level as usize) {
            let layer_bytes = view.layer_bytes(l).expect("validated layer");
            let mut layer = Vec::with_capacity(layer_bytes.len() / 4);
            for &c in layer_bytes.as_chunks::<4>().0 {
                layer.push(u32::from_le_bytes(c));
            }
            neighbors.push(layer);
        }
        Ok(Self {
            entity: view.entity,
            chunk: view.chunk,
            vec_gen: view.vec_gen,
            level: view.level,
            shared: view.shared,
            parent: view.parent,
            children: view.children,
            vec: view.vec.to_owned_quant(),
            neighbors,
        })
    }
}

/// Zero-copy borrowed view of an encoded `PackedHnswNode` directly in the store's page.
#[derive(Debug, Clone, Copy)]
pub(super) struct BorrowedHnswNode<'a> {
    pub(super) entity: EntityKey,
    pub(super) chunk: u32,
    pub(super) vec_gen: u64,
    pub(super) level: u8,
    pub(super) shared: bool,
    pub(super) parent: Option<u32>,
    pub(super) children: u8,
    pub(super) vec: QuantVecRef<'a>,
    /// Raw bytes starting at the first layer's `u16` neighbor count.
    pub(super) layers_raw: &'a [u8],
    /// Direct slice of Layer-0 neighbor LE `u32` bytes (O(1) access on the hot beam path).
    pub(super) layer0_raw: &'a [u8],
}

impl<'a> BorrowedHnswNode<'a> {
    pub(super) fn decode(raw: &'a [u8], expected_dims: usize) -> Result<Self> {
        if raw.len() < NODE_HEADER_LEN {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw node"));
        }
        let entity = EntityKey(u64::from_le_bytes(raw[0..8].try_into().expect("8")));
        let chunk = u32::from_le_bytes(raw[8..12].try_into().expect("4"));
        let vec_gen = u64::from_le_bytes(raw[12..20].try_into().expect("8"));
        let level = raw[20];
        if level > HNSW_MAX_LEVEL {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw node level exceeds max"));
        }
        let shared = match raw[21] {
            0 => false,
            1 => true,
            other => return Err(ElmdbError::new(ErrorCode::Corrupted, format!("corrupt hnsw shared flag {other}"))),
        };
        let parent = u32::from_le_bytes(raw[22..26].try_into().expect("4"));
        let parent = (parent != NO_NODE).then_some(parent);
        let children = raw[26];
        let mut pos = NODE_HEADER_LEN;
        let vec = QuantVecRef::decode(raw, &mut pos, expected_dims)?;
        if pos >= raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw layer count"));
        }
        let layer_count = raw[pos] as usize;
        pos += 1;
        if layer_count != (level as usize) + 1 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw layer count does not match node level"));
        }
        let layers_raw = &raw[pos..];
        let mut layer0_raw: &'a [u8] = &[];
        for l in 0..layer_count {
            if pos + 2 > raw.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw neighbor count"));
            }
            let n = u16::from_le_bytes([raw[pos], raw[pos + 1]]) as usize;
            pos += 2;
            let bytes =
                n.checked_mul(4).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "neighbor len overflow"))?;
            let end =
                pos.checked_add(bytes).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "neighbor pos overflow"))?;
            if end > raw.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw neighbors"));
            }
            if l == 0 {
                layer0_raw = &raw[pos..end];
            }
            pos = end;
        }
        if pos != raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in hnsw node"));
        }
        Ok(Self { entity, chunk, vec_gen, level, shared, parent, children, vec, layers_raw, layer0_raw })
    }

    /// Fast O(1) decode of ONLY the quantized vector payload at `NODE_HEADER_LEN` without walking
    /// neighbor layers (used inside `select_neighbors_heuristic`'s inner comparison loop).
    #[inline]
    pub(super) fn decode_vec_ref(raw: &'a [u8], expected_dims: usize) -> Result<QuantVecRef<'a>> {
        if raw.len() < NODE_HEADER_LEN {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw node"));
        }
        let mut pos = NODE_HEADER_LEN;
        QuantVecRef::decode(raw, &mut pos, expected_dims)
    }

    #[inline]
    pub(super) fn layer_bytes(&self, layer: usize) -> Option<&'a [u8]> {
        if layer == 0 {
            return Some(self.layer0_raw);
        }
        if layer > self.level as usize {
            return None;
        }
        let mut pos = 0usize;
        for l in 0..=layer {
            let n = u16::from_le_bytes([self.layers_raw[pos], self.layers_raw[pos + 1]]) as usize;
            pos += 2;
            let bytes = n * 4;
            if l == layer {
                return Some(&self.layers_raw[pos..pos + bytes]);
            }
            pos += bytes;
        }
        None
    }

    #[inline]
    pub(super) fn layer_neighbors(&self, layer: usize) -> impl Iterator<Item = u32> + 'a {
        let slice = self.layer_bytes(layer).unwrap_or(&[]);
        slice.as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c))
    }

    #[inline]
    pub(super) fn layer0_neighbors(&self) -> impl Iterator<Item = u32> + 'a {
        self.layer0_raw.as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c))
    }
}

/// Header peek for 2-hop predicate pre-filtering without decoding the vector payload: the entity of a node
/// that holds one vector, or `None` for a shared node, whose vectors must be looked up.
#[inline]
pub(super) fn peek_node_entity(raw: &[u8]) -> Result<Option<EntityKey>> {
    if raw.len() < NODE_HEADER_LEN {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated hnsw node"));
    }
    let entity = EntityKey(u64::from_le_bytes(raw[0..8].try_into().expect("8")));
    Ok((raw[21] == 0).then_some(entity))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LiveMapping {
    /// The node that holds the vector in either graph, by [`Graph::half`]. Only the entry of a graph that has
    /// the vector counts: a graph that was deleted, or that the vector is not copied to yet, may leave a stale
    /// one. A pending vector has none.
    pub(super) nodes: [Option<u32>; 2],
    pub(super) vec_gen: u64,
}

impl LiveMapping {
    pub(super) fn new(vec_gen: u64, node_id: Option<u32>) -> Self {
        let mut nodes = [None; 2];
        if let Some(id) = node_id {
            nodes[half_of(id)] = Some(id);
        }
        Self { nodes, vec_gen }
    }

    pub(super) fn encode(self) -> [u8; 16] {
        let mut buf = [0u8; 16];
        buf[0..4].copy_from_slice(&self.nodes[0].unwrap_or(NO_NODE).to_le_bytes());
        buf[4..8].copy_from_slice(&self.nodes[1].unwrap_or(NO_NODE).to_le_bytes());
        buf[8..16].copy_from_slice(&self.vec_gen.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 16 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt live_map entry"));
        }
        let node = |at: usize| {
            let id = u32::from_le_bytes(raw[at..at + 4].try_into().expect("4"));
            (id != NO_NODE).then_some(id)
        };
        let nodes = [node(0), node(4)];
        if nodes.iter().enumerate().any(|(half, id)| id.is_some_and(|id| half_of(id) != half)) {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "live_map entry names a node of the wrong graph"));
        }
        Ok(Self { nodes, vec_gen: u64::from_le_bytes(raw[8..16].try_into().expect("8")) })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PendingUpsert(pub(super) u64);

impl PendingUpsert {
    pub(super) fn encode(self) -> [u8; 9] {
        let mut buf = [0u8; 9];
        buf[0] = PENDING_UPSERT;
        buf[1..9].copy_from_slice(&self.0.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 9 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt vec_pending op"));
        }
        match raw[0] {
            PENDING_UPSERT => Ok(Self(u64::from_le_bytes(raw[1..9].try_into().expect("8")))),
            other => Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown pending op {other}"))),
        }
    }
}

/// Deterministic level assignment seeded by `(seed, entity_key, chunk)` using SplitMix64 mixing.
pub fn deterministic_level(seed: u64, entity: EntityKey, chunk: u32) -> u8 {
    let mut z =
        seed ^ entity.0.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ ((chunk as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    // Map to open interval (0, 1] using top 53 bits.
    let u = ((z >> 11) as f64 + 1.0) / ((1u64 << 53) as f64);
    let m_l = 1.0 / (HNSW_M as f64).ln();
    let lvl = (-u.ln() * m_l).floor() as u32;
    lvl.min(HNSW_MAX_LEVEL as u32) as u8
}

// Key builders
pub(super) fn node_key(id: u32) -> [u8; 5] {
    let mut k = [0u8; 5];
    k[0] = TAG_NODES;
    k[1..5].copy_from_slice(&id.to_be_bytes());
    k
}

pub(super) fn pending_key(entity: EntityKey, chunk: u32) -> [u8; 13] {
    let mut k = [0u8; 13];
    k[0] = TAG_PENDING;
    k[1..9].copy_from_slice(&entity.to_be_bytes());
    k[9..13].copy_from_slice(&chunk.to_be_bytes());
    k
}

pub(super) fn live_map_key(entity: EntityKey, chunk: u32) -> [u8; 13] {
    let mut k = [0u8; 13];
    k[0] = TAG_LIVE_MAP;
    k[1..9].copy_from_slice(&entity.to_be_bytes());
    k[9..13].copy_from_slice(&chunk.to_be_bytes());
    k
}

pub(super) fn decode_live_map_key(k: &[u8]) -> Result<VectorKey> {
    if k.len() != 13 || k[0] != TAG_LIVE_MAP {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt live_map key"));
    }
    Ok((EntityKey::from_be_bytes(k[1..9].try_into().expect("8")), u32::from_be_bytes(k[9..13].try_into().expect("4"))))
}

/// `TAG_VEC_KEYS || half || digest`: finds the node of a graph that already holds a vector.
pub(super) fn vec_key(half: usize, vec: &QuantVec) -> [u8; 18] {
    let mut bytes = Vec::with_capacity(vec.encoded_len());
    vec.encode(&mut bytes);
    let digest = Sha256::digest(&bytes);
    let mut k = [0u8; 18];
    k[0] = TAG_VEC_KEYS;
    k[1] = half as u8;
    k[2..18].copy_from_slice(&digest[..16]);
    k
}

/// The key ranges that hold one graph and nothing else.
pub(super) fn graph_ranges(half: usize) -> [std::ops::Range<Vec<u8>>; 3] {
    let by_node = |tag: u8| match half {
        0 => vec![tag]..vec![tag, 0x80],
        _ => vec![tag, 0x80]..vec![tag + 1],
    };
    let vec_keys = vec![TAG_VEC_KEYS, half as u8]..vec![TAG_VEC_KEYS, half as u8 + 1];
    [by_node(TAG_NODES), by_node(TAG_MEMBERS), vec_keys]
}

/// `TAG_MEMBERS || NodeId`: the number of live vectors on a shared node.
pub(super) fn member_count_key(node: u32) -> [u8; 5] {
    let mut k = node_key(node);
    k[0] = TAG_MEMBERS;
    k
}

/// `TAG_MEMBERS || NodeId || EntityKey || chunk`: one live vector on a shared node.
pub(super) fn member_key(node: u32, entity: EntityKey, chunk: u32) -> [u8; 17] {
    let mut k = [0u8; 17];
    k[..5].copy_from_slice(&member_count_key(node));
    k[5..13].copy_from_slice(&entity.to_be_bytes());
    k[13..17].copy_from_slice(&chunk.to_be_bytes());
    k
}

pub(super) fn decode_member_key(k: &[u8]) -> Result<(u32, EntityKey, u32)> {
    if k.len() != 17 || k[0] != TAG_MEMBERS {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt hnsw member key"));
    }
    Ok((
        u32::from_be_bytes(k[1..5].try_into().expect("4")),
        EntityKey::from_be_bytes(k[5..13].try_into().expect("8")),
        u32::from_be_bytes(k[13..17].try_into().expect("4")),
    ))
}

pub(super) fn decode_u32(raw: &[u8]) -> Result<u32> {
    raw.try_into()
        .map(u32::from_le_bytes)
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt hnsw node reference or member count"))
}

/// The vector a graph node stores. Distances are cosine, so vectors that differ only in length, or only in
/// the sign of a zero, get the same bytes and share a node.
pub(super) fn graph_vec(vec: &[f32], mode: Quantization) -> QuantVec {
    let mut unit = if mode == Quantization::F32 { PreparedQuery::new(vec).unit } else { vec.to_vec() };
    for x in &mut unit {
        *x += 0.0;
    }
    QuantVec::from_f32(&unit, mode)
}

pub(super) fn primary_emb_key(index_id: IndexId, entity: EntityKey, chunk: u32) -> [u8; 16] {
    let mut k = [0u8; 16];
    k[0..4].copy_from_slice(&index_id.0.to_be_bytes());
    k[4..12].copy_from_slice(&entity.to_be_bytes());
    k[12..16].copy_from_slice(&chunk.to_be_bytes());
    k
}

pub(super) fn encode_primary_emb(vec_gen: u64, vec: &[f32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + vec.len() * 4);
    out.extend_from_slice(&vec_gen.to_le_bytes());
    out.extend_from_slice(&(vec.len() as u32).to_le_bytes());
    for &f in vec {
        out.extend_from_slice(&f.to_le_bytes());
    }
    out
}

pub(super) fn decode_primary_emb_ref(raw: &[u8], expected_dims: usize) -> Result<(u64, &[u8])> {
    if raw.len() < 12 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated primary embedding"));
    }
    let vec_gen = u64::from_le_bytes(raw[0..8].try_into().expect("8"));
    let dims = u32::from_le_bytes(raw[8..12].try_into().expect("4")) as usize;
    let expected_bytes = dims
        .checked_mul(4)
        .and_then(|b| b.checked_add(12))
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "primary embedding byte size overflow"))?;
    if dims != expected_dims || raw.len() != expected_bytes {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "primary embedding length/dims mismatch"));
    }
    let body = &raw[12..];
    for &c in body.as_chunks::<4>().0 {
        if !f32::from_le_bytes(c).is_finite() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "non-finite primary embedding"));
        }
    }
    Ok((vec_gen, body))
}

pub(super) fn decode_primary_emb(raw: &[u8], expected_dims: usize) -> Result<(u64, Vec<f32>)> {
    let (vec_gen, body) = decode_primary_emb_ref(raw, expected_dims)?;
    let mut vec = Vec::with_capacity(expected_dims);
    for &c in body.as_chunks::<4>().0 {
        vec.push(f32::from_le_bytes(c));
    }
    Ok((vec_gen, vec))
}

pub(super) fn validate_vector(vec: &[f32], expected_dims: u32) -> Result<()> {
    if vec.len() != expected_dims as usize {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("vector dimension mismatch: expected {expected_dims}, got {}", vec.len()),
        ));
    }
    if vec.iter().any(|f| !f.is_finite()) {
        return Err(ElmdbError::new(ErrorCode::ValidationFailed, "vector contains non-finite float"));
    }
    Ok(())
}

pub(super) fn load_meta_or_init<R: KvRead>(txn: &R, db: SubDbHandle, def: &IndexDef) -> Result<HnswMeta> {
    let IndexKind::Vector { dims, quantization, .. } = &def.kind else {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Vector index"));
    };
    let expected_q = Quantization::parse(quantization)?;
    if let Some(raw) = txn.get(db, &[TAG_META])? {
        let meta = HnswMeta::decode(&raw)?;
        if meta.dims != *dims || meta.quantization != expected_q {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw meta does not match index definition"));
        }
        return Ok(meta);
    }
    Ok(HnswMeta::new(*dims, expected_q, 0xE1ED_B200_0000_0000u64.wrapping_add(def.id.0 as u64)))
}
