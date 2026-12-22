use super::*;

const HNSW_META_LEN: usize = 63;
/// Bytes before the quantized vector: entity, chunk, vec_gen, level, shared, parent, children.
pub(super) const NODE_HEADER_LEN: usize = 27;
const NO_PARENT: u32 = u32::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HnswMeta {
    pub dims: u32,
    pub quantization: Quantization,
    pub seed: u64,
    pub next_node_id: u32,
    pub next_vec_gen: u64,
    pub entry_point: Option<u32>,
    pub max_level: u8,
    /// Graph nodes with at least one live vector. Equal vectors share a node.
    pub live_nodes: u64,
    /// Graph nodes whose vectors are all gone.
    pub dead_nodes: u64,
    pub pending_count: u64,
    /// Live vectors in the graph, which is `live_nodes` plus every further vector on a shared node.
    pub live_vectors: u64,
}

impl HnswMeta {
    pub fn new(dims: u32, quantization: Quantization, seed: u64) -> Self {
        Self {
            dims,
            quantization,
            seed,
            next_node_id: 0,
            next_vec_gen: 1,
            entry_point: None,
            max_level: 0,
            live_nodes: 0,
            dead_nodes: 0,
            pending_count: 0,
            live_vectors: 0,
        }
    }

    pub fn should_compact(&self) -> bool {
        let total = self.live_nodes.saturating_add(self.dead_nodes);
        total > COMPACT_MIN_NODES && self.dead_nodes.saturating_mul(4) >= total
    }

    pub(super) fn encode(self) -> [u8; HNSW_META_LEN] {
        let mut buf = [0u8; HNSW_META_LEN];
        buf[0..4].copy_from_slice(&self.dims.to_le_bytes());
        buf[4] = self.quantization.tag();
        buf[5..13].copy_from_slice(&self.seed.to_le_bytes());
        buf[13..17].copy_from_slice(&self.next_node_id.to_le_bytes());
        buf[17..25].copy_from_slice(&self.next_vec_gen.to_le_bytes());
        match self.entry_point {
            Some(ep) => {
                buf[25] = 1;
                buf[26..30].copy_from_slice(&ep.to_le_bytes());
            }
            None => {
                buf[25] = 0;
            }
        }
        buf[30] = self.max_level;
        buf[31..39].copy_from_slice(&self.live_nodes.to_le_bytes());
        buf[39..47].copy_from_slice(&self.dead_nodes.to_le_bytes());
        buf[47..55].copy_from_slice(&self.pending_count.to_le_bytes());
        buf[55..63].copy_from_slice(&self.live_vectors.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != HNSW_META_LEN {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt hnsw meta"));
        }
        let dims = u32::from_le_bytes(raw[0..4].try_into().expect("4"));
        let quantization = Quantization::from_tag(raw[4])?;
        let seed = u64::from_le_bytes(raw[5..13].try_into().expect("8"));
        let next_node_id = u32::from_le_bytes(raw[13..17].try_into().expect("4"));
        let next_vec_gen = u64::from_le_bytes(raw[17..25].try_into().expect("8"));
        let entry_point = match raw[25] {
            0 => None,
            1 => Some(u32::from_le_bytes(raw[26..30].try_into().expect("4"))),
            other => return Err(ElmdbError::new(ErrorCode::Corrupted, format!("corrupt ep flag {other}"))),
        };
        let max_level = raw[30];
        let live_nodes = u64::from_le_bytes(raw[31..39].try_into().expect("8"));
        let dead_nodes = u64::from_le_bytes(raw[39..47].try_into().expect("8"));
        let pending_count = u64::from_le_bytes(raw[47..55].try_into().expect("8"));
        let live_vectors = u64::from_le_bytes(raw[55..63].try_into().expect("8"));
        if dims == 0 || dims > 16_384 || max_level > HNSW_MAX_LEVEL || next_vec_gen == 0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw meta bounds check failed"));
        }
        Ok(Self {
            dims,
            quantization,
            seed,
            next_node_id,
            next_vec_gen,
            entry_point,
            max_level,
            live_nodes,
            dead_nodes,
            pending_count,
            live_vectors,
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
        out.extend_from_slice(&self.parent.unwrap_or(NO_PARENT).to_le_bytes());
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
        let parent = (parent != NO_PARENT).then_some(parent);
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
    pub(super) node_id: Option<u32>,
    pub(super) vec_gen: u64,
}

impl LiveMapping {
    pub(super) fn encode(self) -> [u8; 13] {
        let mut buf = [0u8; 13];
        match self.node_id {
            Some(id) => {
                buf[0] = 1;
                buf[1..5].copy_from_slice(&id.to_le_bytes());
            }
            None => {
                buf[0] = 0;
            }
        }
        buf[5..13].copy_from_slice(&self.vec_gen.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 13 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt live_map entry"));
        }
        let node_id = match raw[0] {
            0 => None,
            1 => Some(u32::from_le_bytes(raw[1..5].try_into().expect("4"))),
            other => return Err(ElmdbError::new(ErrorCode::Corrupted, format!("corrupt live_map flag {other}"))),
        };
        let vec_gen = u64::from_le_bytes(raw[5..13].try_into().expect("8"));
        Ok(Self { node_id, vec_gen })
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

/// `TAG_VEC_KEYS || digest`: finds the node that already holds a vector.
pub(super) fn vec_key(vec: &QuantVec) -> [u8; 17] {
    let mut bytes = Vec::with_capacity(vec.encoded_len());
    vec.encode(&mut bytes);
    let digest = Sha256::digest(&bytes);
    let mut k = [0u8; 17];
    k[0] = TAG_VEC_KEYS;
    k[1..17].copy_from_slice(&digest[..16]);
    k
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
