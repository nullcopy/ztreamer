//! [`LowFrontier`]: the part of a tree frontier below the stored nodes.

use std::mem;

use incrementalmerkletree::{Level, Position, frontier::Frontier};

use super::{DEPTH, STORED_FROM, TreeNode};

/// The positions of one chunk differ only in these low bits.
const CHUNK_MASK: u64 = (1 << STORED_FROM) - 1;

/// The bytes of an encoded low frontier before its nodes: the position, a big-endian `u32`.
const POSITION_BYTES: usize = 4;

/// The `zcashd` RPC encoding of an empty note commitment tree: absent left leaf, absent right
/// leaf, and an empty parents vector.
pub(crate) const EMPTY_TREE_RPC_BYTES: [u8; 3] = [0, 0, 0];

/// The part of a tree frontier below [`STORED_FROM`]: the last leaf, and the ommers of that leaf
/// below level [`STORED_FROM`]. With the stored nodes from [`STORED_FROM`] up it gives the whole
/// frontier.
///
/// All its nodes are in one chunk: the chunk of the last leaf. [`LowFrontier::append`] adds the
/// next leaf of the chunk, and [`LowFrontier::chunk_root`] gives the node of a full chunk.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LowFrontier<H> {
    /// The position of the last leaf.
    position: u64,
    /// The last leaf.
    leaf: H,
    /// The ommer at each level below [`STORED_FROM`] where `position` has a 1 bit, lowest first.
    ommers: Vec<H>,
}

impl<H: TreeNode> LowFrontier<H> {
    /// The frontier of the first leaf of a chunk, at `position`.
    pub(crate) fn first(position: u64, leaf: H) -> Self {
        debug_assert_eq!(position & CHUNK_MASK, 0, "a chunk starts at a multiple of its size");
        Self { position, leaf, ommers: Vec::new() }
    }

    /// The low frontier of the last leaf `leaf` at `position`, with its `ommers` below
    /// [`STORED_FROM`], lowest first.
    pub(crate) fn from_parts(position: u64, leaf: H, ommers: Vec<H>) -> Self {
        debug_assert_eq!(ommers.len(), (position & CHUNK_MASK).count_ones() as usize);
        Self { position, leaf, ommers }
    }

    /// The position of the last leaf.
    pub(crate) const fn position(&self) -> u64 {
        self.position
    }

    /// Returns `true` if the last leaf is the last leaf of its chunk.
    pub(crate) const fn ends_chunk(&self) -> bool {
        self.position & CHUNK_MASK == CHUNK_MASK
    }

    /// Adds `leaf` at the next position. The chunk must not be full: the next position must be in
    /// the same chunk.
    pub(crate) fn append(&mut self, leaf: H) {
        debug_assert!(!self.ends_chunk(), "the next leaf starts a new chunk");
        // The trailing 1 bits of the position are the complete subtrees that the old leaf
        // completes. Their ommers are the lowest ones.
        let complete = (self.position & CHUNK_MASK).trailing_ones() as usize;
        let mut carry = mem::replace(&mut self.leaf, leaf);
        for (level, ommer) in (0..).zip(self.ommers.drain(..complete)) {
            carry = H::combine(Level::from(level), &ommer, &carry);
        }
        self.ommers.insert(0, carry);
        self.position += 1;
    }

    /// The node at level [`STORED_FROM`] of the chunk, if the last leaf ends the chunk.
    pub(crate) fn chunk_root(&self) -> Option<H> {
        self.ends_chunk().then(|| {
            (0..).zip(&self.ommers).fold(self.leaf.clone(), |carry, (level, ommer)| {
                H::combine(Level::from(level), ommer, &carry)
            })
        })
    }

    /// The whole frontier. `node` gives the stored node at a level from [`STORED_FROM`] up and an
    /// index at that level.
    pub(crate) fn frontier<E>(
        &self,
        mut node: impl FnMut(u8, u64) -> Result<H, E>,
    ) -> Result<Frontier<H, DEPTH>, E> {
        let mut ommers = self.ommers.clone();
        for level in STORED_FROM..DEPTH {
            if (self.position >> level) & 1 == 1 {
                ommers.push(node(level, (self.position >> level) - 1)?);
            }
        }
        Ok(Frontier::from_parts(Position::from(self.position), self.leaf.clone(), ommers)
            .expect("there is one ommer for each 1 bit of the position"))
    }

    /// The bytes of the low frontier: the position as a big-endian `u32`, the leaf, then each
    /// ommer, lowest first.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let position = u32::try_from(self.position).expect("a tree size fits in u32");
        let mut bytes = Vec::with_capacity(POSITION_BYTES + 32 * (1 + self.ommers.len()));
        bytes.extend_from_slice(&position.to_be_bytes());
        bytes.extend_from_slice(&self.leaf.to_bytes());
        self.ommers.iter().for_each(|ommer| bytes.extend_from_slice(&ommer.to_bytes()));
        bytes
    }

    /// Reads what [`LowFrontier::encode`] writes. Returns `None` if the length does not match the
    /// position, or if a node is not a node of the pool.
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let raw = RawLowFrontier::decode(bytes)?;
        let leaf = H::from_bytes(*raw.leaf)?;
        let ommers =
            raw.ommers.iter().map(|bytes| H::from_bytes(*bytes)).collect::<Option<Vec<_>>>()?;
        Some(Self { position: raw.position, leaf, ommers })
    }
}

/// Borrowed view of an encoded [`LowFrontier`] whose framing has been checked before per-node
/// canonical field-element validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RawLowFrontier<'a> {
    position: u64,
    leaf: &'a [u8; 32],
    ommers: &'a [[u8; 32]],
}

impl<'a> RawLowFrontier<'a> {
    /// Parses the framing of [`LowFrontier::encode`] without decoding the 32-byte nodes. Returns
    /// `None` if the byte length does not match the encoded position.
    pub(crate) fn decode(bytes: &'a [u8]) -> Option<Self> {
        let (position, nodes) = bytes.split_first_chunk::<POSITION_BYTES>()?;
        let position = u64::from(u32::from_be_bytes(*position));
        let (nodes, rest) = nodes.as_chunks::<32>();
        let expected_ommers = (position & CHUNK_MASK).count_ones() as usize;
        let (leaf, ommers) = nodes.split_first()?;
        if !rest.is_empty() || ommers.len() != expected_ommers {
            return None;
        }
        Some(Self { position, leaf, ommers })
    }

    /// The position of the last leaf.
    pub(crate) const fn position(&self) -> u64 {
        self.position
    }

    /// Writes the `zcashd` legacy `CommitmentTree` RPC encoding directly from the 32-byte low
    /// frontier and stored node slices, validating every emitted node as a canonical `H` field
    /// element without rebuilding a `Frontier` or `NoteCommitmentTree`.
    ///
    /// Returns `Err(invalid())` if any emitted leaf, low ommer, or stored sibling is not a
    /// canonical node of `H`, or propagates any error returned by `node`.
    ///
    /// Layout: `Option<left> | Option<right> | CompactSize(DEPTH - 1) | parents[1..DEPTH]`, where
    /// each `Option` is `0x00` or `0x01 || 32-byte node`. Must remain byte-identical to
    /// [`TreeNode::rpc_bytes`].
    pub(crate) fn rpc_bytes<'n, H: TreeNode, E>(
        &self,
        mut node: impl FnMut(u8, u64) -> Result<&'n [u8; 32], E>,
        mut invalid: impl FnMut() -> E,
    ) -> Result<Vec<u8>, E> {
        const { assert!(DEPTH - 1 < 0xfd) };
        let position = self.position;
        let mut low_ommers = self.ommers.iter();
        let mut out =
            Vec::with_capacity(2 + usize::from(DEPTH) + 32 * (1 + position.count_ones() as usize));
        let mut push_node = |out: &mut Vec<u8>, bytes: &[u8; 32]| -> Result<(), E> {
            H::from_bytes(*bytes).ok_or_else(&mut invalid)?;
            out.push(1);
            out.extend_from_slice(bytes);
            Ok(())
        };
        if position & 1 == 1 {
            let left = low_ommers.next().expect("odd position has a level-0 ommer");
            push_node(&mut out, left)?;
            push_node(&mut out, self.leaf)?;
        } else {
            push_node(&mut out, self.leaf)?;
            out.push(0);
        }
        out.push(DEPTH - 1);
        for level in 1..STORED_FROM {
            if (position >> level) & 1 == 1 {
                let ommer = low_ommers.next().expect("each 1 bit below STORED_FROM has an ommer");
                push_node(&mut out, ommer)?;
            } else {
                out.push(0);
            }
        }
        debug_assert!(low_ommers.next().is_none());
        for level in STORED_FROM..DEPTH {
            if (position >> level) & 1 == 1 {
                let ommer = node(level, (position >> level) - 1)?;
                push_node(&mut out, ommer)?;
            } else {
                out.push(0);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use incrementalmerkletree::{Position, frontier::Frontier};
    use sapling_crypto::Node as SaplingNode;
    use zakura_chain::orchard;

    use super::*;

    fn distinct_nodes<H: TreeNode>(count: usize) -> Vec<H> {
        let mut nodes = Vec::with_capacity(count);
        for seed in 1u64.. {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&seed.to_le_bytes());
            if let Some(node) = H::from_bytes(bytes) {
                nodes.push(node);
                if nodes.len() == count {
                    return nodes;
                }
            }
        }
        unreachable!()
    }

    fn assert_raw_matches_legacy<H: TreeNode>(sizes: &[u64]) {
        assert_eq!(EMPTY_TREE_RPC_BYTES.as_slice(), H::rpc_bytes(Frontier::empty()).as_slice());

        let pool_nodes = distinct_nodes::<H>(40);
        for &size in sizes {
            let position = size - 1;
            let leaf = pool_nodes[0].clone();
            let mut cursor = 1usize;

            let mut low_ommers = Vec::new();
            let mut all_ommers = Vec::new();
            let mut stored_bytes = BTreeMap::<(u8, u64), [u8; 32]>::new();

            for level in 0..DEPTH {
                if (position >> level) & 1 == 1 {
                    let ommer = pool_nodes[cursor].clone();
                    cursor += 1;
                    if level < STORED_FROM {
                        low_ommers.push(ommer.clone());
                    } else {
                        stored_bytes.insert((level, (position >> level) - 1), ommer.to_bytes());
                    }
                    all_ommers.push(ommer);
                }
            }

            let frontier = Frontier::<H, DEPTH>::from_parts(
                Position::from(position),
                leaf.clone(),
                all_ommers,
            )
            .unwrap();
            let expected = H::rpc_bytes(frontier);

            let low = LowFrontier::from_parts(position, leaf, low_ommers);
            let encoded = low.encode();
            let raw = RawLowFrontier::decode(&encoded).unwrap();
            assert_eq!(raw.position(), position);
            let actual = raw
                .rpc_bytes::<H, _>(
                    |level, index| stored_bytes.get(&(level, index)).ok_or(Some((level, index))),
                    || None,
                )
                .unwrap();

            assert_eq!(actual, expected, "mismatch for tree size {size} (position {position:#x})");
        }
    }

    #[test]
    fn raw_rpc_bytes_matches_legacy_commitment_tree_for_all_pools_and_shapes() {
        let sizes = [
            1,
            2,
            3,
            4,
            7,
            8,
            255,
            256,
            257,
            258,
            511,
            512,
            513,
            769,
            1_023,
            1_024,
            65_536,
            65_537,
            0x0012_3456,
            0x0012_3457,
            (1u64 << 31) + 5,
            1u64 << 32,
        ];
        // Sapling uses SaplingNode; Orchard and Ironwood both use orchard::tree::Node.
        assert_raw_matches_legacy::<SaplingNode>(&sizes);
        assert_raw_matches_legacy::<orchard::tree::Node>(&sizes);
    }

    fn assert_rejects_noncanonical_nodes<H: TreeNode>() {
        let valid = distinct_nodes::<H>(3);
        let invalid = [0xffu8; 32];
        assert!(H::from_bytes(invalid).is_none());

        // Position 257 (size 258): has leaf, level-0 low ommer, and level-8 stored sibling.
        let position = 257u64;
        let stored_valid = valid[2].to_bytes();
        let make_encoded = |leaf: [u8; 32], ommer: [u8; 32]| {
            let mut bytes = Vec::with_capacity(POSITION_BYTES + 64);
            bytes.extend_from_slice(&(position as u32).to_be_bytes());
            bytes.extend_from_slice(&leaf);
            bytes.extend_from_slice(&ommer);
            bytes
        };

        // Noncanonical leaf.
        let bad_leaf = make_encoded(invalid, valid[1].to_bytes());
        let raw = RawLowFrontier::decode(&bad_leaf).unwrap();
        assert_eq!(raw.rpc_bytes::<H, _>(|_, _| Ok(&stored_valid), || "invalid"), Err("invalid"));

        // Noncanonical low ommer.
        let bad_ommer = make_encoded(valid[0].to_bytes(), invalid);
        let raw = RawLowFrontier::decode(&bad_ommer).unwrap();
        assert_eq!(raw.rpc_bytes::<H, _>(|_, _| Ok(&stored_valid), || "invalid"), Err("invalid"));

        // Noncanonical upper sibling.
        let ok_low = make_encoded(valid[0].to_bytes(), valid[1].to_bytes());
        let raw = RawLowFrontier::decode(&ok_low).unwrap();
        assert_eq!(raw.rpc_bytes::<H, _>(|_, _| Ok(&invalid), || "invalid"), Err("invalid"));
    }

    #[test]
    fn raw_rpc_bytes_rejects_noncanonical_field_elements() {
        assert_rejects_noncanonical_nodes::<SaplingNode>();
        assert_rejects_noncanonical_nodes::<orchard::tree::Node>();
    }

    #[test]
    fn raw_low_frontier_rejects_malformed_lengths() {
        let nodes = distinct_nodes::<SaplingNode>(2);
        let low = LowFrontier::from_parts(1, nodes[0], vec![nodes[1]]);
        let valid = low.encode();
        assert!(RawLowFrontier::decode(&valid).is_some());
        assert!(RawLowFrontier::decode(&[]).is_none());
        assert!(RawLowFrontier::decode(&valid[..3]).is_none());
        assert!(RawLowFrontier::decode(&valid[..valid.len() - 1]).is_none());
        assert!(RawLowFrontier::decode(&valid[..valid.len() - 32]).is_none());

        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(RawLowFrontier::decode(&trailing).is_none());

        let mut extra_node = valid;
        extra_node.extend_from_slice(&[0u8; 32]);
        assert!(RawLowFrontier::decode(&extra_node).is_none());
    }
}
