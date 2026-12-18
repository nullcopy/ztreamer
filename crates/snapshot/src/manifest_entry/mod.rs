//! What a snapshot manifest says about one sealed range.
//!
//! A [`ManifestEntry`] gives the end of a range, its tree frontiers, the subtrees that it
//! completed, and the length and the BLAKE3 digest of its blob. Its `epoch_end` flag follows the
//! epoch rule of [`MAX_RANGES`] and [`MAX_COMMITMENTS`]. Each `range_meta` row of the index keeps
//! one entry. The `wire` module converts an entry to and from the Replicator `ManifestEntry`
//! message. Serde gives the JSON form of an entry in the snapshot manifest: see
//! [`manifest`](crate::manifest) for an example.

use serde::{Deserialize, Serialize};
use zakura_chain::block;

use crate::pool::{SubtreeRoot, put_subtree_roots, take_subtree_roots};
use ztreamer_chain::codec::{CodecError, Reader, TreeSizes, put_bytes, take_bool};

mod wire;
pub use wire::WireError;

/// The version of the manifest format. The JSON manifest of a snapshot and the Replicator
/// `ManifestEntry` message use this version.
pub const MANIFEST_VERSION: u32 = 1;

/// The maximum number of ranges in one verification epoch.
pub const MAX_RANGES: usize = 10;

/// A verification epoch closes at the first range that makes the epoch add this number of note
/// commitments, or more. The count includes all three pools.
pub const MAX_COMMITMENTS: u64 = 1_000_000;

/// Minimum blob length in bytes for parallel BLAKE3 hashing via rayon in
/// [`BlobDigest::hash_parallel`].
///
/// This is a measured heuristic rather than a hardware constant: benchmarks on a 30-core host
/// showed the crossover over single-threaded `blake3::hash` around 1–2 MiB because waking and
/// dispatching the process-global rayon pool dominates for smaller blobs (including light ranges
/// around 150 KiB–1 MiB). At 2 MiB and above, parallel hashing wins across pool sizes while
/// smaller blobs stay on the fast serial path.
const PARALLEL_HASH_THRESHOLD: usize = 2 * 1024 * 1024;

/// What a snapshot manifest says about one sealed range.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ManifestEntry {
    /// The range blob format version.
    pub range_version: u8,
    /// The first height of the range.
    pub start_height: u32,
    /// The last height of the range.
    pub end_height: u32,
    /// The hash of the block at `end_height`. The JSON form is hex in display order.
    #[serde(with = "crate::json::display")]
    pub end_hash: block::Hash,
    /// The cumulative tree sizes after the block at `end_height`.
    #[serde(with = "TreeSizesJson")]
    pub end_tree_sizes: TreeSizes,
    /// The tree frontiers after the block at `end_height`. The JSON form has one field per pool
    /// in the entry: `sapling_frontier`, `orchard_frontier` and `ironwood_frontier`.
    #[serde(flatten)]
    pub frontiers: Frontiers,
    /// The subtrees that the range completed.
    pub subtree_roots: Vec<SubtreeRoot>,
    /// The BLAKE3 digest of the range blob.
    pub blob_digest: BlobDigest,
    /// The length of the range blob in bytes.
    pub blob_len: u64,
    /// `true` if the range closes a verification epoch.
    pub epoch_end: bool,
}

impl ManifestEntry {
    /// Checks that `blob` has the length and the BLAKE3 digest of the entry, hashing serially on
    /// the calling thread via [`BlobDigest::hash`]. It checks the length first, because the digest
    /// reads the full blob.
    pub fn check_blob(&self, blob: &[u8]) -> Result<(), BlobMismatch> {
        self.check_blob_with(blob, BlobDigest::hash)
    }

    /// Checks that `blob` has the length and the BLAKE3 digest of the entry, hashing blobs of at
    /// least 2 MiB in parallel via [`BlobDigest::hash_parallel`]. It checks the length first,
    /// because the digest reads the full blob.
    ///
    /// Intended for single-caller synchronous or offloaded blocking paths; never call this inside
    /// an async Tokio task poll or from many concurrent CPU workers. See
    /// [`BlobDigest::hash_parallel`] for thread-pool and panic details.
    pub fn check_blob_parallel(&self, blob: &[u8]) -> Result<(), BlobMismatch> {
        self.check_blob_with(blob, BlobDigest::hash_parallel)
    }

    /// Checks `blob` length first, then compares `hash(blob)` against `self.blob_digest`.
    fn check_blob_with(
        &self,
        blob: &[u8],
        hash: impl FnOnce(&[u8]) -> BlobDigest,
    ) -> Result<(), BlobMismatch> {
        let actual = blob.len() as u64;
        if actual != self.blob_len {
            return Err(BlobMismatch::Len { expected: self.blob_len, actual });
        }
        (hash(blob) == self.blob_digest).then_some(()).ok_or(BlobMismatch::Digest)
    }

    /// Makes an entry from the records of a range and from a range blob. For tests only.
    ///
    /// - `records` gives the start height (first record), and the end height, the end hash and
    ///   the end tree sizes (last record).
    /// - `blob` gives the range version (its first byte), the digest and the length.
    /// - The frontiers and the subtree roots are empty. `epoch_end` is false.
    ///
    /// `blob` can be different from the encoding of `records`. Thus a test can make an entry for
    /// a changed blob. To set other values, use struct update syntax.
    ///
    /// # Panics
    ///
    /// Panics if `records` or `blob` is empty.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn from_records_and_blob(
        records: &[ztreamer_chain::codec::CompactBlockRecord],
        blob: &[u8],
    ) -> Self {
        let last = records.last().unwrap();
        Self {
            range_version: blob[0],
            start_height: records[0].height,
            end_height: last.height,
            end_hash: last.hash,
            end_tree_sizes: last.end_tree_sizes,
            frontiers: Frontiers::default(),
            subtree_roots: Vec::new(),
            blob_digest: BlobDigest::hash(blob),
            blob_len: blob.len() as u64,
            epoch_end: false,
        }
    }

    /// Writes the entry in the `range_meta` layout of the index.
    pub fn encode_into(&self, bytes: &mut Vec<u8>) {
        bytes.push(self.range_version);
        bytes.extend_from_slice(&self.start_height.to_be_bytes());
        bytes.extend_from_slice(&self.end_height.to_be_bytes());
        bytes.extend_from_slice(&self.end_hash.0);
        for size in
            [self.end_tree_sizes.sapling, self.end_tree_sizes.orchard, self.end_tree_sizes.ironwood]
        {
            bytes.extend_from_slice(&size.to_be_bytes());
        }
        for frontier in [&self.frontiers.sapling, &self.frontiers.orchard, &self.frontiers.ironwood]
        {
            put_bytes(bytes, frontier);
        }
        put_subtree_roots(bytes, &self.subtree_roots);
        bytes.extend_from_slice(&self.blob_digest.0);
        bytes.extend_from_slice(&self.blob_len.to_be_bytes());
        bytes.push(u8::from(self.epoch_end));
    }

    /// Reads an entry that [`ManifestEntry::encode_into`] wrote.
    pub fn decode_from(reader: &mut Reader<'_>) -> Result<Self, CodecError> {
        let range_version = reader.u8()?;
        let start_height = reader.u32()?;
        let end_height = reader.u32()?;
        let end_hash = block::Hash(reader.array()?);
        let end_tree_sizes =
            TreeSizes { sapling: reader.u32()?, orchard: reader.u32()?, ironwood: reader.u32()? };
        let frontiers = Frontiers {
            sapling: reader.bytes()?.to_vec(),
            orchard: reader.bytes()?.to_vec(),
            ironwood: reader.bytes()?.to_vec(),
        };
        let subtree_roots = take_subtree_roots(reader)?;
        let blob_digest = BlobDigest(reader.array()?);
        let blob_len = reader.u64()?;
        let epoch_end = take_bool(reader)?;
        Ok(Self {
            range_version,
            start_height,
            end_height,
            end_hash,
            end_tree_sizes,
            frontiers,
            subtree_roots,
            blob_digest,
            blob_len,
            epoch_end,
        })
    }
}

/// The three note commitment tree frontiers at the end of a range, each in the `zcashd` RPC
/// encoding. An empty frontier means the pool was not active at that height. The JSON form of
/// each frontier is hex.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Frontiers {
    /// Sapling frontier.
    #[serde(rename = "sapling_frontier")]
    #[serde(with = "crate::json::hex_bytes")]
    pub sapling: Vec<u8>,
    /// Orchard frontier.
    #[serde(rename = "orchard_frontier")]
    #[serde(with = "crate::json::hex_bytes")]
    pub orchard: Vec<u8>,
    /// Ironwood frontier.
    #[serde(rename = "ironwood_frontier")]
    #[serde(with = "crate::json::hex_bytes")]
    pub ironwood: Vec<u8>,
}

impl Frontiers {
    /// Returns `true` if each pool that is active in `before` is also active in `self`.
    ///
    /// An empty frontier means that the pool is not active: `z_gettreestate` gives no tree for
    /// it. An active pool always has a frontier, also when its tree is empty. A pool does not
    /// become inactive, so `false` means that `self` is wrong.
    pub const fn follows(&self, before: &Self) -> bool {
        (before.sapling.is_empty() || !self.sapling.is_empty())
            && (before.orchard.is_empty() || !self.orchard.is_empty())
            && (before.ironwood.is_empty() || !self.ironwood.is_empty())
    }
}

/// The BLAKE3 digest of a range blob. The JSON form is hex.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct BlobDigest(#[serde(with = "crate::json::hex_bytes")] pub [u8; 32]);

impl BlobDigest {
    /// Calculates the BLAKE3 digest of `blob` synchronously on the calling thread.
    ///
    /// This method never dispatches to a thread pool and is safe to call from concurrent worker
    /// threads without global-pool contention.
    pub fn hash(blob: &[u8]) -> Self {
        Self(*blake3::hash(blob).as_bytes())
    }

    /// Calculates the BLAKE3 digest of `blob`, using the process-global rayon thread pool when
    /// `blob` is at least 2 MiB and falling back to [`Self::hash`] for smaller inputs.
    ///
    /// Produces the exact same BLAKE3 digest as [`Self::hash`]. Parallel calls block the calling
    /// thread until the global rayon pool finishes, and `RAYON_NUM_THREADS` bounds the worker
    /// count. Intended only for single-caller synchronous or offloaded blocking paths (such as
    /// snapshot export and background range metadata filling); never call this inside an async
    /// Tokio task poll or from many concurrent CPU workers.
    ///
    /// # Panics
    ///
    /// The first call with a blob of at least 2 MiB lazily initializes the global rayon thread
    /// pool and panics if the OS refuses to spawn worker threads.
    pub fn hash_parallel(blob: &[u8]) -> Self {
        if blob.len() < PARALLEL_HASH_THRESHOLD {
            return Self::hash(blob);
        }
        let mut hasher = blake3::Hasher::new();
        hasher.update_rayon(blob);
        Self(*hasher.finalize().as_bytes())
    }
}

/// Why a range blob does not match its [`ManifestEntry`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BlobMismatch {
    /// The length of the blob is not `blob_len`.
    #[error("the blob has {actual} bytes; the entry gives {expected}")]
    Len {
        /// The length that the entry gives.
        expected: u64,
        /// The length of the blob.
        actual: u64,
    },
    /// The BLAKE3 digest of the blob is not `blob_digest`.
    #[error("the blob does not have the digest that the entry gives")]
    Digest,
}

/// The JSON form of [`TreeSizes`]. `ztreamer_chain` does not use serde.
#[derive(Deserialize, Serialize)]
#[serde(remote = "TreeSizes")]
struct TreeSizesJson {
    sapling: u32,
    orchard: u32,
    ironwood: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use ztreamer_chain::test_utils::hash;

    #[test]
    fn check_blob_compares_the_length_then_the_digest() {
        let blob = b"range blob";
        let entry = ManifestEntry {
            blob_digest: BlobDigest::hash(blob),
            blob_len: blob.len() as u64,
            range_version: 1,
            start_height: 0,
            end_height: 999,
            end_hash: hash(999),
            end_tree_sizes: TreeSizes::default(),
            frontiers: Frontiers::default(),
            subtree_roots: Vec::new(),
            epoch_end: false,
        };
        assert_eq!(entry.check_blob(blob), Ok(()));
        assert_eq!(
            entry.check_blob(&blob[1..]),
            Err(BlobMismatch::Len { expected: 10, actual: 9 })
        );
        assert_eq!(entry.check_blob(b"other blob"), Err(BlobMismatch::Digest));
    }

    #[test]
    fn a_pool_that_becomes_inactive_does_not_follow() {
        let active = Frontiers { sapling: vec![1], orchard: vec![0, 0, 0], ironwood: Vec::new() };
        let mut later = Frontiers { ironwood: vec![2], ..active.clone() };
        assert!(later.follows(&active));
        assert!(active.follows(&Frontiers::default()));

        later.orchard.clear();
        assert!(!later.follows(&active));
    }

    #[test]
    fn known_answer_blake3_vectors_match_serial_and_parallel() {
        let empty = BlobDigest(
            hex::decode("af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262")
                .unwrap()
                .try_into()
                .unwrap(),
        );
        assert_eq!(BlobDigest::hash(b""), empty);
        assert_eq!(BlobDigest::hash_parallel(b""), empty);

        // Official BLAKE3 test vector for input bytes `i % 251` of length 3.
        let small: Vec<u8> = (0..3).map(|i| (i % 251) as u8).collect();
        let expected_small = BlobDigest(
            hex::decode("e1be4d7a8ab5560aa4199eea339849ba8e293d55ca0a81006726d184519e647f")
                .unwrap()
                .try_into()
                .unwrap(),
        );
        assert_eq!(BlobDigest::hash(&small), expected_small);
        assert_eq!(BlobDigest::hash_parallel(&small), expected_small);

        // Pinned vector above PARALLEL_HASH_THRESHOLD (2 MiB + 17 bytes of `i % 251`).
        let large: Vec<u8> = (0..PARALLEL_HASH_THRESHOLD + 17).map(|i| (i % 251) as u8).collect();
        let expected_large = BlobDigest(
            hex::decode("7f240d1ccdaeedca2693597a3c588de5c98644de40b7fda98b7d0a718447a8cf")
                .unwrap()
                .try_into()
                .unwrap(),
        );
        assert_eq!(BlobDigest::hash(&large), expected_large);
        assert_eq!(BlobDigest::hash_parallel(&large), expected_large);
    }

    #[test]
    fn parallel_digest_matches_serial_blake3() {
        for len in [
            0,
            1_024,
            PARALLEL_HASH_THRESHOLD - 1,
            PARALLEL_HASH_THRESHOLD,
            PARALLEL_HASH_THRESHOLD + 1,
            PARALLEL_HASH_THRESHOLD + 17,
        ] {
            let blob: Vec<u8> = (0..len).map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8).collect();
            let serial = BlobDigest::hash(&blob);
            assert_eq!(serial, BlobDigest(*blake3::hash(&blob).as_bytes()));
            assert_eq!(BlobDigest::hash_parallel(&blob), serial);
        }
    }

    #[test]
    fn check_blob_and_check_blob_parallel_reject_wrong_digests_above_threshold() {
        let mut blob: Vec<u8> = (0..PARALLEL_HASH_THRESHOLD + 17)
            .map(|i| (i.wrapping_mul(31) ^ (i >> 7)) as u8)
            .collect();
        let entry = ManifestEntry {
            blob_digest: BlobDigest::hash_parallel(&blob),
            blob_len: blob.len() as u64,
            range_version: 1,
            start_height: 0,
            end_height: 999,
            end_hash: hash(999),
            end_tree_sizes: TreeSizes::default(),
            frontiers: Frontiers::default(),
            subtree_roots: Vec::new(),
            epoch_end: false,
        };
        assert_eq!(entry.check_blob(&blob), Ok(()));
        assert_eq!(entry.check_blob_parallel(&blob), Ok(()));
        assert_eq!(
            entry.check_blob_parallel(&blob[1..]),
            Err(BlobMismatch::Len { expected: blob.len() as u64, actual: (blob.len() - 1) as u64 })
        );

        let mid = blob.len() / 2;
        blob[mid] ^= 0x01;
        assert_eq!(entry.check_blob(&blob), Err(BlobMismatch::Digest));
        assert_eq!(entry.check_blob_parallel(&blob), Err(BlobMismatch::Digest));
    }
}
