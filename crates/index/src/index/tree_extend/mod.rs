//! The extension of the note commitment trees over the blocks after them. [`TreeRead`] reads
//! the blocks and the end of the trees in one snapshot, a [`TreeRun`] hashes them, and
//! [`TreeRows`] holds the rows that one write adds. Only the read and the write hold an LMDB
//! transaction. The decode and the hashes run on scoped threads between them.

use std::ops::RangeInclusive;

use heed::RwTxn;
use sapling_crypto::Node as SaplingNode;
use zakura_chain::block;
use ztreamer_chain::codec::{CompactBlockRecord, RangeDecoder, RecordTreeMeta, TreeSizes};
use ztreamer_snapshot::{
    manifest_entry::Frontiers,
    pool::{Pool, SubtreeRoot},
};

use super::{
    BlockId, IndexError, IndexSnapshot, RANGE_SIZE, TreeError,
    tables::{SealedRange, Tables, range_start},
    tree_run::{OrchardNode, PoolHashed, TreeRun},
};
use crate::trees::{TreeExtension, par_map};

/// The most note commitments that one extension takes, unless one sealed range alone has more.
/// About 64 MiB of commitments.
const MAX_COMMITMENTS: u64 = 1 << 21;

/// Bound encoded input separately from the space for commitments. Admit at least one
/// whole range or mutable record so that an oversize item cannot stop progress.
const MAX_INPUT_BYTES: usize = 128 << 20;

/// The most blocks that one extension takes, rounded up to whole sealed ranges.
const MAX_BLOCKS: u32 = 50 * RANGE_SIZE;

/// The blocks after the trees of the index, and the run that starts where the trees end, as one
/// snapshot gives them. The sealed ranges stay encoded, so that the decode runs with no
/// transaction.
pub(crate) struct TreeRead {
    run: TreeRun,
    /// Whole sealed ranges, each with the index of its first record to take.
    sealed: Vec<(Vec<u8>, usize)>,
    /// The mutable blocks after the sealed ranges.
    mutable: Vec<CompactBlockRecord>,
}

impl TreeRead {
    /// Reads one bounded batch, or none when the trees reach the durable tip.
    pub(crate) fn read(snapshot: &IndexSnapshot<'_>) -> Result<Option<Self>, IndexError> {
        Self::read_limited(snapshot, MAX_INPUT_BYTES)
    }

    fn read_limited(
        snapshot: &IndexSnapshot<'_>,
        mut remaining: usize,
    ) -> Result<Option<Self>, IndexError> {
        let state = snapshot.state();
        let Some(tip) = state.durable_tip() else {
            return Ok(None);
        };
        let base = snapshot.trees_through()?;
        let first = base.map_or(0, |through| through + 1);
        if first > tip.height {
            return Ok(None);
        }
        let start_sizes = base
            .map(|through| snapshot.block::<RecordTreeMeta>(through))
            .transpose()?
            .map_or_else(TreeSizes::default, |record| record.end_tree_sizes);
        let run = TreeRun::from_index(snapshot, base, start_sizes)?;
        let mut read = Self { run, sealed: Vec::new(), mutable: Vec::new() };

        let last = tip.height.min(first.saturating_add(MAX_BLOCKS - 1));
        let fits = |height, sizes: TreeSizes| {
            let added = sizes.checked_sub(start_sizes).ok_or(TreeError::Sizes { height })?;
            Ok::<_, TreeError>(added.total() <= MAX_COMMITMENTS)
        };
        let mut height = first;
        while height <= last && state.sealed_through().is_some_and(|sealed| height <= sealed) {
            let start = range_start(height);
            let blob =
                snapshot.sealed_range_bytes(start)?.ok_or(IndexError::Coverage { height })?;
            let range = SealedRange::new_trusted(start, blob)?;
            let end: RecordTreeMeta = range.read(range.end())?;
            if (!fits(end.height, end.end_tree_sizes)? || blob.len() > remaining) && height != first
            {
                return Ok(Some(read));
            }
            remaining = remaining.saturating_sub(blob.len());
            read.sealed.push((blob.to_vec(), (height - start) as usize));
            height = start + RANGE_SIZE;
        }
        for height in height..=last {
            let bytes = snapshot.mutable_bytes(height)?;
            if bytes.len() > remaining && height != first {
                break;
            }
            let record = CompactBlockRecord::decode(bytes)?;
            if !fits(height, record.end_tree_sizes)? && height != first {
                break;
            }
            remaining = remaining.saturating_sub(bytes.len());
            read.mutable.push(record);
        }
        Ok(Some(read))
    }

    /// Decodes the blocks, each sealed range on up to `threads` threads, and adds them to the
    /// run in height order.
    pub(crate) fn decode(self, threads: usize) -> Result<TreeRun, IndexError> {
        let Self { mut run, sealed, mutable } = self;
        for (blob, from) in sealed {
            let decoder = RangeDecoder::new_trusted(&blob)?;
            let records =
                par_map(RANGE_SIZE as usize - from, threads, |at| decoder.record(from + at));
            for record in records {
                run.push(&record?)?;
            }
        }
        mutable.iter().try_for_each(|record| run.push(record))?;
        Ok(run)
    }
}

/// The rows that a [`TreeRun`] adds to the trees of each pool, and what they give: the frontiers
/// at the end of each block of the run, and the subtrees that it completes.
/// [`Index::write_tree_rows`](super::Index::write_tree_rows) writes them.
pub struct TreeRows {
    /// The last block before the run, where the trees of the index must end.
    pub(crate) base: Option<u32>,
    pub(crate) end: BlockId,
    pub(crate) extension: TreeExtension,
    pub(crate) sapling: PoolHashed<SaplingNode>,
    pub(crate) orchard: PoolHashed<OrchardNode>,
    pub(crate) ironwood: PoolHashed<OrchardNode>,
}

impl std::fmt::Debug for TreeRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TreeRows").field("extension", &self.extension).finish_non_exhaustive()
    }
}

impl TreeRows {
    /// The blocks that the rows cover.
    pub const fn extension(&self) -> TreeExtension {
        self.extension
    }

    /// The frontier of each pool at the end of the block at `height` of the run, in the RPC
    /// encoding of `GetTreeState`: a pool with no commitments has the encoding of the empty tree.
    /// Returns `None` for a pool that the run did not start from a frontier and that has no
    /// commitments in the run through `height`.
    pub fn frontiers(&self, height: u32) -> Option<Frontiers> {
        Some(Frontiers {
            sapling: self.sapling.rpc_bytes(height)?,
            orchard: self.orchard.rpc_bytes(height)?,
            ironwood: self.ironwood.rpc_bytes(height)?,
        })
    }

    /// The subtrees that the blocks at `heights` complete, in the order of their blocks, and in
    /// one block Sapling, then Orchard, then Ironwood.
    pub fn subtree_roots(&self, heights: RangeInclusive<u32>) -> Vec<SubtreeRoot> {
        let mut roots = self.sapling.subtrees(Pool::Sapling, &heights);
        roots.extend(self.orchard.subtrees(Pool::Orchard, &heights));
        roots.extend(self.ironwood.subtrees(Pool::Ironwood, &heights));
        // A stable sort keeps the pool order within a block.
        roots.sort_by_key(|(height, _)| *height);
        roots.into_iter().map(|(_, root)| root).collect()
    }

    /// Writes the rows and moves the tree height to the last block of the run. Fails with
    /// [`TreeError::Moved`] and writes nothing if the trees do not end at the start of the run,
    /// or if the last block of the run is not in the index.
    pub(crate) fn write(
        self,
        txn: &mut RwTxn<'_>,
        tables: Tables,
    ) -> Result<TreeExtension, IndexError> {
        let end = self.end;
        if tables.metadata.get_trees_through(txn)? != self.base
            || !is_canonical(txn, tables, end.height, end.hash)?
        {
            return Err(TreeError::Moved.into());
        }
        self.sapling.put(txn, tables, Pool::Sapling)?;
        self.orchard.put(txn, tables, Pool::Orchard)?;
        self.ironwood.put(txn, tables, Pool::Ironwood)?;
        tables.metadata.put_trees_through(txn, Some(end.height))?;
        Ok(self.extension)
    }
}

/// Returns `true` if the block at `height` has the hash `hash` in the index of `txn`.
fn is_canonical(
    txn: &RwTxn<'_>,
    tables: Tables,
    height: u32,
    hash: block::Hash,
) -> Result<bool, IndexError> {
    Ok(tables.hash_to_height.get(txn, &hash)? == Some(height))
}

#[cfg(test)]
mod tests;
