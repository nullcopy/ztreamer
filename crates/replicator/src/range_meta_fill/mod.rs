//! A background task that writes a `range_meta` row for each sealed range that has none.
//!
//! A ztreamer can be a snapshot source only when each sealed range has a [`RangeMeta`] row. The
//! row holds the manifest entry of the range and the node's answers for the range end. The index
//! writer seals ranges, but it does not write these rows. [`RangeMetaFiller`] writes them from the
//! index and from the node of a [`StateBackend`]. It writes one range at a time, in ascending
//! order. ztreamerd runs it in both modes: over the embedded node, and in the remote mode over the
//! remote node, for the ranges that the replica seals after its import.
//!
//! The filler does not write blocks and does not change the generation. It reads LMDB on a
//! blocking thread and yields between ranges. The writer and the serving path do not wait for it.
//!
//! The publisher trusts its configured node for subtree root values. It checks which subtrees
//! the range completes and their end heights. Rebuilding the trees here would duplicate the
//! importer's work. The importer reconstructs each root from the commitments before it commits.
//!
//! # Epochs
//!
//! An epoch is a group of consecutive ranges. A replica asks the node for the tree state once
//! for each epoch. [`ManifestEpoch::rule_closes`] gives the rule: an epoch closes at
//! [`MAX_RANGES`](ztreamer_snapshot::manifest_entry::MAX_RANGES) ranges, or when its ranges add
//! [`MAX_COMMITMENTS`](ztreamer_snapshot::manifest_entry::MAX_COMMITMENTS) note commitments. The
//! first limit that a range reaches closes the epoch.
//! The filler reads the rows that exist in height order. Thus a restart continues the same
//! grouping.

use std::{
    ops::RangeInclusive,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::sync::watch;
use tokio_util::task::TaskTracker;
use tracing::{Instrument as _, Span, field::Empty, info, warn};
use zakura_chain::{
    block,
    subtree::{NoteCommitmentSubtreeIndex, TRACKED_SUBTREE_HEIGHT},
};
use ztreamer_chain::codec::{
    CodecError, CompactBlockRecord, RANGE_FORMAT_VERSION, RANGE_SIZE, TreeSizes,
    decode_range_record,
};
use ztreamer_index::index::{
    Index, IndexError, IndexSnapshot,
    range_meta::{Attested, NodeId, RangeMeta, VerifyState},
};
use ztreamer_snapshot::{
    epoch::Epoch as ManifestEpoch,
    manifest_entry::{BlobDigest, Frontiers, ManifestEntry},
    pool::{Pool, PoolRoots, SubtreeNode, SubtreeRoot},
};

use ztreamer_backend::{BackendError, StateBackend, Subtrees};
use ztreamer_sync::head::ServingSnapshot;

/// The number of filled ranges between two progress lines in the log.
const LOG_EVERY: u64 = 100;

/// Why a fill pass stopped.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FillError {
    /// An index read or write failed.
    #[error(transparent)]
    Index(#[from] IndexError),
    /// A range blob did not decode.
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// The node did not return every subtree that completed in the range.
    #[error("inconsistent subtree response for range at {start}")]
    Subtrees { start: u32 },
    /// The node did not answer.
    #[error(transparent)]
    Backend(#[from] BackendError),
    /// The blocking thread for the index reads failed.
    #[error("index read task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    /// A sealed range is not in the index now. A deep reorg replaced it.
    #[error("sealed range at {start} changed during the fill")]
    Replaced {
        /// The first height of the range.
        start: u32,
    },
}

/// Writes a [`RangeMeta`] row for each sealed range that has none.
///
/// ```ignore
/// let filler = RangeMetaFiller::new(index, compact.backend(), NodeClient::embedded_id());
/// tokio::spawn(filler.run(compact.subscribe(), shutdown));
/// ```
pub struct RangeMetaFiller {
    index: Arc<Index>,
    backend: Arc<dyn StateBackend>,
    verified_by: NodeId,
    /// The index reads on blocking threads. Each holds a clone of `index`.
    reads: TaskTracker,
}

impl std::fmt::Debug for RangeMetaFiller {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeMetaFiller")
            .field("verified_by", &self.verified_by)
            .finish_non_exhaustive()
    }
}

impl RangeMetaFiller {
    /// A filler that asks the node behind `backend`. Each row names `verified_by` as the node
    /// that gave its answers.
    pub fn new(index: Arc<Index>, backend: Arc<dyn StateBackend>, verified_by: NodeId) -> Self {
        Self { index, backend, verified_by, reads: TaskTracker::new() }
    }

    /// Fills the missing rows once. Then fills them again each time a new snapshot shows a new
    /// index generation with missing `range_meta` rows (for example, a newly sealed range or a
    /// deep reorg that replaced sealed ranges). Stops when the caller drops the snapshot sender,
    /// or when `stop` completes.
    ///
    /// A stop cancels the pass, but not an index read that runs on a blocking thread. `run`
    /// waits for that read. Thus when `run` returns, no task of the filler holds the index, and
    /// the caller can close it.
    ///
    /// A failed pass logs a warning. The next snapshot starts the pass again. The future is
    /// `Send + 'static`. The caller spawns it.
    pub async fn run(
        self,
        snapshots: watch::Receiver<ServingSnapshot>,
        stop: impl Future<Output = ()>,
    ) {
        tokio::select! {
            biased;
            () = stop => {}
            () = self.fill_on_each_snapshot(snapshots) => {}
        }
        self.reads.close();
        self.reads.wait().await;
    }

    /// The loop of [`Self::run`]. Returns when the caller drops the snapshot sender.
    async fn fill_on_each_snapshot(&self, mut snapshots: watch::Receiver<ServingSnapshot>) {
        // `None` until a pass completes. Then the index generation that the pass covered.
        let mut covered = None;
        loop {
            match self.pass(covered).await {
                Ok(generation) => covered = Some(generation),
                Err(error) => {
                    warn!(%error, "range metadata fill failed; the next snapshot starts it again")
                }
            }
            if snapshots.changed().await.is_err() {
                return;
            }
        }
    }

    /// Fills any missing rows when `covered` is not the index's current generation and the sealed
    /// ranges do not have a contiguous `range_meta` prefix. Returns the generation that the pass
    /// checked or filled. A pass that has work (or the first pass) is a `replicator.fill_pass`
    /// root span.
    async fn pass(&self, covered: Option<u64>) -> Result<u64, FillError> {
        let (generation, sealed_through, slots) =
            match self.blocking(move |index| PassPlan::read(index, covered)).await? {
                PassPlan::Covered(generation) => return Ok(generation),
                PassPlan::Fill { generation, sealed_through, slots } => {
                    (generation, sealed_through, slots)
                }
            };
        let span = tracing::info_span!(
            parent: None,
            "replicator.fill_pass",
            sealed_through,
            pending = Empty,
            filled = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let filled =
            self.fill_missing(sealed_through, slots, covered.is_none()).instrument(span.clone());
        filled.await.inspect_err(|error| {
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", tracing::field::display(error));
        })?;
        Ok(generation)
    }

    /// Fills the missing rows in `slots`. The first pass logs its start.
    async fn fill_missing(
        &self,
        sealed_through: Option<u32>,
        slots: Vec<Slot>,
        first: bool,
    ) -> Result<(), FillError> {
        let mut pending = slots.iter().filter(|slot| slot.row.is_none()).count() as u64;
        Span::current().record("pending", pending);
        if first {
            info!(pending, ?sealed_through, "range metadata filler started");
        }

        let mut epoch = Epoch::default();
        let mut previous_end_hash = None;
        let mut previous_sizes = TreeSizes::default();
        let mut filled = 0;
        for slot in slots {
            if let Some(row) = slot.row
                && row.epoch_end == epoch.closes_at(row.end_tree_sizes)
                && row.has_all_roots(previous_sizes)
            {
                epoch.advance(row.epoch_end, row.end_tree_sizes);
                previous_end_hash = Some(row.end_hash);
                previous_sizes = row.end_tree_sizes;
                continue;
            }
            let meta = self.fill(slot.start, epoch, previous_end_hash).await?;
            epoch.advance(meta.entry.epoch_end, meta.entry.end_tree_sizes);
            previous_end_hash = Some(meta.entry.end_hash);
            previous_sizes = meta.entry.end_tree_sizes;
            pending = pending.saturating_sub(1);
            filled += 1;
            Span::current().record("filled", filled);
            if filled % LOG_EVERY == 0 {
                info!(filled, pending, end_height = meta.entry.end_height, "filled range metadata");
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// Builds and writes the row of the range at `start`. `epoch` is the epoch state before it,
    /// and `previous_end_hash` is the end hash of the preceding range (or `None` for range 0).
    #[tracing::instrument(
        name = "replicator.fill_range",
        level = "debug",
        skip_all,
        fields(start_height = start)
    )]
    async fn fill(
        &self,
        start: u32,
        epoch: Epoch,
        previous_end_hash: Option<block::Hash>,
    ) -> Result<RangeMeta, FillError> {
        let read =
            self.blocking(move |index| RangeRead::read(index, start, previous_end_hash)).await?;
        let end = &read.last;
        let trees = self.backend.tree_state(end.hash).await?;
        let subtree_roots = self.subtree_roots(&read).await?;
        let entry = ManifestEntry {
            range_version: RANGE_FORMAT_VERSION,
            start_height: start,
            end_height: end.height,
            end_hash: end.hash,
            end_tree_sizes: end.end_tree_sizes,
            frontiers: Frontiers::from(&trees),
            subtree_roots: subtree_roots.clone(),
            blob_digest: read.blob_digest,
            blob_len: read.blob_len,
            epoch_end: epoch.closes_at(end.end_tree_sizes),
        };
        let meta = RangeMeta {
            entry,
            state: VerifyState::Verified,
            verified_by: Some(self.verified_by.clone()),
            verified_at: Some(
                SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
            ),
            attested: Some(Attested {
                end_hash: end.hash,
                roots: PoolRoots::from(&trees),
                subtree_roots,
            }),
            sampled_heights: Vec::new(),
        };
        // A deep reorg can replace the range after the read. The write refuses a row for the old
        // blocks.
        self.blocking(move |index| match index.put_range_meta(start, &meta) {
            Ok(()) => Ok(meta),
            Err(IndexError::RangeEndHash { .. }) => Err(FillError::Replaced { start }),
            Err(error) => Err(error.into()),
        })
        .await
    }

    /// The roots of the subtrees that end inside the range, Sapling first, then Orchard, then
    /// Ironwood.
    async fn subtree_roots(&self, read: &RangeRead) -> Result<Vec<SubtreeRoot>, FillError> {
        let heights = block::Height(read.start)..=block::Height(read.last.height);
        let (before, after) = (read.start_tree_sizes, read.last.end_tree_sizes);
        let mut roots = Vec::new();
        if let Some(span) = SubtreeSpan::between(before.sapling, after.sapling) {
            let subtrees = self.backend.sapling_subtrees(span.first, Some(span.count)).await?;
            roots.extend(span.roots(subtrees, &heights, SubtreeNode::Sapling)?);
        }
        if let Some(span) = SubtreeSpan::between(before.orchard, after.orchard) {
            let subtrees = self.backend.orchard_subtrees(span.first, Some(span.count)).await?;
            roots.extend(span.roots(subtrees, &heights, SubtreeNode::Orchard)?);
        }
        if let Some(span) = SubtreeSpan::between(before.ironwood, after.ironwood) {
            let subtrees = self.backend.ironwood_subtrees(span.first, Some(span.count)).await?;
            roots.extend(span.roots(subtrees, &heights, SubtreeNode::Ironwood)?);
        }
        Ok(roots)
    }

    /// Runs an index read on a blocking thread. A cancel of the await does not stop the read.
    /// Thus [`Self::run`] waits for it before it returns.
    async fn blocking<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Index) -> Result<T, FillError> + Send + 'static,
    ) -> Result<T, FillError> {
        let (index, span) = (Arc::clone(&self.index), tracing::Span::current());
        self.reads.spawn_blocking(move || span.in_scope(|| read(&index))).await?
    }
}

/// What one index snapshot says the next pass needs to do.
enum PassPlan {
    /// Every sealed range at `generation` already has a `range_meta` row.
    Covered(u64),
    /// The pass should log startup or fill the missing rows scanned at `generation`.
    Fill { generation: u64, sealed_through: Option<u32>, slots: Vec<Slot> },
}

impl PassPlan {
    /// Inspects the latest index snapshot against the previously `covered` generation.
    ///
    /// A write that changes `sealed_ranges` or deletes `range_meta` always advances the index
    /// generation. When the generation is unchanged, the prior coverage still holds. When the
    /// generation advanced, checking `range_meta_filled_through` against `sealed_through` catches
    /// both newly sealed ranges and same-height deep reorgs without decoding rows on ordinary
    /// mutable-block appends.
    fn read(index: &Index, covered: Option<u64>) -> Result<Self, FillError> {
        let snapshot = index.latest()?;
        let state = snapshot.state();
        let generation = state.generation();
        if covered == Some(generation) {
            return Ok(Self::Covered(generation));
        }
        let sealed_through = state.sealed_through();
        if covered.is_some() && snapshot.range_meta_filled_through()? == sealed_through {
            return Ok(Self::Covered(generation));
        }
        let slots = Slot::scan(&snapshot, sealed_through)?;
        Ok(Self::Fill { generation, sealed_through, slots })
    }
}

/// A sealed range as a scan finds it.
#[derive(Clone, Copy, Debug)]
struct Slot {
    /// The first height of the range.
    start: u32,
    /// Summary of the range's existing row, or `None` when it has no row.
    row: Option<SlotRow>,
}

impl Slot {
    /// Each sealed range through `sealed_through`, in ascending order.
    fn scan(
        index_snapshot: &IndexSnapshot<'_>,
        sealed_through: Option<u32>,
    ) -> Result<Vec<Self>, FillError> {
        let Some(sealed_through) = sealed_through else {
            return Ok(Vec::new());
        };
        (0..=sealed_through)
            .step_by(RANGE_SIZE as usize)
            .map(|start| {
                let row = index_snapshot.range_meta(start)?.as_ref().map(SlotRow::from);
                Ok(Self { start, row })
            })
            .collect()
    }
}

/// The fields of an existing `range_meta` row that a fill pass needs.
#[derive(Clone, Copy, Debug)]
struct SlotRow {
    epoch_end: bool,
    end_tree_sizes: TreeSizes,
    end_hash: block::Hash,
    roots: [usize; 3],
}

impl From<&RangeMeta> for SlotRow {
    fn from(meta: &RangeMeta) -> Self {
        Self {
            epoch_end: meta.entry.epoch_end,
            end_tree_sizes: meta.entry.end_tree_sizes,
            end_hash: meta.entry.end_hash,
            roots: Pool::ALL.map(|pool| {
                meta.entry.subtree_roots.iter().filter(|root| root.root.pool() == pool).count()
            }),
        }
    }
}

impl SlotRow {
    // Older rows can lack roots when the node returned a short response.
    fn has_all_roots(&self, before: TreeSizes) -> bool {
        let after = self.end_tree_sizes;
        self.roots
            == [
                (before.sapling, after.sapling),
                (before.orchard, after.orchard),
                (before.ironwood, after.ironwood),
            ]
            .map(|(start, end)| {
                SubtreeSpan::between(start, end).map_or(0, |span| usize::from(span.count.0))
            })
    }
}

/// What the index gives for the row of one range. The last record, predecessor check, and digest
/// come from the same snapshot.
struct RangeRead {
    start: u32,
    /// The tree sizes before the first block of the range.
    start_tree_sizes: TreeSizes,
    last: CompactBlockRecord,
    blob_digest: BlobDigest,
    blob_len: u64,
}

impl RangeRead {
    fn read(
        index: &Index,
        start: u32,
        previous_end_hash: Option<block::Hash>,
    ) -> Result<Self, FillError> {
        let snapshot = index.latest()?;
        let blob = snapshot.sealed_range(start)?.ok_or(FillError::Replaced { start })?;
        let last = decode_range_record(&blob, RANGE_SIZE as usize - 1)?;
        let start_tree_sizes = match start.checked_sub(1) {
            Some(previous_height) => {
                // If a deep reorg replaced any range below `start` after `Slot::scan`, its
                // metadata was deleted (or the predecessor block hash changed). Abort this pass
                // so the next pass rescans from the first missing range with fresh epoch state.
                if snapshot.range_meta_filled_through()? < Some(previous_height) {
                    return Err(FillError::Replaced { start });
                }
                let previous: CompactBlockRecord = snapshot.block(previous_height)?;
                if previous_end_hash != Some(previous.hash) {
                    return Err(FillError::Replaced { start });
                }
                previous.end_tree_sizes
            }
            None => TreeSizes::default(),
        };
        Ok(Self {
            start,
            start_tree_sizes,
            last,
            blob_digest: BlobDigest::hash(&blob),
            blob_len: blob.len() as u64,
        })
    }
}

// A failed repair must leave the old row available to the filler but invisible to readers.
// Read each row and its predecessor from the same snapshot, including before the first pass.
pub(crate) fn published_row(
    snapshot: &IndexSnapshot<'_>,
    start: u32,
) -> Result<Option<RangeMeta>, IndexError> {
    let before = match start.checked_sub(RANGE_SIZE) {
        Some(height) => {
            let Some(previous) = snapshot.range_meta(height)? else { return Ok(None) };
            previous.entry.end_tree_sizes
        }
        None => TreeSizes::default(),
    };
    Ok(snapshot.range_meta(start)?.filter(|row| publishable(row, before)))
}

fn publishable(row: &RangeMeta, before: TreeSizes) -> bool {
    row.state != VerifyState::Rejected && SlotRow::from(row).has_all_roots(before)
}

/// Visits the contiguous complete prefix without retaining entries the caller skips.
pub(crate) fn published_prefix(
    snapshot: &IndexSnapshot<'_>,
    mut visit: impl FnMut(ManifestEntry),
) -> Result<Option<u32>, IndexError> {
    let mut before = TreeSizes::default();
    let mut through = None;
    if let Some(sealed) = snapshot.state().sealed_through() {
        for start in (0..=sealed).step_by(RANGE_SIZE as usize) {
            let Some(row) = snapshot.range_meta(start)? else { break };
            if !publishable(&row, before) {
                break;
            }
            before = row.entry.end_tree_sizes;
            through = Some(row.entry.end_height);
            visit(row.entry);
        }
    }
    Ok(through)
}

/// The subtrees of one pool that complete between two tree sizes.
#[derive(Clone, Copy, Debug)]
struct SubtreeSpan {
    first: NoteCommitmentSubtreeIndex,
    count: NoteCommitmentSubtreeIndex,
}

impl SubtreeSpan {
    /// The subtrees that complete when the tree grows from `before` to `after` commitments.
    /// `None` when no subtree completes.
    fn between(before: u32, after: u32) -> Option<Self> {
        // A tree holds at most 2^32 commitments. Thus a subtree index fits in 16 bits.
        let index = |size: u32| (size >> TRACKED_SUBTREE_HEIGHT) as u16;
        let (first, end) = (index(before), index(after));
        (end > first).then(|| Self {
            first: NoteCommitmentSubtreeIndex(first),
            count: NoteCommitmentSubtreeIndex(end - first),
        })
    }

    /// Reject a short or unrelated response so the next pass retries this range.
    fn roots<N>(
        self,
        subtrees: Subtrees<N>,
        heights: &RangeInclusive<block::Height>,
        node: fn(N) -> SubtreeNode,
    ) -> Result<impl Iterator<Item = SubtreeRoot>, FillError> {
        let expected = self.first.0..self.first.0 + self.count.0;
        if !subtrees.keys().map(|index| index.0).eq(expected)
            || subtrees.values().any(|subtree| !heights.contains(&subtree.end_height))
        {
            return Err(FillError::Subtrees { start: heights.start().0 });
        }
        Ok(subtrees
            .into_iter()
            .map(move |(index, subtree)| SubtreeRoot { index, root: node(subtree.root) }))
    }
}

/// The ranges and commitments of the open epoch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Epoch {
    /// The ranges in the epoch so far.
    ranges: usize,
    /// The commitments of all pools before the first range of the epoch.
    start_commitments: u64,
}

impl Epoch {
    /// Returns `true` if the next range closes the epoch. `end_tree_sizes` are the tree sizes at
    /// the end of that range.
    const fn closes_at(self, end_tree_sizes: TreeSizes) -> bool {
        ManifestEpoch::rule_closes(
            self.ranges + 1,
            end_tree_sizes.total().saturating_sub(self.start_commitments),
        )
    }

    /// Adds the next range, with the `epoch_end` and `end_tree_sizes` of its row.
    const fn advance(&mut self, epoch_end: bool, end_tree_sizes: TreeSizes) {
        *self = if epoch_end {
            Self { ranges: 0, start_commitments: end_tree_sizes.total() }
        } else {
            Self { ranges: self.ranges + 1, ..*self }
        };
    }
}

#[cfg(test)]
mod tests;
