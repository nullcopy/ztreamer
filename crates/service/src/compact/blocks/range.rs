//! Chunk cursor, continuity checks, and slab capacity sizing for block-range streams.

use tonic::Status;
use zakura_chain::block;
use ztreamer_index::index::IndexError;
use ztreamer_protocol::proto;

use super::super::reorganized;

/// Maximum initial slab capacity pre-reserved for one projected range chunk.
pub(crate) const MAX_SLAB_HINT_BYTES: usize = 512 * 1024;
/// Initial per-block byte estimate used for the first chunk of a projected range stream.
pub(crate) const INITIAL_SLAB_BYTES_PER_BLOCK: usize = 256;
/// Minimum per-block byte estimate retained between chunks of a projected range stream.
pub(crate) const MIN_SLAB_BYTES_PER_BLOCK: usize = 128;

/// Tracks the remaining height range, chunk boundaries, and cross-chunk chain continuity for a
/// streaming block-range response.
pub(crate) struct RangeCursor {
    next_height: Option<u32>,
    end: u32,
    ascending: bool,
    durable_tip: Option<u32>,
    // (hash, previous_hash) of the last block sent or loaded; every subsequent chunk must link
    // onto it.
    last: Option<(block::Hash, block::Hash)>,
}

impl RangeCursor {
    /// Creates a cursor covering `start..=end` (or descending `end..=start`), splitting durable
    /// and volatile chunks at `durable_tip`.
    pub(crate) const fn new(start: u32, end: u32, durable_tip: Option<u32>) -> Self {
        Self { next_height: Some(start), end, ascending: start <= end, durable_tip, last: None }
    }

    /// Returns `true` when the cursor walks in ascending height order.
    pub(crate) const fn ascending(&self) -> bool {
        self.ascending
    }

    /// Returns `(start_height, end_height, durable)` for the next chunk, or `None` once the range
    /// has finished or stopped on an error.
    pub(crate) fn next_chunk(&self) -> Option<(u32, u32, bool)> {
        let height = self.next_height?;
        let (chunk_end, durable) =
            range_chunk_end(height, self.end, self.ascending, self.durable_tip);
        Some((height, chunk_end, durable))
    }

    /// Latches the cursor closed after a chunk read failure and converts `error` into a gRPC
    /// status.
    pub(crate) fn map_read_error(&mut self, error: IndexError, durable: bool) -> Status {
        self.stop();
        match error {
            // Validation saw this height; if the index no longer has it, the chain shrank.
            IndexError::Coverage { height } if durable => reorganized(height),
            other => Status::from(other),
        }
    }

    /// Verifies that the first block of a newly read chunk links onto the last block of the
    /// preceding chunk. On mismatch, latches the cursor closed and returns `UNAVAILABLE`.
    pub(crate) fn check_continuity(
        &mut self,
        first_height: u32,
        first_hash: block::Hash,
        first_previous: block::Hash,
    ) -> Result<(), Status> {
        let Some((last_hash, last_previous)) = self.last else {
            return Ok(());
        };
        let continuous =
            if self.ascending { first_previous == last_hash } else { last_previous == first_hash };
        if !continuous {
            self.stop();
            return Err(reorganized(first_height));
        }
        Ok(())
    }

    /// Records the last emitted or loaded block so the next chunk checks continuity against it.
    pub(crate) const fn record_last(&mut self, hash: block::Hash, previous_hash: block::Hash) {
        self.last = Some((hash, previous_hash));
    }

    /// Advances the cursor past `chunk_end`, or stops it when `chunk_end` reaches the range end.
    pub(crate) fn advance(&mut self, chunk_end: u32) {
        self.next_height = (chunk_end != self.end)
            .then(|| if self.ascending { chunk_end + 1 } else { chunk_end - 1 });
    }

    /// Latches the cursor closed so subsequent polls return `None`.
    pub(crate) const fn stop(&mut self) {
        self.next_height = None;
    }
}

/// Estimates the initial slab capacity for a chunk of `block_count` blocks from the immediately
/// preceding chunk's per-block byte average, capped at [`MAX_SLAB_HINT_BYTES`].
pub(crate) fn slab_capacity_hint(block_count: usize, prev_bytes_per_block: usize) -> usize {
    block_count.saturating_mul(prev_bytes_per_block).min(MAX_SLAB_HINT_BYTES)
}

/// Computes the next per-block byte estimate from the immediately preceding chunk's projected
/// output, floored at [`MIN_SLAB_BYTES_PER_BLOCK`].
pub(crate) fn next_slab_bytes_per_block(slab_len: usize, block_count: usize) -> usize {
    (slab_len / block_count.max(1)).max(MIN_SLAB_BYTES_PER_BLOCK)
}

/// Computes the inclusive end height and durability flag for the next chunk of at most 64 blocks,
/// stopping at the boundary between the durable index and the volatile head.
pub(crate) fn range_chunk_end(
    height: u32,
    end: u32,
    ascending: bool,
    durable_tip: Option<u32>,
) -> (u32, bool) {
    let mut chunk_end = if ascending {
        height.saturating_add(63).min(end)
    } else {
        height.saturating_sub(63).max(end)
    };
    let durable = durable_tip.is_some_and(|tip| height <= tip);
    if let Some(tip) = durable_tip {
        if ascending && durable {
            chunk_end = chunk_end.min(tip);
        } else if !ascending && !durable {
            chunk_end = chunk_end.max(tip.saturating_add(1));
        }
    }
    (chunk_end, durable)
}

/// Parses and validates the start and end heights of a `BlockRange` request.
pub(crate) fn range_heights(request: &proto::BlockRange) -> Result<(u32, u32), Status> {
    let endpoint = |name, endpoint: &Option<proto::BlockId>| {
        let endpoint = endpoint
            .as_ref()
            .ok_or_else(|| Status::invalid_argument(format!("range.{name} is required")))?;
        if !endpoint.hash.is_empty() {
            return Err(Status::invalid_argument("range endpoints must be heights"));
        }
        u32::try_from(endpoint.height)
            .map_err(|_| Status::invalid_argument("range height exceeds u32"))
    };
    Ok((endpoint("start", &request.start)?, endpoint("end", &request.end)?))
}
