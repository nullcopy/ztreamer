//! Pre-framed uncompressed range cursor for `GetBlockRange` and `GetBlockRangeNullifiers`.

use std::sync::Arc;

use tonic::Status;
use ztreamer_chain::codec::{EncodedBlockRecord, StoredBlock as _};
use ztreamer_index::index::{Index, IndexError};
use ztreamer_protocol::{EncodedBlockBatcher, EncodedBlockFrame, EncodedBlockFrameStream};
use ztreamer_sync::head::ServingSnapshot;

use super::{AdmittedRange, range::RangeCursor};
use crate::{
    compact::work_limit::WorkPermit,
    project::{PoolSelection, WireProjector},
};

/// Chunked cursor that reads durable and volatile compact blocks, projects them into reusable
/// scratch buffers, and batches them directly into uncompressed gRPC [`EncodedBlockFrame`] chunks.
pub(crate) struct RangeFrameCursor {
    index: Arc<Index>,
    snapshot: ServingSnapshot,
    // Held for the lifetime of the stream (including under transport backpressure) so active
    // range streams stay bounded by `WorkClass::Ranges`.
    _permit: WorkPermit,
    cursor: RangeCursor,
    pools: PoolSelection,
    nullifiers: bool,
    projector: WireProjector,
    batcher: EncodedBlockBatcher,
    pending_error: Option<Status>,
    done: bool,
    scratch: Vec<u8>,
}

impl RangeFrameCursor {
    /// Opens an [`EncodedBlockFrameStream`] backed by a new cursor over the admitted range.
    pub(crate) fn into_stream(
        index: Arc<Index>,
        admitted: AdmittedRange,
        pools: PoolSelection,
        nullifiers: bool,
    ) -> EncodedBlockFrameStream {
        let durable_tip = admitted.snapshot.durable_tip.map(|tip| tip.height);
        let cursor = Self {
            index,
            snapshot: admitted.snapshot,
            _permit: admitted.permit,
            cursor: RangeCursor::new(admitted.start, admitted.end, durable_tip),
            pools,
            nullifiers,
            projector: WireProjector::new(pools, nullifiers),
            batcher: EncodedBlockBatcher::new(),
            pending_error: None,
            done: false,
            scratch: Vec::new(),
        };
        Box::pin(tokio_stream::iter(cursor))
    }

    fn push_raw_payload(&mut self, payload: &[u8]) -> Result<(), Status> {
        if !self.nullifiers && self.pools.is_all() {
            return self.batcher.push_payload(payload);
        }
        self.scratch.clear();
        let passthrough = self
            .projector
            .project_fields(payload, &mut self.scratch)
            .map_err(|error| Status::from(IndexError::from(error)))?;
        if passthrough {
            self.batcher.push_payload(payload)
        } else {
            self.batcher.push_payload(&self.scratch)
        }
    }

    fn push_durable_chunk(&mut self, height: u32, chunk_end: u32) -> (Option<u32>, Option<Status>) {
        let mut last_height = None;
        let mut chunk_error = None;
        let mut checked_first = false;
        let index = Arc::clone(&self.index);
        let result = index.latest().and_then(|index_snapshot| {
            index_snapshot.read_encoded_blocks(height, chunk_end, |raw| {
                if !checked_first {
                    checked_first = true;
                    if let Err(status) = self.cursor.check_continuity(
                        raw.header.height,
                        raw.header.hash,
                        raw.header.previous_hash,
                    ) {
                        chunk_error = Some(status);
                        return Ok(false);
                    }
                }
                self.cursor.record_last(raw.header.hash, raw.header.previous_hash);
                if let Err(status) = self.push_raw_payload(raw.payload) {
                    chunk_error = Some(status);
                    return Ok(false);
                }
                last_height = Some(raw.header.height);
                // Yield as soon as a frame is ready so transport backpressure, cancellation, and
                // `max_encoding_message_size` bound buffered bytes instead of queueing 64 dense
                // blocks upfront.
                Ok(!self.batcher.has_ready_frame())
            })
        });
        if let Err(error) = result {
            return (last_height, Some(self.cursor.map_read_error(error, true)));
        }
        (last_height, chunk_error)
    }

    fn push_volatile_chunk(
        &mut self,
        height: u32,
        chunk_end: u32,
    ) -> (Option<u32>, Option<Status>) {
        let mut last_height = None;
        let mut checked_first = false;
        let ascending = self.cursor.ascending();
        for offset in 0..=height.abs_diff(chunk_end) {
            let h = if ascending { height + offset } else { height - offset };
            let Some(record) = self.snapshot.volatile(h) else {
                return (
                    last_height,
                    Some(self.cursor.map_read_error(IndexError::Coverage { height: h }, false)),
                );
            };
            if !checked_first {
                checked_first = true;
                if let Err(status) =
                    self.cursor.check_continuity(record.height, record.hash, record.previous_hash)
                {
                    return (last_height, Some(status));
                }
            }
            self.cursor.record_last(record.hash, record.previous_hash);
            // Reuse `EncodedBlockRecord::from_record` so volatile projection matches
            // `CompactService::encoded_range` byte-for-byte by construction.
            let encoded = EncodedBlockRecord::from_record(record);
            if let Err(status) = self.push_raw_payload(&encoded.block.to_bytes()) {
                return (last_height, Some(status));
            }
            last_height = Some(h);
            if self.batcher.has_ready_frame() {
                break;
            }
        }
        (last_height, None)
    }
}

impl Iterator for RangeFrameCursor {
    type Item = Result<EncodedBlockFrame, Status>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(frame) = self.batcher.pop_frame() {
                return Some(Ok(frame));
            }
            if let Some(status) = self.pending_error.take() {
                self.done = true;
                return Some(Err(status));
            }
            if self.done {
                return None;
            }
            let Some((height, chunk_end, durable)) = self.cursor.next_chunk() else {
                self.batcher.flush();
                self.done = true;
                return self.batcher.pop_frame().map(Ok);
            };
            let (last_height, chunk_error) = if durable {
                self.push_durable_chunk(height, chunk_end)
            } else {
                self.push_volatile_chunk(height, chunk_end)
            };
            if let Some(status) = chunk_error {
                self.cursor.stop();
                self.batcher.flush();
                self.pending_error = Some(status);
            } else {
                self.cursor.advance(last_height.unwrap_or(chunk_end));
            }
        }
    }
}
