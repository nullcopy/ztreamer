//! Pre-framed uncompressed range cursor for `GetBlockRange` and `GetBlockRangeNullifiers`.

use std::sync::Arc;

use tonic::Status;
use zakura_chain::block;
use ztreamer_chain::codec::{EncodedBlockRecord, StoredBlock as _};
use ztreamer_index::index::{Index, IndexError};
use ztreamer_protocol::{EncodedBlockBatcher, EncodedBlockFrame, EncodedBlockFrameStream};
use ztreamer_sync::head::ServingSnapshot;

use super::{AdmittedRange, chains_onto, next_chunk_end};
use crate::{
    compact::{reorganized, work_limit::WorkPermit},
    project::PoolSelection,
};

/// Chunked cursor that reads durable and volatile compact blocks, projects them into reusable
/// scratch buffers, and batches them directly into uncompressed gRPC [`EncodedBlockFrame`] chunks.
pub(crate) struct RangeFrameCursor {
    index: Arc<Index>,
    snapshot: ServingSnapshot,
    // Held for the lifetime of the stream (including under transport backpressure) so active
    // range streams stay bounded by `WorkClass::Ranges`.
    _permit: WorkPermit,
    end: u32,
    ascending: bool,
    durable_tip: Option<u32>,
    pools: PoolSelection,
    nullifiers: bool,
    cursor: Option<u32>,
    last: Option<(block::Hash, block::Hash)>,
    batcher: EncodedBlockBatcher,
    pending_error: Option<Status>,
    done: bool,
    scratch: Vec<u8>,
    tx_scratch: Vec<u8>,
    action_scratch: Vec<u8>,
}

impl RangeFrameCursor {
    /// Opens an [`EncodedBlockFrameStream`] backed by a new cursor over `start..=end` (or
    /// descending when `start > end`).
    pub(crate) fn into_stream(
        index: Arc<Index>,
        admitted: AdmittedRange,
        start: u32,
        end: u32,
        pools: PoolSelection,
        nullifiers: bool,
    ) -> EncodedBlockFrameStream {
        let durable_tip = admitted.snapshot.durable_tip.map(|tip| tip.height);
        let cursor = Self {
            index,
            snapshot: admitted.snapshot,
            _permit: admitted.permit,
            end,
            ascending: start <= end,
            durable_tip,
            pools,
            nullifiers,
            cursor: Some(start),
            last: None,
            batcher: EncodedBlockBatcher::new(),
            pending_error: None,
            done: false,
            scratch: Vec::new(),
            tx_scratch: Vec::new(),
            action_scratch: Vec::new(),
        };
        Box::pin(tokio_stream::iter(cursor))
    }

    fn push_raw_payload(&mut self, payload: &[u8]) -> Result<(), Status> {
        if !self.nullifiers && self.pools.is_all() {
            return self.batcher.push_payload(payload);
        }
        self.pools.project_raw_block_into(
            payload,
            self.nullifiers,
            &mut self.scratch,
            &mut self.tx_scratch,
            &mut self.action_scratch,
        )?;
        self.batcher.push_payload(&self.scratch)
    }

    fn push_durable_chunk(&mut self, height: u32, chunk_end: u32) -> Option<Status> {
        let mut chunk_error = None;
        let mut checked_first = false;
        let index = Arc::clone(&self.index);
        let result = index.latest().and_then(|index_snapshot| {
            index_snapshot.read_raw_blocks(height, chunk_end, |raw| {
                if !checked_first {
                    checked_first = true;
                    if !chains_onto(self.last, raw.hash, raw.previous_hash, self.ascending) {
                        chunk_error = Some(reorganized(raw.height));
                        return false;
                    }
                }
                self.last = Some((raw.hash, raw.previous_hash));
                if let Err(status) = self.push_raw_payload(raw.payload) {
                    chunk_error = Some(status);
                    return false;
                }
                true
            })
        });
        if let Err(error) = result {
            return Some(match error {
                IndexError::Coverage { height } => reorganized(height),
                other => Status::from(other),
            });
        }
        chunk_error
    }

    fn push_volatile_chunk(&mut self, height: u32, chunk_end: u32) -> Option<Status> {
        let mut checked_first = false;
        for offset in 0..=height.abs_diff(chunk_end) {
            let h = if self.ascending { height + offset } else { height - offset };
            let Some(record) = self.snapshot.volatile(h) else {
                return Some(Status::from(IndexError::Coverage { height: h }));
            };
            if !checked_first {
                checked_first = true;
                if !chains_onto(self.last, record.hash, record.previous_hash, self.ascending) {
                    return Some(reorganized(record.height));
                }
            }
            self.last = Some((record.hash, record.previous_hash));
            // Reuse `EncodedBlockRecord::from_record` so volatile projection matches
            // `CompactService::encoded_range` byte-for-byte by construction.
            let encoded = EncodedBlockRecord::from_record(record);
            if let Err(status) = self.push_raw_payload(&encoded.block.to_bytes()) {
                return Some(status);
            }
        }
        None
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
            let Some(height) = self.cursor else {
                self.batcher.flush();
                self.done = true;
                return self.batcher.pop_frame().map(Ok);
            };
            let (chunk_end, durable) =
                next_chunk_end(height, self.end, self.ascending, self.durable_tip);
            let chunk_error = if durable {
                self.push_durable_chunk(height, chunk_end)
            } else {
                self.push_volatile_chunk(height, chunk_end)
            };
            if let Some(status) = chunk_error {
                self.cursor = None;
                self.batcher.flush();
                self.pending_error = Some(status);
            } else {
                self.cursor = (chunk_end != self.end)
                    .then(|| if self.ascending { chunk_end + 1 } else { chunk_end - 1 });
            }
        }
    }
}
