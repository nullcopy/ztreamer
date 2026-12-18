//! Block and block-range requests, served from the volatile head and the compact index. A
//! block request by height above the visible tip is served from the node.

mod frames;
mod node;

use std::sync::Arc;

use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use zakura_chain::block;
use ztreamer_backend::{BlockHandle, StateBackend};
use ztreamer_chain::codec::{EncodedBlockRecord, ProtobufBlockRecord, StoredBlock};
use ztreamer_index::index::IndexError;
use ztreamer_protocol::{EncodedCompactBlock, EncodedRangeFrames, proto};
use ztreamer_sync::head::ServingSnapshot;

use self::{frames::RangeFrameCursor, node::node_block};
use super::{
    BlockKey, CompactService, RpcStream, ensure_ready, reorganized,
    work_limit::{WorkClass, WorkPermit},
};
use crate::project::{PoolSelection, TransparentOverlay, add_transparent_txs, project_block};

impl CompactService {
    /// Returns a decoded block, optionally projected to nullifiers.
    pub async fn block(
        &self,
        request: proto::BlockId,
        nullifiers: bool,
    ) -> Result<proto::CompactBlock, Status> {
        let key = BlockKey::try_from(request)?;
        self.block_by_key(key, nullifiers).await
    }

    /// Answers `GetBlock`, or `GetBlockNullifiers` when `nullifiers` is set.
    pub async fn encoded_block(
        &self,
        request: proto::BlockId,
        nullifiers: bool,
    ) -> Result<EncodedCompactBlock, Status> {
        let key = BlockKey::try_from(request)?;
        let pre_nu8_height =
            matches!(key, BlockKey::Height(height) if !self.pq_compact_active_at(height));
        if !nullifiers
            && self.pq_compact_support
            && self.nu8_activation_height().is_some()
            && !pre_nu8_height
        {
            return self.block_by_key(key, false).await.map(Into::into);
        }
        let permit = self.work_limit(WorkClass::UnaryBlock).admit().await?;
        let (record, _) = self.block_as::<EncodedBlockRecord>(key, &permit).await?;
        if !nullifiers {
            return Ok(record.block);
        }
        PoolSelection::ALL_SHIELDED.project_encoded_block(&record.block, true)
    }

    async fn block_by_key(
        &self,
        key: BlockKey,
        nullifiers: bool,
    ) -> Result<proto::CompactBlock, Status> {
        let permit = self.work_limit(WorkClass::UnaryBlock).admit().await?;
        let (record, full) = self.block_as::<ProtobufBlockRecord>(key, &permit).await?;
        let block = project_block(record.0, PoolSelection::ALL_SHIELDED, nullifiers);
        if !nullifiers && self.pq_compact_active_at(block.height as u32) {
            let full = match full {
                Some(full) => full,
                None => full_block_for(self.backend.as_ref(), &block).await?,
            };
            return overlay_transparent(block, full, TransparentOverlay::PQ_ONLY, permit).await;
        }
        Ok(block)
    }

    /// The block that `key` names, as `T`, plus the full block handle when it was fetched from the
    /// node above the visible tip.
    ///
    /// A height above the visible tip comes from the node, as lightwalletd serves a block that
    /// is not in its cache. A stale head source does not stop this: the block comes from the
    /// best chain of the node, not from the head that the service follows. Every other request,
    /// a hash included, comes from the volatile head or the index.
    async fn block_as<T: StoredBlock + Send + 'static>(
        &self,
        key: BlockKey,
        permit: &WorkPermit,
    ) -> Result<(T, Option<BlockHandle>), Status> {
        let snapshot = self.snapshot();
        ensure_ready(&snapshot)?;
        match key {
            BlockKey::Height(height)
                if snapshot.visible_tip.is_none_or(|tip| height > tip.height) =>
            {
                let (record, full) = node_block(self.backend.as_ref(), height, permit).await?;
                Ok((T::from_record(&record), Some(full)))
            }
            key => Ok((self.indexed_record_as(&snapshot, key, permit).await?, None)),
        }
    }

    /// Answers uncompressed `GetBlockRange` (`nullifiers = false`) or `GetBlockRangeNullifiers`
    /// (`nullifiers = true`) with pre-framed, pre-batched gRPC chunks, bypassing per-block `Bytes`
    /// allocations and tonic's `ProstEncoder`. Falls back to the standard path when transparent or
    /// PQ overlays require full blocks from the node.
    pub(crate) async fn encoded_range_frames(
        &self,
        request: Request<proto::BlockRange>,
        nullifiers: bool,
    ) -> Result<EncodedRangeFrames, Status> {
        let pools = PoolSelection::from_range_request(
            &request.get_ref().pool_types,
            nullifiers,
            self.pq_compact_support,
        )?;
        let (start, end) = range_heights(request.get_ref())?;
        if self.range_needs_full_blocks(pools, start, end) {
            return Ok(EncodedRangeFrames::Fallback(request));
        }
        let admitted = self.admit_range(start, end).await?;
        let stream = RangeFrameCursor::into_stream(
            Arc::clone(&self.index),
            admitted,
            start,
            end,
            pools,
            nullifiers,
        );
        Ok(EncodedRangeFrames::Frames(Response::new(stream)))
    }

    /// Answers `GetBlockRange`, or `GetBlockRangeNullifiers` when `nullifiers` is set.
    pub async fn encoded_range(
        &self,
        request: proto::BlockRange,
        nullifiers: bool,
    ) -> Result<RpcStream<EncodedCompactBlock>, Status> {
        let pools = PoolSelection::from_range_request(
            &request.pool_types,
            nullifiers,
            self.pq_compact_support,
        )?;
        let (start, end) = range_heights(&request)?;
        if self.range_needs_full_blocks(pools, start, end) {
            return Ok(Box::pin(
                self.range(request, nullifiers).await?.map(|block| block.map(Into::into)),
            ));
        }
        if !nullifiers && pools.is_all() {
            return self
                .range_as(request, |record: EncodedBlockRecord| Ok(record.block))
                .await
                .map(|(stream, _)| stream);
        }
        self.range_as(request, move |record: EncodedBlockRecord| {
            pools.project_encoded_block(&record.block, nullifiers)
        })
        .await
        .map(|(stream, _)| stream)
    }

    /// Streams decoded blocks with the requested pool/nullifier projection.
    pub async fn range(
        &self,
        request: proto::BlockRange,
        nullifiers: bool,
    ) -> Result<RpcStream<proto::CompactBlock>, Status> {
        let pools = PoolSelection::from_range_request(
            &request.pool_types,
            nullifiers,
            self.pq_compact_support,
        )?;
        let (start, end) = range_heights(&request)?;
        let (blocks, permit) = self
            .range_as(request, move |record: ProtobufBlockRecord| {
                Ok(project_block(record.0, pools, nullifiers))
            })
            .await?;
        if !self.range_needs_full_blocks(pools, start, end) {
            return Ok(blocks);
        }
        let backend = Arc::clone(&self.backend);
        let nu8 = self.nu8_activation_height();
        let mut failed = false;
        // Transparent and PQ compact data is deliberately fetched on demand, outside the compact
        // index. Obviously this is extremely slow. Transparent scanning is not a recommended use
        // case.
        Ok(Box::pin(
            blocks
                .then(move |block| {
                    let backend = Arc::clone(&backend);
                    let permit = permit.clone();
                    async move {
                        let block = block?;
                        let overlay = pools.transparent_overlay(
                            nu8.is_some_and(|height| (block.height as u32) >= height),
                        );
                        if overlay.is_empty() {
                            return Ok(block);
                        }
                        let full = full_block_for(backend.as_ref(), &block).await?;
                        overlay_transparent(block, full, overlay, permit).await
                    }
                })
                // A failed fetch does not stop the next fetch. Stop the stream at its first
                // error, as the index stream does.
                .map_while(move |block| {
                    if failed {
                        return None;
                    }
                    failed = block.is_err();
                    Some(block)
                }),
        ))
    }

    fn pq_compact_active_at(&self, height: u32) -> bool {
        self.pq_compact_support && self.nu8_activation_height().is_some_and(|nu8| height >= nu8)
    }

    fn range_needs_full_blocks(&self, pools: PoolSelection, start: u32, end: u32) -> bool {
        pools.transparent
            || (pools.pq_transparent
                && self.nu8_activation_height().is_some_and(|nu8| start.max(end) >= nu8))
    }

    async fn admit_range(&self, start: u32, end: u32) -> Result<AdmittedRange, Status> {
        let snapshot = self.snapshot();
        ensure_ready(&snapshot)?;
        let visible_tip =
            snapshot.visible_tip.ok_or_else(|| Status::unavailable("compact index is empty"))?;
        if start > visible_tip.height || end > visible_tip.height {
            return Err(Status::out_of_range(format!(
                "range exceeds compact tip {}",
                visible_tip.height
            )));
        }
        if !snapshot.tip_fresh
            && snapshot
                .durable_tip
                .is_none_or(|durable| start > durable.height || end > durable.height)
        {
            return Err(Status::unavailable("canonical head source is stale"));
        }
        let permit = self.work_limit(WorkClass::Ranges).admit().await?;
        Ok(AdmittedRange { snapshot, permit })
    }

    async fn range_as<T: StoredBlock + Send + 'static, B: Send + 'static>(
        &self,
        request: proto::BlockRange,
        project: impl Fn(T) -> Result<B, Status> + Send + 'static,
    ) -> Result<(RpcStream<B>, WorkPermit), Status> {
        let (start, end) = range_heights(&request)?;
        let AdmittedRange { snapshot, permit } = self.admit_range(start, end).await?;
        let stream_permit = permit.clone();
        let index = Arc::clone(&self.index);
        let ascending = start <= end;
        let durable_tip = snapshot.durable_tip.map(|tip| tip.height);
        let mut cursor = Some(start);
        // Bound active streams so large ranges do not all compete for throughput.
        // The permit lasts until the response stream and any detached overlay tasks
        // are dropped, including transport backpressure. Each stream buffers one chunk;
        // its LMDB transaction ends with its index snapshot, before yielding to the transport.
        let mut records = Vec::<T>::new().into_iter();
        // (hash, previous_hash) of the last record sent; every chunk must chain onto it.
        let mut last: Option<(block::Hash, block::Hash)> = None;
        let stream: RpcStream<B> = Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
            loop {
                let _ = &stream_permit;
                if let Some(record) = records.next() {
                    last = Some((record.hash(), record.previous_hash()));
                    let block = project(record);
                    if block.is_err() {
                        records = Vec::new().into_iter();
                        cursor = None;
                    }
                    return Some(block);
                }
                let height = cursor?;
                let (chunk_end, durable) = next_chunk_end(height, end, ascending, durable_tip);
                let mut chunk = Vec::with_capacity(64);
                let result = if durable {
                    index.latest().and_then(|index_snapshot| {
                        index_snapshot.read_blocks(height, chunk_end, |record| {
                            chunk.push(record);
                            true
                        })
                    })
                } else {
                    (0..=height.abs_diff(chunk_end)).try_for_each(|offset| {
                        let height = if ascending { height + offset } else { height - offset };
                        chunk.push(T::from_record(
                            snapshot.volatile(height).ok_or(IndexError::Coverage { height })?,
                        ));
                        Ok(())
                    })
                };
                if let Err(error) = result {
                    cursor = None;
                    return Some(Err(match error {
                        // Validation saw this height; if the index no longer has it, the chain shrank.
                        IndexError::Coverage { height } if durable => reorganized(height),
                        other => Status::from(other),
                    }));
                }
                if let Some(first) = chunk.first()
                    && !chains_onto(last, first.hash(), first.previous_hash(), ascending)
                {
                    cursor = None;
                    return Some(Err(reorganized(first.height())));
                }
                cursor = (chunk_end != end)
                    .then(|| if ascending { chunk_end + 1 } else { chunk_end - 1 });
                records = chunk.into_iter();
            }
        })));
        Ok((stream, permit))
    }
}

pub(crate) struct AdmittedRange {
    pub(crate) snapshot: ServingSnapshot,
    pub(crate) permit: WorkPermit,
}

pub(crate) fn next_chunk_end(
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

pub(crate) fn chains_onto(
    last: Option<(block::Hash, block::Hash)>,
    hash: block::Hash,
    previous_hash: block::Hash,
    ascending: bool,
) -> bool {
    let Some((last_hash, last_previous)) = last else {
        return true;
    };
    if ascending { previous_hash == last_hash } else { last_previous == hash }
}

async fn full_block_for(
    backend: &dyn StateBackend,
    block: &proto::CompactBlock,
) -> Result<BlockHandle, Status> {
    let hash = block::Hash(
        block
            .hash
            .as_slice()
            .try_into()
            .map_err(|_| Status::internal("invalid compact block hash"))?,
    );
    backend.block(hash).await?.ok_or_else(|| reorganized(block.height as u32))
}

async fn overlay_transparent(
    mut block: proto::CompactBlock,
    full: BlockHandle,
    overlay: TransparentOverlay,
    permit: WorkPermit,
) -> Result<proto::CompactBlock, Status> {
    permit
        .into_spawn_blocking(move || {
            add_transparent_txs(&mut block, full.view().transactions(), overlay)?;
            Ok::<_, Status>(block)
        })
        .await
        .map_err(|error| Status::internal(format!("transparent overlay failed: {error}")))?
}

fn range_heights(request: &proto::BlockRange) -> Result<(u32, u32), Status> {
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

#[cfg(test)]
mod tests;
