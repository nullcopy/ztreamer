//! Block and block-range requests, served from the volatile head and the compact index. A
//! block request by height above the visible tip is served from the node.

mod frames;
mod node;
mod range;

use std::{ops::Range, sync::Arc};

use prost::{Message as _, bytes::Bytes};
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};
use zakura_chain::block;
use ztreamer_backend::{BlockHandle, StateBackend};
use ztreamer_chain::codec::{
    CodecError, EncodedBlockRecord, ProtobufBlockRecord, RecordHeader, StoredBlock,
};
use ztreamer_index::index::IndexError;
use ztreamer_protocol::{EncodedCompactBlock, EncodedRangeFrames, proto};
use ztreamer_sync::head::ServingSnapshot;

use self::{
    frames::RangeFrameCursor,
    node::node_block,
    range::{
        INITIAL_SLAB_BYTES_PER_BLOCK, RangeCursor, next_slab_bytes_per_block, range_heights,
        slab_capacity_hint,
    },
};
use super::{
    BlockKey, CompactService, RpcStream, ensure_ready, reorganized,
    work_limit::{WorkClass, WorkPermit},
};
use crate::project::{
    PoolSelection, TransparentOverlay, WireProjector, add_transparent_txs, project_block,
};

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
        WireProjector::new(PoolSelection::ALL_SHIELDED, true).project_block(&record.block)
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
        let pools = if nullifiers {
            pools
        } else {
            pools.upgrade_pre_ironwood(self.range_has_ironwood(start, end))
        };
        let admitted = self.admit_range(request.get_ref()).await?;
        let stream =
            RangeFrameCursor::into_stream(Arc::clone(&self.index), admitted, pools, nullifiers);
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
        let pools = if nullifiers {
            pools
        } else {
            pools.upgrade_pre_ironwood(self.range_has_ironwood(start, end))
        };
        if !nullifiers && pools.is_all() {
            return self
                .range_as(request, |record: EncodedBlockRecord| Ok(record.block))
                .await
                .map(|(stream, _)| stream);
        }
        self.projected_encoded_range_stream(request, pools, nullifiers).await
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

    /// Returns `true` when the requested range reaches or exceeds the network's NU6.3 (Ironwood)
    /// activation height (`start.max(end) >= nu6_3`).
    ///
    /// When this returns `false`, the entire requested range is strictly below `Nu6_3` (or `Nu6_3`
    /// is unscheduled on this network), so a consensus-valid index holds no Ironwood actions in
    /// the range and `[Sapling, Orchard]` can safely upgrade to every shielded pool.
    fn range_has_ironwood(&self, start: u32, end: u32) -> bool {
        self.ironwood_activation_height().is_some_and(|nu6_3| start.max(end) >= nu6_3)
    }

    fn range_needs_full_blocks(&self, pools: PoolSelection, start: u32, end: u32) -> bool {
        pools.transparent
            || (pools.pq_transparent
                && self.nu8_activation_height().is_some_and(|nu8| start.max(end) >= nu8))
    }

    /// Validates range endpoints, readiness, and tip freshness, then acquires a shared
    /// [`WorkClass::Ranges`] admission permit.
    async fn admit_range(&self, request: &proto::BlockRange) -> Result<AdmittedRange, Status> {
        let (start, end) = range_heights(request)?;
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
        Ok(AdmittedRange { start, end, snapshot, permit })
    }

    /// Streams wire-projected encoded compact blocks, reading borrowed LMDB slices directly into
    /// one shared chunk [`Bytes`] slab with a reusable [`WireProjector`].
    async fn projected_encoded_range_stream(
        &self,
        request: proto::BlockRange,
        pools: PoolSelection,
        nullifiers: bool,
    ) -> Result<RpcStream<EncodedCompactBlock>, Status> {
        let AdmittedRange { start, end, snapshot, permit } = self.admit_range(&request).await?;
        let index = Arc::clone(&self.index);
        let mut cursor = RangeCursor::new(start, end, snapshot.durable_tip.map(|tip| tip.height));
        // Bound active streams so large ranges do not all compete for throughput.
        // The permit lasts until the response stream is dropped, including transport
        // backpressure. Each stream buffers one chunk; its LMDB transaction ends with its
        // index snapshot, before yielding to the transport.
        let mut chunk_slab = Bytes::new();
        let mut slices = Vec::<Range<usize>>::with_capacity(64);
        let mut slice_index = 0usize;
        let mut prev_bytes_per_block = INITIAL_SLAB_BYTES_PER_BLOCK;
        let mut projector = WireProjector::new(pools, nullifiers);
        let stream: RpcStream<EncodedCompactBlock> =
            Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
                loop {
                    let _ = &permit;
                    if let Some(range) = slices.get(slice_index).cloned() {
                        slice_index += 1;
                        return Some(Ok(EncodedCompactBlock::from_encoded(
                            chunk_slab.slice(range),
                        )));
                    }
                    chunk_slab = Bytes::new();
                    let (height, chunk_end, durable) = cursor.next_chunk()?;
                    let block_count = height.abs_diff(chunk_end) as usize + 1;
                    let mut slab =
                        Vec::with_capacity(slab_capacity_hint(block_count, prev_bytes_per_block));
                    slices.clear();
                    slice_index = 0;
                    let mut chunk_first: Option<RecordHeader> = None;
                    let mut chunk_last: Option<RecordHeader> = None;
                    let result = if durable {
                        index.latest().and_then(|index_snapshot| {
                            index_snapshot.read_encoded_blocks(height, chunk_end, |record| {
                                chunk_first.get_or_insert(record.header);
                                chunk_last = Some(record.header);
                                let offset = slab.len();
                                projector.project_into(record.payload, &mut slab)?;
                                slices.push(offset..slab.len());
                                Ok(true)
                            })
                        })
                    } else {
                        let ascending = cursor.ascending();
                        (0..=height.abs_diff(chunk_end)).try_for_each(|offset| {
                            let height = if ascending { height + offset } else { height - offset };
                            let record =
                                snapshot.volatile(height).ok_or(IndexError::Coverage { height })?;
                            let header = RecordHeader::from_record(record);
                            chunk_first.get_or_insert(header);
                            chunk_last = Some(header);
                            let projected = project_block(record.to_proto(), pools, nullifiers);
                            let start_offset = slab.len();
                            projected
                                .encode(&mut slab)
                                .map_err(|_| IndexError::from(CodecError::Length))?;
                            slices.push(start_offset..slab.len());
                            Ok(())
                        })
                    };
                    if let Err(error) = result {
                        slices.clear();
                        return Some(Err(cursor.map_read_error(error, durable)));
                    }
                    if let Some(first) = chunk_first
                        && let Err(status) =
                            cursor.check_continuity(first.height, first.hash, first.previous_hash)
                    {
                        slices.clear();
                        return Some(Err(status));
                    }
                    if let Some(header) = chunk_last {
                        cursor.record_last(header.hash, header.previous_hash);
                    }
                    cursor.advance(chunk_end);
                    prev_bytes_per_block = next_slab_bytes_per_block(slab.len(), block_count);
                    chunk_slab = Bytes::from(slab);
                }
            })));
        Ok(stream)
    }

    async fn range_as<T: StoredBlock + Send + 'static, B: Send + 'static>(
        &self,
        request: proto::BlockRange,
        project: impl Fn(T) -> Result<B, Status> + Send + 'static,
    ) -> Result<(RpcStream<B>, WorkPermit), Status> {
        let AdmittedRange { start, end, snapshot, permit } = self.admit_range(&request).await?;
        let stream_permit = permit.clone();
        let index = Arc::clone(&self.index);
        let mut cursor = RangeCursor::new(start, end, snapshot.durable_tip.map(|tip| tip.height));
        // Bound active streams so large ranges do not all compete for throughput.
        // The permit lasts until the response stream and any detached overlay tasks
        // are dropped, including transport backpressure. Each stream buffers one chunk;
        // its LMDB transaction ends with its index snapshot, before yielding to the transport.
        let mut records = Vec::<T>::new().into_iter();
        let stream: RpcStream<B> = Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
            loop {
                let _ = &stream_permit;
                if let Some(record) = records.next() {
                    cursor.record_last(record.hash(), record.previous_hash());
                    let block = project(record);
                    if block.is_err() {
                        records = Vec::new().into_iter();
                        cursor.stop();
                    }
                    return Some(block);
                }
                let (height, chunk_end, durable) = cursor.next_chunk()?;
                let mut chunk = Vec::with_capacity(64);
                let result = if durable {
                    index.latest().and_then(|index_snapshot| {
                        index_snapshot.read_blocks(height, chunk_end, |record| {
                            chunk.push(record);
                            true
                        })
                    })
                } else {
                    let ascending = cursor.ascending();
                    (0..=height.abs_diff(chunk_end)).try_for_each(|offset| {
                        let height = if ascending { height + offset } else { height - offset };
                        chunk.push(T::from_record(
                            snapshot.volatile(height).ok_or(IndexError::Coverage { height })?,
                        ));
                        Ok(())
                    })
                };
                if let Err(error) = result {
                    return Some(Err(cursor.map_read_error(error, durable)));
                }
                if let Some(first) = chunk.first()
                    && let Err(status) =
                        cursor.check_continuity(first.height(), first.hash(), first.previous_hash())
                {
                    return Some(Err(status));
                }
                cursor.advance(chunk_end);
                records = chunk.into_iter();
            }
        })));
        Ok((stream, permit))
    }
}

/// A validated block-range request together with its serving snapshot and `Ranges` work permit.
pub(crate) struct AdmittedRange {
    pub(crate) start: u32,
    pub(crate) end: u32,
    pub(crate) snapshot: ServingSnapshot,
    pub(crate) permit: WorkPermit,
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

#[cfg(test)]
mod tests;
