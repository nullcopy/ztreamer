//! The Replicator gRPC service: a ztreamer serves its sealed ranges to a replica.
//!
//! [`ReplicatorService`] lists each sealed range that has a `range_meta` row, and streams the
//! packed blob of one range in chunks of [`CHUNK_BYTES`]. A client resumes a broken transfer from
//! a byte offset. A range whose row is [`VerifyState::Rejected`] is not listed and not sent.
//!
//! Each request reads the index at the generation of the current serving snapshot. If the index
//! has moved to a different generation, the request fails with `UNAVAILABLE`, and the client tries
//! again. `GetRange` reads the `range_meta` row and the blob in one LMDB snapshot, so the row that
//! it checks is the row of the blob that it sends. It checks the start height, the row's
//! verification state, and the offset against the row's `blob_len` before taking a stream permit
//! or reading the blob. Each LMDB read runs on a blocking thread; concurrent `GetRange` reads are
//! bounded to protect the shared blocking pool. At most [`MAX_RANGE_STREAMS`] `GetRange` streams
//! run at a time, because each one holds its blob in memory.

use std::{cmp::Ordering, sync::Arc};

use prost::bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tonic::{Request, Response, Status};
use zakura_chain::parameters::Network;
use ztreamer_chain::codec::RANGE_SIZE;
use ztreamer_index::index::{
    Index, IndexError, IndexSnapshot,
    range_meta::{RangeMeta, VerifyState},
};
use ztreamer_protocol::{
    RpcStream,
    replicate::{
        Empty, ExportInfo, GetRangeRequest, ListRangesRequest, ManifestEntry, RangeChunk,
        replicator_server::Replicator,
    },
};
use ztreamer_snapshot::manifest_entry::MANIFEST_VERSION;
use ztreamer_sync::head::ServingSnapshot;

/// The largest `data` of one [`RangeChunk`].
pub(crate) const CHUNK_BYTES: usize = 1 << 20;
/// The number of `GetRange` streams that can run at a time. A request above it fails with
/// `RESOURCE_EXHAUSTED`.
pub const MAX_RANGE_STREAMS: usize = 4;
/// The number of `GetRange` index reads that can run on the blocking pool at a time. Bounding
/// reads separately keeps invalid requests from consuming stream permits or saturating shared
/// blocking workers.
const MAX_RANGE_READS: usize = 8;

/// The snapshot reads that `GetRange` uses.
///
/// # Implementation
///
/// `range_meta` and `sealed_range` must read the same committed snapshot so that the metadata row
/// checked is the row of the blob served.
trait RangeSnapshot {
    fn range_meta(&self, start: u32) -> Result<Option<RangeMeta>, IndexError>;
    fn sealed_range(&self, start: u32) -> Result<Option<Vec<u8>>, IndexError>;
}

/// Serves the sealed ranges of an index over the Replicator gRPC service.
///
/// `ztreamerd` serves it on the CompactTxStreamer listener:
///
/// ```ignore
/// let replicator = ReplicatorService::new(index, compact.subscribe(), &network);
/// Server::builder()
///     .add_service(CompactTxStreamerServer::new(compact))
///     .add_service(ReplicatorServer::new(replicator))
///     .serve(address)
///     .await?;
/// ```
#[derive(Clone, Debug)]
pub struct ReplicatorService {
    index: Arc<Index>,
    snapshots: watch::Receiver<ServingSnapshot>,
    network: Network,
    range_streams: Arc<Semaphore>,
    range_reads: Arc<Semaphore>,
}

impl ReplicatorService {
    /// A service over `index`, which was opened for `network`. Reads follow the generation of the
    /// newest snapshot in `snapshots`.
    pub fn new(
        index: Arc<Index>,
        snapshots: watch::Receiver<ServingSnapshot>,
        network: &Network,
    ) -> Self {
        Self {
            index,
            snapshots,
            network: network.clone(),
            range_streams: Arc::new(Semaphore::new(MAX_RANGE_STREAMS)),
            range_reads: Arc::new(Semaphore::new(MAX_RANGE_READS)),
        }
    }

    /// The generation of the current serving snapshot. Refuses while deep reorg recovery runs.
    fn generation(&self) -> Result<u64, Status> {
        self.snapshots
            .borrow()
            .ready_generation()
            .map_err(|error| Status::unavailable(error.to_string()))
    }

    /// Runs `read` against the index on a blocking thread, preserving the current tracing span.
    async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&Index) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let (index, span) = (Arc::clone(&self.index), tracing::Span::current());
        tokio::task::spawn_blocking(move || span.in_scope(|| read(&index)))
            .await
            .map_err(|error| Status::internal(format!("index read task failed: {error}")))?
    }
}

#[tonic::async_trait]
impl Replicator for ReplicatorService {
    type ListRangesStream = RpcStream<ManifestEntry>;
    type GetRangeStream = RpcStream<RangeChunk>;

    async fn get_export_info(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<ExportInfo>, Status> {
        let generation = self.generation()?;
        let (state, filled_through) = self
            .read(move |index| {
                let index_snapshot = index.snapshot(generation)?;
                Ok((
                    index_snapshot.state(),
                    crate::range_meta_fill::published_prefix(&index_snapshot, |_| {})?,
                ))
            })
            .await?;
        Ok(Response::new(ExportInfo {
            network: self.network.to_string(),
            genesis_hash: self.network.genesis_hash().0.to_vec(),
            manifest_version: MANIFEST_VERSION,
            sealed_through: state.sealed_through(),
            filled_through,
        }))
    }

    async fn list_ranges(
        &self,
        request: Request<ListRangesRequest>,
    ) -> Result<Response<Self::ListRangesStream>, Status> {
        let generation = self.generation()?;
        let start = request.into_inner().from_start_height;
        let entries = self
            .read(move |index| {
                let mut entries = Vec::new();
                crate::range_meta_fill::published_prefix(&index.snapshot(generation)?, |entry| {
                    if entry.start_height >= start {
                        entries.push(Ok(entry.into()));
                    }
                })?;
                Ok(entries)
            })
            .await?;
        Ok(Response::new(Box::pin(tokio_stream::iter(entries))))
    }

    async fn get_range(
        &self,
        request: Request<GetRangeRequest>,
    ) -> Result<Response<Self::GetRangeStream>, Status> {
        let GetRangeRequest { start_height: start, offset } = request.into_inner();
        let generation = self.generation()?;
        if !start.is_multiple_of(RANGE_SIZE) {
            return Err(not_found(start));
        }
        // Bound concurrent blocking reads before spawning, and hold the permit inside the
        // blocking task so a cancelled RPC cannot release it while the worker is still running.
        let read_permit = Arc::clone(&self.range_reads).try_acquire_owned().map_err(|_| {
            Status::resource_exhausted(format!("{MAX_RANGE_READS} range reads are running"))
        })?;
        let range_streams = Arc::clone(&self.range_streams);
        let loaded = self
            .read(move |index| {
                let _read_permit = read_permit;
                load_range(&index.snapshot(generation)?, start, offset, &range_streams)
            })
            .await?;
        Ok(Response::new(range_chunks(loaded)))
    }
}

/// A range blob ready to stream, paired with the permit that bounds resident blobs.
struct LoadedRange {
    permit: OwnedSemaphorePermit,
    blob: Bytes,
    first: usize,
}

impl RangeSnapshot for IndexSnapshot<'_> {
    fn range_meta(&self, start: u32) -> Result<Option<RangeMeta>, IndexError> {
        crate::range_meta_fill::published_row(self, start)
    }

    fn sealed_range(&self, start: u32) -> Result<Option<Vec<u8>>, IndexError> {
        Self::sealed_range(self, start)
    }
}

/// Validates `start` and `offset` against `range_meta`, then takes a stream permit and loads the
/// blob from `snapshot` when bytes remain to send.
///
/// Returns `Ok(None)` when `offset` is at the end of the blob, so no permit is held and no blob is
/// read for an empty stream.
fn load_range(
    snapshot: &dyn RangeSnapshot,
    start: u32,
    offset: u64,
    range_streams: &Arc<Semaphore>,
) -> Result<Option<LoadedRange>, Status> {
    if !start.is_multiple_of(RANGE_SIZE) {
        return Err(not_found(start));
    }
    let meta = snapshot
        .range_meta(start)?
        .filter(|meta| meta.state != VerifyState::Rejected)
        .ok_or_else(|| not_found(start))?;
    let first = usize::try_from(offset)
        .ok()
        .filter(|_| offset <= meta.entry.blob_len)
        .ok_or_else(|| out_of_range(offset, meta.entry.blob_len))?;
    if offset == meta.entry.blob_len {
        return Ok(None);
    }
    // Take the permit only after the request is validated and before reading the blob: invalid
    // requests do not consume permits, and the permit bounds the blobs held in memory.
    let permit = Arc::clone(range_streams).try_acquire_owned().map_err(|_| {
        Status::resource_exhausted(format!("{MAX_RANGE_STREAMS} range streams are running"))
    })?;
    let blob = snapshot.sealed_range(start)?.map(Bytes::from).ok_or_else(|| not_found(start))?;
    match first.cmp(&blob.len()) {
        Ordering::Greater => Err(out_of_range(offset, blob.len() as u64)),
        Ordering::Equal => Ok(None),
        Ordering::Less => Ok(Some(LoadedRange { permit, blob, first })),
    }
}

/// Streams a loaded range in chunks of [`CHUNK_BYTES`], holding its permit until dropped.
fn range_chunks(loaded: Option<LoadedRange>) -> RpcStream<RangeChunk> {
    let Some(LoadedRange { permit, blob, first }) = loaded else {
        return Box::pin(tokio_stream::empty());
    };
    let chunks = (first..blob.len()).step_by(CHUNK_BYTES).map(move |at| {
        let _ = &permit;
        let end = blob.len().min(at + CHUNK_BYTES);
        Ok(RangeChunk { data: blob.slice(at..end) })
    });
    Box::pin(tokio_stream::iter(chunks))
}

fn not_found(start: u32) -> Status {
    Status::not_found(format!("no listed sealed range starts at {start}"))
}

fn out_of_range(offset: u64, len: u64) -> Status {
    Status::out_of_range(format!("offset {offset} is past the blob end {len}"))
}

#[cfg(test)]
mod tests;
