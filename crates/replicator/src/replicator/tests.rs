use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use super::*;
use tokio::net::TcpListener;
use tokio_stream::{StreamExt, wrappers::TcpListenerStream};
use tonic::{
    Code,
    transport::{Channel, Server},
};
use ztreamer_index::test_utils::{range_meta_row, sealed_range_blob};
use ztreamer_protocol::{
    proto::{BlockId, compact_tx_streamer_client::CompactTxStreamerClient},
    replicate::{replicator_client::ReplicatorClient, replicator_server::ReplicatorServer},
    wire::compact_tx_streamer_server::CompactTxStreamerServer,
};
use ztreamer_service::{CompactService, test_utils::NodeBlocks};
use ztreamer_snapshot::manifest_entry::{Frontiers, ManifestEntry as Entry};

use crate::test_utils::index_with_rows;

/// Five sealed ranges. Ranges 0, 1,000 and 2,000 have rows, range 3,000 has none, and the
/// row of range 4,000 is rejected.
struct Fixture {
    index: Arc<Index>,
    service: ReplicatorService,
    snapshots: watch::Sender<ServingSnapshot>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let network = Network::Mainnet;
        let index = Arc::new(
            Index::open(dir.path(), 512 * 1024 * 1024, "Mainnet", network.genesis_hash()).unwrap(),
        );
        let records = ztreamer_chain::test_utils::mixed_records(5_010);
        let state = ztreamer_index::test_utils::populate(&index, &records, Some(4_999));
        for (start, state) in [
            (0, VerifyState::Verified),
            (1_000, VerifyState::Verified),
            (2_000, VerifyState::Unverified),
            (4_000, VerifyState::Rejected),
        ] {
            let blob = sealed_range_blob(&index, start);
            let range = &records[start as usize..][..RANGE_SIZE as usize];
            let entry = Entry {
                frontiers: Frontiers { sapling: vec![0xab; 40], ..Frontiers::default() },
                epoch_end: start == 0,
                ..Entry::from_records_and_blob(range, &blob)
            };
            let meta = RangeMeta {
                entry,
                state,
                verified_by: None,
                verified_at: None,
                attested: None,
                sampled_heights: Vec::new(),
            };
            index.put_range_meta(start, &meta).unwrap();
        }
        let (snapshots, receiver) = watch::channel(ServingSnapshot::from(state));
        let service = ReplicatorService::new(Arc::clone(&index), receiver, &network);
        Self { index, service, snapshots, _dir: dir }
    }

    /// Serves CompactTxStreamer and the fixture's Replicator on one free local port, as
    /// `ztreamerd` does, and returns the endpoint.
    async fn serve(&self) -> String {
        let compact = CompactService::with_backend(
            Arc::clone(&self.index),
            self.snapshots.subscribe(),
            "main",
            NodeBlocks::synthetic(5_010),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = Server::builder()
            .add_service(CompactTxStreamerServer::new(compact))
            .add_service(ReplicatorServer::new(self.service.clone()));
        tokio::spawn(server.serve_with_incoming(TcpListenerStream::new(listener)));
        endpoint
    }

    async fn client(&self) -> ReplicatorClient<Channel> {
        ReplicatorClient::connect(self.serve().await).await.unwrap()
    }
}

/// Counts metadata and blob reads performed by `load_range` against a real LMDB snapshot.
struct CountingSnapshot<'a> {
    inner: IndexSnapshot<'a>,
    meta_reads: AtomicUsize,
    blob_reads: AtomicUsize,
}

impl<'a> CountingSnapshot<'a> {
    fn new(inner: IndexSnapshot<'a>) -> Self {
        Self { inner, meta_reads: AtomicUsize::new(0), blob_reads: AtomicUsize::new(0) }
    }

    fn meta_reads(&self) -> usize {
        self.meta_reads.load(AtomicOrdering::SeqCst)
    }

    fn blob_reads(&self) -> usize {
        self.blob_reads.load(AtomicOrdering::SeqCst)
    }
}

impl RangeSnapshot for CountingSnapshot<'_> {
    fn range_meta(&self, start: u32) -> Result<Option<RangeMeta>, IndexError> {
        self.meta_reads.fetch_add(1, AtomicOrdering::SeqCst);
        self.inner.range_meta(start)
    }

    fn sealed_range(&self, start: u32) -> Result<Option<Vec<u8>>, IndexError> {
        self.blob_reads.fetch_add(1, AtomicOrdering::SeqCst);
        self.inner.sealed_range(start)
    }
}

/// In-memory snapshot whose metadata and stored blob can be configured independently.
struct FakeSnapshot {
    meta: Option<RangeMeta>,
    blob: Option<Vec<u8>>,
    blob_reads: AtomicUsize,
}

impl FakeSnapshot {
    fn new(meta: Option<RangeMeta>, blob: Option<Vec<u8>>) -> Self {
        Self { meta, blob, blob_reads: AtomicUsize::new(0) }
    }

    fn blob_reads(&self) -> usize {
        self.blob_reads.load(AtomicOrdering::SeqCst)
    }
}

impl RangeSnapshot for FakeSnapshot {
    fn range_meta(&self, _start: u32) -> Result<Option<RangeMeta>, IndexError> {
        Ok(self.meta.clone())
    }

    fn sealed_range(&self, _start: u32) -> Result<Option<Vec<u8>>, IndexError> {
        self.blob_reads.fetch_add(1, AtomicOrdering::SeqCst);
        Ok(self.blob.clone())
    }
}

async fn range_bytes(client: &mut ReplicatorClient<Channel>, start: u32, offset: u64) -> Vec<u8> {
    let mut stream = client
        .get_range(GetRangeRequest { start_height: start, offset })
        .await
        .unwrap()
        .into_inner();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.message().await.unwrap() {
        assert!(chunk.data.len() <= CHUNK_BYTES);
        bytes.extend_from_slice(&chunk.data);
    }
    bytes
}

#[tokio::test]
async fn export_info_describes_the_index() {
    let fixture = Fixture::new();
    let info = fixture.client().await.get_export_info(Empty {}).await.unwrap().into_inner();
    assert_eq!(
        info,
        ExportInfo {
            network: "Mainnet".to_owned(),
            genesis_hash: Network::Mainnet.genesis_hash().0.to_vec(),
            manifest_version: 1,
            sealed_through: Some(4_999),
            filled_through: Some(2_999),
        }
    );
}

/// A service over `index` at its current generation.
fn service_over(index: Index) -> ReplicatorService {
    let state = index.latest().unwrap().state();
    let (_, receiver) = watch::channel(ServingSnapshot::from(state));
    ReplicatorService::new(Arc::new(index), receiver, &Network::Mainnet)
}

async fn filled_through(service: &ReplicatorService) -> Option<u32> {
    service.get_export_info(Request::new(Empty {})).await.unwrap().into_inner().filled_through
}

/// Three sealed ranges. `filled_through` ends before the first range without a row.
#[tokio::test]
async fn export_info_gives_the_end_of_the_rows_from_genesis() {
    let cases: [(&[(u32, bool)], _); 4] = [
        (&[], None),
        (&[(1_000, false), (2_000, false)], None),
        (&[(0, false), (2_000, false)], Some(999)),
        (&[(0, false), (1_000, false), (2_000, false)], Some(2_999)),
    ];
    for (rows, expected) in cases {
        let dir = tempfile::tempdir().unwrap();
        let (index, _) = index_with_rows(dir.path(), 3, rows);
        assert_eq!(filled_through(&service_over(index)).await, expected, "{rows:?}");
    }
}

/// The handler reads the rows again for each request: a row that fills the gap moves
/// `filled_through` at the same generation.
#[tokio::test]
async fn export_info_follows_a_new_row() {
    let (dir, full_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (index, _) = index_with_rows(dir.path(), 3, &[(0, false), (2_000, false)]);
    // The same records give the same blob, thus the same row for range 1,000.
    let (full, _) = index_with_rows(full_dir.path(), 3, &[(1_000, false)]);
    let service = service_over(index);
    assert_eq!(filled_through(&service).await, Some(999));

    service.index.put_range_meta(1_000, &range_meta_row(&full, 1_000)).unwrap();

    assert_eq!(filled_through(&service).await, Some(2_999));
}

#[tokio::test]
async fn one_listener_serves_both_services() {
    let fixture = Fixture::new();
    let endpoint = fixture.serve().await;
    let mut streamer = CompactTxStreamerClient::connect(endpoint.clone()).await.unwrap();
    let block =
        streamer.get_block(BlockId { height: 4_000, hash: Vec::new() }).await.unwrap().into_inner();
    assert_eq!(block.height, 4_000);
    let mut replicator = ReplicatorClient::connect(endpoint).await.unwrap();
    let info = replicator.get_export_info(Empty {}).await.unwrap().into_inner();
    assert_eq!(info.sealed_through, Some(4_999));
}

#[tokio::test]
async fn list_ranges_starts_at_the_given_height_and_skips_unlisted_ranges() {
    let fixture = Fixture::new();
    let mut client = fixture.client().await;
    let mut stream = client
        .list_ranges(ListRangesRequest { from_start_height: 1_000 })
        .await
        .unwrap()
        .into_inner();
    let mut listed = Vec::new();
    while let Some(entry) = stream.message().await.unwrap() {
        listed.push(Entry::try_from(entry).unwrap());
    }
    let expected = [1_000, 2_000].map(|start| range_meta_row(&fixture.index, start).entry);
    assert_eq!(listed, expected);
}

#[tokio::test]
async fn get_range_sends_the_blob_and_resumes_from_an_offset() {
    let fixture = Fixture::new();
    let mut client = fixture.client().await;
    let blob = sealed_range_blob(&fixture.index, 1_000);
    assert_eq!(range_bytes(&mut client, 1_000, 0).await, blob);
    let offset = blob.len() as u64 / 3;
    assert_eq!(range_bytes(&mut client, 1_000, offset).await, blob[offset as usize..]);
    assert!(range_bytes(&mut client, 1_000, blob.len() as u64).await.is_empty());

    let refused = |start, offset| {
        let mut client = client.clone();
        async move {
            client
                .get_range(GetRangeRequest { start_height: start, offset })
                .await
                .unwrap_err()
                .code()
        }
    };
    assert_eq!(refused(1_000, blob.len() as u64 + 1).await, Code::OutOfRange);
    // No row, a rejected row, not a range start, and not sealed.
    for start in [3_000, 4_000, 1_001, 5_000] {
        assert_eq!(refused(start, 0).await, Code::NotFound);
    }
}

/// The cap counts streams until they are dropped. The responses are held here, unread, so
/// the test does not depend on how fast a transport drains a small blob.
#[tokio::test]
async fn the_fifth_concurrent_stream_is_refused() {
    let fixture = Fixture::new();
    let request = || Request::new(GetRangeRequest { start_height: 0, offset: 0 });
    let mut streams = Vec::new();
    for _ in 0..MAX_RANGE_STREAMS {
        streams.push(fixture.service.get_range(request()).await.unwrap());
    }
    let refused = fixture.service.get_range(request()).await.err().unwrap();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    drop(streams.pop());
    fixture.service.get_range(request()).await.unwrap();
}

#[tokio::test]
async fn a_moved_generation_is_unavailable() {
    let fixture = Fixture::new();
    let mut client = fixture.client().await;
    fixture.snapshots.send_modify(|snapshot| snapshot.generation += 1);
    let status = client.get_export_info(Empty {}).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    let status =
        client.get_range(GetRangeRequest { start_height: 0, offset: 0 }).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
}

async fn drain_stream(mut stream: RpcStream<RangeChunk>) -> Vec<u8> {
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.unwrap();
        assert!(chunk.data.len() <= CHUNK_BYTES);
        bytes.extend_from_slice(&chunk.data);
    }
    bytes
}

#[tokio::test]
async fn unservable_load_range_requests_skip_blob_reads_and_permits() {
    let fixture = Fixture::new();
    let blob = sealed_range_blob(&fixture.index, 1_000);
    let blob_len = blob.len() as u64;
    let permits = Arc::new(Semaphore::new(MAX_RANGE_STREAMS));
    let snapshot = CountingSnapshot::new(fixture.index.latest().unwrap());

    let assert_unservable = |expected_permits: usize| {
        let meta_before = snapshot.meta_reads();
        let err = load_range(&snapshot, 1_001, 0, &permits).err().unwrap();
        assert_eq!(err.code(), Code::NotFound);
        // Unaligned starts are rejected before reading metadata.
        assert_eq!(snapshot.meta_reads(), meta_before);
        assert_eq!(snapshot.blob_reads(), 0);

        // Missing metadata, unsealed range, and rejected range (with 0 or huge offset).
        for (start, offset) in [(3_000, 0), (5_000, 0), (4_000, 0), (4_000, u64::MAX)] {
            let err = load_range(&snapshot, start, offset, &permits).err().unwrap();
            assert_eq!(err.code(), Code::NotFound, "start={start}, offset={offset}");
            assert_eq!(snapshot.blob_reads(), 0);
        }

        // Offset past the length recorded in range_meta.
        for offset in [blob_len + 1, u64::MAX] {
            let err = load_range(&snapshot, 1_000, offset, &permits).err().unwrap();
            assert_eq!(err.code(), Code::OutOfRange, "offset={offset}");
            assert_eq!(snapshot.blob_reads(), 0);
        }

        // Offset at the exact end of the blob returns no loaded range and reads nothing.
        assert!(load_range(&snapshot, 1_000, blob_len, &permits).unwrap().is_none());
        assert_eq!(snapshot.blob_reads(), 0);
        assert_eq!(permits.available_permits(), expected_permits);
    };

    // With all permits free, none of the unservable cases read a blob or touch permits.
    assert_unservable(MAX_RANGE_STREAMS);

    // Hold every permit. Unservable requests still return their real status (not
    // ResourceExhausted) and still never read a blob.
    let mut held = Vec::new();
    for _ in 0..MAX_RANGE_STREAMS {
        held.push(Arc::clone(&permits).try_acquire_owned().unwrap());
    }
    assert_eq!(permits.available_permits(), 0);
    assert_unservable(0);

    // A valid request while all permits are held fails with ResourceExhausted without reading.
    let exhausted = load_range(&snapshot, 1_000, 0, &permits).err().unwrap();
    assert_eq!(exhausted.code(), Code::ResourceExhausted);
    assert_eq!(snapshot.blob_reads(), 0);

    // Freeing a permit lets valid requests read the blob once each and stream the expected bytes.
    drop(held.pop());
    let full = load_range(&snapshot, 1_000, 0, &permits).unwrap();
    assert_eq!(snapshot.blob_reads(), 1);
    assert_eq!(permits.available_permits(), 0);
    assert_eq!(drain_stream(range_chunks(full)).await, blob);
    assert_eq!(permits.available_permits(), 1);

    let offset = blob_len / 3;
    let partial = load_range(&snapshot, 1_000, offset, &permits).unwrap();
    assert_eq!(snapshot.blob_reads(), 2);
    assert_eq!(drain_stream(range_chunks(partial)).await, blob[offset as usize..]);

    drop(held);
    assert_eq!(permits.available_permits(), MAX_RANGE_STREAMS);
}

#[tokio::test]
async fn unservable_get_range_requests_do_not_consume_service_permits() {
    let fixture = Fixture::new();
    let blob_len = sealed_range_blob(&fixture.index, 1_000).len() as u64;
    let mut active = Vec::new();
    for _ in 0..MAX_RANGE_STREAMS {
        active.push(
            fixture
                .service
                .get_range(Request::new(GetRangeRequest { start_height: 0, offset: 0 }))
                .await
                .unwrap(),
        );
    }
    assert_eq!(fixture.service.range_streams.available_permits(), 0);

    for (start, offset) in [(1_001, 0), (3_000, 0), (4_000, 0), (4_000, u64::MAX), (5_000, 0)] {
        let err = fixture
            .service
            .get_range(Request::new(GetRangeRequest { start_height: start, offset }))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), Code::NotFound, "start={start}, offset={offset}");
    }
    for offset in [blob_len + 1, u64::MAX] {
        let err = fixture
            .service
            .get_range(Request::new(GetRangeRequest { start_height: 1_000, offset }))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), Code::OutOfRange, "offset={offset}");
    }
    let empty = fixture
        .service
        .get_range(Request::new(GetRangeRequest { start_height: 1_000, offset: blob_len }))
        .await
        .unwrap()
        .into_inner();
    assert!(drain_stream(empty).await.is_empty());

    drop(active);
    assert_eq!(fixture.service.range_streams.available_permits(), MAX_RANGE_STREAMS);
}

#[test]
fn load_range_handles_inconsistent_metadata_length_and_missing_blob() {
    let fixture = Fixture::new();
    let mut meta = range_meta_row(&fixture.index, 1_000);
    meta.entry.blob_len = 100;
    let permits = Arc::new(Semaphore::new(MAX_RANGE_STREAMS));

    let shorter = FakeSnapshot::new(Some(meta.clone()), Some(vec![7; 10]));
    // Past metadata length: rejected without reading the blob.
    let err = load_range(&shorter, 1_000, 101, &permits).err().unwrap();
    assert_eq!(err.code(), Code::OutOfRange);
    assert_eq!(shorter.blob_reads(), 0);
    assert_eq!(permits.available_permits(), MAX_RANGE_STREAMS);

    // Within metadata length but past the actual stored blob: fails cleanly and frees permit.
    let err = load_range(&shorter, 1_000, 50, &permits).err().unwrap();
    assert_eq!(err.code(), Code::OutOfRange);
    assert_eq!(shorter.blob_reads(), 1);
    assert_eq!(permits.available_permits(), MAX_RANGE_STREAMS);

    // Equal to the actual stored blob length: returns empty stream and frees permit.
    assert!(load_range(&shorter, 1_000, 10, &permits).unwrap().is_none());
    assert_eq!(shorter.blob_reads(), 2);
    assert_eq!(permits.available_permits(), MAX_RANGE_STREAMS);

    // Missing blob row despite present metadata: NotFound and frees permit.
    let missing = FakeSnapshot::new(Some(meta), None);
    let err = load_range(&missing, 1_000, 0, &permits).err().unwrap();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(missing.blob_reads(), 1);
    assert_eq!(permits.available_permits(), MAX_RANGE_STREAMS);
}

#[tokio::test]
async fn get_range_bounds_concurrent_blocking_reads() {
    let fixture = Fixture::new();
    let mut held_reads = Vec::new();
    for _ in 0..MAX_RANGE_READS {
        held_reads.push(Arc::clone(&fixture.service.range_reads).try_acquire_owned().unwrap());
    }
    assert_eq!(fixture.service.range_reads.available_permits(), 0);

    // Every aligned request fails fast with ResourceExhausted without spawning or taking a stream
    // permit.
    for start in [0, 3_000, 4_000, 5_000] {
        let err = fixture
            .service
            .get_range(Request::new(GetRangeRequest { start_height: start, offset: 0 }))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), Code::ResourceExhausted, "start={start}");
    }
    assert_eq!(fixture.service.range_streams.available_permits(), MAX_RANGE_STREAMS);

    // Unaligned starts are rejected before checking the read semaphore.
    let err = fixture
        .service
        .get_range(Request::new(GetRangeRequest { start_height: 1_001, offset: 0 }))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), Code::NotFound);

    // Releasing one read slot lets a valid stream open and immediately releases the read slot
    // once the blocking read completes, even while the response stream stays open.
    drop(held_reads.pop());
    let stream = fixture
        .service
        .get_range(Request::new(GetRangeRequest { start_height: 0, offset: 0 }))
        .await
        .unwrap();
    assert_eq!(fixture.service.range_reads.available_permits(), 1);
    assert_eq!(fixture.service.range_streams.available_permits(), MAX_RANGE_STREAMS - 1);

    // A rejected request also releases its read slot and leaves stream permits untouched.
    let err = fixture
        .service
        .get_range(Request::new(GetRangeRequest { start_height: 4_000, offset: 0 }))
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(fixture.service.range_reads.available_permits(), 1);
    assert_eq!(fixture.service.range_streams.available_permits(), MAX_RANGE_STREAMS - 1);

    drop(stream);
    drop(held_reads);
    assert_eq!(fixture.service.range_reads.available_permits(), MAX_RANGE_READS);
    assert_eq!(fixture.service.range_streams.available_permits(), MAX_RANGE_STREAMS);
}
