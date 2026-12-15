use std::time::Duration;

use chrono::DateTime;
use ed25519_zebra::SigningKey;
use tokio_stream::StreamExt as _;
use tonic::Request;
use zakura_chain::parameters::Network;
use ztreamer_index::{
    index::BlockId,
    test_utils::{range_meta_row, sealed_range_blob},
};
use ztreamer_protocol::replicate::{
    Empty as ProtoEmpty, ListRangesRequest, replicator_server::Replicator as _,
};
use ztreamer_service::test_utils::EmptyChain;

use super::*;
use crate::{ReplicatorService, SnapshotExport, snapshot_writer::SnapshotWriter};

fn open(dir: &tempfile::TempDir) -> Arc<Index> {
    Arc::new(Index::open(dir.path(), 512 * 1024 * 1024, "Mainnet", block::Hash([9; 32])).unwrap())
}

fn open_mainnet(dir: &tempfile::TempDir) -> Arc<Index> {
    let network = Network::Mainnet;
    Arc::new(
        Index::open(dir.path(), 512 * 1024 * 1024, &network.to_string(), network.genesis_hash())
            .unwrap(),
    )
}

async fn filler(index: &Arc<Index>) -> RangeMetaFiller {
    let verified_by = NodeId { url: "embedded".into(), version: "test".into() };
    RangeMetaFiller::new(Arc::clone(index), Arc::new(EmptyChain), verified_by)
}

fn empty_records(count: u32) -> Vec<CompactBlockRecord> {
    (0..count).map(|height| ztreamer_chain::test_utils::record(height, Vec::new())).collect()
}

fn branch_hash(height: u32) -> block::Hash {
    let mut bytes = ztreamer_chain::test_utils::hash(height).0;
    bytes[31] = 1;
    block::Hash(bytes)
}

fn branch_records(common: BlockId, heights: RangeInclusive<u32>) -> Vec<CompactBlockRecord> {
    let mut previous_hash = common.hash;
    heights
        .map(|height| {
            let hash = branch_hash(height);
            let mut record = ztreamer_chain::test_utils::record(height, Vec::new());
            record.hash = hash;
            record.previous_hash = previous_hash;
            previous_hash = hash;
            record
        })
        .collect()
}

async fn wait_for_filled_through(index: &Index, expected: Option<u32>) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while index.latest().unwrap().range_meta_filled_through().unwrap() != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("range metadata filler did not cover the sealed ranges in time");
}

#[tokio::test]
async fn fills_a_row_for_each_sealed_range() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = ztreamer_chain::test_utils::mixed_records(3_010);
    let state = ztreamer_index::test_utils::populate(&index, &records, Some(2_999));
    let (sender, snapshots) = watch::channel(ServingSnapshot::from(state));
    drop(sender);
    filler(&index).await.run(snapshots, std::future::pending()).await;

    for start in [0, 1_000, 2_000] {
        let meta = range_meta_row(&index, start);
        let blob = sealed_range_blob(&index, start);
        let last = &records[start as usize + 999];
        let entry = &meta.entry;
        assert_eq!((entry.start_height, entry.end_height), (start, start + 999));
        assert_eq!((entry.end_hash, entry.end_tree_sizes), (last.hash, last.end_tree_sizes));
        assert_eq!(entry.blob_digest, BlobDigest::hash(&blob));
        assert_eq!(entry.blob_len, blob.len() as u64);
        assert!(!entry.epoch_end);
        assert_eq!(meta.state, VerifyState::Verified);
        assert_eq!(meta.verified_by.unwrap().url, "embedded");
        assert_eq!(meta.attested.unwrap().end_hash, last.hash);
    }
    assert_eq!(index.latest().unwrap().range_meta(3_000).unwrap(), None);
}

#[tokio::test]
async fn run_returns_after_the_index_read_that_a_stop_cancels() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let filler = filler(&index).await;
    // A stop cancels the await of this read. The read goes on, on its blocking thread.
    let read = filler.blocking(|_| {
        std::thread::sleep(Duration::from_millis(300));
        Ok(())
    });
    let cancelled = tokio::time::timeout(Duration::from_millis(50), read).await;
    assert!(cancelled.is_err());
    let (_sender, snapshots) = watch::channel(ServingSnapshot::from(index.state().unwrap()));

    filler.run(snapshots, std::future::ready(())).await;

    assert_eq!(Arc::strong_count(&index), 1);
}

#[tokio::test]
async fn a_restart_fills_only_the_missing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = ztreamer_chain::test_utils::mixed_records(3_010);
    let first_state = ztreamer_index::test_utils::populate(&index, &records[..2_010], Some(1_999));
    assert_eq!(filler(&index).await.pass(None).await.unwrap(), first_state.generation());

    // Mark the row of range 1,000. A filler that writes it again removes the mark.
    let mut marked = range_meta_row(&index, 1_000);
    marked.verified_by = Some(NodeId { url: "marked".into(), version: String::new() });
    index.put_range_meta(1_000, &marked).unwrap();
    let first = range_meta_row(&index, 0);

    let second_state = ztreamer_index::test_utils::populate(&index, &records[2_010..], Some(2_999));
    assert_eq!(filler(&index).await.pass(None).await.unwrap(), second_state.generation());
    assert_eq!(range_meta_row(&index, 0), first);
    assert_eq!(range_meta_row(&index, 1_000), marked);
    assert_eq!(range_meta_row(&index, 2_000).entry.end_hash, records[2_999].hash);
}

#[tokio::test]
async fn epoch_end_marks_every_tenth_range_across_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = empty_records(11_010);
    ztreamer_index::test_utils::populate(&index, &records[..5_010], Some(4_999));
    filler(&index).await.pass(None).await.unwrap();
    ztreamer_index::test_utils::populate(&index, &records[5_010..], Some(10_999));
    filler(&index).await.pass(None).await.unwrap();

    let epoch_ends: Vec<_> = (0..11)
        .filter(|range| range_meta_row(&index, range * RANGE_SIZE).entry.epoch_end)
        .collect();
    assert_eq!(epoch_ends, [9]);
}

#[tokio::test]
async fn same_height_deep_reorg_refills_replaced_ranges_for_listing_and_export() {
    let dir = tempfile::tempdir().unwrap();
    let network = Network::Mainnet;
    let index = open_mainnet(&dir);
    let records = empty_records(3_010);
    let initial = ztreamer_index::test_utils::populate(&index, &records, Some(2_999));
    assert_eq!(initial.sealed_through(), Some(2_999));

    let (sender, snapshots) = watch::channel(ServingSnapshot::from(initial));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let run = tokio::spawn(filler(&index).await.run(snapshots, async {
        let _ = stop_rx.await;
    }));
    wait_for_filled_through(&index, Some(2_999)).await;
    let old_range_1000 = range_meta_row(&index, 1_000);
    let old_range_2000 = range_meta_row(&index, 2_000);

    // Deep reorg inside sealed range 1,000..=1,999 that reseals through the exact same height.
    let common = BlockId::new(1_500, records[1_500].hash);
    let replacement = branch_records(common, 1_501..=3_009);
    let reorged =
        index.replace_deep_suffix(initial.generation(), common, replacement, Some(2_999)).unwrap();
    assert_eq!(reorged.sealed_through(), Some(2_999));
    assert!(reorged.generation() > initial.generation());
    assert_eq!(index.latest().unwrap().range_meta_filled_through().unwrap(), Some(999));

    sender.send(ServingSnapshot::from(reorged)).unwrap();
    wait_for_filled_through(&index, Some(2_999)).await;

    let new_range_1000 = range_meta_row(&index, 1_000);
    let new_range_2000 = range_meta_row(&index, 2_000);
    assert_ne!(new_range_1000.entry.blob_digest, old_range_1000.entry.blob_digest);
    assert_ne!(new_range_2000.entry.blob_digest, old_range_2000.entry.blob_digest);
    assert_eq!(new_range_1000.entry.end_hash, branch_hash(1_999));
    assert_eq!(new_range_2000.entry.end_hash, branch_hash(2_999));

    let service = ReplicatorService::new(Arc::clone(&index), sender.subscribe(), &network);
    let info = service.get_export_info(Request::new(ProtoEmpty {})).await.unwrap().into_inner();
    assert_eq!(info.sealed_through, Some(2_999));
    assert_eq!(info.filled_through, Some(2_999));

    let mut stream = service
        .list_ranges(Request::new(ListRangesRequest { from_start_height: 0 }))
        .await
        .unwrap()
        .into_inner();
    let mut listed = Vec::new();
    while let Some(entry) = stream.next().await {
        listed.push(ManifestEntry::try_from(entry.unwrap()).unwrap());
    }
    assert_eq!(
        listed.iter().map(|entry| (entry.start_height, entry.end_hash)).collect::<Vec<_>>(),
        [(0, records[999].hash), (1_000, branch_hash(1_999)), (2_000, branch_hash(2_999))]
    );

    let out = tempfile::tempdir().unwrap();
    let now = DateTime::from_timestamp(1_792_972_800, 0).unwrap();
    let writer = SnapshotWriter::new(out.path(), SigningKey::from_bytes(&[7; 32]));
    let report = SnapshotExport::run(&index, &network, now, &writer).unwrap();
    assert_eq!((report.ranges, report.written, report.missing_rows), (3, 3, 0));

    let _ = stop_tx.send(());
    run.await.unwrap();
}

/// A deep reorg anchored at the last block of a sealed range deletes and reseals that range with
/// identical blocks (so both `sealed_through` and the sealed tip hash stay unchanged), yet its
/// `range_meta` row is dropped and must still be refilled.
#[tokio::test]
async fn same_height_reorg_at_sealed_boundary_refills_deleted_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = empty_records(3_010);
    let initial = ztreamer_index::test_utils::populate(&index, &records, Some(2_999));

    let filler = filler(&index).await;
    let covered = filler.pass(None).await.unwrap();
    assert_eq!(covered, initial.generation());
    assert_eq!(index.latest().unwrap().range_meta_filled_through().unwrap(), Some(2_999));

    let common = BlockId::new(2_999, records[2_999].hash);
    let replacement = branch_records(common, 3_000..=3_009);
    let reorged =
        index.replace_deep_suffix(initial.generation(), common, replacement, Some(2_999)).unwrap();
    assert_eq!(reorged.sealed_through(), Some(2_999));
    assert_eq!(
        index.latest().unwrap().block::<CompactBlockRecord>(2_999).unwrap().hash,
        common.hash
    );
    assert_eq!(index.latest().unwrap().range_meta(2_000).unwrap(), None);

    let next_covered = filler.pass(Some(covered)).await.unwrap();
    assert_eq!(next_covered, reorged.generation());
    assert_eq!(index.latest().unwrap().range_meta_filled_through().unwrap(), Some(2_999));
    assert_eq!(range_meta_row(&index, 2_000).entry.end_hash, common.hash);
}

#[tokio::test]
async fn mutable_block_append_without_new_sealed_range_returns_covered_plan() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = empty_records(2_015);
    let initial = ztreamer_index::test_utils::populate(&index, &records[..2_010], Some(1_999));

    let filler = filler(&index).await;
    let covered = filler.pass(None).await.unwrap();
    assert_eq!(covered, initial.generation());

    let appended = ztreamer_index::test_utils::populate(&index, &records[2_010..], Some(1_999));
    assert!(appended.generation() > initial.generation());
    assert_eq!(appended.sealed_through(), Some(1_999));

    assert!(matches!(
        PassPlan::read(&index, Some(covered)).unwrap(),
        PassPlan::Covered(generation) if generation == appended.generation()
    ));
    assert_eq!(filler.pass(Some(covered)).await.unwrap(), appended.generation());
}

/// A deep reorg that replaces the prefix after `Slot::scan` and before `fill` must not let the
/// pass write a later range using the old chain's cached epoch state; the pass aborts and the
/// next pass fills all ranges consistently from the replacement chain.
#[tokio::test]
async fn deep_reorg_after_scan_aborts_stale_fill_before_writing_later_range() {
    let dir = tempfile::tempdir().unwrap();
    let network = Network::Mainnet;
    let index = open_mainnet(&dir);
    let records = empty_records(3_010);
    let first = ztreamer_index::test_utils::populate(&index, &records[..2_010], Some(1_999));

    let filler = filler(&index).await;
    let covered = filler.pass(None).await.unwrap();
    assert_eq!(covered, first.generation());

    // Seal range 2,000 without filling its metadata yet, then capture the scan plan.
    let sealed = ztreamer_index::test_utils::populate(&index, &records[2_010..], Some(2_999));
    let PassPlan::Fill { sealed_through, slots, .. } =
        PassPlan::read(&index, Some(covered)).unwrap()
    else {
        panic!("expected a fill plan for missing range 2,000");
    };

    // Before `fill_missing` executes, a deep reorg replaces 0..=2,999 and drops prefix metadata.
    let common = BlockId::new(500, records[500].hash);
    let replacement = branch_records(common, 501..=3_009);
    let reorged =
        index.replace_deep_suffix(sealed.generation(), common, replacement, Some(2_999)).unwrap();
    assert_eq!(reorged.sealed_through(), Some(2_999));

    let error = filler.fill_missing(sealed_through, slots, false).await.unwrap_err();
    assert!(matches!(error, FillError::Replaced { start: 2_000 }), "{error:?}");
    assert_eq!(index.latest().unwrap().range_meta(2_000).unwrap(), None);

    // The subsequent pass sees the new generation and refills 0..=2,999 consistently.
    let next_covered = filler.pass(Some(covered)).await.unwrap();
    assert_eq!(next_covered, reorged.generation());
    assert_eq!(index.latest().unwrap().range_meta_filled_through().unwrap(), Some(2_999));

    let out = tempfile::tempdir().unwrap();
    let now = DateTime::from_timestamp(1_792_972_800, 0).unwrap();
    let writer = SnapshotWriter::new(out.path(), SigningKey::from_bytes(&[7; 32]));
    let report = SnapshotExport::run(&index, &network, now, &writer).unwrap();
    assert_eq!((report.ranges, report.written, report.missing_rows), (3, 3, 0));
}

/// If a later range already has a row whose `epoch_end` disagrees with the epoch rule, a fill
/// pass rewrites it instead of skipping it.
#[tokio::test]
async fn fill_pass_repairs_existing_row_with_mismatched_epoch_end() {
    let dir = tempfile::tempdir().unwrap();
    let network = Network::Mainnet;
    let index = open_mainnet(&dir);
    let records = empty_records(3_010);
    ztreamer_index::test_utils::populate(&index, &records, Some(2_999));

    let filler = filler(&index).await;
    filler.pass(None).await.unwrap();

    // Flip `epoch_end` on range 2,000 so it disagrees with the rule (`false` for 3 empty ranges).
    let mut bad = range_meta_row(&index, 2_000);
    bad.entry.epoch_end = true;
    index.put_range_meta(2_000, &bad).unwrap();

    filler.pass(None).await.unwrap();
    assert!(!range_meta_row(&index, 2_000).entry.epoch_end);

    let out = tempfile::tempdir().unwrap();
    let now = DateTime::from_timestamp(1_792_972_800, 0).unwrap();
    let writer = SnapshotWriter::new(out.path(), SigningKey::from_bytes(&[7; 32]));
    let report = SnapshotExport::run(&index, &network, now, &writer).unwrap();
    assert_eq!((report.ranges, report.written, report.missing_rows), (3, 3, 0));
}

#[test]
fn an_epoch_closes_at_one_million_commitments() {
    let sizes = |sapling, orchard| TreeSizes { sapling, orchard, ironwood: 0 };
    let mut epoch = Epoch::default();
    assert!(!epoch.closes_at(sizes(999_999, 0)));
    assert!(epoch.closes_at(sizes(500_000, 500_000)));
    epoch.advance(true, sizes(1_000_000, 0));
    assert_eq!(epoch, Epoch { ranges: 0, start_commitments: 1_000_000 });
    epoch.advance(false, sizes(1_000_010, 0));
    assert!(!epoch.closes_at(sizes(1_999_999, 0)));
    assert!(epoch.closes_at(sizes(2_000_000, 0)));
}

#[tokio::test]
async fn missing_subtree_stops_the_verified_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    let records = ztreamer_chain::test_utils::mixed_records(5_000);
    ztreamer_index::test_utils::populate(&index, &records, Some(4_999));
    let filler = filler(&index).await;
    assert!(matches!(filler.pass(None).await, Err(FillError::Subtrees { start: 4_000 })));
    assert_eq!(index.latest().unwrap().range_meta_filled_through().unwrap(), Some(3_999));
}

#[tokio::test]
async fn subtree_span_checks_indexes_and_heights_and_repairs_old_counts() {
    let span = SubtreeSpan::between(65_535, 65_536).unwrap();
    let node = Pool::Sapling.read_node(vec![1; 32].try_into().unwrap()).unwrap();
    let heights = block::Height(0)..=block::Height(999);
    let response = |index, height| {
        let data =
            zakura_chain::subtree::NoteCommitmentSubtreeData::new(block::Height(height), node);
        Subtrees::from([(NoteCommitmentSubtreeIndex(index), data)])
    };
    let roots = |answer| span.roots(answer, &heights, std::convert::identity);
    assert!(roots(response(1, 999)).is_err());
    assert!(roots(response(0, 1_000)).is_err());
    let root = roots(response(0, 999)).unwrap().next().unwrap();

    // A restart must also check rows that have already been marked verified.
    let dir = tempfile::tempdir().unwrap();
    let index = open(&dir);
    ztreamer_index::test_utils::populate(&index, &empty_records(1_000), Some(999));
    let filler = filler(&index).await;
    filler.pass(None).await.unwrap();
    let mut row = range_meta_row(&index, 0);
    row.entry.subtree_roots.push(root);
    index.put_range_meta(0, &row).unwrap();
    assert!(published_row(&index.latest().unwrap(), 0).unwrap().is_none());
    filler.pass(None).await.unwrap();
    let snapshot = index.latest().unwrap();
    assert!(published_row(&snapshot, 0).unwrap().unwrap().entry.subtree_roots.is_empty());
    assert_eq!(published_prefix(&snapshot, |_| {}).unwrap(), Some(999));
}

#[test]
fn subtree_span_covers_the_subtrees_that_complete() {
    let span = |before, after| {
        SubtreeSpan::between(before, after).map(|span| (span.first.0, span.count.0))
    };
    assert_eq!(span(0, 65_535), None);
    assert_eq!(span(65_535, 65_536), Some((0, 1)));
    assert_eq!(span(65_536, 131_071), None);
    assert_eq!(span(10, 200_000), Some((0, 3)));
}

#[tokio::test]
async fn failed_repair_hides_an_incomplete_row_from_listing_and_export() {
    let dir = tempfile::tempdir().unwrap();
    let network = Network::Mainnet;
    let index = open_mainnet(&dir);
    let records = ztreamer_chain::test_utils::mixed_records(5_000);
    let initial = ztreamer_index::test_utils::populate(&index, &records, Some(4_999));
    let filler = filler(&index).await;
    assert!(matches!(filler.pass(None).await, Err(FillError::Subtrees { start: 4_000 })));
    // Model an old row written by a filler that accepted an empty subtree reply.
    let mut row = range_meta_row(&index, 3_000);
    let read = RangeRead::read(&index, 4_000, Some(row.entry.end_hash)).unwrap();
    row.entry.start_height = read.start;
    row.entry.end_height = read.last.height;
    row.entry.end_tree_sizes = read.last.end_tree_sizes;
    row.entry.end_hash = read.last.hash;
    row.entry.blob_len = read.blob_len;
    row.entry.blob_digest = read.blob_digest;
    row.attested.as_mut().unwrap().end_hash = read.last.hash;
    assert!(row.entry.subtree_roots.is_empty());
    assert_eq!(row.state, VerifyState::Verified);
    index.put_range_meta(4_000, &row).unwrap();
    assert!(matches!(filler.pass(None).await, Err(FillError::Subtrees { start: 4_000 })));
    let (_sender, snapshots) = watch::channel(ServingSnapshot::from(initial));
    let service = ReplicatorService::new(Arc::clone(&index), snapshots, &network);
    let mut rows = service
        .list_ranges(Request::new(ListRangesRequest { from_start_height: 4_000 }))
        .await
        .unwrap()
        .into_inner();
    assert!(rows.next().await.is_none());
    let info = service.get_export_info(Request::new(ProtoEmpty {})).await.unwrap().into_inner();
    assert_eq!(info.filled_through, Some(3_999));
    let request = ztreamer_protocol::replicate::GetRangeRequest { start_height: 4_000, offset: 0 };
    assert_eq!(
        service.get_range(Request::new(request)).await.err().unwrap().code(),
        tonic::Code::NotFound
    );
    let out = tempfile::tempdir().unwrap();
    let now = DateTime::from_timestamp(1_792_972_800, 0).unwrap();
    let writer = SnapshotWriter::new(out.path(), SigningKey::from_bytes(&[7; 32]));
    let report = SnapshotExport::run(&index, &network, now, &writer).unwrap();
    assert_eq!((report.ranges, report.missing_rows), (4, 1));
}
