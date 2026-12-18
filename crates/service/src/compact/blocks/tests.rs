use super::*;
use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use prost::Message as _;
use tokio::sync::watch;
use tonic::Request;
use zakura_chain::{block::Block, orchard, sapling, serialization::ZcashDeserializeInto as _};
use zakura_test::vectors::BLOCK_MAINNET_1687121_BYTES;
use ztreamer_backend::TreeState;
use ztreamer_chain::{
    codec::{CompactBlockRecord, TreeSizes},
    parser::parse_block,
    test_utils::grow_chain,
    types::RawIndexBlock,
};
use ztreamer_index::{index::BlockId, ingest::OrderedBuilder};
use ztreamer_protocol::{
    EncodedBlockFrame, EncodedBlockFrameStream, GRPC_FRAME_PREFIX_LEN,
    wire::compact_tx_streamer_server::CompactTxStreamer,
};
use ztreamer_sync::head::Readiness;

use crate::{
    compact::{DEFAULT_MAX_CONCURRENT_RANGES, RANGE_ADMISSION_TIMEOUT},
    test_utils::{EmptyChain, EphemeralService, NodeBlocks, hash, parsed, range, record},
};

#[derive(Clone, Copy, Debug)]
enum RangeMode {
    Encoded,
    Framed,
}

const RANGE_MODES: [RangeMode; 2] = [RangeMode::Encoded, RangeMode::Framed];

struct DecodedFrameStream {
    frames: EncodedBlockFrameStream,
    buffered: VecDeque<proto::CompactBlock>,
}

impl tokio_stream::Stream for DecodedFrameStream {
    type Item = Result<proto::CompactBlock, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(block) = self.buffered.pop_front() {
                return Poll::Ready(Some(Ok(block)));
            }
            match self.frames.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Ready(Some(Err(status))) => return Poll::Ready(Some(Err(status))),
                Poll::Ready(Some(Ok(frame))) => {
                    self.buffered.extend(decode_frame_blocks(&frame));
                }
            }
        }
    }
}

fn decode_frame_blocks(frame: &EncodedBlockFrame) -> Vec<proto::CompactBlock> {
    let mut blocks = Vec::new();
    let mut rest = frame.as_bytes();
    while !rest.is_empty() {
        assert_eq!(rest[0], 0, "expected uncompressed gRPC frame prefix");
        let len = u32::from_be_bytes(rest[1..GRPC_FRAME_PREFIX_LEN].try_into().unwrap()) as usize;
        rest = &rest[GRPC_FRAME_PREFIX_LEN..];
        blocks.push(proto::CompactBlock::decode(&rest[..len]).unwrap());
        rest = &rest[len..];
    }
    blocks
}

async fn open_range_stream(
    service: &CompactService,
    req: proto::BlockRange,
    mode: RangeMode,
) -> Result<RpcStream<proto::CompactBlock>, Status> {
    match mode {
        RangeMode::Encoded => Ok(Box::pin(
            service
                .encoded_range(req, false)
                .await?
                .map(|block| block.map(|block| block.into_decoded().unwrap())),
        )),
        RangeMode::Framed => {
            let EncodedRangeFrames::Frames(response) =
                service.encoded_range_frames(Request::new(req), false).await?
            else {
                panic!("expected fast-path frames for shielded range");
            };
            Ok(Box::pin(DecodedFrameStream {
                frames: response.into_inner(),
                buffered: VecDeque::new(),
            }))
        }
    }
}

#[tokio::test]
async fn streams_cross_range_descending_and_fetches_transparent_data() {
    let ctx = EphemeralService::sealed_through(1_005).await;
    assert_eq!(
        ctx.follower.readiness(),
        Readiness { historical: true, tip: false, recovering: false, source_error: None }
    );
    let descending = range(1_002, 998);
    let mut stream =
        ctx.service.get_block_range(Request::new(descending.clone())).await.unwrap().into_inner();
    let mut heights = Vec::new();
    while let Some(block) = stream.next().await {
        heights.push(block.unwrap().into_decoded().unwrap().height);
    }
    assert_eq!(heights, [1_002, 1_001, 1_000, 999, 998]);

    ctx.follower.publish_head(ctx.state, vec![record(1_006), record(1_007)]).unwrap();
    assert!(ctx.follower.readiness().tip);
    let mut stream =
        ctx.service.get_block_range(Request::new(range(1_004, 1_007))).await.unwrap().into_inner();
    let mut heights = Vec::new();
    while let Some(block) = stream.next().await {
        heights.push(block.unwrap().into_decoded().unwrap().height);
    }
    assert_eq!(heights, [1_004, 1_005, 1_006, 1_007]);

    let recovery_range = range(1_004, 1_007);
    let mut pinned = ctx
        .service
        .get_block_range(Request::new(recovery_range.clone()))
        .await
        .unwrap()
        .into_inner();
    ctx.follower.begin_recovery();
    assert_eq!(
        ctx.service.get_block_range(Request::new(recovery_range)).await.err().unwrap().code(),
        tonic::Code::Unavailable
    );
    let mut heights = Vec::new();
    while let Some(block) = pinned.next().await {
        heights.push(block.unwrap().into_decoded().unwrap().height);
    }
    assert_eq!(heights, [1_004, 1_005, 1_006, 1_007]);
    ctx.follower.publish_head(ctx.state, vec![record(1_006), record(1_007)]).unwrap();
    ctx.follower.mark_source_failure("offline".to_owned(), Duration::ZERO);
    assert!(!ctx.follower.readiness().tip);
    assert_eq!(
        ctx.service
            .get_latest_block(Request::new(proto::ChainSpec::default()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );
    assert!(
        ctx.service
            .get_block(Request::new(proto::BlockId { height: 1_000, hash: Vec::new() }))
            .await
            .is_ok()
    );
    assert_eq!(
        ctx.service
            .get_transaction(Request::new(proto::TxFilter {
                hash: vec![0; 32],
                ..Default::default()
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable
    );

    // The backend has no block, so each transparent fetch fails. The stream ends at the first
    // error.
    let mut transparent = descending;
    transparent.pool_types = vec![proto::PoolType::Transparent as i32];
    let mut stream =
        ctx.service.get_block_range(Request::new(transparent)).await.unwrap().into_inner();
    assert_eq!(stream.next().await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);
    assert!(stream.next().await.is_none());
    assert_eq!(
        CompactTxStreamer::send_transaction(
            &ctx.service,
            Request::new(proto::RawTransaction::default()),
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        CompactTxStreamer::get_mempool_tx(
            &ctx.service,
            Request::new(proto::GetMempoolTxRequest {
                pool_types: vec![proto::PoolType::Transparent as i32],
                ..Default::default()
            }),
        )
        .await
        .err()
        .unwrap()
        .code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        CompactTxStreamer::get_mempool_tx(
            &ctx.service,
            Request::new(proto::GetMempoolTxRequest::default()),
        )
        .await
        .err()
        .unwrap()
        .code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        CompactTxStreamer::get_mempool_stream(&ctx.service, Request::new(proto::Empty {}),)
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unavailable
    );

    // A service on its own snapshot channel, so that the test can set any visible tip.
    let (snapshots, receiver) = watch::channel(ctx.follower.snapshot());
    let service =
        CompactService::with_backend(Arc::clone(&ctx.index), receiver, "main", EmptyChain)
            .with_node_version(EmptyChain::node_version());
    snapshots.send_modify(|snapshot| {
        snapshot.visible_tip = Some(BlockId::new(3_464_754, block::Hash([0; 32])));
    });
    let info = service.lightd_info();
    assert_eq!(info.sapling_activation_height, 419_200);
    assert_eq!(info.consensus_branch_id, "37a5165b");
    assert_eq!(info.block_height, 3_464_754);
    assert_eq!(info.lightwallet_protocol_version, "v0.7.0-pq.1");
    assert!(!info.pq_compact_support);
    assert!(!info.zcashd_build.is_empty());
    assert!(!info.zcashd_subversion.is_empty());
}

#[tokio::test]
async fn range_admission_is_shared_and_releases_on_drop() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;
        let clone = ctx.service.clone();
        let mut streams = Vec::new();
        for _ in 0..DEFAULT_MAX_CONCURRENT_RANGES.get() {
            streams.push(open_range_stream(&ctx.service, range(0, 200), mode).await.unwrap());
        }
        // Poll once to prove the limit applies across service clones.
        let waiting = open_range_stream(&clone, range(0, 200), mode);
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(std::future::Future::poll(waiting.as_mut(), cx).is_pending())
            })
            .await,
            "{mode:?}"
        );
        drop(streams.pop());
        let mut admitted = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("dropping a response frees a slot")
            .unwrap();
        let mut count = 0;
        while let Some(block) = admitted.next().await {
            block.unwrap();
            count += 1;
        }
        assert_eq!(count, 201, "{mode:?}");
        drop(admitted);
        let _next_stream = tokio::time::timeout(
            Duration::from_secs(1),
            open_range_stream(&ctx.service, range(0, 0), mode),
        )
        .await
        .expect("completed response frees a slot")
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_range_limit_fails_with_unavailable_after_the_admission_timeout() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;
        let service = ctx.service.with_max_concurrent_ranges(NonZeroUsize::new(1));
        let _held = open_range_stream(&service, range(0, 200), mode).await.unwrap();

        let started = tokio::time::Instant::now();
        let error = open_range_stream(&service, range(0, 200), mode).await.err().unwrap();
        assert_eq!(started.elapsed(), RANGE_ADMISSION_TIMEOUT, "{mode:?}");
        assert_eq!(error.code(), tonic::Code::Unavailable, "{mode:?}");
    }
}

#[tokio::test]
async fn range_stream_survives_a_durable_advance_mid_flight() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;

        let mut stream = open_range_stream(&ctx.service, range(0, 200), mode).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().height, 0, "{mode:?}");

        // A durable advance lands under the stream.
        let mut builder = OrderedBuilder::new(ctx.state, 1024 * 1024).unwrap();
        for height in 201..=205 {
            builder.push(parsed(height)).unwrap();
        }
        let batch = builder
            .build_batch(Some(205), Some(205), 1024 * 1024)
            .unwrap()
            .expect("the builder holds five blocks");
        let advanced = ctx.index.write(batch).unwrap();
        assert_eq!(advanced.generation(), ctx.state.generation() + 1);

        let mut heights = vec![0];
        while let Some(block) = stream.next().await {
            heights.push(block.unwrap().height);
        }
        assert_eq!(heights, (0..=200).collect::<Vec<_>>(), "{mode:?}");
    }
}

#[tokio::test]
async fn range_stream_refuses_a_reorg_it_cannot_chain_onto() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;

        let mut stream = open_range_stream(&ctx.service, range(0, 200), mode).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().height, 0, "{mode:?}");

        // A competing chain replaces everything above 30; the next unread chunk cannot chain onto
        // the previously buffered chunk.
        let fork_hash = |height: u32| {
            let mut digest = hash(height);
            digest.0[31] = 0xff;
            digest
        };
        let fork: Vec<CompactBlockRecord> = (31..=205)
            .map(|height| {
                let mut forked = record(height);
                forked.hash = fork_hash(height);
                if height > 31 {
                    forked.previous_hash = fork_hash(height - 1);
                }
                forked
            })
            .collect();
        ctx.index
            .replace_mutable_suffix(ctx.state.generation(), BlockId::new(30, hash(30)), fork, None)
            .unwrap();

        let mut heights = vec![0];
        let mut refusal = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(block) => heights.push(block.height),
                Err(status) => {
                    refusal = Some(status);
                    break;
                }
            }
        }
        let expected_prefix = match mode {
            RangeMode::Encoded => 64,
            // Empty records are ~100 bytes each, so the 8 KiB opening frame buffers two 64-block
            // chunks before yielding height 0.
            RangeMode::Framed => 128,
        };
        assert_eq!(heights, (0..expected_prefix).collect::<Vec<_>>(), "{mode:?}");
        assert_eq!(
            refusal.expect("the boundary is refused").code(),
            tonic::Code::Unavailable,
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn descending_range_stream_refuses_a_reorg_it_cannot_chain_onto() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;

        let mut stream = open_range_stream(&ctx.service, range(200, 0), mode).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().height, 200, "{mode:?}");

        // Replace everything above 30 with a competing fork; descending chunks reaching the
        // unread suffix below the opening buffer cannot link onto the prior block's parent hash.
        let fork_hash = |height: u32| {
            let mut digest = hash(height);
            digest.0[31] = 0xfe;
            digest
        };
        let fork: Vec<CompactBlockRecord> = (31..=205)
            .map(|height| {
                let mut forked = record(height);
                forked.hash = fork_hash(height);
                if height > 31 {
                    forked.previous_hash = fork_hash(height - 1);
                }
                forked
            })
            .collect();
        ctx.index
            .replace_mutable_suffix(ctx.state.generation(), BlockId::new(30, hash(30)), fork, None)
            .unwrap();

        let mut heights = vec![200];
        let mut refusal = None;
        while let Some(item) = stream.next().await {
            match item {
                Ok(block) => heights.push(block.height),
                Err(status) => {
                    refusal = Some(status);
                    break;
                }
            }
        }
        assert!(heights.len() < 201, "{mode:?}: delivered all blocks despite reorg");
        assert_eq!(
            refusal.expect("descending reorg boundary must be refused").code(),
            tonic::Code::Unavailable,
            "{mode:?}"
        );
    }
}

#[tokio::test]
async fn descending_range_from_the_volatile_head_survives_an_advance() {
    for mode in RANGE_MODES {
        let ctx = EphemeralService::sealed_through(200).await;
        ctx.follower.publish_head(ctx.state, vec![record(201), record(202)]).unwrap();

        // The first chunk is volatile, the rest is durable and read after an advance.
        let mut stream = open_range_stream(&ctx.service, range(202, 0), mode).await.unwrap();
        assert_eq!(stream.next().await.unwrap().unwrap().height, 202, "{mode:?}");
        let mut builder = OrderedBuilder::new(ctx.state, 1024 * 1024).unwrap();
        for height in 201..=205 {
            builder.push(parsed(height)).unwrap();
        }
        let batch = builder
            .build_batch(Some(205), Some(205), 1024 * 1024)
            .unwrap()
            .expect("the builder holds five blocks");
        ctx.index.write(batch).unwrap();

        let mut heights = vec![202];
        while let Some(block) = stream.next().await {
            heights.push(block.unwrap().height);
        }
        assert_eq!(heights, (0..=202).rev().collect::<Vec<_>>(), "{mode:?}");
    }
}

/// A chain of six blocks. Blocks 4 and 5 hold the transactions of mainnet block 1,687,121 after
/// their own coinbase. Returns the blocks, the records that the index makes of them, and the
/// tree state after block 5.
fn shielded_chain() -> (Vec<Arc<Block>>, Vec<CompactBlockRecord>, TreeState) {
    let mut chain = Vec::new();
    grow_chain(&mut chain, 5, 0);
    let shielded: Block = BLOCK_MAINNET_1687121_BYTES.zcash_deserialize_into().unwrap();
    // A block hash covers only the header, so the extra transactions keep the chain linked.
    for block in &mut chain[4..] {
        block.transactions.extend(shielded.transactions[1..].iter().cloned());
    }
    let mut sizes = TreeSizes::default();
    let records: Vec<_> = chain
        .iter()
        .map(|block| {
            let raw = RawIndexBlock::try_from(block).unwrap();
            let record = parse_block(&raw).unwrap().into_record(sizes).unwrap();
            sizes = record.end_tree_sizes;
            record
        })
        .collect();
    assert!(sizes.sapling > 0 && sizes.orchard > 0 && sizes.ironwood == 0, "{sizes:?}");
    let sapling_leaf = sapling::tree::NoteCommitmentUpdate::from_bytes(&[1; 32]).unwrap();
    let sapling: sapling::tree::NoteCommitmentTree =
        vec![sapling_leaf; sizes.sapling as usize].into();
    let orchard: orchard::tree::NoteCommitmentTree =
        vec![orchard::tree::NoteCommitmentUpdate::from(1); sizes.orchard as usize].into();
    let trees = TreeState {
        sapling: Some(Arc::new(sapling)),
        orchard: Some(Arc::new(orchard)),
        ironwood: None,
    };
    (chain.into_iter().map(Arc::new).collect(), records, trees)
}

fn at_height(height: u32) -> Request<proto::BlockId> {
    Request::new(proto::BlockId { height: u64::from(height), hash: Vec::new() })
}

#[tokio::test]
async fn block_above_the_tip_comes_from_the_node_as_the_index_serves_it() {
    let (chain, records, trees) = shielded_chain();
    let node = NodeBlocks::default().with_block(Arc::clone(&chain[5]), trees);
    let ctx = EphemeralService::with_backend(&records[..5], None, node).await;
    let indexed = EphemeralService::with_records(&records, None).await;

    let block = ctx.service.get_block(at_height(5)).await.unwrap().into_inner();
    let expected = indexed.service.get_block(at_height(5)).await.unwrap().into_inner();
    assert_eq!(block.to_bytes(), expected.to_bytes());

    // The node has no block 6. A hash outside the index does not reach the node.
    assert_eq!(
        ctx.service.get_block(at_height(6)).await.unwrap_err().code(),
        tonic::Code::OutOfRange
    );
    let by_hash = proto::BlockId { height: 0, hash: chain[5].hash().0.to_vec() };
    assert_eq!(
        ctx.service.get_block(Request::new(by_hash)).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
async fn pq_transparent_pool_type_is_unimplemented_on_range_and_mempool_and_stripped_on_nullifiers()
{
    let ctx = EphemeralService::sealed_through(10).await;
    assert!(!ctx.service.lightd_info().pq_compact_support);
    assert_eq!(ctx.service.lightd_info().lightwallet_protocol_version, "v0.7.0-pq.1");

    // GetBlockRange rejects PQ_TRANSPARENT with Unimplemented, and invalid/unknown values with
    // InvalidArgument (even when combined with PQ_TRANSPARENT).
    for pools in [
        vec![proto::PoolType::PqTransparent as i32],
        vec![proto::PoolType::Orchard as i32, proto::PoolType::PqTransparent as i32],
    ] {
        let mut req = range(0, 5);
        req.pool_types = pools;
        assert_eq!(
            ctx.service.get_block_range(Request::new(req)).await.err().unwrap().code(),
            tonic::Code::Unimplemented
        );
    }
    for pools in [
        vec![proto::PoolType::Invalid as i32],
        vec![99],
        vec![proto::PoolType::PqTransparent as i32, proto::PoolType::Invalid as i32],
        vec![proto::PoolType::PqTransparent as i32, 99],
    ] {
        let mut req = range(0, 5);
        req.pool_types = pools;
        assert_eq!(
            ctx.service.get_block_range(Request::new(req)).await.err().unwrap().code(),
            tonic::Code::InvalidArgument
        );
    }

    // GetMempoolTx rejects PQ_TRANSPARENT with Unimplemented before querying the backend.
    assert_eq!(
        CompactTxStreamer::get_mempool_tx(
            &ctx.service,
            Request::new(proto::GetMempoolTxRequest {
                pool_types: vec![proto::PoolType::PqTransparent as i32],
                ..Default::default()
            }),
        )
        .await
        .err()
        .unwrap()
        .code(),
        tonic::Code::Unimplemented
    );
    for invalid in [proto::PoolType::Invalid as i32, 99] {
        assert_eq!(
            CompactTxStreamer::get_mempool_tx(
                &ctx.service,
                Request::new(proto::GetMempoolTxRequest {
                    pool_types: vec![proto::PoolType::PqTransparent as i32, invalid],
                    ..Default::default()
                }),
            )
            .await
            .err()
            .unwrap()
            .code(),
            tonic::Code::InvalidArgument
        );
    }

    // GetBlockRangeNullifiers strips TRANSPARENT and PQ_TRANSPARENT and succeeds without
    // touching the backend, matching the default shielded nullifier response.
    let baseline: Vec<Vec<u8>> = ctx
        .service
        .get_block_range_nullifiers(Request::new(range(0, 5)))
        .await
        .unwrap()
        .into_inner()
        .map(|block| block.unwrap().to_bytes().to_vec())
        .collect()
        .await;
    for pools in [
        vec![proto::PoolType::Transparent as i32],
        vec![proto::PoolType::PqTransparent as i32],
        vec![proto::PoolType::Transparent as i32, proto::PoolType::PqTransparent as i32],
    ] {
        let mut req = range(0, 5);
        req.pool_types = pools.clone();
        let actual: Vec<Vec<u8>> = ctx
            .service
            .get_block_range_nullifiers(Request::new(req))
            .await
            .unwrap()
            .into_inner()
            .map(|block| block.unwrap().to_bytes().to_vec())
            .collect()
            .await;
        assert_eq!(actual, baseline, "{pools:?}");
    }

    let mut orchard_only_req = range(0, 5);
    orchard_only_req.pool_types = vec![proto::PoolType::Orchard as i32];
    let orchard_baseline: Vec<Vec<u8>> = ctx
        .service
        .get_block_range_nullifiers(Request::new(orchard_only_req))
        .await
        .unwrap()
        .into_inner()
        .map(|block| block.unwrap().to_bytes().to_vec())
        .collect()
        .await;
    let mut mixed_req = range(0, 5);
    mixed_req.pool_types = vec![
        proto::PoolType::Transparent as i32,
        proto::PoolType::PqTransparent as i32,
        proto::PoolType::Orchard as i32,
    ];
    let mixed_actual: Vec<Vec<u8>> = ctx
        .service
        .get_block_range_nullifiers(Request::new(mixed_req))
        .await
        .unwrap()
        .into_inner()
        .map(|block| block.unwrap().to_bytes().to_vec())
        .collect()
        .await;
    assert_eq!(mixed_actual, orchard_baseline);

    // GetBlockRangeNullifiers still rejects invalid/unknown pool types.
    for invalid in [proto::PoolType::Invalid as i32, 99] {
        let mut req = range(0, 5);
        req.pool_types = vec![proto::PoolType::PqTransparent as i32, invalid];
        assert_eq!(
            ctx.service.get_block_range_nullifiers(Request::new(req)).await.err().unwrap().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[tokio::test]
async fn pq_compact_support_serves_on_demand_pq_data_from_nu8_onward() {
    use std::{
        collections::{BTreeMap, HashMap, HashSet},
        ops::RangeInclusive,
        sync::Mutex,
    };

    use sapling_crypto::Node as SaplingNode;
    use zakura_chain::{
        amount::{Amount, NegativeAllowed, NonNegative},
        ironwood,
        parameters::{
            Network, NetworkUpgrade,
            testnet::{ConfiguredActivationHeights, RegtestParameters},
        },
        serialization::ZcashSerialize as _,
        subtree::NoteCommitmentSubtreeIndex,
        transaction::{
            self, LockTime, Transaction, UnminedTx,
            v7::{V7Fields, ValueDeltas},
        },
        transparent,
    };
    use ztreamer_backend::{
        AddressUtxo, BackendError, MinedTransaction, StandardFee, Submission, Subtrees,
        TransparentAddress,
    };

    struct PqChainBackend {
        network: Network,
        blocks_by_hash: HashMap<block::Hash, BlockHandle>,
        blocks_by_height: BTreeMap<block::Height, (BlockHandle, TreeState)>,
        mempool: Vec<UnminedTx>,
        fetched_hashes: Arc<Mutex<Vec<block::Hash>>>,
    }

    #[tonic::async_trait]
    impl StateBackend for PqChainBackend {
        fn network(&self) -> Network {
            self.network.clone()
        }
        async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
            Ok(self.blocks_by_height.keys().next_back().copied())
        }
        async fn block(&self, hash: block::Hash) -> Result<Option<BlockHandle>, BackendError> {
            self.fetched_hashes.lock().unwrap().push(hash);
            Ok(self.blocks_by_hash.get(&hash).cloned())
        }
        async fn block_at_height(
            &self,
            height: block::Height,
        ) -> Result<Option<BlockHandle>, BackendError> {
            Ok(self.blocks_by_height.get(&height).map(|(block, _)| block.clone()))
        }
        async fn transaction(
            &self,
            _hash: transaction::Hash,
        ) -> Result<Option<MinedTransaction>, BackendError> {
            Ok(None)
        }
        async fn tree_state(&self, hash: block::Hash) -> Result<TreeState, BackendError> {
            Ok(self
                .blocks_by_height
                .values()
                .find(|(block, _)| block.hash() == hash)
                .map(|(_, trees)| trees.clone())
                .unwrap_or_default())
        }
        async fn sapling_subtrees(
            &self,
            start: NoteCommitmentSubtreeIndex,
            limit: Option<NoteCommitmentSubtreeIndex>,
        ) -> Result<Subtrees<SaplingNode>, BackendError> {
            EmptyChain.sapling_subtrees(start, limit).await
        }
        async fn orchard_subtrees(
            &self,
            start: NoteCommitmentSubtreeIndex,
            limit: Option<NoteCommitmentSubtreeIndex>,
        ) -> Result<Subtrees<orchard::tree::Node>, BackendError> {
            EmptyChain.orchard_subtrees(start, limit).await
        }
        async fn ironwood_subtrees(
            &self,
            start: NoteCommitmentSubtreeIndex,
            limit: Option<NoteCommitmentSubtreeIndex>,
        ) -> Result<Subtrees<ironwood::tree::Node>, BackendError> {
            EmptyChain.ironwood_subtrees(start, limit).await
        }
        async fn address_transaction_ids(
            &self,
            address: TransparentAddress,
            heights: RangeInclusive<block::Height>,
        ) -> Result<Vec<transaction::Hash>, BackendError> {
            EmptyChain.address_transaction_ids(address, heights).await
        }
        async fn address_balance(
            &self,
            addresses: HashSet<TransparentAddress>,
        ) -> Result<Amount<NonNegative>, BackendError> {
            EmptyChain.address_balance(addresses).await
        }
        async fn address_utxos(
            &self,
            addresses: HashSet<TransparentAddress>,
        ) -> Result<Vec<AddressUtxo>, BackendError> {
            EmptyChain.address_utxos(addresses).await
        }
        async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError> {
            Ok(self.mempool.clone())
        }
        async fn submit_transaction(
            &self,
            transaction: Transaction,
        ) -> Result<Submission, BackendError> {
            EmptyChain.submit_transaction(transaction).await
        }
        async fn standard_fee(&self) -> Result<StandardFee, BackendError> {
            EmptyChain.standard_fee().await
        }
    }

    let make_pq_tx = |prevout_byte: u8, commitment_byte: u8, value: u64, fee: i64| {
        Arc::new(Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: block::Height(0),
            inputs: vec![transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: transaction::Hash([prevout_byte ^ 0xff; 32]),
                    index: 0,
                },
                unlock_script: transparent::Script::new(&[0x51]),
                sequence: u32::MAX,
            }],
            outputs: vec![transparent::Output {
                value: 1_000_u64.try_into().unwrap(),
                lock_script: transparent::Script::new(&[0x51]),
            }],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: Amount::<NegativeAllowed>::try_from(fee).unwrap(),
                    fee: Amount::<NegativeAllowed>::try_from(-fee).unwrap(),
                    ..ValueDeltas::default()
                },
                pq_inputs: vec![transparent::PqInput {
                    outpoint: transparent::OutPoint {
                        hash: transaction::Hash([prevout_byte; 32]),
                        index: 2,
                    },
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[0x01]),
                }],
                pq_outputs: vec![transparent::PqOutput {
                    value: value.try_into().unwrap(),
                    lock: transparent::PqLock {
                        parameters: transparent::PqParameters::Bonsai,
                        commitment: [commitment_byte; transparent::PQ_COMMITMENT_BYTES],
                    },
                }],
                ..V7Fields::default()
            }),
        })
    };

    let mut chain = Vec::new();
    grow_chain(&mut chain, 5, 0);
    let tx_h3 = make_pq_tx(0x31, 0x32, 30_000, 10_000);
    let tx_h4 = make_pq_tx(0x41, 0x42, 40_000, 15_000);
    let tx_h5 = make_pq_tx(0x51, 0x52, 50_000, 20_000);
    let tx_mempool = make_pq_tx(0x61, 0x62, 60_000, 25_000);
    chain[3].transactions.push(Arc::clone(&tx_h3));
    chain[4].transactions.push(Arc::clone(&tx_h4));
    chain[5].transactions.push(Arc::clone(&tx_h5));

    let chain: Vec<Arc<Block>> = chain.into_iter().map(Arc::new).collect();
    let records: Vec<CompactBlockRecord> = chain
        .iter()
        .map(|block| {
            let raw = RawIndexBlock::try_from(block.as_ref()).unwrap();
            parse_block(&raw).unwrap().into_record(TreeSizes::default()).unwrap()
        })
        .collect();

    // NU8 activates at height 3 on this regtest network; blocks 0..=4 are indexed, 5 is above tip.
    let network = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            overwinter: Some(1),
            sapling: Some(1),
            blossom: Some(1),
            heartwood: Some(1),
            canopy: Some(1),
            nu5: Some(1),
            nu6: Some(1),
            nu6_1: Some(1),
            nu6_2: Some(1),
            nu6_3: Some(1),
            nu7: Some(2),
            nu8: Some(3),
            ..Default::default()
        },
        ..Default::default()
    });
    let fetched_hashes = Arc::new(Mutex::new(Vec::new()));
    let backend = PqChainBackend {
        network,
        blocks_by_hash: chain
            .iter()
            .map(|block| (block.hash(), BlockHandle::from(Arc::clone(block))))
            .collect(),
        blocks_by_height: chain
            .iter()
            .enumerate()
            .map(|(height, block)| {
                (
                    block::Height(height as u32),
                    (BlockHandle::from(Arc::clone(block)), TreeState::default()),
                )
            })
            .collect(),
        mempool: vec![UnminedTx::from(Arc::clone(&tx_mempool))],
        fetched_hashes: Arc::clone(&fetched_hashes),
    };

    let ctx = EphemeralService::with_backend(&records[..5], None, backend).await;
    let enabled = ctx.service.clone().with_pq_compact_support(true);
    let disabled = ctx.service.clone();

    assert!(enabled.lightd_info().pq_compact_support);
    assert!(!disabled.lightd_info().pq_compact_support);

    // Pre-NU8 GetBlock does not touch backend.block(hash).
    let pre_nu8 =
        enabled.get_block(at_height(2)).await.unwrap().into_inner().into_decoded().unwrap();
    assert!(pre_nu8.vtx.is_empty());
    assert!(fetched_hashes.lock().unwrap().is_empty());

    // Indexed post-NU8 GetBlock (by height and by hash) overlays pqVin/pqVout on demand.
    for request in
        [at_height(3), Request::new(proto::BlockId { height: 0, hash: chain[3].hash().0.to_vec() })]
    {
        fetched_hashes.lock().unwrap().clear();
        let block = enabled.get_block(request).await.unwrap().into_inner().into_decoded().unwrap();
        assert_eq!(fetched_hashes.lock().unwrap().as_slice(), &[chain[3].hash()]);
        assert_eq!(block.vtx.len(), 1);
        assert_eq!(
            block.vtx[0],
            proto::CompactTx {
                index: 1,
                txid: tx_h3.hash().0.to_vec(),
                fee: 10_000,
                pq_vin: vec![proto::CompactTxIn { prevout_txid: vec![0x31; 32], prevout_index: 2 }],
                pq_vout: vec![proto::CompactPqTxOut {
                    value: 30_000,
                    format: 0,
                    scheme: 1,
                    commitment: vec![0x32; 32],
                    index: 1,
                }],
                ..Default::default()
            }
        );
    }

    // Above-tip post-NU8 GetBlock overlays pqVin/pqVout directly from the node block without a
    // second backend.block(hash) call.
    fetched_hashes.lock().unwrap().clear();
    let above_tip =
        enabled.get_block(at_height(5)).await.unwrap().into_inner().into_decoded().unwrap();
    assert!(fetched_hashes.lock().unwrap().is_empty());
    assert_eq!(above_tip.vtx.len(), 1);
    assert_eq!(above_tip.vtx[0].txid, tx_h5.hash().0.to_vec());
    assert_eq!(above_tip.vtx[0].fee, 20_000);
    assert_eq!(above_tip.vtx[0].pq_vout[0].index, 1);
    assert_eq!(above_tip.vtx[0].pq_vout[0].value, 50_000);

    // GetBlockNullifiers and disabled GetBlock never fetch full blocks or attach PQ data.
    fetched_hashes.lock().unwrap().clear();
    let nullifiers_block = enabled
        .get_block_nullifiers(at_height(3))
        .await
        .unwrap()
        .into_inner()
        .into_decoded()
        .unwrap();
    assert!(nullifiers_block.vtx.is_empty());
    let disabled_block =
        disabled.get_block(at_height(3)).await.unwrap().into_inner().into_decoded().unwrap();
    assert!(disabled_block.vtx.is_empty());
    assert!(fetched_hashes.lock().unwrap().is_empty());

    // Pre-NU8 GetBlockRange with PQ_TRANSPARENT skips full-block fetches completely.
    let mut pre_range = range(0, 2);
    pre_range.pool_types = vec![proto::PoolType::PqTransparent as i32];
    let pre_blocks: Vec<proto::CompactBlock> = enabled
        .get_block_range(Request::new(pre_range))
        .await
        .unwrap()
        .into_inner()
        .map(|block| block.unwrap().into_decoded().unwrap())
        .collect()
        .await;
    assert_eq!(pre_blocks.len(), 3);
    assert!(fetched_hashes.lock().unwrap().is_empty());

    // Cross-NU8 GetBlockRange (ascending and descending) fetches full blocks ONLY for heights >= 3.
    for (start, end, expected_fetched) in [
        (1, 4, vec![chain[3].hash(), chain[4].hash()]),
        (4, 1, vec![chain[4].hash(), chain[3].hash()]),
    ] {
        fetched_hashes.lock().unwrap().clear();
        let mut req = range(start, end);
        req.pool_types = vec![proto::PoolType::PqTransparent as i32];
        let blocks: Vec<proto::CompactBlock> = enabled
            .get_block_range(Request::new(req))
            .await
            .unwrap()
            .into_inner()
            .map(|block| block.unwrap().into_decoded().unwrap())
            .collect()
            .await;
        assert_eq!(*fetched_hashes.lock().unwrap(), expected_fetched);
        let h4 = blocks.iter().find(|block| block.height == 4).unwrap();
        assert_eq!(h4.vtx.len(), 1);
        assert!(h4.vtx[0].vin.is_empty() && h4.vtx[0].vout.is_empty());
        assert_eq!(h4.vtx[0].pq_vout[0].value, 40_000);
        assert_eq!(h4.vtx[0].pq_vout[0].index, 1);
    }

    // Combined TRANSPARENT + PQ_TRANSPARENT populates both sections on GetBlockRange.
    let mut both_req = range(3, 3);
    both_req.pool_types =
        vec![proto::PoolType::Transparent as i32, proto::PoolType::PqTransparent as i32];
    let both_blocks: Vec<proto::CompactBlock> = enabled
        .get_block_range(Request::new(both_req))
        .await
        .unwrap()
        .into_inner()
        .map(|block| block.unwrap().into_decoded().unwrap())
        .collect()
        .await;
    let tx = both_blocks[0].vtx.iter().find(|tx| tx.index == 1).unwrap();
    assert_eq!(tx.vin.len(), 1);
    assert_eq!(tx.vout.len(), 1);
    assert_eq!(tx.pq_vin.len(), 1);
    assert_eq!(tx.pq_vout.len(), 1);
    assert_eq!(tx.pq_vout[0].index, 1);

    // GetMempoolTx serves pqVin/pqVout when pq_compact_support is enabled.
    let mempool_txs: Vec<proto::CompactTx> = CompactTxStreamer::get_mempool_tx(
        &enabled,
        Request::new(proto::GetMempoolTxRequest {
            pool_types: vec![proto::PoolType::PqTransparent as i32],
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner()
    .map(Result::unwrap)
    .collect()
    .await;
    assert_eq!(
        mempool_txs,
        vec![proto::CompactTx {
            txid: tx_mempool.hash().0.to_vec(),
            fee: 25_000,
            pq_vin: vec![proto::CompactTxIn { prevout_txid: vec![0x61; 32], prevout_index: 2 }],
            pq_vout: vec![proto::CompactPqTxOut {
                value: 60_000,
                format: 0,
                scheme: 1,
                commitment: vec![0x62; 32],
                index: 1,
            }],
            ..Default::default()
        }]
    );

    // Sanity check: transaction bytes serialize cleanly (ensuring the test vector is valid wire).
    assert!(!tx_mempool.zcash_serialize_to_vec().unwrap().is_empty());

    // UnaryBlock limit = 1 succeeds on the post-NU8 PQ GetBlock path (no double permit acquire).
    let single_slot = enabled
        .clone()
        .with_work_limits(crate::WorkLimits::default().with_unary_block(NonZeroUsize::new(1)));
    let single_block =
        single_slot.get_block(at_height(3)).await.unwrap().into_inner().into_decoded().unwrap();
    assert_eq!(single_block.vtx.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn unary_block_lookups_enforce_shared_work_admission() {
    let ctx = EphemeralService::sealed_through(5).await;
    let service = ctx
        .service
        .with_work_limits(crate::WorkLimits::default().with_unary_block(NonZeroUsize::new(1)))
        .with_pq_compact_support(true);
    let _held = service.work_limit(WorkClass::UnaryBlock).admit().await.unwrap();

    // Malformed BlockId values fail immediately with INVALID_ARGUMENT without queuing.
    let started = tokio::time::Instant::now();
    for bad in [
        proto::BlockId { height: 0, hash: vec![0xaa; 64] },
        proto::BlockId { height: u64::MAX, hash: Vec::new() },
    ] {
        assert_eq!(
            service.get_block(Request::new(bad.clone())).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            service.get_block_nullifiers(Request::new(bad.clone())).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            service.block(bad, false).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
    assert_eq!(started.elapsed(), Duration::ZERO);

    for result in
        [service.get_block(at_height(3)).await, service.get_block_nullifiers(at_height(3)).await]
    {
        let error = result.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("unary-block"), "{}", error.message());
    }
}
