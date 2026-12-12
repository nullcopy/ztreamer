//! End-to-end wire tests for the uncompressed pre-framed `EncodedFrameBody` fast path.

use std::{num::NonZeroUsize, time::Duration};

use prost::Message as _;
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::{StreamExt as _, wrappers::TcpListenerStream};
use tonic::{
    Request,
    transport::{Endpoint, Server},
};
use ztreamer_chain::{codec::CompactBlockRecord, test_utils::hash};
use ztreamer_index::index::BlockId;
use ztreamer_protocol::{
    EncodedBlockRangeFrames, EncodedRangeFrames, EncodedRangeServer, GRPC_FRAME_PREFIX_LEN, proto,
};
use ztreamer_service::test_utils as support;

fn decode_frame_heights(bytes: &[u8]) -> Vec<u64> {
    let mut heights = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        assert_eq!(rest[0], 0, "expected uncompressed gRPC frame prefix");
        let len = u32::from_be_bytes(rest[1..GRPC_FRAME_PREFIX_LEN].try_into().unwrap()) as usize;
        rest = &rest[GRPC_FRAME_PREFIX_LEN..];
        let block = proto::CompactBlock::decode(&rest[..len]).unwrap();
        heights.push(block.height);
        rest = &rest[len..];
    }
    heights
}

#[tokio::test]
async fn fast_path_delivers_prior_blocks_then_reorg_error_trailers_over_grpc() {
    // 250 mixed blocks (~1.5 MB) exceed HTTP/2's initial stream flow-control window so the server
    // pauses mid-range while the client holds the stream open after reading block 0.
    let records = ztreamer_chain::test_utils::mixed_records(250);
    let ctx = support::EphemeralService::with_records(&records, None).await;
    let server = support::LocalServer::serve(ctx.service.clone()).await;
    let channel = Endpoint::from_shared(server.endpoint.clone())
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .connect()
        .await
        .unwrap();
    let mut client = support::Client::new(channel);

    let mut stream = client.get_block_range(support::range(0, 249)).await.unwrap().into_inner();
    let first = stream.message().await.unwrap().expect("first block");
    assert_eq!(first.height, 0);

    // Replace the mutable suffix above height 5 with a competing fork so the next unread chunk
    // cannot chain onto the previously sent chunk.
    let fork_hash = |height: u32| {
        let mut digest = hash(height);
        digest.0[31] = 0xff;
        digest
    };
    let fork_trees = records[5].end_tree_sizes;
    let fork: Vec<CompactBlockRecord> = (6..=255)
        .map(|height| {
            let mut forked = ztreamer_chain::test_utils::record(height, Vec::new());
            forked.hash = fork_hash(height);
            forked.end_tree_sizes = fork_trees;
            if height > 6 {
                forked.previous_hash = fork_hash(height - 1);
            }
            forked
        })
        .collect();
    ctx.index
        .replace_mutable_suffix(ctx.state.generation(), BlockId::new(5, hash(5)), fork, None)
        .unwrap();

    let mut heights = vec![0];
    let mut error = None;
    loop {
        match stream.message().await {
            Ok(Some(block)) => heights.push(block.height),
            Ok(None) => break,
            Err(status) => {
                error = Some(status);
                break;
            }
        }
    }
    assert!(!heights.is_empty() && heights.len() < 250, "got {} blocks", heights.len());
    assert_eq!(heights, (0..heights.len() as u64).collect::<Vec<_>>());
    let status = error.expect("reorg must terminate the stream with an error trailer");
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(status.message().contains("reorganized"), "unexpected message: {}", status.message());

    server.stop().await;
}

#[tokio::test]
async fn fast_path_frame_stream_flushes_chunk_before_reorg_error() {
    let records = ztreamer_chain::test_utils::mixed_records(201);
    let ctx = support::EphemeralService::with_records(&records, None).await;
    let EncodedRangeFrames::Frames(response) =
        ctx.service.get_block_range_frames(Request::new(support::range(0, 200))).await.unwrap()
    else {
        panic!("expected fast-path frames");
    };
    let mut frames = response.into_inner();
    let first_frame = frames.next().await.unwrap().unwrap();
    let mut heights = decode_frame_heights(first_frame.as_bytes());
    let first_end = *heights.last().expect("opening frame is non-empty");
    assert_eq!(heights[0], 0);
    // Opening 8 KiB frame stops early instead of buffering all 64 blocks of mixed records.
    assert!(first_end > 0 && first_end < 63, "unexpected opening frame end {first_end}");

    let fork_hash = |height: u32| {
        let mut digest = hash(height);
        digest.0[31] = 0xff;
        digest
    };
    // Fork at height 0 (strictly before `first_end`) so height `first_end + 1` on the competing
    // chain cannot chain onto the last block already emitted in `first_frame`.
    let fork_trees = records[0].end_tree_sizes;
    let fork: Vec<CompactBlockRecord> = (1..=205)
        .map(|height| {
            let mut forked = ztreamer_chain::test_utils::record(height, Vec::new());
            forked.hash = fork_hash(height);
            forked.end_tree_sizes = fork_trees;
            if height > 1 {
                forked.previous_hash = fork_hash(height - 1);
            }
            forked
        })
        .collect();
    ctx.index
        .replace_mutable_suffix(ctx.state.generation(), BlockId::new(0, hash(0)), fork, None)
        .unwrap();

    let mut error = None;
    while let Some(item) = frames.next().await {
        match item {
            Ok(frame) => heights.extend(decode_frame_heights(frame.as_bytes())),
            Err(status) => {
                error = Some(status);
                break;
            }
        }
    }
    // Stopping on the first ready frame emits `0..=first_end` (plus at most one already-queued
    // `>= 32 KiB` companion block when `first_frame` was split as `open_batch`), never a full
    // 64-block chunk.
    let expected: Vec<u64> = (0..heights.len() as u64).collect();
    assert_eq!(heights, expected);
    assert!(
        heights.len() <= first_end as usize + 2 && heights.len() < 64,
        "expected early-stop prefix, got {} blocks (first_end={first_end})",
        heights.len()
    );
    assert_eq!(
        error.expect("reorg must fail immediately after opening frame").code(),
        tonic::Code::Unavailable
    );
}

#[tokio::test]
async fn fast_path_releases_range_work_permit_on_client_disconnect() {
    let fixture = support::Fixture::new().await;
    let limited = fixture.service.clone().with_max_concurrent_ranges(NonZeroUsize::new(1));
    let server = support::LocalServer::serve(limited).await;

    let mut client_a = support::Client::connect(server.endpoint.clone()).await.unwrap();
    let mut client_b = support::Client::connect(server.endpoint.clone()).await.unwrap();

    // A 2,000-block mixed range (~12 MB) exceeds HTTP/2 flow control windows, so the server holds
    // its single `WorkClass::Ranges` permit until the client finishes or disconnects.
    let mut stream = client_a.get_block_range(support::range(0, 1_999)).await.unwrap().into_inner();
    let first = stream.message().await.unwrap().expect("first block");
    assert_eq!(first.height, 0);

    // Prove the single `WorkClass::Ranges` permit is actually held while `stream` is open:
    // a second request on `client_b` must remain pending until `stream` is dropped.
    let mut blocked = Box::pin(client_b.get_block_range(support::range(0, 15)));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), blocked.as_mut()).await.is_err(),
        "second range request must wait while the first stream holds the single permit"
    );

    // Drop the client stream mid-flight and verify the single permit is released promptly.
    drop(stream);

    let mut stream_b = tokio::time::timeout(Duration::from_secs(5), blocked)
        .await
        .expect("permit must be released after client disconnect")
        .expect("subsequent range must succeed")
        .into_inner();
    let mut count = 0;
    while stream_b.message().await.unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 16);

    server.stop().await;
}

#[tokio::test]
async fn fast_path_enforces_max_encoding_message_size_over_grpc() {
    let fixture = support::Fixture::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (shutdown, stopped) = oneshot::channel();
    let service = fixture.service.clone();
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(EncodedRangeServer::new(service).max_encoding_message_size(1_024))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });

    let mut client = support::Client::connect(endpoint).await.unwrap();
    // Block 9 in `mixed_records` carries 32 copies of mainnet block 1,687,121 (> 1 KiB).
    let mut stream = client.get_block_range(support::range(0, 9)).await.unwrap().into_inner();
    let mut error = None;
    loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(status) => {
                error = Some(status);
                break;
            }
        }
    }
    let status = error.expect("oversized block must fail with OUT_OF_RANGE");
    assert_eq!(status.code(), tonic::Code::OutOfRange);
    assert!(
        status.message().contains("encoded message length too large"),
        "unexpected message: {}",
        status.message()
    );

    let _ = shutdown.send(());
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn fast_path_falls_back_for_transparent_pool_requests() {
    let records = ztreamer_chain::test_utils::mixed_records(6);
    let ctx = support::EphemeralService::with_records(&records, None).await;
    let server = support::LocalServer::serve(ctx.service.clone()).await;
    let channel = Endpoint::from_shared(server.endpoint.clone())
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
        .connect()
        .await
        .unwrap();
    let mut client = support::Client::new(channel);

    let mut request = support::range(0, 5);
    request.pool_types = vec![proto::PoolType::Transparent as i32];
    let mut stream = client.get_block_range(request).await.unwrap().into_inner();
    let status = stream.message().await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable);

    server.stop().await;
}
