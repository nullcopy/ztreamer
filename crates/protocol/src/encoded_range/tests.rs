use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

use http_body::{Body as _, Frame};
use prost::{
    Message as _,
    bytes::{BufMut as _, Bytes, BytesMut},
};
use tonic::{
    Request, Response, Status,
    body::Body,
    codec::EnabledCompressionEncodings,
    codegen::{Service as _, http, tokio_stream},
};

use super::{
    EncodedBlockBatcher, EncodedBlockFrame, EncodedBlockFrameStream, EncodedBlockRangeFrames,
    EncodedRangeFrames, EncodedRangeServer, GRPC_FRAME_PREFIX_LEN,
    batcher::{BATCH_BYTES, FIRST_BATCH_BYTES},
    body::EncodedFrameBody,
    server::{
        RangeServerConfig, accepts_any_encoding, negotiates_compression, server_streaming_with_mode,
    },
};
use crate::{
    EncodedCompactBlock, RpcStream, proto,
    wire::compact_tx_streamer_server::{CompactTxStreamer, CompactTxStreamerServer},
};

fn poll_now<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("test future unexpectedly returned Pending"),
    }
}

fn drain_body<B>(mut body: B) -> (Vec<Bytes>, Option<http::HeaderMap>)
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Debug,
{
    let mut cx = Context::from_waker(Waker::noop());
    let mut data = Vec::new();
    let mut trailers = None;
    loop {
        match Pin::new(&mut body).poll_frame(&mut cx) {
            Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                Ok(chunk) => data.push(chunk),
                Err(frame) => {
                    let map = frame.into_trailers().expect("frame is data or trailers");
                    assert!(trailers.is_none(), "expected at most one trailers frame");
                    trailers = Some(map);
                }
            },
            Poll::Ready(Some(Err(error))) => panic!("unexpected body error: {error:?}"),
            Poll::Ready(None) => break,
            Poll::Pending => panic!("test body unexpectedly returned Pending"),
        }
    }
    (data, trailers)
}

fn decode_grpc_blocks(chunks: &[Bytes]) -> Vec<proto::CompactBlock> {
    let mut wire = Vec::new();
    for chunk in chunks {
        wire.extend_from_slice(chunk);
    }
    let mut blocks = Vec::new();
    let mut rest = wire.as_slice();
    while !rest.is_empty() {
        assert!(rest.len() >= GRPC_FRAME_PREFIX_LEN, "truncated gRPC prefix");
        assert_eq!(rest[0], 0, "expected uncompressed gRPC frame flag");
        let len = u32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
        rest = &rest[GRPC_FRAME_PREFIX_LEN..];
        assert!(rest.len() >= len, "truncated gRPC payload");
        blocks.push(proto::CompactBlock::decode(&rest[..len]).unwrap());
        rest = &rest[len..];
    }
    blocks
}

fn make_block(height: u64, padding: usize) -> proto::CompactBlock {
    proto::CompactBlock { height, hash: vec![0xaa; padding], ..Default::default() }
}

fn make_open_batch_pair(
    small: &proto::CompactBlock,
    large: &proto::CompactBlock,
) -> (EncodedBlockFrame, EncodedBlockFrame) {
    let mut batcher = EncodedBlockBatcher::new();
    batcher.push_payload(&small.encode_to_vec()).unwrap();
    batcher.push_payload(&large.encode_to_vec()).unwrap();
    let first = batcher.pop_frame().expect("opening batch flushed before large block");
    let second = batcher.pop_frame().expect("large block emitted");
    assert!(first.is_open_batch());
    assert!(!second.is_open_batch());
    (first, second)
}

fn grpc_request(path: &str, range: &proto::BlockRange) -> http::Request<Body> {
    let payload = range.encode_to_vec();
    let mut framed = BytesMut::with_capacity(GRPC_FRAME_PREFIX_LEN + payload.len());
    framed.put_u8(0);
    framed.put_u32(payload.len() as u32);
    framed.put_slice(&payload);
    let body = Body::new(SingleDataBody(Some(framed.freeze())));
    http::Request::builder()
        .method(http::Method::POST)
        .uri(path)
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .body(body)
        .unwrap()
}

struct SingleDataBody(Option<Bytes>);

impl http_body::Body for SingleDataBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(self.0.take().map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_none()
    }
}

/// A stream that yields a pre-scripted sequence of `Poll` outcomes and panics if polled again
/// after returning `Poll::Ready(None)`.
struct PanicAfterEofStream {
    polls: std::collections::VecDeque<Poll<Option<Result<EncodedBlockFrame, Status>>>>,
    ended: bool,
}

impl PanicAfterEofStream {
    fn new(
        polls: impl IntoIterator<Item = Poll<Option<Result<EncodedBlockFrame, Status>>>>,
    ) -> Self {
        Self { polls: polls.into_iter().collect(), ended: false }
    }
}

impl tokio_stream::Stream for PanicAfterEofStream {
    type Item = Result<EncodedBlockFrame, Status>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        assert!(!self.ended, "stream was polled again after returning Ready(None)");
        let next = self.polls.pop_front().unwrap_or(Poll::Ready(None));
        if matches!(next, Poll::Ready(None)) {
            self.ended = true;
        }
        next
    }
}

#[test]
fn batcher_writes_grpc_prefix_and_flushes_at_8k_then_32k() {
    let mut batcher = EncodedBlockBatcher::new();
    let mut expected = Vec::new();
    let mut frames = Vec::new();
    for height in 0..80u64 {
        let block = make_block(height, 1_000);
        batcher.push_payload(&block.encode_to_vec()).unwrap();
        expected.push(block);
        while let Some(frame) = batcher.pop_frame() {
            frames.push(frame);
        }
    }
    batcher.flush();
    while let Some(frame) = batcher.pop_frame() {
        frames.push(frame);
    }

    assert!(
        frames.len() >= 4,
        "expected opening + 32 KiB steady-state frames, got {}",
        frames.len()
    );
    assert!(
        (FIRST_BATCH_BYTES..BATCH_BYTES).contains(&frames[0].as_bytes().len()),
        "opening frame should flush near 8 KiB, got {}",
        frames[0].as_bytes().len()
    );
    assert!(
        frames[0].as_bytes().len() + frames[1].as_bytes().len() >= BATCH_BYTES,
        "first two frames should complete the 32 KiB window"
    );
    assert!(
        frames[2].as_bytes().len() >= BATCH_BYTES,
        "subsequent frames should flush at 32 KiB, got {}",
        frames[2].as_bytes().len()
    );
    let debug = format!("{:?}", frames[2]);
    assert!(debug.len() < 256, "Debug output must stay concise, got {} bytes", debug.len());
    let chunks: Vec<Bytes> = frames.into_iter().map(EncodedBlockFrame::into_bytes).collect();
    assert_eq!(decode_grpc_blocks(&chunks), expected);
}

#[test]
fn batcher_flushes_opening_batch_before_large_block_and_coalesces_steady_state() {
    let mut batcher = EncodedBlockBatcher::new();
    let small_a = make_block(1, 1_000);
    let large_a = make_block(2, 40_000);
    let small_b = make_block(3, 1_000);
    let large_b = make_block(4, 40_000);

    batcher.push_payload(&small_a.encode_to_vec()).unwrap();
    batcher.push_payload(&large_a.encode_to_vec()).unwrap();
    let first = batcher.pop_frame().expect("opening batch flushed before large block");
    let second = batcher.pop_frame().expect("large block emitted");
    assert!(first.is_open_batch());
    assert!(!second.is_open_batch());

    batcher.push_payload(&small_b.encode_to_vec()).unwrap();
    assert!(batcher.pop_frame().is_none());
    batcher.push_payload(&large_b.encode_to_vec()).unwrap();
    let third = batcher.pop_frame().expect("steady-state small + large coalesced");
    assert!(!third.is_open_batch());
    assert!(batcher.pop_frame().is_none());

    assert_eq!(
        decode_grpc_blocks(&[first.into_bytes(), second.into_bytes(), third.into_bytes()]),
        vec![small_a, large_a, small_b, large_b]
    );
}

#[test]
fn batcher_handles_empty_flush_and_empty_payload() {
    let mut batcher = EncodedBlockBatcher::new();
    batcher.flush();
    assert!(batcher.pop_frame().is_none());

    batcher.push_payload(&[]).unwrap();
    batcher.flush();
    let frame = batcher.pop_frame().unwrap();
    assert_eq!(frame.max_payload_len(), 0);
    assert_eq!(frame.as_bytes(), &[0, 0, 0, 0, 0]);
    assert_eq!(decode_grpc_blocks(&[frame.into_bytes()]), vec![proto::CompactBlock::default()]);
}

#[test]
fn encoded_frame_body_emits_data_and_ok_trailers() {
    let mut batcher = EncodedBlockBatcher::new();
    let blocks = vec![make_block(10, 64), make_block(11, 64)];
    for block in &blocks {
        batcher.push_payload(&block.encode_to_vec()).unwrap();
    }
    batcher.flush();
    let frame = batcher.pop_frame().unwrap();

    let mut body = EncodedFrameBody::new(Box::pin(tokio_stream::once(Ok(frame))), None);
    assert!(!body.is_end_stream());
    let (data, trailers) = drain_body(&mut body);
    assert!(body.is_end_stream());
    assert_eq!(decode_grpc_blocks(&data), blocks);
    let trailers = trailers.expect("trailers frame must be emitted");
    assert_eq!(trailers.get("grpc-status").unwrap(), "0");
    assert!(trailers.get("grpc-message").is_none());
}

#[test]
fn encoded_frame_body_handles_empty_stream() {
    let mut body = EncodedFrameBody::new(Box::pin(tokio_stream::empty()), None);
    let (data, trailers) = drain_body(&mut body);
    assert!(body.is_end_stream());
    assert!(data.is_empty());
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");
}

#[test]
fn encoded_frame_body_emits_error_trailers_with_percent_encoding() {
    let mut batcher = EncodedBlockBatcher::new();
    let block = make_block(1, 32);
    batcher.push_payload(&block.encode_to_vec()).unwrap();
    batcher.flush();
    let frame = batcher.pop_frame().unwrap();

    let stream: EncodedBlockFrameStream = Box::pin(tokio_stream::iter([
        Ok(frame),
        Err(Status::unavailable("block 64 reorganized: 100%")),
    ]));
    let (data, trailers) = drain_body(EncodedFrameBody::new(stream, None));
    assert_eq!(decode_grpc_blocks(&data), vec![block]);
    let trailers = trailers.expect("error trailers frame must be emitted");
    assert_eq!(trailers.get("grpc-status").unwrap(), "14");
    assert_eq!(trailers.get("grpc-message").unwrap(), "block%2064%20reorganized:%20100%25");
}

#[test]
fn encoded_frame_body_enforces_max_message_size_and_open_batch_drop() {
    let small = make_block(1, 100);
    let oversized = make_block(2, 40_000);
    let oversized_len = oversized.encoded_len();
    let (f1, f2) = make_open_batch_pair(&small, &oversized);

    let stream: EncodedBlockFrameStream = Box::pin(tokio_stream::iter([Ok(f1), Ok(f2)]));
    let (data, trailers) = drain_body(EncodedFrameBody::new(stream, Some(10_000)));
    assert!(data.is_empty(), "open batch preceding oversized block must be dropped");
    let trailers = trailers.expect("OUT_OF_RANGE trailers must be emitted");
    assert_eq!(trailers.get("grpc-status").unwrap(), "11");
    let message = trailers.get("grpc-message").unwrap().to_str().unwrap();
    assert!(message.contains(&oversized_len.to_string()), "{message}");
}

#[test]
fn encoded_frame_body_allows_exact_limit_and_multi_message_batch_exceeding_limit() {
    let mut batcher = EncodedBlockBatcher::new();
    let blocks: Vec<_> = (0..6u64).map(|height| make_block(height, 1_000)).collect();
    let max_len = blocks.iter().map(prost::Message::encoded_len).max().unwrap();
    for block in &blocks {
        batcher.push_payload(&block.encode_to_vec()).unwrap();
    }
    batcher.flush();
    let frame = batcher.pop_frame().unwrap();
    assert!(batcher.pop_frame().is_none(), "6 KiB batch fits in one frame");
    assert!(frame.as_bytes().len() > max_len);

    let stream: EncodedBlockFrameStream = Box::pin(tokio_stream::once(Ok(frame)));
    let (data, trailers) = drain_body(EncodedFrameBody::new(stream, Some(max_len)));
    assert_eq!(decode_grpc_blocks(&data), blocks);
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");
}

#[test]
fn encoded_frame_body_fuses_eof_during_open_batch_lookahead() {
    let small = make_block(1, 100);
    let large = make_block(2, 40_000);
    let (open_frame, _) = make_open_batch_pair(&small, &large);

    let stream: EncodedBlockFrameStream =
        Box::pin(PanicAfterEofStream::new([Poll::Ready(Some(Ok(open_frame))), Poll::Ready(None)]));
    let mut body = EncodedFrameBody::new(stream, Some(10_000));
    let (data, trailers) = drain_body(&mut body);
    assert!(body.is_end_stream());
    assert_eq!(decode_grpc_blocks(&data), vec![small]);
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");
}

#[test]
fn encoded_frame_body_open_batch_lookahead_handles_pending_and_stream_error() {
    let small = make_block(1, 100);
    let large = make_block(2, 40_000);
    let (open_frame, _) = make_open_batch_pair(&small, &large);

    // Next item is Pending on lookahead, then returns an error on the following poll.
    let stream: EncodedBlockFrameStream = Box::pin(PanicAfterEofStream::new([
        Poll::Ready(Some(Ok(open_frame.clone()))),
        Poll::Pending,
        Poll::Ready(Some(Err(Status::unavailable("reorg")))),
    ]));
    let mut body = EncodedFrameBody::new(stream, Some(10_000));
    let mut cx = Context::from_waker(Waker::noop());
    let first = match Pin::new(&mut body).poll_frame(&mut cx) {
        Poll::Ready(Some(Ok(frame))) => frame.into_data().unwrap(),
        other => panic!("expected opening data frame, got {other:?}"),
    };
    assert_eq!(decode_grpc_blocks(&[first]), vec![small.clone()]);
    let second = match Pin::new(&mut body).poll_frame(&mut cx) {
        Poll::Ready(Some(Ok(frame))) => frame.into_trailers().unwrap(),
        other => panic!("expected error trailers, got {other:?}"),
    };
    assert_eq!(second.get("grpc-status").unwrap(), "14");
    assert!(matches!(Pin::new(&mut body).poll_frame(&mut cx), Poll::Ready(None)));

    // Next item is an immediately ready stream error: emit the valid opening frame, then trailers.
    let stream: EncodedBlockFrameStream = Box::pin(PanicAfterEofStream::new([
        Poll::Ready(Some(Ok(open_frame))),
        Poll::Ready(Some(Err(Status::unavailable("midstream")))),
    ]));
    let (data, trailers) = drain_body(EncodedFrameBody::new(stream, Some(10_000)));
    assert_eq!(decode_grpc_blocks(&data), vec![small]);
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "14");
}

#[test]
fn encoded_frame_body_drops_inner_stream_immediately_on_drop() {
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let guard = DropFlag(Arc::clone(&dropped));
    let stream: EncodedBlockFrameStream =
        Box::pin(tokio_stream::iter(std::iter::from_fn(move || {
            let _ = &guard;
            let mut batcher = EncodedBlockBatcher::new();
            batcher.push_payload(&make_block(0, 32).encode_to_vec()).unwrap();
            batcher.flush();
            Some(Ok(batcher.pop_frame().unwrap()))
        })));
    let body = EncodedFrameBody::new(stream, None);
    assert!(!dropped.load(Ordering::SeqCst));
    drop(body);
    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn compression_negotiation_matches_grpc_accept_encoding_header() {
    let mut headers = http::HeaderMap::new();
    assert!(!accepts_any_encoding(&headers, ["gzip"].into_iter()));
    assert!(!negotiates_compression(&headers, EnabledCompressionEncodings::default()));

    headers.insert("grpc-accept-encoding", http::HeaderValue::from_static("identity"));
    assert!(!accepts_any_encoding(&headers, ["gzip", "zstd"].into_iter()));

    headers.insert("grpc-accept-encoding", http::HeaderValue::from_static("deflate, gzip"));
    assert!(accepts_any_encoding(&headers, ["gzip"].into_iter()));
    assert!(accepts_any_encoding(&headers, ["deflate"].into_iter()));
    assert!(!accepts_any_encoding(&headers, ["zstd"].into_iter()));
    // Empty server-side send encodings never negotiate compression.
    assert!(!negotiates_compression(&headers, EnabledCompressionEncodings::default()));
}

/// Service implementing ONLY `CompactTxStreamer` (without `EncodedBlockRangeFrames`).
struct PlainStreamer;

#[tonic::async_trait]
impl CompactTxStreamer for PlainStreamer {
    type GetBlockRangeStream = RpcStream<EncodedCompactBlock>;
    type GetBlockRangeNullifiersStream = RpcStream<EncodedCompactBlock>;
    type GetTaddressTxidsStream = RpcStream<proto::RawTransaction>;
    type GetTaddressTransactionsStream = RpcStream<proto::RawTransaction>;
    type GetMempoolTxStream = RpcStream<proto::CompactTx>;
    type GetMempoolStreamStream = RpcStream<proto::RawTransaction>;
    type GetSubtreeRootsStream = RpcStream<proto::SubtreeRoot>;
    type GetAddressUtxosStreamStream = RpcStream<proto::GetAddressUtxosReply>;

    async fn get_latest_block(
        &self,
        _request: Request<proto::ChainSpec>,
    ) -> Result<Response<proto::BlockId>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block_nullifiers(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block_range(
        &self,
        _request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block_range_nullifiers(
        &self,
        _request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_transaction(
        &self,
        _request: Request<proto::TxFilter>,
    ) -> Result<Response<proto::RawTransaction>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn send_transaction(
        &self,
        _request: Request<proto::RawTransaction>,
    ) -> Result<Response<proto::SendResponse>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_txids(
        &self,
        _request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTxidsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_transactions(
        &self,
        _request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTransactionsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_balance(
        &self,
        _request: Request<proto::AddressList>,
    ) -> Result<Response<proto::Balance>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_balance_stream(
        &self,
        _request: Request<tonic::Streaming<proto::Address>>,
    ) -> Result<Response<proto::Balance>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_mempool_tx(
        &self,
        _request: Request<proto::GetMempoolTxRequest>,
    ) -> Result<Response<Self::GetMempoolTxStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_mempool_stream(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<Self::GetMempoolStreamStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_tree_state(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_latest_tree_state(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_subtree_roots(
        &self,
        _request: Request<proto::GetSubtreeRootsArg>,
    ) -> Result<Response<Self::GetSubtreeRootsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_address_utxos(
        &self,
        _request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<proto::GetAddressUtxosReplyList>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_address_utxos_stream(
        &self,
        _request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<Self::GetAddressUtxosStreamStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_lightd_info(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::LightdInfo>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_standard_fee(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::StandardFee>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn ping(
        &self,
        _request: Request<proto::Duration>,
    ) -> Result<Response<proto::PingResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}

#[test]
fn compact_tx_streamer_server_does_not_require_encoded_block_range_frames() {
    fn register<T: CompactTxStreamer>(svc: T) {
        let _router =
            tonic::transport::Server::builder().add_service(CompactTxStreamerServer::new(svc));
    }

    register(PlainStreamer);
}

#[derive(Clone, Copy)]
enum MockMode {
    FastPath,
    Fallback,
    PreStreamError,
}

struct MockRangeService {
    mode: MockMode,
    blocks: Vec<proto::CompactBlock>,
    fast_calls: AtomicUsize,
    standard_calls: AtomicUsize,
}

impl MockRangeService {
    fn new(mode: MockMode, blocks: Vec<proto::CompactBlock>) -> Arc<Self> {
        Arc::new(Self {
            mode,
            blocks,
            fast_calls: AtomicUsize::new(0),
            standard_calls: AtomicUsize::new(0),
        })
    }

    fn encoded_stream(&self) -> RpcStream<EncodedCompactBlock> {
        let items: Vec<_> =
            self.blocks.iter().cloned().map(|block| Ok(EncodedCompactBlock::from(block))).collect();
        Box::pin(tokio_stream::iter(items))
    }

    fn frame_stream(&self) -> EncodedBlockFrameStream {
        let mut batcher = EncodedBlockBatcher::new();
        for block in &self.blocks {
            batcher.push_payload(&block.encode_to_vec()).unwrap();
        }
        batcher.flush();
        let mut frames = Vec::new();
        while let Some(frame) = batcher.pop_frame() {
            frames.push(Ok(frame));
        }
        Box::pin(tokio_stream::iter(frames))
    }
}

#[tonic::async_trait]
impl EncodedBlockRangeFrames for MockRangeService {
    async fn get_block_range_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        self.fast_calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            MockMode::FastPath => {
                Ok(EncodedRangeFrames::Frames(Response::new(self.frame_stream())))
            }
            MockMode::Fallback => Ok(EncodedRangeFrames::Fallback(request)),
            MockMode::PreStreamError => Err(Status::invalid_argument("bad range")),
        }
    }

    async fn get_block_range_nullifiers_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        self.get_block_range_frames(request).await
    }
}

#[tonic::async_trait]
impl CompactTxStreamer for MockRangeService {
    type GetBlockRangeStream = RpcStream<EncodedCompactBlock>;
    type GetBlockRangeNullifiersStream = RpcStream<EncodedCompactBlock>;
    type GetTaddressTxidsStream = RpcStream<proto::RawTransaction>;
    type GetTaddressTransactionsStream = RpcStream<proto::RawTransaction>;
    type GetMempoolTxStream = RpcStream<proto::CompactTx>;
    type GetMempoolStreamStream = RpcStream<proto::RawTransaction>;
    type GetSubtreeRootsStream = RpcStream<proto::SubtreeRoot>;
    type GetAddressUtxosStreamStream = RpcStream<proto::GetAddressUtxosReply>;

    async fn get_latest_block(
        &self,
        _request: Request<proto::ChainSpec>,
    ) -> Result<Response<proto::BlockId>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block_nullifiers(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<EncodedCompactBlock>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_block_range(
        &self,
        _request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeStream>, Status> {
        self.standard_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(self.encoded_stream()))
    }

    async fn get_block_range_nullifiers(
        &self,
        _request: Request<proto::BlockRange>,
    ) -> Result<Response<Self::GetBlockRangeNullifiersStream>, Status> {
        self.standard_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(self.encoded_stream()))
    }

    async fn get_transaction(
        &self,
        _request: Request<proto::TxFilter>,
    ) -> Result<Response<proto::RawTransaction>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn send_transaction(
        &self,
        _request: Request<proto::RawTransaction>,
    ) -> Result<Response<proto::SendResponse>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_txids(
        &self,
        _request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTxidsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_transactions(
        &self,
        _request: Request<proto::TransparentAddressBlockFilter>,
    ) -> Result<Response<Self::GetTaddressTransactionsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_balance(
        &self,
        _request: Request<proto::AddressList>,
    ) -> Result<Response<proto::Balance>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_taddress_balance_stream(
        &self,
        _request: Request<tonic::Streaming<proto::Address>>,
    ) -> Result<Response<proto::Balance>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_mempool_tx(
        &self,
        _request: Request<proto::GetMempoolTxRequest>,
    ) -> Result<Response<Self::GetMempoolTxStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_mempool_stream(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<Self::GetMempoolStreamStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_tree_state(
        &self,
        _request: Request<proto::BlockId>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_latest_tree_state(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::TreeState>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_subtree_roots(
        &self,
        _request: Request<proto::GetSubtreeRootsArg>,
    ) -> Result<Response<Self::GetSubtreeRootsStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_address_utxos(
        &self,
        _request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<proto::GetAddressUtxosReplyList>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_address_utxos_stream(
        &self,
        _request: Request<proto::GetAddressUtxosArg>,
    ) -> Result<Response<Self::GetAddressUtxosStreamStream>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_lightd_info(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::LightdInfo>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn get_standard_fee(
        &self,
        _request: Request<proto::Empty>,
    ) -> Result<Response<proto::StandardFee>, Status> {
        Err(Status::unimplemented(""))
    }

    async fn ping(
        &self,
        _request: Request<proto::Duration>,
    ) -> Result<Response<proto::PingResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}

#[test]
fn encoded_range_server_dispatches_to_frame_provider_and_clones() {
    let blocks = vec![make_block(1, 32), make_block(2, 64)];
    let range = proto::BlockRange::default();
    let svc = MockRangeService::new(MockMode::FastPath, blocks.clone());
    let server = EncodedRangeServer::from_arc(Arc::clone(&svc));
    let mut cloned = server.clone();

    for path in [
        "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange",
        "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRangeNullifiers",
    ] {
        let response = poll_now(cloned.call(grpc_request(path, &range))).unwrap();
        let (data, trailers) = drain_body(response.into_body());
        assert_eq!(decode_grpc_blocks(&data), blocks);
        assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");
    }
    assert_eq!(svc.fast_calls.load(Ordering::SeqCst), 2);
    assert_eq!(svc.standard_calls.load(Ordering::SeqCst), 0);

    // Non-range RPC delegates to the generated server.
    let mut server = server;
    let non_range = http::Request::builder()
        .method(http::Method::POST)
        .uri("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock")
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .body(Body::new(SingleDataBody(Some(Bytes::from_static(&[0, 0, 0, 0, 0])))))
        .unwrap();
    let response = poll_now(server.call(non_range)).unwrap();
    assert_eq!(response.headers().get("grpc-status").unwrap(), "12");

    // Interceptor rejection short-circuits before the frame provider runs.
    let mut intercepted = EncodedRangeServer::with_interceptor(
        MockRangeService {
            mode: MockMode::FastPath,
            blocks,
            fast_calls: AtomicUsize::new(0),
            standard_calls: AtomicUsize::new(0),
        },
        |_req: Request<()>| Err(Status::permission_denied("blocked")),
    );
    let response = poll_now(
        intercepted
            .call(grpc_request("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange", &range)),
    )
    .unwrap();
    assert_eq!(response.headers().get("grpc-status").unwrap(), "7");
}

#[test]
fn server_streaming_routes_fast_path_fallback_compression_and_errors() {
    let blocks = vec![make_block(1, 32), make_block(2, 64)];
    let range = proto::BlockRange::default();
    let config = RangeServerConfig::default();

    // 1. Uncompressed fast path (both GetBlockRange and GetBlockRangeNullifiers).
    for (nullifiers, path) in [
        (false, "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange"),
        (true, "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRangeNullifiers"),
    ] {
        let svc = MockRangeService::new(MockMode::FastPath, blocks.clone());
        let response = poll_now(server_streaming_with_mode(
            Arc::clone(&svc),
            nullifiers,
            grpc_request(path, &range),
            config,
            false,
        ));
        assert_eq!(svc.fast_calls.load(Ordering::SeqCst), 1);
        assert_eq!(svc.standard_calls.load(Ordering::SeqCst), 0);
        assert_eq!(response.headers().get(http::header::CONTENT_TYPE).unwrap(), "application/grpc");
        let (data, trailers) = drain_body(response.into_body());
        assert_eq!(decode_grpc_blocks(&data), blocks);
        assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");
    }

    // 2. Service-requested Fallback routes to standard tonic path without double-decoding.
    let svc = MockRangeService::new(MockMode::Fallback, blocks.clone());
    let response = poll_now(server_streaming_with_mode(
        Arc::clone(&svc),
        false,
        grpc_request("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange", &range),
        config,
        false,
    ));
    assert_eq!(svc.fast_calls.load(Ordering::SeqCst), 1);
    assert_eq!(svc.standard_calls.load(Ordering::SeqCst), 1);
    let (data, trailers) = drain_body(response.into_body());
    assert_eq!(decode_grpc_blocks(&data), blocks);
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");

    // 3. Negotiated compression bypasses fast path completely.
    let svc = MockRangeService::new(MockMode::FastPath, blocks.clone());
    let response = poll_now(server_streaming_with_mode(
        Arc::clone(&svc),
        false,
        grpc_request("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange", &range),
        config,
        true,
    ));
    assert_eq!(svc.fast_calls.load(Ordering::SeqCst), 0);
    assert_eq!(svc.standard_calls.load(Ordering::SeqCst), 1);
    let (data, trailers) = drain_body(response.into_body());
    assert_eq!(decode_grpc_blocks(&data), blocks);
    assert_eq!(trailers.unwrap().get("grpc-status").unwrap(), "0");

    // 4. Pre-stream error returns tonic's headers-only error response.
    let svc = MockRangeService::new(MockMode::PreStreamError, blocks);
    let response = poll_now(server_streaming_with_mode(
        Arc::clone(&svc),
        false,
        grpc_request("/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange", &range),
        config,
        false,
    ));
    assert_eq!(response.headers().get("grpc-status").unwrap(), "3");
    assert_eq!(response.headers().get("grpc-message").unwrap(), "bad%20range");
    let (data, trailers) = drain_body(response.into_body());
    assert!(data.is_empty());
    assert!(trailers.is_none());
}
