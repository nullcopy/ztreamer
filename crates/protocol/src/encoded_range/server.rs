//! Opt-in gRPC server wrapper dispatching uncompressed range RPCs through
//! [`EncodedBlockRangeFrames`].

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use tonic::{
    Request, Response, Status,
    body::Body,
    codec::{CompressionEncoding, EnabledCompressionEncodings},
    codegen::{BoxFuture, InterceptedService, Service, StdError, http, tokio_stream::Stream},
    server::{Grpc, NamedService, ServerStreamingService},
};
use tonic_prost::ProstCodec;

use super::{
    EncodedBlockFrameStream, EncodedBlockRangeFrames, EncodedRangeFrames, body::EncodedFrameBody,
};
use crate::{
    EncodedCompactBlock, proto,
    wire::compact_tx_streamer_server::{CompactTxStreamer, CompactTxStreamerServer, SERVICE_NAME},
};

const GET_BLOCK_RANGE_PATH: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRange";
const GET_BLOCK_RANGE_NULLIFIERS_PATH: &str =
    "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlockRangeNullifiers";

/// Opt-in gRPC server for [`CompactTxStreamer`] that serves uncompressed `GetBlockRange` and
/// `GetBlockRangeNullifiers` streams via [`EncodedBlockRangeFrames`].
///
/// Requests that negotiate response compression, requests for which [`EncodedBlockRangeFrames`]
/// returns [`EncodedRangeFrames::Fallback`], and every other RPC on `CompactTxStreamer` delegate
/// to the standard tonic [`CompactTxStreamerServer`].
///
/// Callers whose service implements only [`CompactTxStreamer`] should use
/// [`CompactTxStreamerServer`] directly.
#[derive(Debug)]
pub struct EncodedRangeServer<T> {
    inner: Arc<T>,
    generated: CompactTxStreamerServer<T>,
    config: RangeServerConfig,
}

impl<T> EncodedRangeServer<T> {
    /// Creates an opt-in pre-framed range server wrapping `inner`.
    pub fn new(inner: T) -> Self {
        Self::from_arc(Arc::new(inner))
    }

    /// Creates an opt-in pre-framed range server wrapping an `Arc<T>`.
    pub fn from_arc(inner: Arc<T>) -> Self {
        Self {
            generated: CompactTxStreamerServer::from_arc(Arc::clone(&inner)),
            inner,
            config: RangeServerConfig::default(),
        }
    }

    /// Creates a server with an interceptor.
    pub fn with_interceptor<F>(inner: T, interceptor: F) -> InterceptedService<Self, F>
    where
        F: tonic::service::Interceptor,
    {
        InterceptedService::new(Self::new(inner), interceptor)
    }

    /// Enables decompressing requests with `encoding` (disabled by default).
    #[must_use]
    pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.config.accept_compression.enable(encoding);
        self.generated = self.generated.accept_compressed(encoding);
        self
    }

    /// Enables compressing responses with `encoding` when the client advertises support (disabled
    /// by default).
    #[must_use]
    pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
        self.config.send_compression.enable(encoding);
        self.generated = self.generated.send_compressed(encoding);
        self
    }

    /// Limits the maximum size of a decoded message (tonic default: 4 MiB).
    #[must_use]
    pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
        self.config.max_decoding_message_size = Some(limit);
        self.generated = self.generated.max_decoding_message_size(limit);
        self
    }

    /// Limits the maximum size of an encoded message (tonic default: `usize::MAX`, unlimited).
    #[must_use]
    pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
        self.config.max_encoding_message_size = Some(limit);
        self.generated = self.generated.max_encoding_message_size(limit);
        self
    }
}

impl<T> Clone for EncodedRangeServer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            generated: self.generated.clone(),
            config: self.config,
        }
    }
}

impl<T> NamedService for EncodedRangeServer<T> {
    const NAME: &'static str = SERVICE_NAME;
}

impl<T, B> Service<http::Request<B>> for EncodedRangeServer<T>
where
    T: CompactTxStreamer + EncodedBlockRangeFrames,
    B: http_body::Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        match req.uri().path() {
            GET_BLOCK_RANGE_PATH | GET_BLOCK_RANGE_NULLIFIERS_PATH => {
                let nullifiers = req.uri().path() == GET_BLOCK_RANGE_NULLIFIERS_PATH;
                let inner = Arc::clone(&self.inner);
                let config = self.config;
                Box::pin(async move { Ok(server_streaming(inner, nullifiers, req, config).await) })
            }
            _ => self.generated.call(req),
        }
    }
}

/// Tonic codec settings mirrored onto the pre-framed range streaming path.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RangeServerConfig {
    pub(crate) accept_compression: EnabledCompressionEncodings,
    pub(crate) send_compression: EnabledCompressionEncodings,
    pub(crate) max_decoding_message_size: Option<usize>,
    pub(crate) max_encoding_message_size: Option<usize>,
}

enum EitherRangeStream<A, B> {
    Empty,
    Full(Pin<Box<A>>),
    Nullifiers(Pin<Box<B>>),
}

impl<A, B> Stream for EitherRangeStream<A, B>
where
    A: Stream<Item = Result<EncodedCompactBlock, Status>>,
    B: Stream<Item = Result<EncodedCompactBlock, Status>>,
{
    type Item = Result<EncodedCompactBlock, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.get_mut() {
            Self::Empty => Poll::Ready(None),
            Self::Full(stream) => stream.as_mut().poll_next(cx),
            Self::Nullifiers(stream) => stream.as_mut().poll_next(cx),
        }
    }
}

struct TakeRangeFrames<'a, T> {
    inner: Arc<T>,
    nullifiers: bool,
    compressed: bool,
    taken: Option<&'a mut Option<EncodedBlockFrameStream>>,
}

impl<'a, T> ServerStreamingService<proto::BlockRange> for TakeRangeFrames<'a, T>
where
    T: CompactTxStreamer + EncodedBlockRangeFrames,
{
    type Response = EncodedCompactBlock;
    type ResponseStream =
        EitherRangeStream<T::GetBlockRangeStream, T::GetBlockRangeNullifiersStream>;
    type Future =
        Pin<Box<dyn Future<Output = Result<Response<Self::ResponseStream>, Status>> + Send + 'a>>;

    fn call(&mut self, request: Request<proto::BlockRange>) -> Self::Future {
        let inner = Arc::clone(&self.inner);
        let nullifiers = self.nullifiers;
        let compressed = self.compressed;
        let taken = self.taken.take();
        Box::pin(async move {
            let fallback_request = if compressed {
                request
            } else {
                let outcome = if nullifiers {
                    inner.get_block_range_nullifiers_frames(request).await?
                } else {
                    inner.get_block_range_frames(request).await?
                };
                match outcome {
                    EncodedRangeFrames::Frames(response) => {
                        let (metadata, stream, extensions) = response.into_parts();
                        if let Some(slot) = taken {
                            *slot = Some(stream);
                        }
                        return Ok(Response::from_parts(
                            metadata,
                            EitherRangeStream::Empty,
                            extensions,
                        ));
                    }
                    EncodedRangeFrames::Fallback(request) => request,
                }
            };
            if nullifiers {
                let response = inner.get_block_range_nullifiers(fallback_request).await?;
                Ok(response.map(|stream| EitherRangeStream::Nullifiers(Box::pin(stream))))
            } else {
                let response = inner.get_block_range(fallback_request).await?;
                Ok(response.map(|stream| EitherRangeStream::Full(Box::pin(stream))))
            }
        })
    }
}

/// Handles `GetBlockRange` (`nullifiers = false`) or `GetBlockRangeNullifiers`
/// (`nullifiers = true`) for [`EncodedRangeServer`].
async fn server_streaming<T, B>(
    inner: Arc<T>,
    nullifiers: bool,
    request: http::Request<B>,
    config: RangeServerConfig,
) -> http::Response<Body>
where
    T: CompactTxStreamer + EncodedBlockRangeFrames,
    B: http_body::Body + Send + 'static,
    B::Error: Into<StdError> + Send,
{
    let compressed = negotiates_compression(request.headers(), config.send_compression);
    server_streaming_with_mode(inner, nullifiers, request, config, compressed).await
}

pub(crate) async fn server_streaming_with_mode<T, B>(
    inner: Arc<T>,
    nullifiers: bool,
    request: http::Request<B>,
    config: RangeServerConfig,
    compressed: bool,
) -> http::Response<Body>
where
    T: CompactTxStreamer + EncodedBlockRangeFrames,
    B: http_body::Body + Send + 'static,
    B::Error: Into<StdError> + Send,
{
    let codec = ProstCodec::<EncodedCompactBlock, proto::BlockRange>::default();
    let mut grpc = Grpc::new(codec)
        .apply_compression_config(config.accept_compression, config.send_compression)
        .apply_max_message_size_config(
            config.max_decoding_message_size,
            config.max_encoding_message_size,
        );
    let mut taken = None;
    let response = grpc
        .server_streaming(
            TakeRangeFrames { inner, nullifiers, compressed, taken: Some(&mut taken) },
            request,
        )
        .await;
    finish_encoded_body(response, taken, config.max_encoding_message_size)
}

pub(crate) fn negotiates_compression(
    headers: &http::HeaderMap,
    mut enabled: EnabledCompressionEncodings,
) -> bool {
    if enabled.is_empty() {
        return false;
    }
    accepts_any_encoding(headers, std::iter::from_fn(move || enabled.pop().map(|e| e.to_string())))
}

pub(crate) fn accepts_any_encoding(
    headers: &http::HeaderMap,
    mut enabled: impl Iterator<Item = impl AsRef<str>>,
) -> bool {
    let Some(accepts) = headers.get("grpc-accept-encoding").and_then(|header| header.to_str().ok())
    else {
        return false;
    };
    enabled.any(|encoding| {
        let encoding = encoding.as_ref();
        accepts.split(',').any(|accepted| accepted.trim() == encoding)
    })
}

fn finish_encoded_body(
    response: http::Response<Body>,
    taken: Option<EncodedBlockFrameStream>,
    max_message_size: Option<usize>,
) -> http::Response<Body> {
    let Some(frames) = taken else {
        return response;
    };
    let (parts, _) = response.into_parts();
    http::Response::from_parts(parts, Body::new(EncodedFrameBody::new(frames, max_message_size)))
}
