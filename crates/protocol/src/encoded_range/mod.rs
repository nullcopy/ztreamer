//! Pre-framed, pre-batched uncompressed gRPC streaming for `GetBlockRange` and
//! `GetBlockRangeNullifiers`.
//!
//! When a request does not negotiate response compression, [`EncodedBlockBatcher`] writes the
//! 5-byte uncompressed gRPC frame header (`[0u8, be_u32_len]`) and raw protobuf `CompactBlock`
//! bytes directly into 8 KiB opening / 32 KiB subsequent `Bytes` chunks. [`EncodedRangeServer`]
//! streams those chunks straight to HTTP/2 as `DATA` frames and emits gRPC trailers on completion
//! or error, bypassing tonic's per-message `ProstEncoder` and its extra copy.

mod batcher;
mod body;
mod server;

use std::fmt;

use tonic::{Request, Response, Status};

use crate::{RpcStream, proto};

pub use self::{
    batcher::{EncodedBlockBatcher, EncodedBlockFrame, GRPC_FRAME_PREFIX_LEN},
    server::EncodedRangeServer,
};

/// Optional fast path for serving uncompressed `GetBlockRange` and `GetBlockRangeNullifiers`
/// streams directly from pre-framed [`EncodedBlockFrame`] chunks.
///
/// Registering a service with [`EncodedRangeServer`] dispatches uncompressed range requests to
/// this trait while delegating compressed requests and every other RPC to
/// [`CompactTxStreamer`](crate::wire::compact_tx_streamer_server::CompactTxStreamer). Services
/// registered with the generated
/// [`CompactTxStreamerServer`](crate::wire::compact_tx_streamer_server::CompactTxStreamerServer)
/// do not need to implement this trait.
///
/// # Implementation guide
///
/// - **Wire parity**: each [`EncodedBlockFrame`] emitted by the stream must contain the exact same
///   protobuf `CompactBlock` payloads, in the same order, that
///   [`CompactTxStreamer::get_block_range`](crate::wire::compact_tx_streamer_server::CompactTxStreamer::get_block_range)
///   or
///   [`CompactTxStreamer::get_block_range_nullifiers`](crate::wire::compact_tx_streamer_server::CompactTxStreamer::get_block_range_nullifiers)
///   would yield for the same request.
/// - **Fallback before admission**: when a request must use the standard per-message encoder (for
///   example, transparent overlays), return [`EncodedRangeFrames::Fallback`] with the original
///   request before acquiring any range permit or opening resources so the fallback call does not
///   double-admit.
/// - **Pre-stream errors**: returning `Err(status)` produces tonic's headers-only gRPC error
///   response without opening a response body stream.
/// - **Mid-stream errors**: returning `Err(status)` from the frame stream flushes gRPC error
///   trailers and ends the response; the stream should terminate after its first error.
#[tonic::async_trait]
pub trait EncodedBlockRangeFrames: Send + Sync + 'static {
    /// Opens a pre-framed uncompressed `GetBlockRange` stream, or returns
    /// [`EncodedRangeFrames::Fallback`] to fall back to
    /// [`CompactTxStreamer::get_block_range`](crate::wire::compact_tx_streamer_server::CompactTxStreamer::get_block_range).
    async fn get_block_range_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        Ok(EncodedRangeFrames::Fallback(request))
    }

    /// Opens a pre-framed uncompressed `GetBlockRangeNullifiers` stream, or returns
    /// [`EncodedRangeFrames::Fallback`] to fall back to
    /// [`CompactTxStreamer::get_block_range_nullifiers`](crate::wire::compact_tx_streamer_server::CompactTxStreamer::get_block_range_nullifiers).
    async fn get_block_range_nullifiers_frames(
        &self,
        request: Request<proto::BlockRange>,
    ) -> Result<EncodedRangeFrames, Status> {
        Ok(EncodedRangeFrames::Fallback(request))
    }
}

/// A stream of pre-framed, pre-batched uncompressed gRPC data chunks.
pub type EncodedBlockFrameStream = RpcStream<EncodedBlockFrame>;

/// Result of attempting to open a range stream on the uncompressed pre-framed fast path.
pub enum EncodedRangeFrames {
    /// Serve the response from pre-framed [`EncodedBlockFrame`] chunks.
    Frames(Response<EncodedBlockFrameStream>),
    /// Fall back to the standard tonic per-message encoder with the decoded request.
    Fallback(Request<proto::BlockRange>),
}

impl fmt::Debug for EncodedRangeFrames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frames(response) => f
                .debug_struct("Frames")
                .field("metadata", response.metadata())
                .finish_non_exhaustive(),
            Self::Fallback(request) => f.debug_tuple("Fallback").field(request).finish(),
        }
    }
}

#[cfg(test)]
mod tests;
