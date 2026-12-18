//! Uncompressed gRPC message framing and chunk batching for compact block ranges.

use std::{collections::VecDeque, fmt, mem};

use prost::bytes::{BufMut as _, Bytes, BytesMut};
use tonic::Status;

/// Bytes before each gRPC message payload: 1-byte compression flag (`0`) + 4-byte big-endian
/// payload length.
pub const GRPC_FRAME_PREFIX_LEN: usize = 5;

/// Target flush size for the opening data frame of a stream (`8 KiB`) to coalesce small blocks
/// while emitting an early chunk.
pub(crate) const FIRST_BATCH_BYTES: usize = 8 * 1024;

/// Target flush size for steady-state data frames (`32 KiB`), matching tonic's default yield
/// threshold.
pub(crate) const BATCH_BYTES: usize = 32 * 1024;

/// Batches raw protobuf `CompactBlock` payloads directly into gRPC length-prefixed
/// [`EncodedBlockFrame`] buffers.
///
/// The opening frame flushes once it reaches 8 KiB, the second finishes the initial 32 KiB window,
/// and subsequent frames flush at 32 KiB.
#[derive(Debug, Default)]
pub struct EncodedBlockBatcher {
    frames: VecDeque<EncodedBlockFrame>,
    staged: BytesMut,
    max_payload_len: usize,
    sent_data: bool,
    sent_of_batch: usize,
}

impl EncodedBlockBatcher {
    /// Starts a new batcher for one uncompressed range stream.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends one raw `CompactBlock` protobuf payload (without a gRPC prefix), writing its 5-byte
    /// uncompressed gRPC frame header directly into the staged buffer.
    pub fn push_payload(&mut self, payload: &[u8]) -> Result<(), Status> {
        let payload_len = u32::try_from(payload.len()).map_err(|_| {
            Status::resource_exhausted(format!(
                "Cannot return body with more than 4GB of data but got {} bytes",
                payload.len()
            ))
        })?;
        let framed_len = GRPC_FRAME_PREFIX_LEN + payload.len();
        if !self.sent_data && !self.staged.is_empty() && framed_len >= BATCH_BYTES {
            self.flush_staged(true);
        }
        if self.staged.is_empty() {
            let target = if framed_len >= BATCH_BYTES {
                framed_len
            } else if self.sent_data {
                BATCH_BYTES.saturating_sub(self.sent_of_batch) + 4 * 1024
            } else {
                FIRST_BATCH_BYTES + 1024
            };
            let reserve = target.max(framed_len);
            if self.staged.capacity() < reserve {
                self.staged.reserve(reserve);
            }
        } else {
            self.staged.reserve(framed_len);
        }
        self.staged.put_u8(0);
        self.staged.put_u32(payload_len);
        self.staged.put_slice(payload);
        self.max_payload_len = self.max_payload_len.max(payload.len());
        self.flush_if_due();
        Ok(())
    }

    /// Returns whether at least one complete frame is queued and ready to yield.
    #[must_use]
    pub fn has_ready_frame(&self) -> bool {
        !self.frames.is_empty()
    }

    /// Pops the next ready frame, if any.
    pub fn pop_frame(&mut self) -> Option<EncodedBlockFrame> {
        self.frames.pop_front()
    }

    /// Flushes any staged bytes into a ready frame, for end-of-stream or before an error.
    pub fn flush(&mut self) {
        self.flush_staged(false);
    }

    fn flush_if_due(&mut self) {
        let len = self.staged.len();
        if !self.sent_data && (FIRST_BATCH_BYTES..BATCH_BYTES).contains(&len) {
            self.flush_staged(false);
            self.sent_of_batch = len;
            return;
        }
        if len + self.sent_of_batch >= BATCH_BYTES {
            self.flush_staged(false);
        }
    }

    fn flush_staged(&mut self, open_batch: bool) {
        if self.staged.is_empty() {
            return;
        }
        self.sent_data = true;
        self.sent_of_batch = 0;
        let max_payload_len = mem::replace(&mut self.max_payload_len, 0);
        let bytes = if self.staged.capacity() <= self.staged.len().saturating_mul(2) {
            self.staged.split().freeze()
        } else {
            let copied = Bytes::copy_from_slice(&self.staged);
            self.staged.clear();
            copied
        };
        self.frames.push_back(EncodedBlockFrame { bytes, max_payload_len, open_batch });
    }
}

/// One pre-framed chunk of an uncompressed `GetBlockRange` or `GetBlockRangeNullifiers` response,
/// containing one or more complete length-prefixed gRPC messages (`[0u8, be_u32_len, payload]`).
#[derive(Clone, Eq, PartialEq)]
pub struct EncodedBlockFrame {
    bytes: Bytes,
    max_payload_len: usize,
    open_batch: bool,
}

impl EncodedBlockFrame {
    /// The complete wire bytes of this chunk, ready to send as an HTTP/2 `DATA` frame.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The largest single protobuf payload length carried by this chunk.
    #[must_use]
    pub const fn max_payload_len(&self) -> usize {
        self.max_payload_len
    }

    pub(crate) fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub(crate) const fn is_open_batch(&self) -> bool {
        self.open_batch
    }
}

impl fmt::Debug for EncodedBlockFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncodedBlockFrame")
            .field("bytes_len", &self.bytes.len())
            .field("max_payload_len", &self.max_payload_len)
            .field("open_batch", &self.open_batch)
            .finish()
    }
}
