//! HTTP response body streaming pre-framed uncompressed gRPC chunks and terminal trailers.
//!
//! When a `max_message_size` encoding limit is configured, [`EncodedFrameBody`] checks each
//! frame's `max_payload_len` before emitting it so no oversized message ever reaches the wire.
//! Already-emitted earlier frames form a valid gRPC prefix preceding the `OUT_OF_RANGE` trailer.
//! If an opening batch was split immediately ahead of a `>= 32 KiB` frame (`open_batch`), the body
//! peeks the companion frame and drops the opening prefix when that companion exceeds the limit.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use http_body::Frame;
use prost::bytes::Bytes;
use tonic::{Status, codegen::http};

use super::{EncodedBlockFrame, EncodedBlockFrameStream, GRPC_FRAME_PREFIX_LEN};

/// An uncompressed gRPC server response body streaming pre-framed [`EncodedBlockFrame`] chunks.
pub(crate) struct EncodedFrameBody {
    frames: EncodedBlockFrameStream,
    max_message_size: Option<usize>,
    peeked: Option<Result<EncodedBlockFrame, Status>>,
    source_done: bool,
    is_end_stream: bool,
}

impl EncodedFrameBody {
    pub(crate) fn new(frames: EncodedBlockFrameStream, max_message_size: Option<usize>) -> Self {
        Self { frames, max_message_size, peeked: None, source_done: false, is_end_stream: false }
    }

    fn poll_next_item(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<EncodedBlockFrame, Status>>> {
        if let Some(buffered) = self.peeked.take() {
            return Poll::Ready(Some(buffered));
        }
        if self.source_done {
            return Poll::Ready(None);
        }
        let poll = self.frames.as_mut().poll_next(cx);
        if matches!(poll, Poll::Ready(None)) {
            self.source_done = true;
        }
        poll
    }

    fn trailers(&mut self, status: &Status) -> Result<Frame<Bytes>, Status> {
        self.is_end_stream = true;
        let mut trailers = http::HeaderMap::new();
        status.add_header(&mut trailers)?;
        Ok(Frame::trailers(trailers))
    }

    fn accept_frame(
        &mut self,
        cx: &mut Context<'_>,
        frame: EncodedBlockFrame,
    ) -> Result<Frame<Bytes>, Status> {
        if let Some(limit) = self.max_message_size {
            if frame.max_payload_len() > limit {
                let found = first_oversized_payload(frame.as_bytes(), limit);
                return Err(oversized_message_status(found, limit));
            }
            if frame.is_open_batch()
                && let Poll::Ready(Some(next_item)) = self.poll_next_item(cx)
            {
                if let Ok(ref next_frame) = next_item
                    && next_frame.max_payload_len() > limit
                {
                    let found = first_oversized_payload(next_frame.as_bytes(), limit);
                    return Err(oversized_message_status(found, limit));
                }
                self.peeked = Some(next_item);
            }
        }
        Ok(Frame::data(frame.into_bytes()))
    }
}

impl http_body::Body for EncodedFrameBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        if this.is_end_stream {
            return Poll::Ready(None);
        }
        match this.poll_next_item(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(Some(this.trailers(&Status::ok("")))),
            Poll::Ready(Some(Err(status))) => Poll::Ready(Some(this.trailers(&status))),
            Poll::Ready(Some(Ok(frame))) => match this.accept_frame(cx, frame) {
                Ok(data) => Poll::Ready(Some(Ok(data))),
                Err(status) => Poll::Ready(Some(this.trailers(&status))),
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        self.is_end_stream
    }
}

fn oversized_message_status(found: usize, limit: usize) -> Status {
    Status::out_of_range(format!(
        "Error, encoded message length too large: found {found} bytes, the limit is: {limit} bytes"
    ))
}

fn first_oversized_payload(mut batch: &[u8], limit: usize) -> usize {
    while let Some((prefix, rest)) = batch.split_at_checked(GRPC_FRAME_PREFIX_LEN) {
        let len_bytes: [u8; 4] = prefix[1..].try_into().unwrap_or([0; 4]);
        let payload_len = usize::try_from(u32::from_be_bytes(len_bytes)).unwrap_or(usize::MAX);
        if payload_len > limit {
            return payload_len;
        }
        let Some((_, after)) = rest.split_at_checked(payload_len) else {
            break;
        };
        batch = after;
    }
    limit.saturating_add(1)
}
