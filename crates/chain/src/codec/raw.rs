//! Borrowed view of one stored compact-block record envelope and raw protobuf payload.

use zakura_chain::block;

use super::{CodecError, protobuf_envelope};

/// A borrowed view of one stored block record: its verified envelope header and raw protobuf
/// `CompactBlock` payload slice (without a gRPC prefix).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockRef<'a> {
    /// Block height from the record envelope.
    pub height: u32,
    /// Block hash from the record envelope.
    pub hash: block::Hash,
    /// Parent block hash from the record envelope.
    pub previous_hash: block::Hash,
    /// Raw protobuf `CompactBlock` payload bytes.
    pub payload: &'a [u8],
}

impl<'a> RawBlockRef<'a> {
    /// Parses one stored block record envelope without copying its protobuf payload.
    ///
    /// Checks the record envelope version, length, and bounds, then borrows the payload slice
    /// without parsing protobuf fields or comparing them against the envelope header.
    pub fn decode(bytes: &'a [u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        Ok(Self { height, hash, previous_hash, payload })
    }
}
