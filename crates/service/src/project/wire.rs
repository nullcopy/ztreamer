//! Wire-level projection of encoded compact blocks without decoding into Prost structs.

use tonic::Status;
use ztreamer_chain::codec::CodecError;
use ztreamer_index::index::IndexError;
use ztreamer_protocol::EncodedCompactBlock;

use super::{
    PoolSelection,
    fields::{WireField, WireFields},
};

// Field numbers in `compact_formats.proto`.
const BLOCK_VTX: u64 = 7;
const BLOCK_CHAIN_METADATA: u64 = 8;
const TX_SPENDS: u64 = 4;
const TX_OUTPUTS: u64 = 5;
const TX_ACTIONS: u64 = 6;
const TX_IRONWOOD_ACTIONS: u64 = 9;
const ACTION_NULLIFIER: u64 = 1;
const EMPTY_CHAIN_METADATA: [u8; 2] = [((BLOCK_CHAIN_METADATA as u8) << 3) | 2, 0];

/// Stateful wire-level projector for encoded compact blocks.
///
/// Reuses one internal transaction scratch buffer across a stream of blocks so hot-path filtering
/// and nullifier projection avoid per-transaction allocations.
#[derive(Debug)]
pub(crate) struct WireProjector {
    pools: PoolSelection,
    nullifiers: bool,
    tx_buf: Vec<u8>,
}

impl WireProjector {
    /// Creates a wire projector for the selected pools and nullifier mode.
    pub(crate) const fn new(pools: PoolSelection, nullifiers: bool) -> Self {
        Self { pools, nullifiers, tx_buf: Vec::new() }
    }

    /// Projects an encoded compact block as [`super::project_block`] does, without decoding.
    ///
    /// Copies each kept field verbatim and skips each dropped field. For a shielded index record
    /// encoded by Prost with `chain_metadata` present, the output bytes match the Prost encoding
    /// of [`super::project_block`]. Does not add transparent data.
    pub(crate) fn project_block(
        &mut self,
        block: &EncodedCompactBlock,
    ) -> Result<EncodedCompactBlock, Status> {
        let raw = block.to_bytes();
        let mut projected = Vec::new();
        let passthrough = self
            .project_fields(&raw, &mut projected)
            .map_err(|error| Status::from(IndexError::from(error)))?;
        if passthrough {
            return Ok(EncodedCompactBlock::from_encoded(raw));
        }
        Ok(EncodedCompactBlock::from_encoded(projected.into()))
    }

    /// Appends the wire projection of one encoded compact block `block` to `out`, reusing the
    /// internal transaction scratch buffer.
    ///
    /// On error, `out` is truncated back to its length before the call.
    pub(crate) fn project_into(
        &mut self,
        block: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let start_len = out.len();
        match self.project_fields(block, out) {
            Ok(true) => {
                out.extend_from_slice(block);
                Ok(())
            }
            Ok(false) => Ok(()),
            Err(error) => {
                out.truncate(start_len);
                Err(error)
            }
        }
    }

    /// Projects `block` into `out` in one pass. Returns `Ok(true)` when `block` is a passthrough
    /// (nothing was written to `out`, and the caller may copy or slice `block` directly).
    pub(crate) fn project_fields(
        &mut self,
        block: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<bool, CodecError> {
        let mut modified = false;
        let mut pending_start = 0;
        let mut pending_end = 0;
        let mut fields = WireFields::new(block);
        while let Some(field) = fields.next() {
            let field = field?;
            let field_end = block.len() - fields.remaining();
            match field.number {
                BLOCK_VTX => match self.project_transaction(field.value)? {
                    TxProjection::Passthrough => pending_end = field_end,
                    TxProjection::Dropped => {
                        out.extend_from_slice(&block[pending_start..pending_end]);
                        modified = true;
                        pending_start = field_end;
                        pending_end = field_end;
                    }
                    TxProjection::Projected => {
                        out.extend_from_slice(&block[pending_start..pending_end]);
                        WireField::write_len(BLOCK_VTX, &self.tx_buf, out);
                        modified = true;
                        pending_start = field_end;
                        pending_end = field_end;
                    }
                },
                BLOCK_CHAIN_METADATA if self.nullifiers && field.bytes != EMPTY_CHAIN_METADATA => {
                    out.extend_from_slice(&block[pending_start..pending_end]);
                    out.extend_from_slice(&EMPTY_CHAIN_METADATA);
                    modified = true;
                    pending_start = field_end;
                    pending_end = field_end;
                }
                _ => pending_end = field_end,
            }
        }
        if !modified {
            return Ok(true);
        }
        out.extend_from_slice(&block[pending_start..pending_end]);
        Ok(false)
    }

    /// Projects one encoded compact transaction. Only when a field is dropped or rewritten are
    /// bytes written into `self.tx_buf`.
    fn project_transaction(&mut self, transaction: &[u8]) -> Result<TxProjection, CodecError> {
        let mut kept_shielded = false;
        let mut modified = false;
        let mut fields = WireFields::new(transaction);
        while let Some(field) = fields.next() {
            let field = field?;
            let keep = match field.number {
                TX_SPENDS => self.pools.sapling,
                TX_OUTPUTS => self.pools.sapling && !self.nullifiers,
                TX_ACTIONS => self.pools.orchard,
                TX_IRONWOOD_ACTIONS => self.pools.ironwood,
                _ => {
                    if modified {
                        self.tx_buf.extend_from_slice(field.bytes);
                    }
                    continue;
                }
            };
            let field_start = transaction.len() - fields.remaining() - field.bytes.len();
            if !keep {
                if !modified {
                    self.tx_buf.clear();
                    self.tx_buf.extend_from_slice(&transaction[..field_start]);
                    modified = true;
                }
                continue;
            }
            kept_shielded = true;
            if !self.nullifiers || field.number == TX_SPENDS {
                if modified {
                    self.tx_buf.extend_from_slice(field.bytes);
                }
                continue;
            }
            let nullifier = extract_action_nullifier(field.value)?;
            if !modified {
                self.tx_buf.clear();
                self.tx_buf.extend_from_slice(&transaction[..field_start]);
                modified = true;
            }
            WireField::write_len(field.number, nullifier, &mut self.tx_buf);
        }
        // As in `project_block`, a nullifier projection keeps each transaction.
        if !kept_shielded && !self.nullifiers {
            Ok(TxProjection::Dropped)
        } else if modified {
            Ok(TxProjection::Projected)
        } else {
            Ok(TxProjection::Passthrough)
        }
    }
}

enum TxProjection {
    Passthrough,
    Dropped,
    Projected,
}

/// Extracts the encoded `nullifier` field (tag + length + bytes) from one Orchard or Ironwood
/// action without allocating. If the singular field appears more than once on the wire, the last
/// occurrence wins, matching Prost decoding semantics.
fn extract_action_nullifier(action: &[u8]) -> Result<&[u8], CodecError> {
    let mut nullifier: &[u8] = &[];
    for field in WireFields::new(action) {
        let field = field?;
        if field.number == ACTION_NULLIFIER {
            nullifier = field.bytes;
        }
    }
    Ok(nullifier)
}
