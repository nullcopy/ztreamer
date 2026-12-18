//! Cursor-based byte reader for selective Zcash transaction parsing.

use crate::{
    Digest,
    epk_shift::shifted_ephemeral_key,
    types::{CompactSaplingOutput, CompactShieldedAction},
};
use zakura_chain::{amount, orchard, parameters::NetworkUpgrade, sapling};

use super::{
    COMPACT_CIPHERTEXT_BYTES, GROTH16_JOINSPLIT_BYTES, MAX_TRANSACTION_BYTES, MAX_VECTOR_ITEMS,
    ORCHARD_ACTION_BYTES, ORCHARD_PROOF_BASE_BYTES, ORCHARD_PROOF_PER_ACTION_BYTES,
    SAPLING_OUTPUT_PREFIX_BYTES, SAPLING_SPEND_PREFIX_BYTES, SAPLING_V4_OUTPUT_BYTES,
    SAPLING_V4_SPEND_BYTES, TransactionParseError,
};

const ORCHARD_ALLOWED_FLAGS: u8 =
    orchard::Flags::ENABLE_SPENDS.bits() | orchard::Flags::ENABLE_OUTPUTS.bits();
const IRONWOOD_ALLOWED_FLAGS: u8 =
    ORCHARD_ALLOWED_FLAGS | orchard::Flags::ENABLE_CROSS_ADDRESS.bits();

/// Bounds-checked little-endian slice reader with an optional base offset for nested payloads.
pub(crate) struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
    base_offset: usize,
}

impl<'a> Reader<'a> {
    pub(crate) const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0, base_offset: 0 }
    }

    pub(crate) const fn with_base(bytes: &'a [u8], base_offset: usize) -> Self {
        Self { bytes, offset: 0, base_offset }
    }

    pub(crate) const fn offset(&self) -> usize {
        self.base_offset + self.offset
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], TransactionParseError> {
        let error_offset = self.offset();
        let end = self
            .offset
            .checked_add(len)
            .ok_or(TransactionParseError::LengthLimit { offset: error_offset })?;
        let bytes = self
            .bytes
            .get(self.offset..end)
            .ok_or(TransactionParseError::Truncated { offset: error_offset })?;
        self.offset = end;
        Ok(bytes)
    }

    pub(crate) fn skip(&mut self, len: usize) -> Result<(), TransactionParseError> {
        self.take(len).map(|_| ())
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], TransactionParseError> {
        Ok(self.take(N)?.try_into().expect("length was checked"))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, TransactionParseError> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub(crate) fn i64(&mut self) -> Result<i64, TransactionParseError> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    pub(crate) fn compact_size(&mut self, max: usize) -> Result<usize, TransactionParseError> {
        let start = self.offset();
        let first = self.array::<1>()?[0];
        let value = match first {
            0..=252 => u64::from(first),
            253 => {
                let value = u16::from_le_bytes(self.array()?);
                if value < 253 {
                    return Err(TransactionParseError::NonCanonicalCompactSize { offset: start });
                }
                u64::from(value)
            }
            254 => {
                let value = self.u32()?;
                if value <= u32::from(u16::MAX) {
                    return Err(TransactionParseError::NonCanonicalCompactSize { offset: start });
                }
                u64::from(value)
            }
            255 => {
                let value = u64::from_le_bytes(self.array()?);
                if value <= u64::from(u32::MAX) {
                    return Err(TransactionParseError::NonCanonicalCompactSize { offset: start });
                }
                value
            }
        };
        let value = usize::try_from(value)
            .ok()
            .filter(|value| *value <= max)
            .ok_or(TransactionParseError::LengthLimit { offset: start })?;
        Ok(value)
    }

    pub(crate) fn count(&mut self) -> Result<usize, TransactionParseError> {
        self.compact_size(MAX_VECTOR_ITEMS)
    }

    pub(crate) fn ensure_items(
        &self,
        count: usize,
        size: usize,
    ) -> Result<(), TransactionParseError> {
        let error_offset = self.offset();
        let bytes = count
            .checked_mul(size)
            .ok_or(TransactionParseError::LengthLimit { offset: error_offset })?;
        if bytes > self.bytes.len() - self.offset {
            return Err(TransactionParseError::Truncated { offset: error_offset });
        }
        Ok(())
    }

    pub(crate) fn version_group(&mut self, expected: u32) -> Result<(), TransactionParseError> {
        let actual = self.u32()?;
        if actual != expected {
            return Err(TransactionParseError::VersionGroup { actual, expected });
        }
        Ok(())
    }

    /// Reads and validates a 4-byte little-endian consensus branch ID against `min_upgrade`,
    /// returning the raw wire bytes for ZIP-244 personalization.
    pub(crate) fn consensus_branch_id(
        &mut self,
        min_upgrade: NetworkUpgrade,
    ) -> Result<[u8; 4], TransactionParseError> {
        let offset = self.offset();
        let raw: [u8; 4] = self.array()?;
        let upgrade = NetworkUpgrade::try_from(u32::from_le_bytes(raw)).map_err(|_| {
            TransactionParseError::InvalidStructure {
                offset,
                reason: "unrecognized consensus branch ID",
            }
        })?;
        if upgrade < min_upgrade {
            return Err(TransactionParseError::InvalidStructure {
                offset,
                reason: "consensus branch ID predates transaction version",
            });
        }
        Ok(raw)
    }

    pub(crate) fn transparent_bundle(&mut self) -> Result<(), TransactionParseError> {
        let inputs = self.count()?;
        for _ in 0..inputs {
            self.skip(36)?;
            let script = self.compact_size(MAX_TRANSACTION_BYTES)?;
            self.skip(script)?;
            self.skip(4)?;
        }
        let outputs = self.count()?;
        for _ in 0..outputs {
            self.skip(8)?;
            let script = self.compact_size(MAX_TRANSACTION_BYTES)?;
            self.skip(script)?;
        }
        Ok(())
    }

    pub(crate) fn joinsplits(&mut self, item_size: usize) -> Result<(), TransactionParseError> {
        let count = self.count()?;
        self.skip_items(count, item_size)?;
        if count > 0 {
            self.skip(96)?;
        }
        Ok(())
    }

    pub(crate) fn sapling_v4(
        &mut self,
        value_balance: i64,
        balance_offset: usize,
    ) -> Result<(Vec<Digest>, Vec<CompactSaplingOutput>), TransactionParseError> {
        validate_value_balance(value_balance, balance_offset)?;

        let spend_count = self.count()?;
        self.ensure_items(spend_count, SAPLING_V4_SPEND_BYTES)?;
        let mut spends = Vec::with_capacity(spend_count);
        for _ in 0..spend_count {
            self.skip(64)?;
            spends.push(self.array()?);
            self.skip(SAPLING_V4_SPEND_BYTES - 96)?;
        }

        let output_count = self.count()?;
        self.ensure_items(output_count, SAPLING_V4_OUTPUT_BYTES)?;
        let mut outputs = Vec::with_capacity(output_count);
        for _ in 0..output_count {
            outputs.push(self.sapling_output(true)?);
        }

        self.joinsplits(GROTH16_JOINSPLIT_BYTES)?;
        if spend_count > 0 || output_count > 0 {
            self.skip(64)?;
        } else if value_balance != 0 {
            return Err(TransactionParseError::InvalidStructure {
                offset: balance_offset,
                reason: "v4 transaction with no Sapling spends or outputs must have zero value balance",
            });
        }
        Ok((spends, outputs))
    }

    pub(crate) fn sapling_v5(
        &mut self,
    ) -> Result<(Vec<Digest>, Vec<CompactSaplingOutput>), TransactionParseError> {
        let (spends, outputs) = self.sapling_prefixes()?;

        if !spends.is_empty() || !outputs.is_empty() {
            let balance_offset = self.offset();
            let value_balance = self.i64()?;
            validate_value_balance(value_balance, balance_offset)?;
            if !spends.is_empty() {
                self.skip(32)?;
            }
            self.skip_items(spends.len(), 192 + 64)?;
            self.skip_items(outputs.len(), 192)?;
            self.skip(64)?;
        }
        Ok((spends, outputs))
    }

    pub(crate) fn sapling_prefixes(
        &mut self,
    ) -> Result<(Vec<Digest>, Vec<CompactSaplingOutput>), TransactionParseError> {
        let spend_count = self.count()?;
        self.ensure_items(spend_count, SAPLING_SPEND_PREFIX_BYTES)?;
        let mut spends = Vec::with_capacity(spend_count);
        for _ in 0..spend_count {
            self.skip(32)?;
            spends.push(self.array()?);
            self.skip(SAPLING_SPEND_PREFIX_BYTES - 64)?;
        }

        let output_count = self.count()?;
        self.ensure_items(output_count, SAPLING_OUTPUT_PREFIX_BYTES)?;
        let mut outputs = Vec::with_capacity(output_count);
        for _ in 0..output_count {
            outputs.push(self.sapling_output(false)?);
        }

        Ok((spends, outputs))
    }

    pub(crate) fn actions(
        &mut self,
        allow_cross_address: bool,
    ) -> Result<Vec<CompactShieldedAction>, TransactionParseError> {
        let actions = self.action_prefixes()?;

        if !actions.is_empty() {
            let flags_offset = self.offset();
            let flags = self.array::<1>()?[0];
            validate_orchard_flags(flags, allow_cross_address, flags_offset)?;
            let balance_offset = self.offset();
            let value_balance = self.i64()?;
            validate_value_balance(value_balance, balance_offset)?;
            self.skip(32)?;
            let proof_offset = self.offset();
            let proof = self.compact_size(MAX_TRANSACTION_BYTES)?;
            validate_orchard_proof_len(actions.len(), proof, proof_offset)?;
            self.skip(proof)?;
            self.skip_items(actions.len(), 64)?;
            self.skip(64)?;
        }
        Ok(actions)
    }

    pub(crate) fn action_prefixes(
        &mut self,
    ) -> Result<Vec<CompactShieldedAction>, TransactionParseError> {
        let count = self.count()?;
        self.ensure_items(count, ORCHARD_ACTION_BYTES)?;
        let mut actions = Vec::with_capacity(count);
        for _ in 0..count {
            self.skip(32)?;
            let nullifier = self.array()?;
            self.skip(32)?;
            let cmx_offset = self.offset();
            let commitment = self.array()?;
            validate_orchard_cmx(&commitment, cmx_offset)?;
            let ephemeral_key = self.array()?;
            let ciphertext = self.array()?;
            self.skip(580 - COMPACT_CIPHERTEXT_BYTES + 80)?;
            actions.push(CompactShieldedAction {
                nullifier,
                commitment,
                ephemeral_key_shifted: shifted_ephemeral_key(&ephemeral_key),
                ephemeral_key,
                ciphertext,
            });
        }
        Ok(actions)
    }

    pub(crate) const fn finish(&self) -> Result<(), TransactionParseError> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(TransactionParseError::TrailingBytes { offset: self.offset() })
        }
    }

    pub(crate) fn skip_items(
        &mut self,
        count: usize,
        size: usize,
    ) -> Result<(), TransactionParseError> {
        let bytes = count
            .checked_mul(size)
            .ok_or(TransactionParseError::LengthLimit { offset: self.offset() })?;
        self.skip(bytes)
    }

    fn sapling_output(
        &mut self,
        includes_proof: bool,
    ) -> Result<CompactSaplingOutput, TransactionParseError> {
        self.skip(32)?;
        let cmu_offset = self.offset();
        let cmu = self.array()?;
        validate_sapling_cmu(&cmu, cmu_offset)?;
        let ephemeral_key = self.array()?;
        let ciphertext = self.array()?;
        self.skip(580 - COMPACT_CIPHERTEXT_BYTES + 80)?;
        if includes_proof {
            self.skip(SAPLING_V4_OUTPUT_BYTES - SAPLING_OUTPUT_PREFIX_BYTES)?;
        }
        Ok(CompactSaplingOutput { cmu, ephemeral_key, ciphertext })
    }
}

/// Validates that a Sapling note commitment (`cmu`) is a canonical field encoding accepted by
/// the note commitment tree.
fn validate_sapling_cmu(bytes: &[u8; 32], offset: usize) -> Result<(), TransactionParseError> {
    if bool::from(sapling::tree::NoteCommitmentUpdate::from_bytes(bytes).is_none()) {
        return Err(TransactionParseError::InvalidStructure {
            offset,
            reason: "non-canonical sapling note commitment",
        });
    }
    Ok(())
}

/// Validates that an Orchard or Ironwood note commitment (`cmx`) is a canonical Pallas base-field
/// encoding accepted by the note commitment tree.
fn validate_orchard_cmx(bytes: &[u8; 32], offset: usize) -> Result<(), TransactionParseError> {
    if orchard::tree::Node::try_from(*bytes).is_err() {
        return Err(TransactionParseError::InvalidStructure {
            offset,
            reason: "non-canonical orchard note commitment",
        });
    }
    Ok(())
}

/// Returns the canonical Halo2 proof length in bytes for `action_count` Orchard/Ironwood actions.
pub(crate) const fn expected_orchard_proof_size(action_count: usize) -> Option<usize> {
    match action_count.checked_mul(ORCHARD_PROOF_PER_ACTION_BYTES) {
        Some(per_action) => per_action.checked_add(ORCHARD_PROOF_BASE_BYTES),
        None => None,
    }
}

/// Validates that a signed Zcash value balance lies within `[-MAX_MONEY, MAX_MONEY]`.
pub(crate) const fn validate_value_balance(
    value: i64,
    offset: usize,
) -> Result<(), TransactionParseError> {
    if value < -amount::MAX_MONEY || value > amount::MAX_MONEY {
        return Err(TransactionParseError::InvalidStructure {
            offset,
            reason: "value balance out of range",
        });
    }
    Ok(())
}

/// Validates Orchard (or Ironwood when `allow_cross_address` is `true`) bundle flags.
pub(crate) const fn validate_orchard_flags(
    flags: u8,
    allow_cross_address: bool,
    offset: usize,
) -> Result<(), TransactionParseError> {
    let allowed = if allow_cross_address { IRONWOOD_ALLOWED_FLAGS } else { ORCHARD_ALLOWED_FLAGS };
    if flags & !allowed != 0 {
        return Err(TransactionParseError::InvalidStructure {
            offset,
            reason: "invalid reserved orchard flags",
        });
    }
    Ok(())
}

/// Validates that an Orchard or Ironwood Halo2 proof length matches the canonical size for
/// `action_count` actions.
pub(crate) const fn validate_orchard_proof_len(
    action_count: usize,
    proof_len: usize,
    offset: usize,
) -> Result<(), TransactionParseError> {
    match expected_orchard_proof_size(action_count) {
        Some(expected) if proof_len == expected => Ok(()),
        _ => Err(TransactionParseError::InvalidStructure {
            offset,
            reason: "non-canonical shielded proof size",
        }),
    }
}
