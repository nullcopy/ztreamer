//! Raw-byte ZIP-244 / ZIP-229 transaction ID hashing for v5 and v6 Zcash transactions.

use blake2b_simd::{Hash as Blake2bHash, Params, State};
use zakura_chain::{parameters::NetworkUpgrade, transaction};

use super::super::{
    MAX_TRANSACTION_BYTES, ORCHARD_ACTION_BYTES, SAPLING_OUTPUT_PREFIX_BYTES,
    SAPLING_SPEND_PREFIX_BYTES, TransactionParseError, V5_GROUP_ID, V6_GROUP_ID,
    reader::{Reader, validate_orchard_flags, validate_orchard_proof_len, validate_value_balance},
};

const ZCASH_TX_PERSONALIZATION_PREFIX: &[u8; 12] = b"ZcashTxHash_";
const ZCASH_HEADERS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdHeadersHash";
const ZCASH_TRANSPARENT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdTranspaHash";
const ZCASH_PREVOUTS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdPrevoutHash";
const ZCASH_SEQUENCE_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSequencHash";
const ZCASH_OUTPUTS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdOutputsHash";
const ZCASH_SAPLING_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSaplingHash";
const ZCASH_SAPLING_SPENDS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSSpendsHash";
const ZCASH_SAPLING_SPENDS_COMPACT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSSpendCHash";
const ZCASH_SAPLING_SPENDS_NONCOMPACT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSSpendNHash";
const ZCASH_SAPLING_SPENDS_V6_NONCOMPACT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSSpendNH_v6";
const ZCASH_SAPLING_OUTPUTS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSOutputHash";
const ZCASH_SAPLING_OUTPUTS_COMPACT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSOutC__Hash";
const ZCASH_SAPLING_OUTPUTS_MEMOS_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSOutM__Hash";
const ZCASH_SAPLING_OUTPUTS_NONCOMPACT_HASH_PERSONALIZATION: &[u8; 16] = b"ZTxIdSOutN__Hash";

const EMPTY_TRANSPARENT_TXID_HASH: &[u8; 32] = &[
    0xc3, 0x3f, 0x2e, 0x95, 0x70, 0x5f, 0xaa, 0xb3, 0x5f, 0x8d, 0x53, 0x3f, 0xa6, 0x1e, 0x95, 0xc3,
    0xb7, 0xaa, 0xba, 0x07, 0x76, 0xb8, 0x74, 0xa9, 0xf7, 0x4f, 0xc1, 0x27, 0x84, 0x37, 0x6a, 0x59,
];
const EMPTY_SAPLING_TXID_HASH: &[u8; 32] = &[
    0x6f, 0x2f, 0xc8, 0xf9, 0x8f, 0xea, 0xfd, 0x94, 0xe7, 0x4a, 0x0d, 0xf4, 0xbe, 0xd7, 0x43, 0x91,
    0xee, 0x0b, 0x5a, 0x69, 0x94, 0x5e, 0x4c, 0xed, 0x8c, 0xa8, 0xa0, 0x95, 0x20, 0x6f, 0x00, 0xae,
];
const EMPTY_SAPLING_SPENDS_HASH: &[u8; 32] = &[
    0xd7, 0x9c, 0x8d, 0xcb, 0x8a, 0xf4, 0x6b, 0xd8, 0x0f, 0xe3, 0xbc, 0xdc, 0x0e, 0x5d, 0x0e, 0xd7,
    0x34, 0x4d, 0x5f, 0x48, 0xcb, 0xef, 0xf3, 0xc9, 0x4b, 0x13, 0xd4, 0x0a, 0x23, 0x05, 0xf8, 0x4d,
];
const EMPTY_SAPLING_OUTPUTS_HASH: &[u8; 32] = &[
    0x9e, 0x28, 0xee, 0xf8, 0xdf, 0x6f, 0xcc, 0x96, 0x68, 0xef, 0x92, 0xfc, 0xdc, 0x41, 0x2f, 0xc5,
    0xb6, 0xd7, 0x03, 0x7e, 0xf1, 0xf9, 0x63, 0x76, 0x7b, 0xd7, 0xb8, 0x01, 0x12, 0x67, 0xbf, 0x95,
];
const EMPTY_ORCHARD_V5_TXID_HASH: &[u8; 32] = &[
    0x9f, 0xbe, 0x4e, 0xd1, 0x3b, 0x0c, 0x08, 0xe6, 0x71, 0xc1, 0x1a, 0x34, 0x07, 0xd8, 0x4e, 0x11,
    0x17, 0xcd, 0x45, 0x02, 0x8a, 0x2e, 0xee, 0x1b, 0x9f, 0xea, 0xe7, 0x8b, 0x48, 0xa6, 0xe2, 0xc1,
];
const EMPTY_ORCHARD_V6_TXID_HASH: &[u8; 32] = &[
    0xa3, 0x36, 0x7d, 0x2f, 0xde, 0xa2, 0x91, 0x01, 0x59, 0xfc, 0x50, 0x26, 0xe9, 0xbf, 0x1f, 0xcc,
    0xd3, 0xe2, 0x8c, 0xe5, 0xe6, 0xde, 0x46, 0xbf, 0xb7, 0x15, 0x87, 0x23, 0x0e, 0xea, 0x95, 0x15,
];
const EMPTY_IRONWOOD_TXID_HASH: &[u8; 32] = &[
    0xb9, 0xcf, 0xe6, 0x43, 0xce, 0x45, 0xb2, 0x8c, 0x33, 0x19, 0x0f, 0x0d, 0x52, 0x23, 0xe4, 0x75,
    0x97, 0x2f, 0x2a, 0x14, 0x9d, 0xc5, 0x44, 0x04, 0xfd, 0x83, 0x65, 0x52, 0x1f, 0x84, 0x16, 0xc5,
];

const ORCHARD_V5_FORMAT: ActionPoolFormat = ActionPoolFormat {
    bundle: b"ZTxIdOrchardHash",
    compact: b"ZTxIdOrcActCHash",
    memos: b"ZTxIdOrcActMHash",
    noncompact: b"ZTxIdOrcActNHash",
    empty_hash: EMPTY_ORCHARD_V5_TXID_HASH,
    includes_anchor: true,
    allow_cross_address: false,
};

const ORCHARD_V6_FORMAT: ActionPoolFormat = ActionPoolFormat {
    bundle: b"ZTxIdOrchardH_v6",
    compact: b"ZTxIdOrcActCHash",
    memos: b"ZTxIdOrcActMHash",
    noncompact: b"ZTxIdOrcActNHash",
    empty_hash: EMPTY_ORCHARD_V6_TXID_HASH,
    includes_anchor: false,
    allow_cross_address: false,
};

const IRONWOOD_V6_FORMAT: ActionPoolFormat = ActionPoolFormat {
    bundle: b"ZTxIdIronwd_H_v6",
    compact: b"ZTxIdIrnActCH_v6",
    memos: b"ZTxIdIrnActMH_v6",
    noncompact: b"ZTxIdIrnActNH_v6",
    empty_hash: EMPTY_IRONWOOD_TXID_HASH,
    includes_anchor: false,
    allow_cross_address: true,
};

#[derive(Clone, Copy)]
struct ActionPoolFormat {
    bundle: &'static [u8; 16],
    compact: &'static [u8; 16],
    memos: &'static [u8; 16],
    noncompact: &'static [u8; 16],
    empty_hash: &'static [u8; 32],
    includes_anchor: bool,
    allow_cross_address: bool,
}

pub(crate) fn hash_zip244(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
    tx_start: usize,
    is_v6: bool,
) -> Result<transaction::Hash, TransactionParseError> {
    reader.version_group(if is_v6 { V6_GROUP_ID } else { V5_GROUP_ID })?;
    let consensus_branch_id = reader.consensus_branch_id(if is_v6 {
        NetworkUpgrade::Nu6_3
    } else {
        NetworkUpgrade::Nu5
    })?;
    reader.skip(8)?;
    let header_slice = &full_bytes[tx_start..tx_start + 20];
    let header_digest = blake2b_single(ZCASH_HEADERS_HASH_PERSONALIZATION, header_slice);

    let transparent_digest = hash_transparent_v5(reader, full_bytes)?;
    let sapling_digest = hash_sapling_v5(reader, is_v6)?;
    let orchard_digest =
        hash_actions_v5(reader, if is_v6 { ORCHARD_V6_FORMAT } else { ORCHARD_V5_FORMAT })?;
    let ironwood_digest =
        if is_v6 { Some(hash_actions_v5(reader, IRONWOOD_V6_FORMAT)?) } else { None };

    let mut personal = [0u8; 16];
    personal[..12].copy_from_slice(ZCASH_TX_PERSONALIZATION_PREFIX);
    personal[12..].copy_from_slice(&consensus_branch_id);
    let mut state = blake2b_state(&personal);
    state.update(header_digest.as_bytes());
    state.update(&transparent_digest);
    state.update(&sapling_digest);
    state.update(&orchard_digest);
    if let Some(ironwood) = &ironwood_digest {
        state.update(ironwood);
    }
    Ok(transaction::Hash(finalize_blake2b(state)))
}

fn hash_transparent_v5(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
) -> Result<[u8; 32], TransactionParseError> {
    let inputs = reader.count()?;
    let mut prevouts = blake2b_state(ZCASH_PREVOUTS_HASH_PERSONALIZATION);
    let mut sequences = blake2b_state(ZCASH_SEQUENCE_HASH_PERSONALIZATION);
    for _ in 0..inputs {
        prevouts.update(reader.take(36)?);
        let script_len = reader.compact_size(MAX_TRANSACTION_BYTES)?;
        reader.skip(script_len)?;
        sequences.update(reader.take(4)?);
    }

    let outputs = reader.count()?;
    let mut outputs_hasher = blake2b_state(ZCASH_OUTPUTS_HASH_PERSONALIZATION);
    for _ in 0..outputs {
        let output_start = reader.offset();
        reader.skip(8)?;
        let script_len = reader.compact_size(MAX_TRANSACTION_BYTES)?;
        reader.skip(script_len)?;
        outputs_hasher.update(&full_bytes[output_start..reader.offset()]);
    }

    if inputs == 0 && outputs == 0 {
        return Ok(*EMPTY_TRANSPARENT_TXID_HASH);
    }
    let mut state = blake2b_state(ZCASH_TRANSPARENT_HASH_PERSONALIZATION);
    state.update(prevouts.finalize().as_bytes());
    state.update(sequences.finalize().as_bytes());
    state.update(outputs_hasher.finalize().as_bytes());
    Ok(finalize_blake2b(state))
}

fn hash_sapling_v5(
    reader: &mut Reader<'_>,
    is_v6: bool,
) -> Result<[u8; 32], TransactionParseError> {
    let spend_count = reader.count()?;
    let spends_bytes = reader.take(
        spend_count
            .checked_mul(SAPLING_SPEND_PREFIX_BYTES)
            .ok_or(TransactionParseError::LengthLimit { offset: reader.offset() })?,
    )?;

    let output_count = reader.count()?;
    let outputs_bytes = reader.take(
        output_count
            .checked_mul(SAPLING_OUTPUT_PREFIX_BYTES)
            .ok_or(TransactionParseError::LengthLimit { offset: reader.offset() })?,
    )?;

    if spend_count == 0 && output_count == 0 {
        return Ok(*EMPTY_SAPLING_TXID_HASH);
    }

    let balance_offset = reader.offset();
    let value_balance_bytes: [u8; 8] = reader.array()?;
    validate_value_balance(i64::from_le_bytes(value_balance_bytes), balance_offset)?;
    let anchor = if spend_count > 0 { Some(reader.take(32)?) } else { None };
    reader.skip_items(spend_count, 192 + 64)?;
    reader.skip_items(output_count, 192)?;
    reader.skip(64)?;

    let spends_digest = if spend_count == 0 {
        *EMPTY_SAPLING_SPENDS_HASH
    } else {
        let mut ch = blake2b_state(ZCASH_SAPLING_SPENDS_COMPACT_HASH_PERSONALIZATION);
        let mut nh = blake2b_state(if is_v6 {
            ZCASH_SAPLING_SPENDS_V6_NONCOMPACT_HASH_PERSONALIZATION
        } else {
            ZCASH_SAPLING_SPENDS_NONCOMPACT_HASH_PERSONALIZATION
        });
        for spend in spends_bytes.as_chunks::<SAPLING_SPEND_PREFIX_BYTES>().0 {
            ch.update(&spend[32..64]);
            nh.update(&spend[0..32]);
            if !is_v6 && let Some(anchor) = anchor {
                nh.update(anchor);
            }
            nh.update(&spend[64..96]);
        }
        let mut state = blake2b_state(ZCASH_SAPLING_SPENDS_HASH_PERSONALIZATION);
        state.update(ch.finalize().as_bytes());
        state.update(nh.finalize().as_bytes());
        finalize_blake2b(state)
    };

    let outputs_digest = if output_count == 0 {
        *EMPTY_SAPLING_OUTPUTS_HASH
    } else {
        let mut ch = blake2b_state(ZCASH_SAPLING_OUTPUTS_COMPACT_HASH_PERSONALIZATION);
        let mut mh = blake2b_state(ZCASH_SAPLING_OUTPUTS_MEMOS_HASH_PERSONALIZATION);
        let mut nh = blake2b_state(ZCASH_SAPLING_OUTPUTS_NONCOMPACT_HASH_PERSONALIZATION);
        for output in outputs_bytes.as_chunks::<SAPLING_OUTPUT_PREFIX_BYTES>().0 {
            ch.update(&output[32..148]);
            mh.update(&output[148..660]);
            nh.update(&output[0..32]);
            nh.update(&output[660..756]);
        }
        let mut state = blake2b_state(ZCASH_SAPLING_OUTPUTS_HASH_PERSONALIZATION);
        state.update(ch.finalize().as_bytes());
        state.update(mh.finalize().as_bytes());
        state.update(nh.finalize().as_bytes());
        finalize_blake2b(state)
    };

    let mut state = blake2b_state(ZCASH_SAPLING_HASH_PERSONALIZATION);
    state.update(&spends_digest);
    state.update(&outputs_digest);
    state.update(&value_balance_bytes);
    Ok(finalize_blake2b(state))
}

fn hash_actions_v5(
    reader: &mut Reader<'_>,
    format: ActionPoolFormat,
) -> Result<[u8; 32], TransactionParseError> {
    let count = reader.count()?;
    if count == 0 {
        return Ok(*format.empty_hash);
    }

    let actions_bytes = reader.take(
        count
            .checked_mul(ORCHARD_ACTION_BYTES)
            .ok_or(TransactionParseError::LengthLimit { offset: reader.offset() })?,
    )?;
    let flags_offset = reader.offset();
    let flags: [u8; 1] = reader.array()?;
    validate_orchard_flags(flags[0], format.allow_cross_address, flags_offset)?;
    let balance_offset = reader.offset();
    let value_balance_bytes: [u8; 8] = reader.array()?;
    validate_value_balance(i64::from_le_bytes(value_balance_bytes), balance_offset)?;
    let anchor = reader.take(32)?;
    let proof_offset = reader.offset();
    let proof_len = reader.compact_size(MAX_TRANSACTION_BYTES)?;
    validate_orchard_proof_len(count, proof_len, proof_offset)?;
    reader.skip(proof_len)?;
    reader.skip_items(count, 64)?;
    reader.skip(64)?;

    let mut ch = blake2b_state(format.compact);
    let mut mh = blake2b_state(format.memos);
    let mut nh = blake2b_state(format.noncompact);
    for action in actions_bytes.as_chunks::<ORCHARD_ACTION_BYTES>().0 {
        ch.update(&action[32..64]);
        ch.update(&action[96..212]);
        mh.update(&action[212..724]);
        nh.update(&action[0..32]);
        nh.update(&action[64..96]);
        nh.update(&action[724..820]);
    }

    let mut state = blake2b_state(format.bundle);
    state.update(ch.finalize().as_bytes());
    state.update(mh.finalize().as_bytes());
    state.update(nh.finalize().as_bytes());
    state.update(&flags);
    state.update(&value_balance_bytes);
    if format.includes_anchor {
        state.update(anchor);
    }
    Ok(finalize_blake2b(state))
}

fn blake2b_state(personal: &[u8; 16]) -> State {
    Params::new().hash_length(32).personal(personal).to_state()
}

fn blake2b_single(personal: &[u8; 16], data: &[u8]) -> Blake2bHash {
    let mut state = blake2b_state(personal);
    state.update(data);
    state.finalize()
}

fn finalize_blake2b(state: State) -> [u8; 32] {
    state.finalize().as_bytes().try_into().expect("BLAKE2b-256 digest is 32 bytes")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::reader::expected_orchard_proof_size;

    #[test]
    fn empty_hash_constants_match_personalizations() {
        let cases: &[(&str, &[u8; 16], &[u8; 32])] = &[
            ("transparent", ZCASH_TRANSPARENT_HASH_PERSONALIZATION, EMPTY_TRANSPARENT_TXID_HASH),
            ("sapling", ZCASH_SAPLING_HASH_PERSONALIZATION, EMPTY_SAPLING_TXID_HASH),
            (
                "sapling_spends",
                ZCASH_SAPLING_SPENDS_HASH_PERSONALIZATION,
                EMPTY_SAPLING_SPENDS_HASH,
            ),
            (
                "sapling_outputs",
                ZCASH_SAPLING_OUTPUTS_HASH_PERSONALIZATION,
                EMPTY_SAPLING_OUTPUTS_HASH,
            ),
            ("orchard_v5", ORCHARD_V5_FORMAT.bundle, EMPTY_ORCHARD_V5_TXID_HASH),
            ("orchard_v6", ORCHARD_V6_FORMAT.bundle, EMPTY_ORCHARD_V6_TXID_HASH),
            ("ironwood_v6", IRONWOOD_V6_FORMAT.bundle, EMPTY_IRONWOOD_TXID_HASH),
        ];
        for (name, personal, expected) in cases {
            assert_eq!(blake2b_single(personal, b"").as_bytes(), *expected, "{name}");
        }
    }

    #[test]
    fn expected_orchard_proof_size_matches_known_values() {
        assert_eq!(expected_orchard_proof_size(0), Some(2_720));
        assert_eq!(expected_orchard_proof_size(1), Some(4_992));
        assert_eq!(expected_orchard_proof_size(2), Some(7_264));
        assert_eq!(expected_orchard_proof_size(3), Some(9_536));
        assert_eq!(expected_orchard_proof_size(usize::MAX), None);
    }
}
