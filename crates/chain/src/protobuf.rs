//! Lossless conversion between index records and the existing compact-block schema.

use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint};
use zakura_chain::{block, transaction};
use ztreamer_protocol::{compact_bytes, proto};

use crate::{
    codec::{CodecError, CompactBlockRecord, TreeSizes},
    types::{CompactSaplingOutput, CompactShieldedAction, CompactTransaction},
};

/// Encoded protobuf bytes of a 32-byte `bytes` field whose tag is in `1..=15`:
/// 1-byte key + 1-byte length (32) + 32 bytes.
const BYTES_32_FIELD_LEN: usize = 34;
/// Encoded protobuf bytes of a 52-byte `bytes` field whose tag is in `1..=15`:
/// 1-byte key + 1-byte length (52) + 52 bytes.
const BYTES_52_FIELD_LEN: usize = 54;
/// `CompactSaplingSpend` body: `nf` (tag 1, 32 bytes).
const SAPLING_SPEND_BODY_LEN: usize = BYTES_32_FIELD_LEN;
/// `CompactTx.spends` element (tag 4, 1-byte length 34).
const SAPLING_SPEND_FIELD_LEN: usize = 1 + 1 + SAPLING_SPEND_BODY_LEN;
/// `CompactSaplingOutput` body: `cmu` (32) + `ephemeral_key` (32) + `ciphertext` (52).
const SAPLING_OUTPUT_BODY_LEN: usize = 2 * BYTES_32_FIELD_LEN + BYTES_52_FIELD_LEN;
/// `CompactTx.outputs` element (tag 5, 1-byte length 122).
const SAPLING_OUTPUT_FIELD_LEN: usize = 1 + 1 + SAPLING_OUTPUT_BODY_LEN;
/// `CompactOrchardAction` body without `ephemeral_key_shifted`:
/// `nullifier` (32) + `cmx` (32) + `ephemeral_key` (32) + `ciphertext` (52) = 156 bytes.
const ACTION_BASE_BODY_LEN: usize = 3 * BYTES_32_FIELD_LEN + BYTES_52_FIELD_LEN;
/// `CompactOrchardAction` body with `ephemeral_key_shifted` (32 bytes) = 190 bytes.
const ACTION_SHIFTED_BODY_LEN: usize = ACTION_BASE_BODY_LEN + BYTES_32_FIELD_LEN;
/// `CompactTx.actions` / `ironwood_actions` element without `ephemeral_key_shifted`
/// (1-byte key + 2-byte length varint for 156 + 156 bytes).
pub(crate) const ACTION_BASE_FIELD_LEN: usize = 1 + 2 + ACTION_BASE_BODY_LEN;
/// `CompactTx.actions` / `ironwood_actions` element with `ephemeral_key_shifted`
/// (1-byte key + 2-byte length varint for 190 + 190 bytes).
pub(crate) const ACTION_SHIFTED_FIELD_LEN: usize = 1 + 2 + ACTION_SHIFTED_BODY_LEN;

// Compile-time checks for the single-byte and two-byte varint length assumptions below.
const _: () = assert!(SAPLING_SPEND_BODY_LEN < 128 && SAPLING_OUTPUT_BODY_LEN < 128);
const _: () = assert!(
    encoded_len_varint(ACTION_BASE_BODY_LEN as u64) == 2
        && encoded_len_varint(ACTION_SHIFTED_BODY_LEN as u64) == 2
);

impl CompactBlockRecord {
    // Wire-format changes here must also update `ProtoLayout` (guarded by
    // `direct_encode_matches_prost_byte_for_byte_across_block_shapes` in `codec/tests.rs`).
    pub fn to_proto(&self) -> proto::CompactBlock {
        proto::CompactBlock {
            height: self.height.into(),
            hash: self.hash.0.to_vec(),
            prev_hash: self.previous_hash.0.to_vec(),
            time: self.time,
            header: Vec::new(),
            vtx: self.transactions.iter().map(transaction).collect(),
            chain_metadata: Some(proto::ChainMetadata {
                sapling_commitment_tree_size: self.end_tree_sizes.sapling,
                orchard_commitment_tree_size: self.end_tree_sizes.orchard,
                ironwood_commitment_tree_size: self.end_tree_sizes.ironwood,
            }),
        }
    }

    pub(crate) fn from_proto(block: compact_bytes::CompactBlock) -> Result<Self, CodecError> {
        let trees = block.chain_metadata.ok_or(CodecError::InvalidRecord)?;
        Ok(Self {
            height: block.height.try_into().map_err(|_| CodecError::InvalidRecord)?,
            hash: block::Hash(array(block.hash)?),
            previous_hash: block::Hash(array(block.prev_hash)?),
            time: block.time,
            transactions: block
                .vtx
                .into_iter()
                .map(|tx| {
                    Ok(CompactTransaction {
                        index: tx.index,
                        txid: transaction::Hash(array(tx.txid)?),
                        fee: tx.fee,
                        sapling_spends: tx
                            .spends
                            .into_iter()
                            .map(|spend| array(spend.nf))
                            .collect::<Result<_, _>>()?,
                        sapling_outputs: tx
                            .outputs
                            .into_iter()
                            .map(|output| {
                                Ok(CompactSaplingOutput {
                                    cmu: array(output.cmu)?,
                                    ephemeral_key: array(output.ephemeral_key)?,
                                    ciphertext: array(output.ciphertext)?,
                                })
                            })
                            .collect::<Result<_, CodecError>>()?,
                        orchard_actions: tx
                            .actions
                            .into_iter()
                            .map(decode_action)
                            .collect::<Result<_, _>>()?,
                        ironwood_actions: tx
                            .ironwood_actions
                            .into_iter()
                            .map(decode_action)
                            .collect::<Result<_, _>>()?,
                    })
                })
                .collect::<Result<_, CodecError>>()?,
            end_tree_sizes: TreeSizes {
                sapling: trees.sapling_commitment_tree_size,
                orchard: trees.orchard_commitment_tree_size,
                ironwood: trees.ironwood_commitment_tree_size,
            },
        })
    }
}

/// Selects which transactions [`ProtoLayout`] includes when measuring and encoding a block.
#[derive(Clone, Copy)]
pub(crate) enum TxFilter {
    /// Include every transaction in the record (used for storage after `CompactBlockRecord::check`).
    All,
    /// Skip transactions without shielded data (used for `EncodedBlockRecord::from_record`).
    ShieldedOnly,
}

/// Precomputed protobuf wire lengths bound to a [`CompactBlockRecord`] and [`TxFilter`] for
/// direct, two-pass (measure then encode) serialization without intermediate `prost` allocations.
pub(crate) struct ProtoLayout<'a> {
    record: &'a CompactBlockRecord,
    filter: TxFilter,
    payload_len: usize,
    meta_len: usize,
}

impl<'a> ProtoLayout<'a> {
    /// Computes the exact protobuf byte length of `record` under `filter` without allocating
    /// intermediate protobuf messages or field vectors.
    pub(crate) fn measure(record: &'a CompactBlockRecord, filter: TxFilter) -> Self {
        let meta_len = chain_metadata_len(record.end_tree_sizes);
        // Every counted item is already resident in memory inside `record.transactions` (multi-byte
        // elements), so exact protobuf byte sums cannot overflow `usize`. Storage callers enforce
        // `MAX_RECORD_BYTES` on `payload_len()` before allocating.
        let tx_len: usize = selected_transactions(record, filter)
            .map(|tx| len_delimited_field_len(transaction_len(tx)))
            .sum();
        let payload_len = u64_field_len(u64::from(record.height))
            + BYTES_32_FIELD_LEN
            + BYTES_32_FIELD_LEN
            + u32_field_len(record.time)
            + tx_len
            + len_delimited_field_len(meta_len);
        Self { record, filter, payload_len, meta_len }
    }

    /// Exact encoded protobuf byte length of the `CompactBlock` payload.
    pub(crate) const fn payload_len(&self) -> usize {
        self.payload_len
    }

    /// Encodes the bound record's `CompactBlock` protobuf payload directly into `bytes`.
    pub(crate) fn encode_into(&self, bytes: &mut Vec<u8>) {
        let start = bytes.len();
        put_u64_field(bytes, 2, u64::from(self.record.height));
        put_fixed_bytes::<3, _>(bytes, &self.record.hash.0);
        put_fixed_bytes::<4, _>(bytes, &self.record.previous_hash.0);
        put_u32_field(bytes, 5, self.record.time);
        for tx in selected_transactions(self.record, self.filter) {
            encode_transaction(bytes, tx, transaction_len(tx));
        }
        encode_chain_metadata(bytes, self.record.end_tree_sizes, self.meta_len);
        debug_assert_eq!(bytes.len() - start, self.payload_len);
    }
}

// Wire-format changes here must also update `ProtoLayout` (guarded by
// `direct_encode_matches_prost_byte_for_byte_across_block_shapes` in `codec/tests.rs`).
pub(crate) fn transaction(tx: &CompactTransaction) -> proto::CompactTx {
    proto::CompactTx {
        index: tx.index,
        txid: tx.txid.0.to_vec(),
        fee: tx.fee,
        spends: tx
            .sapling_spends
            .iter()
            .map(|nf| proto::CompactSaplingSpend { nf: nf.to_vec() })
            .collect(),
        outputs: tx
            .sapling_outputs
            .iter()
            .map(|output| proto::CompactSaplingOutput {
                cmu: output.cmu.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect(),
        actions: tx.orchard_actions.iter().map(action).collect(),
        ironwood_actions: tx.ironwood_actions.iter().map(action).collect(),
        ..Default::default()
    }
}

fn action(action: &CompactShieldedAction) -> proto::CompactOrchardAction {
    proto::CompactOrchardAction {
        nullifier: action.nullifier.to_vec(),
        cmx: action.commitment.to_vec(),
        ephemeral_key: action.ephemeral_key.to_vec(),
        ciphertext: action.ciphertext.to_vec(),
        ephemeral_key_shifted: action.ephemeral_key_shifted.map(Vec::from).unwrap_or_default(),
    }
}

fn decode_action(
    action: compact_bytes::CompactOrchardAction,
) -> Result<CompactShieldedAction, CodecError> {
    Ok(CompactShieldedAction {
        nullifier: array(action.nullifier)?,
        commitment: array(action.cmx)?,
        ephemeral_key: array(action.ephemeral_key)?,
        ephemeral_key_shifted: optional_array(action.ephemeral_key_shifted)?,
        ciphertext: array(action.ciphertext)?,
    })
}

/// Empty bytes are `None`. A record from a build without `epk-shift` has no shifted keys, and a
/// record from a build with it has them, so the format version keeps the two apart.
fn optional_array<const N: usize>(bytes: impl AsRef<[u8]>) -> Result<Option<[u8; N]>, CodecError> {
    let bytes = bytes.as_ref();
    (!bytes.is_empty()).then(|| array(bytes)).transpose()
}

fn array<const N: usize>(bytes: impl AsRef<[u8]>) -> Result<[u8; N], CodecError> {
    bytes.as_ref().try_into().map_err(|_| CodecError::InvalidRecord)
}

fn selected_transactions(
    record: &CompactBlockRecord,
    filter: TxFilter,
) -> impl Iterator<Item = &CompactTransaction> {
    record.transactions.iter().filter(move |tx| matches!(filter, TxFilter::All) || tx.has_payload())
}

const fn chain_metadata_len(trees: TreeSizes) -> usize {
    u32_field_len(trees.sapling) + u32_field_len(trees.orchard) + u32_field_len(trees.ironwood)
}

fn transaction_len(tx: &CompactTransaction) -> usize {
    u64_field_len(tx.index)
        + BYTES_32_FIELD_LEN
        + u32_field_len(tx.fee)
        + tx.sapling_spends.len() * SAPLING_SPEND_FIELD_LEN
        + tx.sapling_outputs.len() * SAPLING_OUTPUT_FIELD_LEN
        + actions_len(&tx.orchard_actions)
        + actions_len(&tx.ironwood_actions)
}

fn actions_len(actions: &[CompactShieldedAction]) -> usize {
    actions
        .iter()
        .map(|action| {
            if action.ephemeral_key_shifted.is_some() {
                ACTION_SHIFTED_FIELD_LEN
            } else {
                ACTION_BASE_FIELD_LEN
            }
        })
        .sum()
}

const fn len_delimited_field_len(payload_len: usize) -> usize {
    1 + encoded_len_varint(payload_len as u64) + payload_len
}

const fn u32_field_len(value: u32) -> usize {
    if value == 0 { 0 } else { 1 + encoded_len_varint(value as u64) }
}

const fn u64_field_len(value: u64) -> usize {
    if value == 0 { 0 } else { 1 + encoded_len_varint(value) }
}

fn put_u32_field(bytes: &mut Vec<u8>, tag: u32, value: u32) {
    if value != 0 {
        encode_key(tag, WireType::Varint, bytes);
        encode_varint(u64::from(value), bytes);
    }
}

fn put_u64_field(bytes: &mut Vec<u8>, tag: u32, value: u64) {
    if value != 0 {
        encode_key(tag, WireType::Varint, bytes);
        encode_varint(value, bytes);
    }
}

#[inline]
fn put_fixed_bytes<const TAG: u8, const N: usize>(bytes: &mut Vec<u8>, value: &[u8; N]) {
    const {
        assert!(TAG > 0 && TAG < 16 && N < 128);
    }
    bytes.extend_from_slice(&[(TAG << 3) | 2, N as u8]);
    bytes.extend_from_slice(value);
}

fn encode_sapling_spend(bytes: &mut Vec<u8>, nf: &[u8; 32]) {
    const {
        assert!(SAPLING_SPEND_BODY_LEN < 128);
    }
    bytes.extend_from_slice(&[(4 << 3) | 2, SAPLING_SPEND_BODY_LEN as u8]);
    put_fixed_bytes::<1, _>(bytes, nf);
}

fn encode_sapling_output(bytes: &mut Vec<u8>, output: &CompactSaplingOutput) {
    const {
        assert!(SAPLING_OUTPUT_BODY_LEN < 128);
    }
    bytes.extend_from_slice(&[(5 << 3) | 2, SAPLING_OUTPUT_BODY_LEN as u8]);
    put_fixed_bytes::<1, _>(bytes, &output.cmu);
    put_fixed_bytes::<2, _>(bytes, &output.ephemeral_key);
    put_fixed_bytes::<3, _>(bytes, &output.ciphertext);
}

fn encode_action(bytes: &mut Vec<u8>, tag: u32, action: &CompactShieldedAction) {
    let body_len = if action.ephemeral_key_shifted.is_some() {
        ACTION_SHIFTED_BODY_LEN
    } else {
        ACTION_BASE_BODY_LEN
    };
    encode_key(tag, WireType::LengthDelimited, bytes);
    encode_varint(body_len as u64, bytes);
    put_fixed_bytes::<1, _>(bytes, &action.nullifier);
    put_fixed_bytes::<2, _>(bytes, &action.commitment);
    put_fixed_bytes::<3, _>(bytes, &action.ephemeral_key);
    put_fixed_bytes::<4, _>(bytes, &action.ciphertext);
    if let Some(epk) = &action.ephemeral_key_shifted {
        put_fixed_bytes::<5, _>(bytes, epk);
    }
}

fn encode_transaction(bytes: &mut Vec<u8>, tx: &CompactTransaction, tx_len: usize) {
    encode_key(7, WireType::LengthDelimited, bytes);
    encode_varint(tx_len as u64, bytes);
    put_u64_field(bytes, 1, tx.index);
    put_fixed_bytes::<2, _>(bytes, &tx.txid.0);
    put_u32_field(bytes, 3, tx.fee);
    for nf in &tx.sapling_spends {
        encode_sapling_spend(bytes, nf);
    }
    for output in &tx.sapling_outputs {
        encode_sapling_output(bytes, output);
    }
    for action in &tx.orchard_actions {
        encode_action(bytes, 6, action);
    }
    for action in &tx.ironwood_actions {
        encode_action(bytes, 9, action);
    }
}

fn encode_chain_metadata(bytes: &mut Vec<u8>, trees: TreeSizes, meta_len: usize) {
    encode_key(8, WireType::LengthDelimited, bytes);
    encode_varint(meta_len as u64, bytes);
    put_u32_field(bytes, 1, trees.sapling);
    put_u32_field(bytes, 2, trees.orchard);
    put_u32_field(bytes, 3, trees.ironwood);
}
