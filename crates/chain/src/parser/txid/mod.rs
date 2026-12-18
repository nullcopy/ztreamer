//! Raw-byte block header and transaction ID computation without full `Block::zcash_deserialize`.
//!
//! Computes SHA256d block hashes and v1–v4 txids directly over raw slices, computes ZIP-244
//! BLAKE2b-256 txids directly over raw slices for v5–v6 (avoiding elliptic curve point
//! decompression and proof allocation), and delegates coinbase height decoding and v7 validation
//! and hashing to `zakura_chain::transaction::Transaction::zcash_deserialize`.

mod zip244;

use std::io;

use zakura_chain::{
    block::{self, MAX_BLOCK_BYTES, validate_header_version},
    serialization::{SerializationError, ZcashDeserialize as _, sha256d},
    transaction::{self, Transaction},
};

use crate::types::{RawBlockError, RawIndexBlock};

use super::{
    BCTV14_JOINSPLIT_BYTES, GROTH16_JOINSPLIT_BYTES, MAX_EQUIHASH_SOLUTION_BYTES,
    MAX_TRANSACTION_BYTES, MAX_VECTOR_ITEMS, OVERWINTER_GROUP_ID, REGTEST_EQUIHASH_SOLUTION_BYTES,
    SAPLING_GROUP_ID, SAPLING_V4_OUTPUT_BYTES, SAPLING_V4_SPEND_BYTES, TransactionParseError,
    V7_GROUP_ID, V7_HEADER_COMMON_BYTES,
    reader::{Reader, validate_value_balance},
};

/// Header metadata and transaction-list boundary parsed from raw consensus block bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RawBlockHeader {
    /// Double-SHA256 hash of the serialized block header.
    pub hash: block::Hash,
    /// Hash of the previous block from header bytes `4..36`.
    pub previous_hash: block::Hash,
    /// Block header timestamp from bytes `100..104`.
    pub time: u32,
    /// Number of transactions declared after the block header.
    pub transaction_count: usize,
    /// Byte offset where the first serialized transaction begins.
    pub(crate) transactions_offset: usize,
}

/// Rejects an encoded block longer than [`MAX_BLOCK_BYTES`] before parsing.
pub(crate) fn check_max_block_bytes(len: usize) -> Result<(), RawBlockError> {
    if u64::try_from(len).unwrap_or(u64::MAX) > MAX_BLOCK_BYTES {
        return Err(RawBlockError::Deserialize(SerializationError::Parse(
            "block is larger than MAX_BLOCK_BYTES",
        )));
    }
    Ok(())
}

/// Parses a block header and its trailing transaction count from raw consensus block bytes.
pub(crate) fn read_block_header(bytes: &[u8]) -> Result<RawBlockHeader, RawBlockError> {
    check_max_block_bytes(bytes.len())?;
    let mut reader = Reader::new(bytes);
    let version = reader.u32().map_err(parse_to_raw_error)?;
    validate_header_version(version).map_err(SerializationError::Parse)?;
    let previous_hash = block::Hash(reader.array().map_err(parse_to_raw_error)?);
    reader.skip(64).map_err(parse_to_raw_error)?;
    let time = reader.u32().map_err(parse_to_raw_error)?;
    reader.skip(36).map_err(parse_to_raw_error)?;
    let solution_bytes =
        reader.compact_size(MAX_EQUIHASH_SOLUTION_BYTES).map_err(parse_to_raw_error)?;
    if !matches!(solution_bytes, REGTEST_EQUIHASH_SOLUTION_BYTES | MAX_EQUIHASH_SOLUTION_BYTES) {
        return Err(RawBlockError::Deserialize(SerializationError::Parse(
            "incorrect equihash solution size",
        )));
    }
    reader.skip(solution_bytes).map_err(parse_to_raw_error)?;
    let hash = block::Hash(sha256d(&bytes[..reader.offset()]));
    let transaction_count = reader.compact_size(MAX_VECTOR_ITEMS).map_err(parse_to_raw_error)?;
    Ok(RawBlockHeader {
        hash,
        previous_hash,
        time,
        transaction_count,
        transactions_offset: reader.offset(),
    })
}

/// Parses `bytes` into a [`RawIndexBlock`] without full `Block::zcash_deserialize`.
pub(crate) fn parse_raw_index_block(bytes: Vec<u8>) -> Result<RawIndexBlock, RawBlockError> {
    check_max_block_bytes(bytes.len())?;
    let header = read_block_header(&bytes)?;
    if header.transaction_count == 0 {
        return Err(RawBlockError::CoinbaseHeight);
    }

    let mut reader =
        Reader::with_base(&bytes[header.transactions_offset..], header.transactions_offset);
    let mut txids = Vec::with_capacity(header.transaction_count);
    let mut height = None;

    for index in 0..header.transaction_count {
        let start = reader.offset();
        let txid = if index == 0 {
            let end = skip_transaction_boundary(&mut reader, &bytes)?;
            let (coinbase_height, coinbase_txid) = decode_coinbase_from_slice(&bytes[start..end])?;
            height = Some(coinbase_height);
            coinbase_txid
        } else {
            skip_and_hash_transaction(&mut reader, &bytes)?
        };
        txids.push(txid);
    }

    let height = height.ok_or(RawBlockError::CoinbaseHeight)?;
    Ok(RawIndexBlock { height, hash: header.hash, bytes, txids })
}

/// Computes the Zcash txid for a single serialized transaction slice.
pub(crate) fn txid_from_slice(tx_bytes: &[u8]) -> Result<transaction::Hash, SerializationError> {
    let mut reader = Reader::new(tx_bytes);
    let txid = skip_and_hash_transaction(&mut reader, tx_bytes)?;
    reader.finish().map_err(parse_to_serialization_error)?;
    Ok(txid)
}

/// Decodes the coinbase height and txid from the serialized first transaction of a block.
pub(crate) fn decode_coinbase_from_slice(
    tx_bytes: &[u8],
) -> Result<(block::Height, transaction::Hash), RawBlockError> {
    let coinbase = deserialize_exact_transaction(tx_bytes)?;
    let height = coinbase.coinbase_height().ok_or(RawBlockError::CoinbaseHeight)?;
    Ok((height, coinbase.hash()))
}

/// Validates a serialized v7 transaction slice using Zakura's deserializer.
pub(crate) fn validate_v7_from_slice(tx_bytes: &[u8]) -> Result<(), SerializationError> {
    let _ = deserialize_exact_transaction(tx_bytes)?;
    Ok(())
}

fn deserialize_exact_transaction(tx_bytes: &[u8]) -> Result<Transaction, SerializationError> {
    let mut cursor = io::Cursor::new(tx_bytes);
    let transaction = Transaction::zcash_deserialize(&mut cursor)?;
    if cursor.position() as usize != tx_bytes.len() {
        return Err(SerializationError::Parse("trailing bytes after transaction"));
    }
    Ok(transaction)
}

fn skip_transaction_boundary(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
) -> Result<usize, SerializationError> {
    let start = reader.offset();
    skip_transaction_inner(reader, full_bytes, start).map_err(parse_to_serialization_error)?;
    let end = reader.offset();
    check_tx_size(end - start)?;
    Ok(end)
}

fn skip_transaction_inner(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
    start: usize,
) -> Result<(), TransactionParseError> {
    let header = reader.u32()?;
    let version = header & 0x7fff_ffff;
    let overwintered = header >> 31 != 0;

    match (version, overwintered) {
        (1, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)
        }
        (2, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)
        }
        (3, true) => {
            reader.version_group(OVERWINTER_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)
        }
        (4, true) => {
            reader.version_group(SAPLING_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            let balance_offset = reader.offset();
            let value_balance = reader.i64()?;
            skip_sapling_v4(reader, value_balance, balance_offset)
        }
        (5, true) => zip244::hash_zip244(reader, full_bytes, start, false).map(|_| ()),
        (6, true) => zip244::hash_zip244(reader, full_bytes, start, true).map(|_| ()),
        (7, true) => skip_v7(reader),
        _ => Err(TransactionParseError::UnsupportedHeader { header }),
    }
}

fn skip_and_hash_transaction(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
) -> Result<transaction::Hash, SerializationError> {
    let start = reader.offset();
    let header = reader.u32().map_err(parse_to_serialization_error)?;
    let version = header & 0x7fff_ffff;
    let overwintered = header >> 31 != 0;

    if (version, overwintered) == (7, true) {
        skip_v7(reader).map_err(parse_to_serialization_error)?;
        check_tx_size(reader.offset() - start)?;
        return Ok(deserialize_exact_transaction(&full_bytes[start..reader.offset()])?.hash());
    }

    let txid = skip_and_hash_pre_v7(reader, full_bytes, start, header, version, overwintered)
        .map_err(parse_to_serialization_error)?;
    check_tx_size(reader.offset() - start)?;
    Ok(txid)
}

fn skip_and_hash_pre_v7(
    reader: &mut Reader<'_>,
    full_bytes: &[u8],
    start: usize,
    header: u32,
    version: u32,
    overwintered: bool,
) -> Result<transaction::Hash, TransactionParseError> {
    match (version, overwintered) {
        (1, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)?;
            Ok(transaction::Hash(sha256d(&full_bytes[start..reader.offset()])))
        }
        (2, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)?;
            Ok(transaction::Hash(sha256d(&full_bytes[start..reader.offset()])))
        }
        (3, true) => {
            reader.version_group(OVERWINTER_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)?;
            Ok(transaction::Hash(sha256d(&full_bytes[start..reader.offset()])))
        }
        (4, true) => {
            reader.version_group(SAPLING_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            let balance_offset = reader.offset();
            let value_balance = reader.i64()?;
            skip_sapling_v4(reader, value_balance, balance_offset)?;
            Ok(transaction::Hash(sha256d(&full_bytes[start..reader.offset()])))
        }
        (5, true) => zip244::hash_zip244(reader, full_bytes, start, false),
        (6, true) => zip244::hash_zip244(reader, full_bytes, start, true),
        _ => Err(TransactionParseError::UnsupportedHeader { header }),
    }
}

const fn check_tx_size(len: usize) -> Result<(), SerializationError> {
    if len > MAX_TRANSACTION_BYTES {
        return Err(SerializationError::Parse("transaction exceeds maximum size"));
    }
    Ok(())
}

fn skip_sapling_v4(
    reader: &mut Reader<'_>,
    value_balance: i64,
    balance_offset: usize,
) -> Result<(), TransactionParseError> {
    validate_value_balance(value_balance, balance_offset)?;
    let spend_count = reader.count()?;
    reader.skip_items(spend_count, SAPLING_V4_SPEND_BYTES)?;
    let output_count = reader.count()?;
    reader.skip_items(output_count, SAPLING_V4_OUTPUT_BYTES)?;
    reader.joinsplits(GROTH16_JOINSPLIT_BYTES)?;
    if spend_count > 0 || output_count > 0 {
        reader.skip(64)?;
    } else if value_balance != 0 {
        return Err(TransactionParseError::InvalidStructure {
            offset: balance_offset,
            reason: "v4 transaction with no Sapling spends or outputs must have zero value balance",
        });
    }
    Ok(())
}

fn skip_v7(reader: &mut Reader<'_>) -> Result<(), TransactionParseError> {
    reader.version_group(V7_GROUP_ID)?;
    reader.skip(V7_HEADER_COMMON_BYTES)?;
    let deltas = reader.count()?;
    for _ in 0..deltas {
        let _ = reader.compact_size(u32::MAX as usize)?;
        let _ = reader.compact_size(u32::MAX as usize)?;
        reader.skip(8)?;
    }
    for _ in 0..2 {
        let entries = reader.count()?;
        for _ in 0..entries {
            let _ = reader.compact_size(u32::MAX as usize)?;
            let _ = reader.compact_size(u32::MAX as usize)?;
            let len = reader.compact_size(MAX_TRANSACTION_BYTES)?;
            reader.skip(len)?;
        }
    }
    Ok(())
}

fn sha256d(bytes: &[u8]) -> [u8; 32] {
    let mut writer = sha256d::Writer::default();
    io::Write::write_all(&mut writer, bytes).expect("sha256d writer is infallible");
    writer.finish()
}

const fn parse_to_raw_error(error: TransactionParseError) -> RawBlockError {
    RawBlockError::Deserialize(parse_to_serialization_error(error))
}

const fn parse_to_serialization_error(error: TransactionParseError) -> SerializationError {
    let reason = match error {
        TransactionParseError::TooLarge => "transaction exceeds maximum size",
        TransactionParseError::Truncated { .. } => "unexpected end of block input",
        TransactionParseError::NonCanonicalCompactSize { .. } => "non-canonical CompactSize",
        TransactionParseError::LengthLimit { .. } => "count or length exceeds bound",
        TransactionParseError::UnsupportedHeader { .. } => "unsupported header",
        TransactionParseError::VersionGroup { .. } => "wrong transaction version group ID",
        TransactionParseError::InvalidStructure { reason, .. }
        | TransactionParseError::InvalidV7Bundle { reason, .. } => reason,
        TransactionParseError::TrailingBytes { .. } => "trailing bytes after transaction",
    };
    SerializationError::Parse(reason)
}
