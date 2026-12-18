//! Selective parser for the wallet-scanning fields in Zcash transaction versions 1–7.

mod reader;
mod txid;
mod v7;

use zakura_chain::{
    block::{self, BlockRef},
    orchard,
    parameters::NetworkUpgrade,
    transaction::{self, Transaction},
};

use crate::{
    epk_shift::shifted_ephemeral_key,
    types::{
        BlockAtHeightError, CompactSaplingOutput, CompactShieldedAction, CompactTransaction,
        ParsedCompactBlock, RawBlockError, RawIndexBlock, v7_compact_fee,
    },
};

use self::reader::Reader;
pub use self::txid::RawBlockHeader;
pub(crate) use self::txid::parse_raw_index_block;

const MAX_TRANSACTION_BYTES: usize = 2_000_000;
const MAX_VECTOR_ITEMS: usize = u16::MAX as usize;
const REGTEST_EQUIHASH_SOLUTION_BYTES: usize = 36;
const MAX_EQUIHASH_SOLUTION_BYTES: usize = 1_344;
const HEADER_PREFIX_BYTES: usize = 140;
const COMPACT_CIPHERTEXT_BYTES: usize = 52;

const SAPLING_V4_SPEND_BYTES: usize = 384;
const SAPLING_V4_OUTPUT_BYTES: usize = 948;
const SAPLING_SPEND_PREFIX_BYTES: usize = 96;
const SAPLING_OUTPUT_PREFIX_BYTES: usize = 756;
const ORCHARD_ACTION_BYTES: usize = 820;
const ORCHARD_PROOF_BASE_BYTES: usize = 2_720;
const ORCHARD_PROOF_PER_ACTION_BYTES: usize = 2_272;

const OVERWINTER_GROUP_ID: u32 = 0x03c4_8270;
const SAPLING_GROUP_ID: u32 = 0x892f_2085;
const V5_GROUP_ID: u32 = 0x26a7_270a;
const V6_GROUP_ID: u32 = 0xd884_b698;
const V7_GROUP_ID: u32 = 0x8787_a320;
const V7_HEADER_LE: [u8; 4] = (7u32 | (1 << 31)).to_le_bytes();

/// Common v7 header fields after `V7_GROUP_ID`: `nConsensusBranchId` (4) + `nExpiryHeight` (4),
/// matching Zakura's NU8 v7 codec (`nLockTime` lives in the transparent bundle).
const V7_HEADER_COMMON_BYTES: usize = 8;

const BCTV14_JOINSPLIT_BYTES: usize = 1_802;
const GROTH16_JOINSPLIT_BYTES: usize = 1_698;

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum CompactParseError {
    #[error("block {height} has a truncated header")]
    TruncatedHeader { height: u32 },
    #[error("block {height} framing: {source}")]
    Framing {
        height: u32,
        #[source]
        source: TransactionParseError,
    },
    #[error("block {height} contains {transactions} transactions but Zakura supplied {txids} IDs")]
    TransactionCount { height: u32, transactions: usize, txids: usize },
    #[error("block {height} transaction {index}: {source}")]
    Transaction {
        height: u32,
        index: usize,
        #[source]
        source: TransactionParseError,
    },
    #[error("block {height} commitment count exceeds u32")]
    CommitmentCount { height: u32 },
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum TransactionParseError {
    #[error("transaction is larger than {MAX_TRANSACTION_BYTES} bytes")]
    TooLarge,
    #[error("truncated transaction at byte {offset}")]
    Truncated { offset: usize },
    #[error("non-canonical CompactSize at byte {offset}")]
    NonCanonicalCompactSize { offset: usize },
    #[error("count or length at byte {offset} exceeds its bound")]
    LengthLimit { offset: usize },
    #[error("unsupported transaction header {header:#010x}")]
    UnsupportedHeader { header: u32 },
    #[error("wrong version group ID {actual:#010x}, expected {expected:#010x}")]
    VersionGroup { actual: u32, expected: u32 },
    /// A transaction header or shielded bundle violated structural validation rules (consensus
    /// branch ID, value balance range, reserved flags, or canonical proof length).
    #[error("invalid transaction structure at byte {offset}: {reason}")]
    InvalidStructure {
        /// Byte offset in the enclosing transaction or block input where the violation begins.
        offset: usize,
        /// Short description of the violated structural rule.
        reason: &'static str,
    },
    /// A ZIP 248 v7 bundle map or shielded bundle violated structural parsing rules, or a tracked
    /// shielded pool carried an unsupported bundle variant.
    #[error("invalid v7 bundle structure at byte {offset}: {reason}")]
    InvalidV7Bundle {
        /// Byte offset in the enclosing transaction or block input where the violation begins.
        offset: usize,
        /// Short description of the violated ZIP 248 structural or shielded-variant rule.
        reason: &'static str,
    },
    #[error("trailing bytes at byte {offset}")]
    TrailingBytes { offset: usize },
}

/// Output of single-pass raw block parsing: the compact block plus total transaction count.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedRawBlock {
    /// Compact block fields ready for indexing.
    pub block: ParsedCompactBlock,
    /// Total number of transactions in the block, including transparent-only ones.
    pub transaction_count: usize,
}

/// Error returned when parsing raw consensus block bytes directly into a [`ParsedCompactBlock`].
#[derive(Debug, thiserror::Error)]
pub enum RawBlockParseError {
    /// Block header, coinbase height, or txid validation failed.
    #[error(transparent)]
    Block(#[from] BlockAtHeightError),
    /// Compact block framing or transaction parsing failed.
    #[error(transparent)]
    Parse(#[from] CompactParseError),
}

/// The compact transactions of one block, and the commitments that all its transactions add to
/// each pool.
struct BlockTransactions {
    height: u32,
    transactions: Vec<CompactTransaction>,
    sapling_additions: usize,
    orchard_additions: usize,
    ironwood_additions: usize,
}

impl BlockTransactions {
    const fn new(height: u32) -> Self {
        Self {
            height,
            transactions: Vec::new(),
            sapling_additions: 0,
            orchard_additions: 0,
            ironwood_additions: 0,
        }
    }

    /// Adds the commitments of `transaction`. Keeps `transaction` only if it has shielded data.
    fn push(&mut self, transaction: CompactTransaction) -> Result<(), CompactParseError> {
        let overflow = CompactParseError::CommitmentCount { height: self.height };
        self.sapling_additions = self
            .sapling_additions
            .checked_add(transaction.sapling_outputs.len())
            .ok_or(overflow)?;
        self.orchard_additions = self
            .orchard_additions
            .checked_add(transaction.orchard_actions.len())
            .ok_or(overflow)?;
        self.ironwood_additions = self
            .ironwood_additions
            .checked_add(transaction.ironwood_actions.len())
            .ok_or(overflow)?;
        if transaction.has_payload() {
            self.transactions.push(transaction);
        }
        Ok(())
    }

    /// The parsed block with these transactions.
    fn into_block(
        self,
        hash: block::Hash,
        previous_hash: block::Hash,
        time: u32,
    ) -> Result<ParsedCompactBlock, CompactParseError> {
        let height = self.height;
        let overflow = |_| CompactParseError::CommitmentCount { height };
        Ok(ParsedCompactBlock {
            height,
            hash,
            previous_hash,
            time,
            transactions: self.transactions,
            sapling_additions: self.sapling_additions.try_into().map_err(overflow)?,
            orchard_additions: self.orchard_additions.try_into().map_err(overflow)?,
            ironwood_additions: self.ironwood_additions.try_into().map_err(overflow)?,
        })
    }
}

pub fn parse_block(block: &RawIndexBlock) -> Result<ParsedCompactBlock, CompactParseError> {
    let height = block.height.0;
    let mut reader = Reader::new(&block.bytes);
    reader.skip(HEADER_PREFIX_BYTES).map_err(|_| CompactParseError::TruncatedHeader { height })?;
    let solution_bytes = reader
        .compact_size(MAX_EQUIHASH_SOLUTION_BYTES)
        .map_err(|source| CompactParseError::Framing { height, source })?;
    reader.skip(solution_bytes).map_err(|_| CompactParseError::TruncatedHeader { height })?;
    let transaction_count = reader
        .compact_size(MAX_VECTOR_ITEMS)
        .map_err(|source| CompactParseError::Framing { height, source })?;
    if transaction_count != block.txids.len() {
        return Err(CompactParseError::TransactionCount {
            height,
            transactions: transaction_count,
            txids: block.txids.len(),
        });
    }
    let previous_hash = block
        .bytes
        .get(4..36)
        .and_then(|bytes| bytes.try_into().ok())
        .map(block::Hash)
        .ok_or(CompactParseError::TruncatedHeader { height })?;
    let time = u32::from_le_bytes(
        block
            .bytes
            .get(100..104)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(CompactParseError::TruncatedHeader { height })?,
    );

    let mut transactions = BlockTransactions::new(height);
    for (index, txid) in block.txids.iter().enumerate() {
        let start = reader.offset();
        let compact = parse_transaction_from(&mut reader, *txid, index as u64)
            .map_err(|source| CompactParseError::Transaction { height, index, source })?;
        if reader.offset() - start > MAX_TRANSACTION_BYTES {
            return Err(CompactParseError::Transaction {
                height,
                index,
                source: TransactionParseError::TooLarge,
            });
        }
        transactions.push(compact)?;
    }
    reader.finish().map_err(|source| CompactParseError::Framing { height, source })?;
    transactions.into_block(block.hash, previous_hash, time)
}

/// Parses the block header and declared transaction count from raw consensus block bytes.
pub fn parse_block_header(bytes: &[u8]) -> Result<RawBlockHeader, RawBlockError> {
    txid::read_block_header(bytes)
}

/// Parses a serialized Zcash block whose `header` was already read with [`parse_block_header`]
/// into a [`ParsedCompactBlock`], verifying the coinbase height equals `expected_height` and
/// computing txids only for transactions with shielded payloads.
///
/// # Validation scope
///
/// This function traverses the block once without full `Block::zcash_deserialize`: non-shielded
/// v1–v6 transactions are structurally validated and skipped, shielded v1–v6 transactions are
/// hashed directly from raw bytes, and the coinbase plus all v7 transactions are validated with
/// Zakura's transaction deserializer. It is intended for trusted node sources and does **not**
/// perform full consensus verification (such as elliptic-curve point decompression on non-coinbase
/// v1–v6 transactions, Groth16/Halo2 proof verification, or script execution).
pub fn parse_raw_block_with_header(
    bytes: &[u8],
    header: &RawBlockHeader,
    expected_height: u32,
) -> Result<ParsedCompactBlock, RawBlockParseError> {
    txid::check_max_block_bytes(bytes.len())
        .map_err(|source| BlockAtHeightError::Decode { height: expected_height, source })?;
    if header.transaction_count == 0 {
        return Err(BlockAtHeightError::Decode {
            height: expected_height,
            source: RawBlockError::CoinbaseHeight,
        }
        .into());
    }

    let Some(transactions_bytes) = bytes.get(header.transactions_offset..) else {
        return Err(CompactParseError::Framing {
            height: expected_height,
            source: TransactionParseError::Truncated { offset: bytes.len() },
        }
        .into());
    };
    let mut reader = Reader::with_base(transactions_bytes, header.transactions_offset);
    let mut transactions = BlockTransactions::new(expected_height);
    for index in 0..header.transaction_count {
        let start = reader.offset();
        let mut compact =
            parse_transaction_from(&mut reader, transaction::Hash([0; 32]), index as u64).map_err(
                |source| CompactParseError::Transaction { height: expected_height, index, source },
            )?;
        let end = reader.offset();
        if end - start > MAX_TRANSACTION_BYTES {
            return Err(CompactParseError::Transaction {
                height: expected_height,
                index,
                source: TransactionParseError::TooLarge,
            }
            .into());
        }
        let tx_slice = &bytes[start..end];
        if index == 0 {
            let (actual, coinbase_txid) = txid::decode_coinbase_from_slice(tx_slice)
                .map_err(|source| BlockAtHeightError::Decode { height: expected_height, source })?;
            if actual.0 != expected_height {
                return Err(BlockAtHeightError::Height {
                    expected: expected_height,
                    actual: actual.0,
                }
                .into());
            }
            if compact.has_payload() {
                compact.txid = coinbase_txid;
            }
        } else if compact.has_payload() {
            compact.txid =
                txid::txid_from_slice(tx_slice).map_err(|source| BlockAtHeightError::Decode {
                    height: expected_height,
                    source: RawBlockError::Deserialize(source),
                })?;
        } else if tx_slice.get(..4) == Some(&V7_HEADER_LE) {
            txid::validate_v7_from_slice(tx_slice).map_err(|source| {
                BlockAtHeightError::Decode {
                    height: expected_height,
                    source: RawBlockError::Deserialize(source),
                }
            })?;
        }
        transactions.push(compact)?;
    }
    reader
        .finish()
        .map_err(|source| CompactParseError::Framing { height: expected_height, source })?;
    Ok(transactions.into_block(header.hash, header.previous_hash, header.time)?)
}

/// Parses a serialized Zcash block at `expected_height` directly into a [`ParsedRawBlock`]
/// without full `Block::zcash_deserialize`.
///
/// Validates block size (`block::MAX_BLOCK_BYTES`), header version, Equihash solution length,
/// coinbase height, canonical Sapling/Orchard/Ironwood note commitment encodings, and transaction
/// framing/structure for trusted node sources rather than full consensus verification
/// (Groth16/Halo2 proof verification and script execution). See [`parse_raw_block_with_header`]
/// for details.
pub fn parse_raw_block_at_height(
    bytes: &[u8],
    expected_height: u32,
) -> Result<ParsedRawBlock, RawBlockParseError> {
    txid::check_max_block_bytes(bytes.len())
        .map_err(|source| BlockAtHeightError::Decode { height: expected_height, source })?;
    let header = parse_block_header(bytes)
        .map_err(|source| BlockAtHeightError::Decode { height: expected_height, source })?;
    let block = parse_raw_block_with_header(bytes, &header, expected_height)?;
    Ok(ParsedRawBlock { block, transaction_count: header.transaction_count })
}

/// Extracts a [`ParsedCompactBlock`] directly from an already-decoded Zakura [`BlockRef`],
/// avoiding re-serialization to raw bytes and re-parsing.
pub fn parse_zakura_block(
    block: &BlockRef,
    height: u32,
) -> Result<ParsedCompactBlock, CompactParseError> {
    let hash = block.hash();
    let previous_hash = block.header().previous_block_hash;
    let time = u32::try_from(block.header().time.timestamp())
        .expect("Zcash block header timestamp fits in u32");

    let mut transactions = BlockTransactions::new(height);
    for (index, transaction) in block.transactions().enumerate() {
        let sapling_spends: Vec<_> = transaction
            .sapling_nullifiers()
            .map(|nullifier| <[u8; 32]>::from(*nullifier))
            .collect();
        let sapling_outputs: Vec<_> = transaction
            .sapling_outputs()
            .map(|output| {
                let encrypted: [u8; 580] = output.enc_ciphertext.into();
                CompactSaplingOutput {
                    cmu: output.cm_u.to_bytes(),
                    ephemeral_key: <[u8; 32]>::from(&output.ephemeral_key),
                    ciphertext: encrypted[..COMPACT_CIPHERTEXT_BYTES]
                        .try_into()
                        .expect("encrypted note has at least 52 bytes"),
                }
            })
            .collect();
        let orchard_actions: Vec<_> =
            transaction.orchard_actions().map(compact_action_from_zakura).collect();
        let ironwood_actions: Vec<_> =
            transaction.ironwood_actions().map(compact_action_from_zakura).collect();

        if sapling_spends.is_empty()
            && sapling_outputs.is_empty()
            && orchard_actions.is_empty()
            && ironwood_actions.is_empty()
        {
            continue;
        }

        let fee = match transaction {
            Transaction::V7 { v7_fields, .. } => {
                v7_compact_fee(i64::from(v7_fields.value_deltas.fee), v7_fields.coinbase.is_some())
            }
            _ => 0,
        };
        transactions.push(CompactTransaction {
            index: index as u64,
            txid: transaction.hash(),
            fee,
            sapling_spends,
            sapling_outputs,
            orchard_actions,
            ironwood_actions,
        })?;
    }
    transactions.into_block(hash, previous_hash, time)
}

fn compact_action_from_zakura(action: &orchard::Action) -> CompactShieldedAction {
    let ephemeral_key = <[u8; 32]>::from(&action.ephemeral_key);
    let encrypted: [u8; 580] = action.enc_ciphertext.into();
    CompactShieldedAction {
        nullifier: <[u8; 32]>::from(action.nullifier),
        commitment: <[u8; 32]>::from(action.cm_x),
        ephemeral_key_shifted: shifted_ephemeral_key(&ephemeral_key),
        ephemeral_key,
        ciphertext: encrypted[..COMPACT_CIPHERTEXT_BYTES]
            .try_into()
            .expect("encrypted note has at least 52 bytes"),
    }
}

/// Parses a block from its stored parts: the header fields the index keeps and each transaction's
/// raw bytes with its id. This is what a `FinalizedBlockSource` of the indexer
/// calls for every block it sends; it never deserializes the transactions beyond what the compact
/// format needs.
pub fn parse_stored_block<'a>(
    height: u32,
    hash: block::Hash,
    previous_hash: block::Hash,
    time: u32,
    transactions: impl IntoIterator<Item = (&'a [u8], transaction::Hash)>,
) -> Result<ParsedCompactBlock, CompactParseError> {
    let mut compact = BlockTransactions::new(height);
    for (index, (bytes, txid)) in transactions.into_iter().enumerate() {
        let transaction = parse_transaction(bytes, txid, index as u64)
            .map_err(|source| CompactParseError::Transaction { height, index, source })?;
        compact.push(transaction)?;
    }
    compact.into_block(hash, previous_hash, time)
}

pub fn parse_transaction(
    bytes: &[u8],
    txid: transaction::Hash,
    index: u64,
) -> Result<CompactTransaction, TransactionParseError> {
    if bytes.len() > MAX_TRANSACTION_BYTES {
        return Err(TransactionParseError::TooLarge);
    }

    let mut reader = Reader::new(bytes);
    let compact = parse_transaction_from(&mut reader, txid, index)?;
    reader.finish()?;
    Ok(compact)
}

fn parse_transaction_from(
    reader: &mut Reader<'_>,
    txid: transaction::Hash,
    index: u64,
) -> Result<CompactTransaction, TransactionParseError> {
    let header = reader.u32()?;
    let version = header & 0x7fff_ffff;
    let overwintered = header >> 31 != 0;
    let mut compact = CompactTransaction {
        index,
        txid,
        fee: 0,
        sapling_spends: Vec::new(),
        sapling_outputs: Vec::new(),
        orchard_actions: Vec::new(),
        ironwood_actions: Vec::new(),
    };

    match (version, overwintered) {
        (1, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)?;
        }
        (2, false) => {
            reader.transparent_bundle()?;
            reader.skip(4)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)?;
        }
        (3, true) => {
            reader.version_group(OVERWINTER_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            reader.joinsplits(BCTV14_JOINSPLIT_BYTES)?;
        }
        (4, true) => {
            reader.version_group(SAPLING_GROUP_ID)?;
            reader.transparent_bundle()?;
            reader.skip(8)?;
            let balance_offset = reader.offset();
            let value_balance = reader.i64()?;
            (compact.sapling_spends, compact.sapling_outputs) =
                reader.sapling_v4(value_balance, balance_offset)?;
        }
        (5, true) => {
            reader.version_group(V5_GROUP_ID)?;
            let _ = reader.consensus_branch_id(NetworkUpgrade::Nu5)?;
            reader.skip(8)?;
            reader.transparent_bundle()?;
            (compact.sapling_spends, compact.sapling_outputs) = reader.sapling_v5()?;
            compact.orchard_actions = reader.actions(false)?;
        }
        (6, true) => {
            reader.version_group(V6_GROUP_ID)?;
            let _ = reader.consensus_branch_id(NetworkUpgrade::Nu6_3)?;
            reader.skip(8)?;
            reader.transparent_bundle()?;
            (compact.sapling_spends, compact.sapling_outputs) = reader.sapling_v5()?;
            compact.orchard_actions = reader.actions(false)?;
            compact.ironwood_actions = reader.actions(true)?;
        }
        (7, true) => {
            reader.version_group(V7_GROUP_ID)?;
            reader.skip(V7_HEADER_COMMON_BYTES)?;
            v7::parse_v7_bundles(reader, &mut compact)?;
        }
        _ => return Err(TransactionParseError::UnsupportedHeader { header }),
    }

    Ok(compact)
}

#[cfg(test)]
mod tests;
