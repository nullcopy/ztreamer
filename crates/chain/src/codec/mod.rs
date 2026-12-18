//! Versioned codecs for individual compact blocks and random-access 1,000-block ranges.

use std::fmt;

use prost::{Message, bytes::Bytes};
use zakura_chain::block;
use ztreamer_protocol::{EncodedCompactBlock, compact_bytes, proto};

use crate::{
    epk_shift,
    protobuf::{ACTION_BASE_FIELD_LEN, ACTION_SHIFTED_FIELD_LEN, ProtoLayout, TxFilter},
    types::CompactTransaction,
};

/// The number of blocks in a sealed range.
pub const RANGE_SIZE: u32 = 1_000;

/// The format version of one block record. Records with shifted ephemeral keys (the `epk-shift`
/// feature) are version 2.
pub(crate) const BLOCK_FORMAT_VERSION: u8 = if epk_shift::ENABLED { 2 } else { 1 };
/// The format version of the packed range blobs that the index writes. Ranges of records with
/// shifted ephemeral keys are version 2, so replicas and snapshots of the other format are
/// refused.
pub const RANGE_FORMAT_VERSION: u8 = if epk_shift::ENABLED { 2 } else { 1 };
/// The largest encoded compact block record.
pub const MAX_RECORD_BYTES: usize = 2_000_000;

/// A conservative protobuf size of one Orchard or Ironwood action: 160 bytes, plus 34 for the
/// tag, the length and the 32 bytes of a shifted ephemeral key.
const ACTION_SIZE_BOUND: u128 = if epk_shift::ENABLED { 194 } else { 160 };

const _: () = assert!(
    ACTION_SIZE_BOUND
        >= if epk_shift::ENABLED { ACTION_SHIFTED_FIELD_LEN } else { ACTION_BASE_FIELD_LEN }
            as u128
);

const PROTOBUF_ENVELOPE_BYTES: usize = 1 + 2 * size_of::<u32>() + 2 * size_of::<block::Hash>();

/// The bytes of a range before its offset table: the format version, the first and the last
/// height, the previous hash of the first block, and the hash of the last block.
pub const RANGE_ENVELOPE_BYTES: usize = 1 + 2 * size_of::<u32>() + 2 * size_of::<block::Hash>();

/// A record that [`write_range`] can put into a range.
trait RangeRecord {
    /// The height, the hash, and the previous hash of the record.
    fn id(&self) -> Result<(u32, block::Hash, block::Hash), CodecError>;
    /// Writes the record encoding at the end of `bytes`.
    fn write_to(&self, bytes: &mut Vec<u8>) -> Result<(), CodecError>;
}

/// Owned record views: no LMDB transaction or mapped slice escapes a read call.
pub trait StoredBlock: Sized {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError>;
    fn from_record(record: &CompactBlockRecord) -> Self;
    fn height(&self) -> u32;
    fn hash(&self) -> block::Hash;
    fn previous_hash(&self) -> block::Hash;
}

/// The height, hash, and previous hash of a stored block record, decoded from its envelope
/// without parsing the protobuf payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordHeader {
    pub height: u32,
    pub hash: block::Hash,
    pub previous_hash: block::Hash,
}

impl StoredBlock for RecordHeader {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, _) = protobuf_envelope(bytes)?;
        Ok(Self { height, hash, previous_hash })
    }

    fn from_record(record: &CompactBlockRecord) -> Self {
        Self { height: record.height, hash: record.hash, previous_hash: record.previous_hash }
    }
    fn height(&self) -> u32 {
        self.height
    }
    fn hash(&self) -> block::Hash {
        self.hash
    }
    fn previous_hash(&self) -> block::Hash {
        self.previous_hash
    }
}

/// The header, timestamp, and ending note commitment tree sizes of a stored block record,
/// decoded without allocating or parsing the compact transaction list.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordTreeMeta {
    /// Block height verified against both the record envelope and protobuf payload.
    pub height: u32,
    /// Block hash verified against both the record envelope and protobuf payload.
    pub hash: block::Hash,
    /// Parent block hash verified against both the record envelope and protobuf payload.
    pub previous_hash: block::Hash,
    /// Block header timestamp in seconds since the Unix epoch.
    pub time: u32,
    /// Cumulative note commitment counts at the end of this block.
    pub end_tree_sizes: TreeSizes,
}

#[derive(prost::Message)]
struct CompactBlockTreeMeta {
    #[prost(uint64, tag = "2")]
    height: u64,
    #[prost(bytes = "vec", tag = "3")]
    hash: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    prev_hash: Vec<u8>,
    #[prost(uint32, tag = "5")]
    time: u32,
    #[prost(message, optional, tag = "8")]
    chain_metadata: Option<proto::ChainMetadata>,
}

impl StoredBlock for RecordTreeMeta {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        let meta = CompactBlockTreeMeta::decode(payload).map_err(|_| CodecError::InvalidRecord)?;
        if meta.height != u64::from(height)
            || meta.hash.as_slice() != hash.0
            || meta.prev_hash.as_slice() != previous_hash.0
        {
            return Err(CodecError::InvalidRecord);
        }
        let trees = meta.chain_metadata.ok_or(CodecError::InvalidRecord)?;
        Ok(Self {
            height,
            hash,
            previous_hash,
            time: meta.time,
            end_tree_sizes: TreeSizes {
                sapling: trees.sapling_commitment_tree_size,
                orchard: trees.orchard_commitment_tree_size,
                ironwood: trees.ironwood_commitment_tree_size,
            },
        })
    }

    fn from_record(record: &CompactBlockRecord) -> Self {
        Self {
            height: record.height,
            hash: record.hash,
            previous_hash: record.previous_hash,
            time: record.time,
            end_tree_sizes: record.end_tree_sizes,
        }
    }

    fn height(&self) -> u32 {
        self.height
    }
    fn hash(&self) -> block::Hash {
        self.hash
    }
    fn previous_hash(&self) -> block::Hash {
        self.previous_hash
    }
}

/// Borrowed view of a stored block record: its envelope header and protobuf payload slice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncodedBlockRef<'a> {
    /// Block height, hash, and parent hash from the record envelope.
    pub header: RecordHeader,
    /// Raw protobuf `CompactBlock` payload, without a length prefix.
    pub payload: &'a [u8],
}

impl<'a> EncodedBlockRef<'a> {
    /// Decodes the envelope of one stored block record without copying its protobuf payload.
    pub fn decode(bytes: &'a [u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        Ok(Self { header: RecordHeader { height, hash, previous_hash }, payload })
    }
}

/// Metadata for continuity checks plus a response ready for Prost/Tonic to copy.
#[derive(Debug)]
pub struct EncodedBlockRecord {
    pub height: u32,
    pub hash: block::Hash,
    pub previous_hash: block::Hash,
    pub block: EncodedCompactBlock,
}

/// A decoded protobuf view for requests that need pool/nullifier projection.
#[derive(Debug)]
pub struct ProtobufBlockRecord(pub proto::CompactBlock);

impl StoredBlock for ProtobufBlockRecord {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        let block = proto::CompactBlock::decode(payload).map_err(|_| CodecError::InvalidRecord)?;
        if block.height != u64::from(height)
            || block.hash != hash.0
            || block.prev_hash != previous_hash.0
            || block.chain_metadata.is_none()
        {
            return Err(CodecError::InvalidRecord);
        }
        Ok(Self(block))
    }

    fn from_record(record: &CompactBlockRecord) -> Self {
        Self(record.to_proto())
    }
    fn height(&self) -> u32 {
        self.0.height as u32
    }
    fn hash(&self) -> block::Hash {
        block::Hash(self.0.hash.as_slice().try_into().expect("decode checked the hash length"))
    }
    fn previous_hash(&self) -> block::Hash {
        block::Hash(
            self.0
                .prev_hash
                .as_slice()
                .try_into()
                .expect("decode checked the previous hash length"),
        )
    }
}

impl StoredBlock for EncodedBlockRecord {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        Ok(Self {
            height,
            hash,
            previous_hash,
            block: EncodedCompactBlock::from_encoded(Bytes::copy_from_slice(payload)),
        })
    }

    fn from_record(record: &CompactBlockRecord) -> Self {
        let layout = ProtoLayout::measure(record, TxFilter::ShieldedOnly);
        let mut bytes = Vec::with_capacity(layout.payload_len());
        layout.encode_into(&mut bytes);
        Self {
            height: record.height,
            hash: record.hash,
            previous_hash: record.previous_hash,
            block: EncodedCompactBlock::from_encoded(Bytes::from(bytes)),
        }
    }

    fn height(&self) -> u32 {
        self.height
    }
    fn hash(&self) -> block::Hash {
        self.hash
    }
    fn previous_hash(&self) -> block::Hash {
        self.previous_hash
    }
}

impl StoredBlock for CompactBlockRecord {
    fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        Self::decode(bytes)
    }
    fn from_record(record: &Self) -> Self {
        record.clone()
    }
    fn height(&self) -> u32 {
        self.height
    }
    fn hash(&self) -> block::Hash {
        self.hash
    }
    fn previous_hash(&self) -> block::Hash {
        self.previous_hash
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
/// The final index record, which gets stored in LMDB.
pub struct CompactBlockRecord {
    pub height: u32,
    pub hash: block::Hash,
    pub previous_hash: block::Hash,
    pub time: u32,
    pub transactions: Vec<CompactTransaction>,
    pub end_tree_sizes: TreeSizes,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
/// Cumulative tree sizes per pool, by number of note commitments.
pub struct TreeSizes {
    pub sapling: u32,
    pub orchard: u32,
    pub ironwood: u32,
}

impl TreeSizes {
    /// Returns `true` if each pool size is at least the size in `below`. The sizes of a chain do
    /// not decrease from one block to the next.
    pub const fn follows(self, below: Self) -> bool {
        self.sapling >= below.sapling
            && self.orchard >= below.orchard
            && self.ironwood >= below.ironwood
    }

    /// The note commitments in all three trees.
    pub const fn total(self) -> u64 {
        self.sapling as u64 + self.orchard as u64 + self.ironwood as u64
    }

    /// Adds `other` pool by pool. Returns `None` if a pool size overflows.
    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self {
            sapling: self.sapling.checked_add(other.sapling)?,
            orchard: self.orchard.checked_add(other.orchard)?,
            ironwood: self.ironwood.checked_add(other.ironwood)?,
        })
    }

    /// Subtracts `other` pool by pool. Returns `None` if a pool size underflows.
    pub fn checked_sub(self, other: Self) -> Option<Self> {
        Some(Self {
            sapling: self.sapling.checked_sub(other.sapling)?,
            orchard: self.orchard.checked_sub(other.orchard)?,
            ironwood: self.ironwood.checked_sub(other.ironwood)?,
        })
    }
}

#[derive(Clone, Copy, Debug, thiserror::Error, Eq, PartialEq)]
pub enum CodecError {
    #[error("encoded value is truncated")]
    Truncated,
    #[error("unsupported {kind} format version {version}")]
    Version { kind: &'static str, version: u8 },
    #[error("encoded count, length, or offset is invalid")]
    Length,
    #[error("encoded value has trailing bytes")]
    TrailingBytes,
    #[error("encoded block record is invalid")]
    InvalidRecord,
    #[error("range must contain exactly {RANGE_SIZE} contiguous aligned blocks")]
    InvalidRange,
    #[error("range record index is outside 0..{RANGE_SIZE}")]
    RangeIndex,
}

impl CompactBlockRecord {
    /// The note commitments that the block adds to each tree: its Sapling outputs, its Orchard
    /// actions, and its Ironwood actions. A count above `u32::MAX` saturates.
    pub fn additions(&self) -> TreeSizes {
        let count = |len: fn(&CompactTransaction) -> usize| {
            u32::try_from(self.transactions.iter().map(len).sum::<usize>()).unwrap_or(u32::MAX)
        };
        TreeSizes {
            sapling: count(|tx| tx.sapling_outputs.len()),
            orchard: count(|tx| tx.orchard_actions.len()),
            ironwood: count(|tx| tx.ironwood_actions.len()),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>, CodecError> {
        let mut bytes = Vec::new();
        self.encode_into(&mut bytes)?;
        Ok(bytes)
    }

    /// Checks the rules that a stored record must obey and that the protobuf decode does not
    /// check: each compact transaction must contain shielded data, as emitted by the parser.
    pub fn check(&self) -> Result<(), CodecError> {
        if self.transactions.iter().any(|tx| !tx.has_payload()) {
            return Err(CodecError::InvalidRecord);
        }
        Ok(())
    }

    fn encode_into(&self, bytes: &mut Vec<u8>) -> Result<(), CodecError> {
        self.check()?;
        let layout = ProtoLayout::measure(self, TxFilter::All);
        let len = layout.payload_len();
        if len.checked_add(PROTOBUF_ENVELOPE_BYTES).is_none_or(|len| len > MAX_RECORD_BYTES) {
            return Err(CodecError::Length);
        }
        bytes.reserve(PROTOBUF_ENVELOPE_BYTES + len);
        bytes.push(BLOCK_FORMAT_VERSION);
        put_u32(bytes, self.height);
        bytes.extend_from_slice(&self.hash.0);
        bytes.extend_from_slice(&self.previous_hash.0);
        put_u32(bytes, len as u32);
        layout.encode_into(bytes);
        Ok(())
    }

    /// An upper bound of the encoded size of a record with `transactions`.
    pub fn encoded_size_bound(transactions: &[CompactTransaction]) -> Result<usize, CodecError> {
        // Conservative protobuf sizes, including tags/lengths and maximum varints.
        // u128 keeps count arithmetic safe before enforcing the record limit.
        let size = 192
            + transactions
                .iter()
                .map(|tx| {
                    64 + 36 * tx.sapling_spends.len() as u128
                        + 128 * tx.sapling_outputs.len() as u128
                        + ACTION_SIZE_BOUND * tx.orchard_actions.len() as u128
                        + ACTION_SIZE_BOUND * tx.ironwood_actions.len() as u128
                })
                .sum::<u128>();
        usize::try_from(size)
            .ok()
            .filter(|size| *size <= MAX_RECORD_BYTES)
            .ok_or(CodecError::Length)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let (height, hash, previous_hash, payload) = protobuf_envelope(bytes)?;
        // Bytes fields share this owned buffer while decoding.
        let block = compact_bytes::CompactBlock::decode(Bytes::copy_from_slice(payload))
            .map_err(|_| CodecError::InvalidRecord)?;
        let record = Self::from_proto(block)?;
        if record.height != height || record.hash != hash || record.previous_hash != previous_hash {
            return Err(CodecError::InvalidRecord);
        }
        Ok(record)
    }
}

fn protobuf_envelope(bytes: &[u8]) -> Result<(u32, block::Hash, block::Hash, &[u8]), CodecError> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(CodecError::Length);
    }
    let mut reader = Reader::new(bytes);
    if reader.u8()? != BLOCK_FORMAT_VERSION {
        return Err(CodecError::InvalidRecord);
    }
    let height = reader.u32()?;
    let hash = block::Hash(reader.array()?);
    let previous_hash = block::Hash(reader.array()?);
    let len = reader.count()?;
    let payload = reader.take(len)?;
    reader.finish().map_err(|_| CodecError::InvalidRecord)?;
    Ok((height, hash, previous_hash, payload))
}

pub fn encode_range(records: &[CompactBlockRecord]) -> Result<Vec<u8>, CodecError> {
    // Allocate only the fixed envelope. Do not read every record to calculate the size.
    write_range(records, 0)
}

/// Puts encoded block records (as stored in `mutable_blocks`) into a range. It does not decode
/// the records. It reads only the envelope of each record to check the height sequence.
pub fn encode_range_from_bytes(parts: &[&[u8]]) -> Result<Vec<u8>, CodecError> {
    let body_len = parts.iter().try_fold(0usize, |len, part| {
        len.checked_add(size_of::<u32>() + part.len()).ok_or(CodecError::Length)
    })?;
    write_range(parts, body_len)
}

impl RangeRecord for CompactBlockRecord {
    fn id(&self) -> Result<(u32, block::Hash, block::Hash), CodecError> {
        Ok((self.height, self.hash, self.previous_hash))
    }

    fn write_to(&self, bytes: &mut Vec<u8>) -> Result<(), CodecError> {
        self.encode_into(bytes)
    }
}

/// The bytes of a `mutable_blocks` row. They are already the record encoding.
impl RangeRecord for &[u8] {
    fn id(&self) -> Result<(u32, block::Hash, block::Hash), CodecError> {
        protobuf_envelope(self)
            .map(|(height, hash, previous_hash, _)| (height, hash, previous_hash))
    }

    fn write_to(&self, bytes: &mut Vec<u8>) -> Result<(), CodecError> {
        bytes.extend_from_slice(self);
        Ok(())
    }
}

/// Checks that `records` are one aligned range with a correct hash chain. Then it writes the
/// envelope, the offset table, and each record with its length, in one pass.
///
/// An aligned range holds exactly [`RANGE_SIZE`] blocks, and its first height is a multiple of
/// [`RANGE_SIZE`]. With `RANGE_SIZE = 1000`, the range that starts at 2,000 holds heights
/// 2,000 to 2,999 and no other heights. Each block must be the child of the block before it:
///
/// ```text
/// records[0]    height 2000  previous_hash = P (the parent of the range, outside it)
/// records[1]    height 2001  previous_hash = hash of records[0]
/// ...
/// records[999]  height 2999  previous_hash = hash of records[998], hash = H
/// ```
///
/// The range then stores P and H in its envelope. A reader can check that two ranges connect
/// without decoding a record. The checks below are in this order: the count, the start
/// height, then for each next record the height + 1 and the link to the previous hash.
///
/// The output bytes (all integers are big-endian `u32`):
///
/// ```text
/// version (u8) | first height | last height | P (32 bytes) | H (32 bytes)
/// offsets: RANGE_SIZE + 1 values. Each is a position in the body, from the body start.
///          offsets[i] is where record i starts. offsets[RANGE_SIZE] is the body length.
/// body:    for each record: length | record bytes
/// ```
///
/// The function writes an offset and a length before it knows them, so it writes zeros first
/// and sets the values after it writes each record. `body_len` is only the capacity hint for
/// the body. It can be zero.
fn write_range<R: RangeRecord>(records: &[R], body_len: usize) -> Result<Vec<u8>, CodecError> {
    if records.len() != RANGE_SIZE as usize {
        return Err(CodecError::InvalidRange);
    }
    let (first_height, mut last_hash, first_previous_hash) = records[0].id()?;
    // The range must start at a range boundary: 0, 1000, 2000, ...
    if !first_height.is_multiple_of(RANGE_SIZE) {
        return Err(CodecError::InvalidRange);
    }
    let mut last_height = first_height;
    // Each record must have the next height and point to the hash of the record before it.
    for record in &records[1..] {
        let (height, hash, previous_hash) = record.id()?;
        if last_height.checked_add(1) != Some(height) || previous_hash != last_hash {
            return Err(CodecError::InvalidRange);
        }
        (last_height, last_hash) = (height, hash);
    }

    // offset table size is (number of records + 1) * 4 bytes
    let offsets_len = records
        .len()
        .checked_add(1)
        .and_then(|len| len.checked_mul(size_of::<u32>()))
        .ok_or(CodecError::Length)?;
    let capacity = RANGE_ENVELOPE_BYTES
        .checked_add(offsets_len)
        .and_then(|len| len.checked_add(body_len))
        .ok_or(CodecError::Length)?;
    let mut bytes = Vec::with_capacity(capacity);
    bytes.push(RANGE_FORMAT_VERSION);
    put_u32(&mut bytes, first_height);
    put_u32(&mut bytes, last_height);
    bytes.extend_from_slice(&first_previous_hash.0);
    bytes.extend_from_slice(&last_hash.0);
    // reserve offset table
    let offsets_start = bytes.len();
    bytes.resize(offsets_start + offsets_len, 0);
    let body_start = bytes.len();

    // serialize directly into final buffer
    for (index, record) in records.iter().enumerate() {
        let offset = bytes.len() - body_start;
        set_u32(&mut bytes, offsets_start + index * size_of::<u32>(), offset)?;
        let length_offset = bytes.len();
        put_u32(&mut bytes, 0);
        let record_start = bytes.len();
        record.write_to(&mut bytes)?;
        // after serializing, backpatch the length field
        let record_len = bytes.len() - record_start;
        set_u32(&mut bytes, length_offset, record_len)?;
    }
    // write the 1001st offset to mark end of the body
    let final_offset = bytes.len() - body_start;
    set_u32(&mut bytes, offsets_start + records.len() * size_of::<u32>(), final_offset)?;
    Ok(bytes)
}

pub fn decode_range_record(bytes: &[u8], index: usize) -> Result<CompactBlockRecord, CodecError> {
    RangeDecoder::new(bytes)?.record(index)
}

/// Parses a range envelope once, then decodes selected records without allocating an offset table.
///
/// When constructed with [`RangeDecoder::new_trusted`], interior entries of `offsets` are
/// unvalidated and may be out of order or out of bounds for `body`. Every accessor on
/// `RangeDecoder` MUST therefore slice `body` via `.get(..)` and never via unchecked indexing.
pub struct RangeDecoder<'a> {
    start: u32,
    first_previous_hash: block::Hash,
    terminal_hash: block::Hash,
    /// `RANGE_SIZE + 1` big-endian `u32` offsets into `body`; interior entries are unvalidated
    /// under [`RangeDecoder::new_trusted`].
    offsets: &'a [u8],
    body: &'a [u8],
}

impl<'a> RangeDecoder<'a> {
    /// Reads the envelope and validates the full offset table of a range written by
    /// [`encode_range`].
    pub fn new(bytes: &'a [u8]) -> Result<Self, CodecError> {
        let decoder = Self::new_trusted(bytes)?;
        decoder
            .offsets
            .as_chunks::<{ size_of::<u32>() }>()
            .0
            .iter()
            .map(|chunk| u32::from_be_bytes(*chunk))
            .is_sorted()
            .then_some(decoder)
            .ok_or(CodecError::Length)
    }

    /// Reads the envelope and endpoint offsets of an already-validated range in O(1), without
    /// scanning interior entries in its offset table.
    ///
    /// # Trust contract
    ///
    /// Use this only for bytes this process wrote or already validated with [`Self::new`]; use
    /// [`Self::new`] for untrusted or newly imported bytes.
    ///
    /// Interior offsets (`1..RANGE_SIZE`) are unvalidated at construction time, so every accessor
    /// on `RangeDecoder` (such as [`Self::record_as`]) MUST slice `self.body` via `.get(..)` and
    /// never via unchecked indexing. Because interior offsets are checked lazily per read rather
    /// than upfront, a corrupted offset table under `new_trusted` is detected only when an
    /// affected record is read and may surface as [`CodecError::Length`], [`CodecError::Truncated`],
    /// [`CodecError::TrailingBytes`], [`CodecError::InvalidRecord`], or [`CodecError::InvalidRange`]
    /// depending on the mis-framed slice, whereas [`Self::new`] always rejects non-monotonic
    /// tables upfront with [`CodecError::Length`].
    pub fn new_trusted(bytes: &'a [u8]) -> Result<Self, CodecError> {
        let mut reader = Reader::new(bytes);
        let version = reader.u8()?;
        if version != RANGE_FORMAT_VERSION {
            return Err(CodecError::Version { kind: "range", version });
        }
        let start = reader.u32()?;
        let end = reader.u32()?;
        let first_previous_hash = block::Hash(reader.array()?);
        let terminal_hash = block::Hash(reader.array()?);
        if !start.is_multiple_of(RANGE_SIZE) || start.checked_add(RANGE_SIZE - 1) != Some(end) {
            return Err(CodecError::InvalidRange);
        }

        let offsets = reader.take((RANGE_SIZE as usize + 1) * size_of::<u32>())?;
        let body = reader.take(reader.remaining())?;
        let decoder = Self { start, first_previous_hash, terminal_hash, offsets, body };
        if decoder.offset(0) != 0 || decoder.offset(RANGE_SIZE as usize) != body.len() {
            return Err(CodecError::Length);
        }
        Ok(decoder)
    }

    /// The first height of the range.
    pub const fn start(&self) -> u32 {
        self.start
    }

    /// Decodes record `index` of the range. Checks that its height is the range start plus
    /// `index`, and that the first and the last record agree with the hashes in the envelope.
    pub fn record(&self, index: usize) -> Result<CompactBlockRecord, CodecError> {
        self.record_as(index)
    }

    /// The record at `index` of the range, as `T`.
    pub fn record_as<T: StoredBlock>(&self, index: usize) -> Result<T, CodecError> {
        let record = T::decode(self.record_bytes(index)?)?;
        self.check_record(
            index,
            RecordHeader {
                height: record.height(),
                hash: record.hash(),
                previous_hash: record.previous_hash(),
            },
        )?;
        Ok(record)
    }

    /// Borrows the encoded record at `index` of the range without copying its protobuf payload.
    pub fn record_ref(&self, index: usize) -> Result<EncodedBlockRef<'a>, CodecError> {
        let record = EncodedBlockRef::decode(self.record_bytes(index)?)?;
        self.check_record(index, record.header)?;
        Ok(record)
    }

    fn record_bytes(&self, index: usize) -> Result<&'a [u8], CodecError> {
        if index >= RANGE_SIZE as usize {
            return Err(CodecError::RangeIndex);
        }
        let envelope =
            self.body.get(self.offset(index)..self.offset(index + 1)).ok_or(CodecError::Length)?;
        let mut envelope = Reader::new(envelope);
        let record_len = envelope.count()?;
        let bytes = envelope.take(record_len)?;
        envelope.finish()?;
        Ok(bytes)
    }

    fn check_record(&self, index: usize, header: RecordHeader) -> Result<(), CodecError> {
        if self.start.checked_add(index as u32) != Some(header.height)
            || (index == 0 && header.previous_hash != self.first_previous_hash)
            || (index + 1 == RANGE_SIZE as usize && header.hash != self.terminal_hash)
        {
            return Err(CodecError::InvalidRange);
        }
        Ok(())
    }

    /// Reads offset table entry `index` (`0..=RANGE_SIZE`).
    ///
    /// Interior entries are unvalidated under [`Self::new_trusted`]: callers MUST slice
    /// `self.body` via `.get(..)` and never via unchecked indexing.
    fn offset(&self, index: usize) -> usize {
        let start = index * size_of::<u32>();
        u32::from_be_bytes(
            self.offsets[start..start + size_of::<u32>()]
                .try_into()
                .expect("offset table width was checked"),
        ) as usize
    }
}

impl fmt::Debug for RangeDecoder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RangeDecoder")
            .field("start", &self.start)
            .field("first_previous_hash", &self.first_previous_hash)
            .field("terminal_hash", &self.terminal_hash)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

fn put_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_be_bytes());
}

fn set_u32(bytes: &mut [u8], offset: usize, value: usize) -> Result<(), CodecError> {
    bytes[offset..offset + size_of::<u32>()]
        .copy_from_slice(&u32::try_from(value).map_err(|_| CodecError::Length)?.to_be_bytes());
    Ok(())
}

/// Writes `count` as a big-endian `u32`.
pub fn put_count(bytes: &mut Vec<u8>, count: usize) {
    let count = u32::try_from(count).expect("range metadata lists are far below u32::MAX items");
    bytes.extend_from_slice(&count.to_be_bytes());
}

/// Writes the length of `value` with [`put_count`], then `value`.
pub fn put_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    put_count(bytes, value.len());
    bytes.extend_from_slice(value);
}

/// Reads a flag byte: 0 or 1. Another value is [`CodecError::InvalidRecord`].
pub fn take_bool(reader: &mut Reader<'_>) -> Result<bool, CodecError> {
    match reader.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::InvalidRecord),
    }
}

/// A cursor over an encoded value. Every read is bounds-checked; a short value is
/// [`CodecError::Truncated`].
#[derive(Debug)]
pub struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    const fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    pub fn take(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self.offset.checked_add(len).ok_or(CodecError::Length)?;
        let value = self.bytes.get(self.offset..end).ok_or(CodecError::Truncated)?;
        self.offset = end;
        Ok(value)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], CodecError> {
        Ok(self.take(N)?.try_into().expect("length was checked"))
    }

    pub fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> Result<u16, CodecError> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub fn u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    pub fn u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    /// Reads a count or a length that [`put_count`] wrote: a big-endian `u32`.
    pub fn count(&mut self) -> Result<usize, CodecError> {
        Ok(self.u32()? as usize)
    }

    /// Reads a `u32` length and that many bytes.
    pub fn bytes(&mut self) -> Result<&'a [u8], CodecError> {
        let len = self.count()?;
        self.take(len)
    }

    pub const fn finish(self) -> Result<(), CodecError> {
        if self.remaining() == 0 { Ok(()) } else { Err(CodecError::TrailingBytes) }
    }
}

#[cfg(test)]
mod tests;
