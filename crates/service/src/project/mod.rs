//! Compact index record projection, shielded-pool filtering, and protobuf response construction.

mod fields;
mod transparent;

use std::collections::HashSet;

use tonic::Status;
use zakura_chain::{
    serialization::{BytesInDisplayOrder as _, ZcashDeserialize as _},
    transaction,
};
use ztreamer_chain::{
    codec::CodecError,
    parser::parse_transaction,
    types::{CompactShieldedAction, CompactTransaction},
};
use ztreamer_index::index::IndexError;
use ztreamer_protocol::{EncodedCompactBlock, proto};

pub(crate) use self::transparent::{TransparentOverlay, add_transparent_txs};
use self::{
    fields::{WireField, WireFields},
    transparent::{legacy_transparent_io, pq_transparent_io},
};

// Field numbers in `compact_formats.proto`.
const BLOCK_VTX: u64 = 7;
const BLOCK_CHAIN_METADATA: u64 = 8;
const TX_SPENDS: u64 = 4;
const TX_OUTPUTS: u64 = 5;
const TX_ACTIONS: u64 = 6;
const TX_IRONWOOD_ACTIONS: u64 = 9;
const ACTION_NULLIFIER: u64 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PoolSelection {
    pub(crate) transparent: bool,
    pub(crate) pq_transparent: bool,
    sapling: bool,
    orchard: bool,
    ironwood: bool,
}

impl PoolSelection {
    /// Every shielded pool, without transparent data.
    pub(crate) const ALL_SHIELDED: Self = Self {
        transparent: false,
        pq_transparent: false,
        sapling: true,
        orchard: true,
        ironwood: true,
    };

    const NONE: Self = Self {
        transparent: false,
        pq_transparent: false,
        sapling: false,
        orchard: false,
        ironwood: false,
    };

    pub(crate) const fn is_all(self) -> bool {
        !self.transparent && !self.pq_transparent && self.sapling && self.orchard && self.ironwood
    }

    pub(crate) const fn needs_transparent(self) -> bool {
        self.transparent || self.pq_transparent
    }

    /// Which transparent fields need to be overlaid from a full block. `pq_active` is `true` only
    /// at heights where NU8 (v7 transactions) is active.
    pub(crate) const fn transparent_overlay(self, pq_active: bool) -> TransparentOverlay {
        TransparentOverlay { legacy: self.transparent, pq: self.pq_transparent && pq_active }
    }

    pub(crate) fn from_range_request(
        pool_types: &[i32],
        nullifiers: bool,
        pq_compact_support: bool,
    ) -> Result<Self, Status> {
        if nullifiers {
            Self::from_nullifiers_request(pool_types)
        } else {
            Self::from_mempool_request(pool_types, pq_compact_support)
        }
    }

    /// Empty means every shielded pool, for compatibility with legacy clients.
    pub(crate) fn from_mempool_request(
        pool_types: &[i32],
        pq_compact_support: bool,
    ) -> Result<Self, Status> {
        if pool_types.is_empty() {
            return Ok(Self::ALL_SHIELDED);
        }

        let mut selection = Self::NONE;
        for &pool_type in pool_types {
            match proto::PoolType::try_from(pool_type) {
                Ok(proto::PoolType::Sapling) => selection.sapling = true,
                Ok(proto::PoolType::Orchard) => selection.orchard = true,
                Ok(proto::PoolType::Ironwood) => selection.ironwood = true,
                Ok(proto::PoolType::Transparent) => selection.transparent = true,
                Ok(proto::PoolType::PqTransparent) => selection.pq_transparent = true,
                Ok(proto::PoolType::Invalid) | Err(_) => {
                    return Err(Status::invalid_argument(format!("invalid pool type {pool_type}")));
                }
            }
        }
        if selection.pq_transparent && !pq_compact_support {
            return Err(Status::unimplemented(
                "PoolType.PQ_TRANSPARENT is not supported by this server (pqCompactSupport is false)",
            ));
        }
        Ok(selection)
    }

    /// Strips `TRANSPARENT` and `PQ_TRANSPARENT`, then defaults to every shielded pool if none
    /// remain, per `GetBlockRangeNullifiers` in `lightwallet-protocol` `v0.7.0-pq.1`.
    pub(crate) fn from_nullifiers_request(pool_types: &[i32]) -> Result<Self, Status> {
        let mut selection = Self::NONE;
        let mut any_shielded = false;
        for &pool_type in pool_types {
            match proto::PoolType::try_from(pool_type) {
                Ok(proto::PoolType::Sapling) => {
                    selection.sapling = true;
                    any_shielded = true;
                }
                Ok(proto::PoolType::Orchard) => {
                    selection.orchard = true;
                    any_shielded = true;
                }
                Ok(proto::PoolType::Ironwood) => {
                    selection.ironwood = true;
                    any_shielded = true;
                }
                Ok(proto::PoolType::Transparent | proto::PoolType::PqTransparent) => {}
                Ok(proto::PoolType::Invalid) | Err(_) => {
                    return Err(Status::invalid_argument(format!("invalid pool type {pool_type}")));
                }
            }
        }
        if !any_shielded {
            return Ok(Self::ALL_SHIELDED);
        }
        Ok(selection)
    }

    /// Projects an encoded compact block as [`project_block`] does, without a decode. It copies
    /// each field that it keeps as encoded, and skips each field that it drops. For a block that
    /// Prost encoded, the result has the same bytes as the encoding of the [`project_block`]
    /// result. It does not add transparent data.
    pub(crate) fn project_encoded_block(
        self,
        block: &EncodedCompactBlock,
        nullifiers: bool,
    ) -> Result<EncodedCompactBlock, Status> {
        let mut projected = Vec::new();
        let mut transaction = Vec::new();
        let mut action = Vec::new();
        self.project_raw_block_into(
            &block.to_bytes(),
            nullifiers,
            &mut projected,
            &mut transaction,
            &mut action,
        )?;
        Ok(EncodedCompactBlock::from_encoded(projected.into()))
    }

    /// Projects a raw protobuf `CompactBlock` payload into `out`, reusing `transaction` and
    /// `action` scratch buffers across blocks.
    pub(crate) fn project_raw_block_into(
        self,
        block: &[u8],
        nullifiers: bool,
        out: &mut Vec<u8>,
        transaction: &mut Vec<u8>,
        action: &mut Vec<u8>,
    ) -> Result<(), Status> {
        out.clear();
        self.project_block_fields_into(block, nullifiers, out, transaction, action)
            .map_err(|error| Status::from(IndexError::from(error)))
    }

    fn project_block_fields_into(
        self,
        block: &[u8],
        nullifiers: bool,
        projected: &mut Vec<u8>,
        transaction: &mut Vec<u8>,
        action: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        for field in WireFields::new(block) {
            let field = field?;
            match field.number {
                BLOCK_VTX => {
                    transaction.clear();
                    let shielded = self.project_transaction_fields(
                        field.value,
                        nullifiers,
                        transaction,
                        action,
                    )?;
                    // As in `project_block`, a nullifier projection keeps each transaction.
                    if shielded || nullifiers {
                        WireField::write_len(BLOCK_VTX, transaction, projected);
                    }
                }
                BLOCK_CHAIN_METADATA if nullifiers => {
                    WireField::write_len(BLOCK_CHAIN_METADATA, &[], projected);
                }
                _ => projected.extend_from_slice(field.bytes),
            }
        }
        Ok(())
    }

    /// Writes the projection of one encoded compact transaction at the end of `out`. Returns
    /// `true` if the projection keeps shielded data.
    fn project_transaction_fields(
        self,
        transaction: &[u8],
        nullifiers: bool,
        out: &mut Vec<u8>,
        action: &mut Vec<u8>,
    ) -> Result<bool, CodecError> {
        let mut shielded = false;
        for field in WireFields::new(transaction) {
            let field = field?;
            let keep = match field.number {
                TX_SPENDS => self.sapling,
                TX_OUTPUTS => self.sapling && !nullifiers,
                TX_ACTIONS => self.orchard,
                TX_IRONWOOD_ACTIONS => self.ironwood,
                _ => {
                    out.extend_from_slice(field.bytes);
                    continue;
                }
            };
            if !keep {
                continue;
            }
            shielded = true;
            if !nullifiers || field.number == TX_SPENDS {
                out.extend_from_slice(field.bytes);
                continue;
            }
            action.clear();
            for action_field in WireFields::new(field.value) {
                let action_field = action_field?;
                if action_field.number == ACTION_NULLIFIER {
                    action.extend_from_slice(action_field.bytes);
                }
            }
            WireField::write_len(field.number, action, out);
        }
        Ok(shielded)
    }
}

/// Project in place: discarded pools need no second record/object graph.
pub(crate) fn project_block(
    mut block: proto::CompactBlock,
    pools: PoolSelection,
    nullifiers: bool,
) -> proto::CompactBlock {
    for tx in &mut block.vtx {
        if !pools.sapling {
            tx.spends.clear();
        }
        if !pools.sapling || nullifiers {
            tx.outputs.clear();
        }
        if !pools.orchard {
            tx.actions.clear();
        }
        if !pools.ironwood {
            tx.ironwood_actions.clear();
        }
        if nullifiers {
            for action in tx.actions.iter_mut().chain(&mut tx.ironwood_actions) {
                action.cmx.clear();
                action.ephemeral_key.clear();
                action.ephemeral_key_shifted.clear();
                action.ciphertext.clear();
            }
        }
    }
    if nullifiers {
        block.chain_metadata = Some(proto::ChainMetadata::default());
    } else {
        block.vtx.retain(|tx| {
            !tx.spends.is_empty()
                || !tx.outputs.is_empty()
                || !tx.actions.is_empty()
                || !tx.ironwood_actions.is_empty()
        });
    }
    block
}

#[cfg(test)]
pub(crate) fn compact_mempool_txs(
    transactions: &[(Vec<u8>, transaction::Hash)],
    pools: PoolSelection,
    exclude_txid_suffixes: &[Vec<u8>],
) -> Result<Vec<proto::CompactTx>, Status> {
    compact_mempool_tx_bytes(transactions, pools, exclude_txid_suffixes)
}

pub(crate) fn compact_mempool_tx_slices(
    transactions: &[(&[u8], transaction::Hash)],
    pools: PoolSelection,
    exclude_txid_suffixes: &[Vec<u8>],
) -> Result<Vec<proto::CompactTx>, Status> {
    compact_mempool_tx_bytes(transactions, pools, exclude_txid_suffixes)
}

fn compact_mempool_tx_bytes<B: AsRef<[u8]>>(
    transactions: &[(B, transaction::Hash)],
    pools: PoolSelection,
    exclude_txid_suffixes: &[Vec<u8>],
) -> Result<Vec<proto::CompactTx>, Status> {
    let excluded =
        excluded_txids(transactions.iter().map(|(_, txid)| *txid), exclude_txid_suffixes);
    let mut compact = Vec::with_capacity(transactions.len().saturating_sub(excluded.len()));
    for (bytes, txid) in transactions {
        if excluded.contains(txid) {
            continue;
        }
        let bytes = bytes.as_ref();
        let parsed = parse_transaction(bytes, *txid, 0).map_err(|error| {
            Status::internal(format!("mempool transaction {txid} is unparsable: {error}"))
        })?;
        let mut compact_tx = convert_transaction(&parsed, pools);
        if pools.needs_transparent() {
            let transaction = transaction::Transaction::zcash_deserialize(bytes)
                .map_err(|error| Status::internal(error.to_string()))?;
            let (vin, vout) = if pools.transparent {
                legacy_transparent_io(&transaction)
            } else {
                (Vec::new(), Vec::new())
            };
            let (pq_vin, pq_vout) = if pools.pq_transparent {
                pq_transparent_io(&transaction)?
            } else {
                (Vec::new(), Vec::new())
            };
            if !vin.is_empty() || !vout.is_empty() || !pq_vin.is_empty() || !pq_vout.is_empty() {
                let compact_tx = compact_tx.get_or_insert_with(|| proto::CompactTx {
                    txid: txid.0.to_vec(),
                    fee: parsed.fee,
                    ..Default::default()
                });
                compact_tx.vin = vin;
                compact_tx.vout = vout;
                compact_tx.pq_vin = pq_vin;
                compact_tx.pq_vout = pq_vout;
            }
        }
        if let Some(transaction) = compact_tx {
            compact.push(transaction);
        }
    }
    Ok(compact)
}

pub(crate) fn excluded_txids(
    txids: impl Iterator<Item = transaction::Hash>,
    suffixes: &[Vec<u8>],
) -> HashSet<transaction::Hash> {
    let mut excluded = HashSet::new();
    if suffixes.is_empty() {
        return excluded;
    }
    // A suffix in protocol order is a prefix in display order. After the sort, the txids
    // that match a prefix are adjacent.
    let mut displayed: Vec<_> = txids.map(|txid| txid.bytes_in_display_order()).collect();
    displayed.sort_unstable();
    for suffix in suffixes.iter().filter(|suffix| suffix.len() <= 32) {
        let prefix: Vec<_> = suffix.iter().rev().copied().collect();
        let start = displayed.partition_point(|txid| txid.as_slice() < prefix.as_slice());
        if let Some(txid) = displayed.get(start).filter(|txid| txid.starts_with(&prefix))
            && !displayed.get(start + 1).is_some_and(|next| next.starts_with(&prefix))
        {
            excluded.insert(transaction::Hash::from_bytes_in_display_order(txid));
        }
    }
    excluded
}

fn convert_transaction(
    transaction: &CompactTransaction,
    pools: PoolSelection,
) -> Option<proto::CompactTx> {
    let spends = if pools.sapling {
        transaction
            .sapling_spends
            .iter()
            .map(|nullifier| proto::CompactSaplingSpend { nf: nullifier.to_vec() })
            .collect()
    } else {
        Vec::new()
    };
    let outputs = if pools.sapling {
        transaction
            .sapling_outputs
            .iter()
            .map(|output| proto::CompactSaplingOutput {
                cmu: output.cmu.to_vec(),
                ephemeral_key: output.ephemeral_key.to_vec(),
                ciphertext: output.ciphertext.to_vec(),
            })
            .collect()
    } else {
        Vec::new()
    };
    let actions =
        if pools.orchard { convert_actions(&transaction.orchard_actions) } else { Vec::new() };
    let ironwood_actions =
        if pools.ironwood { convert_actions(&transaction.ironwood_actions) } else { Vec::new() };

    (!spends.is_empty()
        || !outputs.is_empty()
        || !actions.is_empty()
        || !ironwood_actions.is_empty())
    .then(|| proto::CompactTx {
        index: transaction.index,
        txid: transaction.txid.0.to_vec(),
        fee: transaction.fee,
        spends,
        outputs,
        actions,
        ironwood_actions,
        ..Default::default()
    })
}

fn convert_actions(actions: &[CompactShieldedAction]) -> Vec<proto::CompactOrchardAction> {
    actions
        .iter()
        .map(|action| proto::CompactOrchardAction {
            nullifier: action.nullifier.to_vec(),
            cmx: action.commitment.to_vec(),
            ephemeral_key: action.ephemeral_key.to_vec(),
            ciphertext: action.ciphertext.to_vec(),
            ephemeral_key_shifted: action.ephemeral_key_shifted.map(Vec::from).unwrap_or_default(),
        })
        .collect()
}

#[cfg(test)]
mod tests;
