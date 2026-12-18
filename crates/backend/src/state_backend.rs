//! [`StateBackend`]: the chain-state reads that ztreamer needs from a node, and the values that
//! they return.

use std::{
    collections::{BTreeMap, HashSet},
    ops::RangeInclusive,
    sync::Arc,
};

use sapling_crypto::Node as SaplingNode;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block, ironwood, orchard,
    parameters::Network,
    sapling,
    serialization::ZcashSerialize as _,
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
    transaction::{self, Transaction, UnminedTx},
};
pub use zakura_node_services::block_memory::{BlockHandle, TransactionHandle};
use ztreamer_snapshot::{manifest_entry::Frontiers, pool::PoolRoots};

use crate::{AddressUtxo, BackendError, Submission, TransparentAddress};

/// Chain state and node access for the service, behind one interface.
///
/// Every method is a point-in-time read; none of them hold a lock across the call. Methods that
/// need the mempool fail with [`BackendError::Unavailable`] on a backend that has no mempool
/// access.
#[tonic::async_trait]
pub trait StateBackend: Send + Sync + 'static {
    /// The network the node runs on.
    fn network(&self) -> Network;

    /// The node's best chain tip height, or `None` on an empty chain.
    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError>;

    /// A full block from the best chain by hash. `None` when the block is not in the best chain.
    /// The handle retains the embedded node's memory reservation until its last clone drops.
    async fn block(&self, hash: block::Hash) -> Result<Option<BlockHandle>, BackendError>;

    /// A full block from the best chain by height. `None` when the best chain has no block at
    /// `height`, for example above the tip. The handle retains the embedded node's memory
    /// reservation until its last clone drops.
    ///
    /// An implementation checks that the block it returns is at `height`, and fails with
    /// [`BackendError::Unexpected`] if the node sent a block at another height.
    async fn block_at_height(
        &self,
        height: block::Height,
    ) -> Result<Option<BlockHandle>, BackendError>;

    /// A mined transaction by id. `None` when it is not in the best chain.
    async fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<MinedTransaction>, BackendError>;

    /// A consensus-serialized mined transaction by id. `None` when it is not in the best chain.
    ///
    /// Backends that receive serialized bytes from a node can override this to verify the id
    /// without re-serializing the decoded transaction, and to attach the containing block hash.
    async fn raw_transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<RawMinedTransaction>, BackendError> {
        self.transaction(hash)
            .await?
            .map(|mined| {
                let data = mined.transaction.zcash_serialize_to_vec().map_err(|error| {
                    BackendError::Unexpected(format!("transaction does not serialize: {error}"))
                })?;
                Ok(RawMinedTransaction { data, height: mined.height, block_hash: None })
            })
            .transpose()
    }

    /// The commitment trees at the block with this hash.
    async fn tree_state(&self, hash: block::Hash) -> Result<TreeState, BackendError>;

    /// Completed Sapling subtrees from `start` on, at most `limit` of them.
    async fn sapling_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<SaplingNode>, BackendError>;

    /// Completed Orchard subtrees from `start` on, at most `limit` of them.
    async fn orchard_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<orchard::tree::Node>, BackendError>;

    /// Completed Ironwood subtrees from `start` on, at most `limit` of them.
    async fn ironwood_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<ironwood::tree::Node>, BackendError>;

    /// Whether the backing node indexes post-quantum transparent outputs and answers
    /// transparent address queries for PQ addresses.
    ///
    /// # Implementation guide
    ///
    /// Returning `true` obligates the backend to:
    /// - index at least format 0, scheme 1 (Bonsai) for [`Self::address_transaction_ids`],
    ///   [`Self::address_balance`], and [`Self::address_utxos`];
    /// - implement [`Self::pq_history_tip`] and [`Self::pq_indexed_hash`];
    /// - return PQ UTXOs with [`crate::AddressUtxoOutput::Pq`] and outpoint indices in the
    ///   shared transparent space (`0..n` legacy, `n + j` PQ).
    fn supports_pq_transparent(&self) -> bool {
        false
    }

    /// Checks scheme support even when the history range is empty. Override for indexes
    /// supporting schemes beyond Bonsai.
    fn check_transparent_address(&self, address: &TransparentAddress) -> Result<(), BackendError> {
        if let Some(lock) = address.pq_lock()
            && (!self.supports_pq_transparent() || (lock.format, lock.scheme) != (0, 1))
        {
            return Err(BackendError::Unimplemented("PQ address is not indexed".into()));
        }
        Ok(())
    }

    /// Best chain tip (height and hash from one read), never a lagging index tip.
    /// Used to select a default end and detect changes across individual history reads.
    async fn pq_history_tip(&self) -> Result<(block::Height, block::Hash), BackendError> {
        Err(BackendError::Unavailable("cannot establish PQ history tip".into()))
    }

    /// Best-chain hash at `height` if the PQ index covers the chain through that block.
    ///
    /// A synchronous index committed with the chain can use its best-chain hash directly.
    /// A separate index must also check continuity and agreement with that chain. Fail on
    /// gaps, lag, or unknown coverage, including when there are no matching transactions.
    async fn pq_indexed_hash(&self, _height: block::Height) -> Result<block::Hash, BackendError> {
        Err(BackendError::Unavailable("cannot establish PQ index coverage".into()))
    }

    /// Ids of the transactions that touch `address` within the height range, in chain order.
    /// For PQ, return all receipts and spends (including spends of pre-range outputs) from
    /// one best-chain read. Fail if the index cannot cover the exact inclusive range.
    async fn address_transaction_ids(
        &self,
        address: TransparentAddress,
        heights: RangeInclusive<block::Height>,
    ) -> Result<Vec<transaction::Hash>, BackendError>;

    /// The summed balance of the addresses.
    async fn address_balance(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError>;

    /// Every unspent output of the addresses, in chain order.
    async fn address_utxos(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Vec<AddressUtxo>, BackendError>;

    /// Every transaction in the node's mempool.
    async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError>;

    /// Verifies and queues a transaction in the node's mempool.
    ///
    /// A node that refuses the transaction gives [`Submission::Rejected`] with the code and the
    /// message that its `sendrawtransaction` RPC answers. A backend that cannot reach the node,
    /// or a node that cannot take transactions now, gives a [`BackendError`].
    async fn submit_transaction(
        &self,
        transaction: Transaction,
    ) -> Result<Submission, BackendError>;

    /// The fee per logical action that the node recommends for a transaction to be mined in the
    /// next block. Fails with [`BackendError::Unimplemented`] on a node that has no fee
    /// estimate.
    async fn standard_fee(&self) -> Result<StandardFee, BackendError>;
}

/// Completed note commitment subtrees of one pool, by subtree index.
pub type Subtrees<Node> = BTreeMap<NoteCommitmentSubtreeIndex, NoteCommitmentSubtreeData<Node>>;

/// A transaction in the best chain and the height it was mined at.
#[derive(Clone, Debug)]
pub struct MinedTransaction {
    /// The transaction, retaining the embedded node's memory reservation while held.
    pub transaction: TransactionHandle,
    /// The height of the block that holds it.
    pub height: block::Height,
}

/// A serialized transaction in the best chain, its mined height, and optionally its block hash.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawMinedTransaction {
    /// The consensus-serialized transaction bytes.
    pub data: Vec<u8>,
    /// The height of the block that holds it.
    pub height: block::Height,
    /// The hash of the block that holds it, when the backend knows it without an extra read.
    pub block_hash: Option<block::Hash>,
}

/// The three note commitment trees at one block. A tree is `None` when the pool was not active
/// at that block.
#[derive(Clone, Debug, Default)]
pub struct TreeState {
    /// Sapling tree.
    pub sapling: Option<Arc<sapling::tree::NoteCommitmentTree>>,
    /// Orchard tree.
    pub orchard: Option<Arc<orchard::tree::NoteCommitmentTree>>,
    /// Ironwood tree.
    pub ironwood: Option<Arc<ironwood::tree::NoteCommitmentTree>>,
}

/// Each frontier in the `zcashd` RPC encoding, or empty when the pool is not active.
impl From<&TreeState> for Frontiers {
    fn from(trees: &TreeState) -> Self {
        Self {
            sapling: trees.sapling.as_ref().map(|tree| tree.to_rpc_bytes()).unwrap_or_default(),
            orchard: trees.orchard.as_ref().map(|tree| tree.to_rpc_bytes()).unwrap_or_default(),
            ironwood: trees.ironwood.as_ref().map(|tree| tree.to_rpc_bytes()).unwrap_or_default(),
        }
    }
}

/// Each tree root, or `None` when the pool is not active.
impl From<&TreeState> for PoolRoots {
    fn from(trees: &TreeState) -> Self {
        Self {
            sapling: trees.sapling.as_ref().map(|tree| tree.root()),
            orchard: trees.orchard.as_ref().map(|tree| tree.root()),
            ironwood: trees.ironwood.as_ref().map(|tree| tree.root()),
        }
    }
}

/// The fee that a node recommends, as its `getstandardfee` RPC gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StandardFee {
    /// The ZIP 317 marginal fee in zatoshis per logical action.
    pub zatoshis_per_action: u64,
    /// The version of the fee estimator of the node. Version 0 is the static ZIP 317 marginal
    /// fee.
    pub estimator_version: u32,
}
