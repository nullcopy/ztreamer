//! The embedded Zakura node as a [`StateBackend`]: [`InProcessBackend`].

use std::{collections::HashSet, ops::RangeInclusive};

use sapling_crypto::Node as SaplingNode;
use tower::ServiceExt as _;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block, ironwood, orchard,
    parameters::Network,
    subtree::NoteCommitmentSubtreeIndex,
    transaction::{self, Transaction, UnminedTx, zip317},
};
use zakura_state::{OutputLocation, ReadRequest, ReadResponse, ReadStateService};
use ztreamer_backend::{
    AddressUtxo, BackendError, BlockHandle, MinedTransaction, StandardFee, StateBackend,
    Submission, Subtrees, TransparentAddress, TreeState,
};

use crate::{NodeClient, pq, submission::submission};

/// The lowest standard fee that Zakura's `getstandardfee` gives, in zatoshis per logical action.
const MIN_STANDARD_FEE: u64 = 1_000;

/// The attempts [`InProcessBackend::read_pair_at_one_tip`] makes before it gives up.
const ONE_TIP_ATTEMPTS: usize = 4;

/// The embedded Zakura node, reached in-process.
///
/// Built from a `ReadStateService` alone it serves chain reads and fails mempool requests;
/// built from a [`NodeClient`] it serves everything.
#[derive(Clone)]
pub struct InProcessBackend {
    read: ReadStateService,
    node: Option<NodeClient>,
    /// Whether Zakura keeps the transparent indexes that PQ lookups read. Pruned checkpoint
    /// sync skips them, and a database never changes that choice while it is open.
    pq_transparent: bool,
}

impl std::fmt::Debug for InProcessBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessBackend")
            .field("node", &self.node.is_some())
            .finish_non_exhaustive()
    }
}

impl InProcessBackend {
    /// Chain reads only. Mempool requests fail with [`BackendError::Unavailable`].
    pub fn new(read: ReadStateService) -> Self {
        let pq_transparent = read.db().check_transparent_indexes_available().is_ok();
        Self { read, node: None, pq_transparent }
    }

    /// Chain reads and mempool access through the node's handles.
    pub fn with_node(node: NodeClient) -> Self {
        let backend = Self::new(node.read_state());
        Self { node: Some(node), ..backend }
    }

    fn node(&self) -> Result<&NodeClient, BackendError> {
        self.node.as_ref().ok_or_else(|| {
            BackendError::Unavailable("embedded Zakura node handle is unavailable".into())
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<ReadResponse, BackendError> {
        self.read
            .clone()
            .oneshot(request)
            .await
            .map_err(|error| BackendError::Unavailable(format!("Zakura read failed: {error}")))
    }

    async fn tip(&self) -> Result<Option<(block::Height, block::Hash)>, BackendError> {
        match self.read(ReadRequest::Tip).await? {
            ReadResponse::Tip(tip) => Ok(tip),
            _ => Err(unexpected("tip")),
        }
    }

    /// Reads two requests at one best chain tip, retrying if the tip moves between them so a
    /// block moving a coin between legacy and PQ outputs cannot be double-counted or missed.
    async fn read_pair_at_one_tip(
        &self,
        first: ReadRequest,
        second: ReadRequest,
    ) -> Result<(ReadResponse, ReadResponse), BackendError> {
        for _ in 0..ONE_TIP_ATTEMPTS {
            let tip_before = self.tip().await?;
            let (first_response, second_response) =
                tokio::try_join!(self.read(first.clone()), self.read(second.clone()))?;
            if self.tip().await? == tip_before {
                return Ok((first_response, second_response));
            }
        }
        Err(BackendError::Unavailable(
            "the best chain changed during every attempt to read it, try again".into(),
        ))
    }
}

fn unexpected(what: &str) -> BackendError {
    BackendError::Unexpected(format!("unexpected {what} response"))
}

fn parse_legacy_balance(response: ReadResponse) -> Result<Amount<NonNegative>, BackendError> {
    match response {
        ReadResponse::AddressBalance { balance, .. } => Ok(balance),
        _ => Err(unexpected("address balance")),
    }
}

fn parse_pq_balance(response: ReadResponse) -> Result<Amount<NonNegative>, BackendError> {
    match response {
        ReadResponse::PqKeyBalance { balance, .. } => Ok(balance),
        _ => Err(unexpected("PQ key balance")),
    }
}

fn parse_legacy_utxos(
    response: ReadResponse,
) -> Result<Vec<(OutputLocation, AddressUtxo)>, BackendError> {
    match response {
        ReadResponse::AddressUtxos(utxos) => Ok(pq::legacy_utxos_located(utxos)),
        _ => Err(unexpected("address UTXO")),
    }
}

fn parse_pq_utxos(
    network: &Network,
    response: ReadResponse,
) -> Result<Vec<(OutputLocation, AddressUtxo)>, BackendError> {
    match response {
        ReadResponse::PqKeyUtxos(utxos) => Ok(pq::pq_utxos_located(network, utxos)),
        _ => Err(unexpected("PQ key UTXO")),
    }
}

/// Zakura's mempool futures are not `Send`, so they run on a blocking thread with their own
/// `block_on`. Returns the output of `call`, or `Unavailable` if the blocking task fails.
async fn block_on_node<T, F>(call: F) -> Result<T, BackendError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let span = tracing::Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(call))
        .await
        .map_err(|error| BackendError::Unavailable(format!("Zakura task failed: {error}")))
}

#[tonic::async_trait]
impl StateBackend for InProcessBackend {
    fn network(&self) -> Network {
        self.read.db().network()
    }

    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
        Ok(self.tip().await?.map(|(height, _)| height))
    }

    async fn block(&self, hash: block::Hash) -> Result<Option<BlockHandle>, BackendError> {
        match self.read(ReadRequest::Block(hash.into())).await? {
            ReadResponse::Block(block) => Ok(block),
            _ => Err(unexpected("block")),
        }
    }

    async fn block_at_height(
        &self,
        height: block::Height,
    ) -> Result<Option<BlockHandle>, BackendError> {
        let block = match self.read(ReadRequest::Block(height.into())).await? {
            ReadResponse::Block(block) => block,
            _ => return Err(unexpected("block")),
        };
        match block {
            Some(block) if block.coinbase_height() != Some(height) => {
                Err(BackendError::Unexpected(format!(
                    "Zakura state sent block {} for height {}",
                    block.hash(),
                    height.0
                )))
            }
            block => Ok(block),
        }
    }

    async fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<MinedTransaction>, BackendError> {
        match self.read(ReadRequest::Transaction(hash)).await? {
            ReadResponse::Transaction(Some(mined)) => {
                Ok(Some(MinedTransaction { transaction: mined.tx, height: mined.height }))
            }
            ReadResponse::Transaction(None) => Ok(None),
            _ => Err(unexpected("transaction")),
        }
    }

    async fn tree_state(&self, hash: block::Hash) -> Result<TreeState, BackendError> {
        let (sapling, orchard, ironwood) = tokio::try_join!(
            self.read(ReadRequest::SaplingTree(hash.into())),
            self.read(ReadRequest::OrchardTree(hash.into())),
            self.read(ReadRequest::IronwoodTree(hash.into())),
        )?;
        let ReadResponse::SaplingTree(sapling) = sapling else {
            return Err(unexpected("Sapling tree"));
        };
        let ReadResponse::OrchardTree(orchard) = orchard else {
            return Err(unexpected("Orchard tree"));
        };
        let ReadResponse::IronwoodTree(ironwood) = ironwood else {
            return Err(unexpected("Ironwood tree"));
        };
        Ok(TreeState { sapling, orchard, ironwood })
    }

    async fn sapling_subtrees(
        &self,
        start_index: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<SaplingNode>, BackendError> {
        match self.read(ReadRequest::SaplingSubtrees { start_index, limit }).await? {
            ReadResponse::SaplingSubtrees(subtrees) => Ok(subtrees),
            _ => Err(unexpected("Sapling subtree")),
        }
    }

    async fn orchard_subtrees(
        &self,
        start_index: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<orchard::tree::Node>, BackendError> {
        match self.read(ReadRequest::OrchardSubtrees { start_index, limit }).await? {
            ReadResponse::OrchardSubtrees(subtrees) => Ok(subtrees),
            _ => Err(unexpected("Orchard subtree")),
        }
    }

    async fn ironwood_subtrees(
        &self,
        start_index: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<ironwood::tree::Node>, BackendError> {
        match self.read(ReadRequest::IronwoodSubtrees { start_index, limit }).await? {
            ReadResponse::IronwoodSubtrees(subtrees) => Ok(subtrees),
            _ => Err(unexpected("Ironwood subtree")),
        }
    }

    /// Returns `true` when post-quantum transparent queries are enabled on this embedded node:
    /// when Zakura keeps its transparent indexes, as checked once when the backend is made.
    fn supports_pq_transparent(&self) -> bool {
        self.pq_transparent
    }

    async fn pq_history_tip(&self) -> Result<(block::Height, block::Hash), BackendError> {
        self.tip().await?.ok_or_else(|| BackendError::Unavailable("Zakura chain is empty".into()))
    }

    async fn pq_indexed_hash(&self, height: block::Height) -> Result<block::Hash, BackendError> {
        if !self.pq_transparent {
            return Err(pq::pq_unimplemented());
        }
        // Zakura writes the PQ index with each finalized block and includes the best
        // non-finalized chain's PQ changes in TransactionIdsByPqKeys.
        match self.read(ReadRequest::BestChainBlockHash(height)).await? {
            ReadResponse::BlockHash(Some(hash)) => Ok(hash),
            ReadResponse::BlockHash(None) => Err(BackendError::Unavailable(format!(
                "PQ history unavailable at height {}",
                height.0
            ))),
            _ => Err(unexpected("block hash")),
        }
    }

    async fn address_transaction_ids(
        &self,
        address: TransparentAddress,
        heights: RangeInclusive<block::Height>,
    ) -> Result<Vec<transaction::Hash>, BackendError> {
        match address {
            TransparentAddress::Legacy(address) => {
                let request = ReadRequest::TransactionIdsByAddresses {
                    addresses: HashSet::from([address]),
                    height_range: heights,
                };
                match self.read(request).await? {
                    ReadResponse::AddressesTransactionIds(ids) => Ok(ids.into_values().collect()),
                    _ => Err(unexpected("address transaction")),
                }
            }
            TransparentAddress::Pq { lock, .. } => {
                self.check_transparent_address(&address)?;
                let lock = pq::to_zakura_lock(lock)?;
                if *heights.end() > self.pq_history_tip().await?.0 {
                    return Err(BackendError::Unavailable("PQ history exceeds Zakura tip".into()));
                }
                let request = ReadRequest::TransactionIdsByPqKeys {
                    keys: HashSet::from([lock]),
                    height_range: heights,
                };
                match self.read(request).await? {
                    ReadResponse::PqKeysTransactionIds(ids) => Ok(ids.into_values().collect()),
                    _ => Err(unexpected("PQ key transaction")),
                }
            }
        }
    }

    async fn address_balance(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError> {
        let (legacy, pq_keys) = pq::partition_addresses(addresses, self.supports_pq_transparent())?;
        match (legacy.is_empty(), pq_keys.is_empty()) {
            (_, true) => {
                parse_legacy_balance(self.read(ReadRequest::AddressBalance(legacy)).await?)
            }
            (true, false) => parse_pq_balance(self.read(ReadRequest::PqKeyBalance(pq_keys)).await?),
            (false, false) => {
                let (legacy, pq_total) = self
                    .read_pair_at_one_tip(
                        ReadRequest::AddressBalance(legacy),
                        ReadRequest::PqKeyBalance(pq_keys),
                    )
                    .await?;
                let legacy = parse_legacy_balance(legacy)?;
                let pq_total = parse_pq_balance(pq_total)?;
                (legacy + pq_total).map_err(|error| {
                    BackendError::Unexpected(format!(
                        "combined transparent balance overflowed: {error}"
                    ))
                })
            }
        }
    }

    async fn address_utxos(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Vec<AddressUtxo>, BackendError> {
        let (legacy, pq_keys) = pq::partition_addresses(addresses, self.supports_pq_transparent())?;
        match (legacy.is_empty(), pq_keys.is_empty()) {
            (_, true) => {
                Ok(parse_legacy_utxos(self.read(ReadRequest::UtxosByAddresses(legacy)).await?)?
                    .into_iter()
                    .map(|(_, utxo)| utxo)
                    .collect())
            }
            (true, false) => Ok(parse_pq_utxos(
                &self.network(),
                self.read(ReadRequest::UtxosByPqKeys(pq_keys)).await?,
            )?
            .into_iter()
            .map(|(_, utxo)| utxo)
            .collect()),
            (false, false) => {
                let (legacy, pq_utxos) = self
                    .read_pair_at_one_tip(
                        ReadRequest::UtxosByAddresses(legacy),
                        ReadRequest::UtxosByPqKeys(pq_keys),
                    )
                    .await?;
                let legacy = parse_legacy_utxos(legacy)?;
                let pq_utxos = parse_pq_utxos(&self.network(), pq_utxos)?;
                Ok(pq::merge_utxos(legacy, pq_utxos))
            }
        }
    }

    async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError> {
        let node = self.node()?.clone();
        let runtime = tokio::runtime::Handle::current();
        block_on_node(move || runtime.block_on(node.mempool_transactions())).await?.map_err(
            |error| BackendError::Unavailable(format!("Zakura mempool query failed: {error}")),
        )
    }

    async fn submit_transaction(
        &self,
        transaction: Transaction,
    ) -> Result<Submission, BackendError> {
        let node = self.node()?.clone();
        let runtime = tokio::runtime::Handle::current();
        submission(
            block_on_node(move || runtime.block_on(node.submit_transaction(transaction))).await?,
        )
    }

    /// The answer of Zakura's `getstandardfee`: the static ZIP 317 marginal fee, at least
    /// `MIN_STANDARD_FEE`, with estimator version 0.
    async fn standard_fee(&self) -> Result<StandardFee, BackendError> {
        Ok(StandardFee {
            zatoshis_per_action: zip317::MARGINAL_FEE.max(MIN_STANDARD_FEE),
            estimator_version: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn read_only_backend_has_no_mempool() {
        let zakura_state::InitializedState { read_state: read, .. } = zakura_state::init(
            zakura_state::Config::ephemeral(),
            &Network::Mainnet,
            block::Height::MAX,
            0,
        )
        .await
        .expect("ephemeral state initializes");
        let backend = InProcessBackend::new(read);
        assert_eq!(backend.network(), Network::Mainnet);
        assert_eq!(backend.tip_height().await.unwrap(), None);
        let error = backend.mempool_transactions().await.unwrap_err();
        assert_eq!(
            error,
            BackendError::Unavailable("embedded Zakura node handle is unavailable".into())
        );
    }
}
