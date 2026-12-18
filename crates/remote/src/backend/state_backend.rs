//! The [`StateBackend`] implementation of [`RemoteBackend`].

use std::{collections::HashSet, ops::RangeInclusive, sync::Arc};

use crate::RpcError;
use futures_util::{StreamExt as _, TryStreamExt as _, future, stream};
use sapling_crypto::Node as SaplingNode;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block, ironwood, orchard,
    parameters::Network,
    serialization::ZcashSerialize as _,
    subtree::NoteCommitmentSubtreeIndex,
    transaction::{self, Transaction, UnminedTx},
    transparent,
};
use zakura_rpc::{
    client::{
        GetAddressBalanceRequest, GetAddressTxIdsRequest, GetAddressUtxosResponse,
        GetRawMempoolResponse,
    },
    methods::GetAddressUtxosRequest,
};
use zakura_state::HashOrHeight;
use ztreamer_backend::{
    AddressUtxo, BackendError, BlockHandle, MinedTransaction, RawMinedTransaction, Rejection,
    StandardFee, StateBackend, Submission, Subtrees, TransparentAddress, TreeState,
};

use super::{
    RemoteBackend,
    error::NodeCallError,
    pq_addresses,
    rpc_tree::RpcTree,
    shielded_pool::{IronwoodPool, OrchardPool, SaplingPool},
};

/// The maximum number of `getrawtransaction` calls at the same time for one mempool read.
const MEMPOOL_FETCHES: usize = 16;

#[tonic::async_trait]
impl StateBackend for RemoteBackend {
    fn network(&self) -> Network {
        self.network.clone()
    }

    fn supports_pq_transparent(&self) -> bool {
        self.pq_address_index
    }

    async fn pq_history_tip(&self) -> Result<(block::Height, block::Hash), BackendError> {
        let info = self.node.get_blockchain_info().await.map_err(NodeCallError)?;
        // Zakura can substitute genesis if its TipPoolValues read fails.
        if info.blocks().0 == 0 && self.node.get_block_count().await.map_err(NodeCallError)?.0 != 0
        {
            return Err(BackendError::Unavailable("cannot establish Zakura tip".into()));
        }
        Ok((info.blocks(), info.best_block_hash()))
    }

    async fn pq_indexed_hash(&self, height: block::Height) -> Result<block::Hash, BackendError> {
        if !self.pq_address_index {
            return Err(BackendError::Unimplemented("remote PQ index unavailable".into()));
        }
        // getblockhash checks both the height used to bound getaddresstxids and the
        // best chain in the same Zakura state that serves its synchronous PQ index.
        Ok(self.node.get_block_hash(height).await.map_err(NodeCallError)?.hash())
    }

    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
        Ok(Some(self.node.get_block_count().await.map_err(NodeCallError)?))
    }

    async fn block(&self, hash: block::Hash) -> Result<Option<BlockHandle>, BackendError> {
        let Some(block) = self.fetch_block(HashOrHeight::Hash(hash)).await? else {
            return Ok(None);
        };
        if block.hash() != hash {
            return Err(BackendError::Unexpected(format!(
                "remote zakura sent block {} for {hash}",
                block.hash()
            )));
        }
        Ok(Some(Arc::new(block).into()))
    }

    async fn block_at_height(
        &self,
        height: block::Height,
    ) -> Result<Option<BlockHandle>, BackendError> {
        let Some(block) = self.fetch_block(HashOrHeight::Height(height)).await? else {
            return Ok(None);
        };
        if block.coinbase_height() != Some(height) {
            return Err(BackendError::Unexpected(format!(
                "remote zakura sent block {} for height {}",
                block.hash(),
                height.0
            )));
        }
        Ok(Some(Arc::new(block).into()))
    }

    async fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<MinedTransaction>, BackendError> {
        let Some(fetched) = self.fetch_transaction(hash).await? else {
            return Ok(None);
        };
        let Some(height) = fetched.height() else {
            return Ok(None);
        };
        let transaction = Arc::new(fetched.decode().await?);
        Ok(Some(MinedTransaction { transaction: transaction.into(), height }))
    }

    async fn raw_transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<RawMinedTransaction>, BackendError> {
        let Some(fetched) = self.fetch_transaction(hash).await? else {
            return Ok(None);
        };
        let Some(height) = fetched.height() else {
            return Ok(None);
        };
        let block_hash = fetched.block_hash();
        let data = fetched.verify_raw().await?;
        Ok(Some(RawMinedTransaction { data, height, block_hash }))
    }

    async fn tree_state(&self, hash: block::Hash) -> Result<TreeState, BackendError> {
        let cached = self.lock_tree_states().get(&hash).cloned();
        if let Some(trees) = cached {
            return Ok(trees);
        }
        let response =
            self.node.z_get_treestate(HashOrHeight::Hash(hash)).await.map_err(NodeCallError)?;
        if response.hash() != hash {
            return Err(BackendError::Unexpected(format!(
                "remote zakura sent the tree state of {} for {hash}",
                response.hash()
            )));
        }
        let span = tracing::Span::current();
        let trees = tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                Ok::<_, BackendError>(TreeState {
                    sapling: RpcTree::from_treestate("Sapling", response.sapling())?,
                    orchard: RpcTree::from_treestate("Orchard", response.orchard())?,
                    ironwood: RpcTree::from_treestate("Ironwood", response.ironwood())?,
                })
            })
        })
        .await
        .map_err(|error| BackendError::Unavailable(format!("decode task failed: {error}")))??;
        self.lock_tree_states().put(hash, trees.clone());
        Ok(trees)
    }

    async fn sapling_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<SaplingNode>, BackendError> {
        self.subtrees::<SaplingPool>(start, limit).await
    }

    async fn orchard_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<orchard::tree::Node>, BackendError> {
        self.subtrees::<OrchardPool>(start, limit).await
    }

    async fn ironwood_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<ironwood::tree::Node>, BackendError> {
        self.subtrees::<IronwoodPool>(start, limit).await
    }

    async fn address_transaction_ids(
        &self,
        address: TransparentAddress,
        heights: RangeInclusive<block::Height>,
    ) -> Result<Vec<transaction::Hash>, BackendError> {
        require_address_index(self.pq_address_index, std::iter::once(&address))?;
        // The node reads an end of 0 as the tip. The genesis block is not in the address index,
        // so a range that ends at it has no transactions.
        if heights.end().0 == 0 {
            return Ok(Vec::new());
        }
        // Zakura clamps both endpoints to getblockcount. Never accept a shortened PQ range.
        if address.is_pq() || heights.start().0 > 0 {
            let tip = self.node.get_block_count().await.map_err(NodeCallError)?;
            if address.is_pq() && *heights.end() > tip {
                return Err(BackendError::Unavailable("PQ history exceeds Zakura tip".into()));
            }
            if *heights.start() > tip {
                return Ok(Vec::new());
            }
        }
        let request = GetAddressTxIdsRequest::new(
            vec![address.to_string()],
            Some(heights.start().0),
            Some(heights.end().0),
        );
        self.node
            .get_address_tx_ids(&request)
            .await
            .map_err(NodeCallError)?
            .iter()
            .map(|id| {
                id.parse().map_err(|_| {
                    BackendError::Unexpected(format!("remote zakura sent a bad txid {id:?}"))
                })
            })
            .collect()
    }

    async fn address_balance(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError> {
        require_address_index(self.pq_address_index, &addresses)?;
        let request =
            GetAddressBalanceRequest::new(addresses.iter().map(ToString::to_string).collect());
        Ok(Amount::try_from(
            self.node.get_address_balance(&request).await.map_err(NodeCallError)?.balance(),
        )?)
    }

    async fn address_utxos(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Vec<AddressUtxo>, BackendError> {
        require_address_index(self.pq_address_index, &addresses)?;
        let request =
            GetAddressUtxosRequest::new(addresses.iter().map(ToString::to_string).collect(), false);
        let utxos = match self.node.get_address_utxos(&request).await.map_err(NodeCallError)? {
            GetAddressUtxosResponse::Utxos(utxos) => utxos,
            GetAddressUtxosResponse::UtxosAndChainInfo(object) => object.utxos().clone(),
        };
        utxos
            .iter()
            .map(|utxo| pq_addresses::indexed_coin(utxo, &self.network, &addresses))
            .collect()
    }

    async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError> {
        let ids = match self.node.get_raw_mempool().await.map_err(NodeCallError)? {
            GetRawMempoolResponse::TxIds(ids) => ids,
            GetRawMempoolResponse::Verbose(objects) => objects.into_keys().collect(),
        };
        let ids: Vec<transaction::Hash> = ids
            .iter()
            .map(|id| {
                id.parse().map_err(|_| {
                    BackendError::Unexpected(format!("remote zakura sent a bad mempool id {id:?}"))
                })
            })
            .collect::<Result<_, _>>()?;
        // The cache keeps only the transactions that the node still has in its mempool.
        let listed: HashSet<transaction::Hash> = ids.iter().copied().collect();
        self.lock_mempool().retain(|id, _| listed.contains(id));
        stream::iter(ids)
            .map(|id| async move {
                let fetched = self.mempool_transaction(id).await;
                (id, fetched)
            })
            .buffer_unordered(MEMPOOL_FETCHES)
            // A failed call for one transaction does not fail the read. That transaction is not
            // in the cache, so the next read requests it again.
            .filter_map(|(id, fetched)| {
                future::ready(match fetched {
                    Err(BackendError::Unavailable(error)) => {
                        tracing::debug!(txid = %id, %error, "skipped a mempool transaction");
                        None
                    }
                    fetched => fetched.transpose(),
                })
            })
            .try_collect()
            .await
    }

    async fn submit_transaction(
        &self,
        transaction: Transaction,
    ) -> Result<Submission, BackendError> {
        let bytes = transaction.zcash_serialize_to_vec().map_err(|error| {
            BackendError::Unexpected(format!("transaction does not serialize: {error}"))
        })?;
        match self.node.send_raw_transaction(&bytes).await {
            Ok(sent) => Ok(Submission::Accepted(sent.hash())),
            // Warm-up and a method that the listener does not serve are node errors, not
            // transaction errors.
            Err(error) if error.is_retryable() || error.is_method_not_found() => {
                Err(NodeCallError(error).into())
            }
            // The node answered with an error: it refused the transaction. The wallet gets the
            // code and the message of the node, as `lightwalletd` passes them on.
            Err(RpcError::Rpc { code, message, .. }) => i32::try_from(code.0)
                .map(|code| Submission::Rejected(Rejection::new(code, message)))
                .map_err(|_| {
                    BackendError::Unexpected(format!(
                        "remote zakura sent an error code out of range: {code}"
                    ))
                }),
            Err(error) => Err(NodeCallError(error).into()),
        }
    }

    async fn standard_fee(&self) -> Result<StandardFee, BackendError> {
        // A node with no fee estimate does not serve the method. lightwalletd then answers
        // `UNIMPLEMENTED` too.
        self.node.get_standard_fee().await.map_err(|error| {
            if error.is_method_not_found() {
                BackendError::Unimplemented(format!("remote zakura: {error}"))
            } else {
                NodeCallError(error).into()
            }
        })
    }
}

fn require_address_index<'a>(
    available: bool,
    addresses: impl IntoIterator<Item = &'a TransparentAddress>,
) -> Result<(), BackendError> {
    for address in addresses {
        let Some(lock) = address.pq_lock() else {
            continue;
        };
        if !available {
            return Err(BackendError::Unimplemented(
                "remote Zakura does not index post-quantum transparent addresses".into(),
            ));
        }
        if transparent::PqParameters::from_header(lock.format, lock.scheme).is_none() {
            return Err(BackendError::Unimplemented(format!(
                "unsupported post-quantum transparent parameter set ({}, {})",
                lock.format, lock.scheme
            )));
        }
    }
    Ok(())
}
