//! Transport-independent requests over the serving snapshot of the head follower.

use std::{num::NonZeroUsize, sync::Arc};

use tokio::sync::watch;
use tonic::Status;
use tracing::Span;
use zakura_chain::{
    block,
    parameters::{ConsensusBranchId, NetworkUpgrade},
    transaction,
};

use ztreamer_backend::StateBackend;

use ztreamer_chain::codec::{RecordHeader, StoredBlock};
use ztreamer_index::index::Index;
use ztreamer_protocol::{RpcStream, proto};
use ztreamer_sync::head::ServingSnapshot;

mod address;
mod blocks;
mod cache;
mod mempool;
mod tree;
pub(crate) mod work_limit;

pub use cache::{CacheConfig, DEFAULT_TREE_STATE_CACHE_ENTRIES, DEFAULT_TX_CACHE_BYTES};
pub use work_limit::{
    DEFAULT_MAX_CONCURRENT_ADDRESS, DEFAULT_MAX_CONCURRENT_MEMPOOL,
    DEFAULT_MAX_CONCURRENT_MEMPOOL_STREAMS, DEFAULT_MAX_CONCURRENT_RANGES,
    DEFAULT_MAX_CONCURRENT_SEND_TRANSACTION, DEFAULT_MAX_CONCURRENT_TREE_STATE,
    DEFAULT_MAX_CONCURRENT_UNARY_BLOCK, RANGE_ADMISSION_TIMEOUT, WORK_ADMISSION_TIMEOUT,
    WorkLimits,
};

use self::{
    cache::{BlockCheck, TransactionCache, TreeStateCache},
    mempool::MempoolCache,
    tree::SubtreeRootCache,
    work_limit::{WorkClass, WorkLimit, WorkLimiters, WorkPermit},
};

/// The node version that `GetLightdInfo` reports.
///
/// The default is empty. ztreamerd sets the version of its Zakura build.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct NodeVersion {
    /// The node build. `GetLightdInfo` reports it as `zcashd_build`.
    pub build: String,
    /// The node user agent. `GetLightdInfo` reports it as `zcashd_subversion`.
    pub subversion: String,
}

/// Restricted CompactTxStreamer service over the compact index.
#[derive(Clone)]
pub struct CompactService {
    index: Arc<Index>,
    snapshots: Arc<watch::Receiver<ServingSnapshot>>,
    chain_name: Arc<str>,
    backend: Arc<dyn StateBackend>,
    node_version: Arc<NodeVersion>,
    work_limits: WorkLimiters,
    tx_cache: Arc<TransactionCache>,
    tree_state_cache: Arc<TreeStateCache>,
    subtree_roots: Arc<SubtreeRootCache>,
    mempool: Arc<MempoolCache>,
    ping_enabled: bool,
    pq_compact_support: bool,
}

impl std::fmt::Debug for CompactService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactService")
            .field("chain_name", &self.chain_name)
            .field("ping_enabled", &self.ping_enabled)
            .field("pq_compact_support", &self.pq_compact_support)
            .finish_non_exhaustive()
    }
}

impl CompactService {
    /// Serves chain state and node requests through any [`StateBackend`], at the generation of
    /// the newest snapshot in `snapshots`.
    pub fn with_backend(
        index: Arc<Index>,
        snapshots: watch::Receiver<ServingSnapshot>,
        chain_name: impl Into<Arc<str>>,
        backend: impl StateBackend,
    ) -> Self {
        let chain_name = chain_name.into();
        let backend: Arc<dyn StateBackend> = Arc::new(backend);
        let snapshots = Arc::new(snapshots);
        let mempool = Arc::new(MempoolCache::new(Arc::clone(&backend), Arc::clone(&snapshots)));
        let caches = CacheConfig::default();
        Self {
            index,
            snapshots,
            chain_name,
            backend,
            node_version: Arc::default(),
            work_limits: WorkLimiters::default(),
            tx_cache: Arc::new(TransactionCache::new(caches.tx_cache_bytes)),
            tree_state_cache: Arc::new(TreeStateCache::new(caches.tree_state_entries)),
            subtree_roots: Arc::default(),
            mempool,
            ping_enabled: false,
            pq_compact_support: false,
        }
    }

    /// Configures the sizes of the in-memory RPC caches across all clones made after this call.
    /// The default is [`CacheConfig::default`].
    pub fn with_cache_config(mut self, config: CacheConfig) -> Self {
        self.tx_cache = Arc::new(TransactionCache::new(config.tx_cache_bytes));
        self.tree_state_cache = Arc::new(TreeStateCache::new(config.tree_state_entries));
        self
    }

    /// Answers `Ping` when `enabled` is set. Testing only.
    pub const fn with_ping_enabled(mut self, enabled: bool) -> Self {
        self.ping_enabled = enabled;
        self
    }

    /// Serves `CompactTx.pqVin` and `CompactTx.pqVout` on demand from the node in `GetBlock`,
    /// `GetBlockRange`, and `GetMempoolTx`, and sets `LightdInfo.pqCompactSupport` when `enabled`
    /// is set. Off by default.
    pub const fn with_pq_compact_support(mut self, enabled: bool) -> Self {
        self.pq_compact_support = enabled;
        self
    }

    /// Sets the server-wide concurrency limits for each work class, across all clones of the
    /// service made after this call. The default is [`WorkLimits::default`]. Each request waits
    /// up to [`WORK_ADMISSION_TIMEOUT`] for a slot in its class, then fails with `UNAVAILABLE`.
    pub fn with_work_limits(mut self, limits: WorkLimits) -> Self {
        self.work_limits = WorkLimiters::new(limits);
        self
    }

    /// Limits the block-range streams (`GetBlockRange` and `GetBlockRangeNullifiers`) that run
    /// at a time to `limit`, across all clones of the service made after this call. `None` sets
    /// no limit. The default is [`DEFAULT_MAX_CONCURRENT_RANGES`]. A request waits up to
    /// [`RANGE_ADMISSION_TIMEOUT`] for a slot, then fails with `UNAVAILABLE`.
    pub fn with_max_concurrent_ranges(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.work_limits.set_ranges(limit);
        self
    }

    /// Returns the shared admission limiter for `class`.
    pub(crate) const fn work_limit(&self, class: WorkClass) -> &WorkLimit {
        self.work_limits.for_class(class)
    }

    /// Sets the node version that `GetLightdInfo` reports.
    pub fn with_node_version(mut self, version: NodeVersion) -> Self {
        self.node_version = Arc::new(version);
        self
    }

    /// Returns the backend that answers the chain state requests and the node requests.
    pub fn backend(&self) -> Arc<dyn StateBackend> {
        Arc::clone(&self.backend)
    }

    /// A receiver for each serving snapshot that the head follower publishes after this call.
    pub(crate) fn subscribe(&self) -> watch::Receiver<ServingSnapshot> {
        let mut snapshots = self.snapshots.as_ref().clone();
        snapshots.mark_unchanged();
        snapshots
    }

    pub(crate) fn snapshot(&self) -> ServingSnapshot {
        self.snapshots.borrow().clone()
    }

    /// The block that `key` names, from the volatile head or the index at the generation of
    /// `snapshot`. Fails with `NOT_FOUND` if neither has it.
    async fn indexed_record_as<T: StoredBlock + Send + 'static>(
        &self,
        snapshot: &ServingSnapshot,
        key: BlockKey,
        permit: &WorkPermit,
    ) -> Result<T, Status> {
        let volatile = match key {
            BlockKey::Height(height) => snapshot.volatile(height),
            BlockKey::Hash(hash) => {
                snapshot.volatile_head.iter().find(|record| record.hash == hash)
            }
        };
        if let Some(record) = volatile {
            ensure_tip_ready(snapshot)?;
            return Ok(T::from_record(record));
        }
        let index = Arc::clone(&self.index);
        let generation = snapshot.generation;
        permit
            .spawn_blocking(move || {
                let index = index.snapshot(generation)?;
                match key {
                    BlockKey::Height(height) => index.block(height).map(Some),
                    BlockKey::Hash(hash) => index.block_by_hash(hash),
                }
            })
            .await
            .map_err(|error| Status::unavailable(format!("LMDB reader failed: {error}")))?
            .map_err(Status::from)?
            .ok_or_else(|| Status::not_found("block is not in the indexed canonical chain"))
    }

    /// Answers `GetLatestBlock`.
    pub fn latest_block(&self) -> Result<proto::BlockId, Status> {
        let snapshot = self.snapshot();
        ensure_tip_ready(&snapshot)?;
        let tip =
            snapshot.visible_tip.ok_or_else(|| Status::unavailable("compact index is empty"))?;
        Ok(proto::BlockId { height: u64::from(tip.height), hash: tip.hash.0.to_vec() })
    }

    /// Answers `GetLightdInfo`.
    pub fn lightd_info(&self) -> proto::LightdInfo {
        let tip = self.snapshot().visible_tip;
        let tip_height = tip.map_or(0, |tip| tip.height);
        let network = self.backend.network();
        let next_upgrade =
            network.activation_list().into_iter().find(|(height, _)| height.0 > tip_height);
        proto::LightdInfo {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            vendor: "Ztreamer".to_owned(),
            taddr_support: true,
            chain_name: self.chain_name.to_string(),
            sapling_activation_height: NetworkUpgrade::Sapling
                .activation_height(&network)
                .map_or(0, |height| u64::from(height.0)),
            consensus_branch_id: ConsensusBranchId::current(&network, block::Height(tip_height))
                .unwrap_or(ConsensusBranchId::RPC_MISSING_ID)
                .to_string(),
            block_height: u64::from(tip_height),
            estimated_height: u64::from(tip_height),
            zcashd_build: self.node_version.build.clone(),
            zcashd_subversion: self.node_version.subversion.clone(),
            upgrade_name: next_upgrade.map_or_else(String::new, |(_, upgrade)| upgrade.to_string()),
            upgrade_height: next_upgrade.map_or(0, |(height, _)| u64::from(height.0)),
            lightwallet_protocol_version: "v0.7.0-pq.1".to_owned(),
            pq_transparent_support: self.backend.supports_pq_transparent(),
            pq_compact_support: self.pq_compact_support,
            ..Default::default()
        }
    }

    /// The first height on this network that can carry Ironwood actions, or `None` when NU6.3 is
    /// not scheduled.
    pub(crate) fn ironwood_activation_height(&self) -> Option<u32> {
        NetworkUpgrade::Nu6_3.activation_height(&self.backend.network()).map(|height| height.0)
    }

    /// The first height on this network that can carry v7 post-quantum transparent inputs and
    /// outputs, or `None` when NU8 is not scheduled.
    pub(crate) fn nu8_activation_height(&self) -> Option<u32> {
        NetworkUpgrade::Nu8.activation_height(&self.backend.network()).map(|height| height.0)
    }

    /// Answers `Ping`. Fails with `UNIMPLEMENTED` unless ping is enabled.
    pub fn ping(&self) -> Result<proto::PingResponse, Status> {
        if !self.ping_enabled {
            return Err(Status::unimplemented(
                "Ping is disabled; start ztreamerd with --ping-very-insecure to enable it",
            ));
        }
        Ok(proto::PingResponse { entry: 1, exit: 0 })
    }

    /// Answers `GetStandardFee` from the backend. Fails with `UNIMPLEMENTED` when the node has
    /// no fee estimate.
    pub async fn standard_fee(&self) -> Result<proto::StandardFee, Status> {
        let fee = self.backend.standard_fee().await?;
        Ok(proto::StandardFee {
            fee_zat: fee.zatoshis_per_action,
            estimator_version: fee.estimator_version,
        })
    }

    /// Answers `GetTransaction`.
    pub async fn transaction(
        &self,
        request: proto::TxFilter,
    ) -> Result<proto::RawTransaction, Status> {
        let hash = request
            .hash
            .try_into()
            .map(transaction::Hash)
            .map_err(|_| Status::invalid_argument("transaction hash must be 32 bytes"))?;
        if let Some(transaction) = self.mined_transaction(hash).await? {
            return Ok(transaction);
        }

        let mempool = self.mempool.snapshot().await?;
        mempool
            .get(&hash)
            .map(|data| proto::RawTransaction { data: data.to_vec(), height: 0 })
            .ok_or_else(|| Status::not_found("transaction not found"))
    }

    async fn mined_transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<proto::RawTransaction>, Status> {
        self.tx_cache
            .get_or_fetch(
                hash,
                || self.snapshot(),
                || async { self.backend.raw_transaction(hash).await.map_err(Status::from) },
                |height, block_hash| self.check_canonical_block(height, block_hash),
            )
            .await
    }

    async fn check_canonical_block(&self, height: u32, block_hash: block::Hash) -> BlockCheck {
        let index = Arc::clone(&self.index);
        let span = Span::current();
        tokio::task::spawn_blocking(move || {
            span.in_scope(|| {
                match index.latest().and_then(|reader| reader.block::<RecordHeader>(height)) {
                    Ok(header) if header.hash == block_hash => BlockCheck::Canonical,
                    Ok(_) => BlockCheck::Mismatch,
                    Err(_) => BlockCheck::Unknown,
                }
            })
        })
        .await
        .unwrap_or(BlockCheck::Unknown)
    }
}

/// The block that a `BlockId` request names: by height if the hash is empty, else by hash.
#[derive(Clone, Copy, Debug)]
enum BlockKey {
    Height(u32),
    Hash(block::Hash),
}

impl TryFrom<proto::BlockId> for BlockKey {
    type Error = Status;

    fn try_from(request: proto::BlockId) -> Result<Self, Status> {
        if request.hash.is_empty() {
            u32::try_from(request.height)
                .map(Self::Height)
                .map_err(|_| Status::invalid_argument("block height exceeds u32"))
        } else {
            request
                .hash
                .try_into()
                .map(|hash| Self::Hash(block::Hash(hash)))
                .map_err(|_| Status::invalid_argument("block hash must be 32 bytes"))
        }
    }
}

fn ensure_ready(snapshot: &ServingSnapshot) -> Result<(), Status> {
    if snapshot.ready { Ok(()) } else { Err(Status::unavailable("deep reorg recovery is active")) }
}

fn ensure_tip_ready(snapshot: &ServingSnapshot) -> Result<(), Status> {
    ensure_ready(snapshot)?;
    if snapshot.tip_fresh {
        Ok(())
    } else {
        Err(Status::unavailable("canonical head source is stale"))
    }
}

fn reorganized(height: u32) -> Status {
    Status::unavailable(format!(
        "chain reorganized while streaming at height {height}; restart from a fresh tip"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::EphemeralService;

    #[tokio::test]
    async fn ping_answers_only_when_enabled() {
        let ctx = EphemeralService::empty().await;

        assert_eq!(
            ctx.service.clone().with_ping_enabled(false).ping().unwrap_err().code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            ctx.service.with_ping_enabled(true).ping().unwrap(),
            proto::PingResponse { entry: 1, exit: 0 }
        );
    }
}
