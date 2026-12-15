//! Commitment tree requests: tree states and note commitment subtree roots.

use std::sync::{Arc, PoisonError, RwLock};

use tokio::sync::Mutex;
use tonic::Status;
use zakura_chain::{
    block,
    subtree::{NoteCommitmentSubtreeIndex, TRACKED_SUBTREE_HEIGHT},
};
use ztreamer_backend::TreeState;
use ztreamer_chain::codec::{RecordHeader, RecordTreeMeta, StoredBlock as _, TreeSizes};
use ztreamer_index::index::{BlockId, Index, IndexError, IndexSnapshot};
use ztreamer_protocol::proto;
use ztreamer_snapshot::manifest_entry::Frontiers;

use super::{
    BlockKey, CompactService, RpcStream, ServingSnapshot,
    cache::{Followers, TreeStateSource},
    ensure_ready, ensure_tip_ready,
    work_limit::{WorkClass, WorkPermit},
};

/// Per-pool incremental cache of `GetSubtreeRoots` answers from index 0, indexed by
/// `ShieldedProtocol`.
///
/// Each pool keeps a [`CachedRoots`] behind a shared [`RwLock`] for lock-free concurrent reads in
/// the current view `(generation, visible_tip)`, paired with a [`Mutex`] that coalesces refreshes
/// on a new view. Because Zcash block headers hash-chain from genesis and cached roots have
/// non-decreasing completing heights, matching the hash of cached root `k` in a new snapshot
/// guarantees every subtree `0..=k` is unchanged, so refreshes query the node only from
/// `start_index = valid_prefix` and reuse the existing `Arc` when no new subtree completed.
/// Trailing subtrees above `visible_tip` are cached as `above_tip` heights and end slices that
/// reach them with `OUT_OF_RANGE`. Deep reorg recovery (`!snapshot.ready`) bypasses the cache.
pub(crate) type SubtreeRootCache = [PoolCache; 3];

/// Read-mostly cache slot for one shielded pool plus a single-flight refresh lock.
#[derive(Debug, Default)]
pub(crate) struct PoolCache {
    state: RwLock<Option<CachedRoots>>,
    refresh: Mutex<()>,
    followers: Followers,
}

#[derive(Clone, Debug)]
struct CachedRoots {
    view: (u64, Option<BlockId>),
    roots: Arc<[proto::SubtreeRoot]>,
    above_tip: Arc<[u32]>,
}

impl CachedRoots {
    fn slice(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> RpcStream<proto::SubtreeRoot> {
        let start = usize::from(start.0);
        let end = limit.map_or(usize::MAX, |limit| start + usize::from(limit.0));
        let roots = Arc::clone(&self.roots);
        let served = roots.len().min(start)..roots.len().min(end);
        let above_tip = (start.max(roots.len())..end)
            .next()
            .and_then(|pos| self.above_tip.get(pos - roots.len()).copied())
            .map(|height| Err(Status::from(IndexError::Coverage { height })));
        Box::pin(tokio_stream::iter(served.map(move |i| Ok(roots[i].clone())).chain(above_tip)))
    }
}

impl CompactService {
    /// Answers `GetTreeState`: from the in-memory cache, else the note commitment trees of the
    /// index when they reach the block, else from the backend.
    pub async fn tree_state(&self, request: proto::BlockId) -> Result<proto::TreeState, Status> {
        let snapshot = self.snapshot();
        ensure_ready(&snapshot)?;
        let key = BlockKey::try_from(request)?;
        self.tree_state_in_snapshot(&snapshot, key).await
    }

    async fn tree_state_in_snapshot(
        &self,
        snapshot: &ServingSnapshot,
        key: BlockKey,
    ) -> Result<proto::TreeState, Status> {
        if let BlockKey::Height(height) = key
            && let Some(cached) = self.tree_state_cache.get_finalized_height(height, snapshot)
        {
            return Ok((*cached).clone());
        }

        let volatile = match key {
            BlockKey::Height(height) => snapshot.volatile(height),
            BlockKey::Hash(hash) => {
                snapshot.volatile_head.iter().find(|record| record.hash == hash)
            }
        };
        if let Some(record) = volatile {
            ensure_tip_ready(snapshot)?;
            if let Some(cached) = self.tree_state_cache.get_by_hash(&record.hash) {
                return Ok((*cached).clone());
            }
            let meta = RecordTreeMeta::from_record(record);
            return self.tree_state_from_backend(meta, snapshot).await;
        }

        let permit = self.work_limit(WorkClass::TreeState).admit().await?;
        let meta = self.indexed_record_as::<RecordTreeMeta>(snapshot, key, &permit).await?;
        // Only the leader needs a work slot while a cache miss is being resolved.
        drop(permit);
        if let Some(cached) = self.tree_state_cache.get_by_hash(&meta.hash) {
            self.tree_state_cache.record_finalized(meta.height, meta.hash, snapshot);
            return Ok((*cached).clone());
        }

        let cached = self
            .tree_state_cache
            .get_or_compute(meta.height, meta.hash, snapshot, || async {
                let permit = self.work_limit(WorkClass::TreeState).admit().await?;
                let index = Arc::clone(&self.index);
                let generation = snapshot.generation;
                let frontiers = permit
                    .spawn_blocking(move || {
                        let reader = index.snapshot(generation)?;
                        reader.tree_frontiers(meta.height, meta.end_tree_sizes)
                    })
                    .await
                    .map_err(|error| Status::unavailable(format!("LMDB reader failed: {error}")))?
                    .map_err(Status::from)?;
                if let Some(frontiers) = frontiers {
                    return Ok((
                        format_tree_state(&self.chain_name, meta, frontiers),
                        Some(TreeStateSource::Indexed),
                    ));
                }
                permit.backend(self.fetch_backend_tree_state(meta)).await
            })
            .await?;
        Ok((*cached).clone())
    }

    async fn tree_state_from_backend(
        &self,
        meta: RecordTreeMeta,
        snapshot: &ServingSnapshot,
    ) -> Result<proto::TreeState, Status> {
        let cached = self
            .tree_state_cache
            .get_or_compute(meta.height, meta.hash, snapshot, || async {
                let permit = self.work_limit(WorkClass::TreeState).admit().await?;
                permit.backend(self.fetch_backend_tree_state(meta)).await
            })
            .await?;
        Ok((*cached).clone())
    }

    async fn fetch_backend_tree_state(
        &self,
        meta: RecordTreeMeta,
    ) -> Result<(proto::TreeState, Option<TreeStateSource>), Status> {
        let trees = self.backend.tree_state(meta.hash).await?;
        let source =
            backend_matches_sizes(&trees, meta.end_tree_sizes).then_some(TreeStateSource::Backend);
        let frontiers = Frontiers::from(&trees);
        Ok((format_tree_state(&self.chain_name, meta, frontiers), source))
    }

    /// Answers `GetLatestTreeState`.
    pub async fn latest_tree_state(&self) -> Result<proto::TreeState, Status> {
        let snapshot = self.snapshot();
        ensure_tip_ready(&snapshot)?;
        let tip =
            snapshot.visible_tip.ok_or_else(|| Status::unavailable("compact index is empty"))?;
        if let Some(cached) = self.tree_state_cache.get_by_hash(&tip.hash) {
            return Ok((*cached).clone());
        }
        self.tree_state_in_snapshot(&snapshot, BlockKey::Hash(tip.hash)).await
    }

    /// Answers `GetSubtreeRoots`.
    pub async fn subtree_roots(
        &self,
        request: proto::GetSubtreeRootsArg,
    ) -> Result<RpcStream<proto::SubtreeRoot>, Status> {
        let start = NoteCommitmentSubtreeIndex(
            request
                .start_index
                .try_into()
                .map_err(|_| Status::invalid_argument("subtree start index exceeds u16"))?,
        );
        let limit = match request.max_entries {
            0 => None,
            limit => Some(NoteCommitmentSubtreeIndex(
                limit
                    .try_into()
                    .map_err(|_| Status::invalid_argument("subtree entry limit exceeds u16"))?,
            )),
        };
        let protocol = proto::ShieldedProtocol::try_from(request.shielded_protocol)
            .map_err(|_| Status::invalid_argument("invalid shielded protocol"))?;

        let cache = &self.subtree_roots[protocol as usize];
        let snapshot = self.snapshot();
        if snapshot.ready
            && let Some(roots) = cached_for(cache, &snapshot)
        {
            return Ok(roots.slice(start, limit));
        }

        // Join the pool refresh before admission so duplicate requests do not reserve slots.
        let _refresh =
            match cache.refresh.try_lock() {
                Ok(guard) => guard,
                Err(_) => cache.followers.wait(cache.refresh.lock()).await.map_err(|_| {
                    Status::unavailable("too many callers waiting for subtree roots")
                })?,
            };
        let snapshot = self.snapshot();
        if snapshot.ready
            && let Some(roots) = cached_for(cache, &snapshot)
        {
            return Ok(roots.slice(start, limit));
        }
        let permit = self.work_limit(WorkClass::TreeState).admit().await?;
        if !snapshot.ready {
            drop(_refresh);
            return self.uncached_subtree_roots(protocol, start, limit, snapshot, &permit).await;
        }

        let previous = cache.state.read().unwrap_or_else(PoisonError::into_inner).clone();
        match self.refresh_subtree_roots(protocol, &snapshot, previous.as_ref(), &permit).await? {
            Some(roots) => {
                *cache.state.write().unwrap_or_else(PoisonError::into_inner) = Some(roots.clone());
                drop(_refresh);
                Ok(roots.slice(start, limit))
            }
            None => {
                drop(_refresh);
                self.uncached_subtree_roots(protocol, start, limit, snapshot, &permit).await
            }
        }
    }

    async fn uncached_subtree_roots(
        &self,
        protocol: proto::ShieldedProtocol,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
        snapshot: ServingSnapshot,
        permit: &WorkPermit,
    ) -> Result<RpcStream<proto::SubtreeRoot>, Status> {
        let subtrees = self.node_subtrees(protocol, start, limit).await?;
        Ok(Box::pin(tokio_stream::iter(self.completing_roots(subtrees, snapshot, permit).await?)))
    }

    async fn refresh_subtree_roots(
        &self,
        protocol: proto::ShieldedProtocol,
        snapshot: &ServingSnapshot,
        previous: Option<&CachedRoots>,
        permit: &WorkPermit,
    ) -> Result<Option<CachedRoots>, Status> {
        let valid_prefix = match previous {
            Some(prev) => match self.valid_prefix(prev, snapshot, permit).await? {
                Some(prefix) => prefix,
                None => return Ok(None),
            },
            None => 0,
        };
        // On an ordinary forward tip extension where the volatile tip's cumulative commitment
        // count proves no new 65,536-note subtree completed, reuse the cached roots without an
        // upstream `z_getsubtreesbyindex` round-trip.
        if let Some(prev) = previous
            && prev.above_tip.is_empty()
            && valid_prefix == prev.roots.len()
            && let Some(tip) = snapshot.visible_tip
            && let Some(tip_record) = snapshot.volatile(tip.height)
        {
            let pool_size = pool_tree_size(tip_record.end_tree_sizes, protocol);
            if pool_size > 0 && (pool_size >> TRACKED_SUBTREE_HEIGHT) as usize == prev.roots.len() {
                return Ok(Some(CachedRoots {
                    view: (snapshot.generation, snapshot.visible_tip),
                    roots: Arc::clone(&prev.roots),
                    above_tip: Arc::clone(&prev.above_tip),
                }));
            }
        }
        let mut tail = match u16::try_from(valid_prefix) {
            Ok(start) => {
                self.node_subtrees(protocol, NoteCommitmentSubtreeIndex(start), None).await?
            }
            Err(_) => Vec::new(),
        };
        let mut min_height = previous
            .and_then(|p| valid_prefix.checked_sub(1).map(|i| p.roots[i].completing_block_height))
            .unwrap_or(0);
        for (offset, (index, _, end)) in tail.iter().enumerate() {
            if *index != valid_prefix + offset || u64::from(*end) < min_height {
                return Ok(None);
            }
            min_height = u64::from(*end);
        }

        let tip = snapshot.visible_tip.map(|tip| tip.height);
        let in_view = tail
            .iter()
            .position(|(_, _, end)| tip.is_none_or(|tip| *end > tip))
            .unwrap_or(tail.len());
        let above_tip: Arc<[u32]> =
            tail.split_off(in_view).into_iter().map(|(_, _, end)| end).collect();

        let roots = match (previous, tail.is_empty()) {
            (Some(prev), true) if valid_prefix == prev.roots.len() => Arc::clone(&prev.roots),
            (Some(prev), true) => prev.roots[..valid_prefix].to_vec().into(),
            (None, true) => Arc::default(),
            (prev, false) => {
                let Ok(resolved) = self
                    .completing_roots(tail, snapshot.clone(), permit)
                    .await?
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()
                else {
                    return Ok(None);
                };
                match prev {
                    Some(prev) if valid_prefix > 0 => {
                        [&prev.roots[..valid_prefix], &resolved].concat().into()
                    }
                    _ => resolved.into(),
                }
            }
        };
        Ok(Some(CachedRoots {
            view: (snapshot.generation, snapshot.visible_tip),
            roots,
            above_tip,
        }))
    }

    async fn valid_prefix(
        &self,
        previous: &CachedRoots,
        snapshot: &ServingSnapshot,
        permit: &WorkPermit,
    ) -> Result<Option<usize>, Status> {
        if previous.roots.is_empty() {
            return Ok(Some(0));
        }
        if previous.view.0 == snapshot.generation {
            return Ok(valid_prefix_in_view(None, snapshot, &previous.roots));
        }
        let (index, snapshot, roots) =
            (Arc::clone(&self.index), snapshot.clone(), Arc::clone(&previous.roots));
        permit
            .spawn_blocking(move || valid_prefix_in_view(Some(&index), &snapshot, &roots))
            .await
            .map_err(|error| Status::unavailable(format!("LMDB reader failed: {error}")))
    }

    async fn node_subtrees(
        &self,
        protocol: proto::ShieldedProtocol,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Vec<(usize, Vec<u8>, u32)>, Status> {
        let backend = &self.backend;
        Ok(match protocol {
            proto::ShieldedProtocol::Sapling => backend
                .sapling_subtrees(start, limit)
                .await?
                .into_iter()
                .map(|(i, s)| (usize::from(i.0), s.root.to_bytes().to_vec(), s.end_height.0))
                .collect(),
            proto::ShieldedProtocol::Orchard => backend
                .orchard_subtrees(start, limit)
                .await?
                .into_iter()
                .map(|(i, s)| (usize::from(i.0), s.root.to_repr().to_vec(), s.end_height.0))
                .collect(),
            proto::ShieldedProtocol::Ironwood => backend
                .ironwood_subtrees(start, limit)
                .await?
                .into_iter()
                .map(|(i, s)| (usize::from(i.0), s.root.to_repr().to_vec(), s.end_height.0))
                .collect(),
        })
    }

    /// Resolves completing block hashes from `snapshot.volatile_head` or one LMDB snapshot using
    /// envelope-only [`RecordHeader`] reads. Stops after the first read error.
    async fn completing_roots(
        &self,
        subtrees: Vec<(usize, Vec<u8>, u32)>,
        snapshot: ServingSnapshot,
        permit: &WorkPermit,
    ) -> Result<Vec<Result<proto::SubtreeRoot, Status>>, Status> {
        let index = Arc::clone(&self.index);
        permit
            .spawn_blocking(move || {
                let (mut reader, mut answer) = (None, Vec::with_capacity(subtrees.len()));
                for (_, root_hash, height) in subtrees {
                    let hash = match snapshot.volatile(height) {
                        Some(block) => Ok(block.hash),
                        None => indexed_hash(&index, snapshot.generation, &mut reader, height),
                    };
                    let Ok(hash) = hash.map_err(|error| answer.push(Err(Status::from(error))))
                    else {
                        break;
                    };
                    answer.push(Ok(proto::SubtreeRoot {
                        root_hash,
                        completing_block_hash: hash.0.to_vec(),
                        completing_block_height: u64::from(height),
                    }));
                }
                answer
            })
            .await
            .map_err(|error| Status::unavailable(format!("LMDB reader failed: {error}")))
    }
}

const fn pool_tree_size(sizes: TreeSizes, protocol: proto::ShieldedProtocol) -> u32 {
    match protocol {
        proto::ShieldedProtocol::Sapling => sizes.sapling,
        proto::ShieldedProtocol::Orchard => sizes.orchard,
        proto::ShieldedProtocol::Ironwood => sizes.ironwood,
    }
}

/// Returns `true` when every pool in `trees` has the exact commitment count recorded in `sizes`.
///
/// Real Zcash nodes satisfy this for every block; test stubs that return empty trees for non-empty
/// blocks are left uncached so local tree indexing can supersede them.
fn backend_matches_sizes(trees: &TreeState, sizes: TreeSizes) -> bool {
    let sapling = trees.sapling.as_ref().map_or(0, |tree| tree.count());
    let orchard = trees.orchard.as_ref().map_or(0, |tree| tree.count());
    let ironwood = trees.ironwood.as_ref().map_or(0, |tree| tree.count());
    sapling == u64::from(sizes.sapling)
        && orchard == u64::from(sizes.orchard)
        && ironwood == u64::from(sizes.ironwood)
}

fn format_tree_state(
    chain_name: &str,
    meta: RecordTreeMeta,
    frontiers: Frontiers,
) -> proto::TreeState {
    proto::TreeState {
        network: chain_name.to_owned(),
        height: u64::from(meta.height),
        hash: meta.hash.to_string(),
        time: meta.time,
        sapling_tree: hex::encode(frontiers.sapling),
        orchard_tree: hex::encode(frontiers.orchard),
        ironwood_tree: hex::encode(frontiers.ironwood),
    }
}

fn cached_for(cache: &PoolCache, snapshot: &ServingSnapshot) -> Option<CachedRoots> {
    let view = (snapshot.generation, snapshot.visible_tip);
    cache
        .state
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .filter(|cached| cached.view == view)
        .cloned()
}

/// Walks backward from the last cached root to find the longest prefix whose completing block
/// still matches `snapshot`. When `index` is `None`, the generation is unchanged so any root at
/// or below `durable_tip` matches without touching LMDB.
fn valid_prefix_in_view(
    index: Option<&Index>,
    snapshot: &ServingSnapshot,
    roots: &[proto::SubtreeRoot],
) -> Option<usize> {
    let durable = snapshot.durable_tip.map(|tip| tip.height);
    let visible = snapshot.visible_tip.map(|tip| tip.height);
    let mut reader = None;
    for len in (1..=roots.len()).rev() {
        let root = &roots[len - 1];
        let Ok(height) = u32::try_from(root.completing_block_height) else {
            continue;
        };
        if visible.is_none_or(|tip| height > tip) {
            continue;
        }
        let hash = match (snapshot.volatile(height), index) {
            (Some(block), _) => Ok(block.hash),
            (None, None) if durable.is_some_and(|tip| height <= tip) => return Some(len),
            (None, None) => continue,
            (None, Some(index)) => indexed_hash(index, snapshot.generation, &mut reader, height),
        };
        match hash {
            Ok(hash) if hash.0.as_slice() == root.completing_block_hash.as_slice() => {
                return Some(len);
            }
            Ok(_) | Err(IndexError::Coverage { .. }) => {}
            Err(_) => return None,
        }
    }
    Some(0)
}

/// The hash of the block at `height` in the index at `generation`, read from its envelope without
/// decoding the protobuf payload. The first read opens `reader`; later reads reuse it.
fn indexed_hash<'index>(
    index: &'index Index,
    generation: u64,
    reader: &mut Option<IndexSnapshot<'index>>,
    height: u32,
) -> Result<block::Hash, IndexError> {
    let reader = match reader {
        Some(reader) => reader,
        None => reader.insert(index.snapshot(generation)?),
    };
    reader.block::<RecordHeader>(height).map(|header| header.hash)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use serde_json::json;
    use tokio_stream::StreamExt;
    use zakura_chain::parameters::Network;
    use zakura_rpc::client::GetBlockchainInfoResponse;
    use ztreamer_chain::{codec::CompactBlockRecord, test_utils::mixed_records};
    use ztreamer_index::index::BlockId;
    use ztreamer_protocol::proto;
    use ztreamer_remote::{
        RemoteBackend, RpcClient, ZakuraClient,
        test_utils::{MockNode, Reply},
    };

    use crate::test_utils::{EphemeralService, hash, record};

    #[tokio::test]
    async fn tree_state_comes_from_the_index_once_its_trees_reach_the_block() {
        let records = mixed_records(40);
        let ctx = EphemeralService::with_records(&records, None).await;
        let request = |height| proto::BlockId { height, hash: Vec::new() };

        // The trees of the index reach no block: the backend answers, with empty trees.
        let from_backend = ctx.service.tree_state(request(39)).await.unwrap();
        assert_eq!(from_backend.sapling_tree, "");

        while ctx.index.extend_trees(2).unwrap().is_some() {}
        let expected = ctx.index.latest().unwrap().tree_frontiers(39, records[39].end_tree_sizes);
        let expected = expected.unwrap().unwrap();
        let tree_state = ctx.service.tree_state(request(39)).await.unwrap();
        assert_eq!(tree_state.hash, records[39].hash.to_string());
        assert_eq!(tree_state.sapling_tree, hex::encode(&expected.sapling));
        assert_eq!(tree_state.orchard_tree, hex::encode(&expected.orchard));
        assert_eq!(tree_state.ironwood_tree, hex::encode(&expected.ironwood));
        assert!(!expected.sapling.is_empty() && !expected.orchard.is_empty());
    }

    async fn subtree_service(ends: Arc<Mutex<Vec<u32>>>) -> (EphemeralService, MockNode) {
        let mock = MockNode::start(move |_, seen| match seen.body["method"].as_str().unwrap() {
            "getblockchaininfo" => {
                Reply::Result(serde_json::to_value(GetBlockchainInfoResponse::default()).unwrap())
            }
            "getblockhash" => Reply::Result(json!(Network::Mainnet.genesis_hash().to_string())),
            "getaddressbalance" => Reply::Result(json!({"balance": 0, "received": 0})),
            _ => {
                let start = seen.body["params"][1].as_u64().unwrap() as usize;
                let limit = seen.body["params"][2].as_u64().map_or(usize::MAX, |n| n as usize);
                let ends = ends.lock().unwrap();
                let subtrees: Vec<_> = (start..ends.len())
                    .take(limit)
                    .map(|i| {
                        json!({"root": hex::encode([i as u8; 1]) + &"00".repeat(31), "end_height": ends[i]})
                    })
                    .collect();
                Reply::Result(
                    json!({"pool": seen.body["params"][0], "start_index": start, "subtrees": subtrees}),
                )
            }
        })
        .await;
        let node = ZakuraClient::new(RpcClient::new(mock.config()).unwrap());
        let backend = RemoteBackend::connect(node, Network::Mainnet).await.unwrap();
        let records: Vec<_> = (0..=1_005)
            .map(|height| ztreamer_chain::test_utils::record(height, Vec::new()))
            .collect();
        let ctx = EphemeralService::with_backend(&records, Some(999), backend).await;
        ctx.follower.publish_head(ctx.state, (1_006..=1_009).map(record).collect()).unwrap();
        (ctx, mock)
    }

    type Roots = Result<Vec<(Vec<u8>, Vec<u8>, u64)>, tonic::Code>;

    async fn roots(
        ctx: &EphemeralService,
        protocol: proto::ShieldedProtocol,
        start: u32,
        max: u32,
    ) -> Roots {
        let request = proto::GetSubtreeRootsArg {
            start_index: start,
            shielded_protocol: protocol as i32,
            max_entries: max,
        };
        ctx.service
            .subtree_roots(request)
            .await
            .unwrap()
            .map(|root| {
                root.map(|r| (r.root_hash, r.completing_block_hash, r.completing_block_height))
                    .map_err(|status| status.code())
            })
            .collect()
            .await
    }

    fn subtree_starts(mock: &MockNode) -> Vec<u64> {
        mock.seen()
            .into_iter()
            .filter(|seen| seen.body["method"] == "z_getsubtreesbyindex")
            .map(|seen| seen.body["params"][1].as_u64().unwrap())
            .collect()
    }

    fn fork(
        from: u32,
        to: u32,
        mut parent: zakura_chain::block::Hash,
        tag: u8,
    ) -> Vec<CompactBlockRecord> {
        (from..=to)
            .map(|height| {
                let mut block = record(height);
                block.hash.0[31] = tag;
                block.previous_hash = std::mem::replace(&mut parent, block.hash);
                block
            })
            .collect()
    }

    #[tokio::test]
    async fn cached_slices_and_above_tip_errors_match_uncached() {
        let ends = vec![0, 3, 3, 999, 1_000, 1_004, 1_007, 1_009];
        let (ctx, mock) =
            subtree_service(Arc::new(Mutex::new([ends.clone(), vec![1_010]].concat()))).await;

        for protocol in [proto::ShieldedProtocol::Sapling, proto::ShieldedProtocol::Orchard] {
            for (start, max) in [(0, 2), (2, 3), (6, 2), (7, 1), (9, 0), (20, 0)] {
                let end =
                    if max == 0 { ends.len() } else { ends.len().min((start + max) as usize) };
                let expected: Vec<_> = (start as usize..end)
                    .map(|i| {
                        (
                            [vec![i as u8], vec![0; 31]].concat(),
                            hash(ends[i]).0.to_vec(),
                            u64::from(ends[i]),
                        )
                    })
                    .collect();
                assert_eq!(roots(&ctx, protocol, start, max).await, Ok(expected), "{start} {max}");
            }
            for (start, max) in [(0, 0), (8, 0), (5, 9)] {
                assert_eq!(roots(&ctx, protocol, start, max).await, Err(tonic::Code::OutOfRange));
            }
        }
        // Only one query per pool even with an above-tip root present.
        assert_eq!(subtree_starts(&mock), vec![0, 0]);

        // Publishing 1,010 resolves the pending root incrementally from index 8.
        ctx.follower.publish_head(ctx.state, (1_006..=1_010).map(record).collect()).unwrap();
        let all = roots(&ctx, proto::ShieldedProtocol::Sapling, 0, 0).await.unwrap();
        assert_eq!(all.len(), 9);
        assert_eq!(all[8].1, hash(1_010).0.to_vec());
        assert_eq!(subtree_starts(&mock), vec![0, 0, 8]);
    }

    #[tokio::test]
    async fn incremental_refresh_reuses_prefix_and_handles_reorgs_and_recovery() {
        let ends = Arc::new(Mutex::new(vec![10, 1_004, 1_007]));
        let (ctx, mock) = subtree_service(Arc::clone(&ends)).await;
        let sapling = proto::ShieldedProtocol::Sapling;

        assert_eq!(roots(&ctx, sapling, 0, 0).await.unwrap().len(), 3);
        let initial_arc = Arc::clone(
            &ctx.service.subtree_roots[sapling as usize]
                .state
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .roots,
        );
        assert_eq!(subtree_starts(&mock), vec![0]);

        // New volatile block with no new subtree: catch-up asks from watermark (3) and reuses Arc.
        ctx.follower.publish_head(ctx.state, (1_006..=1_010).map(record).collect()).unwrap();
        assert_eq!(roots(&ctx, sapling, 2, 0).await.unwrap().len(), 1);
        let after_volatile = Arc::clone(
            &ctx.service.subtree_roots[sapling as usize]
                .state
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .roots,
        );
        assert!(Arc::ptr_eq(&initial_arc, &after_volatile));
        assert_eq!(subtree_starts(&mock), vec![0, 3]);

        // New durable generation committing 1,006: still reuses Arc and asks from watermark (3).
        let committed = ctx
            .index
            .replace_mutable_suffix(
                ctx.state.generation(),
                BlockId::new(1_005, hash(1_005)),
                vec![record(1_006)],
                None,
            )
            .unwrap();
        ctx.follower.publish_head(committed, (1_007..=1_011).map(record).collect()).unwrap();
        assert_eq!(roots(&ctx, sapling, 2, 0).await.unwrap().len(), 1);
        assert!(Arc::ptr_eq(
            &initial_arc,
            &ctx.service.subtree_roots[sapling as usize]
                .state
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .roots,
        ));
        assert_eq!(subtree_starts(&mock), vec![0, 3, 3]);

        // Volatile reorg replacing 1,007..=1,011 pops only index 2 and queries from 2.
        let volatile_fork = fork(1_007, 1_011, hash(1_006), 0xaa);
        ctx.follower.publish_head(committed, volatile_fork.clone()).unwrap();
        assert_eq!(
            roots(&ctx, sapling, 0, 0).await.unwrap()[2].1,
            volatile_fork[0].hash.0.to_vec()
        );
        assert_eq!(subtree_starts(&mock), vec![0, 3, 3, 2]);

        // Durable reorg replacing 1,003..=1,011 (ancestor 1,002) pops indices 1..3 and queries 1.
        let durable_blocks = fork(1_003, 1_011, hash(1_002), 0xbb);
        let (durable, volatile) = durable_blocks.split_at(4);
        let reorged = ctx
            .index
            .replace_mutable_suffix(
                committed.generation(),
                BlockId::new(1_002, hash(1_002)),
                durable.to_vec(),
                None,
            )
            .unwrap();
        ctx.follower.publish_head(reorged, volatile.to_vec()).unwrap();
        let after_durable = roots(&ctx, sapling, 0, 0).await.unwrap();
        assert_eq!(after_durable[1].1, durable[1].hash.0.to_vec());
        assert_eq!(after_durable[2].1, volatile[0].hash.0.to_vec());
        assert_eq!(subtree_starts(&mock), vec![0, 3, 3, 2, 1]);

        // Deep reorg recovery bypasses the cache.
        ctx.follower.begin_recovery();
        assert_eq!(roots(&ctx, sapling, 1, 2).await.unwrap().len(), 2);
        assert_eq!(subtree_starts(&mock), vec![0, 3, 3, 2, 1, 1]);
    }
}
