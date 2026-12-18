//! Bounded approximate-LRU cache for formatted `GetTreeState` responses, keyed by immutable block
//! hash.

use std::{
    collections::HashMap,
    future::Future,
    mem,
    sync::{
        Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicU64, Ordering},
    },
};

use tonic::Status;
use zakura_chain::block;
use ztreamer_protocol::proto;
use ztreamer_sync::head::ServingSnapshot;

use super::{FinalizedHeights, SingleFlight};
use crate::metrics::CacheMetrics;

/// Provenance of a cached [`proto::TreeState`] entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TreeStateSource {
    /// Computed from the local LMDB commitment tree index.
    Indexed,
    /// Fetched from the upstream [`StateBackend`](ztreamer_backend::StateBackend) and validated
    /// against `end_tree_sizes`.
    Backend,
}

/// Bounded approximate-LRU cache of formatted `proto::TreeState` responses with single-flight miss
/// coalescing.
///
/// Entries are keyed by `block::Hash` (immutable forever) and paired with a finalized
/// `height -> block::Hash` index so warm `GetTreeState(height)` requests return directly from RAM
/// under shared read locks without touching LMDB. Shared hits update recency via monotonic
/// relaxed `fetch_max` ticks; eviction scans the bounded table (4,096 entries by default) under
/// the write lock.
#[derive(Debug)]
pub(crate) struct TreeStateCache {
    max_entries: usize,
    next_tick: AtomicU64,
    /// Uses standard randomly-seeded `RandomState` against key-collision attacks.
    by_hash: RwLock<HashMap<block::Hash, CachedTreeState>>,
    finalized: FinalizedHeights,
    flights: SingleFlight<block::Hash, Result<Arc<proto::TreeState>, Status>>,
    metrics: CacheMetrics,
}

impl TreeStateCache {
    /// Creates an empty tree-state cache holding at most `max_entries`. `0` disables caching.
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            next_tick: AtomicU64::new(0),
            by_hash: RwLock::new(HashMap::new()),
            finalized: FinalizedHeights::new(max_entries),
            flights: SingleFlight::default(),
            metrics: CacheMetrics::new("tree_state"),
        }
    }

    /// Returns the cached `TreeState` for `hash`, if present.
    pub(crate) fn get_by_hash(&self, hash: &block::Hash) -> Option<Arc<proto::TreeState>> {
        if self.max_entries == 0 {
            return None;
        }
        let hit = {
            let map = self.read_by_hash();
            map.get(hash).map(|entry| {
                entry.last_used.fetch_max(self.next_tick(), Ordering::Relaxed);
                Arc::clone(&entry.state)
            })
        };
        if hit.is_some() {
            self.metrics.hit();
        }
        hit
    }

    /// Returns the cached `TreeState` for a finalized `height` in `snapshot`, if present.
    pub(crate) fn get_finalized_height(
        &self,
        height: u32,
        snapshot: &ServingSnapshot,
    ) -> Option<Arc<proto::TreeState>> {
        if self.max_entries == 0 {
            return None;
        }
        let hash = self.finalized.get(height, snapshot)?;
        self.get_by_hash(&hash)
    }

    /// Stores `state` for `(height, hash)`. Local [`TreeStateSource::Indexed`] entries always
    /// supersede [`TreeStateSource::Backend`] entries.
    pub(crate) fn insert(
        &self,
        height: u32,
        hash: block::Hash,
        state: Arc<proto::TreeState>,
        source: TreeStateSource,
        snapshot: &ServingSnapshot,
    ) {
        if self.max_entries == 0 {
            return;
        }
        let (evicted, replaced) = self.insert_by_hash(hash, state, source);
        if evicted.is_some() {
            self.metrics.evictions(1);
        }
        drop(evicted);
        drop(replaced);
        self.finalized.insert(height, hash, snapshot);
    }

    /// Records a finalized `height -> hash` mapping for an already-cached `TreeState`.
    pub(crate) fn record_finalized(
        &self,
        height: u32,
        hash: block::Hash,
        snapshot: &ServingSnapshot,
    ) {
        if self.max_entries > 0 {
            self.finalized.insert(height, hash, snapshot);
        }
    }

    /// Returns the cached `TreeState` for `hash`, or runs `compute` under single-flight coalescing
    /// and caches the result when `compute` marks it cacheable (`Some(source)`).
    pub(crate) async fn get_or_compute<F, Fut>(
        &self,
        height: u32,
        hash: block::Hash,
        snapshot: &ServingSnapshot,
        compute: F,
    ) -> Result<Arc<proto::TreeState>, Status>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(proto::TreeState, Option<TreeStateSource>), Status>>,
    {
        if let Some(hit) = self.get_by_hash(&hash) {
            self.record_finalized(height, hash, snapshot);
            return Ok(hit);
        }
        if self.max_entries == 0 {
            return compute().await.map(|(state, _)| Arc::new(state));
        }
        self.metrics.miss();
        self.flights
            .run(hash, || async {
                if let Some(hit) = self.get_by_hash(&hash) {
                    self.record_finalized(height, hash, snapshot);
                    return Ok(hit);
                }
                let (state, source) = compute().await?;
                let state = Arc::new(state);
                if let Some(source) = source {
                    self.insert(height, hash, Arc::clone(&state), source, snapshot);
                }
                Ok(state)
            })
            .await
            .map_err(|_| {
                Status::unavailable("too many concurrent tree-state requests; retry shortly")
            })?
    }

    /// Inserts or updates `hash` in `by_hash`, returning any `(evicted, replaced)` entries so the
    /// caller drops their `Arc`s outside the write lock.
    fn insert_by_hash(
        &self,
        hash: block::Hash,
        state: Arc<proto::TreeState>,
        source: TreeStateSource,
    ) -> (Option<CachedTreeState>, Option<CachedTreeState>) {
        let mut map = self.write_by_hash();
        if let Some(existing) = map.get_mut(&hash) {
            if source == TreeStateSource::Backend && existing.source == TreeStateSource::Indexed {
                return (None, None);
            }
            let tick = self.next_tick();
            let next = CachedTreeState { state, source, last_used: AtomicU64::new(tick) };
            return (None, Some(mem::replace(existing, next)));
        }
        let evicted = (map.len() >= self.max_entries)
            .then(|| oldest_hash(&map))
            .flatten()
            .and_then(|oldest| map.remove(&oldest));
        let tick = self.next_tick();
        map.insert(hash, CachedTreeState { state, source, last_used: AtomicU64::new(tick) });
        (evicted, None)
    }

    fn next_tick(&self) -> u64 {
        self.next_tick.fetch_add(1, Ordering::Relaxed)
    }

    fn read_by_hash(&self) -> RwLockReadGuard<'_, HashMap<block::Hash, CachedTreeState>> {
        self.by_hash.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_by_hash(&self) -> RwLockWriteGuard<'_, HashMap<block::Hash, CachedTreeState>> {
        self.by_hash.write().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.read_by_hash().len()
    }
}

#[derive(Debug)]
struct CachedTreeState {
    state: Arc<proto::TreeState>,
    source: TreeStateSource,
    last_used: AtomicU64,
}

fn oldest_hash(map: &HashMap<block::Hash, CachedTreeState>) -> Option<block::Hash> {
    map.iter().min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed)).map(|(&h, _)| h)
}
