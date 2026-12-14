//! Bounded LRU cache for formatted `GetTreeState` responses, keyed by immutable block hash.

use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use lru::LruCache;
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

/// Bounded cache of formatted `proto::TreeState` responses with single-flight miss coalescing.
///
/// Entries are keyed by `block::Hash` (immutable forever) and paired with a finalized
/// `height -> block::Hash` index so warm `GetTreeState(height)` requests return directly from RAM
/// without touching LMDB.
#[derive(Debug)]
pub(crate) struct TreeStateCache {
    enabled: bool,
    by_hash: Mutex<Option<LruCache<block::Hash, CachedTreeState>>>,
    finalized: Mutex<FinalizedHeights>,
    flights: SingleFlight<block::Hash, Result<Arc<proto::TreeState>, Status>>,
    metrics: CacheMetrics,
}

impl TreeStateCache {
    /// Creates an empty tree-state cache holding at most `max_entries`. `0` disables caching.
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            enabled: max_entries > 0,
            by_hash: Mutex::new(NonZeroUsize::new(max_entries).map(LruCache::new)),
            finalized: Mutex::new(FinalizedHeights::new(max_entries)),
            flights: SingleFlight::default(),
            metrics: CacheMetrics::new("tree_state"),
        }
    }

    /// Returns the cached `TreeState` for `hash`, if present.
    pub(crate) fn get_by_hash(&self, hash: &block::Hash) -> Option<Arc<proto::TreeState>> {
        if !self.enabled {
            return None;
        }
        let hit = self.lock_by_hash().as_mut()?.get(hash).map(|entry| Arc::clone(&entry.state));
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
        if !self.enabled {
            return None;
        }
        let hash = self.lock_finalized().get(height, snapshot)?;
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
        if !self.enabled {
            return;
        }
        let evicted = {
            let mut by_hash = self.lock_by_hash();
            let Some(cache) = by_hash.as_mut() else {
                return;
            };
            if source == TreeStateSource::Backend
                && cache
                    .peek(&hash)
                    .is_some_and(|existing| existing.source == TreeStateSource::Indexed)
            {
                None
            } else {
                let had_key = cache.contains(&hash);
                let prev = cache.put(hash, CachedTreeState { state, source });
                (!had_key).then_some(prev).flatten()
            }
        };
        if evicted.is_some() {
            self.metrics.evictions(1);
        }
        drop(evicted);
        self.lock_finalized().insert(height, hash, snapshot);
    }

    /// Records a finalized `height -> hash` mapping for an already-cached `TreeState`.
    pub(crate) fn record_finalized(
        &self,
        height: u32,
        hash: block::Hash,
        snapshot: &ServingSnapshot,
    ) {
        if self.enabled {
            self.lock_finalized().insert(height, hash, snapshot);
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
        if !self.enabled {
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

    fn lock_by_hash(&self) -> MutexGuard<'_, Option<LruCache<block::Hash, CachedTreeState>>> {
        self.by_hash.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_finalized(&self) -> MutexGuard<'_, FinalizedHeights> {
        self.finalized.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone, Debug)]
struct CachedTreeState {
    state: Arc<proto::TreeState>,
    source: TreeStateSource,
}
