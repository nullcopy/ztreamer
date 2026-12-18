//! Byte-budgeted LRU cache for finalized consensus-serialized mined transactions.
//!
//! Only transactions at or below `durable_tip - SEAL_DEPTH` are cached. Finalized transactions
//! cannot be orphaned by ordinary reorgs or stale head sources, so validity depends only on
//! `snapshot.ready` and `snapshot.deep_reorg_epoch`.

use std::{
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use lru::LruCache;
use tonic::Status;
use zakura_chain::{block, transaction};
use ztreamer_backend::RawMinedTransaction;
use ztreamer_index::index::BlockId;
use ztreamer_protocol::proto;
use ztreamer_sync::head::ServingSnapshot;

use super::{SingleFlight, finalized_height};
use crate::metrics::CacheMetrics;

/// Per-entry overhead estimate (32-byte key + hash bucket + LRU node pointers + `Arc` header +
/// [`CachedTransaction`] fields) for logical byte accounting.
const ENTRY_OVERHEAD_BYTES: usize = 256;

/// Byte-budgeted LRU cache of finalized consensus-serialized mined transactions with
/// snapshot-scoped single-flight miss coalescing.
///
/// Cache hits return directly from RAM without acquiring miss admission (matching the tree-state
/// cache policy); distinct concurrent misses are bounded by [`SingleFlight`]. Backed by
/// [`LruCache`] for O(1) eviction under large multi-victim inserts and hashbrown's randomly-seeded
/// default hasher against txid-grinding collisions.
#[derive(Debug)]
pub(crate) struct TransactionCache {
    max_bytes: usize,
    entries: Mutex<TxLru>,
    flights: SingleFlight<TxFlightKey, TxFlightValue>,
    metrics: CacheMetrics,
}

impl TransactionCache {
    /// Creates an empty transaction cache bounded to `max_bytes`. Passing `0` disables LRU
    /// storage while preserving bounded single-flight miss coalescing.
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            entries: Mutex::new(TxLru { map: LruCache::unbounded(), bytes: 0 }),
            flights: SingleFlight::default(),
            metrics: CacheMetrics::new("tx"),
        }
    }

    /// Returns a cached finalized transaction if it is valid for `snapshot`.
    #[cfg(test)]
    pub(crate) fn get(
        &self,
        hash: &transaction::Hash,
        snapshot: &ServingSnapshot,
    ) -> Option<proto::RawTransaction> {
        self.get_arc(hash, snapshot).map(|(data, height)| proto::RawTransaction {
            data: data.to_vec(),
            height: u64::from(height),
        })
    }

    /// Looks up `hash` in the cache, or runs `fetch` under snapshot-scoped single-flight
    /// coalescing on a miss, caching answers whose height was already finalized before `fetch`
    /// began, whose `deep_reorg_epoch` remained unchanged across the fetch, and whose `block_hash`
    /// (when supplied by the backend) matches the canonical index block at that height.
    ///
    /// Cache hits bypass miss admission. Fails with `UNAVAILABLE` during deep reorg recovery
    /// (`!snapshot.ready`), if recovery occurs mid-fetch, if the backend's block hash conflicts
    /// with the canonical index, or when distinct-key single-flight miss admission is saturated.
    pub(crate) async fn get_or_fetch<S, F, Fut, V, VFut>(
        &self,
        hash: transaction::Hash,
        current_snapshot: S,
        fetch: F,
        verify_block: V,
    ) -> Result<Option<proto::RawTransaction>, Status>
    where
        S: Fn() -> ServingSnapshot,
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Option<RawMinedTransaction>, Status>>,
        V: Fn(u32, block::Hash) -> VFut,
        VFut: Future<Output = BlockCheck>,
    {
        let mut retried = false;
        loop {
            let snapshot = current_snapshot();
            if !snapshot.ready {
                return Err(Status::unavailable("deep reorg recovery is active"));
            }
            if let Some((data, height)) = self.get_arc(&hash, &snapshot) {
                self.metrics.hit();
                return Ok(Some(proto::RawTransaction {
                    data: data.to_vec(),
                    height: u64::from(height),
                }));
            }
            if !retried && self.max_bytes > 0 {
                self.metrics.miss();
            }
            let flight_key = TxFlightKey::new(hash, &snapshot);
            let outcome = self
                .flights
                .run(flight_key, || {
                    self.fetch_and_maybe_cache(
                        hash,
                        &snapshot,
                        &current_snapshot,
                        &fetch,
                        &verify_block,
                    )
                })
                .await
                .map_err(|_| {
                    Status::unavailable("too many concurrent transaction requests; retry shortly")
                })??;
            match outcome {
                Some((data, height)) => {
                    return Ok(Some(proto::RawTransaction {
                        data: data.to_vec(),
                        height: u64::from(height),
                    }));
                }
                None => {
                    // Retry once if a new tip or deep recovery landed during a negative fetch
                    // (for example a mempool-to-mined transition).
                    let after = current_snapshot();
                    let chain_moved = after.visible_tip != snapshot.visible_tip
                        || after.deep_reorg_epoch != snapshot.deep_reorg_epoch;
                    if !retried && chain_moved {
                        retried = true;
                        continue;
                    }
                    return Ok(None);
                }
            }
        }
    }

    async fn fetch_and_maybe_cache<S, F, Fut, V, VFut>(
        &self,
        hash: transaction::Hash,
        snapshot: &ServingSnapshot,
        current_snapshot: &S,
        fetch: &F,
        verify_block: &V,
    ) -> TxFlightValue
    where
        S: Fn() -> ServingSnapshot,
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Option<RawMinedTransaction>, Status>>,
        V: Fn(u32, block::Hash) -> VFut,
        VFut: Future<Output = BlockCheck>,
    {
        if let Some(hit) = self.get_arc(&hash, snapshot) {
            return Ok(Some(hit));
        }
        let fetched = fetch().await?;
        let post_snapshot = current_snapshot();
        if !post_snapshot.ready || post_snapshot.deep_reorg_epoch != snapshot.deep_reorg_epoch {
            return Err(Status::unavailable("chain reorganized while fetching transaction; retry"));
        }
        let Some(raw) = fetched else {
            return Ok(None);
        };
        let data: Arc<[u8]> = raw.data.into();
        let height = raw.height.0;
        let pre_finalized = finalized_height(snapshot).is_some_and(|finalized| height <= finalized);
        if pre_finalized {
            let cacheable = match raw.block_hash {
                Some(block_hash) => match verify_block(height, block_hash).await {
                    BlockCheck::Canonical => true,
                    BlockCheck::Mismatch => {
                        return Err(Status::unavailable(
                            "transaction block hash does not match indexed canonical chain",
                        ));
                    }
                    BlockCheck::Unknown => false,
                },
                None => true,
            };
            let final_snapshot = current_snapshot();
            if !final_snapshot.ready || final_snapshot.deep_reorg_epoch != snapshot.deep_reorg_epoch
            {
                return Err(Status::unavailable(
                    "chain reorganized while fetching transaction; retry",
                ));
            }
            if cacheable {
                self.insert_entry(
                    hash,
                    CachedTransaction {
                        data: Arc::clone(&data),
                        height,
                        deep_reorg_epoch: snapshot.deep_reorg_epoch,
                    },
                );
            }
        }
        Ok(Some((data, height)))
    }

    fn get_arc(
        &self,
        hash: &transaction::Hash,
        snapshot: &ServingSnapshot,
    ) -> Option<(Arc<[u8]>, u32)> {
        if self.max_bytes == 0 || !snapshot.ready {
            return None;
        }
        let entry = {
            let mut lru = self.lock();
            lru.map.get(hash).cloned()?
        };
        if entry.deep_reorg_epoch == snapshot.deep_reorg_epoch {
            return Some((Arc::clone(&entry.data), entry.height));
        }
        // Only evict entries from strictly older deep-reorg epochs; a reader holding a stale
        // snapshot must miss without evicting a fresh entry.
        if entry.deep_reorg_epoch < snapshot.deep_reorg_epoch {
            let evicted = {
                let mut lru = self.lock();
                if lru.map.peek(hash).is_some_and(|current| Arc::ptr_eq(current, &entry)) {
                    lru.map.pop(hash).inspect(|removed| {
                        lru.bytes = lru.bytes.saturating_sub(removed.accounted_bytes());
                        self.metrics.set_bytes(lru.bytes);
                        self.metrics.evictions(1);
                    })
                } else {
                    None
                }
            };
            drop(evicted);
        }
        None
    }

    fn insert_entry(&self, hash: transaction::Hash, entry: CachedTransaction) {
        if self.max_bytes == 0 {
            return;
        }
        let cost = entry.accounted_bytes();
        if cost > self.max_bytes {
            return;
        }
        let entry = Arc::new(entry);
        let mut dropped = Vec::new();
        let (total_bytes, evictions) = {
            let mut lru = self.lock();
            if lru
                .map
                .peek(&hash)
                .is_some_and(|existing| entry.deep_reorg_epoch < existing.deep_reorg_epoch)
            {
                return;
            }
            if let Some(previous) = lru.map.pop(&hash) {
                lru.bytes = lru.bytes.saturating_sub(previous.accounted_bytes());
                dropped.push(previous);
            }
            let mut evictions = 0u64;
            while lru.bytes.saturating_add(cost) > self.max_bytes {
                let Some((_, evicted)) = lru.map.pop_lru() else {
                    break;
                };
                lru.bytes = lru.bytes.saturating_sub(evicted.accounted_bytes());
                evictions += 1;
                dropped.push(evicted);
            }
            lru.bytes = lru.bytes.saturating_add(cost);
            lru.map.put(hash, entry);
            (lru.bytes, evictions)
        };
        drop(dropped);
        self.metrics.set_bytes(total_bytes);
        self.metrics.evictions(evictions);
    }

    fn lock(&self) -> MutexGuard<'_, TxLru> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().map.len()
    }

    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.lock().bytes
    }
}

/// Outcome of verifying a backend-supplied block hash against the canonical LMDB index.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BlockCheck {
    /// The indexed block header at the reported height has the exact same hash.
    Canonical,
    /// The indexed block header at the reported height has a different hash.
    Mismatch,
    /// The index could not be read; do not cache.
    Unknown,
}

type TxFlightValue = Result<Option<(Arc<[u8]>, u32)>, Status>;

#[derive(Debug)]
struct TxLru {
    /// Randomly-seeded `hashbrown` default hasher (`foldhash`) with O(1) `pop_lru`.
    map: LruCache<transaction::Hash, Arc<CachedTransaction>>,
    bytes: usize,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct TxFlightKey {
    hash: transaction::Hash,
    visible_tip: Option<BlockId>,
    deep_reorg_epoch: u64,
}

impl TxFlightKey {
    const fn new(hash: transaction::Hash, snapshot: &ServingSnapshot) -> Self {
        Self {
            hash,
            visible_tip: snapshot.visible_tip,
            deep_reorg_epoch: snapshot.deep_reorg_epoch,
        }
    }
}

#[derive(Debug)]
struct CachedTransaction {
    data: Arc<[u8]>,
    height: u32,
    deep_reorg_epoch: u64,
}

impl CachedTransaction {
    fn accounted_bytes(&self) -> usize {
        self.data.len().saturating_add(ENTRY_OVERHEAD_BYTES)
    }
}
