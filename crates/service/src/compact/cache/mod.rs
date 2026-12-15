//! Bounded, reorg-safe in-memory RPC caches and single-flight coalescing for
//! [`CompactService`](super::CompactService).

mod transaction;
mod tree_state;

use std::{
    collections::HashMap,
    future::Future,
    hash::Hash,
    num::NonZeroUsize,
    sync::{
        Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use lru::LruCache;
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, watch};
use zakura_chain::block as zblock;
use ztreamer_index::index::SEAL_DEPTH;
use ztreamer_sync::head::ServingSnapshot;

use super::work_limit::WORK_ADMISSION_TIMEOUT;

pub(crate) use self::{
    transaction::{BlockCheck, TransactionCache},
    tree_state::{TreeStateCache, TreeStateSource},
};

/// Default byte budget for the finalized mined transaction cache (64 MiB).
pub const DEFAULT_TX_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Default entry capacity for the `GetTreeState` / `GetLatestTreeState` response cache
/// (worst-case ~24–27 MiB when every entry carries active Sapling, Orchard, and Ironwood
/// frontiers).
pub const DEFAULT_TREE_STATE_CACHE_ENTRIES: usize = 4_096;

/// Maximum number of distinct concurrent leader computations per [`SingleFlight`] table.
/// Waiters joining an already-active key do not consume a permit.
const MAX_IN_FLIGHT_LEADERS: usize = 256;

/// Maximum number of distinct-key callers allowed to queue waiting for a leader slot before new
/// distinct misses fail fast with [`FlightSaturated`].
const MAX_WAITING_LEADERS: usize = 256;

/// Threshold above which an empty [`SingleFlight`] map shrinks its bucket capacity.
const SINGLE_FLIGHT_SHRINK_THRESHOLD: usize = 256;

/// Target capacity when shrinking an empty [`SingleFlight`] map after a burst.
const SINGLE_FLIGHT_SHRINK_CAPACITY: usize = 64;

/// The queue for a leader slot or a shared result is full or timed out.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FlightSaturated;

/// Size limits for the in-memory RPC caches of [`CompactService`](super::CompactService).
///
/// Setting a byte budget or entry count to `0` disables that cache.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CacheConfig {
    /// Byte budget for cached finalized mined transactions (`GetTransaction` and
    /// `GetTaddressTransactions`).
    pub tx_cache_bytes: usize,
    /// Maximum number of cached `TreeState` responses (`GetTreeState` and `GetLatestTreeState`).
    pub tree_state_entries: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            tx_cache_bytes: DEFAULT_TX_CACHE_BYTES,
            tree_state_entries: DEFAULT_TREE_STATE_CACHE_ENTRIES,
        }
    }
}

impl CacheConfig {
    /// Disables every optional in-memory RPC cache.
    pub const fn disabled() -> Self {
        Self { tx_cache_bytes: 0, tree_state_entries: 0 }
    }

    /// Sets the finalized mined transaction cache byte budget. `0` disables it.
    #[must_use]
    pub const fn with_tx_cache_bytes(mut self, bytes: usize) -> Self {
        self.tx_cache_bytes = bytes;
        self
    }

    /// Sets the maximum number of cached `TreeState` entries. `0` disables it.
    #[must_use]
    pub const fn with_tree_state_entries(mut self, entries: usize) -> Self {
        self.tree_state_entries = entries;
        self
    }
}

/// Bounded `height -> block::Hash` lookup table for finalized heights, invalidated monotonically
/// whenever `deep_reorg_epoch` advances.
#[derive(Debug)]
pub(crate) struct FinalizedHeights {
    deep_reorg_epoch: u64,
    heights: Option<LruCache<u32, zblock::Hash>>,
}

impl FinalizedHeights {
    pub(crate) fn new(capacity: usize) -> Self {
        Self { deep_reorg_epoch: 0, heights: NonZeroUsize::new(capacity).map(LruCache::new) }
    }

    pub(crate) fn get(&mut self, height: u32, snapshot: &ServingSnapshot) -> Option<zblock::Hash> {
        if !snapshot.ready || finalized_height(snapshot).is_none_or(|finalized| height > finalized)
        {
            return None;
        }
        let heights = self.heights.as_mut()?;
        if snapshot.deep_reorg_epoch < self.deep_reorg_epoch {
            return None;
        }
        if snapshot.deep_reorg_epoch > self.deep_reorg_epoch {
            heights.clear();
            self.deep_reorg_epoch = snapshot.deep_reorg_epoch;
            return None;
        }
        heights.get(&height).copied()
    }

    pub(crate) fn insert(&mut self, height: u32, hash: zblock::Hash, snapshot: &ServingSnapshot) {
        if !snapshot.ready || finalized_height(snapshot).is_none_or(|finalized| height > finalized)
        {
            return;
        }
        let Some(heights) = self.heights.as_mut() else {
            return;
        };
        if snapshot.deep_reorg_epoch < self.deep_reorg_epoch {
            return;
        }
        if snapshot.deep_reorg_epoch > self.deep_reorg_epoch {
            heights.clear();
            self.deep_reorg_epoch = snapshot.deep_reorg_epoch;
        }
        heights.put(height, hash);
    }
}

/// Cancel-safe single-flight coalescer keyed by `K`.
///
/// Concurrent callers for the same key share one in-flight future. Distinct concurrent leaders are
/// bounded by `max_leaders` and the queue waiting for a leader slot is bounded in both depth
/// (`max_waiters`) and wait duration (`admit_timeout`), so a flood of unique misses fails fast
/// instead of accumulating unbounded waiters. Callers joining an already-active key coalesce
/// in a separate bounded queue. If the leader is cancelled before finishing, its guard drops
/// the channel and removes the key so waiting callers wake up and retry.
#[derive(Debug)]
pub(crate) struct SingleFlight<K, V> {
    in_flight: Mutex<HashMap<K, watch::Receiver<Option<V>>>>,
    leaders: Semaphore,
    waiting: AtomicUsize,
    followers: Followers,
    max_waiters: usize,
    admit_timeout: Duration,
}

impl<K, V> Default for SingleFlight<K, V> {
    fn default() -> Self {
        Self::with_limits(MAX_IN_FLIGHT_LEADERS, MAX_WAITING_LEADERS, WORK_ADMISSION_TIMEOUT)
    }
}

impl<K, V> SingleFlight<K, V> {
    pub(crate) fn with_limits(
        max_leaders: usize,
        max_waiters: usize,
        admit_timeout: Duration,
    ) -> Self {
        Self {
            in_flight: Mutex::new(HashMap::new()),
            leaders: Semaphore::new(max_leaders),
            waiting: AtomicUsize::new(0),
            followers: Followers::default(),
            max_waiters,
            admit_timeout,
        }
    }

    async fn acquire_leader(&self) -> Result<SemaphorePermit<'_>, FlightSaturated> {
        match self.leaders.try_acquire() {
            Ok(permit) => return Ok(permit),
            Err(TryAcquireError::Closed) => return Err(FlightSaturated),
            Err(TryAcquireError::NoPermits) => {}
        }
        let _waiter =
            WaiterGuard::try_enter(&self.waiting, self.max_waiters).ok_or(FlightSaturated)?;
        tokio::time::timeout(self.admit_timeout, self.leaders.acquire())
            .await
            .map_err(|_| FlightSaturated)?
            .map_err(|_| FlightSaturated)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<K, watch::Receiver<Option<V>>>> {
        self.in_flight.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn remove_key(&self, key: &K)
    where
        K: Eq + Hash,
    {
        let mut map = self.lock();
        map.remove(key);
        if map.is_empty() && map.capacity() > SINGLE_FLIGHT_SHRINK_THRESHOLD {
            map.shrink_to(SINGLE_FLIGHT_SHRINK_CAPACITY);
        }
    }
}

impl<K, V> SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    /// Runs `work` as the single leader for `key`, or waits for an existing leader's outcome.
    ///
    /// Fails with [`FlightSaturated`] when all leader slots and waiter slots are full, or when
    /// waiting for a leader slot exceeds `admit_timeout`. If the leader is dropped before
    /// finishing, waiters retry by becoming the next leader.
    pub(crate) async fn run<F, Fut>(&self, key: K, work: F) -> Result<V, FlightSaturated>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = V>,
    {
        loop {
            let existing = self.lock().get(&key).cloned();
            if let Some(mut rx) = existing {
                if let Some(value) = self.followers.wait(wait_for_leader(&mut rx)).await? {
                    return Ok(value);
                }
                continue;
            }
            let permit = self.acquire_leader().await?;
            let role = {
                let mut map = self.lock();
                if let Some(rx) = map.get(&key) {
                    FlightRole::Waiter(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    map.insert(key.clone(), rx);
                    FlightRole::Leader(FlightGuard {
                        flights: self,
                        key: key.clone(),
                        tx: Some(tx),
                    })
                }
            };
            match role {
                FlightRole::Leader(mut guard) => {
                    let value = work().await;
                    drop(permit);
                    return Ok(guard.finish(value));
                }
                FlightRole::Waiter(mut rx) => {
                    drop(permit);
                    if let Some(value) = self.followers.wait(wait_for_leader(&mut rx)).await? {
                        return Ok(value);
                    }
                }
            }
        }
    }
}

/// Bound callers waiting for a shared result independently of active work and distinct misses.
#[derive(Debug, Default)]
pub(crate) struct Followers(AtomicUsize);

impl Followers {
    pub(crate) async fn wait<T>(
        &self,
        result: impl Future<Output = T>,
    ) -> Result<T, FlightSaturated> {
        let _waiter =
            WaiterGuard::try_enter(&self.0, MAX_WAITING_LEADERS).ok_or(FlightSaturated)?;
        tokio::time::timeout(WORK_ADMISSION_TIMEOUT, result).await.map_err(|_| FlightSaturated)
    }
}

struct WaiterGuard<'a> {
    counter: &'a AtomicUsize,
}

impl<'a> WaiterGuard<'a> {
    fn try_enter(counter: &'a AtomicUsize, limit: usize) -> Option<Self> {
        let mut current = counter.load(Ordering::Relaxed);
        while current < limit {
            match counter.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self { counter }),
                Err(observed) => current = observed,
            }
        }
        None
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

enum FlightRole<'a, K: Eq + Hash, V> {
    Leader(FlightGuard<'a, K, V>),
    Waiter(watch::Receiver<Option<V>>),
}

struct FlightGuard<'a, K: Eq + Hash, V> {
    flights: &'a SingleFlight<K, V>,
    key: K,
    tx: Option<watch::Sender<Option<V>>>,
}

impl<K: Eq + Hash, V: Clone> FlightGuard<'_, K, V> {
    fn finish(&mut self, value: V) -> V {
        self.flights.remove_key(&self.key);
        if let Some(tx) = self.tx.take()
            && tx.receiver_count() > 0
        {
            let _ = tx.send(Some(value.clone()));
        }
        value
    }
}

impl<K: Eq + Hash, V> Drop for FlightGuard<'_, K, V> {
    fn drop(&mut self) {
        if self.tx.is_some() {
            self.flights.remove_key(&self.key);
        }
    }
}

async fn wait_for_leader<V: Clone>(rx: &mut watch::Receiver<Option<V>>) -> Option<V> {
    loop {
        if let Some(value) = rx.borrow_and_update().clone() {
            return Some(value);
        }
        if rx.changed().await.is_err() {
            return None;
        }
    }
}

/// Returns the highest block height guaranteed to be finalized against ordinary reorgs in
/// `snapshot`, or `None` when the index has no durable tip yet.
///
/// Any reorg deeper than [`SEAL_DEPTH`] enters deep reorg recovery and increments
/// `deep_reorg_epoch`, invalidating finalized-height caches.
pub(crate) fn finalized_height(snapshot: &ServingSnapshot) -> Option<u32> {
    snapshot.durable_tip.and_then(|tip| tip.height.checked_sub(SEAL_DEPTH))
}

#[cfg(test)]
mod tests;
