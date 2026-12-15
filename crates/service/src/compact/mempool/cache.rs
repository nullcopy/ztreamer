//! Shared, single-flight mempool snapshot source for [`CompactService`](super::CompactService).
//!
//! All mempool streams (`GetMempoolStream`), compact mempool snapshots (`GetMempoolTx`), and
//! mined-miss lookups (`GetTransaction`) read from one [`MempoolCache`] shared across every clone
//! of a service. At most one backend `mempool_transactions` call is in flight at a time, driven by
//! an on-demand [`MempoolDriver`] task that runs only while subscribers or refresh requests exist.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::{
    sync::{Notify, watch},
    time::Instant,
};
use tonic::Status;
use tracing::{Instrument as _, Span, field::Empty};
use zakura_chain::{serialization::ZcashSerialize as _, transaction};
use ztreamer_backend::StateBackend;
use ztreamer_index::index::BlockId;
use ztreamer_sync::head::ServingSnapshot;

/// How often the shared refresh loop polls the backend while at least one mempool stream is
/// subscribed.
pub(crate) const MEMPOOL_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum age of a cached mempool snapshot for point lookups (`GetTransaction` misses and
/// `GetMempoolTx`) and newly opened streams at the same visible tip.
///
/// Set to twice [`MEMPOOL_REFRESH_INTERVAL`] so active streams keep point lookups warm across
/// normal backend latency without racing the 1-second refresh boundary, while bounding staleness
/// when idle to 2 seconds.
pub(crate) const MEMPOOL_SNAPSHOT_TTL: Duration = Duration::from_secs(2);

/// Shared single-flight mempool snapshot cache and subscription hub.
pub(crate) struct MempoolCache {
    heads: Arc<watch::Receiver<ServingSnapshot>>,
    backend: Arc<dyn StateBackend>,
    refresh_interval: Duration,
    snapshot_ttl: Duration,
    updates: watch::Sender<MempoolUpdate>,
    wake: Arc<Notify>,
    state: Mutex<CacheState>,
}

impl std::fmt::Debug for MempoolCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.lock_state();
        f.debug_struct("MempoolCache")
            .field("refresh_interval", &self.refresh_interval)
            .field("snapshot_ttl", &self.snapshot_ttl)
            .field("generation", &state.generation)
            .field("stream_subscribers", &state.stream_subscribers)
            .field("driver_running", &state.driver_running)
            .finish_non_exhaustive()
    }
}

impl MempoolCache {
    /// Creates an empty cache backed by `backend` with the default cadence and staleness policy.
    pub(crate) fn new(
        backend: Arc<dyn StateBackend>,
        heads: Arc<watch::Receiver<ServingSnapshot>>,
    ) -> Self {
        let (updates, _) = watch::channel(MempoolUpdate::Empty);
        Self {
            backend,
            heads,
            refresh_interval: MEMPOOL_REFRESH_INTERVAL,
            snapshot_ttl: MEMPOOL_SNAPSHOT_TTL,
            updates,
            wake: Arc::new(Notify::new()),
            state: Mutex::new(CacheState::default()),
        }
    }

    /// Returns a fresh snapshot for the current tip, reusing the cached snapshot or recent refresh
    /// error when fresh, or joining a single-flight refresh otherwise.
    pub(crate) async fn snapshot(self: &Arc<Self>) -> Result<Arc<MempoolSnapshot>, Status> {
        let (mut rx, target_gen, spawn, visible_tip) = {
            let mut state = self.lock_state();
            // Read the target under the same lock that serializes changes to it.
            let visible_tip = self.heads.borrow().visible_tip;
            if let Some(cached) = state.latest.as_ref().and_then(|cached| {
                cached.fresh_for(visible_tip, self.snapshot_ttl, self.refresh_interval)
            }) {
                return cached;
            }
            state.visible_tip = visible_tip;
            if state.in_flight_tip != Some(visible_tip) {
                state.refresh_requested = true;
                self.wake.notify_one();
            }
            let target_gen = state.generation;
            let rx = self.updates.subscribe();
            let spawn = !state.driver_running;
            state.driver_running = true;
            (rx, target_gen, spawn, visible_tip)
        };
        if spawn {
            self.spawn_driver();
        }
        wait_for_generation(self, &mut rx, target_gen, visible_tip).await
    }

    /// Subscribes a mempool stream for `visible_tip` and returns the initial snapshot along with a
    /// [`MempoolSubscription`] that receives subsequent refreshes until dropped.
    pub(crate) async fn subscribe(
        self: &Arc<Self>,
        visible_tip: Option<BlockId>,
    ) -> Result<(Arc<MempoolSnapshot>, MempoolSubscription), Status> {
        let (mut subscription, initial, target_gen, spawn) = {
            let mut state = self.lock_state();
            // A delayed opener must not redirect a newer subscription, even on a cache hit.
            // Compare the full block ID because a reorg can preserve or lower the height.
            if self.heads.borrow().visible_tip != visible_tip {
                return Err(Status::unavailable("mempool subscription superseded by a new tip"));
            }
            let initial = match state.latest.as_ref().and_then(|cached| {
                cached.fresh_for(visible_tip, self.snapshot_ttl, self.refresh_interval)
            }) {
                Some(Err(status)) => return Err(status),
                Some(Ok(snapshot)) => Some(snapshot),
                None => None,
            };
            state.visible_tip = visible_tip;
            state.stream_subscribers += 1;
            let rx = self.updates.subscribe();
            let target_gen = state.generation;
            if initial.is_none() && state.in_flight_tip != Some(visible_tip) {
                state.refresh_requested = true;
                self.wake.notify_one();
            }
            let spawn = !state.driver_running;
            state.driver_running = true;
            let subscription = MempoolSubscription { cache: Arc::clone(self), rx, visible_tip };
            (subscription, initial, target_gen, spawn)
        };
        if spawn {
            self.spawn_driver();
        }
        let snapshot = match initial {
            Some(snapshot) => snapshot,
            None => subscription.next_snapshot(target_gen).await?,
        };
        Ok((snapshot, subscription))
    }

    /// Spawns the single shared [`MempoolDriver`] task without inheriting a caller request span.
    fn spawn_driver(self: &Arc<Self>) {
        let driver = MempoolDriver { cache: Arc::clone(self) };
        tokio::spawn(driver.run().instrument(Span::none()));
    }

    fn lock_state(&self) -> MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    pub(crate) fn is_driver_running(&self) -> bool {
        self.lock_state().driver_running
    }
}

/// An immutable point-in-time snapshot of the node's mempool, shared across all streams and
/// transaction lookups behind an [`Arc`].
#[derive(Debug)]
pub(crate) struct MempoolSnapshot {
    /// Monotonically increasing refresh sequence number.
    pub(crate) generation: u64,
    /// The visible chain tip observed when this refresh started.
    pub(crate) visible_tip: Option<BlockId>,
    /// When this snapshot completed.
    pub(crate) fetched_at: Instant,
    /// Mempool transactions in backend order.
    pub(crate) transactions: Vec<MempoolEntry>,
    /// First index in [`Self::transactions`] for each mined txid, for O(1) lookups.
    by_txid: HashMap<transaction::Hash, usize>,
}

impl MempoolSnapshot {
    /// Returns the raw serialized bytes of `txid` if it is present in this snapshot.
    pub(crate) fn get(&self, txid: &transaction::Hash) -> Option<&[u8]> {
        self.by_txid.get(txid).map(|&index| self.transactions[index].raw.as_slice())
    }

    fn is_fresh(&self, visible_tip: Option<BlockId>, ttl: Duration) -> bool {
        self.visible_tip == visible_tip && self.fetched_at.elapsed() < ttl
    }
}

/// One transaction in a [`MempoolSnapshot`], serialized once for all consumers.
#[derive(Debug)]
pub(crate) struct MempoolEntry {
    pub(crate) id: transaction::UnminedTxId,
    pub(crate) txid: transaction::Hash,
    pub(crate) raw: Vec<u8>,
}

/// Active stream subscription to [`MempoolCache`] refreshes.
///
/// Dropping this handle immediately decrements the subscriber count and wakes the shared refresh
/// driver so it exits once no streams remain.
#[derive(Debug)]
pub(crate) struct MempoolSubscription {
    cache: Arc<MempoolCache>,
    rx: watch::Receiver<MempoolUpdate>,
    visible_tip: Option<BlockId>,
}

impl MempoolSubscription {
    /// Waits for the next refresh result after `after_generation`. Cancel-safe.
    pub(crate) async fn next_snapshot(
        &mut self,
        after_generation: u64,
    ) -> Result<Arc<MempoolSnapshot>, Status> {
        wait_for_generation(&self.cache, &mut self.rx, after_generation, self.visible_tip).await
    }
}

impl Drop for MempoolSubscription {
    fn drop(&mut self) {
        let mut state = self.cache.lock_state();
        state.stream_subscribers = state.stream_subscribers.saturating_sub(1);
        if state.stream_subscribers == 0 {
            self.cache.wake.notify_one();
        }
    }
}

/// On-demand background refresh task owned by [`MempoolCache`].
///
/// The loop carries no span; each refresh iteration runs in its own `mempool.refresh` root span.
struct MempoolDriver {
    cache: Arc<MempoolCache>,
}

impl MempoolDriver {
    /// Returns the spawnable future that drives mempool refreshes until no subscribers or pending
    /// refresh requests remain.
    async fn run(self) {
        let mut guard = DriverGuard::new(&self.cache);
        let wake = Arc::clone(&self.cache.wake);
        loop {
            let action = {
                let mut state = self.cache.lock_state();
                if state.refresh_requested {
                    let tip = state.visible_tip;
                    state.refresh_requested = false;
                    state.in_flight_tip = Some(tip);
                    DriverAction::Refresh(tip)
                } else if state.stream_subscribers == 0 {
                    state.driver_running = false;
                    guard.disarm();
                    return;
                } else {
                    let remaining = state.last_attempt.map_or(Duration::ZERO, |last| {
                        self.cache.refresh_interval.saturating_sub(last.elapsed())
                    });
                    if remaining.is_zero() {
                        let tip = state.visible_tip;
                        state.in_flight_tip = Some(tip);
                        DriverAction::Refresh(tip)
                    } else {
                        DriverAction::Sleep(remaining)
                    }
                }
            };

            match action {
                DriverAction::Sleep(delay) => {
                    tokio::select! {
                        biased;
                        () = wake.notified() => {}
                        () = tokio::time::sleep(delay) => {}
                    }
                }
                DriverAction::Refresh(tip) => {
                    self.refresh_once(tip).await;
                }
            }
        }
    }

    /// Runs one backend mempool snapshot fetch inside its own `mempool.refresh` root span and
    /// publishes the result to all waiters and subscribers.
    async fn refresh_once(&self, visible_tip: Option<BlockId>) {
        let span = tracing::info_span!(
            parent: None,
            "mempool.refresh",
            tip_height = visible_tip.map(|tip| tip.height),
            transactions = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let result = fetch_and_build(&self.cache.backend)
            .instrument(span.clone())
            .await
            .inspect(|(entries, _)| {
                span.record("transactions", entries.len());
            })
            .inspect_err(|status| {
                span.record("otel.status_code", "ERROR");
                span.record("otel.status_description", status.message());
            });

        let now = Instant::now();
        let mut state = self.cache.lock_state();
        state.in_flight_tip = None;
        state.generation += 1;
        state.last_attempt = Some(now);
        let generation = state.generation;
        let update = match result {
            Ok((transactions, by_txid)) => {
                let snapshot = Arc::new(MempoolSnapshot {
                    generation,
                    visible_tip,
                    fetched_at: now,
                    transactions,
                    by_txid,
                });
                state.latest = Some(CachedOutcome::Snapshot(Arc::clone(&snapshot)));
                MempoolUpdate::Snapshot(snapshot)
            }
            Err(status) => {
                let error = RefreshError::from_status(generation, status);
                state.latest = Some(CachedOutcome::Error(CachedError {
                    visible_tip,
                    failed_at: now,
                    error: error.clone(),
                }));
                MempoolUpdate::Error(visible_tip, error)
            }
        };
        self.cache.updates.send_replace(update);
    }
}

#[derive(Debug, Default)]
struct CacheState {
    latest: Option<CachedOutcome>,
    stream_subscribers: usize,
    driver_running: bool,
    refresh_requested: bool,
    in_flight_tip: Option<Option<BlockId>>,
    generation: u64,
    visible_tip: Option<BlockId>,
    last_attempt: Option<Instant>,
}

#[derive(Debug)]
enum CachedOutcome {
    Snapshot(Arc<MempoolSnapshot>),
    Error(CachedError),
}

impl CachedOutcome {
    fn fresh_for(
        &self,
        visible_tip: Option<BlockId>,
        snapshot_ttl: Duration,
        error_ttl: Duration,
    ) -> Option<Result<Arc<MempoolSnapshot>, Status>> {
        match self {
            Self::Snapshot(snapshot) if snapshot.is_fresh(visible_tip, snapshot_ttl) => {
                Some(Ok(Arc::clone(snapshot)))
            }
            Self::Error(cached) if cached.is_fresh(visible_tip, error_ttl) => {
                Some(Err(cached.error.to_status()))
            }
            _ => None,
        }
    }
}

#[derive(Debug)]
struct CachedError {
    visible_tip: Option<BlockId>,
    failed_at: Instant,
    error: RefreshError,
}

impl CachedError {
    fn is_fresh(&self, visible_tip: Option<BlockId>, ttl: Duration) -> bool {
        self.visible_tip == visible_tip && self.failed_at.elapsed() < ttl
    }
}

enum DriverAction {
    Sleep(Duration),
    Refresh(Option<BlockId>),
}

/// Clears `driver_running` and `in_flight_tip` if [`MempoolDriver::run`] unwinds or is aborted.
struct DriverGuard<'a> {
    cache: &'a MempoolCache,
    armed: bool,
}

impl<'a> DriverGuard<'a> {
    const fn new(cache: &'a MempoolCache) -> Self {
        Self { cache, armed: true }
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DriverGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.cache.lock_state();
            state.in_flight_tip = None;
            state.driver_running = false;
        }
    }
}

#[derive(Clone, Debug)]
enum MempoolUpdate {
    Empty,
    Snapshot(Arc<MempoolSnapshot>),
    Error(Option<BlockId>, RefreshError),
}

#[derive(Clone, Debug)]
struct RefreshError {
    generation: u64,
    code: tonic::Code,
    message: Arc<str>,
}

impl RefreshError {
    fn from_status(generation: u64, status: Status) -> Self {
        Self { generation, code: status.code(), message: status.message().into() }
    }

    fn to_status(&self) -> Status {
        Status::new(self.code, self.message.as_ref())
    }
}

async fn wait_for_generation(
    cache: &MempoolCache,
    rx: &mut watch::Receiver<MempoolUpdate>,
    after_generation: u64,
    visible_tip: Option<BlockId>,
) -> Result<Arc<MempoolSnapshot>, Status> {
    loop {
        // The driver can still be finishing a refresh for the previous tip.
        // Release the watch borrow before taking the driver's state lock.
        let other_tip = match &*rx.borrow_and_update() {
            MempoolUpdate::Snapshot(snapshot) if snapshot.generation > after_generation => {
                if snapshot.visible_tip == visible_tip {
                    return Ok(Arc::clone(snapshot));
                }
                true
            }
            MempoolUpdate::Error(tip, error) if error.generation > after_generation => {
                if *tip == visible_tip {
                    return Err(error.to_status());
                }
                true
            }
            _ => false,
        };
        if other_tip && cache.lock_state().visible_tip != visible_tip {
            return Err(Status::unavailable("mempool refresh superseded by a new tip"));
        }
        if rx.changed().await.is_err() {
            return Err(Status::unavailable("mempool snapshot source stopped"));
        }
    }
}

async fn fetch_and_build(
    backend: &Arc<dyn StateBackend>,
) -> Result<(Vec<MempoolEntry>, HashMap<transaction::Hash, usize>), Status> {
    let transactions = backend.mempool_transactions().await.map_err(Status::from)?;
    if transactions.is_empty() {
        return Ok((Vec::new(), HashMap::new()));
    }
    let span = Span::current();
    tokio::task::spawn_blocking(move || span.in_scope(|| build_entries(transactions)))
        .await
        .map_err(|error| Status::internal(format!("mempool snapshot build failed: {error}")))?
}

fn build_entries(
    transactions: Vec<transaction::UnminedTx>,
) -> Result<(Vec<MempoolEntry>, HashMap<transaction::Hash, usize>), Status> {
    let mut entries = Vec::with_capacity(transactions.len());
    let mut by_txid = HashMap::with_capacity(transactions.len());
    for transaction in transactions {
        let id = transaction.id();
        let txid = id.mined_id();
        let raw = transaction
            .transaction()
            .zcash_serialize_to_vec()
            .map_err(|error| Status::internal(error.to_string()))?;
        let index = entries.len();
        entries.push(MempoolEntry { id, txid, raw });
        by_txid.entry(txid).or_insert(index);
    }
    Ok((entries, by_txid))
}
