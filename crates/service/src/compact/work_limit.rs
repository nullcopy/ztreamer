//! Server-wide admission control for [`CompactService`](super::CompactService) work classes.
//!
//! Each work class bounds how many requests of that kind run at a time across all connections and
//! clones of a service, and caps queued waiters per class so saturated classes do not
//! retain unbounded request memory. Queued requests wait up to [`WORK_ADMISSION_TIMEOUT`] for a
//! slot in their class before failing with `UNAVAILABLE`; excess callers fail immediately with
//! `UNAVAILABLE`.

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError},
    task::JoinHandle,
    time::Instant,
};
use tonic::Status;
use tracing::{Instrument as _, Span, field::Empty};

use crate::metrics::WorkLimitMetrics;

/// The default number of block-range streams (`GetBlockRange` and `GetBlockRangeNullifiers`) that
/// run at a time. Streams hold a slot across chunk reads and transport backpressure; 16 bounds
/// concurrent LMDB scans and optional per-block transparent fetches. `lightwalletd` defaults
/// `--max-concurrent-blockrange` to 200.
pub const DEFAULT_MAX_CONCURRENT_RANGES: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// The default number of `GetMempoolTx` requests that run at a time. Each one-shot request
/// fetches and compacts the current mempool snapshot; 32 leaves headroom for bursty wallet polls
/// while capping concurrent blocking conversions and backend reads.
pub const DEFAULT_MAX_CONCURRENT_MEMPOOL: NonZeroUsize = NonZeroUsize::new(32).unwrap();

/// The default number of `GetMempoolStream` streams that run at a time. A mempool stream stays
/// open until the next block (~75 s on mainnet). Once streams subscribe to a shared backend
/// snapshot (`watch` channel), each extra stream costs roughly one subscriber, so 1024 leaves
/// headroom for public servers while still bounding per-stream task and memory count.
pub const DEFAULT_MAX_CONCURRENT_MEMPOOL_STREAMS: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// The default limit on simultaneous address queries. A separate pool with the same limit
/// bounds history producers so a slow reader cannot occupy a query slot during delivery.
pub const DEFAULT_MAX_CONCURRENT_ADDRESS: NonZeroUsize = NonZeroUsize::new(32).unwrap();

/// The default number of concurrent tree-state and subtree-root requests that need work.
/// An in-memory answer bypasses this limit. LMDB lookups, frontier decodes and remote
/// requests hold a slot until the work ends.
pub const DEFAULT_MAX_CONCURRENT_TREE_STATE: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// The default number of unary block lookups (`GetBlock` and `GetBlockNullifiers`) that run at a
/// time. Single-block lookups are short-lived compared to range streams, so 64 avoids throttling
/// normal bursts while bounding blocking-pool reads and above-tip node fetches.
pub const DEFAULT_MAX_CONCURRENT_UNARY_BLOCK: NonZeroUsize = NonZeroUsize::new(64).unwrap();

/// The default number of `SendTransaction` requests that run at a time. Each submission carries up
/// to 2 MB, deserializes the transaction, and invokes node validation; 16 bounds in-flight payload
/// memory and submission pressure.
pub const DEFAULT_MAX_CONCURRENT_SEND_TRANSACTION: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// How long a request waits for a slot in its work class before it fails with `UNAVAILABLE`, as in
/// `lightwalletd`. The deadline or the cancel of the client ends the wait sooner: tonic drops the
/// future of the request.
pub const WORK_ADMISSION_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a block-range request waits for a slot before it fails with `UNAVAILABLE`. Equal to
/// [`WORK_ADMISSION_TIMEOUT`].
pub const RANGE_ADMISSION_TIMEOUT: Duration = WORK_ADMISSION_TIMEOUT;

/// Minimum interval between `warn!` logs for admission timeouts of one work class, so a request
/// flood does not flood the logs while the rejection counter tracks every refusal.
const REJECTION_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Sentinel value in [`Slots::last_warn_ms`] indicating no timeout warning has been logged yet.
const NEVER_WARNED: u64 = u64::MAX;

/// The slots of one work class, shared by the clones of a service. With no limit, each request
/// runs at once.
#[derive(Clone, Debug)]
pub(crate) struct WorkLimit {
    class: WorkClass,
    slots: Option<Slots>,
    metrics: WorkLimitMetrics,
}

impl WorkLimit {
    /// At most `limit` concurrent requests of `class`, or no limit for `None`.
    pub(crate) fn new(class: WorkClass, limit: Option<NonZeroUsize>) -> Self {
        let slots = limit.map(|limit| Slots::new(limit, class.max_waiters(limit)));
        let metrics = WorkLimitMetrics::new(class.label());
        Self { class, slots, metrics }
    }

    /// Waits up to [`WORK_ADMISSION_TIMEOUT`] for a slot, bounding queued waiters to the class
    /// limit so saturated classes fail fast instead of retaining unbounded request memory. The
    /// caller holds the returned [`WorkPermit`] until its work ends (or response stream drops for
    /// streaming work). Use [`WorkPermit::backend`] for node calls that start blocking jobs.
    /// Returns an unlimited permit when there is no limit.
    pub(crate) async fn admit(&self) -> Result<WorkPermit, Status> {
        let Some(slots) = &self.slots else {
            return Ok(WorkPermit::unlimited());
        };
        match Arc::clone(&slots.semaphore).try_acquire_owned() {
            Ok(permit) => return Ok(WorkPermit::limited(permit)),
            Err(TryAcquireError::Closed) => return Err(self.reject_closed()),
            Err(TryAcquireError::NoPermits) => {}
        }

        let span = tracing::debug_span!(
            "work.admit",
            work_class = self.class.label(),
            limit = slots.limit.get(),
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        async {
            let _waiter = match Arc::clone(&slots.waiters).try_acquire_owned() {
                Ok(waiter) => waiter,
                Err(TryAcquireError::Closed) => {
                    Span::current().record("otel.status_code", "ERROR");
                    Span::current().record("otel.status_description", "work pool is closed");
                    return Err(self.reject_closed());
                }
                Err(TryAcquireError::NoPermits) => {
                    return Err(self.reject_saturated(
                        slots,
                        "admission queue full",
                        "work admission queue full; rejecting request",
                    ));
                }
            };
            match tokio::time::timeout(
                WORK_ADMISSION_TIMEOUT,
                Arc::clone(&slots.semaphore).acquire_owned(),
            )
            .await
            {
                Ok(Ok(permit)) => Ok(WorkPermit::limited(permit)),
                Ok(Err(_)) => {
                    Span::current().record("otel.status_code", "ERROR");
                    Span::current().record("otel.status_description", "work pool is closed");
                    Err(self.reject_closed())
                }
                Err(_) => Err(self.reject_saturated(
                    slots,
                    "admission timeout",
                    "work admission timed out; rejecting request",
                )),
            }
        }
        .instrument(span)
        .await
    }

    fn reject_saturated(
        &self,
        slots: &Slots,
        reason: &'static str,
        debug_message: &'static str,
    ) -> Status {
        Span::current().record("otel.status_code", "ERROR");
        Span::current().record("otel.status_description", reason);
        self.metrics.rejected();
        if slots.should_warn() {
            tracing::warn!(
                work_class = self.class.label(),
                limit = slots.limit.get(),
                reason,
                "work admission saturated; rejecting requests"
            );
        } else {
            tracing::debug!(
                work_class = self.class.label(),
                limit = slots.limit.get(),
                reason,
                "{debug_message}"
            );
        }
        Status::unavailable(format!(
            "too many concurrent {} requests; retry shortly",
            self.class.display_name()
        ))
    }

    fn reject_closed(&self) -> Status {
        self.metrics.rejected();
        tracing::warn!(work_class = self.class.label(), "work admission pool is closed");
        Status::unavailable(format!("{} request pool is closed", self.class.display_name()))
    }
}

/// Shared handle to an acquired [`WorkLimit`] slot, or a no-op handle when the class is
/// unlimited.
///
/// Cloning the handle keeps the semaphore slot held until the request, its response stream, and
/// any blocking tasks spawned through [`Self::spawn_blocking`] or [`Self::into_spawn_blocking`]
/// have all dropped their clones.
#[derive(Clone, Debug)]
pub(crate) struct WorkPermit {
    _permit: Option<Arc<OwnedSemaphorePermit>>,
}

impl WorkPermit {
    fn limited(permit: OwnedSemaphorePermit) -> Self {
        Self { _permit: Some(Arc::new(permit)) }
    }

    /// A no-op handle for paths that do not hold a work-admission slot.
    pub(crate) const fn unlimited() -> Self {
        Self { _permit: None }
    }

    /// Keep a slot across cancellation of backend jobs that use [`ztreamer_backend::spawn_blocking`].
    pub(crate) async fn backend<F: Future>(&self, request: F) -> F::Output {
        match &self._permit {
            Some(permit) => ztreamer_backend::with_work_permit(permit.clone(), request).await,
            None => request.await,
        }
    }

    /// Runs `work` on Tokio's blocking pool under the current tracing span while holding a clone
    /// of this permit until the closure finishes, even if the awaiting future is cancelled.
    pub(crate) fn spawn_blocking<F, R>(&self, work: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.clone().into_spawn_blocking(work)
    }

    /// Consumes this permit and moves it into Tokio's blocking pool under the current tracing
    /// span, releasing the slot only when `work` finishes (even if the awaiting future is
    /// cancelled).
    pub(crate) fn into_spawn_blocking<F, R>(self, work: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let span = Span::current();
        tokio::task::spawn_blocking(move || {
            let _permit = self;
            span.in_scope(work)
        })
    }

    #[cfg(test)]
    const fn is_limited(&self) -> bool {
        self._permit.is_some()
    }
}

/// The shared semaphore, bounded waiter queue, configured concurrency bound, and warning rate
/// limiter of one [`WorkLimit`].
#[derive(Clone, Debug)]
struct Slots {
    semaphore: Arc<Semaphore>,
    waiters: Arc<Semaphore>,
    limit: NonZeroUsize,
    origin: Instant,
    last_warn_ms: Arc<AtomicU64>,
}

impl Slots {
    fn new(limit: NonZeroUsize, max_waiters: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(limit.get())),
            waiters: Arc::new(Semaphore::new(max_waiters)),
            limit,
            origin: Instant::now(),
            last_warn_ms: Arc::new(AtomicU64::new(NEVER_WARNED)),
        }
    }

    /// Returns `true` at most once per [`REJECTION_WARN_INTERVAL`] across all clones.
    fn should_warn(&self) -> bool {
        let now = u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX - 1);
        let interval = u64::try_from(REJECTION_WARN_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        let mut last = self.last_warn_ms.load(Ordering::Relaxed);
        while last == NEVER_WARNED || now.saturating_sub(last) >= interval {
            match self.last_warn_ms.compare_exchange_weak(
                last,
                now,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(observed) => last = observed,
            }
        }
        false
    }
}

/// The work classes of [`CompactService`](super::CompactService) guarded by [`WorkLimit`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkClass {
    /// `GetBlockRange` and `GetBlockRangeNullifiers` streams.
    Ranges,
    /// One-shot `GetMempoolTx` requests.
    Mempool,
    /// Long-lived `GetMempoolStream` streams.
    MempoolStream,
    /// Transparent-address history, UTXO, and balance requests.
    Address,
    /// History producers can wait for clients without occupying the backend address pool.
    AddressHistory,
    /// Address sets under construction before the client closes its input.
    BalanceInput,
    /// Uncached `GetTreeState`, `GetLatestTreeState`, and `GetSubtreeRoots` work.
    TreeState,
    /// `GetBlock` and `GetBlockNullifiers` unary lookups.
    UnaryBlock,
    /// `SendTransaction` submissions.
    SendTransaction,
}

impl WorkClass {
    /// Stable snake-case label used in tracing fields and Prometheus metrics.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Ranges => "block_range",
            Self::Mempool => "mempool",
            Self::MempoolStream => "mempool_stream",
            Self::Address => "address",
            Self::AddressHistory => "address_history",
            Self::BalanceInput => "balance_input",
            Self::TreeState => "tree_state",
            Self::UnaryBlock => "unary_block",
            Self::SendTransaction => "send_transaction",
        }
    }

    /// Maximum queued waiters allowed behind active slots for this class. Variable-sized request
    /// payloads (`Mempool`, `SendTransaction`) use a tighter 1x queue bound to limit retained
    /// request memory while saturated; small fixed-size requests allow a 4x burst queue.
    const fn max_waiters(self, limit: NonZeroUsize) -> usize {
        match self {
            Self::Mempool | Self::SendTransaction => limit.get(),
            Self::Ranges
            | Self::MempoolStream
            | Self::Address
            | Self::AddressHistory
            | Self::BalanceInput
            | Self::TreeState
            | Self::UnaryBlock => limit.get().saturating_mul(4),
        }
    }

    /// Hyphenated class name used in `UNAVAILABLE` status messages (preserving `"block-range"`).
    fn display_name(self) -> String {
        self.label().replace('_', "-")
    }
}

/// Server-wide concurrency limits for the work classes of
/// [`CompactService`](super::CompactService).
///
/// Each class bounds the requests of that kind that run at a time across all connections and
/// clones of a service. `None` sets no limit for a class. Start from [`Self::default`] and
/// override individual classes with the `with_*` builders.
///
/// ```
/// use std::num::NonZeroUsize;
/// use ztreamer_service::WorkLimits;
///
/// let limits = WorkLimits::default()
///     .with_ranges(NonZeroUsize::new(8))
///     .with_mempool(None);
/// assert_eq!(limits.ranges(), NonZeroUsize::new(8));
/// assert_eq!(limits.mempool(), None);
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkLimits {
    ranges: Option<NonZeroUsize>,
    mempool: Option<NonZeroUsize>,
    mempool_streams: Option<NonZeroUsize>,
    address: Option<NonZeroUsize>,
    tree_state: Option<NonZeroUsize>,
    unary_block: Option<NonZeroUsize>,
    send_transaction: Option<NonZeroUsize>,
}

impl WorkLimits {
    /// Default limit for [`Self::ranges`].
    pub const DEFAULT_RANGES: NonZeroUsize = DEFAULT_MAX_CONCURRENT_RANGES;
    /// Default limit for [`Self::mempool`].
    pub const DEFAULT_MEMPOOL: NonZeroUsize = DEFAULT_MAX_CONCURRENT_MEMPOOL;
    /// Default limit for [`Self::mempool_streams`].
    pub const DEFAULT_MEMPOOL_STREAMS: NonZeroUsize = DEFAULT_MAX_CONCURRENT_MEMPOOL_STREAMS;
    /// Default limit for [`Self::address`].
    pub const DEFAULT_ADDRESS: NonZeroUsize = DEFAULT_MAX_CONCURRENT_ADDRESS;
    /// Default limit for [`Self::tree_state`].
    pub const DEFAULT_TREE_STATE: NonZeroUsize = DEFAULT_MAX_CONCURRENT_TREE_STATE;
    /// Default limit for [`Self::unary_block`].
    pub const DEFAULT_UNARY_BLOCK: NonZeroUsize = DEFAULT_MAX_CONCURRENT_UNARY_BLOCK;
    /// Default limit for [`Self::send_transaction`].
    pub const DEFAULT_SEND_TRANSACTION: NonZeroUsize = DEFAULT_MAX_CONCURRENT_SEND_TRANSACTION;

    /// Sets the maximum concurrent block-range streams. `None` sets no limit.
    #[must_use]
    pub const fn with_ranges(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.ranges = limit;
        self
    }

    /// Sets the maximum concurrent one-shot `GetMempoolTx` requests. `None` sets no limit.
    #[must_use]
    pub const fn with_mempool(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.mempool = limit;
        self
    }

    /// Sets the maximum concurrent `GetMempoolStream` streams. `None` sets no limit.
    #[must_use]
    pub const fn with_mempool_streams(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.mempool_streams = limit;
        self
    }

    /// Limits concurrent address index queries and, separately, active history producers.
    /// Both pools use the same size. `None` disables both limits.
    #[must_use]
    pub const fn with_address(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.address = limit;
        self
    }

    /// Sets the maximum concurrent uncached tree-state and subtree-root requests. `None` sets no
    /// limit.
    #[must_use]
    pub const fn with_tree_state(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.tree_state = limit;
        self
    }

    /// Sets the maximum concurrent unary block lookups. `None` sets no limit.
    #[must_use]
    pub const fn with_unary_block(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.unary_block = limit;
        self
    }

    /// Sets the maximum concurrent `SendTransaction` requests. `None` sets no limit.
    #[must_use]
    pub const fn with_send_transaction(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.send_transaction = limit;
        self
    }

    /// Returns the block-range concurrency limit, or `None` when unlimited.
    pub const fn ranges(self) -> Option<NonZeroUsize> {
        self.ranges
    }

    /// Returns the one-shot mempool concurrency limit, or `None` when unlimited.
    pub const fn mempool(self) -> Option<NonZeroUsize> {
        self.mempool
    }

    /// Returns the mempool-stream concurrency limit, or `None` when unlimited.
    pub const fn mempool_streams(self) -> Option<NonZeroUsize> {
        self.mempool_streams
    }

    /// Returns the transparent-address concurrency limit, or `None` when unlimited.
    pub const fn address(self) -> Option<NonZeroUsize> {
        self.address
    }

    /// Returns the tree-state concurrency limit, or `None` when unlimited.
    pub const fn tree_state(self) -> Option<NonZeroUsize> {
        self.tree_state
    }

    /// Returns the unary-block concurrency limit, or `None` when unlimited.
    pub const fn unary_block(self) -> Option<NonZeroUsize> {
        self.unary_block
    }

    /// Returns the transaction-submission concurrency limit, or `None` when unlimited.
    pub const fn send_transaction(self) -> Option<NonZeroUsize> {
        self.send_transaction
    }
}

impl Default for WorkLimits {
    /// Every work class initialized to its `DEFAULT_*` constant.
    fn default() -> Self {
        Self {
            ranges: Some(Self::DEFAULT_RANGES),
            mempool: Some(Self::DEFAULT_MEMPOOL),
            mempool_streams: Some(Self::DEFAULT_MEMPOOL_STREAMS),
            address: Some(Self::DEFAULT_ADDRESS),
            tree_state: Some(Self::DEFAULT_TREE_STATE),
            unary_block: Some(Self::DEFAULT_UNARY_BLOCK),
            send_transaction: Some(Self::DEFAULT_SEND_TRANSACTION),
        }
    }
}

/// The runtime [`WorkLimit`] pool for every [`WorkClass`] of a
/// [`CompactService`](super::CompactService).
#[derive(Clone, Debug)]
pub(crate) struct WorkLimiters {
    ranges: WorkLimit,
    mempool: WorkLimit,
    mempool_streams: WorkLimit,
    address: WorkLimit,
    history: WorkLimit,
    balance_input: WorkLimit,
    tree_state: WorkLimit,
    unary_block: WorkLimit,
    send_transaction: WorkLimit,
}

impl WorkLimiters {
    /// Builds one [`WorkLimit`] per work class from `limits`.
    pub(crate) fn new(limits: WorkLimits) -> Self {
        Self {
            ranges: WorkLimit::new(WorkClass::Ranges, limits.ranges),
            mempool: WorkLimit::new(WorkClass::Mempool, limits.mempool),
            mempool_streams: WorkLimit::new(WorkClass::MempoolStream, limits.mempool_streams),
            address: WorkLimit::new(WorkClass::Address, limits.address),
            history: WorkLimit::new(WorkClass::AddressHistory, limits.address),
            balance_input: WorkLimit::new(WorkClass::BalanceInput, limits.address),
            tree_state: WorkLimit::new(WorkClass::TreeState, limits.tree_state),
            unary_block: WorkLimit::new(WorkClass::UnaryBlock, limits.unary_block),
            send_transaction: WorkLimit::new(WorkClass::SendTransaction, limits.send_transaction),
        }
    }

    /// Returns the admission limiter for `class`.
    pub(crate) const fn for_class(&self, class: WorkClass) -> &WorkLimit {
        match class {
            WorkClass::Ranges => &self.ranges,
            WorkClass::Mempool => &self.mempool,
            WorkClass::MempoolStream => &self.mempool_streams,
            WorkClass::Address => &self.address,
            WorkClass::AddressHistory => &self.history,
            WorkClass::BalanceInput => &self.balance_input,
            WorkClass::TreeState => &self.tree_state,
            WorkClass::UnaryBlock => &self.unary_block,
            WorkClass::SendTransaction => &self.send_transaction,
        }
    }

    /// Replaces only the block-range admission limiter.
    pub(crate) fn set_ranges(&mut self, limit: Option<NonZeroUsize>) {
        self.ranges = WorkLimit::new(WorkClass::Ranges, limit);
    }
}

impl Default for WorkLimiters {
    fn default() -> Self {
        Self::new(WorkLimits::default())
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use ztreamer_chain::test_utils::{capture_spans, closed_spans_under};

    use super::*;
    use crate::test_utils::EphemeralService;

    const ALL_CLASSES: [WorkClass; 9] = [
        WorkClass::Ranges,
        WorkClass::Mempool,
        WorkClass::MempoolStream,
        WorkClass::Address,
        WorkClass::AddressHistory,
        WorkClass::BalanceInput,
        WorkClass::TreeState,
        WorkClass::UnaryBlock,
        WorkClass::SendTransaction,
    ];

    #[tokio::test]
    async fn admits_under_limit_and_releases_on_drop() {
        let limiter = WorkLimit::new(WorkClass::Mempool, NonZeroUsize::new(2));
        let clone = limiter.clone();

        let first = limiter.admit().await.unwrap();
        let second = clone.admit().await.unwrap();
        assert!(first.is_limited());
        assert!(second.is_limited());

        let waiting = clone.admit();
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| {
                Poll::Ready(std::future::Future::poll(waiting.as_mut(), cx).is_pending())
            })
            .await
        );

        drop(first);
        let third = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("dropping a permit frees a slot")
            .unwrap();
        assert!(third.is_limited());
    }

    #[tokio::test]
    async fn backend_work_holds_the_slot_after_request_cancellation() {
        for class in [WorkClass::SendTransaction, WorkClass::TreeState] {
            let limiter = WorkLimit::new(class, NonZeroUsize::new(1));
            let permit = limiter.admit().await.unwrap();
            let (started, running) = tokio::sync::oneshot::channel();
            let (release, finish) = std::sync::mpsc::channel();
            let request = tokio::spawn(
                async move {
                    permit
                        .backend(async move {
                            ztreamer_backend::spawn_blocking(move || {
                                started.send(()).unwrap();
                                finish.recv().unwrap();
                            })
                            .await
                            .unwrap();
                        })
                        .await;
                }
                .in_current_span(),
            );
            running.await.unwrap();
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
            let next = limiter.admit();
            tokio::pin!(next);
            assert!(futures_util::poll!(&mut next).is_pending());
            release.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), next).await.unwrap().unwrap();
        }
    }

    #[tokio::test]
    async fn spawn_blocking_holds_permit_after_caller_drops() {
        let limiter = WorkLimit::new(WorkClass::Ranges, NonZeroUsize::new(1));
        let permit = limiter.admit().await.unwrap();

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let handle = permit.spawn_blocking(move || {
            let _ = started_tx.send(());
            release_rx.recv().unwrap();
            let _ = done_tx.send(());
        });

        started_rx.await.unwrap();
        // Simulate a cancelled RPC dropping both the request's permit and its JoinHandle.
        drop(permit);
        drop(handle);

        let waiting = limiter.admit();
        tokio::pin!(waiting);
        assert!(
            std::future::poll_fn(|cx| {
                Poll::Ready(std::future::Future::poll(waiting.as_mut(), cx).is_pending())
            })
            .await,
            "detached blocking task must keep holding the admission slot"
        );

        release_tx.send(()).unwrap();
        done_rx.await.unwrap();

        let next = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("slot frees once detached blocking task exits")
            .unwrap();
        assert!(next.is_limited());
    }

    #[tokio::test(start_paused = true)]
    async fn full_waiter_queue_rejects_immediately_without_waiting() {
        let limiter = WorkLimit::new(WorkClass::Mempool, NonZeroUsize::new(1));
        let _held = limiter.admit().await.unwrap();

        let mut waiting = Box::pin(limiter.admit());
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await
        );

        // With active + queued slots full, excess callers fail immediately instead of parking.
        let started = tokio::time::Instant::now();
        let error = limiter.admit().await.unwrap_err();
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("mempool"), "{}", error.message());

        // Dropping the queued waiter frees its queue slot so the next caller can wait normally.
        drop(waiting);
        let started = tokio::time::Instant::now();
        let error = limiter.admit().await.unwrap_err();
        assert_eq!(started.elapsed(), WORK_ADMISSION_TIMEOUT);
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }

    #[tokio::test(start_paused = true)]
    async fn full_limit_times_out_with_unavailable_and_names_each_class() {
        for class in ALL_CLASSES {
            let limiter = WorkLimit::new(class, NonZeroUsize::new(1));
            let _held = limiter.admit().await.unwrap();
            assert!(_held.is_limited());

            let started = tokio::time::Instant::now();
            let error = limiter.admit().await.unwrap_err();
            assert_eq!(started.elapsed(), WORK_ADMISSION_TIMEOUT);
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert_eq!(
                error.message(),
                format!("too many concurrent {} requests; retry shortly", class.display_name())
            );
        }
    }

    #[tokio::test]
    async fn unlimited_admits_immediately_without_a_permit() {
        let limiter = WorkLimit::new(WorkClass::UnaryBlock, None);
        for _ in 0..8 {
            assert!(!limiter.admit().await.unwrap().is_limited());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn service_wires_independent_limits_for_all_work_classes() {
        let limits = WorkLimits::default()
            .with_ranges(NonZeroUsize::new(1))
            .with_mempool(NonZeroUsize::new(2))
            .with_mempool_streams(NonZeroUsize::new(1))
            .with_address(NonZeroUsize::new(1))
            .with_tree_state(NonZeroUsize::new(1))
            .with_unary_block(NonZeroUsize::new(2))
            .with_send_transaction(NonZeroUsize::new(1));
        let ctx = EphemeralService::empty().await;
        let service = ctx.service.with_work_limits(limits);
        let clone = service.clone();

        // Saturating one class shares slots across clones without blocking other classes.
        let _address_held = service.work_limit(WorkClass::Address).admit().await.unwrap();
        let _mempool_a = service.work_limit(WorkClass::Mempool).admit().await.unwrap();
        let _mempool_b = clone.work_limit(WorkClass::Mempool).admit().await.unwrap();
        let _stream_held = service.work_limit(WorkClass::MempoolStream).admit().await.unwrap();
        let _tree_held = service.work_limit(WorkClass::TreeState).admit().await.unwrap();
        let _block_a = service.work_limit(WorkClass::UnaryBlock).admit().await.unwrap();
        let _block_b = clone.work_limit(WorkClass::UnaryBlock).admit().await.unwrap();
        let _send_held = service.work_limit(WorkClass::SendTransaction).admit().await.unwrap();

        let error = clone
            .send_transaction(ztreamer_protocol::proto::RawTransaction { data: vec![1], height: 0 })
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("send-transaction"));

        let error = clone.mempool_stream().await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("mempool-stream"), "{}", error.message());

        let error = clone
            .taddress_balance(vec!["t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs".into()])
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("address"), "{}", error.message());

        let error = clone.tree_state(Default::default()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error.message().contains("tree-state"), "{}", error.message());
    }

    #[test]
    fn rejection_records_metric_error_span_and_rate_limits_warnings() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let ((), lines) = capture_spans(|| {
            runtime.block_on(
                async {
                    let limiter = metrics::with_local_recorder(&recorder, || {
                        WorkLimit::new(WorkClass::SendTransaction, NonZeroUsize::new(1))
                    });
                    let clone = limiter.clone();
                    let _held = limiter.admit().await.unwrap();

                    // First timeout logs a warning; second within the interval demotes to debug.
                    assert_eq!(limiter.admit().await.unwrap_err().code(), tonic::Code::Unavailable);
                    assert_eq!(clone.admit().await.unwrap_err().code(), tonic::Code::Unavailable);

                    // Once the warning interval elapses, the next timeout warns again.
                    tokio::time::advance(REJECTION_WARN_INTERVAL).await;
                    assert_eq!(clone.admit().await.unwrap_err().code(), tonic::Code::Unavailable);
                }
                .instrument(tracing::info_span!("test.work_admit_reject")),
            );
        });

        let spans: Vec<_> =
            closed_spans_under(&lines, "work.admit", "test.work_admit_reject").collect();
        assert_eq!(spans.len(), 3);
        for span in &spans {
            assert_eq!(span["work_class"], "send_transaction");
            assert_eq!(span["limit"], 1);
            assert_eq!(span["otel.status_code"], "ERROR");
            assert_eq!(span["otel.status_description"], "admission timeout");
        }

        let under_test = |msg: &str| {
            lines
                .iter()
                .filter(|line| line["fields"]["message"] == msg)
                .filter(|line| {
                    line["spans"]
                        .as_array()
                        .is_some_and(|s| s.iter().any(|s| s["name"] == "test.work_admit_reject"))
                })
                .count()
        };
        assert_eq!(under_test("work admission saturated; rejecting requests"), 2);
        assert_eq!(under_test("work admission timed out; rejecting request"), 1);

        let rejected = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, _, _, _)| key.key().name() == "ztreamer.service.work.rejected")
            .expect("rejection counter recorded");
        let label = rejected.0.key().labels().next().unwrap();
        assert_eq!(label.key(), "class");
        assert_eq!(label.value(), "send_transaction");
        assert_eq!(rejected.3, DebugValue::Counter(3));
    }
}
