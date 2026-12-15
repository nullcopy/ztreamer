//! The head follower: it keeps the index at the canonical head of a node, and publishes a
//! [`ServingSnapshot`] after each change.

use std::{sync::Arc, time::Duration};

use tokio::sync::watch;
use tracing::{Instrument, debug, field::Empty, info, warn};
use zakura_chain::block;
use ztreamer_chain::{codec::CompactBlockRecord, types::RawIndexBlock};
use ztreamer_index::index::{BlockId, Index, IndexState};

use super::{
    CanonicalBlockSource, HeadError, HeadSyncError, HeadUpdate, reconcile, recover,
    serving::{Readiness, ServingSnapshot, SnapshotError},
};
use crate::pipeline::PipelineConfig;

#[derive(Clone, Copy, Debug)]
pub struct HeadFollowerConfig {
    pub poll_interval: Duration,
    /// Maximum wait for a single source operation. A reorg can require several hash probes.
    pub attempt_timeout: Duration,
    pub freshness_timeout: Duration,
}

impl Default for HeadFollowerConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            attempt_timeout: Duration::from_secs(30),
            freshness_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum HeadFollowerError {
    #[error("head follower durations are invalid")]
    Config,
}

/// Keeps the index at the canonical head of a node, and publishes a [`ServingSnapshot`] after
/// each change. The wallet service and the Replicator read the snapshots through
/// [`HeadFollower::subscribe`].
///
/// Clones share the index and the snapshot channel.
#[derive(Clone)]
pub struct HeadFollower {
    index: Arc<Index>,
    snapshot: watch::Sender<ServingSnapshot>,
}

impl std::fmt::Debug for HeadFollower {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeadFollower")
            .field("snapshot", &*self.snapshot.borrow())
            .finish_non_exhaustive()
    }
}

impl HeadFollower {
    /// A follower over `index` that publishes the snapshot of `state` first.
    pub fn new(index: Arc<Index>, state: IndexState) -> Self {
        let (snapshot, _) = watch::channel(state.into());
        Self { index, snapshot }
    }

    /// Returns a receiver for each serving snapshot that the follower publishes after this call.
    pub fn subscribe(&self) -> watch::Receiver<ServingSnapshot> {
        self.snapshot.subscribe()
    }

    /// Publishes the snapshot of `state` with `volatile_head` above its durable tip.
    pub fn publish_head(
        &self,
        state: IndexState,
        volatile_head: Vec<CompactBlockRecord>,
    ) -> Result<(), SnapshotError> {
        self.publish(HeadUpdate { state, head: Some(volatile_head), more: false })
    }

    fn publish(&self, update: HeadUpdate) -> Result<(), SnapshotError> {
        let HeadUpdate { state, head, more } = update;
        let old = self.snapshot();
        let volatile_head = head.map_or(old.volatile_head, Arc::from);
        let deep_reorg = !old.ready
            || old.durable_tip.is_some_and(|old_durable| {
                state
                    .durable_tip()
                    .is_none_or(|new_durable| new_durable.height < old_durable.height)
            });
        let deep_reorg_epoch = old.deep_reorg_epoch + u64::from(deep_reorg);
        let mut snapshot = ServingSnapshot::with_head(state, volatile_head, deep_reorg_epoch)?;
        snapshot.freshness_timeout = old.freshness_timeout;
        if more {
            snapshot.tip_fresh = false;
            snapshot.last_source_success = None;
        }
        self.snapshot.send_replace(snapshot);
        Ok(())
    }

    /// Stops new chain-data requests while a deep replacement is staged.
    pub fn begin_recovery(&self) {
        let mut snapshot = self.snapshot();
        snapshot.ready = false;
        snapshot.tip_fresh = false;
        self.snapshot.send_replace(snapshot);
    }

    /// The readiness of the current snapshot.
    pub fn readiness(&self) -> Readiness {
        self.snapshot().readiness()
    }

    /// Records a failed attempt of the head source. The tip stays fresh while the last success
    /// is younger than `freshness_timeout`.
    pub fn mark_source_failure(&self, error: String, freshness_timeout: Duration) {
        let mut snapshot = self.snapshot();
        snapshot.freshness_timeout = freshness_timeout;
        snapshot.tip_fresh = snapshot.tip_is_fresh();
        snapshot.source_error = Some(error.into());
        self.snapshot.send_replace(snapshot);
    }

    /// The current snapshot.
    pub fn snapshot(&self) -> ServingSnapshot {
        self.snapshot.borrow().clone()
    }

    /// Reconciles one head view and fails closed when it detects a deep reorg.
    pub async fn sync_head(
        &self,
        source: &mut impl CanonicalBlockSource,
        config: PipelineConfig,
    ) -> Result<IndexState, HeadSyncError> {
        let snapshot = self.snapshot();
        let result = reconcile(&self.index, source, &snapshot.volatile_head, config).await;
        if matches!(result, Err(HeadSyncError::DeepReorg { .. })) {
            self.begin_recovery();
        }
        let update = result?;
        let state = update.state;
        self.publish(update).expect("head reconciliation must produce a connected snapshot");
        Ok(state)
    }

    /// Stages and publishes a deep replacement while new requests remain disabled.
    pub async fn recover_deep_reorg(
        &self,
        source: &mut impl CanonicalBlockSource,
        config: PipelineConfig,
    ) -> Result<IndexState, HeadSyncError> {
        self.begin_recovery();
        let snapshot = self.snapshot();
        let span = tracing::info_span!(
            "head.recover",
            to_height = Empty,
            ancestor_height = Empty,
            replaced = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let recovered = recover(&self.index, source, &snapshot.volatile_head, config)
            .instrument(span.clone())
            .await;
        let update = recovered.inspect_err(|error| {
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", tracing::field::display(error));
        })?;
        let state = update.state;
        self.publish(update).expect("deep recovery must produce a connected snapshot");
        Ok(state)
    }

    /// Polls Zakura until `shutdown` becomes true. Source errors are retried.
    pub async fn follow_head(
        &self,
        source: impl CanonicalBlockSource,
        pipeline: PipelineConfig,
        config: HeadFollowerConfig,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), HeadFollowerError> {
        if config.poll_interval.is_zero()
            || config.attempt_timeout.is_zero()
            || config.freshness_timeout.is_zero()
            || config.poll_interval > config.freshness_timeout
            || config.attempt_timeout > config.freshness_timeout
        {
            return Err(HeadFollowerError::Config);
        }

        self.snapshot.send_modify(|view| view.freshness_timeout = config.freshness_timeout);
        // Both ancestor searches bisect a finite height interval. Restarting the entire
        // search on a single deadline can discard the same successful probes forever.
        let mut source = TimedSource { inner: source, timeout: config.attempt_timeout };
        let mut interval = tokio::time::interval(config.poll_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // The source failed on the last attempt. A change of this state is an event.
        let mut failing = false;
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
            }

            let attempt = async {
                if self.snapshot().ready {
                    match self.sync_head(&mut source, pipeline).await {
                        Err(HeadSyncError::DeepReorg { height }) => {
                            warn!(height, "deep reorg below the volatile head, recovery starts");
                            self.recover_deep_reorg(&mut source, pipeline).await
                        }
                        result => result,
                    }
                } else {
                    self.recover_deep_reorg(&mut source, pipeline).await
                }
            };
            // Each tick is a root span. A tick that finds a new tip makes a `head.reconcile` span.
            let poll = tracing::debug_span!(
                parent: None,
                "head.poll",
                otel.status_code = Empty,
                otel.status_description = Empty,
            );
            let result = tokio::select! {
                result = attempt.instrument(poll.clone()) => result.map_err(|error| error.to_string()),
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
            };
            match result {
                Err(error) => {
                    poll.record("otel.status_code", "ERROR");
                    poll.record("otel.status_description", error.as_str());
                    if std::mem::replace(&mut failing, true) {
                        debug!(%error, "head source still fails");
                    } else {
                        warn!(%error, "head source failed, the follower tries again");
                    }
                    self.mark_source_failure(error, config.freshness_timeout);
                }
                Ok(_) if std::mem::replace(&mut failing, false) => {
                    info!("head source answers again")
                }
                Ok(_) => {}
            }
        }
    }
}

struct TimedSource<S> {
    inner: S,
    timeout: Duration,
}

#[tonic::async_trait]
impl<S: CanonicalBlockSource> CanonicalBlockSource for TimedSource<S> {
    async fn tip(&mut self) -> Result<Option<BlockId>, HeadError> {
        read_with_timeout(self.timeout, self.inner.tip()).await
    }

    async fn block(&mut self, height: u32) -> Result<Option<RawIndexBlock>, HeadError> {
        read_with_timeout(self.timeout, self.inner.block(height)).await
    }

    async fn block_hash(&mut self, height: u32) -> Result<Option<block::Hash>, HeadError> {
        read_with_timeout(self.timeout, self.inner.block_hash(height)).await
    }
}

async fn read_with_timeout<T>(
    timeout: Duration,
    read: impl Future<Output = Result<T, HeadError>>,
) -> Result<T, HeadError> {
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| HeadError::Node("head read timed out".to_owned()))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use ztreamer_chain::test_utils::raw_block;
    use ztreamer_index::test_utils::open_index;

    struct HeadSource(Vec<RawIndexBlock>);

    #[tonic::async_trait]
    impl CanonicalBlockSource for HeadSource {
        async fn block(&mut self, height: u32) -> Result<Option<RawIndexBlock>, HeadError> {
            Ok(self.0.get(height as usize).cloned())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_read_still_times_out() {
        let read = std::future::pending::<Result<(), HeadError>>();
        let timeout = HeadFollowerConfig::default().attempt_timeout;
        let started = tokio::time::Instant::now();
        let error = read_with_timeout(timeout, read).await.unwrap_err();
        assert_eq!(started.elapsed(), timeout);
        assert!(error.to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn follower_polls_until_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let index = Arc::new(open_index(dir.path()));
        let head = HeadFollower::new(Arc::clone(&index), index.state().unwrap());
        let (shutdown, receiver) = watch::channel(false);
        let follower = {
            let head = head.clone();
            tokio::spawn(async move {
                head.follow_head(
                    HeadSource((0..=12).map(raw_block).collect()),
                    PipelineConfig::default(),
                    HeadFollowerConfig {
                        poll_interval: Duration::from_millis(1),
                        attempt_timeout: Duration::from_millis(100),
                        freshness_timeout: Duration::from_millis(100),
                    },
                    receiver,
                )
                .await
            })
        };

        tokio::time::timeout(Duration::from_secs(1), async {
            while !head.readiness().tip {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(head.snapshot().visible_tip.unwrap().height, 12);
        shutdown.send(true).unwrap();
        follower.await.unwrap().unwrap();
    }
}
