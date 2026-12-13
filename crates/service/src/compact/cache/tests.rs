use std::{
    collections::HashSet,
    ops::RangeInclusive,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use sapling_crypto::Node as SaplingNode;
use tokio::sync::{Barrier, Notify};
use zakura_chain::{
    amount::{Amount, NonNegative},
    block, ironwood, orchard,
    parameters::Network,
    sapling,
    subtree::{NoteCommitmentSubtreeData, NoteCommitmentSubtreeIndex},
    transaction::{self, Transaction, UnminedTx},
};
use ztreamer_backend::{
    AddressUtxo, BackendError, BlockHandle, MinedTransaction, StandardFee, StateBackend,
    Submission, Subtrees, TransparentAddress, TreeState,
};
use ztreamer_chain::{codec::TreeSizes, test_utils::record};
use ztreamer_protocol::proto;

use super::*;
use crate::test_utils::{EphemeralService, hash};

type GateSlot = Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>;

#[derive(Clone, Debug, Default)]
struct CountingTreeBackend {
    tree_state: TreeState,
    sapling_subtrees: Arc<Mutex<Subtrees<SaplingNode>>>,
    tree_calls: Arc<AtomicUsize>,
    subtree_calls: Arc<AtomicUsize>,
    gate: GateSlot,
}

impl CountingTreeBackend {
    fn set_gate(&self) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.gate.lock().unwrap() = Some((Arc::clone(&entered), Arc::clone(&release)));
        (entered, release)
    }

    async fn wait_gate(&self) {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.notify_waiters();
            release.notified().await;
        }
    }
}

#[tonic::async_trait]
impl StateBackend for CountingTreeBackend {
    fn network(&self) -> Network {
        Network::Mainnet
    }
    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
        Ok(None)
    }
    async fn block(&self, _hash: block::Hash) -> Result<Option<BlockHandle>, BackendError> {
        Ok(None)
    }
    async fn block_at_height(
        &self,
        _height: block::Height,
    ) -> Result<Option<BlockHandle>, BackendError> {
        Ok(None)
    }
    async fn transaction(
        &self,
        _hash: transaction::Hash,
    ) -> Result<Option<MinedTransaction>, BackendError> {
        Ok(None)
    }
    async fn tree_state(&self, _hash: block::Hash) -> Result<TreeState, BackendError> {
        self.tree_calls.fetch_add(1, Ordering::SeqCst);
        self.wait_gate().await;
        Ok(self.tree_state.clone())
    }
    async fn sapling_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<SaplingNode>, BackendError> {
        self.subtree_calls.fetch_add(1, Ordering::SeqCst);
        let all = self.sapling_subtrees.lock().unwrap();
        let max = limit.map_or(usize::MAX, |l| usize::from(l.0));
        Ok(all.range(start..).take(max).map(|(&k, &v)| (k, v)).collect())
    }
    async fn orchard_subtrees(
        &self,
        _start: NoteCommitmentSubtreeIndex,
        _limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<orchard::tree::Node>, BackendError> {
        Ok(Subtrees::new())
    }
    async fn ironwood_subtrees(
        &self,
        _start: NoteCommitmentSubtreeIndex,
        _limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<ironwood::tree::Node>, BackendError> {
        Ok(Subtrees::new())
    }
    async fn address_transaction_ids(
        &self,
        _address: TransparentAddress,
        _heights: RangeInclusive<block::Height>,
    ) -> Result<Vec<transaction::Hash>, BackendError> {
        Ok(Vec::new())
    }
    async fn address_balance(
        &self,
        _addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError> {
        Ok(Amount::zero())
    }
    async fn address_utxos(
        &self,
        _addresses: HashSet<TransparentAddress>,
    ) -> Result<Vec<AddressUtxo>, BackendError> {
        Ok(Vec::new())
    }
    async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError> {
        Ok(Vec::new())
    }
    async fn submit_transaction(
        &self,
        _transaction: Transaction,
    ) -> Result<Submission, BackendError> {
        Err(BackendError::Unavailable("not implemented".into()))
    }
    async fn standard_fee(&self) -> Result<StandardFee, BackendError> {
        Ok(StandardFee { zatoshis_per_action: 1_000, estimator_version: 0 })
    }
}

#[tokio::test]
async fn tree_state_cache_coalesces_misses_and_survives_leader_cancel() {
    let sapling_leaf = sapling::tree::NoteCommitmentUpdate::from_bytes(&[1; 32]).unwrap();
    let sapling: sapling::tree::NoteCommitmentTree = vec![sapling_leaf; 3].into();
    let backend = CountingTreeBackend {
        tree_state: TreeState { sapling: Some(Arc::new(sapling)), orchard: None, ironwood: None },
        ..Default::default()
    };
    let records: Vec<_> = (0..=115).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    let mut vol: Vec<_> = (116..=120).map(|h| record(h, Vec::new())).collect();
    vol[4].end_tree_sizes = TreeSizes { sapling: 3, orchard: 0, ironwood: 0 };
    ctx.follower.publish_head(ctx.state, vol).unwrap();

    // Concurrent misses coalesce into a single backend tree_state call.
    let (entered, release) = backend.set_gate();
    let barrier = Arc::new(Barrier::new(6));
    let mut handles = Vec::new();
    for _ in 0..6 {
        let svc = ctx.service.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            svc.latest_tree_state().await.unwrap()
        }));
    }
    entered.notified().await;
    release.notify_waiters();
    for handle in handles {
        let ts = handle.await.unwrap();
        assert_eq!(ts.height, 120);
        assert!(!ts.sapling_tree.is_empty());
    }
    assert_eq!(backend.tree_calls.load(Ordering::SeqCst), 1);

    // Subsequent read hits cache with zero backend calls.
    let cached = ctx.service.latest_tree_state().await.unwrap();
    assert_eq!(cached.height, 120);
    assert_eq!(backend.tree_calls.load(Ordering::SeqCst), 1);

    // Leader cancellation hands off cleanly to waiting callers.
    let (entered, _never_released) = backend.set_gate();
    let mut next_vol: Vec<_> = (116..=121).map(|h| record(h, Vec::new())).collect();
    next_vol[5].end_tree_sizes = TreeSizes { sapling: 3, orchard: 0, ironwood: 0 };
    ctx.follower.publish_head(ctx.state, next_vol).unwrap();

    let leader = {
        let svc = ctx.service.clone();
        tokio::spawn(async move { svc.latest_tree_state().await })
    };
    entered.notified().await;
    let waiter = {
        let svc = ctx.service.clone();
        tokio::spawn(async move { svc.latest_tree_state().await.unwrap() })
    };
    tokio::task::yield_now().await;
    leader.abort();
    let reply = tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
    assert_eq!(reply.height, 121);
}

#[tokio::test]
async fn finalized_heights_invalidates_only_on_newer_deep_reorg_epoch() {
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, CountingTreeBackend::default()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    let older = ctx.service.snapshot();

    ctx.follower.begin_recovery();
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    let newer = ctx.service.snapshot();
    assert_eq!(newer.deep_reorg_epoch, older.deep_reorg_epoch + 1);

    let mut fh = FinalizedHeights::new(16);
    fh.insert(10, hash(10), &newer);
    // Stale snapshot must miss without clearing newer epoch entries.
    assert!(fh.get(10, &older).is_none());
    assert_eq!(fh.get(10, &newer), Some(hash(10)));

    // Newer deep_reorg_epoch clears previous entries.
    let mut even_newer = newer.clone();
    even_newer.deep_reorg_epoch += 1;
    assert!(fh.get(10, &even_newer).is_none());
}

#[tokio::test]
async fn subtree_roots_skips_backend_on_forward_extension_without_new_subtree() {
    let backend = CountingTreeBackend::default();
    let root = SaplingNode::from_bytes([7; 32]).unwrap();
    backend.sapling_subtrees.lock().unwrap().insert(
        NoteCommitmentSubtreeIndex(0),
        NoteCommitmentSubtreeData::new(block::Height(100), root),
    );
    let mut records: Vec<_> = (0..=115).map(|h| record(h, Vec::new())).collect();
    for rec in &mut records[100..] {
        rec.end_tree_sizes = TreeSizes { sapling: 65_600, orchard: 0, ironwood: 0 };
    }
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    let mut vol: Vec<_> = (116..=120).map(|h| record(h, Vec::new())).collect();
    for rec in &mut vol {
        rec.end_tree_sizes = TreeSizes { sapling: 65_600, orchard: 0, ironwood: 0 };
    }
    ctx.follower.publish_head(ctx.state, vol.clone()).unwrap();

    let req = proto::GetSubtreeRootsArg {
        start_index: 0,
        shielded_protocol: proto::ShieldedProtocol::Sapling as i32,
        max_entries: 0,
    };
    let _ = ctx.service.subtree_roots(req).await.unwrap();
    assert_eq!(backend.subtree_calls.load(Ordering::SeqCst), 1);

    // Advance tip by 1 block with sapling count still in subtree 1 (< 2 * 65_536): zero RPCs.
    let mut next = record(121, Vec::new());
    next.end_tree_sizes = TreeSizes { sapling: 65_610, orchard: 0, ironwood: 0 };
    vol.push(next);
    ctx.follower.publish_head(ctx.state, vol).unwrap();
    let _ = ctx.service.subtree_roots(req).await.unwrap();
    assert_eq!(backend.subtree_calls.load(Ordering::SeqCst), 1);
}
