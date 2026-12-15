use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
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
    AddressUtxo, BackendError, BlockHandle, MinedTransaction, RawMinedTransaction, StandardFee,
    StateBackend, Submission, Subtrees, TransparentAddress, TreeState,
};
use ztreamer_chain::{codec::TreeSizes, test_utils::record};
use ztreamer_index::index::BlockId;
use ztreamer_protocol::proto;

use super::*;
use crate::{
    WorkLimits,
    compact::work_limit::WorkClass,
    test_utils::{Client, EphemeralService, LocalServer, hash},
};

type GateSlot = Arc<Mutex<Option<(Arc<Notify>, Arc<Notify>)>>>;

#[derive(Clone, Debug, Default)]
struct CountingTreeBackend {
    txs: Arc<Mutex<HashMap<transaction::Hash, RawMinedTransaction>>>,
    address_txs: Arc<Mutex<Vec<transaction::Hash>>>,
    tip_height: Option<block::Height>,
    tree_state: TreeState,
    sapling_subtrees: Arc<Mutex<Subtrees<SaplingNode>>>,
    balance_calls: Arc<AtomicUsize>,
    tx_calls: Arc<AtomicUsize>,
    tree_calls: Arc<AtomicUsize>,
    subtree_calls: Arc<AtomicUsize>,
    gate: GateSlot,
}

impl CountingTreeBackend {
    fn insert_tx(&self, txid: transaction::Hash, raw: RawMinedTransaction) {
        self.txs.lock().unwrap().insert(txid, raw);
    }
    fn set_gate(&self) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.gate.lock().unwrap() = Some((Arc::clone(&entered), Arc::clone(&release)));
        (entered, release)
    }

    async fn wait_gate(&self) {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.notify_one();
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
        Ok(self.tip_height)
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
    async fn raw_transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<RawMinedTransaction>, BackendError> {
        self.tx_calls.fetch_add(1, Ordering::SeqCst);
        self.wait_gate().await;
        Ok(self.txs.lock().unwrap().get(&hash).cloned())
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
        self.wait_gate().await;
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
        Ok(self.address_txs.lock().unwrap().clone())
    }
    async fn address_balance(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError> {
        self.balance_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Amount::try_from(addresses.len() as u64).unwrap())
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
async fn streamed_balance_reads_one_set_after_half_close() {
    let backend = CountingTreeBackend::default();
    let ctx = EphemeralService::with_backend(&[], None, backend.clone()).await;
    let server = LocalServer::serve(ctx.service).await;
    let mut client = Client::connect(server.endpoint.clone()).await.unwrap();
    let first = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs";
    let second = "t1at7nVNsv6taLRrNRvnQdtfLNRDfsGc3Ak";
    let addresses =
        [first, second, first].map(|address| proto::Address { address: address.into() });
    let balance = client.get_taddress_balance_stream(tokio_stream::iter(addresses)).await.unwrap();
    assert_eq!(balance.into_inner().value_zat, 2);
    assert_eq!(backend.balance_calls.load(Ordering::SeqCst), 1);
    drop(client);
    server.stop().await;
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

fn tx_filter(txid: transaction::Hash) -> proto::TxFilter {
    proto::TxFilter { block: None, index: 0, hash: txid.0.to_vec() }
}

#[tokio::test]
async fn tx_cache_caches_only_finalized_coalesces_evicts_and_invalidates_on_deep_reorg() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    let tx_fin = transaction::Hash([1; 32]);
    let tx_unfin = transaction::Hash([2; 32]);
    backend.insert_tx(
        tx_fin,
        RawMinedTransaction { data: vec![0xaa; 64], height: block::Height(10), block_hash: None },
    );
    backend.insert_tx(
        tx_unfin,
        RawMinedTransaction {
            data: vec![0xbb; 64],
            height: block::Height(145),
            block_hash: Some(hash(145)),
        },
    );

    // Concurrent misses for a finalized tx coalesce into one backend call.
    let (entered, release) = backend.set_gate();
    let barrier = Arc::new(Barrier::new(6));
    let mut handles = Vec::new();
    for _ in 0..6 {
        let svc = ctx.service.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            svc.transaction(tx_filter(tx_fin)).await.unwrap()
        }));
    }
    entered.notified().await;
    release.notify_waiters();
    for handle in handles {
        let reply = handle.await.unwrap();
        assert_eq!(reply.height, 10);
        assert_eq!(reply.data, vec![0xaa; 64]);
    }
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 1);

    // Subsequent finalized read hits RAM with zero backend calls.
    assert_eq!(ctx.service.transaction(tx_filter(tx_fin)).await.unwrap().height, 10);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 1);

    // Non-finalized transactions (> durable_tip - SEAL_DEPTH) are never cached.
    assert_eq!(ctx.service.transaction(tx_filter(tx_unfin)).await.unwrap().height, 145);
    assert_eq!(ctx.service.transaction(tx_filter(tx_unfin)).await.unwrap().height, 145);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 3);

    // Deep reorg recovery advances deep_reorg_epoch and invalidates finalized entries.
    let older = ctx.service.snapshot();
    ctx.follower.begin_recovery();
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    assert_eq!(ctx.service.transaction(tx_filter(tx_fin)).await.unwrap().height, 10);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 4);

    // Stale snapshot must miss without evicting the newer deep-reorg entry.
    let newer = ctx.service.snapshot();
    let standalone = TransactionCache::new(64 * 1024);
    let _ = standalone
        .get_or_fetch(
            tx_fin,
            || newer.clone(),
            || async {
                Ok(Some(RawMinedTransaction {
                    data: vec![1; 32],
                    height: block::Height(10),
                    block_hash: None,
                }))
            },
            |_, _| async { BlockCheck::Canonical },
        )
        .await
        .unwrap();
    assert!(standalone.get(&tx_fin, &older).is_none());
    assert_eq!(standalone.len(), 1);
    assert_eq!(standalone.get(&tx_fin, &newer).unwrap().height, 10);

    // Byte budget eviction stays within configured limit.
    let small = TransactionCache::new(700);
    for i in 0u8..8 {
        let id = transaction::Hash([10 + i; 32]);
        let _ = small
            .get_or_fetch(
                id,
                || newer.clone(),
                || async move {
                    Ok(Some(RawMinedTransaction {
                        data: vec![i; 64],
                        height: block::Height(5),
                        block_hash: None,
                    }))
                },
                |_, _| async { BlockCheck::Canonical },
            )
            .await
            .unwrap();
    }
    assert!(small.bytes() <= 700);
    assert!(small.len() <= 2);
}

#[tokio::test]
async fn tx_cache_retries_negative_lookup_when_tip_advances_mid_flight() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    let tx_new = transaction::Hash([0x55; 32]);
    let (entered, release) = backend.set_gate();
    let caller = {
        let svc = ctx.service.clone();
        tokio::spawn(async move { svc.transaction(tx_filter(tx_new)).await })
    };
    entered.notified().await;
    backend.insert_tx(
        tx_new,
        RawMinedTransaction { data: vec![0xcc; 32], height: block::Height(151), block_hash: None },
    );
    ctx.follower
        .publish_head(ctx.state, (141..=151).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    release.notify_waiters();

    let reply = caller.await.unwrap().unwrap();
    assert_eq!(reply.height, 151);
    assert_eq!(reply.data, vec![0xcc; 32]);
}

#[tokio::test]
async fn tx_cache_does_not_retain_in_flight_tx_across_deep_recovery() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    let tx_id = transaction::Hash([0x66; 32]);
    backend.insert_tx(
        tx_id,
        RawMinedTransaction {
            data: vec![0x11; 32],
            height: block::Height(10),
            block_hash: Some(hash(10)),
        },
    );

    let (entered, release) = backend.set_gate();
    let caller = {
        let svc = ctx.service.clone();
        tokio::spawn(async move { svc.transaction(tx_filter(tx_id)).await })
    };
    entered.notified().await;

    // Entering recovery while the pre-recovery fetch is in flight: a request arriving during
    // recovery must fail closed with UNAVAILABLE instead of joining the pre-recovery flight or
    // bypassing admission.
    ctx.follower.begin_recovery();
    backend.insert_tx(
        tx_id,
        RawMinedTransaction {
            data: vec![0x22; 32],
            height: block::Height(10),
            block_hash: Some(hash(10)),
        },
    );
    let during_recovery =
        tokio::time::timeout(Duration::from_secs(2), ctx.service.transaction(tx_filter(tx_id)))
            .await
            .unwrap()
            .unwrap_err();
    assert_eq!(during_recovery.code(), tonic::Code::Unavailable);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 1);

    // Recovery finishes before the pre-recovery fetch returns: the pre-recovery caller must fail
    // with UNAVAILABLE rather than delivering or caching pre-recovery data.
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    release.notify_waiters();
    assert_eq!(caller.await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);

    // Next request fetches and caches the post-recovery transaction cleanly.
    let after = ctx.service.transaction(tx_filter(tx_id)).await.unwrap();
    assert_eq!(after.data, vec![0x22; 32]);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 2);
    let cached = ctx.service.transaction(tx_filter(tx_id)).await.unwrap();
    assert_eq!(cached.data, vec![0x22; 32]);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn tx_cache_disabled_still_coalesces_misses_under_bounded_admission() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();
    let service = ctx.service.with_cache_config(CacheConfig::disabled());

    let tx_id = transaction::Hash([0x99; 32]);
    backend.insert_tx(
        tx_id,
        RawMinedTransaction {
            data: vec![0x77; 32],
            height: block::Height(10),
            block_hash: Some(hash(10)),
        },
    );

    let (entered, release) = backend.set_gate();
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let svc = service.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            svc.transaction(tx_filter(tx_id)).await.unwrap()
        }));
    }
    entered.notified().await;
    release.notify_waiters();
    for handle in handles {
        assert_eq!(handle.await.unwrap().data, vec![0x77; 32]);
    }
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn tx_cache_does_not_admit_unfinalized_tx_when_chain_advances_mid_fetch() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    // At snapshot time durable_tip is 140 (finalized <= 40), so height 145 is unfinalized.
    let tx_orphan = transaction::Hash([0x77; 32]);
    backend.insert_tx(
        tx_orphan,
        RawMinedTransaction { data: vec![0x33; 32], height: block::Height(145), block_hash: None },
    );

    let (entered, release) = backend.set_gate();
    let caller = {
        let svc = ctx.service.clone();
        tokio::spawn(async move { svc.transaction(tx_filter(tx_orphan)).await.unwrap() })
    };
    entered.notified().await;

    // Advance durable_tip past 145 + SEAL_DEPTH without bumping deep_reorg_epoch.
    let committed = ctx
        .index
        .replace_mutable_suffix(
            ctx.state.generation(),
            BlockId::new(140, hash(140)),
            (141..=250).map(|h| record(h, Vec::new())).collect(),
            None,
        )
        .unwrap();
    ctx.follower.publish_head(committed, Vec::new()).unwrap();
    release.notify_waiters();
    assert_eq!(caller.await.unwrap().height, 145);

    // Because height 145 was not finalized before the fetch started, the cache must not retain it.
    backend.txs.lock().unwrap().remove(&tx_orphan);
    let status = ctx.service.transaction(tx_filter(tx_orphan)).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn tx_cache_verifies_canonical_block_hash_before_caching() {
    let backend = CountingTreeBackend::default();
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    let tx_bad = transaction::Hash([0x88; 32]);
    let tx_good = transaction::Hash([0x89; 32]);
    let mut wrong_hash = hash(10);
    wrong_hash.0[0] ^= 0xff;
    backend.insert_tx(
        tx_bad,
        RawMinedTransaction {
            data: vec![0x44; 32],
            height: block::Height(10),
            block_hash: Some(wrong_hash),
        },
    );
    backend.insert_tx(
        tx_good,
        RawMinedTransaction {
            data: vec![0x55; 32],
            height: block::Height(10),
            block_hash: Some(hash(10)),
        },
    );

    // Mismatched block_hash fails with UNAVAILABLE and is never cached — even when LRU caching is
    // disabled (`--tx-cache-bytes=0`).
    assert_eq!(
        ctx.service.transaction(tx_filter(tx_bad)).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(
        ctx.service.transaction(tx_filter(tx_bad)).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    let disabled = ctx.service.clone().with_cache_config(CacheConfig::disabled());
    assert_eq!(
        disabled.transaction(tx_filter(tx_bad)).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 3);

    // Matching canonical block_hash is served and cached.
    assert_eq!(ctx.service.transaction(tx_filter(tx_good)).await.unwrap().height, 10);
    assert_eq!(ctx.service.transaction(tx_filter(tx_good)).await.unwrap().height, 10);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn shared_result_waiters_are_bounded_and_release_capacity() {
    let followers = Followers::default();
    let mut waiting = Vec::new();
    for _ in 0..MAX_WAITING_LEADERS {
        let mut waiter = Box::pin(followers.wait(std::future::pending::<()>()));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        waiting.push(waiter);
    }
    assert_eq!(followers.wait(async {}).await, Err(FlightSaturated));
    assert_eq!(waiting.pop().unwrap().await, Err(FlightSaturated));
    assert_eq!(followers.wait(async {}).await, Ok(()));
    drop(waiting);
    assert_eq!(followers.0.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn single_flight_bounds_wait_queue_and_times_out_distinct_misses() {
    let flights = Arc::new(SingleFlight::<u32, u32>::with_limits(1, 1, Duration::from_millis(40)));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    // Occupy the single leader slot with key 1.
    let leader = {
        let flights = Arc::clone(&flights);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        tokio::spawn(async move {
            flights
                .run(1, || async move {
                    entered.notify_one();
                    release.notified().await;
                    100
                })
                .await
        })
    };
    entered.notified().await;

    // Callers joining key 1 do not consume a leader slot or a distinct-key waiter slot.
    let coalesced_a = {
        let flights = Arc::clone(&flights);
        tokio::spawn(async move { flights.run(1, || async { 999 }).await })
    };
    let coalesced_b = {
        let flights = Arc::clone(&flights);
        tokio::spawn(async move { flights.run(1, || async { 888 }).await })
    };

    // Key 2 occupies the single distinct-key waiter slot while waiting for key 1.
    let queued = {
        let flights = Arc::clone(&flights);
        tokio::spawn(async move { flights.run(2, || async { 200 }).await })
    };
    tokio::time::sleep(Duration::from_millis(5)).await;

    // Key 3 exceeds max_waiters and fails fast immediately with FlightSaturated.
    assert_eq!(flights.run(3, || async { 300 }).await, Err(FlightSaturated));

    // Key 2 times out after admit_timeout and releases its waiter slot.
    assert_eq!(queued.await.unwrap(), Err(FlightSaturated));

    // Releasing key 1 delivers the coalesced value to all waiters and restores leader admission.
    release.notify_waiters();
    assert_eq!(leader.await.unwrap(), Ok(100));
    assert_eq!(coalesced_a.await.unwrap(), Ok(100));
    assert_eq!(coalesced_b.await.unwrap(), Ok(100));
    assert_eq!(flights.run(3, || async { 300 }).await, Ok(300));
}

#[tokio::test]
async fn taddress_stream_drop_cancels_pending_transaction_lookup() {
    let tx_id = transaction::Hash([0xa4; 32]);
    let backend = CountingTreeBackend {
        tip_height: Some(block::Height(150)),
        address_txs: Arc::new(Mutex::new(vec![tx_id])),
        ..Default::default()
    };
    backend.insert_tx(
        tx_id,
        RawMinedTransaction {
            data: vec![0x42; 32],
            height: block::Height(10),
            block_hash: Some(hash(10)),
        },
    );
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, backend.clone()).await;
    ctx.follower
        .publish_head(ctx.state, (141..=150).map(|h| record(h, Vec::new())).collect())
        .unwrap();

    // Gate the stream's transaction fetch, then drop the stream before the backend replies.
    let (entered, _never_released) = backend.set_gate();
    let stream = ctx
        .service
        .taddress_transactions(proto::TransparentAddressBlockFilter {
            address: "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs".to_owned(),
            range: Some(proto::BlockRange {
                start: Some(proto::BlockId { height: 0, hash: Vec::new() }),
                end: Some(proto::BlockId { height: 150, hash: Vec::new() }),
                pool_types: Vec::new(),
            }),
        })
        .await
        .unwrap();
    entered.notified().await;
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 1);

    drop(stream);

    // Because dropping the stream closes `sender`, the detached producer cancels `mined_transaction`
    // and releases the single-flight leader slot so a new same-key lookup completes immediately.
    let reply =
        tokio::time::timeout(Duration::from_secs(2), ctx.service.transaction(tx_filter(tx_id)))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(reply.data, vec![0x42; 32]);
    assert_eq!(backend.tx_calls.load(Ordering::SeqCst), 2);
}

// Hold one computation open. A duplicate waiter must leave the second slot available.
#[tokio::test]
async fn duplicate_tree_requests_use_only_the_leader_slot() {
    let backend = CountingTreeBackend::default();
    let ctx = EphemeralService::with_backend(&[], None, backend.clone()).await;
    ctx.follower.publish_head(ctx.state, vec![record(0, Vec::new())]).unwrap();
    let service =
        ctx.service.with_work_limits(WorkLimits::default().with_tree_state(NonZeroUsize::new(2)));

    for subtree in [false, true] {
        let request = || async {
            if subtree {
                drop(
                    service
                        .subtree_roots(proto::GetSubtreeRootsArg {
                            shielded_protocol: proto::ShieldedProtocol::Sapling as i32,
                            ..Default::default()
                        })
                        .await
                        .unwrap(),
                );
            } else {
                service.latest_tree_state().await.unwrap();
            }
        };
        let (entered, release) = backend.set_gate();
        let leader = request();
        let duplicate = request();
        tokio::pin!(leader, duplicate);
        tokio::select! {
            () = &mut leader => panic!("leader must wait for the backend"),
            () = entered.notified() => {}
        }
        assert!(futures_util::poll!(&mut duplicate).is_pending());
        let limit = service.work_limit(WorkClass::TreeState);
        let spare = tokio::time::timeout(Duration::ZERO, limit.admit()).await.unwrap().unwrap();
        assert!(futures_util::poll!(Box::pin(limit.admit())).is_pending());
        drop(spare);
        release.notify_one();
        tokio::join!(leader, duplicate);
    }
    assert_eq!(backend.tree_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.subtree_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn history_backpressure_does_not_block_address_queries() {
    let tx_id = transaction::Hash([7; 32]);
    let backend = CountingTreeBackend {
        tip_height: Some(block::Height(1)),
        address_txs: Arc::new(Mutex::new(vec![tx_id; 3])),
        ..Default::default()
    };
    backend.insert_tx(
        tx_id,
        RawMinedTransaction { data: vec![1], height: block::Height(0), block_hash: Some(hash(0)) },
    );
    let ctx = EphemeralService::with_backend(&[], None, backend.clone()).await;
    let service =
        ctx.service.with_work_limits(WorkLimits::default().with_address(NonZeroUsize::new(1)));
    let address = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs".to_owned();
    let history = service
        .taddress_transactions(proto::TransparentAddressBlockFilter {
            address: address.clone(),
            range: Some(proto::BlockRange::default()),
        })
        .await
        .unwrap();
    // Two lookups fill the one-item channel and leave the producer waiting for a reader.
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.tx_calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let streams = service.work_limit(WorkClass::AddressHistory);
    assert!(futures_util::poll!(Box::pin(streams.admit())).is_pending());
    tokio::time::timeout(Duration::from_secs(1), async {
        service.taddress_balance(vec![address.clone()]).await.unwrap();
        service
            .address_utxos(proto::GetAddressUtxosArg {
                addresses: vec![address],
                ..Default::default()
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
    drop(history);
    let _next =
        tokio::time::timeout(Duration::from_secs(1), streams.admit()).await.unwrap().unwrap();
}
