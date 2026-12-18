use std::{
    collections::{HashMap, HashSet},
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
use crate::test_utils::{Client, EphemeralService, LocalServer, hash};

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

    let fh = FinalizedHeights::new(16);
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

    // Waiters joining the active key 1 coalesce without consuming leader or waiter slots.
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_state_cache_lru_evicts_least_recently_used_and_preserves_indexed_priority() {
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, CountingTreeBackend::default()).await;
    let snapshot = ctx.service.snapshot();

    let state = |height: u64, tag: &str| {
        Arc::new(proto::TreeState {
            network: "main".into(),
            height,
            hash: hash(height as u32).to_string(),
            time: height as u32,
            sapling_tree: tag.into(),
            orchard_tree: String::new(),
            ironwood_tree: String::new(),
        })
    };

    // Capacity 0 disables caching completely.
    let disabled = TreeStateCache::new(0);
    disabled.insert(1, hash(1), state(1, "disabled"), TreeStateSource::Indexed, &snapshot);
    assert_eq!(disabled.len(), 0);
    assert!(disabled.get_by_hash(&hash(1)).is_none());
    assert!(disabled.get_finalized_height(1, &snapshot).is_none());

    // Capacity 1 retains only the newest entry.
    let single = TreeStateCache::new(1);
    single.insert(1, hash(1), state(1, "one"), TreeStateSource::Indexed, &snapshot);
    single.insert(2, hash(2), state(2, "two"), TreeStateSource::Indexed, &snapshot);
    assert_eq!(single.len(), 1);
    assert!(single.get_by_hash(&hash(1)).is_none());
    assert_eq!(single.get_finalized_height(2, &snapshot).unwrap().sapling_tree, "two");

    let cache = Arc::new(TreeStateCache::new(2));
    cache.insert(1, hash(1), state(1, "backend-1"), TreeStateSource::Backend, &snapshot);
    cache.insert(2, hash(2), state(2, "indexed-2"), TreeStateSource::Indexed, &snapshot);
    assert_eq!(cache.len(), 2);

    // Backend insert must not overwrite an Indexed entry, and Indexed supersedes Backend.
    cache.insert(2, hash(2), state(2, "backend-2"), TreeStateSource::Backend, &snapshot);
    assert_eq!(cache.get_by_hash(&hash(2)).unwrap().sapling_tree, "indexed-2");
    cache.insert(1, hash(1), state(1, "indexed-1"), TreeStateSource::Indexed, &snapshot);
    assert_eq!(cache.get_by_hash(&hash(1)).unwrap().sapling_tree, "indexed-1");

    // Touching height 1 via shared read makes height 2 the LRU victim when height 3 enters.
    assert_eq!(cache.get_finalized_height(1, &snapshot).unwrap().sapling_tree, "indexed-1");
    cache.insert(3, hash(3), state(3, "indexed-3"), TreeStateSource::Indexed, &snapshot);
    assert_eq!(cache.len(), 2);
    assert!(cache.get_by_hash(&hash(2)).is_none());
    assert_eq!(cache.get_finalized_height(1, &snapshot).unwrap().sapling_tree, "indexed-1");
    assert_eq!(cache.get_finalized_height(3, &snapshot).unwrap().sapling_tree, "indexed-3");

    // Failed compute (such as INTERNAL from a damaged/noncanonical LMDB tree row) is never cached.
    let err = cache
        .get_or_compute(4, hash(4), &snapshot, || async {
            Err(tonic::Status::internal("damaged tree row"))
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(cache.get_by_hash(&hash(4)).is_none());

    // Real parallel OS threads overlap shared reads with a concurrent writer without blocking or
    // corrupting recency/entries.
    let concurrent = Arc::new(TreeStateCache::new(16));
    concurrent.insert(1, hash(1), state(1, "hot-1"), TreeStateSource::Indexed, &snapshot);
    let os_barrier = std::sync::Barrier::new(5);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let cache = Arc::clone(&concurrent);
            let snapshot = snapshot.clone();
            let barrier = &os_barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..128 {
                    if let Some(hit) = cache.get_finalized_height(1, &snapshot) {
                        assert_eq!(hit.sapling_tree, "hot-1");
                    }
                }
            });
        }
        let cache = Arc::clone(&concurrent);
        let snapshot = snapshot.clone();
        let barrier = &os_barrier;
        scope.spawn(move || {
            barrier.wait();
            for h in 2u32..32 {
                let s = Arc::new(proto::TreeState {
                    network: "main".into(),
                    height: u64::from(h),
                    hash: hash(h).to_string(),
                    time: h,
                    sapling_tree: format!("entry-{h}"),
                    orchard_tree: String::new(),
                    ironwood_tree: String::new(),
                });
                cache.insert(h, hash(h), s, TreeStateSource::Indexed, &snapshot);
            }
        });
    });
    assert!(concurrent.len() <= 16);
}

#[tokio::test]
async fn finalized_heights_evicts_lru_fast_paths_same_hash_and_replaces_changed_hash() {
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, CountingTreeBackend::default()).await;
    let snapshot = ctx.service.snapshot();

    let heights = FinalizedHeights::new(2);
    heights.insert(1, hash(1), &snapshot);
    heights.insert(2, hash(2), &snapshot);

    // Re-inserting the same hash takes the shared-read fast path and refreshes recency so height 2
    // becomes the LRU victim when height 3 enters.
    heights.insert(1, hash(1), &snapshot);
    heights.insert(3, hash(3), &snapshot);
    assert_eq!(heights.get(1, &snapshot), Some(hash(1)));
    assert_eq!(heights.get(2, &snapshot), None);
    assert_eq!(heights.get(3, &snapshot), Some(hash(3)));

    // Replacing a height with a different hash updates the stored hash under the write lock.
    heights.insert(3, hash(99), &snapshot);
    assert_eq!(heights.get(3, &snapshot), Some(hash(99)));

    // Advancing deep_reorg_epoch invalidates prior entries; a stale snapshot cannot overwrite a
    // newer epoch.
    let mut next_epoch = snapshot.clone();
    next_epoch.deep_reorg_epoch += 1;
    assert_eq!(heights.get(1, &next_epoch), None);
    heights.insert(1, hash(101), &next_epoch);
    heights.insert(1, hash(1), &snapshot);
    assert_eq!(heights.get(1, &next_epoch), Some(hash(101)));
}

#[tokio::test]
async fn tx_cache_lru_evicts_least_recently_used_within_byte_budget() {
    let records: Vec<_> = (0..=140).map(|h| record(h, Vec::new())).collect();
    let ctx = EphemeralService::with_backend(&records, None, CountingTreeBackend::default()).await;
    let snapshot = ctx.service.snapshot();

    async fn insert_tx(
        cache: &TransactionCache,
        snap: &ServingSnapshot,
        txid: transaction::Hash,
        payload: Vec<u8>,
    ) -> proto::RawTransaction {
        cache
            .get_or_fetch(
                txid,
                || snap.clone(),
                || {
                    let payload = payload.clone();
                    async move {
                        Ok(Some(RawMinedTransaction {
                            data: payload,
                            height: block::Height(10),
                            block_hash: None,
                        }))
                    }
                },
                |_, _| async { BlockCheck::Canonical },
            )
            .await
            .unwrap()
            .unwrap()
    }

    // Each 64-byte tx accounts for 64 + 256 = 320 bytes; budget 640 fits 2 entries exactly.
    let cache = TransactionCache::new(640);
    let tx_a = transaction::Hash([0xa1; 32]);
    let tx_b = transaction::Hash([0xb2; 32]);
    let tx_c = transaction::Hash([0xc3; 32]);
    insert_tx(&cache, &snapshot, tx_a, vec![1u8; 64]).await;
    insert_tx(&cache, &snapshot, tx_b, vec![2u8; 64]).await;
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.bytes(), 640);

    // Oversize payload (641 bytes accounted > 640 budget) is returned but not cached and must not
    // evict existing entries.
    let tx_huge = transaction::Hash([0xee; 32]);
    let huge = insert_tx(&cache, &snapshot, tx_huge, vec![9u8; 385]).await;
    assert_eq!(huge.data.len(), 385);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.bytes(), 640);
    assert!(cache.get(&tx_huge, &snapshot).is_none());

    // Touch tx_a so tx_b is the least recently used entry; a 64-byte tx_c (320 accounted bytes)
    // evicts only tx_b and keeps tx_a.
    assert_eq!(cache.get(&tx_a, &snapshot).unwrap().data, vec![1u8; 64]);
    insert_tx(&cache, &snapshot, tx_c, vec![3u8; 64]).await;
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.bytes(), 640);
    assert!(cache.get(&tx_b, &snapshot).is_none());
    assert_eq!(cache.get(&tx_a, &snapshot).unwrap().data, vec![1u8; 64]);
    assert_eq!(cache.get(&tx_c, &snapshot).unwrap().data, vec![3u8; 64]);

    // A 65-byte payload (321 accounted bytes, 1 byte over half the budget) cannot coexist with
    // either 320-byte entry, so it evicts both tx_c and tx_a in one insert.
    let tx_d = transaction::Hash([0xd4; 32]);
    insert_tx(&cache, &snapshot, tx_d, vec![4u8; 65]).await;
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.bytes(), 321);
    assert!(cache.get(&tx_a, &snapshot).is_none());
    assert!(cache.get(&tx_c, &snapshot).is_none());
    assert_eq!(cache.get(&tx_d, &snapshot).unwrap().data, vec![4u8; 65]);

    // Multi-victim displacement with O(1) LruCache eviction: fill 512 small entries, then insert
    // one large entry that displaces all of them.
    let large_budget = 512 * 320;
    let bulk = TransactionCache::new(large_budget);
    for i in 0..512u32 {
        let mut id = [0u8; 32];
        id[..4].copy_from_slice(&i.to_le_bytes());
        insert_tx(&bulk, &snapshot, transaction::Hash(id), vec![0x11; 64]).await;
    }
    assert_eq!(bulk.len(), 512);
    assert_eq!(bulk.bytes(), large_budget);

    let big_id = transaction::Hash([0xff; 32]);
    let big_len = large_budget - 256;
    insert_tx(&bulk, &snapshot, big_id, vec![0x22; big_len]).await;
    assert_eq!(bulk.len(), 1);
    assert_eq!(bulk.bytes(), large_budget);
    assert_eq!(bulk.get(&big_id, &snapshot).unwrap().data.len(), big_len);
}
