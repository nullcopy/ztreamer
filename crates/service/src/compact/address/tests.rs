use std::{
    collections::HashSet,
    ops::RangeInclusive,
    sync::{Arc, Mutex},
    time::Duration,
};

use sapling_crypto::Node as SaplingNode;
use tokio::sync::{mpsc, watch};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tonic::Request;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block, ironwood, orchard,
    parameters::Network,
    serialization::{ZcashDeserialize as _, ZcashSerialize as _},
    subtree::NoteCommitmentSubtreeIndex,
    transaction::{self, Transaction, UnminedTx},
    transparent,
};
use zakura_test::vectors::BLOCK_MAINNET_949496_BYTES;
use ztreamer_backend::{
    AddressUtxo, AddressUtxoOutput, BackendError, BlockHandle, MinedTransaction, PqLock,
    StandardFee, StateBackend, Submission, Subtrees, TransparentAddress, TreeState,
};
use ztreamer_index::index::Index;
use ztreamer_protocol::{proto, wire::compact_tx_streamer_server::CompactTxStreamer as _};
use ztreamer_sync::head::ServingSnapshot;

use crate::{
    CompactService,
    test_utils::{Client, EmptyChain, LocalServer},
};

const LEGACY_MAINNET_ADDRESS: &str = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs";

fn sample_pq_lock() -> PqLock {
    PqLock::new(0, 1, std::array::from_fn(|i| (i as u8).wrapping_mul(11).wrapping_add(5))).unwrap()
}

fn sample_pq_address(network: &Network) -> TransparentAddress {
    TransparentAddress::pq(network, sample_pq_lock())
}

#[derive(Clone)]
struct PqMockBackend {
    pq_enabled: bool,
    /// If `Some`, only format-0 PQ schemes in this set are indexed; others return `Unimplemented`.
    /// If `None`, all format-0 PQ schemes are covered.
    indexed_schemes: Option<HashSet<u8>>,
    utxos: Vec<AddressUtxo>,
    history: Arc<Mutex<HistoryState>>,
}

struct HistoryState {
    tip: u32,
    indexed: u32,
    fork: u8,
    transactions: Vec<(u32, Arc<Transaction>)>,
    lookups: Vec<RangeInclusive<block::Height>>,
}

impl Default for HistoryState {
    fn default() -> Self {
        Self { tip: 100, indexed: 100, fork: 1, transactions: Vec::new(), lookups: Vec::new() }
    }
}

impl HistoryState {
    fn hash(&self, height: u32) -> block::Hash {
        let mut hash = [self.fork; 32];
        hash[..4].copy_from_slice(&height.to_le_bytes());
        block::Hash(hash)
    }
}

impl PqMockBackend {
    fn check_schemes<'a>(
        &self,
        addresses: impl IntoIterator<Item = &'a TransparentAddress>,
    ) -> Result<(), BackendError> {
        let Some(indexed) = &self.indexed_schemes else {
            return Ok(());
        };
        for address in addresses {
            if let Some(lock) = address.pq_lock()
                && !indexed.contains(&lock.scheme)
            {
                return Err(BackendError::Unimplemented(format!(
                    "scheme {} is not indexed",
                    lock.scheme
                )));
            }
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl StateBackend for PqMockBackend {
    fn network(&self) -> Network {
        Network::Mainnet
    }

    fn supports_pq_transparent(&self) -> bool {
        self.pq_enabled
    }

    fn check_transparent_address(&self, address: &TransparentAddress) -> Result<(), BackendError> {
        if address.is_pq() && !self.pq_enabled {
            return Err(BackendError::Unimplemented("PQ disabled".into()));
        }
        self.check_schemes([address])
    }

    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
        Ok(Some(block::Height(self.history.lock().unwrap().tip)))
    }

    async fn pq_history_tip(&self) -> Result<(block::Height, block::Hash), BackendError> {
        let state = self.history.lock().unwrap();
        Ok((block::Height(state.tip), state.hash(state.tip)))
    }

    async fn pq_indexed_hash(&self, height: block::Height) -> Result<block::Hash, BackendError> {
        let state = self.history.lock().unwrap();
        if height.0 > state.indexed.min(state.tip) {
            return Err(BackendError::Unavailable("index behind".into()));
        }
        Ok(state.hash(height.0))
    }

    async fn block(&self, hash: block::Hash) -> Result<Option<BlockHandle>, BackendError> {
        EmptyChain.block(hash).await
    }

    async fn block_at_height(
        &self,
        height: block::Height,
    ) -> Result<Option<BlockHandle>, BackendError> {
        EmptyChain.block_at_height(height).await
    }

    async fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<MinedTransaction>, BackendError> {
        let state = self.history.lock().unwrap();
        Ok(state.transactions.iter().find(|(_, tx)| tx.hash() == hash).map(|(height, tx)| {
            MinedTransaction { transaction: Arc::clone(tx).into(), height: block::Height(*height) }
        }))
    }

    async fn tree_state(&self, hash: block::Hash) -> Result<TreeState, BackendError> {
        EmptyChain.tree_state(hash).await
    }

    async fn sapling_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<SaplingNode>, BackendError> {
        EmptyChain.sapling_subtrees(start, limit).await
    }

    async fn orchard_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<orchard::tree::Node>, BackendError> {
        EmptyChain.orchard_subtrees(start, limit).await
    }

    async fn ironwood_subtrees(
        &self,
        start: NoteCommitmentSubtreeIndex,
        limit: Option<NoteCommitmentSubtreeIndex>,
    ) -> Result<Subtrees<ironwood::tree::Node>, BackendError> {
        EmptyChain.ironwood_subtrees(start, limit).await
    }

    async fn address_transaction_ids(
        &self,
        address: TransparentAddress,
        heights: RangeInclusive<block::Height>,
    ) -> Result<Vec<transaction::Hash>, BackendError> {
        self.check_schemes(std::iter::once(&address))?;
        if address.is_pq() {
            let mut state = self.history.lock().unwrap();
            let ids = state
                .transactions
                .iter()
                .filter(|(height, _)| heights.contains(&block::Height(*height)))
                .map(|(_, tx)| tx.hash())
                .collect();
            state.lookups.push(heights);
            Ok(ids)
        } else {
            Ok(Vec::new())
        }
    }

    async fn address_balance(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Amount<NonNegative>, BackendError> {
        self.check_schemes(&addresses)?;
        let total: u64 = self
            .utxos
            .iter()
            .filter(|utxo| addresses.contains(&utxo.address))
            .map(|utxo| u64::from(utxo.output.value()))
            .sum();
        Ok(Amount::try_from(total).unwrap())
    }

    async fn address_utxos(
        &self,
        addresses: HashSet<TransparentAddress>,
    ) -> Result<Vec<AddressUtxo>, BackendError> {
        self.check_schemes(&addresses)?;
        Ok(self.utxos.iter().filter(|utxo| addresses.contains(&utxo.address)).cloned().collect())
    }

    async fn mempool_transactions(&self) -> Result<Vec<UnminedTx>, BackendError> {
        EmptyChain.mempool_transactions().await
    }

    async fn submit_transaction(
        &self,
        transaction: Transaction,
    ) -> Result<Submission, BackendError> {
        EmptyChain.submit_transaction(transaction).await
    }

    async fn standard_fee(&self) -> Result<StandardFee, BackendError> {
        EmptyChain.standard_fee().await
    }
}

fn service_with_backend(backend: PqMockBackend) -> (CompactService, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let index =
        Arc::new(Index::open(dir.path(), 10 << 20, "Mainnet", block::Hash([9; 32])).unwrap());
    let state = index.state().unwrap();
    let (tx, rx) = watch::channel(ServingSnapshot::from(state));
    tx.send_modify(|snapshot| snapshot.tip_fresh = true);
    let service = CompactService::with_backend(index, rx, "main", backend);
    (service, dir)
}

fn block_filter(address: String) -> proto::TransparentAddressBlockFilter {
    proto::TransparentAddressBlockFilter {
        address,
        range: Some(proto::BlockRange {
            start: Some(proto::BlockId { height: 1, hash: Vec::new() }),
            end: Some(proto::BlockId { height: 100, hash: Vec::new() }),
            pool_types: Vec::new(),
        }),
    }
}

fn history_service() -> (CompactService, tempfile::TempDir, Arc<Mutex<HistoryState>>) {
    let history = Arc::new(Mutex::new(HistoryState::default()));
    let (service, dir) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history: Arc::clone(&history),
        utxos: Vec::new(),
    });
    (service, dir, history)
}

fn pq_request(start: u64, end: Option<u64>) -> proto::TransparentAddressBlockFilter {
    let id = |height| proto::BlockId { height, hash: Vec::new() };
    proto::TransparentAddressBlockFilter {
        address: sample_pq_address(&Network::Mainnet).to_string(),
        range: Some(proto::BlockRange {
            start: Some(id(start)),
            end: end.map(id),
            pool_types: Vec::new(),
        }),
    }
}

async fn history(
    service: &CompactService,
    txids: bool,
    filter: proto::TransparentAddressBlockFilter,
) -> Result<ztreamer_protocol::RpcStream<proto::RawTransaction>, tonic::Status> {
    let request = Request::new(filter);
    if txids {
        service.get_taddress_txids(request).await
    } else {
        service.get_taddress_transactions(request).await
    }
    .map(tonic::Response::into_inner)
}

#[tokio::test]
async fn pq_history_requires_height_bounds_and_never_clamps_or_reverses() {
    let (service, _dir, state) = history_service();
    for txids in [false, true] {
        for start in [95, 101] {
            let err = history(&service, txids, pq_request(start, Some(105))).await.err().unwrap();
            assert_eq!(err.code(), tonic::Code::Unavailable);
        }
        let mut no_start = pq_request(1, None);
        no_start.range.as_mut().unwrap().start = None;
        let mut start_hash = pq_request(1, None);
        start_hash.range.as_mut().unwrap().start.as_mut().unwrap().hash = vec![7; 32];
        let mut end_hash = pq_request(1, Some(0));
        end_hash.range.as_mut().unwrap().end.as_mut().unwrap().hash = vec![7; 32];
        for request in [
            no_start,
            start_hash,
            end_hash,
            pq_request(101, Some(100)),
            pq_request(1, Some(u64::MAX)),
        ] {
            let err = history(&service, txids, request).await.err().unwrap();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
        }
        for end in [None, Some(0)] {
            let mut rows = history(&service, txids, pq_request(101, end)).await.unwrap();
            assert!(rows.next().await.is_none());
        }
    }
    assert!(state.lock().unwrap().lookups.is_empty());
}

#[tokio::test]
async fn empty_pq_history_needs_index_coverage_and_a_canonical_end_at_eof() {
    for txids in [false, true] {
        for end in [None, Some(0), Some(100)] {
            let (service, _dir, state) = history_service();
            state.lock().unwrap().indexed = 99;
            let err = history(&service, txids, pq_request(99, end)).await.err().unwrap();
            assert_eq!(err.code(), tonic::Code::Unavailable);
            let mut rows = history(&service, txids, pq_request(99, Some(99))).await.unwrap();
            assert!(rows.next().await.is_none());

            state.lock().unwrap().indexed = 100;
            let mut empty = history(&service, txids, pq_request(99, end)).await.unwrap();
            state.lock().unwrap().fork += 1;
            assert_eq!(empty.next().await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);
        }
    }
}

#[tokio::test]
async fn pq_history_pins_the_tip_and_deduplicates_in_chain_order() {
    let block = block::Block::zcash_deserialize(BLOCK_MAINNET_949496_BYTES.as_slice()).unwrap();
    let (first, second) = (&block.transactions[0], &block.transactions[1]);
    for txids in [false, true] {
        for end in [None, Some(0), Some(100)] {
            let (service, _dir, state) = history_service();
            state.lock().unwrap().transactions = vec![
                (99, first.clone()),
                (100, second.clone()),
                (99, first.clone()),
                (100, second.clone()),
            ];
            let mut rows = history(&service, txids, pq_request(99, end)).await.unwrap();
            {
                let mut state = state.lock().unwrap();
                assert_eq!(state.lookups, [block::Height(99)..=block::Height(100)]);
                state.tip = 101;
                state.indexed = 101;
            }
            for (height, tx) in [(99, first), (100, second)] {
                let row = rows.next().await.unwrap().unwrap();
                assert_eq!(row.height, height);
                assert_eq!(row.data, tx.zcash_serialize_to_vec().unwrap());
            }
            assert!(rows.next().await.is_none());
        }
    }
}

#[tokio::test]
async fn pq_history_fails_on_a_reorg_or_invalid_transaction_after_a_prefix() {
    let block = block::Block::zcash_deserialize(BLOCK_MAINNET_949496_BYTES.as_slice()).unwrap();
    for txids in [false, true] {
        let changes: [fn(&mut HistoryState); 5] = [
            |state| state.fork += 1,
            |state| state.transactions.truncate(1),
            |state| state.transactions[1].0 = 98,
            |state| state.transactions[1].0 = 101,
            |state| state.transactions[1].0 = 0,
        ];
        for change in changes {
            let (service, _dir, state) = history_service();
            state.lock().unwrap().transactions =
                vec![(99, block.transactions[0].clone()), (100, block.transactions[1].clone())];
            let mut rows = history(&service, txids, pq_request(99, Some(100))).await.unwrap();
            assert_eq!(rows.next().await.unwrap().unwrap().height, 99);
            change(&mut state.lock().unwrap());
            assert_eq!(rows.next().await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);
        }
        let (service, _dir, state) = history_service();
        state.lock().unwrap().transactions = vec![(100, block.transactions[0].clone())];
        let mut rows = history(&service, txids, pq_request(100, Some(100))).await.unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().height, 100);
        state.lock().unwrap().indexed = 99;
        assert_eq!(rows.next().await.unwrap().unwrap_err().code(), tonic::Code::Unavailable);
    }
}

#[tokio::test]
#[allow(deprecated)] // Both history RPCs have the same completion guarantee.
async fn remote_pq_history_rejects_a_wrong_block_after_a_row_over_grpc() {
    use serde_json::json;
    use zakura_rpc::client::{GetBlockchainInfoResponse, TransactionObject};
    use ztreamer_remote::{
        RemoteBackend, RpcClient, ZakuraClient,
        test_utils::{MockNode, Reply},
    };

    let block = block::Block::zcash_deserialize(BLOCK_MAINNET_949496_BYTES.as_slice()).unwrap();
    let txs = &block.transactions[..2];
    let ids = [txs[0].hash().to_string(), txs[1].hash().to_string()];
    let mock = MockNode::start(move |_, request| {
        let params = &request.body["params"];
        let result = match request.body["method"].as_str().unwrap() {
            "getblockchaininfo" => {
                let mut info = json!(GetBlockchainInfoResponse::default());
                info["blocks"] = json!(100);
                info["bestblockhash"] = json!(block::Hash([100; 32]).to_string());
                info
            }
            "getblockcount" => json!(100),
            "getblockhash" if params[0] == 0 => json!(Network::Mainnet.genesis_hash().to_string()),
            "getblockhash" => {
                json!(block::Hash([params[0].as_u64().unwrap() as u8; 32]).to_string())
            }
            "getaddressbalance" => json!({"balance": 0, "received": 0}),
            "getaddresstxids" if params[0]["start"] == 99 => {
                assert_eq!(params[0]["end"], 100);
                json!(ids)
            }
            "getaddresstxids" | "getaddressutxos" => json!([]),
            "getrawtransaction" => {
                let i = usize::from(params[0] == ids[1]);
                let tx = &block.transactions[i];
                // Both heights are in range; only the first containing block is canonical.
                json!(TransactionObject::from_transaction(
                    tx,
                    Some(block::Height(99 + i as u32)),
                    Some(1),
                    &Network::Mainnet,
                    None,
                    Some(block::Hash([99; 32])),
                    Some(true),
                    tx.hash(),
                ))
            }
            _ => return Reply::Close,
        };
        Reply::Result(result)
    })
    .await;
    let node = ZakuraClient::new(RpcClient::new(mock.config()).unwrap());
    let backend = RemoteBackend::connect(node, Network::Mainnet).await.unwrap();
    let ctx = crate::test_utils::EphemeralService::with_backend(&[], None, backend).await;
    let server = LocalServer::serve(ctx.service).await;
    let mut client = Client::connect(server.endpoint.clone()).await.unwrap();
    for mut rows in [
        client.get_taddress_transactions(pq_request(99, None)).await.unwrap().into_inner(),
        client.get_taddress_txids(pq_request(99, Some(0))).await.unwrap().into_inner(),
    ] {
        assert_eq!(rows.message().await.unwrap().unwrap().height, 99);
        assert_eq!(rows.message().await.unwrap_err().code(), tonic::Code::Unavailable);
    }
    drop(client);
    server.stop().await;
}

#[tokio::test]
async fn pq_utxos_balance_and_transactions_work_end_to_end() {
    let block = block::Block::zcash_deserialize(BLOCK_MAINNET_949496_BYTES.as_slice()).unwrap();
    let sample_tx = Arc::clone(&block.transactions[0]);
    let legacy_addr = TransparentAddress::parse(LEGACY_MAINNET_ADDRESS, &Network::Mainnet).unwrap();
    let pq_lock = sample_pq_lock();
    let pq_addr = TransparentAddress::pq(&Network::Mainnet, pq_lock);
    let pq_str = pq_addr.to_string();
    let txid = transaction::Hash([0x5a; 32]);
    let backend = PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history: Arc::new(Mutex::new(HistoryState {
            transactions: vec![(50, sample_tx)],
            ..Default::default()
        })),
        utxos: vec![
            AddressUtxo {
                address: legacy_addr,
                outpoint: transparent::OutPoint { hash: txid, index: 0 },
                output: AddressUtxoOutput::Legacy(transparent::Output {
                    value: Amount::try_from(25_000u64).unwrap(),
                    lock_script: transparent::Script::new(&[0x76, 0xa9]),
                }),
                height: block::Height(50),
            },
            AddressUtxo {
                address: pq_addr,
                outpoint: transparent::OutPoint { hash: txid, index: i32::MAX as u32 },
                output: AddressUtxoOutput::Pq {
                    value: Amount::try_from(100_000u64).unwrap(),
                    lock: pq_lock,
                },
                height: block::Height(50),
            },
        ],
    };
    let (service, _dir) = service_with_backend(backend);

    let info = service.lightd_info();
    assert!(info.pq_transparent_support);
    assert!(!info.pq_compact_support);
    assert_eq!(info.lightwallet_protocol_version, "v0.7.0-pq.1");

    // Unary UTXO RPC with mixed legacy and PQ addresses.
    let arg = proto::GetAddressUtxosArg {
        addresses: vec![LEGACY_MAINNET_ADDRESS.into(), pq_str.clone()],
        start_height: 0,
        max_entries: 0,
    };
    let replies = service.get_address_utxos(Request::new(arg.clone())).await.unwrap().into_inner();
    assert_eq!(replies.address_utxos.len(), 2);

    assert_eq!(replies.address_utxos[0].address, LEGACY_MAINNET_ADDRESS);
    assert_eq!(replies.address_utxos[0].index, 0);
    assert_eq!(replies.address_utxos[0].script, vec![0x76, 0xa9]);
    assert_eq!(replies.address_utxos[0].value_zat, 25_000);
    assert!(replies.address_utxos[0].pq.is_none());

    assert_eq!(replies.address_utxos[1].address, pq_str);
    assert_eq!(replies.address_utxos[1].index, i32::MAX);
    assert!(replies.address_utxos[1].script.is_empty());
    assert_eq!(replies.address_utxos[1].value_zat, 100_000);
    assert_eq!(
        replies.address_utxos[1].pq,
        Some(proto::PqOutputData { format: 0, scheme: 1, commitment: pq_lock.commitment.to_vec() })
    );

    // Streaming UTXO RPC matches unary replies.
    let mut utxo_stream =
        service.get_address_utxos_stream(Request::new(arg)).await.unwrap().into_inner();
    let mut streamed = Vec::new();
    while let Some(item) = utxo_stream.next().await {
        streamed.push(item.unwrap());
    }
    assert_eq!(streamed, replies.address_utxos);

    // Uppercase and lowercase forms of one PQ address deduplicate in balance queries.
    let balance = service
        .taddress_balance(vec![
            LEGACY_MAINNET_ADDRESS.into(),
            pq_str.clone(),
            pq_str.to_ascii_uppercase(),
        ])
        .await
        .unwrap();
    assert_eq!(balance.value_zat, 125_000);
    assert_eq!(
        service.parse_address_syntax(&pq_str).unwrap(),
        service.parse_address_syntax(&pq_str.to_ascii_uppercase()).unwrap()
    );

    // Both history RPC names (`GetTaddressTransactions` and deprecated `GetTaddressTxids`).
    for mut stream in [
        service
            .get_taddress_transactions(Request::new(block_filter(pq_str.clone())))
            .await
            .unwrap()
            .into_inner(),
        service.get_taddress_txids(Request::new(block_filter(pq_str))).await.unwrap().into_inner(),
    ] {
        let raw = stream.next().await.unwrap().unwrap();
        assert_eq!(raw.height, 50);
        assert!(!raw.data.is_empty());
        assert!(stream.next().await.is_none());
    }
}

#[tokio::test]
async fn pq_addresses_return_unimplemented_across_all_address_rpcs_without_backend_support() {
    let pq_str = sample_pq_address(&Network::Mainnet).to_string();
    let (service, _dir) = service_with_backend(PqMockBackend {
        pq_enabled: false,
        indexed_schemes: None,
        utxos: Vec::new(),
        history: Default::default(),
    });
    assert!(!service.lightd_info().pq_transparent_support);
    assert!(!service.lightd_info().pq_compact_support);

    let arg = proto::GetAddressUtxosArg {
        addresses: vec![pq_str.clone()],
        start_height: 0,
        max_entries: 0,
    };
    assert_eq!(
        service.get_address_utxos(Request::new(arg.clone())).await.unwrap_err().code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        service.get_address_utxos_stream(Request::new(arg)).await.err().unwrap().code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        service
            .get_taddress_balance(Request::new(proto::AddressList {
                addresses: vec![pq_str.clone()],
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        service
            .get_taddress_transactions(Request::new(block_filter(pq_str.clone())))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        service.get_taddress_txids(Request::new(block_filter(pq_str))).await.err().unwrap().code(),
        tonic::Code::Unimplemented
    );
}

#[tokio::test]
async fn malformed_wrong_network_and_out_of_range_pq_utxos_return_expected_status() {
    let pq_lock = sample_pq_lock();
    let pq_addr = TransparentAddress::pq(&Network::Mainnet, pq_lock);
    let pq_test = sample_pq_address(&Network::new_default_testnet()).to_string();
    let (service, _dir) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history: Default::default(),
        utxos: vec![AddressUtxo {
            address: pq_addr,
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0x99; 32]),
                index: i32::MAX as u32 + 1,
            },
            output: AddressUtxoOutput::Pq {
                value: Amount::try_from(1_000u64).unwrap(),
                lock: pq_lock,
            },
            height: block::Height(50),
        }],
    });

    // Wrong-network, malformed, and retired `tpq1...` PQ addresses fail with InvalidArgument.
    assert_eq!(
        service.parse_address_syntax(&pq_test).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        service.parse_address_syntax("tu1qqqqqqqq").unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        service
            .parse_address_syntax(
                "tpq1qpqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqcu3qd"
            )
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );

    // Output index above i32::MAX fails with DataLoss on both unary and streaming UTXO RPCs.
    let arg = proto::GetAddressUtxosArg {
        addresses: vec![pq_addr.to_string()],
        start_height: 0,
        max_entries: 0,
    };
    assert_eq!(
        service.get_address_utxos(Request::new(arg.clone())).await.unwrap_err().code(),
        tonic::Code::DataLoss
    );
    assert_eq!(
        service.get_address_utxos_stream(Request::new(arg)).await.err().unwrap().code(),
        tonic::Code::DataLoss
    );
}

#[tokio::test]
async fn unknown_format_0_scheme_is_served_when_indexed_and_unimplemented_when_not() {
    let unknown_lock = PqLock::new(0, 2, [0x42; 32]).unwrap();
    let unknown_addr = TransparentAddress::pq(&Network::Mainnet, unknown_lock);
    let unknown_str = unknown_addr.to_string();
    let unknown_test_str =
        TransparentAddress::pq(&Network::new_default_testnet(), unknown_lock).to_string();

    // Backend that indexes scheme 2 returns matching results (or empty), never InvalidArgument.
    let (covered, _dir1) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: None,
        history: Default::default(),
        utxos: vec![AddressUtxo {
            address: unknown_addr,
            outpoint: transparent::OutPoint { hash: transaction::Hash([0x12; 32]), index: 1 },
            output: AddressUtxoOutput::Pq {
                value: Amount::try_from(7_500u64).unwrap(),
                lock: unknown_lock,
            },
            height: block::Height(10),
        }],
    });
    let replies = covered
        .get_address_utxos(Request::new(proto::GetAddressUtxosArg {
            addresses: vec![unknown_str.clone()],
            start_height: 0,
            max_entries: 0,
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(replies.address_utxos.len(), 1);
    assert_eq!(
        replies.address_utxos[0].pq,
        Some(proto::PqOutputData { format: 0, scheme: 2, commitment: vec![0x42; 32] })
    );
    let empty_unknown =
        TransparentAddress::pq(&Network::Mainnet, PqLock::new(0, 3, [0x43; 32]).unwrap())
            .to_string();
    assert_eq!(
        covered
            .get_taddress_balance(Request::new(proto::AddressList {
                addresses: vec![empty_unknown],
            }))
            .await
            .unwrap()
            .into_inner()
            .value_zat,
        0
    );

    // Backend that only indexes scheme 1 returns Unimplemented for scheme 2, never InvalidArgument.
    let (bonsai_only, _dir2) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history: Default::default(),
        utxos: Vec::new(),
    });
    assert_eq!(
        bonsai_only
            .get_taddress_balance(Request::new(proto::AddressList {
                addresses: vec![unknown_str.clone()],
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        bonsai_only
            .get_address_utxos(Request::new(proto::GetAddressUtxosArg {
                addresses: vec![unknown_str.clone()],
                start_height: 0,
                max_entries: 0,
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        bonsai_only
            .get_taddress_transactions(Request::new(block_filter(unknown_str.clone())))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unimplemented
    );

    // Malformed or wrong-network addresses alongside an unindexed scheme still fail with
    // InvalidArgument before Unimplemented.
    for addresses in [
        vec![unknown_str.clone(), "not-an-address".into()],
        vec!["not-an-address".into(), unknown_str],
        vec![unknown_test_str],
    ] {
        assert_eq!(
            bonsai_only
                .get_taddress_balance(Request::new(proto::AddressList { addresses }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[tokio::test]
async fn invalid_argument_takes_precedence_over_unimplemented_in_both_orders_and_balance_stream() {
    let pq_str = sample_pq_address(&Network::Mainnet).to_string();
    let pq_test = sample_pq_address(&Network::new_default_testnet()).to_string();
    let (service, _dir) = service_with_backend(PqMockBackend {
        pq_enabled: false,
        indexed_schemes: None,
        history: Default::default(),
        utxos: Vec::new(),
    });

    let legacy_test = transparent::Address::from_script_hash(
        Network::new_default_testnet().t_addr_kind(),
        [42; 20],
    )
    .to_string();
    for bad in ["not-an-address", pq_test.as_str(), legacy_test.as_str()] {
        for addresses in
            [vec![pq_str.clone(), bad.to_owned()], vec![bad.to_owned(), pq_str.clone()]]
        {
            assert_eq!(
                service
                    .get_taddress_balance(Request::new(proto::AddressList {
                        addresses: addresses.clone(),
                    }))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument,
                "{addresses:?}"
            );
            let arg = proto::GetAddressUtxosArg {
                addresses: addresses.clone(),
                start_height: 0,
                max_entries: 0,
            };
            assert_eq!(
                service.get_address_utxos(Request::new(arg.clone())).await.unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{addresses:?}"
            );
            assert_eq!(
                service.get_address_utxos_stream(Request::new(arg)).await.err().unwrap().code(),
                tonic::Code::InvalidArgument,
                "{addresses:?}"
            );
        }
    }

    // Client-streamed GetTaddressBalanceStream validates each item on arrival and defers
    // Unimplemented until client half-close.
    let server = LocalServer::serve(service).await;
    let mut client = Client::connect(server.endpoint.clone()).await.unwrap();

    // Send a valid PQ address without closing the stream: must not fail yet, then fail with
    // InvalidArgument immediately when a malformed address arrives.
    let (tx, rx) = mpsc::channel(4);
    let mut response = tokio::spawn({
        let mut client = client.clone();
        async move { client.get_taddress_balance_stream(ReceiverStream::new(rx)).await }
    });
    tx.send(proto::Address { address: pq_str.clone() }).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut response).await.is_err(),
        "UNIMPLEMENTED must be deferred until client half-close"
    );
    tx.send(proto::Address { address: "not-an-address".into() }).await.unwrap();
    let status = tokio::time::timeout(Duration::from_secs(5), response)
        .await
        .expect("invalid item must fail immediately without waiting for half-close")
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    drop(tx);

    // Wrong-network PQ address after a valid PQ address also fails with InvalidArgument.
    let status = client
        .get_taddress_balance_stream(tokio_stream::iter([
            proto::Address { address: pq_str.clone() },
            proto::Address { address: pq_test },
        ]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // All valid items including a PQ address fail with Unimplemented at half-close.
    let status = client
        .get_taddress_balance_stream(tokio_stream::iter([
            proto::Address { address: LEGACY_MAINNET_ADDRESS.into() },
            proto::Address { address: pq_str.clone() },
        ]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    drop(client);
    server.stop().await;

    // When PQ is enabled but a format-0 scheme is not indexed, GetTaddressBalanceStream still
    // fails immediately with InvalidArgument on a later bad address and defers Unimplemented to
    // half-close.
    let unknown_str =
        TransparentAddress::pq(&Network::Mainnet, PqLock::new(0, 2, [0x77; 32]).unwrap())
            .to_string();
    let (enabled, _dir2) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history: Default::default(),
        utxos: vec![AddressUtxo {
            address: sample_pq_address(&Network::Mainnet),
            outpoint: transparent::OutPoint { hash: transaction::Hash([0xaa; 32]), index: 0 },
            output: AddressUtxoOutput::Pq {
                value: Amount::try_from(42_000u64).unwrap(),
                lock: sample_pq_lock(),
            },
            height: block::Height(20),
        }],
    });
    let server = LocalServer::serve(enabled).await;
    let mut client = Client::connect(server.endpoint.clone()).await.unwrap();

    // Equivalent PQ spellings deduplicate in GetTaddressBalanceStream.
    let balance = client
        .get_taddress_balance_stream(tokio_stream::iter([
            proto::Address { address: pq_str.clone() },
            proto::Address { address: pq_str.to_ascii_uppercase() },
        ]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(balance.value_zat, 42_000);

    // Unindexed scheme followed by invalid address -> InvalidArgument.
    let status = client
        .get_taddress_balance_stream(tokio_stream::iter([
            proto::Address { address: unknown_str.clone() },
            proto::Address { address: "not-an-address".into() },
        ]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    // Unindexed scheme alone -> Unimplemented at half-close.
    let status = client
        .get_taddress_balance_stream(tokio_stream::iter([proto::Address { address: unknown_str }]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    // Duplicate messages still count toward the per-stream message cap.
    let duplicates = (0..=10_000).map(move |_| proto::Address { address: pq_str.clone() });
    let status =
        client.get_taddress_balance_stream(tokio_stream::iter(duplicates)).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);

    drop(client);
    server.stop().await;
}
