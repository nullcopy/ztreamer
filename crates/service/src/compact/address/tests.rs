use std::{
    collections::{HashMap, HashSet},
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
    transaction::{self, LockTime, Transaction, UnminedTx},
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

type MinedLookup = Result<Option<(Arc<Transaction>, block::Height)>, String>;

#[derive(Clone, Default)]
struct PqMockBackend {
    pq_enabled: bool,
    /// If `Some`, only format-0 PQ schemes in this set are indexed; others return `Unimplemented`.
    /// If `None`, all format-0 PQ schemes are covered.
    indexed_schemes: Option<HashSet<u8>>,
    utxos: Vec<AddressUtxo>,
    pq_tx: Option<Arc<Transaction>>,
    history_ids: Option<Vec<transaction::Hash>>,
    mined_txs: HashMap<transaction::Hash, MinedLookup>,
    tx_fetches: Arc<Mutex<Vec<transaction::Hash>>>,
    queried_ranges: Arc<Mutex<Vec<RangeInclusive<block::Height>>>>,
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
            return Err(BackendError::Unimplemented(
                "post-quantum transparent addresses are not supported by this backend".into(),
            ));
        }
        self.check_schemes(std::iter::once(address))
    }

    async fn tip_height(&self) -> Result<Option<block::Height>, BackendError> {
        Ok(Some(block::Height(100)))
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
        self.tx_fetches.lock().unwrap().push(hash);
        if let Some(entry) = self.mined_txs.get(&hash) {
            return match entry {
                Ok(Some((tx, height))) => Ok(Some(MinedTransaction {
                    transaction: Arc::clone(tx).into(),
                    height: *height,
                })),
                Ok(None) => Ok(None),
                Err(message) => Err(BackendError::Unavailable(message.clone())),
            };
        }
        Ok(self.pq_tx.as_ref().filter(|tx| tx.hash() == hash).map(|tx| MinedTransaction {
            transaction: Arc::clone(tx).into(),
            height: block::Height(50),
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
        self.queried_ranges.lock().unwrap().push(heights);
        if let Some(ids) = &self.history_ids {
            return Ok(ids.clone());
        }
        if address.is_pq() {
            Ok(self.pq_tx.iter().map(|tx| tx.hash()).collect())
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
        pq_tx: Some(sample_tx),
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
        ..Default::default()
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
        pq_tx: None,
        ..Default::default()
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
        pq_tx: None,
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
        ..Default::default()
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
        pq_tx: None,
        utxos: vec![AddressUtxo {
            address: unknown_addr,
            outpoint: transparent::OutPoint { hash: transaction::Hash([0x12; 32]), index: 1 },
            output: AddressUtxoOutput::Pq {
                value: Amount::try_from(7_500u64).unwrap(),
                lock: unknown_lock,
            },
            height: block::Height(10),
        }],
        ..Default::default()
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
        pq_tx: None,
        utxos: Vec::new(),
        ..Default::default()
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
        pq_tx: None,
        utxos: Vec::new(),
        ..Default::default()
    });

    for bad in ["not-an-address", pq_test.as_str()] {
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
        pq_tx: None,
        utxos: vec![AddressUtxo {
            address: sample_pq_address(&Network::Mainnet),
            outpoint: transparent::OutPoint { hash: transaction::Hash([0xaa; 32]), index: 0 },
            output: AddressUtxoOutput::Pq {
                value: Amount::try_from(42_000u64).unwrap(),
                lock: sample_pq_lock(),
            },
            height: block::Height(20),
        }],
        ..Default::default()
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

fn synthetic_tx(height: u32) -> Arc<Transaction> {
    Arc::new(Transaction::V1 {
        inputs: vec![transparent::Input::Coinbase {
            height: block::Height(height),
            data: height.to_le_bytes().to_vec(),
            sequence: u32::MAX,
        }],
        outputs: Vec::new(),
        lock_time: LockTime::unlocked(),
    })
}

fn filter_with_range(
    address: &str,
    start: Option<u64>,
    end: Option<u64>,
) -> proto::TransparentAddressBlockFilter {
    proto::TransparentAddressBlockFilter {
        address: address.to_owned(),
        range: Some(proto::BlockRange {
            start: start.map(|height| proto::BlockId { height, hash: Vec::new() }),
            end: end.map(|height| proto::BlockId { height, hash: Vec::new() }),
            pool_types: Vec::new(),
        }),
    }
}

async fn collect_both_history_rpcs(
    service: &CompactService,
    filter: proto::TransparentAddressBlockFilter,
) -> [(&'static str, Vec<Result<proto::RawTransaction, tonic::Status>>); 2] {
    let mut txs =
        service.get_taddress_transactions(Request::new(filter.clone())).await.unwrap().into_inner();
    let mut txs_items = Vec::new();
    while let Some(item) = txs.next().await {
        txs_items.push(item);
    }
    let mut txids = service.get_taddress_txids(Request::new(filter)).await.unwrap().into_inner();
    let mut txids_items = Vec::new();
    while let Some(item) = txids.next().await {
        txids_items.push(item);
    }
    [("GetTaddressTransactions", txs_items), ("GetTaddressTxids", txids_items)]
}

#[tokio::test]
async fn taddress_history_deduplicates_txids_in_first_seen_order_before_fetching() {
    let pq_str = sample_pq_address(&Network::Mainnet).to_string();
    let tx_a = synthetic_tx(10);
    let tx_b = synthetic_tx(20);
    let tx_c = synthetic_tx(30);
    let tx_fetches = Arc::new(Mutex::new(Vec::new()));
    let backend = PqMockBackend {
        pq_enabled: true,
        history_ids: Some(vec![
            tx_a.hash(),
            tx_b.hash(),
            tx_a.hash(),
            tx_c.hash(),
            tx_b.hash(),
            tx_a.hash(),
        ]),
        mined_txs: HashMap::from([
            (tx_a.hash(), Ok(Some((Arc::clone(&tx_a), block::Height(10))))),
            (tx_b.hash(), Ok(Some((Arc::clone(&tx_b), block::Height(20))))),
            (tx_c.hash(), Ok(Some((Arc::clone(&tx_c), block::Height(30))))),
        ]),
        tx_fetches: Arc::clone(&tx_fetches),
        ..Default::default()
    };
    let (service, _dir) = service_with_backend(backend);
    let expected: Vec<proto::RawTransaction> = [(&tx_a, 10), (&tx_b, 20), (&tx_c, 30)]
        .into_iter()
        .map(|(tx, height)| proto::RawTransaction {
            data: tx.zcash_serialize_to_vec().unwrap(),
            height,
        })
        .collect();

    for (method, items) in collect_both_history_rpcs(&service, block_filter(pq_str)).await {
        let actual: Vec<_> = items.into_iter().map(Result::unwrap).collect();
        assert_eq!(actual, expected, "{method}");
    }
    // Each of the two RPCs fetched each unique txid exactly once in first-seen order.
    assert_eq!(
        *tx_fetches.lock().unwrap(),
        vec![tx_a.hash(), tx_b.hash(), tx_c.hash(), tx_a.hash(), tx_b.hash(), tx_c.hash()]
    );
}

#[tokio::test]
async fn taddress_history_fails_stream_on_moved_height_missing_tx_and_backend_error() {
    let pq_str = sample_pq_address(&Network::Mainnet).to_string();
    let tx_ok = synthetic_tx(15);
    let tx_bad = synthetic_tx(25);

    for (label, outcome) in [
        ("moved above end", Ok(Some((Arc::clone(&tx_bad), block::Height(25))))),
        ("moved below start", Ok(Some((Arc::clone(&tx_bad), block::Height(9))))),
        ("missing tx", Ok(None)),
        ("backend error", Err("node busy".to_owned())),
    ] {
        let backend = PqMockBackend {
            pq_enabled: true,
            history_ids: Some(vec![tx_ok.hash(), tx_bad.hash()]),
            mined_txs: HashMap::from([
                (tx_ok.hash(), Ok(Some((Arc::clone(&tx_ok), block::Height(15))))),
                (tx_bad.hash(), outcome),
            ]),
            ..Default::default()
        };
        let (service, _dir) = service_with_backend(backend);

        for (method, items) in
            collect_both_history_rpcs(&service, filter_with_range(&pq_str, Some(10), Some(20)))
                .await
        {
            assert_eq!(items.len(), 2, "{label} / {method}");
            assert_eq!(items[0].as_ref().unwrap().height, 15, "{label} / {method}");
            assert_eq!(
                items[1].as_ref().unwrap_err().code(),
                tonic::Code::Unavailable,
                "{label} / {method}"
            );
        }
    }
}

#[tokio::test]
async fn taddress_history_handles_above_tip_defaults_and_reversed_ranges() {
    let pq_str = sample_pq_address(&Network::Mainnet).to_string();
    let tip_tx = synthetic_tx(100);
    let queried_ranges = Arc::new(Mutex::new(Vec::new()));
    let backend = PqMockBackend {
        pq_enabled: true,
        history_ids: Some(vec![tip_tx.hash()]),
        mined_txs: HashMap::from([(
            tip_tx.hash(),
            Ok(Some((Arc::clone(&tip_tx), block::Height(100)))),
        )]),
        queried_ranges: Arc::clone(&queried_ranges),
        ..Default::default()
    };
    let (service, _dir) = service_with_backend(backend);

    // Requests entirely above tip (100) must return empty without querying tip transactions.
    for (start, end) in
        [(Some(150), Some(200)), (Some(200), Some(150)), (Some(101), None), (Some(101), Some(0))]
    {
        queried_ranges.lock().unwrap().clear();
        for (method, items) in
            collect_both_history_rpcs(&service, filter_with_range(&pq_str, start, end)).await
        {
            assert!(items.is_empty(), "{method} for {start:?}..={end:?}");
        }
        assert!(
            queried_ranges.lock().unwrap().is_empty(),
            "above-tip range {start:?}..={end:?} must not query backend"
        );
    }

    // Supported defaults and ranges intersecting tip (100) still resolve accurately.
    for (start, end, expected_range, expect_tip_tx) in [
        (None, None, block::Height(0)..=block::Height(100), true),
        (Some(0), Some(0), block::Height(0)..=block::Height(100), true),
        (Some(50), None, block::Height(50)..=block::Height(100), true),
        (Some(50), Some(0), block::Height(50)..=block::Height(100), true),
        (Some(50), Some(200), block::Height(50)..=block::Height(100), true),
        (Some(200), Some(50), block::Height(50)..=block::Height(100), true),
        (Some(100), Some(100), block::Height(100)..=block::Height(100), true),
        (Some(80), Some(20), block::Height(20)..=block::Height(80), false),
        (None, Some(50), block::Height(0)..=block::Height(50), false),
    ] {
        queried_ranges.lock().unwrap().clear();
        for (method, items) in
            collect_both_history_rpcs(&service, filter_with_range(&pq_str, start, end)).await
        {
            if expect_tip_tx {
                assert_eq!(items.len(), 1, "{method} for {start:?}..={end:?}");
                assert_eq!(items[0].as_ref().unwrap().height, 100);
            } else {
                // Backend returned tip_tx (height 100) outside 20..=80 or 0..=50 -> fails stream.
                assert_eq!(
                    items[0].as_ref().unwrap_err().code(),
                    tonic::Code::Unavailable,
                    "{method} for {start:?}..={end:?}"
                );
            }
        }
        assert_eq!(
            *queried_ranges.lock().unwrap(),
            vec![expected_range.clone(), expected_range],
            "resolved range for {start:?}..={end:?}"
        );
    }
}

#[tokio::test]
async fn taddress_history_above_tip_checks_pq_scheme_support_after_request_validation() {
    let scheme2_str =
        TransparentAddress::pq(&Network::Mainnet, PqLock::new(0, 2, [0x42; 32]).unwrap())
            .to_string();
    let tip_tx = synthetic_tx(100);

    // Backend that does not index scheme 2 must return Unimplemented on both history RPCs even
    // when the requested range lies entirely above tip, without querying the index.
    let unindexed_ranges = Arc::new(Mutex::new(Vec::new()));
    let (unindexed, _dir1) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1])),
        history_ids: Some(vec![tip_tx.hash()]),
        mined_txs: HashMap::from([(
            tip_tx.hash(),
            Ok(Some((Arc::clone(&tip_tx), block::Height(100)))),
        )]),
        queried_ranges: Arc::clone(&unindexed_ranges),
        ..Default::default()
    });
    for (start, end) in
        [(Some(150), Some(200)), (Some(200), Some(150)), (Some(101), None), (Some(101), Some(0))]
    {
        let filter = filter_with_range(&scheme2_str, start, end);
        assert_eq!(
            unindexed
                .get_taddress_transactions(Request::new(filter.clone()))
                .await
                .err()
                .unwrap()
                .code(),
            tonic::Code::Unimplemented,
            "GetTaddressTransactions {start:?}..={end:?}"
        );
        assert_eq!(
            unindexed.get_taddress_txids(Request::new(filter)).await.err().unwrap().code(),
            tonic::Code::Unimplemented,
            "GetTaddressTxids {start:?}..={end:?}"
        );
    }
    assert!(unindexed_ranges.lock().unwrap().is_empty());

    // Request validation still takes precedence over Unimplemented above tip.
    let bad_height_filter = filter_with_range(&scheme2_str, Some(u64::from(u32::MAX) + 1), None);
    assert_eq!(
        unindexed
            .get_taddress_transactions(Request::new(bad_height_filter.clone()))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        unindexed.get_taddress_txids(Request::new(bad_height_filter)).await.err().unwrap().code(),
        tonic::Code::InvalidArgument
    );
    let bad_addr_filter = filter_with_range("not-an-address", Some(150), Some(200));
    assert_eq!(
        unindexed
            .get_taddress_transactions(Request::new(bad_addr_filter.clone()))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        unindexed.get_taddress_txids(Request::new(bad_addr_filter)).await.err().unwrap().code(),
        tonic::Code::InvalidArgument
    );

    // Backend that indexes scheme 2 returns an empty stream above tip on both RPCs without
    // querying tip transactions.
    let indexed_ranges = Arc::new(Mutex::new(Vec::new()));
    let (indexed, _dir2) = service_with_backend(PqMockBackend {
        pq_enabled: true,
        indexed_schemes: Some(HashSet::from([1, 2])),
        history_ids: Some(vec![tip_tx.hash()]),
        mined_txs: HashMap::from([(
            tip_tx.hash(),
            Ok(Some((Arc::clone(&tip_tx), block::Height(100)))),
        )]),
        queried_ranges: Arc::clone(&indexed_ranges),
        ..Default::default()
    });
    for (start, end) in
        [(Some(150), Some(200)), (Some(200), Some(150)), (Some(101), None), (Some(101), Some(0))]
    {
        for (method, items) in
            collect_both_history_rpcs(&indexed, filter_with_range(&scheme2_str, start, end)).await
        {
            assert!(items.is_empty(), "{method} {start:?}..={end:?}");
        }
    }
    assert!(indexed_ranges.lock().unwrap().is_empty());
}
