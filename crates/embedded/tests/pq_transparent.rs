//! Verify post-quantum transparent queries served directly from embedded Zakura state.

use std::{collections::HashSet, sync::Arc};

use tokio_stream::StreamExt as _;
use tower::ServiceExt as _;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, Block, Height},
    history_tree::HistoryTree,
    ironwood, orchard,
    parameters::{Network, NetworkUpgrade, testnet::RegtestParameters},
    sapling,
    serialization::{BytesInDisplayOrder as _, ZcashSerialize as _},
    transaction::{LockTime, Transaction, v7::V7Fields},
    transparent::{self, Address, OutPoint},
};
use zakura_state::{Config, PruningConfig, Request, StorageMode};
use ztreamer_backend::{
    AddressUtxo, AddressUtxoOutput, BackendError, PqLock, StateBackend, TransparentAddress,
};
use ztreamer_embedded::InProcessBackend;
use ztreamer_protocol::{proto, wire::compact_tx_streamer_server::CompactTxStreamer as _};
use ztreamer_service::test_utils::EphemeralService;

fn amount(zatoshis: i64) -> Amount<NonNegative> {
    Amount::try_from(zatoshis).expect("test amounts are valid")
}

const fn bonsai_lock(seed: u8) -> (PqLock, transparent::PqLock) {
    let commitment = [seed; transparent::PQ_COMMITMENT_BYTES];
    let backend = PqLock::new(0, 1, commitment).expect("Bonsai parameter header is valid");
    let zakura = transparent::PqLock { parameters: transparent::PqParameters::Bonsai, commitment };
    (backend, zakura)
}

fn pq_output(zatoshis: i64, lock: transparent::PqLock) -> transparent::PqOutput {
    transparent::PqOutput { value: amount(zatoshis), lock }
}

fn coinbase_tx(height: Height, value: Amount<NonNegative>, address: &Address) -> Arc<Transaction> {
    Arc::new(Transaction::V1 {
        inputs: vec![transparent::Input::Coinbase {
            height,
            data: vec![0x00; 8],
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output::new(value, address.script())],
        lock_time: LockTime::unlocked(),
    })
}

fn v7_tx(
    legacy_inputs: &[OutPoint],
    legacy_outputs: Vec<transparent::Output>,
    pq_inputs: &[OutPoint],
    pq_outputs: Vec<transparent::PqOutput>,
) -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: legacy_inputs
            .iter()
            .map(|outpoint| transparent::Input::PrevOut {
                outpoint: *outpoint,
                unlock_script: transparent::Script::new(&[]),
                sequence: u32::MAX,
            })
            .collect(),
        outputs: legacy_outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: pq_inputs
                .iter()
                .map(|outpoint| transparent::PqInput {
                    outpoint: *outpoint,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[0x01]),
                })
                .collect(),
            pq_outputs,
            ..V7Fields::default()
        }),
    })
}

fn child_block(
    network: &Network,
    parent: &Block,
    transactions: Vec<Arc<Transaction>>,
    history_tree: &mut HistoryTree,
) -> Arc<Block> {
    let merkle_root = transactions.iter().collect();
    let commitment_bytes = history_tree
        .hash()
        .map(|root| root.bytes_in_serialized_order().into())
        .unwrap_or_else(|| [0u8; 32].into());
    let header = block::Header {
        previous_block_hash: parent.hash(),
        merkle_root,
        commitment_bytes,
        ..*parent.header
    };
    let block = Arc::new(Block { header: Arc::new(header), transactions });
    let sapling_root = sapling::tree::NoteCommitmentTree::default().root();
    let orchard_root = orchard::tree::NoteCommitmentTree::default().root();
    let ironwood_root = ironwood::tree::NoteCommitmentTree::default().root();
    history_tree
        .push(network, &block, &sapling_root, &orchard_root, &ironwood_root)
        .expect("history tree push succeeds");
    block
}

fn outpoint(transaction: &Transaction, index: u32) -> OutPoint {
    OutPoint { hash: transaction.hash(), index }
}

#[tokio::test]
async fn regtest_embedded_serves_pq_txids_balances_and_mixed_utxos_in_chain_order() {
    let network = Network::new_regtest(RegtestParameters::default());
    let coinbase_addr = Address::from_script_hash(network.t_addr_kind(), [0x10; 20]);
    let legacy_a = Address::from_script_hash(network.t_addr_kind(), [0x20; 20]);
    let legacy_b = Address::from_script_hash(network.t_addr_kind(), [0x30; 20]);

    let (pq_a_lock, zakura_pq_a) = bonsai_lock(0x0a);
    let (pq_b_lock, zakura_pq_b) = bonsai_lock(0x0b);

    let pq_a = TransparentAddress::pq(&network, pq_a_lock);
    let pq_b = TransparentAddress::pq(&network, pq_b_lock);
    let legacy_b_addr = TransparentAddress::Legacy(legacy_b);

    let genesis = block::genesis::regtest_genesis_block();
    let mut history_tree = HistoryTree::default();

    // Block 1: fund legacy_a so block 2 can spend it into legacy + Bonsai PQ outputs.
    let coinbase1 = coinbase_tx(Height(1), amount(50_000), &legacy_a);
    let block1 = child_block(&network, &genesis, vec![Arc::clone(&coinbase1)], &mut history_tree);

    // Block 2: v7 transaction with 2 legacy outputs (0, 1) and 2 Bonsai PQ outputs (n + j = 2, 3).
    let tx_mixed = v7_tx(
        &[outpoint(&coinbase1, 0)],
        vec![
            transparent::Output::new(amount(10_000), legacy_a.script()),
            transparent::Output::new(amount(5_000), legacy_b.script()),
        ],
        &[],
        vec![pq_output(20_000, zakura_pq_a), pq_output(15_000, zakura_pq_b)],
    );
    let block2 = child_block(
        &network,
        &block1,
        vec![coinbase_tx(Height(2), amount(1_000), &coinbase_addr), Arc::clone(&tx_mixed)],
        &mut history_tree,
    );

    // Block 3:
    // - tx_pq_spend spends tx_mixed's PQ output at index 2 (pq_a), paying legacy_b (index 0)
    //   and pq_b (index 1 + 0 = 1).
    // - tx_pq_only spends tx_mixed's legacy output at index 0 (legacy_a), paying only pq_a
    //   (index 0 + 0 = 0).
    let tx_pq_spend = v7_tx(
        &[],
        vec![transparent::Output::new(amount(4_000), legacy_b.script())],
        &[outpoint(&tx_mixed, 2)],
        vec![pq_output(16_000, zakura_pq_b)],
    );
    let tx_pq_only =
        v7_tx(&[outpoint(&tx_mixed, 0)], Vec::new(), &[], vec![pq_output(10_000, zakura_pq_a)]);
    let block3 = child_block(
        &network,
        &block2,
        vec![
            coinbase_tx(Height(3), amount(2_000), &coinbase_addr),
            Arc::clone(&tx_pq_spend),
            Arc::clone(&tx_pq_only),
        ],
        &mut history_tree,
    );

    let zakura_state::InitializedState { mut state, read_state: read, .. } =
        zakura_state::init(Config::ephemeral(), &network, Height::MAX, 0).await.unwrap();
    for block in [genesis, block1, block2, block3] {
        (&mut state).oneshot(Request::CommitCheckpointVerifiedBlock(block.into())).await.unwrap();
    }

    let backend = InProcessBackend::new(read);
    assert!(backend.supports_pq_transparent());

    // Transaction IDs in chain order and height filtering, including an in-range spend of an
    // output funded before the range start (tx_pq_spend spends block 2's tx_mixed in block 3).
    assert_eq!(
        backend.address_transaction_ids(pq_a, Height(0)..=Height(3)).await.unwrap(),
        vec![tx_mixed.hash(), tx_pq_spend.hash(), tx_pq_only.hash()]
    );
    assert_eq!(
        backend.address_transaction_ids(pq_a, Height(2)..=Height(2)).await.unwrap(),
        vec![tx_mixed.hash()]
    );
    assert_eq!(
        backend.address_transaction_ids(pq_a, Height(3)..=Height(3)).await.unwrap(),
        vec![tx_pq_spend.hash(), tx_pq_only.hash()]
    );

    // End-to-end service history RPCs (both GetTaddressTransactions and GetTaddressTxids) return
    // height 3..=3 for pq_a with tx_pq_spend and tx_pq_only once each, and return empty above tip.
    let ctx = EphemeralService::with_backend(&[], None, backend.clone()).await;
    let expected_h3 = vec![
        proto::RawTransaction { data: tx_pq_spend.zcash_serialize_to_vec().unwrap(), height: 3 },
        proto::RawTransaction { data: tx_pq_only.zcash_serialize_to_vec().unwrap(), height: 3 },
    ];
    let range_filter = |start, end| proto::TransparentAddressBlockFilter {
        address: pq_a.to_string(),
        range: Some(proto::BlockRange {
            start: Some(proto::BlockId { height: start, hash: Vec::new() }),
            end: Some(proto::BlockId { height: end, hash: Vec::new() }),
            pool_types: Vec::new(),
        }),
    };
    for mut stream in [
        ctx.service
            .get_taddress_transactions(tonic::Request::new(range_filter(3, 3)))
            .await
            .unwrap()
            .into_inner(),
        ctx.service
            .get_taddress_txids(tonic::Request::new(range_filter(3, 3)))
            .await
            .unwrap()
            .into_inner(),
    ] {
        let mut received = Vec::new();
        while let Some(item) = stream.next().await {
            received.push(item.unwrap());
        }
        assert_eq!(received, expected_h3);
    }
    for mut stream in [
        ctx.service
            .get_taddress_transactions(tonic::Request::new(range_filter(4, 10)))
            .await
            .unwrap()
            .into_inner(),
        ctx.service
            .get_taddress_txids(tonic::Request::new(range_filter(4, 10)))
            .await
            .unwrap()
            .into_inner(),
    ] {
        assert!(stream.next().await.is_none());
    }

    // Balances: PQ-only and mixed legacy + PQ.
    assert_eq!(backend.address_balance(HashSet::from([pq_a])).await.unwrap(), amount(10_000));
    assert_eq!(
        backend.address_balance(HashSet::from([legacy_b_addr, pq_a, pq_b])).await.unwrap(),
        amount(50_000)
    );

    // PQ-only UTXOs: verify shared index space (n + j) and typed AddressUtxoOutput::Pq.
    let expected_pq_utxos = vec![
        AddressUtxo {
            address: pq_b,
            outpoint: outpoint(&tx_mixed, 3),
            output: AddressUtxoOutput::Pq { value: amount(15_000), lock: pq_b_lock },
            height: Height(2),
        },
        AddressUtxo {
            address: pq_b,
            outpoint: outpoint(&tx_pq_spend, 1),
            output: AddressUtxoOutput::Pq { value: amount(16_000), lock: pq_b_lock },
            height: Height(3),
        },
        AddressUtxo {
            address: pq_a,
            outpoint: outpoint(&tx_pq_only, 0),
            output: AddressUtxoOutput::Pq { value: amount(10_000), lock: pq_a_lock },
            height: Height(3),
        },
    ];
    assert_eq!(
        backend.address_utxos(HashSet::from([pq_a, pq_b])).await.unwrap(),
        expected_pq_utxos
    );

    // Mixed legacy + PQ UTXOs must be merged in exact OutputLocation chain order.
    let expected_mixed_utxos = vec![
        AddressUtxo {
            address: legacy_b_addr,
            outpoint: outpoint(&tx_mixed, 1),
            output: AddressUtxoOutput::Legacy(transparent::Output::new(
                amount(5_000),
                legacy_b.script(),
            )),
            height: Height(2),
        },
        expected_pq_utxos[0].clone(),
        AddressUtxo {
            address: legacy_b_addr,
            outpoint: outpoint(&tx_pq_spend, 0),
            output: AddressUtxoOutput::Legacy(transparent::Output::new(
                amount(4_000),
                legacy_b.script(),
            )),
            height: Height(3),
        },
        expected_pq_utxos[1].clone(),
        expected_pq_utxos[2].clone(),
    ];
    assert_eq!(
        backend.address_utxos(HashSet::from([legacy_b_addr, pq_a, pq_b])).await.unwrap(),
        expected_mixed_utxos
    );

    // Unrecognized format-0 PQ schemes are not indexed by Zakura and must return Unimplemented,
    // including on history RPCs whose range lies entirely above the chain tip.
    let unknown_scheme = TransparentAddress::pq(&network, PqLock::new(0, 2, [0xee; 32]).unwrap());
    assert!(matches!(
        backend.check_transparent_address(&unknown_scheme).unwrap_err(),
        BackendError::Unimplemented(_)
    ));
    assert!(matches!(
        backend.address_transaction_ids(unknown_scheme, Height(0)..=Height(3)).await.unwrap_err(),
        BackendError::Unimplemented(_)
    ));
    let above_tip_unknown = proto::TransparentAddressBlockFilter {
        address: unknown_scheme.to_string(),
        range: Some(proto::BlockRange {
            start: Some(proto::BlockId { height: 4, hash: Vec::new() }),
            end: Some(proto::BlockId { height: 10, hash: Vec::new() }),
            pool_types: Vec::new(),
        }),
    };
    assert_eq!(
        ctx.service
            .get_taddress_transactions(tonic::Request::new(above_tip_unknown.clone()))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        ctx.service
            .get_taddress_txids(tonic::Request::new(above_tip_unknown))
            .await
            .err()
            .unwrap()
            .code(),
        tonic::Code::Unimplemented
    );
    assert!(matches!(
        backend.address_balance(HashSet::from([unknown_scheme])).await.unwrap_err(),
        BackendError::Unimplemented(_)
    ));
    assert!(matches!(
        backend.address_utxos(HashSet::from([unknown_scheme])).await.unwrap_err(),
        BackendError::Unimplemented(_)
    ));
}

#[tokio::test]
async fn pq_transparent_is_enabled_on_mainnet() {
    let zakura_state::InitializedState { read_state: read, .. } =
        zakura_state::init(Config::ephemeral(), &Network::Mainnet, Height::MAX, 0).await.unwrap();
    assert!(InProcessBackend::new(read).supports_pq_transparent());
}

#[tokio::test]
async fn pq_transparent_is_disabled_on_pruned_regtest() {
    let config = Config {
        storage_mode: StorageMode::Pruned(PruningConfig::default()),
        checkpoint_sync: true,
        ..Config::ephemeral()
    };
    let network = Network::new_regtest(RegtestParameters::default());
    let zakura_state::InitializedState { read_state: read, .. } =
        zakura_state::init(config, &network, Height::MAX, 0).await.unwrap();
    let backend = InProcessBackend::new(read);
    assert!(!backend.supports_pq_transparent());

    let (pq_lock, _) = bonsai_lock(0xaa);
    let mixed = HashSet::from([
        TransparentAddress::Legacy(Address::from_script_hash(network.t_addr_kind(), [0x11; 20])),
        TransparentAddress::pq(&network, pq_lock),
    ]);
    assert!(matches!(
        backend.address_utxos(mixed).await.unwrap_err(),
        BackendError::Unimplemented(_)
    ));

    // Empty address sets still hit Zakura state and surface unavailable indexes.
    assert!(matches!(
        backend.address_balance(HashSet::new()).await.unwrap_err(),
        BackendError::Unavailable(_)
    ));
    assert!(matches!(
        backend.address_utxos(HashSet::new()).await.unwrap_err(),
        BackendError::Unavailable(_)
    ));
}
