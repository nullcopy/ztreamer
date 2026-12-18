use super::*;
use prost::Message as _;
use zakura_chain::{
    block::{self, Block},
    serialization::ZcashSerialize as _,
    transaction::Transaction,
};
use zakura_test::vectors::{BLOCK_MAINNET_949496_BYTES, BLOCK_TESTNET_1842421_BYTES};
use ztreamer_chain::{
    codec::{CodecError, CompactBlockRecord, TreeSizes},
    epk_shift,
    parser::parse_block,
    test_utils::mixed_records,
    types::{CompactSaplingOutput, CompactShieldedAction, CompactTransaction, RawIndexBlock},
};
use ztreamer_protocol::EncodedCompactBlock;

#[test]
fn validates_pools_and_projects_full_and_nullifier_blocks() {
    let record = every_pool_record();

    let orchard = project_block(
        record.to_proto(),
        PoolSelection::from_mempool_request(&[proto::PoolType::Orchard as i32], false).unwrap(),
        false,
    );
    assert!(orchard.header.is_empty());
    assert_eq!(orchard.vtx[0].fee, 20_000);
    assert!(orchard.vtx[0].spends.is_empty());
    assert_eq!(orchard.vtx[0].actions[0].cmx, vec![11; 32]);
    assert!(orchard.vtx[0].ironwood_actions.is_empty());
    assert_eq!(orchard.chain_metadata.unwrap().ironwood_commitment_tree_size, 15);

    let nullifiers = project_block(record.to_proto(), PoolSelection::ALL_SHIELDED, true);
    assert_eq!(nullifiers.vtx[0].fee, 20_000);
    assert_eq!(nullifiers.vtx[0].spends[0].nf, vec![7; 32]);
    assert!(nullifiers.vtx[0].outputs.is_empty());
    assert!(nullifiers.vtx[0].actions[0].cmx.is_empty());
    assert!(nullifiers.vtx[0].actions[0].ephemeral_key_shifted.is_empty());
    assert!(nullifiers.vtx[0].ironwood_actions[0].ciphertext.is_empty());
    assert_eq!(nullifiers.chain_metadata.unwrap(), proto::ChainMetadata::default());

    let transparent =
        PoolSelection::from_mempool_request(&[proto::PoolType::Transparent as i32], false).unwrap();
    assert!(transparent.transparent);
    assert!(!transparent.pq_transparent);
    assert!(!transparent.is_all());
    let pq = PoolSelection::from_mempool_request(&[proto::PoolType::PqTransparent as i32], true)
        .unwrap();
    assert!(!pq.transparent);
    assert!(pq.pq_transparent);
    assert!(!pq.is_all());
    assert_eq!(
        PoolSelection::from_mempool_request(&[proto::PoolType::Invalid as i32], false)
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        PoolSelection::from_mempool_request(&[99], false).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        PoolSelection::from_mempool_request(&[proto::PoolType::PqTransparent as i32], false)
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        PoolSelection::from_mempool_request(
            &[proto::PoolType::Orchard as i32, proto::PoolType::PqTransparent as i32],
            false,
        )
        .unwrap_err()
        .code(),
        tonic::Code::Unimplemented
    );
    // Invalid pool types take precedence over UNIMPLEMENTED for PQ_TRANSPARENT.
    for pq_compact_support in [false, true] {
        assert_eq!(
            PoolSelection::from_mempool_request(
                &[proto::PoolType::PqTransparent as i32, 99],
                pq_compact_support,
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            PoolSelection::from_mempool_request(
                &[proto::PoolType::PqTransparent as i32, proto::PoolType::Invalid as i32],
                pq_compact_support,
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
    }

    // GetBlockRangeNullifiers strips TRANSPARENT and PQ_TRANSPARENT first, then defaults to all
    // shielded pools when empty.
    for pq_compact_support in [false, true] {
        for stripped_to_default in [
            vec![],
            vec![proto::PoolType::Transparent as i32],
            vec![proto::PoolType::PqTransparent as i32],
            vec![proto::PoolType::Transparent as i32, proto::PoolType::PqTransparent as i32],
        ] {
            let selection =
                PoolSelection::from_range_request(&stripped_to_default, true, pq_compact_support)
                    .unwrap();
            assert!(selection.is_all(), "{stripped_to_default:?}");
            assert!(!selection.transparent);
            assert!(!selection.pq_transparent);
        }
    }
    let orchard_nullifiers = PoolSelection::from_range_request(
        &[
            proto::PoolType::Transparent as i32,
            proto::PoolType::PqTransparent as i32,
            proto::PoolType::Orchard as i32,
        ],
        true,
        false,
    )
    .unwrap();
    assert_eq!(
        orchard_nullifiers,
        PoolSelection::from_mempool_request(&[proto::PoolType::Orchard as i32], false).unwrap()
    );
    for invalid in [0, 99] {
        assert_eq!(
            PoolSelection::from_range_request(
                &[proto::PoolType::PqTransparent as i32, invalid],
                true,
                false,
            )
            .unwrap_err()
            .code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn encoded_projection_gives_the_bytes_of_the_decoded_projection() {
    let mut records = mixed_records(20);
    records.push(every_pool_record());
    let pool_types = [
        proto::PoolType::Sapling as i32,
        proto::PoolType::Orchard as i32,
        proto::PoolType::Ironwood as i32,
    ];
    for record in &records {
        let encoded = EncodedCompactBlock::from(record.to_proto());
        for subset in 0..8 {
            let requested: Vec<_> =
                (0..3).filter(|bit| subset & (1 << bit) != 0).map(|bit| pool_types[bit]).collect();
            let pools = PoolSelection::from_mempool_request(&requested, false).unwrap();
            for nullifiers in [false, true] {
                let expected = project_block(record.to_proto(), pools, nullifiers).encode_to_vec();
                let projected =
                    WireProjector::new(pools, nullifiers).project_block(&encoded).unwrap();
                assert_eq!(projected.to_bytes(), expected, "{requested:?} {nullifiers}");
            }
        }
    }
}

#[test]
fn encoded_projection_refuses_a_truncated_block() {
    let encoded = every_pool_record().to_proto().encode_to_vec();
    let truncated = EncodedCompactBlock::from_encoded(encoded[..encoded.len() - 1].to_vec().into());
    let mut projector = WireProjector::new(all_pools(), true);
    let error = projector.project_block(&truncated).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);

    let mut out = vec![0xde, 0xad];
    let err = projector.project_into(&encoded[..encoded.len() - 1], &mut out).unwrap_err();
    assert!(matches!(err, CodecError::Truncated | CodecError::InvalidRecord));
    assert_eq!(out, [0xde, 0xad], "failed projection must leave output buffer unchanged");
}

#[test]
fn project_encoded_block_into_reuses_scratch_and_matches_decoded_projection() {
    let mut records = mixed_records(20);
    records.push(every_pool_record());
    // Add single-pool and spend-only records to exercise passthrough and zero-alloc nullifiers.
    let mut sapling_spend_only = every_pool_record();
    sapling_spend_only.transactions[0].sapling_outputs.clear();
    sapling_spend_only.transactions[0].orchard_actions.clear();
    sapling_spend_only.transactions[0].ironwood_actions.clear();
    sapling_spend_only.end_tree_sizes = TreeSizes::default();
    records.push(sapling_spend_only);

    let mut orchard_only = every_pool_record();
    orchard_only.transactions[0].sapling_spends.clear();
    orchard_only.transactions[0].sapling_outputs.clear();
    orchard_only.transactions[0].ironwood_actions.clear();
    records.push(orchard_only);

    let mut empty_zero_trees = every_pool_record();
    empty_zero_trees.transactions.clear();
    empty_zero_trees.end_tree_sizes = TreeSizes::default();
    records.push(empty_zero_trees);

    let pool_types = [
        proto::PoolType::Sapling as i32,
        proto::PoolType::Orchard as i32,
        proto::PoolType::Ironwood as i32,
    ];
    let mut slab = Vec::new();
    for subset in 0..8 {
        let requested: Vec<_> =
            (0..3).filter(|bit| subset & (1 << bit) != 0).map(|bit| pool_types[bit]).collect();
        let pools = PoolSelection::from_mempool_request(&requested, false).unwrap();
        for nullifiers in [false, true] {
            let mut projector = WireProjector::new(pools, nullifiers);
            slab.clear();
            let mut ranges = Vec::with_capacity(records.len());
            for record in &records {
                let raw = record.to_proto().encode_to_vec();
                let start = slab.len();
                projector.project_into(&raw, &mut slab).unwrap();
                ranges.push(start..slab.len());
            }
            for (record, range) in records.iter().zip(ranges) {
                let expected = project_block(record.to_proto(), pools, nullifiers).encode_to_vec();
                assert_eq!(&slab[range], expected.as_slice(), "{requested:?} {nullifiers}");
            }
        }
    }
}

#[test]
fn encoded_projection_passthrough_fast_path_preserves_wire_semantics() {
    let mut out = Vec::new();

    // Empty block with zero trees is a passthrough for both full and nullifier projections.
    let mut empty_zero = every_pool_record();
    empty_zero.transactions.clear();
    empty_zero.end_tree_sizes = TreeSizes::default();
    let empty_raw = empty_zero.to_proto().encode_to_vec();
    let orchard =
        PoolSelection::from_mempool_request(&[proto::PoolType::Orchard as i32], false).unwrap();
    for nullifiers in [false, true] {
        let mut projector = WireProjector::new(orchard, nullifiers);
        out.clear();
        assert!(projector.project_fields(&empty_raw, &mut out).unwrap());
        assert!(out.is_empty());
        let encoded = EncodedCompactBlock::from_encoded(empty_raw.clone().into());
        let projected = projector.project_block(&encoded).unwrap();
        assert_eq!(projected.to_bytes().as_ptr(), encoded.to_bytes().as_ptr());
    }

    // Orchard-only block is a passthrough under [Orchard] without nullifiers, and not under [Sapling].
    let mut orchard_block = every_pool_record();
    orchard_block.transactions[0].sapling_spends.clear();
    orchard_block.transactions[0].sapling_outputs.clear();
    orchard_block.transactions[0].ironwood_actions.clear();
    let orchard_raw = orchard_block.to_proto().encode_to_vec();
    out.clear();
    assert!(WireProjector::new(orchard, false).project_fields(&orchard_raw, &mut out).unwrap());
    assert!(out.is_empty());

    let sapling =
        PoolSelection::from_mempool_request(&[proto::PoolType::Sapling as i32], false).unwrap();
    out.clear();
    assert!(!WireProjector::new(sapling, false).project_fields(&orchard_raw, &mut out).unwrap());
    assert_eq!(out, project_block(orchard_block.to_proto(), sapling, false).encode_to_vec());

    // Sapling spend-only block with empty chain_metadata is passthrough even for nullifiers.
    let mut spend_only = every_pool_record();
    spend_only.transactions[0].sapling_outputs.clear();
    spend_only.transactions[0].orchard_actions.clear();
    spend_only.transactions[0].ironwood_actions.clear();
    spend_only.end_tree_sizes = TreeSizes::default();
    let spend_raw = spend_only.to_proto().encode_to_vec();
    out.clear();
    assert!(WireProjector::new(sapling, true).project_fields(&spend_raw, &mut out).unwrap());
    assert!(out.is_empty());

    // A block containing an unshielded CompactTx is NOT passthrough when `!nullifiers` (it must be dropped).
    let unshielded = proto::CompactBlock {
        height: 9,
        vtx: vec![proto::CompactTx { index: 1, txid: vec![0xaa; 32], ..Default::default() }],
        chain_metadata: Some(proto::ChainMetadata::default()),
        ..Default::default()
    };
    let unshielded_raw = unshielded.encode_to_vec();
    out.clear();
    assert!(
        !WireProjector::new(all_pools(), false).project_fields(&unshielded_raw, &mut out).unwrap()
    );
    assert_eq!(out, project_block(unshielded.clone(), all_pools(), false).encode_to_vec());
    out.clear();
    assert!(
        WireProjector::new(all_pools(), true).project_fields(&unshielded_raw, &mut out).unwrap()
    );
}

#[test]
fn upgrade_pre_ironwood_upgrades_only_sapling_orchard_below_activation() {
    let sapling_orchard = PoolSelection::from_mempool_request(
        &[proto::PoolType::Sapling as i32, proto::PoolType::Orchard as i32],
        false,
    )
    .unwrap();
    assert!(!sapling_orchard.is_all());
    assert_eq!(sapling_orchard.upgrade_pre_ironwood(false), PoolSelection::ALL_SHIELDED);
    assert_eq!(sapling_orchard.upgrade_pre_ironwood(true), sapling_orchard);

    // Selections missing Sapling or Orchard, or requesting transparent data, never upgrade.
    for (pool_types, pq) in [
        (vec![proto::PoolType::Sapling as i32], false),
        (vec![proto::PoolType::Orchard as i32], false),
        (vec![proto::PoolType::Ironwood as i32], false),
        (
            vec![
                proto::PoolType::Sapling as i32,
                proto::PoolType::Orchard as i32,
                proto::PoolType::Transparent as i32,
            ],
            false,
        ),
        (
            vec![
                proto::PoolType::Sapling as i32,
                proto::PoolType::Orchard as i32,
                proto::PoolType::PqTransparent as i32,
            ],
            true,
        ),
    ] {
        let selection = PoolSelection::from_mempool_request(&pool_types, pq).unwrap();
        assert_eq!(selection.upgrade_pre_ironwood(false), selection, "{pool_types:?}");
        assert_eq!(selection.upgrade_pre_ironwood(true), selection, "{pool_types:?}");
    }
}

#[test]
fn mempool_projection_matches_the_block_projection_and_flattens_the_index() {
    let mut saw_mined_index = false;
    for encoded in [&*BLOCK_MAINNET_949496_BYTES, &*BLOCK_TESTNET_1842421_BYTES] {
        let block = Block::zcash_deserialize(encoded.as_slice()).unwrap();
        let parsed = parse_block(&RawIndexBlock::from_bytes(encoded.to_vec()).unwrap()).unwrap();
        let record = CompactBlockRecord {
            height: parsed.height,
            hash: parsed.hash,
            previous_hash: parsed.previous_hash,
            time: parsed.time,
            transactions: parsed.transactions,
            end_tree_sizes: TreeSizes::default(),
        };
        let mined = project_block(record.to_proto(), all_pools(), false);

        let shielded: Vec<&Transaction> = block
            .transactions
            .iter()
            .filter(|transaction| {
                mined.vtx.iter().any(|compact| compact.txid == transaction.hash().0.to_vec())
            })
            .map(|transaction| transaction.as_ref())
            .collect();
        let entries: Vec<(Vec<u8>, transaction::Hash)> =
            shielded.iter().map(|transaction| entry(transaction)).collect();
        let compact = compact_mempool_txs(&entries, all_pools(), &[]).unwrap();

        assert_eq!(compact.len(), mined.vtx.len());
        assert!(!compact.is_empty());
        for (mempool, mined) in compact.iter().zip(&mined.vtx) {
            saw_mined_index |= mined.index != 0;
            assert_eq!(mempool.index, 0);
            assert_eq!(mempool, &proto::CompactTx { index: 0, ..mined.clone() });
        }
        for (mempool, transaction) in compact.iter().zip(&shielded) {
            assert_shielded_fields(mempool, transaction);
        }
    }
    assert!(saw_mined_index);
}

fn assert_shielded_fields(compact: &proto::CompactTx, transaction: &Transaction) {
    let outputs: Vec<_> = transaction.sapling_outputs().collect();
    assert_eq!(compact.outputs.len(), outputs.len());
    for (compact, output) in compact.outputs.iter().zip(outputs) {
        let encrypted: [u8; 580] = output.enc_ciphertext.into();
        assert_eq!(compact.cmu, output.cm_u.to_bytes().to_vec());
        let ephemeral_key: [u8; 32] = (&output.ephemeral_key).into();
        assert_eq!(compact.ephemeral_key, ephemeral_key.to_vec());
        assert_eq!(compact.ciphertext, encrypted[..52].to_vec());
    }

    let actions: Vec<_> = transaction.orchard_actions().collect();
    assert_eq!(compact.actions.len(), actions.len());
    for (compact, action) in compact.actions.iter().zip(actions) {
        let nullifier: [u8; 32] = action.nullifier.into();
        let commitment: [u8; 32] = action.cm_x.into();
        let encrypted: [u8; 580] = action.enc_ciphertext.into();
        assert_eq!(compact.nullifier, nullifier.to_vec());
        assert_eq!(compact.cmx, commitment.to_vec());
        assert_eq!(compact.ciphertext, encrypted[..52].to_vec());
    }
}

#[test]
fn mempool_projection_prunes_the_pools_the_client_did_not_request() {
    let sapling = shielded_transaction(&BLOCK_MAINNET_949496_BYTES, |transaction| {
        transaction.sapling_outputs().next().is_some()
    });
    let orchard = shielded_transaction(&BLOCK_TESTNET_1842421_BYTES, |transaction| {
        transaction.orchard_actions().next().is_some()
    });
    let transactions = vec![entry(&sapling), entry(&orchard)];

    let pools =
        PoolSelection::from_mempool_request(&[proto::PoolType::Orchard as i32], false).unwrap();
    let compact = compact_mempool_txs(&transactions, pools, &[]).unwrap();

    assert_eq!(compact.len(), 1);
    assert_eq!(compact[0].txid, orchard.hash().0.to_vec());
    assert!(compact[0].outputs.is_empty());
    assert!(compact[0].spends.is_empty());
    assert!(!compact[0].actions.is_empty());

    let pools =
        PoolSelection::from_mempool_request(&[proto::PoolType::Ironwood as i32], false).unwrap();
    assert!(compact_mempool_txs(&transactions, pools, &[]).unwrap().is_empty());
}

#[test]
fn mempool_transparent_fields_are_opt_in_and_preserve_wire_values() {
    use zakura_chain::transparent;

    let prevout = (0..32).collect::<Vec<u8>>();
    let transparent = Transaction::V1 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash(prevout.clone().try_into().unwrap()),
                index: 7,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 123_u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        lock_time: transaction::LockTime::unlocked(),
    };
    let orchard = shielded_transaction(&BLOCK_TESTNET_1842421_BYTES, |tx| {
        tx.orchard_actions().next().is_some()
    });
    let entries = [entry(&transparent), entry(&orchard)];
    let legacy = compact_mempool_txs(&entries, all_pools(), &[]).unwrap();
    assert_eq!(legacy.len(), 1);
    assert!(legacy[0].vin.is_empty() && legacy[0].vout.is_empty());

    for types in [
        vec![proto::PoolType::Transparent as i32],
        vec![proto::PoolType::Transparent as i32, proto::PoolType::Orchard as i32],
    ] {
        let pools = PoolSelection::from_mempool_request(&types, false).unwrap();
        let compact = compact_mempool_txs(&entries, pools, &[]).unwrap();
        let mut block = proto::CompactBlock { vtx: legacy.clone(), ..Default::default() };
        block.vtx[0].index = 1;
        let mut block = project_block(block, pools, false);
        add_transparent_txs(&mut block, [&transparent, &orchard], pools.transparent_overlay(false))
            .unwrap();
        let mut expected = compact.clone();
        if expected.len() > 1 {
            expected[1].index = 1;
        }
        assert_eq!(block.vtx, expected);
        assert_eq!(
            compact[0],
            proto::CompactTx {
                txid: transparent.hash().0.to_vec(),
                vin: vec![proto::CompactTxIn { prevout_txid: prevout.clone(), prevout_index: 7 }],
                vout: vec![proto::TxOut { value: 123, script_pub_key: vec![0x51] }],
                ..Default::default()
            }
        );
        assert!(compact.iter().all(|tx| tx.spends.is_empty()
            && tx.outputs.is_empty()
            && tx.ironwood_actions.is_empty()));
        if types.len() == 1 {
            assert!(compact.iter().all(|tx| tx.actions.is_empty()));
        } else {
            assert_eq!(compact[1].actions, legacy[0].actions);
        }
    }
    for invalid in [0, 99] {
        assert_eq!(
            PoolSelection::from_mempool_request(&[invalid], false).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
    assert_eq!(
        PoolSelection::from_mempool_request(&[proto::PoolType::PqTransparent as i32], false)
            .unwrap_err()
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        PoolSelection::from_mempool_request(&[proto::PoolType::PqTransparent as i32, 99], false)
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn v7_pq_inputs_do_not_leak_into_legacy_compact_vin() {
    use zakura_chain::{parameters::NetworkUpgrade, transaction::v7::V7Fields, transparent};

    let legacy_prevout = [1_u8; 32];
    let mixed = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: transaction::LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint { hash: transaction::Hash(legacy_prevout), index: 4 },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 123_u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_inputs: vec![transparent::PqInput {
                outpoint: transparent::OutPoint { hash: transaction::Hash([2_u8; 32]), index: 9 },
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&[0x01]),
            }],
            ..V7Fields::default()
        }),
    };

    // Pre-seed index 0 so `add_transparent_txs` skips `tx.hash()`, which needs `zakura-test`.
    let mut block = proto::CompactBlock {
        vtx: vec![proto::CompactTx { index: 0, txid: vec![0xaa; 32], ..Default::default() }],
        ..Default::default()
    };
    add_transparent_txs(&mut block, [&mixed], TransparentOverlay { legacy: true, pq: false })
        .unwrap();
    assert_eq!(block.vtx.len(), 1);
    assert_eq!(
        block.vtx[0].vin,
        vec![proto::CompactTxIn { prevout_txid: legacy_prevout.to_vec(), prevout_index: 4 }]
    );
    assert_eq!(block.vtx[0].vout, vec![proto::TxOut { value: 123, script_pub_key: vec![0x51] }]);
    assert!(block.vtx[0].pq_vin.is_empty());
    assert!(block.vtx[0].pq_vout.is_empty());
}

#[test]
fn v7_pq_overlay_and_mempool_keep_outpoint_indices_and_pool_separation() {
    use zakura_chain::{
        amount::{Amount, NegativeAllowed, NonNegative},
        block::Height,
        parameters::NetworkUpgrade,
        transaction::{
            LockTime,
            v7::{CoinbaseBundle, V7Fields, ValueDeltas},
        },
        transparent,
    };

    let pq_lock = |byte: u8| transparent::PqLock {
        parameters: transparent::PqParameters::Bonsai,
        commitment: [byte; transparent::PQ_COMMITMENT_BYTES],
    };
    let pq_out = |value: u64, byte: u8| transparent::PqOutput {
        value: value.try_into().unwrap(),
        lock: pq_lock(byte),
    };

    // Coinbase with 1 legacy output (index 0) and 1 PQ output (index 1).
    let coinbase = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: vec![transparent::Output {
            value: 5_000_u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: Amount::<NegativeAllowed>::try_from(-15_000_i64).unwrap(),
                coinbase: Amount::<NegativeAllowed>::try_from(15_000_i64).unwrap(),
                fee: Amount::<NegativeAllowed>::try_from(10_000_i64).unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: Some(
                CoinbaseBundle::new(
                    Height(100),
                    Amount::<NonNegative>::try_from(15_000_i64).unwrap(),
                    Vec::new(),
                    Vec::new(),
                    None,
                )
                .unwrap(),
            ),
            pq_inputs: Vec::new(),
            pq_outputs: vec![pq_out(10_000, 0x11)],
        }),
    };

    // Legacy-only tx: must be omitted when only PQ_TRANSPARENT is requested.
    let legacy_only = Transaction::V1 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint { hash: transaction::Hash([0x03; 32]), index: 0 },
            unlock_script: transparent::Script::new(&[0x51]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 400_u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        lock_time: LockTime::unlocked(),
    };

    // Mixed v7 tx with 2 legacy outputs (indices 0, 1) and 2 PQ outputs (indices 2, 3),
    // plus 1 legacy input and 1 PQ input, and an explicit fee of 12_000 zatoshis.
    let mixed = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(200),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint { hash: transaction::Hash([0x04; 32]), index: 0 },
            unlock_script: transparent::Script::new(&[0x51]),
            sequence: u32::MAX,
        }],
        outputs: vec![
            transparent::Output {
                value: 1_000_u64.try_into().unwrap(),
                lock_script: transparent::Script::new(&[0x51]),
            },
            transparent::Output {
                value: 2_000_u64.try_into().unwrap(),
                lock_script: transparent::Script::new(&[0x52]),
            },
        ],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: Amount::<NegativeAllowed>::try_from(12_000_i64).unwrap(),
                fee: Amount::<NegativeAllowed>::try_from(-12_000_i64).unwrap(),
                ..ValueDeltas::default()
            },
            pq_inputs: vec![transparent::PqInput {
                outpoint: transparent::OutPoint { hash: transaction::Hash([0x05; 32]), index: 7 },
                sequence: u32::MAX,
                unlock_script: transparent::Script::new(&[0x01]),
            }],
            pq_outputs: vec![pq_out(3_000, 0x22), pq_out(4_000, 0x33)],
            ..V7Fields::default()
        }),
    };

    let expected_mixed_pq_vin =
        vec![proto::CompactTxIn { prevout_txid: vec![0x05; 32], prevout_index: 7 }];
    let expected_mixed_pq_vout = vec![
        proto::CompactPqTxOut {
            value: 3_000,
            format: 0,
            scheme: 1,
            commitment: vec![0x22; 32],
            index: 2,
        },
        proto::CompactPqTxOut {
            value: 4_000,
            format: 0,
            scheme: 1,
            commitment: vec![0x33; 32],
            index: 3,
        },
    ];

    // PQ-only block overlay: omits legacy_only, keeps coinbase fee at 0, sets mixed fee to 12_000,
    // keeps legacy vin/vout empty, and computes PQ output indices offset by legacy output count.
    let mut pq_only_block = proto::CompactBlock::default();
    add_transparent_txs(
        &mut pq_only_block,
        [&coinbase, &legacy_only, &mixed],
        TransparentOverlay::PQ_ONLY,
    )
    .unwrap();
    assert_eq!(pq_only_block.vtx.len(), 2);
    assert_eq!(
        pq_only_block.vtx[0],
        proto::CompactTx {
            index: 0,
            txid: coinbase.hash().0.to_vec(),
            fee: 0,
            pq_vout: vec![proto::CompactPqTxOut {
                value: 10_000,
                format: 0,
                scheme: 1,
                commitment: vec![0x11; 32],
                index: 1,
            }],
            ..Default::default()
        }
    );
    assert_eq!(
        pq_only_block.vtx[1],
        proto::CompactTx {
            index: 2,
            txid: mixed.hash().0.to_vec(),
            fee: 12_000,
            pq_vin: expected_mixed_pq_vin.clone(),
            pq_vout: expected_mixed_pq_vout.clone(),
            ..Default::default()
        }
    );

    // Combined legacy + PQ block overlay populates both sections without cross-leakage.
    let mut combined_block = proto::CompactBlock::default();
    add_transparent_txs(
        &mut combined_block,
        [&coinbase, &legacy_only, &mixed],
        TransparentOverlay { legacy: true, pq: true },
    )
    .unwrap();
    assert_eq!(combined_block.vtx.len(), 3);
    assert_eq!(combined_block.vtx[1].index, 1);
    assert!(combined_block.vtx[1].pq_vin.is_empty() && combined_block.vtx[1].pq_vout.is_empty());
    assert_eq!(combined_block.vtx[2].vin.len(), 1);
    assert_eq!(combined_block.vtx[2].vout.len(), 2);
    assert_eq!(combined_block.vtx[2].pq_vin, expected_mixed_pq_vin);
    assert_eq!(combined_block.vtx[2].pq_vout, expected_mixed_pq_vout);

    // Mempool projection with PQ_TRANSPARENT only, TRANSPARENT only, and both.
    let entries = [entry(&legacy_only), entry(&mixed)];
    let pq_pools =
        PoolSelection::from_mempool_request(&[proto::PoolType::PqTransparent as i32], true)
            .unwrap();
    let pq_mempool = compact_mempool_txs(&entries, pq_pools, &[]).unwrap();
    assert_eq!(
        pq_mempool,
        vec![proto::CompactTx {
            txid: mixed.hash().0.to_vec(),
            fee: 12_000,
            pq_vin: expected_mixed_pq_vin.clone(),
            pq_vout: expected_mixed_pq_vout.clone(),
            ..Default::default()
        }]
    );

    let both_pools = PoolSelection::from_mempool_request(
        &[proto::PoolType::Transparent as i32, proto::PoolType::PqTransparent as i32],
        true,
    )
    .unwrap();
    let both_mempool = compact_mempool_txs(&entries, both_pools, &[]).unwrap();
    assert_eq!(both_mempool.len(), 2);
    assert!(both_mempool[0].pq_vin.is_empty() && both_mempool[0].pq_vout.is_empty());
    assert_eq!(both_mempool[1].vin.len(), 1);
    assert_eq!(both_mempool[1].vout.len(), 2);
    assert_eq!(both_mempool[1].pq_vin, expected_mixed_pq_vin);
    assert_eq!(both_mempool[1].pq_vout, expected_mixed_pq_vout);

    // Interleaved shielded + PQ-only linear merge preserves strict index order and shielded fields.
    let mut interleaved = proto::CompactBlock {
        vtx: vec![
            proto::CompactTx {
                index: 1,
                txid: vec![0xaa; 32],
                spends: vec![proto::CompactSaplingSpend { nf: vec![0xbb; 32] }],
                ..Default::default()
            },
            proto::CompactTx {
                index: 3,
                txid: vec![0xcc; 32],
                spends: vec![proto::CompactSaplingSpend { nf: vec![0xdd; 32] }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    add_transparent_txs(
        &mut interleaved,
        [&coinbase, &legacy_only, &mixed, &legacy_only, &mixed],
        TransparentOverlay::PQ_ONLY,
    )
    .unwrap();
    let indices: Vec<u64> = interleaved.vtx.iter().map(|tx| tx.index).collect();
    assert_eq!(indices, [0, 1, 2, 3, 4]);
    assert_eq!(interleaved.vtx[1].spends[0].nf, vec![0xbb; 32]);
    assert_eq!(interleaved.vtx[3].spends[0].nf, vec![0xdd; 32]);
    assert_eq!(interleaved.vtx[2].pq_vout, expected_mixed_pq_vout);
    assert_eq!(interleaved.vtx[4].pq_vout, expected_mixed_pq_vout);
}

#[test]
fn v7_transparent_and_mempool_projections_set_compact_fee() {
    use zakura_chain::{
        amount::{Amount, NegativeAllowed, NonNegative},
        block::Height,
        parameters::NetworkUpgrade,
        transaction::{
            LockTime,
            v7::{CoinbaseBundle, V7Fields, ValueDeltas},
        },
        transparent,
    };

    let v7_with_fee = |fee_delta: i64, coinbase: Option<CoinbaseBundle>| Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        inputs: if coinbase.is_some() {
            Vec::new()
        } else {
            vec![transparent::Input::PrevOut {
                outpoint: transparent::OutPoint { hash: transaction::Hash([1_u8; 32]), index: 0 },
                unlock_script: transparent::Script::new(&[0x51]),
                sequence: u32::MAX,
            }]
        },
        outputs: vec![transparent::Output {
            value: 1_000_u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: Amount::<NegativeAllowed>::try_from(-fee_delta).unwrap(),
                fee: Amount::<NegativeAllowed>::try_from(fee_delta).unwrap(),
                ..ValueDeltas::default()
            },
            coinbase,
            ..V7Fields::default()
        }),
    };

    // Transparent-only v7 transactions added via add_transparent_txs carry their negated fee delta,
    // while positive, out-of-range, and coinbase deltas stay unset (0).
    let normal = v7_with_fee(-15_000, None);
    let positive_delta = v7_with_fee(15_000, None);
    let oversized_delta = v7_with_fee(-i64::from(u32::MAX) - 1, None);
    let coinbase = v7_with_fee(
        30_000,
        Some(
            CoinbaseBundle::new(
                Height(100),
                Amount::<NonNegative>::try_from(100_000_i64).unwrap(),
                Vec::new(),
                Vec::new(),
                None,
            )
            .unwrap(),
        ),
    );
    let mut block = proto::CompactBlock {
        vtx: vec![
            proto::CompactTx { index: 0, txid: vec![0x11; 32], ..Default::default() },
            proto::CompactTx { index: 1, txid: vec![0x22; 32], ..Default::default() },
            proto::CompactTx { index: 2, txid: vec![0x33; 32], ..Default::default() },
            proto::CompactTx { index: 3, txid: vec![0x44; 32], ..Default::default() },
        ],
        ..Default::default()
    };
    add_transparent_txs(
        &mut block,
        [&normal, &positive_delta, &oversized_delta, &coinbase],
        TransparentOverlay { legacy: true, pq: false },
    )
    .unwrap();
    assert_eq!(block.vtx[0].fee, 15_000);
    assert_eq!(block.vtx[1].fee, 0);
    assert_eq!(block.vtx[2].fee, 0);
    assert_eq!(block.vtx[3].fee, 0);

    // Mempool projection preserves the fee of a real Zakura v7 transaction (fee delta -20_000).
    const ZAKURA_V7_SAPLING_HEX: &str = concat!(
        "0700008020a387879230e14200000000030000e00bf1ffffffffff020040420f00000000000500e0b1ffffff",
        "ffffff020000460002c0270900000000001976a914000102030405060708090a0b0c0d0e0f1011121388ac60",
        "cc05000000000017a9141f202122232425262728292a2b2c2d2e2f3031328700000200c20253f428426ac6bc",
        "fa295c1e7ae66e7dc6632fc043db4af8013aecfcae5e0d54e2931503fd4666dad3d80d4af21b6439071e76f5",
        "9a87ca62606f346c7f95cc21a89336015c362c143165a6701b787fc6cc25c1c6809b329b24b58992d532dc45",
        "0499789f4c06545b2d31f7dbe864f19b3737130613441d97f6a87c4b3453352c83cb8649688f6cff47d2b6c4",
        "f131ac0005efb734f7fb036f319df87960483e3e8c389bf1d96fc04fc2288284cd482406727b3aa24f0e89cc",
        "229d1dc47cd444b38f00010200fd66025449f09cac000d4f1a5efd97c6c50be1e02c1bae71e81a6dbbb474ec",
        "3f7cd73c749bac26ce7db2d998a5b5b3f697f8fa5d28e76bc879e52dbbe5ca278873a849599d15ce608a9839",
        "d60827ae18f05bca1120c6266b1179a483bacc90430ce36f613d597e4491e22c966c3d24fa20e6ba5c01a0c3",
        "7d94965f6cea50c8784348294d789f6604fd9625619e674d5b5b47065c0f52b551e128f9574ddb3186ae0da0",
        "70491707211ac47d321d678f9ac8810eba17b3990f6876776f17b21c5086339a078a4f8a8ffef10776a55c5f",
        "cd9ddd2f3338d982465c105787b25b1fd65b9e89d3928934b9feea35d80e51309e74d2eb320f15d7fe18465b",
        "554b5dc3e5ade31bd6708a1ac42f41ec15004417d6bd65569726576220d1de9fac1df907f41e070857f1deeb",
        "def39b7c833e2d628b8b46fbcfeec1af310603e92a026f72bd988fbc7092b568f0823918ebb787361b733842",
        "34d1508627f4a0de041df79c7d3ab60af95c0b8c72125af9e6d38503f3dbd1bac8d49f17babeeb551ebf1078",
        "5d89917b3315189414ed0492b157f0f405a2493f6c4b4bb435e8170d43e034746059074401007641313d2477",
        "7b9350c5b0e3657fd02d90301fd0cecb2f666a1fb1195de61abcce5934d78f28f1c71f7725ed27d316f1695a",
        "74b20d9bfd5565f751205bf972020100d0177231ce1421728a1a7cd82e5557d85380b9f23b779c40dfd475ff",
        "d20c1e87d7132a231ce9e87c71ca3fdd99219a9c3bfb78bc7d8e34262d1436a044a9760e01009dbdca708e73",
        "ffce7d8bafa6f9f342eb2619115490a31e3cd87335534295d8d6a6f9bd9894937b3ac9e819d6e6e14c081468",
        "58dcb93ad5cb8e84506dc057c504",
    );
    let sapling_bytes = hex::decode(ZAKURA_V7_SAPLING_HEX).unwrap();
    let mempool =
        compact_mempool_txs(&[(sapling_bytes, transaction::Hash([0x55; 32]))], all_pools(), &[])
            .unwrap();
    assert_eq!(mempool.len(), 1);
    assert_eq!(mempool[0].fee, 20_000);
}

#[test]
fn mempool_exclusions_drop_unambiguous_suffixes_only() {
    let orchard = shielded_transaction(&BLOCK_TESTNET_1842421_BYTES, |transaction| {
        transaction.orchard_actions().next().is_some()
    });
    let bytes = orchard.zcash_serialize_to_vec().unwrap();
    let mut shared = [3; 32];
    shared[31] = 2;
    let transactions = vec![
        (bytes.clone(), transaction::Hash([1; 32])),
        (bytes.clone(), transaction::Hash([2; 32])),
        (bytes, transaction::Hash(shared)),
    ];
    let txids = |compact: Vec<proto::CompactTx>| {
        compact.into_iter().map(|transaction| transaction.txid).collect::<Vec<_>>()
    };

    assert_eq!(
        txids(compact_mempool_txs(&transactions, all_pools(), &[vec![1]]).unwrap()),
        [vec![2; 32], shared.to_vec()]
    );
    assert_eq!(
        txids(compact_mempool_txs(&transactions, all_pools(), &[vec![1; 32]]).unwrap()),
        [vec![2; 32], shared.to_vec()]
    );

    let every = [vec![1; 32], vec![2; 32], shared.to_vec()];
    assert_eq!(txids(compact_mempool_txs(&transactions, all_pools(), &[vec![2]]).unwrap()), every);
    assert_eq!(
        txids(compact_mempool_txs(&transactions, all_pools(), &[Vec::new(), vec![9]]).unwrap()),
        every
    );
    assert_eq!(
        txids(compact_mempool_txs(&transactions, all_pools(), &[vec![1], vec![3, 3, 2]]).unwrap()),
        [vec![2; 32]]
    );
}

#[test]
fn suffix_lookup_handles_every_length_and_mempool_boundary() {
    let txids: Vec<[u8; 32]> = (0..8)
        .map(|i| {
            let mut txid = std::array::from_fn(|j| i + j as u8);
            txid[31] = i % 2;
            txid
        })
        .collect();
    for count in 0..=txids.len() {
        for txid in &txids {
            for len in 0..=32 {
                let suffix = txid[32 - len..].to_vec();
                let matches: Vec<_> =
                    txids[..count].iter().filter(|id| id.ends_with(&suffix)).copied().collect();
                let expected = if matches.len() == 1 {
                    HashSet::from([transaction::Hash(matches[0])])
                } else {
                    HashSet::new()
                };
                assert_eq!(
                    excluded_txids(
                        txids[..count].iter().rev().copied().map(transaction::Hash),
                        &[suffix.clone(), suffix, vec![0xff], vec![0; 33]]
                    ),
                    expected
                );
            }
        }
    }
}

#[test]
fn unparsable_mempool_transactions_fail_the_request_unless_excluded() {
    let orchard = shielded_transaction(&BLOCK_TESTNET_1842421_BYTES, |transaction| {
        transaction.orchard_actions().next().is_some()
    });
    let unparsable = (vec![1, 0, 0, 0, 0xff], transaction::Hash([4; 32]));
    let transactions = vec![entry(&orchard), unparsable];

    let status = compact_mempool_txs(&transactions, all_pools(), &[]).unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal);
    assert!(status.message().contains("unparsable"));

    let compact = compact_mempool_txs(&transactions, all_pools(), &[vec![4; 32]]).unwrap();
    assert_eq!(
        compact.into_iter().map(|transaction| transaction.txid).collect::<Vec<_>>(),
        [orchard.hash().0.to_vec()]
    );
}

#[test]
fn an_empty_mempool_projects_to_nothing() {
    assert!(compact_mempool_txs(&[], all_pools(), &[vec![1]]).unwrap().is_empty());
}

/// A record with one transaction that has data in each shielded pool.
fn every_pool_record() -> CompactBlockRecord {
    CompactBlockRecord {
        height: 7,
        hash: block::Hash([1; 32]),
        previous_hash: block::Hash([2; 32]),
        time: 3,
        transactions: vec![CompactTransaction {
            index: 5,
            txid: transaction::Hash([6; 32]),
            fee: 20_000,
            sapling_spends: vec![[7; 32]],
            sapling_outputs: vec![CompactSaplingOutput {
                cmu: [8; 32],
                ephemeral_key: [9; 32],
                ciphertext: [10; 52],
            }],
            orchard_actions: vec![action(11)],
            ironwood_actions: vec![action(12)],
        }],
        end_tree_sizes: TreeSizes { sapling: 13, orchard: 14, ironwood: 15 },
    }
}

fn all_pools() -> PoolSelection {
    PoolSelection::ALL_SHIELDED
}

fn entry(transaction: &Transaction) -> (Vec<u8>, transaction::Hash) {
    (transaction.zcash_serialize_to_vec().unwrap(), transaction.hash())
}

fn shielded_transaction(block: &[u8], shielded: impl Fn(&Transaction) -> bool) -> Transaction {
    Block::zcash_deserialize(block)
        .unwrap()
        .transactions
        .iter()
        .find(|transaction| shielded(transaction))
        .map(|transaction| (**transaction).clone())
        .expect("the block vector holds a shielded transaction")
}

fn action(byte: u8) -> CompactShieldedAction {
    CompactShieldedAction {
        nullifier: [byte; 32],
        commitment: [byte; 32],
        ephemeral_key: [byte; 32],
        // Only builds with the feature store the key, and size their bounds for it.
        ephemeral_key_shifted: epk_shift::ENABLED.then_some([byte ^ 0x55; 32]),
        ciphertext: [byte; 52],
    }
}
