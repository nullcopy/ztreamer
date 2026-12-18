use super::*;
use crate::{
    Digest,
    epk_shift::shifted_ephemeral_key,
    types::{CompactSaplingOutput, CompactShieldedAction},
};
use zakura_chain::{
    amount,
    block::{Block, Height, MAX_BLOCK_BYTES},
    orchard,
    parameters::NetworkUpgrade,
    sapling,
    serialization::{ZcashDeserialize as _, ZcashSerialize as _},
    transaction::{LockTime, Transaction},
    transparent,
};
use zakura_test::vectors::{
    BLOCK_MAINNET_396_BYTES, BLOCK_MAINNET_347500_BYTES, BLOCK_MAINNET_419200_BYTES,
    BLOCK_MAINNET_949496_BYTES, BLOCK_MAINNET_1687106_BYTES, BLOCK_MAINNET_1687121_BYTES,
    BLOCK_TESTNET_1842421_BYTES, BLOCKS,
};

// Known-answer v7 vectors serialized by Zakura (`9dc9578e0`, `v7/tests/vectors.rs`).
const ZAKURA_V7_COINBASE_HEX: &str = concat!(
    "0700008020a387879230e142c1c62d0002000070d0aff6ffffffff0100902f50090000000002000026000190",
    "2f5009000000001976a914000102030405060708090a0b0c0d0e0f1011121388ac000001000fc1c62d00902f",
    "50090000000000000000",
);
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
const ZAKURA_V7_SAPLING_FIRST_NF: &str =
    "931503fd4666dad3d80d4af21b6439071e76f59a87ca62606f346c7f95cc21a8";

#[test]
fn selective_parser_matches_full_zakura_parse() {
    let mut saw_sapling = false;
    let mut saw_sapling_spend = false;
    let mut saw_orchard = false;

    for encoded_block in
        [&*BLOCK_MAINNET_949496_BYTES, &*BLOCK_MAINNET_1687106_BYTES, &*BLOCK_TESTNET_1842421_BYTES]
    {
        let block = Block::zcash_deserialize(encoded_block.as_slice()).unwrap();
        let height = block.coinbase_height().unwrap();
        let parsed =
            parse_block(&RawIndexBlock::from_bytes(encoded_block.to_vec()).unwrap()).unwrap();
        let transaction_bytes = block
            .transactions
            .iter()
            .map(|transaction| transaction.zcash_serialize_to_vec().unwrap())
            .collect::<Vec<_>>();
        let stored = parse_stored_block(
            height.0,
            block.hash(),
            block.header.previous_block_hash,
            u32::try_from(block.header.time.timestamp()).unwrap(),
            transaction_bytes
                .iter()
                .zip(&block.transactions)
                .map(|(bytes, transaction)| (bytes.as_slice(), transaction.hash())),
        )
        .unwrap();
        assert_eq!(stored, parsed);
        let expected_transactions = block
            .transactions
            .iter()
            .enumerate()
            .map(|(index, transaction)| reference(transaction, index as u64))
            .filter(CompactTransaction::has_payload)
            .collect::<Vec<_>>();
        assert_eq!(parsed.transactions, expected_transactions);
        for (index, transaction) in block.transactions.iter().enumerate() {
            let bytes = transaction.zcash_serialize_to_vec().unwrap();
            let actual = parse_transaction(&bytes, transaction.hash(), index as u64).unwrap();
            let expected = reference(transaction, index as u64);
            saw_sapling |= !expected.sapling_outputs.is_empty();
            saw_sapling_spend |= !expected.sapling_spends.is_empty();
            saw_orchard |= !expected.orchard_actions.is_empty();
            assert_eq!(actual, expected);
        }
    }

    assert!(saw_sapling && saw_sapling_spend && saw_orchard);
}

#[test]
fn v6_keeps_orchard_and_ironwood_separate() {
    let block = Block::zcash_deserialize(BLOCK_TESTNET_1842421_BYTES.as_slice()).unwrap();
    let shielded = block
        .transactions
        .iter()
        .find_map(|transaction| transaction.orchard_shielded_data().cloned())
        .unwrap();
    let transaction = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded.clone())),
        ironwood_shielded_data: Some(shielded),
    };
    let bytes = transaction.zcash_serialize_to_vec().unwrap();
    let parsed = Transaction::zcash_deserialize(bytes.as_slice()).unwrap();
    assert_eq!(parse_transaction(&bytes, parsed.hash(), 0).unwrap(), reference(&parsed, 0));
}

#[test]
fn malformed_lengths_are_bounded() {
    let mut bytes = vec![1, 0, 0, 0, 0xff];
    bytes.extend_from_slice(&u64::MAX.to_le_bytes());
    assert!(matches!(
        parse_transaction(&bytes, zakura_chain::transaction::Hash([0; 32]), 0),
        Err(TransactionParseError::LengthLimit { .. })
    ));
}

#[test]
fn v7_matches_zakura_vectors_and_mixed_block_framing() {
    let coinbase_bytes = decode_hex(ZAKURA_V7_COINBASE_HEX);
    let coinbase = parse_transaction(&coinbase_bytes, transaction::Hash([1; 32]), 0).unwrap();
    assert!(!coinbase.has_payload());
    assert_eq!(coinbase.fee, 0);

    let sapling_bytes = decode_hex(ZAKURA_V7_SAPLING_HEX);
    let sapling = parse_transaction(&sapling_bytes, transaction::Hash([2; 32]), 1).unwrap();
    assert_eq!(sapling.fee, 20_000);
    assert_eq!(sapling.sapling_spends.len(), 2);
    assert!(sapling.sapling_outputs.is_empty());
    assert_eq!(sapling.sapling_spends[0], decode_digest(ZAKURA_V7_SAPLING_FIRST_NF));

    let v5_tx = sample_orchard_tx();
    let v5_bytes = v5_tx.zcash_serialize_to_vec().unwrap();
    let v5_expected = reference(&v5_tx, 2);

    let (all_shielded_bytes, sapling_expected, orchard_expected) = sample_all_shielded_v7(3);
    let pq_only = encode_v7_tx(
        &[((5, 0), 53_000), ((7, 0), 53_000)],
        &[((7, 0), &build_v7_pq_effect())],
        &[((7, 0), &[0x01, 0x00, 0x01, 0x51])],
    );

    let tx_list = [
        (coinbase_bytes.as_slice(), transaction::Hash([0x01; 32])),
        (sapling_bytes.as_slice(), transaction::Hash([0x02; 32])),
        (v5_bytes.as_slice(), v5_tx.hash()),
        (all_shielded_bytes.as_slice(), transaction::Hash([0x03; 32])),
        (pq_only.as_slice(), transaction::Hash([0x04; 32])),
    ];
    let previous_hash = block::Hash([0xaa; 32]);
    let hash = block::Hash([0xbb; 32]);
    let time = 1_700_000_123u32;
    let raw_block = RawIndexBlock {
        height: Height(42),
        hash,
        bytes: build_raw_block(previous_hash, time, &tx_list),
        txids: tx_list.iter().map(|(_, txid)| *txid).collect(),
    };

    let parsed = parse_block(&raw_block).unwrap();
    let stored = parse_stored_block(42, hash, previous_hash, time, tx_list).unwrap();
    assert_eq!(parsed, stored);
    assert_eq!(parsed.transactions.iter().map(|tx| tx.index).collect::<Vec<_>>(), vec![1, 2, 3]);
    assert_eq!(parsed.transactions[0].fee, 20_000);
    assert_eq!(parsed.transactions[1], v5_expected);
    assert_eq!(parsed.transactions[2].sapling_spends, sapling_expected.sapling_spends);
    assert_eq!(parsed.transactions[2].sapling_outputs, sapling_expected.sapling_outputs);
    assert_eq!(parsed.transactions[2].orchard_actions, orchard_expected.orchard_actions);
    assert_eq!(parsed.transactions[2].ironwood_actions, orchard_expected.orchard_actions);
    assert_eq!(parsed.sapling_additions, sapling_expected.sapling_outputs.len() as u32);
    assert_eq!(parsed.orchard_additions, (v5_expected.orchard_actions.len() * 2) as u32);
    assert_eq!(parsed.ironwood_additions, orchard_expected.orchard_actions.len() as u32);

    // Empty maps and unknown bundle types parse with no shielded payload.
    let txid = transaction::Hash([0x77; 32]);
    assert!(!parse_transaction(&encode_v7_tx(&[], &[], &[]), txid, 0).unwrap().has_payload());
    assert!(
        !parse_transaction(&encode_v7_tx(&[], &[((9, 0), &[0x01, 0x02])], &[]), txid, 0)
            .unwrap()
            .has_payload()
    );
}

#[test]
fn v7_rejects_malformed_bundle_maps() {
    let txid = transaction::Hash([0x11; 32]);
    let orchard_effect =
        build_v7_orchard_effect(&reference(&sample_orchard_tx(), 0).orchard_actions, 0x03);
    let sapling_effect = build_v7_sapling_effect(&sample_sapling_compact(0));

    let invalid_cases: &[(&str, Vec<u8>, &str)] = &[
        (
            "zero delta",
            encode_v7_tx(&[((7, 0), 0)], &[((7, 0), &[0, 0])], &[]),
            "a zero value pool delta must be omitted",
        ),
        (
            "unsorted bundle types",
            encode_v7_tx(&[], &[((7, 0), &[0]), ((0, 0), &[0])], &[]),
            "v7 map entries must be in strictly increasing bundle type order",
        ),
        (
            "duplicate type same variant",
            encode_v7_tx(&[], &[((7, 0), &[0]), ((7, 0), &[1])], &[]),
            "v7 map entries must be in strictly increasing bundle type order",
        ),
        (
            "duplicate type different variant",
            encode_v7_tx(&[], &[((7, 0), &[0]), ((7, 1), &[1])], &[]),
            "v7 map entries must be in strictly increasing bundle type order",
        ),
        (
            "variant mismatch delta vs effect",
            encode_v7_tx(&[((7, 1), 10)], &[((7, 0), &[0])], &[]),
            "v7 entries for one bundle type must use the same variant",
        ),
        (
            "variant mismatch effect vs auth",
            encode_v7_tx(&[], &[((7, 0), &[0])], &[((7, 1), &[0])]),
            "v7 entries for one bundle type must use the same variant",
        ),
        (
            "orphan auth without effect",
            encode_v7_tx(&[], &[], &[((7, 0), &[0])]),
            "v7 authorizing data needs effecting data",
        ),
        (
            "sapling missing auth",
            encode_v7_tx(&[], &[((2, 0), &sapling_effect)], &[]),
            "v7 shielded bundle needs authorizing data",
        ),
        (
            "orchard missing auth",
            encode_v7_tx(&[], &[((3, 0), &orchard_effect)], &[]),
            "v7 shielded bundle needs authorizing data",
        ),
        (
            "ironwood missing auth",
            encode_v7_tx(&[], &[((4, 0), &orchard_effect)], &[]),
            "v7 shielded bundle needs authorizing data",
        ),
        (
            "empty sapling bundle",
            encode_v7_tx(&[], &[((2, 0), &[0x00, 0x00])], &[((2, 0), &[0x01])]),
            "an empty v7 Sapling bundle must be omitted",
        ),
        (
            "empty orchard bundle",
            encode_v7_tx(&[], &[((3, 0), &[0x00, 0x03])], &[((3, 0), &[0x01])]),
            "an empty v7 Orchard-protocol bundle must be omitted",
        ),
        (
            "unsupported sapling variant",
            encode_v7_tx(&[], &[((2, 1), &[0x00])], &[((2, 1), &[0x01])]),
            "unsupported v7 shielded bundle variant",
        ),
        (
            "unsupported orchard variant",
            encode_v7_tx(&[], &[((3, 1), &[0x00])], &[((3, 1), &[0x01])]),
            "unsupported v7 shielded bundle variant",
        ),
        (
            "unsupported ironwood variant",
            encode_v7_tx(&[], &[((4, 2), &[0x00])], &[((4, 2), &[0x01])]),
            "unsupported v7 shielded bundle variant",
        ),
        (
            "unsupported fee variant",
            encode_v7_tx(&[((5, 1), -100)], &[], &[]),
            "unsupported v7 fee bundle variant",
        ),
    ];

    for (name, bytes, expected_reason) in invalid_cases {
        match parse_transaction(bytes, txid, 0) {
            Err(TransactionParseError::InvalidV7Bundle { reason, .. }) => {
                assert_eq!(reason, *expected_reason, "case {name}");
            }
            other => panic!("case {name}: expected InvalidV7Bundle, got {other:?}"),
        }
    }

    let mut bad_group = encode_v7_tx(&[], &[], &[]);
    bad_group[4..8].copy_from_slice(&V6_GROUP_ID.to_le_bytes());
    assert!(matches!(
        parse_transaction(&bad_group, txid, 0),
        Err(TransactionParseError::VersionGroup { actual: V6_GROUP_ID, expected: V7_GROUP_ID })
    ));
}

#[test]
fn v7_rejects_framing_bounds_and_reports_enclosing_offsets() {
    let txid = transaction::Hash([0x22; 32]);
    let orchard_effect =
        build_v7_orchard_effect(&reference(&sample_orchard_tx(), 0).orchard_actions, 0x03);
    let sapling_effect = build_v7_sapling_effect(&sample_sapling_compact(0));

    // Trailing bytes inside Sapling and Orchard payloads report enclosing transaction offsets.
    for (bundle_type, effect) in [(2, &sapling_effect), (3, &orchard_effect)] {
        let mut with_trailing = effect.clone();
        with_trailing.push(0x99);
        let tx =
            encode_v7_tx(&[], &[((bundle_type, 0), &with_trailing)], &[((bundle_type, 0), &[1])]);
        let expected_offset = 20 + compact_size_len(with_trailing.len()) + effect.len();
        assert!(matches!(
            parse_transaction(&tx, txid, 0),
            Err(TransactionParseError::TrailingBytes { offset }) if offset == expected_offset
        ));
    }

    // Missing Orchard flags byte reports enclosing transaction offset.
    let no_flags = &orchard_effect[..orchard_effect.len() - 1];
    let tx_no_flags = encode_v7_tx(&[], &[((3, 0), no_flags)], &[((3, 0), &[1])]);
    let expected_offset = 20 + compact_size_len(no_flags.len()) + no_flags.len();
    assert!(matches!(
        parse_transaction(&tx_no_flags, txid, 0),
        Err(TransactionParseError::Truncated { offset }) if offset == expected_offset
    ));

    // Trailing byte after transaction.
    let mut tx_trailing = encode_v7_tx(&[], &[], &[]);
    let end_offset = tx_trailing.len();
    tx_trailing.push(0);
    assert!(matches!(
        parse_transaction(&tx_trailing, txid, 0),
        Err(TransactionParseError::TrailingBytes { offset }) if offset == end_offset
    ));

    // Truncated payload, oversized map counts, non-canonical CompactSize ID, and >u32::MAX ID.
    let mut truncated = v7_header_prefix();
    truncated.extend_from_slice(&[0x00, 0x01, 0x07, 0x00, 0x10, 0xaa]);
    assert!(matches!(
        parse_transaction(&truncated, txid, 0),
        Err(TransactionParseError::Truncated { .. })
    ));

    let mut huge_deltas = v7_header_prefix();
    huge_deltas.extend_from_slice(&[0xfd, 0xff, 0xff]);
    assert!(matches!(
        parse_transaction(&huge_deltas, txid, 0),
        Err(TransactionParseError::Truncated { offset: 19 })
    ));

    let mut huge_effects = v7_header_prefix();
    huge_effects.extend_from_slice(&[0x00, 0xfd, 0xff, 0xff]);
    assert!(matches!(
        parse_transaction(&huge_effects, txid, 0),
        Err(TransactionParseError::Truncated { offset: 20 })
    ));

    let mut non_canonical = v7_header_prefix();
    non_canonical.extend_from_slice(&[0x00, 0x01, 0xfd, 0x07, 0x00, 0x00, 0x00, 0x00]);
    assert!(matches!(
        parse_transaction(&non_canonical, txid, 0),
        Err(TransactionParseError::NonCanonicalCompactSize { offset: 18 })
    ));

    let mut huge_id = v7_header_prefix();
    huge_id.extend_from_slice(&[0x00, 0x01, 0xff]);
    huge_id.extend_from_slice(&(u64::from(u32::MAX) + 1).to_le_bytes());
    huge_id.extend_from_slice(&[0x00, 0x00, 0x00]);
    assert!(matches!(
        parse_transaction(&huge_id, txid, 0),
        Err(TransactionParseError::LengthLimit { offset: 18 })
    ));
}

#[test]
fn v7_fee_extracts_negated_bundle_5_delta_and_leaves_coinbase_and_out_of_range_unset() {
    let txid = transaction::Hash([0x33; 32]);

    // Real Zakura v7 known-answer vectors: Sapling vector has fee delta -20_000, coinbase has 0.
    assert_eq!(parse_transaction(&decode_hex(ZAKURA_V7_SAPLING_HEX), txid, 1).unwrap().fee, 20_000);
    assert_eq!(parse_transaction(&decode_hex(ZAKURA_V7_COINBASE_HEX), txid, 0).unwrap().fee, 0);

    // Non-coinbase negative fee deltas inside 1..=u32::MAX map to their negated value.
    for fee in [1_u32, 2_500, 10_000, u32::MAX] {
        let tx = encode_v7_tx(&[((0, 0), i64::from(fee)), ((5, 0), -i64::from(fee))], &[], &[]);
        assert_eq!(parse_transaction(&tx, txid, 1).unwrap().fee, fee);
    }

    // Absent fee bundle leaves fee unset.
    assert_eq!(parse_transaction(&encode_v7_tx(&[], &[], &[]), txid, 1).unwrap().fee, 0);

    // Positive non-coinbase delta or magnitude exceeding u32::MAX leaves fee unset.
    for delta in [100_i64, -i64::from(u32::MAX) - 1, -(1_i64 << 40) - 1_000, i64::MIN] {
        let tx = encode_v7_tx(&[((5, 0), delta)], &[], &[]);
        assert_eq!(parse_transaction(&tx, txid, 1).unwrap().fee, 0, "delta {delta}");
    }

    // Coinbase transactions pay no fee regardless of fee-delta sign.
    for delta in [30_000_i64, -30_000] {
        let tx = encode_v7_tx(&[((1, 0), 100_000), ((5, 0), delta)], &[((1, 0), &[0u8; 4])], &[]);
        assert_eq!(parse_transaction(&tx, txid, 0).unwrap().fee, 0, "coinbase delta {delta}");
    }
}

fn sample_orchard_tx() -> std::sync::Arc<Transaction> {
    let block = Block::zcash_deserialize(BLOCK_TESTNET_1842421_BYTES.as_slice()).unwrap();
    block.transactions.into_iter().find(|tx| tx.orchard_actions().next().is_some()).unwrap()
}

fn sample_sapling_compact(index: u64) -> CompactTransaction {
    [&*BLOCK_MAINNET_949496_BYTES, &*BLOCK_MAINNET_1687106_BYTES, &*BLOCK_TESTNET_1842421_BYTES]
        .into_iter()
        .flat_map(|bytes| Block::zcash_deserialize(bytes.as_slice()).unwrap().transactions)
        .find(|tx| {
            tx.sapling_spends_per_anchor().next().is_some() && tx.sapling_outputs().next().is_some()
        })
        .map(|tx| reference(&tx, index))
        .unwrap()
}

fn sample_all_shielded_v7(index: u64) -> (Vec<u8>, CompactTransaction, CompactTransaction) {
    let sapling_expected = sample_sapling_compact(index);
    let sapling_effect = build_v7_sapling_effect(&sapling_expected);
    let orchard_expected = reference(&sample_orchard_tx(), index);
    let orchard_effect = build_v7_orchard_effect(&orchard_expected.orchard_actions, 0x03);
    let ironwood_effect = build_v7_orchard_effect(&orchard_expected.orchard_actions, 0x07);
    let pq_effect = build_v7_pq_effect();
    let bytes = encode_v7_tx(
        &[((2, 0), -1000), ((3, 0), 500), ((4, 0), 500), ((7, 0), 42)],
        &[
            ((0, 0), &[0, 0]),
            ((2, 0), &sapling_effect),
            ((3, 0), &orchard_effect),
            ((4, 0), &ironwood_effect),
            ((7, 0), &pq_effect),
            ((9, 0), &[0xca, 0xfe]),
        ],
        &[((2, 0), &[0xde]), ((3, 0), &[0xad]), ((4, 0), &[0xbe]), ((7, 0), &[0x01, 0x00, 0x01])],
    );
    (bytes, sapling_expected, orchard_expected)
}

fn compact_size_len(value: usize) -> usize {
    match value {
        0..=252 => 1,
        253..=0xffff => 3,
        0x1_0000..=0xffff_ffff => 5,
        _ => 9,
    }
}

fn decode_hex(hex: &str) -> Vec<u8> {
    let (chunks, remainder) = hex.as_bytes().as_chunks::<2>();
    assert!(remainder.is_empty());
    chunks
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

fn decode_digest(hex: &str) -> Digest {
    decode_hex(hex).try_into().unwrap()
}

fn build_raw_block(
    previous_hash: block::Hash,
    time: u32,
    transactions: &[(&[u8], transaction::Hash)],
) -> Vec<u8> {
    let mut out = vec![0u8; HEADER_PREFIX_BYTES];
    out[0..4].copy_from_slice(&4u32.to_le_bytes());
    out[4..36].copy_from_slice(&previous_hash.0);
    out[100..104].copy_from_slice(&time.to_le_bytes());
    push_compact_size(&mut out, 0);
    push_compact_size(&mut out, transactions.len());
    for (tx, _) in transactions {
        out.extend_from_slice(tx);
    }
    out
}

fn v7_header_prefix() -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&(7u32 | (1 << 31)).to_le_bytes());
    out.extend_from_slice(&V7_GROUP_ID.to_le_bytes());
    out.extend_from_slice(&0x1234_5678u32.to_le_bytes());
    out.extend_from_slice(&100u32.to_le_bytes());
    out
}

fn push_compact_size(out: &mut Vec<u8>, value: usize) {
    match value {
        0..=252 => out.push(value as u8),
        253..=0xffff => {
            out.push(253);
            out.extend_from_slice(&(value as u16).to_le_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(254);
            out.extend_from_slice(&(value as u32).to_le_bytes());
        }
        _ => {
            out.push(255);
            out.extend_from_slice(&(value as u64).to_le_bytes());
        }
    }
}

fn encode_v7_tx(
    deltas: &[((u32, u32), i64)],
    effects: &[((u32, u32), &[u8])],
    auths: &[((u32, u32), &[u8])],
) -> Vec<u8> {
    let mut out = v7_header_prefix();
    push_compact_size(&mut out, deltas.len());
    for &((bundle_type, variant), value) in deltas {
        push_compact_size(&mut out, bundle_type as usize);
        push_compact_size(&mut out, variant as usize);
        out.extend_from_slice(&value.to_le_bytes());
    }
    for map in [effects, auths] {
        push_compact_size(&mut out, map.len());
        for &((bundle_type, variant), payload) in map {
            push_compact_size(&mut out, bundle_type as usize);
            push_compact_size(&mut out, variant as usize);
            push_compact_size(&mut out, payload.len());
            out.extend_from_slice(payload);
        }
    }
    out
}

fn build_v7_sapling_effect(compact: &CompactTransaction) -> Vec<u8> {
    let mut out = Vec::new();
    push_compact_size(&mut out, compact.sapling_spends.len());
    for nf in &compact.sapling_spends {
        out.extend_from_slice(&[0u8; 32]);
        out.extend_from_slice(nf);
        out.extend_from_slice(&[0u8; 32]);
    }
    push_compact_size(&mut out, compact.sapling_outputs.len());
    for output in &compact.sapling_outputs {
        out.extend_from_slice(&[0u8; 32]);
        out.extend_from_slice(&output.cmu);
        out.extend_from_slice(&output.ephemeral_key);
        out.extend_from_slice(&output.ciphertext);
        out.extend_from_slice(&[0u8; 580 - COMPACT_CIPHERTEXT_BYTES + 80]);
    }
    out
}

fn build_v7_orchard_effect(actions: &[CompactShieldedAction], flags: u8) -> Vec<u8> {
    let mut out = Vec::new();
    push_compact_size(&mut out, actions.len());
    for action in actions {
        out.extend_from_slice(&[0u8; 32]);
        out.extend_from_slice(&action.nullifier);
        out.extend_from_slice(&[0u8; 32]);
        out.extend_from_slice(&action.commitment);
        out.extend_from_slice(&action.ephemeral_key);
        out.extend_from_slice(&action.ciphertext);
        out.extend_from_slice(&[0u8; 580 - COMPACT_CIPHERTEXT_BYTES + 80]);
    }
    out.push(flags);
    out
}

fn build_v7_pq_effect() -> Vec<u8> {
    let mut out = Vec::new();
    push_compact_size(&mut out, 1);
    out.extend_from_slice(&[0xaa; 32]);
    out.extend_from_slice(&2u32.to_le_bytes());
    out.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    push_compact_size(&mut out, 1);
    out.extend_from_slice(&100_000u64.to_le_bytes());
    out.push(0x00);
    out.push(0x01);
    out.extend_from_slice(&[0xbb; 32]);
    out
}

fn reference(transaction: &Transaction, index: u64) -> CompactTransaction {
    let sapling_spends =
        transaction.sapling_spends_per_anchor().map(|spend| spend.nullifier.into()).collect();
    let sapling_outputs = transaction
        .sapling_outputs()
        .map(|output| {
            let encrypted: [u8; 580] = output.enc_ciphertext.into();
            CompactSaplingOutput {
                cmu: output.cm_u.to_bytes(),
                ephemeral_key: (&output.ephemeral_key).into(),
                ciphertext: encrypted[..COMPACT_CIPHERTEXT_BYTES].try_into().unwrap(),
            }
        })
        .collect();
    let action = |action: &zakura_chain::orchard::Action| {
        let encrypted: [u8; 580] = action.enc_ciphertext.into();
        let ephemeral_key = (&action.ephemeral_key).into();
        CompactShieldedAction {
            nullifier: action.nullifier.into(),
            commitment: action.cm_x.into(),
            ephemeral_key_shifted: shifted_ephemeral_key(&ephemeral_key),
            ephemeral_key,
            ciphertext: encrypted[..COMPACT_CIPHERTEXT_BYTES].try_into().unwrap(),
        }
    };

    let fee = match transaction {
        Transaction::V7 { v7_fields, .. } => crate::types::v7_compact_fee(
            i64::from(v7_fields.value_deltas.fee),
            transaction.is_coinbase(),
        ),
        _ => 0,
    };

    CompactTransaction {
        index,
        txid: transaction.hash(),
        fee,
        sapling_spends,
        sapling_outputs,
        orchard_actions: transaction.orchard_actions().map(action).collect(),
        ironwood_actions: transaction.ironwood_actions().map(action).collect(),
    }
}

#[test]
fn single_pass_raw_and_zakura_parsers_match_reference_across_versions() {
    let mut blocks: Vec<(&'static str, Vec<u8>)> = [
        ("sprout-joinsplit", &*BLOCK_MAINNET_396_BYTES),
        ("overwinter", &*BLOCK_MAINNET_347500_BYTES),
        ("sapling", &*BLOCK_MAINNET_419200_BYTES),
        ("shielded-coinbase", &*BLOCK_MAINNET_949496_BYTES),
        ("nu5-v5", &*BLOCK_MAINNET_1687106_BYTES),
        ("orchard", &*BLOCK_MAINNET_1687121_BYTES),
        ("testnet-v5-orchard", &*BLOCK_TESTNET_1842421_BYTES),
    ]
    .into_iter()
    .map(|(name, bytes)| (name, bytes.clone()))
    .collect();

    // Synthetic v6 block carrying both Orchard and Ironwood actions.
    let mut v6_block = Block::zcash_deserialize(BLOCK_TESTNET_1842421_BYTES.as_slice()).unwrap();
    let shielded =
        v6_block.transactions.iter().find_map(|tx| tx.orchard_shielded_data().cloned()).unwrap();
    v6_block.transactions.push(std::sync::Arc::new(Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(shielded.clone())),
        ironwood_shielded_data: Some(shielded),
    }));
    blocks.push(("synthetic-v6-orchard-ironwood", v6_block.zcash_serialize_to_vec().unwrap()));

    // Synthetic v7 block carrying a v7 coinbase and v7 shielded transaction with fee.
    let mut v7_block = Block::zcash_deserialize(BLOCK_MAINNET_1687106_BYTES.as_slice()).unwrap();
    v7_block.transactions = vec![
        std::sync::Arc::new(
            Transaction::zcash_deserialize(decode_hex(ZAKURA_V7_COINBASE_HEX).as_slice()).unwrap(),
        ),
        std::sync::Arc::new(
            Transaction::zcash_deserialize(decode_hex(ZAKURA_V7_SAPLING_HEX).as_slice()).unwrap(),
        ),
    ];
    blocks.push(("synthetic-v7-coinbase-sapling", v7_block.zcash_serialize_to_vec().unwrap()));

    for (name, encoded) in blocks {
        let decoded = Block::zcash_deserialize(encoded.as_slice()).unwrap();
        let height = decoded.coinbase_height().unwrap().0;
        let expected_raw = RawIndexBlock::try_from(&decoded).unwrap();
        let actual_raw = RawIndexBlock::from_bytes(encoded.clone()).unwrap();
        assert_eq!(actual_raw, expected_raw, "{name}: RawIndexBlock::from_bytes mismatch");

        let expected_parsed = parse_block(&expected_raw).unwrap();
        let single_pass = parse_raw_block_at_height(&encoded, height).unwrap();
        assert_eq!(
            single_pass.block, expected_parsed,
            "{name}: parse_raw_block_at_height mismatch"
        );
        assert_eq!(
            single_pass.transaction_count,
            decoded.transactions.len(),
            "{name}: transaction_count mismatch"
        );

        let direct = parse_zakura_block(&decoded, height).unwrap();
        assert_eq!(direct, expected_parsed, "{name}: parse_zakura_block mismatch");
    }
}

#[test]
fn parse_raw_block_at_height_rejects_wrong_height_and_trailing_bytes() {
    let encoded = BLOCK_MAINNET_1687121_BYTES.as_slice();
    let height = Block::zcash_deserialize(encoded).unwrap().coinbase_height().unwrap().0;

    assert!(matches!(
        parse_raw_block_at_height(encoded, height + 1),
        Err(RawBlockParseError::Block(BlockAtHeightError::Height { expected, actual }))
            if expected == height + 1 && actual == height
    ));

    let mut trailing = encoded.to_vec();
    trailing.push(0x00);
    assert!(matches!(
        parse_raw_block_at_height(&trailing, height),
        Err(RawBlockParseError::Parse(CompactParseError::Framing { .. }))
    ));
}

#[test]
fn all_zakura_vector_blocks_match_reference_parsers() {
    let mut tested_blocks = 0usize;
    let mut tested_txs = 0usize;

    for encoded in BLOCKS.iter() {
        let Ok(decoded) = Block::zcash_deserialize(*encoded) else {
            continue;
        };
        let Some(height) = decoded.coinbase_height() else {
            continue;
        };
        tested_blocks += 1;
        tested_txs += decoded.transactions.len();

        let expected_raw = RawIndexBlock::try_from(&decoded).unwrap();
        let actual_raw = RawIndexBlock::from_bytes(encoded.to_vec()).unwrap();
        assert_eq!(actual_raw, expected_raw, "height {}: RawIndexBlock mismatch", height.0);

        let expected_parsed = parse_block(&expected_raw).unwrap();
        let single_pass = parse_raw_block_at_height(encoded, height.0).unwrap();
        assert_eq!(single_pass.block, expected_parsed, "height {}: raw parse mismatch", height.0);
        assert_eq!(single_pass.transaction_count, decoded.transactions.len());

        let direct = parse_zakura_block(&decoded, height.0).unwrap();
        assert_eq!(direct, expected_parsed, "height {}: zakura parse mismatch", height.0);
    }

    assert!(tested_blocks > 50, "expected full zakura vector corpus, got {tested_blocks}");
    assert!(tested_txs > 200, "expected hundreds of transactions, got {tested_txs}");
}

/// Extracts a real v5 Sapling bundle with both spends and outputs, plus synthetic spends-only and
/// outputs-only variants derived from its wire encoding.
fn sample_v5_sapling_variants() -> (
    sapling::ShieldedData<sapling::SharedAnchor>,
    sapling::ShieldedData<sapling::SharedAnchor>,
    sapling::ShieldedData<sapling::SharedAnchor>,
) {
    let both = BLOCKS
        .iter()
        .filter_map(|bytes| Block::zcash_deserialize(*bytes).ok())
        .flat_map(|block| block.transactions)
        .find_map(|tx| match tx.as_ref() {
            Transaction::V5 { sapling_shielded_data: Some(data), .. }
                if data.spends().next().is_some() && data.outputs().next().is_some() =>
            {
                Some((**data).clone())
            }
            _ => None,
        })
        .expect("zakura vectors contain a v5 tx with Sapling spends and outputs");

    let template = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(both.clone())),
        orchard_shielded_data: None,
    };
    let wire = template.zcash_serialize_to_vec().unwrap();
    // Header (20) + 0 inputs (1) + 0 outputs (1) = 22 bytes before Sapling bundle.
    let mut reader = Reader::new(&wire[22..]);
    let spend_count = reader.count().unwrap();
    let spends_bytes = reader.take(spend_count * SAPLING_SPEND_PREFIX_BYTES).unwrap();
    let output_count = reader.count().unwrap();
    let outputs_bytes = reader.take(output_count * SAPLING_OUTPUT_PREFIX_BYTES).unwrap();
    let value_balance = reader.take(8).unwrap();
    let anchor = reader.take(32).unwrap();
    let spend_proofs_and_sigs = reader.take(spend_count * (192 + 64)).unwrap();
    let output_proofs = reader.take(output_count * 192).unwrap();
    let binding_sig = reader.take(64).unwrap();
    // Trailing 0x00 is nActionsOrchard.
    assert_eq!(reader.take(1).unwrap(), &[0]);
    reader.finish().unwrap();

    // Build spends-only v5 transaction and deserialize back via Zakura.
    let mut spends_only_wire = wire[..22].to_vec();
    push_compact_size(&mut spends_only_wire, spend_count);
    spends_only_wire.extend_from_slice(spends_bytes);
    push_compact_size(&mut spends_only_wire, 0);
    spends_only_wire.extend_from_slice(value_balance);
    spends_only_wire.extend_from_slice(anchor);
    spends_only_wire.extend_from_slice(spend_proofs_and_sigs);
    spends_only_wire.extend_from_slice(binding_sig);
    spends_only_wire.push(0); // nActionsOrchard = 0
    let spends_only = match Transaction::zcash_deserialize(spends_only_wire.as_slice()).unwrap() {
        Transaction::V5 { sapling_shielded_data: Some(data), .. } => *data,
        _ => panic!("expected v5 sapling spends-only"),
    };

    // Build outputs-only v5 transaction and deserialize back via Zakura.
    let mut outputs_only_wire = wire[..22].to_vec();
    push_compact_size(&mut outputs_only_wire, 0);
    push_compact_size(&mut outputs_only_wire, output_count);
    outputs_only_wire.extend_from_slice(outputs_bytes);
    outputs_only_wire.extend_from_slice(value_balance);
    outputs_only_wire.extend_from_slice(output_proofs);
    outputs_only_wire.extend_from_slice(binding_sig);
    outputs_only_wire.push(0); // nActionsOrchard = 0
    let outputs_only = match Transaction::zcash_deserialize(outputs_only_wire.as_slice()).unwrap() {
        Transaction::V5 { sapling_shielded_data: Some(data), .. } => *data,
        _ => panic!("expected v5 sapling outputs-only"),
    };

    (both, spends_only, outputs_only)
}

fn sample_transparent_parts() -> (Vec<transparent::Input>, Vec<transparent::Output>) {
    BLOCKS
        .iter()
        .filter_map(|bytes| Block::zcash_deserialize(*bytes).ok())
        .flat_map(|block| block.transactions)
        .find_map(|tx| {
            if !tx.is_coinbase() && !tx.inputs().is_empty() && !tx.outputs().is_empty() {
                Some((tx.inputs().to_vec(), tx.outputs().to_vec()))
            } else {
                None
            }
        })
        .expect("zakura vectors contain a non-coinbase transparent tx")
}

#[test]
fn v5_and_v6_zip244_differential_matrix_matches_zakura() {
    let (sapling_both, sapling_spends_only, sapling_outputs_only) = sample_v5_sapling_variants();
    let (t_inputs, t_outputs) = sample_transparent_parts();
    let orchard_base = sample_orchard_tx().orchard_shielded_data().unwrap().clone();

    // Distinct Ironwood bundles: one without and one with ENABLE_CROSS_ADDRESS.
    let mut ironwood_plain = orchard_base.clone();
    ironwood_plain.value_balance = amount::Amount::try_from(-12_345_i64).unwrap();
    let mut ironwood_cross = ironwood_plain.clone();
    ironwood_cross.flags |= orchard::Flags::ENABLE_CROSS_ADDRESS;

    let sapling_choices: &[(&str, Option<&sapling::ShieldedData<sapling::SharedAnchor>>)] = &[
        ("none", None),
        ("both", Some(&sapling_both)),
        ("spends", Some(&sapling_spends_only)),
        ("outputs", Some(&sapling_outputs_only)),
    ];
    let orchard_choices: &[(&str, Option<&orchard::ShieldedData>)] =
        &[("none", None), ("some", Some(&orchard_base))];
    let ironwood_choices: &[(&str, Option<&orchard::ShieldedData>)] =
        &[("none", None), ("plain", Some(&ironwood_plain)), ("cross", Some(&ironwood_cross))];
    let transparent_choices: &[(&str, &[transparent::Input], &[transparent::Output])] = &[
        ("none", &[], &[]),
        ("both", &t_inputs, &t_outputs),
        ("inputs", &t_inputs, &[]),
        ("outputs", &[], &t_outputs),
    ];
    let header_choices =
        [(LockTime::unlocked(), Height(0)), (LockTime::Height(Height(500_000)), Height(2_500_000))];

    let mut checked = 0usize;
    for &(lock_time, expiry_height) in &header_choices {
        for &(t_name, inputs, outputs) in transparent_choices {
            for &(s_name, sapling) in sapling_choices {
                for &(o_name, orchard) in orchard_choices {
                    // v5 combinations.
                    let v5_tx = Transaction::V5 {
                        network_upgrade: NetworkUpgrade::Nu5,
                        lock_time,
                        expiry_height,
                        inputs: inputs.to_vec(),
                        outputs: outputs.to_vec(),
                        sapling_shielded_data: sapling.cloned().map(Box::new),
                        orchard_shielded_data: orchard.cloned().map(Box::new),
                    };
                    let v5_bytes = v5_tx.zcash_serialize_to_vec().unwrap();
                    let v5_decoded = Transaction::zcash_deserialize(v5_bytes.as_slice()).unwrap();
                    let actual_txid = txid::txid_from_slice(&v5_bytes).unwrap();
                    assert_eq!(
                        actual_txid,
                        v5_decoded.hash(),
                        "v5 txid mismatch: t={t_name} s={s_name} o={o_name}"
                    );
                    assert_eq!(
                        parse_transaction(&v5_bytes, actual_txid, 1).unwrap(),
                        reference(&v5_decoded, 1),
                        "v5 compact mismatch: t={t_name} s={s_name} o={o_name}"
                    );
                    checked += 1;

                    // v6 combinations (including transparent-only, Sapling-only, Orchard-only,
                    // Ironwood-only, and Sapling+Orchard+Ironwood with and without cross-address).
                    for &(i_name, ironwood) in ironwood_choices {
                        let v6_tx = Transaction::V6 {
                            network_upgrade: NetworkUpgrade::Nu6_3,
                            lock_time,
                            expiry_height,
                            inputs: inputs.to_vec(),
                            outputs: outputs.to_vec(),
                            sapling_shielded_data: sapling.cloned().map(Box::new),
                            orchard_shielded_data: orchard.cloned().map(Box::new),
                            ironwood_shielded_data: ironwood.cloned(),
                        };
                        let v6_bytes = v6_tx.zcash_serialize_to_vec().unwrap();
                        let v6_decoded =
                            Transaction::zcash_deserialize(v6_bytes.as_slice()).unwrap();
                        let actual_txid = txid::txid_from_slice(&v6_bytes).unwrap();
                        assert_eq!(
                            actual_txid,
                            v6_decoded.hash(),
                            "v6 txid mismatch: t={t_name} s={s_name} o={o_name} i={i_name}"
                        );
                        assert_eq!(
                            parse_transaction(&v6_bytes, actual_txid, 1).unwrap(),
                            reference(&v6_decoded, 1),
                            "v6 compact mismatch: t={t_name} s={s_name} o={o_name} i={i_name}"
                        );
                        checked += 1;
                    }
                }
            }
        }
    }
    assert_eq!(checked, 2 * 4 * 4 * 2 * (1 + 3));

    // Ironwood ENABLE_CROSS_ADDRESS flag changes the v6 txid and matches Zakura.
    let v6_plain = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(10),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_plain),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v6_cross = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(10),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(ironwood_cross),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let plain_id = txid::txid_from_slice(&v6_plain).unwrap();
    let cross_id = txid::txid_from_slice(&v6_cross).unwrap();
    assert_eq!(plain_id, Transaction::zcash_deserialize(v6_plain.as_slice()).unwrap().hash());
    assert_eq!(cross_id, Transaction::zcash_deserialize(v6_cross.as_slice()).unwrap().hash());
    assert_ne!(plain_id, cross_id);
}

#[test]
fn v6_txid_is_anchor_invariant_while_v5_txid_is_anchor_sensitive() {
    let (sapling_both, _, _) = sample_v5_sapling_variants();
    let orchard_a = sample_orchard_tx().orchard_shielded_data().unwrap().clone();
    let alt_orchard_anchor = orchard::tree::Root::try_from([0x07; 32]).unwrap();
    assert_ne!(orchard_a.shared_anchor, alt_orchard_anchor);
    let mut orchard_b = orchard_a.clone();
    orchard_b.shared_anchor = alt_orchard_anchor;

    // Build a Sapling bundle with a different valid shared anchor by replacing the 32-byte anchor
    // on the wire and deserializing via Zakura.
    let alt_sapling_anchor: [u8; 32] = sapling::tree::NoteCommitmentTree::default().root().into();
    let orig_sapling_anchor: [u8; 32] = sapling_both.shared_anchor().unwrap().into();
    assert_ne!(orig_sapling_anchor, alt_sapling_anchor);
    let mut sapling_tx_wire = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_both.clone())),
        orchard_shielded_data: None,
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let anchor_pos = sapling_tx_wire
        .windows(32)
        .position(|w| w == orig_sapling_anchor)
        .expect("sapling anchor present in wire bytes");
    sapling_tx_wire[anchor_pos..anchor_pos + 32].copy_from_slice(&alt_sapling_anchor);
    let sapling_alt = match Transaction::zcash_deserialize(sapling_tx_wire.as_slice()).unwrap() {
        Transaction::V5 { sapling_shielded_data: Some(data), .. } => *data,
        _ => panic!("expected v5 sapling"),
    };

    // v5: changing either Sapling anchor or Orchard anchor changes txid.
    let v5_base = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_both.clone())),
        orchard_shielded_data: Some(Box::new(orchard_a.clone())),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v5_sapling_mut = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_alt.clone())),
        orchard_shielded_data: Some(Box::new(orchard_a.clone())),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v5_orchard_mut = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_both.clone())),
        orchard_shielded_data: Some(Box::new(orchard_b.clone())),
    }
    .zcash_serialize_to_vec()
    .unwrap();

    let v5_base_id = txid::txid_from_slice(&v5_base).unwrap();
    let v5_sapling_id = txid::txid_from_slice(&v5_sapling_mut).unwrap();
    let v5_orchard_id = txid::txid_from_slice(&v5_orchard_mut).unwrap();
    assert_eq!(v5_base_id, Transaction::zcash_deserialize(v5_base.as_slice()).unwrap().hash());
    assert_eq!(
        v5_sapling_id,
        Transaction::zcash_deserialize(v5_sapling_mut.as_slice()).unwrap().hash()
    );
    assert_eq!(
        v5_orchard_id,
        Transaction::zcash_deserialize(v5_orchard_mut.as_slice()).unwrap().hash()
    );
    assert_ne!(v5_base_id, v5_sapling_id);
    assert_ne!(v5_base_id, v5_orchard_id);

    // v6: changing Sapling, Orchard, or Ironwood anchor leaves txid identical.
    let v6_base = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_both)),
        orchard_shielded_data: Some(Box::new(orchard_a.clone())),
        ironwood_shielded_data: Some(orchard_a),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v6_all_anchors_mut = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: Some(Box::new(sapling_alt)),
        orchard_shielded_data: Some(Box::new(orchard_b.clone())),
        ironwood_shielded_data: Some(orchard_b),
    }
    .zcash_serialize_to_vec()
    .unwrap();

    let v6_base_id = txid::txid_from_slice(&v6_base).unwrap();
    let v6_mut_id = txid::txid_from_slice(&v6_all_anchors_mut).unwrap();
    assert_eq!(v6_base_id, Transaction::zcash_deserialize(v6_base.as_slice()).unwrap().hash());
    assert_eq!(
        v6_mut_id,
        Transaction::zcash_deserialize(v6_all_anchors_mut.as_slice()).unwrap().hash()
    );
    assert_eq!(v6_base_id, v6_mut_id);
}

#[test]
fn raw_block_structural_validation_matches_zakura_rejections() {
    let encoded = BLOCK_MAINNET_1687121_BYTES.as_slice();
    let decoded = Block::zcash_deserialize(encoded).unwrap();
    let height = decoded.coinbase_height().unwrap().0;

    // 1. Mismatched header and shorter slice in parse_raw_block_with_header returns error, no panic.
    let header = parse_block_header(encoded).unwrap();
    assert!(matches!(
        parse_raw_block_with_header(&encoded[..HEADER_PREFIX_BYTES], &header, height),
        Err(RawBlockParseError::Parse(CompactParseError::Framing {
            source: TransactionParseError::Truncated { .. },
            ..
        }))
    ));

    // 2. Oversized block (> MAX_BLOCK_BYTES) rejected before parsing.
    let mut oversized = encoded.to_vec();
    oversized.resize(MAX_BLOCK_BYTES as usize + 1, 0);
    assert!(parse_block_header(&oversized).is_err());
    assert!(RawIndexBlock::from_bytes(oversized.clone()).is_err());
    assert!(parse_raw_block_at_height(&oversized, height).is_err());
    assert!(parse_raw_block_with_header(&oversized, &header, height).is_err());

    // 3. Equihash solution lengths other than 36 or 1344 are rejected.
    for bad_len in [0usize, 35, 37, 1_343] {
        let mut block = Vec::new();
        block.extend_from_slice(&encoded[..HEADER_PREFIX_BYTES]);
        push_compact_size(&mut block, bad_len);
        block.extend(std::iter::repeat_n(0u8, bad_len));
        block.extend_from_slice(&encoded[header.transactions_offset - 1..]);
        assert!(Block::zcash_deserialize(block.as_slice()).is_err(), "len={bad_len}");
        assert!(parse_block_header(&block).is_err(), "len={bad_len}");
        assert!(RawIndexBlock::from_bytes(block.clone()).is_err(), "len={bad_len}");
        assert!(parse_raw_block_at_height(&block, height).is_err(), "len={bad_len}");
    }

    // 4. Non-coinbase v4 with 0 Sapling spends & 0 outputs and non-zero value_balance is rejected.
    let mut bad_v4 = Vec::new();
    bad_v4.extend_from_slice(&(4u32 | (1 << 31)).to_le_bytes());
    bad_v4.extend_from_slice(&SAPLING_GROUP_ID.to_le_bytes());
    bad_v4.push(0); // 0 inputs
    bad_v4.push(0); // 0 outputs
    bad_v4.extend_from_slice(&0u32.to_le_bytes()); // lock_time
    bad_v4.extend_from_slice(&0u32.to_le_bytes()); // expiry_height
    bad_v4.extend_from_slice(&1i64.to_le_bytes()); // non-zero value_balance
    bad_v4.push(0); // 0 spends
    bad_v4.push(0); // 0 outputs
    bad_v4.push(0); // 0 joinsplits
    assert!(Transaction::zcash_deserialize(bad_v4.as_slice()).is_err());
    assert!(parse_transaction(&bad_v4, transaction::Hash([0; 32]), 1).is_err());
    assert!(txid::txid_from_slice(&bad_v4).is_err());

    // 5. v5 with unknown or pre-NU5 consensus branch ID is rejected on both paths.
    let v5_orchard = sample_orchard_tx().zcash_serialize_to_vec().unwrap();
    for bad_branch in [0xdead_beef_u32, 0xe9ff_75a6_u32] {
        let mut mutated = v5_orchard.clone();
        mutated[8..12].copy_from_slice(&bad_branch.to_le_bytes());
        assert!(Transaction::zcash_deserialize(mutated.as_slice()).is_err());
        assert!(parse_transaction(&mutated, transaction::Hash([0; 32]), 1).is_err());
        assert!(txid::txid_from_slice(&mutated).is_err());
    }

    // 6. v6 with pre-NU6.3 (NU5) or unknown consensus branch ID is rejected on both paths.
    let orchard_data = sample_orchard_tx().orchard_shielded_data().unwrap().clone();
    let v6_orchard = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: Some(Box::new(orchard_data.clone())),
        ironwood_shielded_data: None,
    }
    .zcash_serialize_to_vec()
    .unwrap();
    for bad_branch in [0xdead_beef_u32, 0xc2d6_d0b4_u32] {
        let mut mutated = v6_orchard.clone();
        mutated[8..12].copy_from_slice(&bad_branch.to_le_bytes());
        assert!(Transaction::zcash_deserialize(mutated.as_slice()).is_err());
        assert!(parse_transaction(&mutated, transaction::Hash([0; 32]), 1).is_err());
        assert!(txid::txid_from_slice(&mutated).is_err());
    }

    // 7. Orchard reserved flags (including cross-address bit 0x04) and Ironwood reserved bit 0x08
    //    are rejected on both paths.
    let action_count = orchard_data.actions.len();
    // Header (20) + t_in(1) + t_out(1) + s_spend(1) + s_out(1) + o_count(1) + actions
    let flags_offset = 25 + action_count * ORCHARD_ACTION_BYTES;
    let mut bad_orchard_flags = v6_orchard.clone();
    bad_orchard_flags[flags_offset] |= orchard::Flags::ENABLE_CROSS_ADDRESS.bits();
    assert!(Transaction::zcash_deserialize(bad_orchard_flags.as_slice()).is_err());
    assert!(parse_transaction(&bad_orchard_flags, transaction::Hash([0; 32]), 1).is_err());
    assert!(txid::txid_from_slice(&bad_orchard_flags).is_err());

    let v6_ironwood = Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(1),
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: Some(orchard_data),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    // Extra 1 byte for nActionsOrchard = 0 before Ironwood bundle.
    let ironwood_flags_offset = 26 + action_count * ORCHARD_ACTION_BYTES;
    let mut bad_ironwood_flags = v6_ironwood;
    bad_ironwood_flags[ironwood_flags_offset] |= 0x08;
    assert!(Transaction::zcash_deserialize(bad_ironwood_flags.as_slice()).is_err());
    assert!(parse_transaction(&bad_ironwood_flags, transaction::Hash([0; 32]), 1).is_err());
    assert!(txid::txid_from_slice(&bad_ironwood_flags).is_err());

    // 8. Non-canonical Orchard Halo2 proof length is rejected on both paths.
    let proof_len_offset = flags_offset + 1 + 8 + 32;
    let mut bad_proof_len = v6_orchard[..proof_len_offset].to_vec();
    let canonical_proof = reader::expected_orchard_proof_size(action_count).unwrap();
    let wrong_proof = canonical_proof + 1;
    push_compact_size(&mut bad_proof_len, wrong_proof);
    bad_proof_len.extend(std::iter::repeat_n(0u8, wrong_proof));
    bad_proof_len.extend(std::iter::repeat_n(0u8, action_count * 64 + 64));
    bad_proof_len.push(0); // nActionsIronwood = 0
    assert!(Transaction::zcash_deserialize(bad_proof_len.as_slice()).is_err());
    assert!(parse_transaction(&bad_proof_len, transaction::Hash([0; 32]), 1).is_err());
    assert!(txid::txid_from_slice(&bad_proof_len).is_err());

    // 9. Malformed non-shielded v7 transaction in a block is rejected by BOTH RawIndexBlock and
    //    parse_raw_block_at_height (via Zakura fallback even when non-shielded).
    let bad_non_shielded_v7 = encode_v7_tx(&[], &[], &[]); // bogus branch ID 0x1234_5678
    assert!(Transaction::zcash_deserialize(bad_non_shielded_v7.as_slice()).is_err());
    let coinbase_bytes = decoded.transactions[0].zcash_serialize_to_vec().unwrap();
    let mut bad_v7_block = Vec::new();
    // Keep real header bytes up to transaction count.
    let tx_count_offset = header.transactions_offset - compact_size_len(decoded.transactions.len());
    bad_v7_block.extend_from_slice(&encoded[..tx_count_offset]);
    push_compact_size(&mut bad_v7_block, 2);
    bad_v7_block.extend_from_slice(&coinbase_bytes);
    bad_v7_block.extend_from_slice(&bad_non_shielded_v7);
    assert!(Block::zcash_deserialize(bad_v7_block.as_slice()).is_err());
    assert!(RawIndexBlock::from_bytes(bad_v7_block.clone()).is_err());
    assert!(parse_raw_block_at_height(&bad_v7_block, height).is_err());
}

#[test]
fn non_canonical_shielded_commitments_are_rejected_at_ingest() {
    // Find a real vector block with a non-coinbase Sapling output and flip its `cmu` to
    // `[0xff; 32]` (non-canonical BLS12-381 scalar encoding) while leaving header & coinbase
    // untouched.
    let (sapling_encoded, sapling_height, sapling_cmu) = BLOCKS
        .iter()
        .find_map(|bytes| {
            let decoded = Block::zcash_deserialize(*bytes).ok()?;
            let height = decoded.coinbase_height()?.0;
            let parsed = parse_raw_block_at_height(bytes, height).ok()?;
            let cmu = parsed
                .block
                .transactions
                .iter()
                .filter(|tx| tx.index > 0)
                .find_map(|tx| tx.sapling_outputs.first().map(|out| out.cmu))?;
            Some((bytes.to_vec(), height, cmu))
        })
        .expect("zakura vectors include a block with a non-coinbase Sapling output");
    let cmu_pos = sapling_encoded
        .windows(32)
        .position(|w| w == sapling_cmu)
        .expect("cmu appears in raw block bytes");
    let mut poisoned_sapling = sapling_encoded;
    poisoned_sapling[cmu_pos..cmu_pos + 32].fill(0xff);
    assert!(Block::zcash_deserialize(poisoned_sapling.as_slice()).is_err());
    assert!(matches!(
        parse_raw_block_at_height(&poisoned_sapling, sapling_height),
        Err(RawBlockParseError::Parse(CompactParseError::Transaction {
            source: TransactionParseError::InvalidStructure {
                reason: "non-canonical sapling note commitment",
                ..
            },
            ..
        }))
    ));

    // Find a real vector block with a non-coinbase Orchard action and flip its `cmx` to
    // `[0xff; 32]` (non-canonical Pallas Fp encoding) while leaving header & coinbase untouched.
    let (orchard_encoded, orchard_height, orchard_cmx) = BLOCKS
        .iter()
        .find_map(|bytes| {
            let decoded = Block::zcash_deserialize(*bytes).ok()?;
            let height = decoded.coinbase_height()?.0;
            let parsed = parse_raw_block_at_height(bytes, height).ok()?;
            let cmx = parsed
                .block
                .transactions
                .iter()
                .filter(|tx| tx.index > 0)
                .find_map(|tx| tx.orchard_actions.first().map(|act| act.commitment))?;
            Some((bytes.to_vec(), height, cmx))
        })
        .expect("zakura vectors include a block with a non-coinbase Orchard action");
    let cmx_pos = orchard_encoded
        .windows(32)
        .position(|w| w == orchard_cmx)
        .expect("cmx appears in raw block bytes");
    let mut poisoned_orchard = orchard_encoded;
    poisoned_orchard[cmx_pos..cmx_pos + 32].fill(0xff);
    assert!(Block::zcash_deserialize(poisoned_orchard.as_slice()).is_err());
    assert!(matches!(
        parse_raw_block_at_height(&poisoned_orchard, orchard_height),
        Err(RawBlockParseError::Parse(CompactParseError::Transaction {
            source: TransactionParseError::InvalidStructure {
                reason: "non-canonical orchard note commitment",
                ..
            },
            ..
        }))
    ));
}
