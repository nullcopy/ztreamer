use incrementalmerkletree::{Level, Position, frontier::Frontier};
use zakura_chain::{subtree::NoteCommitmentSubtreeIndex, transaction};
use ztreamer_chain::{
    test_utils::{mixed_records, record},
    types::{CompactSaplingOutput, CompactShieldedAction, CompactTransaction},
};
use ztreamer_snapshot::{
    manifest_entry::Frontiers,
    pool::{Pool, SubtreeRoot},
};

use super::*;
use crate::{
    index::{Index, StartFrontiers},
    test_utils::{open_index, populate},
    trees::{DEPTH, TreeNode},
};

/// The frontiers at the end of each record, as the library builds them one leaf at a time.
fn reference(records: &[CompactBlockRecord]) -> Vec<Frontiers> {
    fn append<H: TreeNode>(frontier: &mut Frontier<H, DEPTH>, commitments: &[[u8; 32]]) {
        commitments.iter().for_each(|cm| assert!(frontier.append(H::leaf(cm).unwrap())));
    }
    let commitments = |record: &CompactBlockRecord| {
        let txs = &record.transactions;
        let actions = |pool: fn(&CompactTransaction) -> &Vec<CompactShieldedAction>| {
            txs.iter().flat_map(pool).map(|action| action.commitment).collect::<Vec<_>>()
        };
        let sapling = txs.iter().flat_map(|tx| &tx.sapling_outputs).map(|o| o.cmu).collect();
        (sapling, actions(|tx| &tx.orchard_actions), actions(|tx| &tx.ironwood_actions))
    };
    let mut sapling = Frontier::<SaplingNode, DEPTH>::empty();
    let (mut orchard, mut ironwood) = (Frontier::empty(), Frontier::empty());
    records
        .iter()
        .map(|record| {
            let (block_sapling, block_orchard, block_ironwood): (Vec<_>, Vec<_>, Vec<_>) =
                commitments(record);
            append(&mut sapling, &block_sapling);
            append::<OrchardNode>(&mut orchard, &block_orchard);
            append::<OrchardNode>(&mut ironwood, &block_ironwood);
            Frontiers {
                sapling: SaplingNode::rpc_bytes(sapling.clone()),
                orchard: OrchardNode::rpc_bytes(orchard.clone()),
                ironwood: OrchardNode::rpc_bytes(ironwood.clone()),
            }
        })
        .collect()
}

/// [`mixed_records`] with the Orchard actions of each block above 600 also in Ironwood, so
/// that each pool has commitments and Ironwood starts late.
fn records(count: u32) -> Vec<CompactBlockRecord> {
    let mut sizes = TreeSizes::default();
    mixed_records(count)
        .into_iter()
        .map(|mut block| {
            if block.height > 600 {
                for tx in &mut block.transactions {
                    tx.ironwood_actions = tx.orchard_actions.clone();
                }
            }
            sizes = sizes.checked_add(block.additions()).unwrap();
            block.end_tree_sizes = sizes;
            block
        })
        .collect()
}

/// Returns one valid Sapling output and one valid Orchard/Ironwood action from test fixtures.
fn sample_shielded_items() -> (CompactSaplingOutput, CompactShieldedAction) {
    let recs = mixed_records(20);
    let sapling = recs
        .iter()
        .flat_map(|r| &r.transactions)
        .flat_map(|tx| &tx.sapling_outputs)
        .copied()
        .next()
        .expect("mixed_records contains a sapling output");
    let orchard = recs
        .iter()
        .flat_map(|r| &r.transactions)
        .flat_map(|tx| &tx.orchard_actions)
        .copied()
        .next()
        .expect("mixed_records contains an orchard action");
    (sapling, orchard)
}

/// Generates `count` distinct canonical nodes of `H` starting at `seed_offset`.
fn distinct_nodes<H: TreeNode>(count: usize, seed_offset: u64) -> Vec<H> {
    let mut nodes = Vec::with_capacity(count);
    for seed in seed_offset.. {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&seed.to_le_bytes());
        if let Some(node) = H::from_bytes(bytes) {
            nodes.push(node);
            if nodes.len() == count {
                return nodes;
            }
        }
    }
    unreachable!()
}

/// Builds a frontier at size `65_535` (position `65_534`, 15 ommers for levels 1..=15) along
/// with the expected level-16 subtree root when `next_leaf` is appended at position `65_535`.
fn frontier_before_first_subtree<H: TreeNode>(
    seed_offset: u64,
    next_leaf: H,
) -> (Frontier<H, DEPTH>, H) {
    let nodes = distinct_nodes::<H>(16, seed_offset);
    let leaf = nodes[0].clone();
    let ommers = nodes[1..16].to_vec();
    let mut carry = H::combine(Level::from(0), &leaf, &next_leaf);
    for (level, ommer) in (1u8..16).zip(&ommers) {
        carry = H::combine(Level::from(level), ommer, &carry);
    }
    let frontier = Frontier::from_parts(Position::from(65_534), leaf, ommers).unwrap();
    (frontier, carry)
}

/// Extends the trees until they reach the tip. Returns the extensions.
fn extend_all(index: &Index) -> Vec<TreeExtension> {
    std::iter::from_fn(|| index.extend_trees(4).unwrap()).collect()
}

/// Checks the tree state of each block of `records` against [`reference`].
fn assert_trees(index: &Index, records: &[CompactBlockRecord]) {
    let snapshot = index.latest().unwrap();
    assert_eq!(snapshot.trees_through().unwrap(), records.last().map(|record| record.height));
    for (record, expected) in records.iter().zip(reference(records)) {
        let frontiers = snapshot.tree_frontiers(record.height, record.end_tree_sizes).unwrap();
        assert_eq!(frontiers, Some(expected), "height {}", record.height);
    }
}

/// `count` blocks after `ancestor` with other hashes and commitments than `records`.
fn branch(
    records: &[CompactBlockRecord],
    ancestor: &CompactBlockRecord,
    count: u32,
) -> Vec<CompactBlockRecord> {
    let (mut sizes, mut previous) = (ancestor.end_tree_sizes, ancestor.hash);
    (ancestor.height + 1..=ancestor.height + count)
        .map(|height| {
            let source = &records[(height as usize * 7 + 3) % records.len()];
            let mut block = record(height, source.transactions.clone());
            block.hash.0[31] = 0xbb;
            block.previous_hash = previous;
            sizes = sizes.checked_add(block.additions()).unwrap();
            block.end_tree_sizes = sizes;
            previous = block.hash;
            block
        })
        .collect()
}

#[test]
fn extensions_over_sealed_and_mutable_blocks_give_every_tree_state() {
    let dir = tempfile::tempdir().unwrap();
    let index = open_index(dir.path());
    let records = records(1_300);
    assert!(index.extend_trees(4).unwrap().is_none(), "an empty index has no blocks");

    // A first extension over mutable blocks ends inside a chunk. The next one goes on from
    // it over sealed ranges and mutable blocks.
    populate(&index, &records[..450], None);
    let first = extend_all(&index);
    assert_eq!(first.first().unwrap().start_height, 0);
    assert_eq!(first.last().unwrap().end_height, 449);
    assert_trees(&index, &records[..450]);

    populate(&index, &records[450..], Some(999));
    let second = extend_all(&index);
    assert_eq!(second.first().unwrap().start_height, 450);
    assert_eq!(second.last().unwrap().end_height, 1_299);
    let commitments: u64 = first.iter().chain(&second).map(|e| e.commitments).sum();
    let sizes = records.last().unwrap().end_tree_sizes;
    assert!(sizes.sapling > 4_096 && sizes.orchard > 4_096 && sizes.ironwood > 4_096);
    assert_eq!(commitments, records.last().unwrap().end_tree_sizes.total());
    assert_trees(&index, &records);
    index.latest().unwrap().verify_continuity().unwrap();
}

#[test]
fn tree_input_budget_splits_ranges_and_mutable_records() {
    let dir = tempfile::tempdir().unwrap();
    let index = open_index(dir.path());
    let records = (0..2_002).map(|height| record(height, Vec::new())).collect::<Vec<_>>();
    populate(&index, &records, Some(1_999));
    // A budget smaller than one item must still make progress on each pass.
    for end in [999, 1_999, 2_000, 2_001] {
        let read = TreeRead::read_limited(&index.latest().unwrap(), 1).unwrap().unwrap();
        let rows = read.decode(1).unwrap().hash(1).unwrap();
        assert_eq!(rows.end.height, end);
        index.write_tree_rows(rows).unwrap();
    }
    assert_trees(&index, &records);
}

#[test]
fn a_reorg_truncates_the_trees_and_they_extend_over_the_new_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let index = open_index(dir.path());
    let records = records(1_300);
    let state = populate(&index, &records, Some(999));
    extend_all(&index);

    // An ordinary reorg in the mutable blocks.
    let ancestor = &records[1_100];
    let mut canonical = records[..=1_100].to_vec();
    canonical.extend(branch(&records, ancestor, 50));
    let replacement = canonical[1_101..].to_vec();
    let id = BlockId::new(ancestor.height, ancestor.hash);
    let state =
        index.replace_mutable_suffix(state.generation(), id, replacement, Some(999)).unwrap();
    assert_eq!(index.latest().unwrap().trees_through().unwrap(), Some(1_100));
    assert_eq!(extend_all(&index).len(), 1);
    assert_trees(&index, &canonical);

    // A deep reorg into the sealed ranges.
    let ancestor = &canonical[950];
    let mut deep = canonical[..=950].to_vec();
    deep.extend(branch(&records, ancestor, 120));
    let replacement = deep[951..].to_vec();
    let id = BlockId::new(ancestor.height, ancestor.hash);
    index.replace_deep_suffix(state.generation(), id, replacement, None).unwrap();
    assert_eq!(index.latest().unwrap().trees_through().unwrap(), Some(950));
    extend_all(&index);
    assert_trees(&index, &deep);
    index.latest().unwrap().verify_continuity().unwrap();
}

#[test]
fn rows_from_before_a_reorg_are_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let index = open_index(dir.path());
    let records = records(300);
    let state = populate(&index, &records, None);

    let read = TreeRead::read(&index.latest().unwrap()).unwrap().unwrap();
    let rows = read.decode(2).unwrap().hash(2).unwrap();
    let ancestor = &records[200];
    let id = BlockId::new(ancestor.height, ancestor.hash);
    index
        .replace_mutable_suffix(state.generation(), id, branch(&records, ancestor, 20), None)
        .unwrap();

    let mut txn = index.env.write_txn().unwrap();
    let moved = rows.write(&mut txn, index.tables).unwrap_err();
    assert!(matches!(moved, IndexError::Tree(TreeError::Moved)), "{moved}");
    drop(txn);
    assert_eq!(index.latest().unwrap().trees_through().unwrap(), None);
}

#[test]
fn concurrent_three_pool_hash_matches_single_thread_subtrees_and_error_order() {
    let recs = records(800);
    let build = || {
        let genesis = StartFrontiers {
            sapling: Frontier::empty(),
            orchard: Frontier::empty(),
            ironwood: Frontier::empty(),
        };
        let mut run = TreeRun::from_frontiers(None, TreeSizes::default(), genesis).unwrap();
        for rec in &recs {
            run.push(rec).unwrap();
        }
        run
    };

    let single = build().hash(1).unwrap();
    let multi = build().hash(4).unwrap();
    for height in [0, 1, 255, 600, 601, 799] {
        assert_eq!(multi.frontiers(height), single.frontiers(height), "height {height}");
    }

    // Seed all three pools at size 65,535 so one block completes subtree index 0 in every pool.
    let (sapling_out, orchard_act) = sample_shielded_items();
    let (sapling_start, sapling_root) = frontier_before_first_subtree::<SaplingNode>(
        10,
        SaplingNode::leaf(&sapling_out.cmu).unwrap(),
    );
    let (orchard_start, orchard_root) = frontier_before_first_subtree::<OrchardNode>(
        100,
        OrchardNode::leaf(&orchard_act.commitment).unwrap(),
    );
    let (ironwood_start, ironwood_root) = frontier_before_first_subtree::<OrchardNode>(
        200,
        OrchardNode::leaf(&orchard_act.commitment).unwrap(),
    );
    let start_sizes = TreeSizes { sapling: 65_535, orchard: 65_535, ironwood: 65_535 };
    let mut completing = record(
        1_000,
        vec![CompactTransaction {
            index: 0,
            txid: transaction::Hash([0x55; 32]),
            fee: 0,
            sapling_spends: Vec::new(),
            sapling_outputs: vec![sapling_out],
            orchard_actions: vec![orchard_act],
            ironwood_actions: vec![orchard_act],
        }],
    );
    completing.end_tree_sizes = start_sizes.checked_add(completing.additions()).unwrap();

    let expected_roots = vec![
        SubtreeRoot {
            index: NoteCommitmentSubtreeIndex(0),
            root: SaplingNode::subtree(Pool::Sapling, sapling_root),
        },
        SubtreeRoot {
            index: NoteCommitmentSubtreeIndex(0),
            root: OrchardNode::subtree(Pool::Orchard, orchard_root),
        },
        SubtreeRoot {
            index: NoteCommitmentSubtreeIndex(0),
            root: OrchardNode::subtree(Pool::Ironwood, ironwood_root),
        },
    ];
    let build_completing = || {
        let mut run = TreeRun::from_frontiers(
            Some(999),
            start_sizes,
            StartFrontiers {
                sapling: sapling_start.clone(),
                orchard: orchard_start.clone(),
                ironwood: ironwood_start.clone(),
            },
        )
        .unwrap();
        run.push(&completing).unwrap();
        run
    };
    let baseline = build_completing().hash(1).unwrap();
    assert_eq!(baseline.subtree_roots(1_000..=1_000), expected_roots);
    for threads in [0, 4, 16] {
        let rows = build_completing().hash(threads).unwrap();
        assert_eq!(rows.subtree_roots(1_000..=1_000), expected_roots, "threads={threads}");
        assert_eq!(rows.frontiers(1_000), baseline.frontiers(1_000), "threads={threads}");
    }

    // Error precedence across chunks: Orchard fails in chunk 0 (earliest block with Orchard),
    // while Sapling fails in a later chunk (>256 leaves). Sapling must still be reported first.
    let mut cross_chunk = recs[..400].to_vec();
    let bad_orchard_height = cross_chunk
        .iter_mut()
        .find(|rec| rec.additions().orchard > 0)
        .map(|rec| {
            for tx in &mut rec.transactions {
                for action in &mut tx.orchard_actions {
                    action.commitment = [0xff; 32];
                }
            }
            rec.height
        })
        .unwrap();
    let bad_sapling_height = cross_chunk
        .iter_mut()
        .rev()
        .find(|rec| rec.additions().sapling > 0 && rec.end_tree_sizes.sapling > 300)
        .map(|rec| {
            for tx in &mut rec.transactions {
                for output in &mut tx.sapling_outputs {
                    output.cmu = [0xff; 32];
                }
            }
            rec.height
        })
        .unwrap();
    assert!(bad_orchard_height < bad_sapling_height);
    let genesis = StartFrontiers {
        sapling: Frontier::empty(),
        orchard: Frontier::empty(),
        ironwood: Frontier::empty(),
    };
    let mut run = TreeRun::from_frontiers(None, TreeSizes::default(), genesis).unwrap();
    for rec in &cross_chunk {
        run.push(rec).unwrap();
    }
    let err = run.hash(4).unwrap_err();
    assert!(
        matches!(err, TreeError::Commitment { pool: "sapling", height } if height == bad_sapling_height),
        "{err}"
    );
}

#[test]
fn concurrent_hash_handles_empty_middle_pool_and_ironwood_only() {
    let (sapling_out, orchard_act) = sample_shielded_items();

    // Empty middle pool (Sapling + Ironwood across multiple chunks, Orchard empty).
    let mut sizes = TreeSizes::default();
    let empty_middle: Vec<_> = (0..4u32)
        .map(|height| {
            let mut block = record(
                height,
                vec![CompactTransaction {
                    index: 0,
                    txid: transaction::Hash([height as u8; 32]),
                    fee: 0,
                    sapling_spends: Vec::new(),
                    sapling_outputs: vec![sapling_out; 100],
                    orchard_actions: Vec::new(),
                    ironwood_actions: vec![orchard_act; 100],
                }],
            );
            sizes = sizes.checked_add(block.additions()).unwrap();
            block.end_tree_sizes = sizes;
            block
        })
        .collect();
    let expected = reference(&empty_middle);
    for threads in [1, 4] {
        let genesis = StartFrontiers {
            sapling: Frontier::empty(),
            orchard: Frontier::empty(),
            ironwood: Frontier::empty(),
        };
        let mut run = TreeRun::from_frontiers(None, TreeSizes::default(), genesis).unwrap();
        for rec in &empty_middle {
            run.push(rec).unwrap();
        }
        let rows = run.hash(threads).unwrap();
        for (rec, want) in empty_middle.iter().zip(&expected) {
            assert_eq!(rows.frontiers(rec.height).as_ref(), Some(want), "threads={threads}");
        }
    }

    // Ironwood-only (Sapling and Orchard empty).
    let mut sizes = TreeSizes::default();
    let ironwood_only: Vec<_> = (0..4u32)
        .map(|height| {
            let mut block = record(
                height,
                vec![CompactTransaction {
                    index: 0,
                    txid: transaction::Hash([0x80 + height as u8; 32]),
                    fee: 0,
                    sapling_spends: Vec::new(),
                    sapling_outputs: Vec::new(),
                    orchard_actions: Vec::new(),
                    ironwood_actions: vec![orchard_act; 100],
                }],
            );
            sizes = sizes.checked_add(block.additions()).unwrap();
            block.end_tree_sizes = sizes;
            block
        })
        .collect();
    let expected = reference(&ironwood_only);
    for threads in [1, 4] {
        let genesis = StartFrontiers {
            sapling: Frontier::empty(),
            orchard: Frontier::empty(),
            ironwood: Frontier::empty(),
        };
        let mut run = TreeRun::from_frontiers(None, TreeSizes::default(), genesis).unwrap();
        for rec in &ironwood_only {
            run.push(rec).unwrap();
        }
        let rows = run.hash(threads).unwrap();
        for (rec, want) in ironwood_only.iter().zip(&expected) {
            assert_eq!(rows.frontiers(rec.height).as_ref(), Some(want), "threads={threads}");
        }
    }
}

#[test]
fn tree_frontiers_rejects_noncanonical_and_malformed_rows_per_pool() {
    let dir = tempfile::tempdir().unwrap();
    let index = open_index(dir.path());
    let (sapling_out, orchard_act) = sample_shielded_items();

    // Block 0: 256 leaves per pool (completes chunk 0 -> stores level-8 index 0).
    // Block 1: 2 leaves per pool (size 258, position 257 = 0x101 -> leaf + level-0 low ommer +
    // level-8 index 0 stored sibling).
    // Block 2: 0 leaves (reuses block 1's low row).
    let mut sizes = TreeSizes::default();
    let mut make_block = |height: u32, count: usize, prev: Option<block::Hash>| {
        let txs = if count == 0 {
            Vec::new()
        } else {
            vec![CompactTransaction {
                index: 0,
                txid: transaction::Hash([height as u8; 32]),
                fee: 0,
                sapling_spends: Vec::new(),
                sapling_outputs: vec![sapling_out; count],
                orchard_actions: vec![orchard_act; count],
                ironwood_actions: vec![orchard_act; count],
            }]
        };
        let mut blk = record(height, txs);
        if let Some(prev) = prev {
            blk.previous_hash = prev;
        }
        sizes = sizes.checked_add(blk.additions()).unwrap();
        blk.end_tree_sizes = sizes;
        blk
    };
    let b0 = make_block(0, 256, None);
    let b1 = make_block(1, 2, Some(b0.hash));
    let b2 = make_block(2, 0, Some(b1.hash));
    let blocks = vec![b0, b1, b2];

    populate(&index, &blocks, None);
    extend_all(&index);
    let target_sizes = blocks[1].end_tree_sizes;
    assert_eq!(target_sizes, TreeSizes { sapling: 258, orchard: 258, ironwood: 258 });
    assert_trees(&index, &blocks);

    let assert_row_err = |pool: Pool, height: u32, label: &str| {
        let err = index.latest().unwrap().tree_frontiers(height, target_sizes).unwrap_err();
        assert!(
            matches!(err, IndexError::Tree(TreeError::Row { pool: p }) if p == pool.as_str()),
            "{label} for {}: got {err}",
            pool.as_str()
        );
    };

    for pool in [Pool::Sapling, Pool::Orchard, Pool::Ironwood] {
        let (orig_low, orig_upper) = {
            let ro = index.env.read_txn().unwrap();
            let (_, low) = index.tables.tree_lows.raw_at_or_below(&ro, pool, 1).unwrap().unwrap();
            let upper = *index.tables.tree_nodes.get_bytes(&ro, pool, 8, 0).unwrap().unwrap();
            (low.to_vec(), upper)
        };
        assert_eq!(orig_low.len(), 4 + 32 + 32);

        // 1. Noncanonical leaf (bytes 4..36).
        let mut bad_leaf = orig_low.clone();
        bad_leaf[4..36].fill(0xff);
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_lows.put_raw(&mut rw, pool, 1, &bad_leaf).unwrap();
            rw.commit().unwrap();
        }
        assert_row_err(pool, 1, "noncanonical leaf");
        assert_row_err(pool, 2, "noncanonical leaf via empty block");

        // 2. Noncanonical low ommer (bytes 36..68).
        let mut bad_ommer = orig_low.clone();
        bad_ommer[36..68].fill(0xff);
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_lows.put_raw(&mut rw, pool, 1, &bad_ommer).unwrap();
            rw.commit().unwrap();
        }
        assert_row_err(pool, 1, "noncanonical low ommer");

        // 3. Position mismatch (valid length for position 256, but sizes demand 257).
        let mut wrong_pos = Vec::with_capacity(4 + 32);
        wrong_pos.extend_from_slice(&256u32.to_be_bytes());
        wrong_pos.extend_from_slice(&orig_low[4..36]);
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_lows.put_raw(&mut rw, pool, 1, &wrong_pos).unwrap();
            rw.commit().unwrap();
        }
        assert_row_err(pool, 1, "position mismatch");

        // Restore valid low row.
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_lows.put_raw(&mut rw, pool, 1, &orig_low).unwrap();
            rw.commit().unwrap();
        }

        // 4. Noncanonical upper sibling (level 8, index 0).
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_nodes.put_raw(&mut rw, pool, 8, 0, &[0xff; 32]).unwrap();
            rw.commit().unwrap();
        }
        assert_row_err(pool, 1, "noncanonical upper sibling");
        assert_row_err(pool, 2, "noncanonical upper sibling via empty block");

        // 5. Wrong-length upper sibling (31 bytes and 33 bytes).
        for bad_len in [31usize, 33] {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_nodes.put_raw(&mut rw, pool, 8, 0, &vec![0u8; bad_len]).unwrap();
            rw.commit().unwrap();
            assert_row_err(pool, 1, "wrong-length upper sibling");
        }

        // 6. Missing upper sibling.
        {
            let mut rw = index.env.write_txn().unwrap();
            assert!(index.tables.tree_nodes.delete_raw(&mut rw, pool, 8, 0).unwrap());
            rw.commit().unwrap();
        }
        assert_row_err(pool, 1, "missing upper sibling");

        // Restore valid upper sibling and confirm normal reads succeed again.
        {
            let mut rw = index.env.write_txn().unwrap();
            index.tables.tree_nodes.put_raw(&mut rw, pool, 8, 0, &orig_upper).unwrap();
            rw.commit().unwrap();
        }
        assert!(index.latest().unwrap().tree_frontiers(1, target_sizes).unwrap().is_some());
        assert!(index.latest().unwrap().tree_frontiers(2, target_sizes).unwrap().is_some());
    }
}
