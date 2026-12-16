//! Deterministic storage-only streams. No transaction execution or network traffic is timed.

use super::{common, dirty_pages, write_bytes};
use alloy_primitives::{keccak256, map::B256Map, B256, U256};
use reth_db::{
    cursor::DbDupCursorRO, mdbx::DatabaseArguments, open_db_read_only, tables::HashedStorages,
    test_utils::TempDatabase, transaction::DbTx, Database,
};
use reth_provider::{test_utils::create_test_provider_factory, TrieWriter};
use reth_storage_api::{StateWriter, StorageSettings, StorageSettingsCache};
use reth_trie::{
    proof_v2::MultiProofCalculator, test_utils::storage_root_prehashed, trie_cursor::TrieCursor,
    updates::TrieUpdatesSorted, HashedPostStateSorted, HashedStorageSorted,
};
use reth_trie_db::{
    DatabaseHashedCursorFactory, DatabaseStorageTrieCursor, DatabaseTrieCursorFactory,
    PackedKeyAdapter, PackedStoragesTrie,
};
use std::{
    fmt::Write,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

const SLOTS: usize = 8192;
const CHANGES: usize = 256;
const WARMUP: usize = 8;
const BLOCKS: usize = 48;
const BURST: usize = 8;

pub(super) fn run() {
    let batch = if std::env::args().any(|s| s == "--batch") { 4 } else { 1 };
    let gap_ms = if std::env::args().any(|s| s == "--burst") { 40 } else { 0 };
    let distinct = std::env::args().any(|s| s == "--distinct");
    println!("owners,workload,batch,gap_ms,block,slots,nodes,identical,deleted,dirty_pages,write_bytes,arrival_ns,start_ns,slots_ns,trie_ns,commit_ns,end_ns,roots");
    for owners in [1, 16] {
        for churn in [false, true] {
            replay(owners, churn, batch, gap_ms, distinct);
        }
    }
}

// Vary the physical trie paths without changing the sequence of logical slot operations.
fn slot(i: usize, owner: B256, distinct: bool) -> B256 {
    let key = B256::from(U256::from(i));
    if distinct {
        key ^ owner
    } else {
        key
    }
}

// Hold total slot count and per-block traffic constant across owner counts.
fn changes(owners: usize, churn: bool, block: usize, distinct: bool) -> HashedPostStateSorted {
    let size = SLOTS / owners;
    let count = CHANGES / owners;
    let mut state = HashedPostStateSorted::default();
    for i in 0..owners {
        let owner = keccak256(i.to_be_bytes());
        let mut slots = Vec::new();
        let mut push = |index, value| slots.push((keccak256(slot(index, owner, distinct)), value));
        if block == 0 {
            for j in 0..size {
                push(j, U256::ONE);
            }
        } else if churn {
            for j in (block - 1) * count / 2..block * count / 2 {
                push(j, U256::ZERO);
                push(size + j, U256::from(block + 1));
            }
        } else {
            for j in 0..count {
                push(j, U256::from(block + 1));
            }
        }
        slots.sort_unstable_by_key(|(key, _)| *key);
        state.storages.insert(owner, HashedStorageSorted { storage_slots: slots });
    }
    state
}

fn replay(owners: usize, churn: bool, batch: usize, gap_ms: u64, distinct: bool) {
    let workload = if churn { "churn" } else { "repeat" };
    let factory = create_test_provider_factory();
    factory.set_storage_settings_cache(StorageSettings::v2());
    let mut states = Vec::new();
    let mut tries = Vec::new();
    let mut roots = Vec::new();

    // Generate each block against its predecessor, then roll back the generation transaction.
    // The measured replay starts at the same committed seed regardless of batch size.
    let mut provider = factory.provider_rw().unwrap();
    let page_size = u64::from(provider.tx_ref().inner().env().stat().unwrap().page_size());
    for block in 0..=WARMUP + BLOCKS {
        let state = changes(owners, churn, block, distinct);
        provider.write_hashed_state(&state).unwrap();
        let mut storages = B256Map::default();
        let mut block_roots = Vec::new();
        for (owner, prefixes) in state.construct_prefix_sets().storage_prefix_sets {
            let (root, _, nodes) =
                common::storage_root::<_, PackedKeyAdapter>(provider.tx_ref(), owner)
                    .with_prefix_set(prefixes.freeze())
                    .root_with_updates()
                    .unwrap();
            block_roots.push((owner, root));
            storages.insert(owner, nodes.into_sorted());
        }
        let updates = TrieUpdatesSorted::new(Vec::new(), storages);
        block_roots.sort_unstable_by_key(|(owner, _)| *owner);
        roots.push(keccak256(block_roots.iter().flat_map(|(_, root)| root.0).collect::<Vec<_>>()));
        assert_eq!(provider.write_trie_updates_sorted(&updates).unwrap(), updates.total_len());
        states.push(state);
        tries.push(updates);
        if block == 0 {
            provider.commit().unwrap();
            provider = factory.provider_rw().unwrap();
        }
    }
    drop(provider);

    let mut expected = tries[0].clone();
    let mut batches = Vec::new();
    for end in (batch..=WARMUP + BLOCKS).step_by(batch) {
        let range = end + 1 - batch..=end;
        let state = HashedPostStateSorted::disjointed_merge_batch(
            &states[range.clone()].iter().collect::<Vec<_>>(),
            &[],
        );
        let trie = TrieUpdatesSorted::disjointed_merge_batch(
            &tries[range].iter().collect::<Vec<_>>(),
            &[],
        );
        let mut identical = 0;
        let mut deleted = 0;
        for (owner, updates) in trie.storage_tries_ref() {
            let before = &expected.storage_tries_ref()[owner].storage_nodes;
            for (path, node) in &updates.storage_nodes {
                if node.is_none() {
                    deleted += 1;
                } else if let Ok(i) = before.binary_search_by_key(path, |(p, _)| *p) &&
                    before[i].1 == *node
                {
                    identical += 1;
                }
            }
        }
        expected.extend_ref_and_sort(&trie);
        batches.push((end, state, trie, identical, deleted));
    }

    let mut output = String::with_capacity(16384);
    let mut start = Instant::now();
    for (end, state, trie, identical, deleted) in &batches {
        if *end <= WARMUP {
            let provider = factory.provider_rw().unwrap();
            provider.write_hashed_state(state).unwrap();
            provider.write_trie_updates_sorted(trie).unwrap();
            provider.commit().unwrap();
            start = Instant::now();
            continue
        }
        let block = end - WARMUP;
        let arrival = Duration::from_millis(gap_ms * ((block - 1) / BURST) as u64);
        if let Some(wait) = arrival.checked_sub(start.elapsed()) {
            thread::sleep(wait);
        }
        let begin = start.elapsed();
        let bytes = write_bytes().unwrap();
        let provider = factory.provider_rw().unwrap();
        let t = Instant::now();
        provider.write_hashed_state(state).unwrap();
        let slots = t.elapsed();
        let t = Instant::now();
        let processed = provider.write_trie_updates_sorted(trie).unwrap();
        let write = t.elapsed();
        assert_eq!(processed, trie.total_len());
        let dirty = dirty_pages(provider.tx_ref().inner(), page_size);
        let t = Instant::now();
        provider.commit().unwrap();
        let commit = t.elapsed();
        let finish = start.elapsed();
        let written = write_bytes().unwrap() - bytes;
        writeln!(output, "{owners},{workload},{batch},{gap_ms},{block},{},{processed},{identical},{deleted},{dirty},{written},{},{},{},{},{},{},{}",
            state.total_len(), arrival.as_nanos(), begin.as_nanos(), slots.as_nanos(),
            write.as_nanos(), commit.as_nanos(), finish.as_nanos(), roots[*end]).unwrap();
    }

    let db = Arc::try_unwrap(factory.into_db()).unwrap();
    let path = db.path().to_owned();
    drop(db.into_inner_db());
    let db = TempDatabase::new(
        open_db_read_only(path.join("db"), DatabaseArguments::test()).unwrap(),
        path,
    );
    let tx = db.tx().unwrap();
    assert_eq!(tx.entries::<HashedStorages>().unwrap(), SLOTS);
    let mut count = 0;
    let mut calc = MultiProofCalculator::new(
        DatabaseTrieCursorFactory::<_, PackedKeyAdapter>::new(&tx),
        DatabaseHashedCursorFactory::new(&tx),
        Default::default(),
        Default::default(),
    );
    let full =
        HashedPostStateSorted::disjointed_merge_batch(&states.iter().collect::<Vec<_>>(), &[]);
    let mut storage = tx.cursor_dup_read::<HashedStorages>().unwrap();
    for (&owner, updates) in expected.storage_tries_ref() {
        let cursor = tx.cursor_dup_read::<PackedStoragesTrie>().unwrap();
        let mut trie = DatabaseStorageTrieCursor::<_, PackedKeyAdapter>::new(cursor, owner);
        for (key, node) in &updates.storage_nodes {
            assert_eq!(trie.seek_exact(*key).unwrap().map(|(_, n)| n).as_ref(), node.as_ref());
            count += usize::from(node.is_some());
        }
        let leaves = &full.storages[&owner].storage_slots;
        for &(key, value) in leaves {
            let actual = storage.seek_by_key_subkey(owner, key).unwrap().filter(|e| e.key == key);
            assert_eq!(actual.map(|e| e.value), (!value.is_zero()).then_some(value));
        }
        let root = storage_root_prehashed(leaves.iter().copied().filter(|(_, v)| !v.is_zero()));
        let slots =
            [0, SLOTS / owners - 1, SLOTS / owners, SLOTS * 2].map(|i| slot(i, owner, distinct));
        let proof = calc.storage_multiproof(owner, slots.map(keccak256)).unwrap();
        assert_eq!(proof.root, root);
        for key in slots {
            proof.storage_proof(key).unwrap().verify(root).unwrap();
        }
    }
    assert_eq!(tx.entries::<PackedStoragesTrie>().unwrap(), count);
    print!("{output}");
}
