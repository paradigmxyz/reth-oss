//! Run with cargo bench -p reth-trie-db --bench storage_writes.
//! Each row measures one independent durable transaction. Setup and reopen checks are untimed.
//! Pass `-- --stream` to replay consecutive storage updates via the provider.

#[path = "../tests/common/mod.rs"]
mod common;
mod stream;

use alloy_primitives::{keccak256, B256, U256};
use reth_db::{
    init_db,
    mdbx::{ffi, DatabaseArguments, Transaction, RW},
    open_db_read_only,
    tables::HashedStorages,
    test_utils::{tempdir_path, TempDatabase},
    transaction::{DbTx, DbTxMut},
    Database, DatabaseEnv,
};
use reth_primitives_traits::StorageEntry;
use reth_trie::{
    prefix_set::PrefixSetMut, proof_v2::MultiProofCalculator, test_utils::storage_root_prehashed,
    trie_cursor::TrieCursor, updates::StorageTrieUpdatesSorted, BranchNodeCompact, Nibbles,
};
use reth_trie_db::{
    DatabaseHashedCursorFactory, DatabaseStorageTrieCursor, DatabaseTrieCursorFactory,
    LegacyKeyAdapter, PackedKeyAdapter, TrieTableAdapter,
};
use std::{mem::MaybeUninit, time::Instant};

const OWNER: B256 = B256::ZERO;
const NODES: u16 = 4096;

fn main() {
    if std::env::args().any(|arg| arg == "--stream") {
        return stream::run()
    }

    println!("adapter,case,updates,identical,dirty_pages,cow_pages,write_bytes,txid_delta,write_ns,commit_ns");
    run::<PackedKeyAdapter>("packed");
    run::<LegacyKeyAdapter>("legacy");
}

fn run<A: TrieTableAdapter>(adapter: &str) {
    let nodes = |node: fn(u16) -> Option<BranchNodeCompact>| StorageTrieUpdatesSorted {
        storage_nodes: (0..NODES).map(|i| (Nibbles::unpack(i.to_be_bytes()), node(i))).collect(),
    };
    let initial = nodes(|_| branch(1, 1));
    for (case, updates) in [
        ("insert", initial.clone()),
        ("identical", initial.clone()),
        ("mixed_clustered", nodes(|i| branch(1, if i < NODES / 8 { 2 } else { 1 }))),
        ("mixed_scattered", nodes(|i| branch(1, if i % 8 == 0 { 2 } else { 1 }))),
        ("hash", nodes(|_| branch(1, 2))),
        ("mask", nodes(|_| branch(2, 1))),
        ("delete", nodes(|_| None)),
        ("incremental", Default::default()),
    ] {
        let path = tempdir_path();
        let args = DatabaseArguments::test();
        let db = init_db(&path, args.clone()).unwrap();
        let (before, updates, root) = match case {
            "incremental" => incremental::<A>(&db),
            "insert" => (Default::default(), updates, None),
            _ => {
                db.update(|tx| write::<A>(tx, &initial)).unwrap();
                (initial.clone(), updates, None)
            }
        };
        let identical = updates
            .storage_nodes
            .iter()
            .filter(|(key, value)| {
                before
                    .storage_nodes
                    .binary_search_by_key(key, |(k, _)| *k)
                    .is_ok_and(|i| before.storage_nodes[i].1 == *value)
            })
            .count();

        let tx = db.tx_mut().unwrap();
        let env = tx.inner().env().clone();
        let start_info = env.info().unwrap();
        let page_size = u64::from(env.stat().unwrap().page_size());
        let bytes = write_bytes();
        let start = Instant::now();
        write::<A>(&tx, &updates);
        let elapsed = start.elapsed();

        let dirty = dirty_pages(tx.inner(), page_size);
        let start = Instant::now();
        tx.commit().unwrap();
        let commit = start.elapsed();
        let end_info = env.info().unwrap();
        let cow = end_info.page_ops().cow - start_info.page_ops().cow;
        let written = write_bytes().zip(bytes).map(|(end, start)| end - start);
        let txids = end_info.last_txnid() - start_info.last_txnid();
        drop(env);
        drop(db);

        let db = TempDatabase::new(open_db_read_only(&path, args).unwrap(), path);
        let tx = db.tx().unwrap();
        let mut expected = before;
        expected.extend_ref(&updates);
        let cursor = tx.cursor_dup_read::<A::StorageTrieTable>().unwrap();
        let mut trie = DatabaseStorageTrieCursor::<_, A>::new(cursor, OWNER);
        let mut count = 0;
        for (path, node) in expected.storage_nodes {
            count += usize::from(node.is_some());
            assert_eq!(trie.seek_exact(path).unwrap().map(|(_, n)| n), node);
        }
        assert_eq!(tx.entries::<A::StorageTrieTable>().unwrap(), count);
        if let Some(root) = root {
            let mut calculator = MultiProofCalculator::new(
                DatabaseTrieCursorFactory::<_, A>::new(&tx),
                DatabaseHashedCursorFactory::new(&tx),
                Default::default(),
                Default::default(),
            );
            // Verify a changed slot, an untouched slot and a missing slot after reopening.
            let slots = [B256::ZERO, B256::from(U256::from(1024)), B256::repeat_byte(255)];
            let proof = calculator.storage_multiproof(OWNER, slots.map(keccak256)).unwrap();
            assert_eq!(proof.root, root);
            for (slot, value) in slots.into_iter().zip([U256::from(2), U256::ONE, U256::ZERO]) {
                let slot_proof = proof.storage_proof(slot).unwrap();
                assert_eq!(slot_proof.value, value);
                slot_proof.verify(root).unwrap();
            }
        }
        println!(
            "{adapter},{case},{},{identical},{dirty},{cow},{},{txids},{},{}",
            updates.len(),
            written.map(|n| n.to_string()).unwrap_or_default(),
            elapsed.as_nanos(),
            commit.as_nanos()
        );
    }
}

fn dirty_pages(tx: &Transaction<RW>, page_size: u64) -> u64 {
    tx.txn_execute(|ptr| {
        let mut info = MaybeUninit::uninit();
        // SAFETY: MDBX holds the transaction lock and initializes the output on success.
        unsafe {
            assert_eq!(ffi::mdbx_txn_info(ptr, info.as_mut_ptr(), false), 0);
            info.assume_init().txn_space_dirty / page_size
        }
    })
    .unwrap()
}

// MDBX uses memory-mapped writes. Its explicit write-operation count can remain zero.
fn write_bytes() -> Option<u64> {
    std::fs::read_to_string("/proc/self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("write_bytes: ")?.parse().ok())
}

fn branch(mask: u16, hash: u8) -> Option<BranchNodeCompact> {
    Some(BranchNodeCompact::new(3, mask, 1, vec![B256::with_last_byte(hash)], None))
}

fn write<A: TrieTableAdapter>(tx: &impl DbTxMut, updates: &StorageTrieUpdatesSorted) {
    let cursor = tx.cursor_dup_write::<A::StorageTrieTable>().unwrap();
    let mut trie = DatabaseStorageTrieCursor::<_, A>::new(cursor, OWNER);
    assert_eq!(trie.write_storage_trie_updates_sorted(updates).unwrap(), updates.len());
}

// Use the actual incremental root calculation to determine which compact nodes change.
// All hashed slot writes finish before timing the isolated trie transaction.
fn incremental<A: TrieTableAdapter>(
    db: &DatabaseEnv,
) -> (StorageTrieUpdatesSorted, StorageTrieUpdatesSorted, Option<B256>) {
    let tx = db.tx_mut().unwrap();
    let mut slots = (0..16_384u32)
        .map(|i| (keccak256(B256::from(U256::from(i))), U256::ONE))
        .collect::<Vec<_>>();
    for &(key, value) in &slots {
        tx.put::<HashedStorages>(OWNER, StorageEntry { key, value }).unwrap();
    }
    let initial =
        common::storage_root::<_, A>(&tx, OWNER).root_with_updates().unwrap().2.into_sorted();
    write::<A>(&tx, &initial);
    tx.commit().unwrap();

    let tx = db.tx_mut().unwrap();
    let mut changed = PrefixSetMut::default();
    for (key, value) in slots.iter_mut().take(1024) {
        assert!(tx
            .delete::<HashedStorages>(OWNER, Some(StorageEntry { key: *key, value: *value }))
            .unwrap());
        *value = U256::from(2);
        tx.put::<HashedStorages>(OWNER, StorageEntry { key: *key, value: *value }).unwrap();
        changed.insert(Nibbles::unpack(*key));
    }
    let (root, _, updates) = common::storage_root::<_, A>(&tx, OWNER)
        .with_prefix_set(changed.freeze())
        .root_with_updates()
        .unwrap();
    assert_eq!(root, storage_root_prehashed(slots));
    tx.commit().unwrap();
    (initial, updates.into_sorted(), Some(root))
}
