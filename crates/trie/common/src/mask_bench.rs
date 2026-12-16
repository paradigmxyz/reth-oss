//! Timed merges of deterministic batches with the default 30-block mask.

use super::*;
use crate::updates::{StorageTrieUpdatesSorted, TrieUpdatesSorted};
use alloy_primitives::{keccak256, map::B256Map, B256, U256};
use std::{hint::black_box, time::Instant};

fn block(
    height: usize,
    owners: usize,
    shared: usize,
    accounts: bool,
) -> (HashedPostStateSorted, TrieUpdatesSorted) {
    let mut state = B256Map::default();
    let mut tries = B256Map::default();
    let mut balances = Vec::new();
    let mut branches = Vec::new();
    for i in 0..owners {
        let id = if i < shared { i } else { (height + 1) * 2048 + i };
        let addr = keccak256(id.to_be_bytes());
        let mut slots = Vec::new();
        let mut nodes = Vec::new();
        if (id + height) % 101 != 0 {
            // Mix identical values, overwritten slots, deletes and disjoint paths.
            for (key, value) in [(0, 7), (1, height + 1), (2, height % 3), (3 + height, 2)] {
                slots.push((B256::with_last_byte(key as u8), U256::from(value)));
                let path = Nibbles::unpack([key as u8]);
                nodes.push((path, (value % 3 != 0).then(BranchNodeCompact::default)));
            }
        }
        state.insert(addr, HashedStorageSorted { storage_slots: slots });
        tries.insert(addr, StorageTrieUpdatesSorted { storage_nodes: nodes });
        if accounts {
            balances.push((addr, None));
            branches.push((Nibbles::unpack(&addr[..6]), Some(BranchNodeCompact::default())));
        }
    }
    balances.sort_unstable_by_key(|item| item.0);
    branches.sort_unstable_by_key(|item| item.0);
    (HashedPostStateSorted::new(balances, state), TrieUpdatesSorted::new(branches, tries))
}

#[test]
#[ignore = "local benchmark"]
fn bench_mask() {
    for (name, batch, width, masks, mask_width, shared, accounts, rounds) in [
        ("single", 1, 1, 30, 1000, 1, false, 5),
        ("small", 1, 16, 30, 256, 8, true, 12),
        ("hot", 16, 16, 30, 256, 16, true, 12),
        ("equal", 1, 128, 30, 128, 128, true, 12),
        ("mixed", 16, 128, 30, 128, 32, true, 8),
        ("dense", 16, 128, 30, 128, 128, true, 8),
        ("disjoint", 16, 128, 30, 128, 0, true, 8),
        ("drain", 16, 128, 0, 0, 32, true, 12),
    ] {
        let blocks = (0..batch + masks)
            .map(|h| block(h, if h < batch { width } else { mask_width }, shared, accounts))
            .collect::<Vec<_>>();
        let states = blocks.iter().map(|b| &b.0).collect::<Vec<_>>();
        let tries = blocks.iter().map(|b| &b.1).collect::<Vec<_>>();
        let (left, right) = states.split_at(batch);
        let (nodes, mask) = tries.split_at(batch);
        let merge = || {
            let hashed =
                HashedPostStateSorted::disjointed_merge_batch(black_box(left), black_box(right));
            let trie = TrieUpdatesSorted::disjointed_merge_batch(black_box(nodes), black_box(mask));
            black_box((hashed, trie))
        };
        let (hashed, trie) = merge();
        // Independently resolve each batch key with the newest value and an exact mask match.
        for owner in left.iter().flat_map(|state| state.account_storages().keys()) {
            let slots = left
                .iter()
                .filter_map(|s| s.account_storages().get(owner))
                .flat_map(|s| s.storage_slots.iter().copied())
                .collect::<std::collections::BTreeMap<_, _>>();
            let expected = slots
                .into_iter()
                .filter(|(key, value)| {
                    let mut hits = right
                        .iter()
                        .filter_map(|s| s.account_storages().get(owner))
                        .flat_map(|s| &s.storage_slots)
                        .filter(|(k, _)| k == key)
                        .peekable();
                    hits.peek().is_none() || hits.any(|(_, v)| v == value)
                })
                .collect::<Vec<_>>();
            let got = hashed.account_storages().get(owner);
            assert_eq!(got.is_some(), masks == 0 || !expected.is_empty());
            assert_eq!(got.map(|s| &s.storage_slots[..]).unwrap_or_default(), expected);
            let paths = nodes
                .iter()
                .filter_map(|s| s.storage_tries_ref().get(owner))
                .flat_map(|s| s.storage_nodes.iter().cloned())
                .collect::<std::collections::BTreeMap<_, _>>();
            let expected = paths
                .into_iter()
                .filter(|(key, value)| {
                    let mut hits = mask
                        .iter()
                        .filter_map(|s| s.storage_tries_ref().get(owner))
                        .flat_map(|s| &s.storage_nodes)
                        .filter(|(k, _)| k == key)
                        .peekable();
                    hits.peek().is_none() || hits.any(|(_, v)| v == value)
                })
                .collect::<Vec<_>>();
            let got = trie.storage_tries_ref().get(owner);
            assert_eq!(got.is_some(), masks == 0 || !expected.is_empty());
            assert_eq!(got.map(|s| &s.storage_nodes[..]).unwrap_or_default(), expected);
        }
        for _ in 0..3 {
            drop(merge());
        }
        let start = Instant::now();
        for _ in 0..rounds {
            drop(merge());
        }
        println!("SAMPLE,mask,{name},{}", start.elapsed().as_nanos() / rounds);
    }
}
