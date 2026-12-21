//! Compare repeated writes to one owner's nonzero storage with the final slot changes.
//!
//! Run from the workspace root with two isolated temporary nodes.
//! ```sh
//! cargo run --locked -p reth-node-ethereum --example repeated_storage_writes -- check 300 within change
//! cargo run --locked -p reth-node-ethereum --example repeated_storage_writes -- trace 3000 across restore
//! ```
//!
//! Each run issues 12 transactions of 1,000 writes. Within assigns each key to one
//! transaction. Across revisits each key in four transactions. Restore returns each
//! slot to its original value on the last write. Change leaves every key changed.
//!
//! In trace mode, sum incoming_slots at the sparse trie and queued_slot_changes after
//! buffering between the validation and verify markers on stderr. Compare root_slots
//! and persistence_input_slots with the JSON storage_history_entries after restart.
//! Persistence input counts keys submitted to storage, including keys restored later
//! in the block. The history count reflects the final changes for this contract.
//! The JSON trace also reports SSTORE count, intrinsic gas and applied refunds.
//! Use measure with a release build for elapsed microseconds. Drain includes polling.

use alloy_genesis::GenesisAccount;
use alloy_primitives::{bytes, Address, B256, U256};
use eyre::{bail, ensure, Result};
use reth_e2e_test_utils::test_genesis;
use reth_provider::{StateProvider, StateProviderFactory, StorageChangeSetReader};
use serde_json::json;
use std::env;
use workload::{transfer, Nodes};

mod workload;

const OWNER: Address = Address::repeat_byte(0x88);
const TXS: u16 = 12;
const WRITES: u16 = 1_000;

#[tokio::main]
async fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let [mode, keys, schedule, outcome] = args.as_slice() else {
        bail!("expected <check|trace|measure> <300|3000> <within|across> <change|restore>")
    };
    let keys = keys.parse::<u16>()?;
    ensure!(matches!(keys, 300 | 3000), "expected 300 or 3000 keys");
    ensure!(matches!(schedule.as_str(), "within" | "across"), "expected within or across");
    ensure!(matches!(outcome.as_str(), "restore" | "change"), "expected restore or change");
    let restore = outcome == "restore";
    let mut genesis = test_genesis();
    genesis.gas_limit = 90_000_000;
    // Each six-byte record is (key, expected old value, new value), all big-endian u16.
    // The loop checks SLOAD before SSTORE and reverts on any intermediate mismatch.
    let code = bytes!("5f5b80358060f01c80548260e01c61ffff16146019575f5ffd5b9060d01c61ffff1690556006018036141560015700");
    genesis.alloc.insert(
        OWNER,
        GenesisAccount {
            nonce: Some(1),
            code: Some(code),
            storage: Some(
                (0..keys).map(|k| (B256::from(U256::from(k)), B256::from(U256::ONE))).collect(),
            ),
            ..Default::default()
        },
    );
    let groups = if schedule == "within" { TXS } else { 3 };
    let width = keys / groups;
    let mut values = vec![1_u16; usize::from(keys)];
    let mut transactions = Vec::new();
    for i in 0..TXS {
        let mut data = Vec::with_capacity(usize::from(WRITES) * 6);
        for j in 0..WRITES {
            let key = (i % groups) * width + j % width;
            let old = &mut values[usize::from(key)];
            let last = i + groups >= TXS && j + width >= WRITES;
            let next = if restore && last { 1 } else { *old + 1 };
            for word in [key, *old, next] {
                data.extend_from_slice(&word.to_be_bytes());
            }
            *old = next;
        }
        transactions.push(transfer(u64::from(i), OWNER, data.into(), 6_000_000)?);
    }
    let nodes = Nodes::new(genesis, mode).await?;
    let (nodes, mut report) =
        nodes.validate(mode, &args[1..], &transactions, false, usize::from(WRITES)).await?;
    let provider = &nodes.validator.inner.provider;
    verify(&*provider.latest()?, &values, false)?;
    verify(&*provider.history_by_block_number(0)?, &values, true)?;
    let history = provider
        .storage_changeset(1)?
        .into_iter()
        .filter(|(owner, _)| owner.address() == OWNER)
        .count();
    let changed = if restore { 0 } else { values.len() };
    ensure!(history == changed, "history differs from expected final slot changes");
    report["storage_history_entries"] = json!(history);
    report["distinct_keys"] = json!(values.len());
    report["final_changes"] = json!(changed);
    nodes.validator.reorg_to(nodes.parent).await?;
    verify(&*provider.latest()?, &values, true)?;
    println!("{report}");
    Ok(())
}

fn verify(state: &dyn StateProvider, values: &[u16], parent: bool) -> Result<()> {
    for (key, &value) in values.iter().enumerate() {
        let slot = B256::from(U256::from(key));
        let actual = state.storage(OWNER, slot)?.unwrap_or_default();
        let expected = if parent { 1 } else { value };
        ensure!(actual == U256::from(expected), "slot {key}: {actual} != {expected}");
    }
    Ok(())
}
