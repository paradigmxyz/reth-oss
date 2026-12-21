//! Check EIP-7702 recovery during pool admission and payload validation.
//!
//! Run from the workspace root with two isolated temporary nodes.
//! ```sh
//! cargo run --locked -p reth-node-ethereum --example authorization_recovery -- check clear single pool
//! cargo run --locked -p reth-node-ethereum --example authorization_recovery -- trace install split payload
//! ```
//!
//! Pair pool and payload runs of the same layout. Compare hashes, roots and gas in the JSON.
//! Single uses 250 entries, split uses ten lists of 25 and padded adds nine transfers to
//! single to match split's extra 189,000 intrinsic gas. Per-transaction refund caps can
//! yield different charged gas for padded and split when clearing. Conflict consumes
//! the first authority's nonce in a preceding transaction. In check mode single also
//! replays the same signed list after a different sponsor uses that nonce on another branch.
//!
//! Trace events go to stderr. Sum pool_authority_attempts during admission and
//! conversion_authorities during validation. Count sender_cache_miss and prewarm_index
//! separately. An account_lookup can hit memory. Exclude events before admission and
//! after verify to avoid counting producer work or debug replays.
//! Use measure with a release build for elapsed microseconds. Drain includes polling.

use alloy_consensus::{SignableTransaction, TxEip7702};
use alloy_eips::{
    eip7702::{constants::PER_EMPTY_ACCOUNT_COST, Authorization, SignedAuthorization},
    Encodable2718,
};
use alloy_genesis::GenesisAccount;
use alloy_primitives::{keccak256, Address, Bytes, U256};
use alloy_signer::SignerSync;
use eyre::{bail, ensure, Result};
use reth_e2e_test_utils::{test_genesis, wallet::test_signer};
use reth_ethereum_primitives::TransactionSigned;
use reth_primitives_traits::crypto::secp256k1::sign_message;
use reth_provider::{ChangeSetReader, StateProvider, StateProviderFactory};
use serde_json::json;
use std::env;
use workload::{submit, transfer, Nodes, FEE};

mod workload;

const DELEGATE: Address = Address::repeat_byte(0x99);
const RECIPIENT: Address = Address::repeat_byte(0x66);
const AUTHORITIES: u32 = 250;

#[tokio::main]
async fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let [mode, action, layout, delivery] = args.as_slice() else {
        bail!("expected <check|trace|measure> <install|clear> <single|padded|split|conflict> <pool|payload>")
    };
    ensure!(matches!(action.as_str(), "install" | "clear"), "expected install or clear");
    ensure!(
        matches!(layout.as_str(), "single" | "padded" | "split" | "conflict"),
        "invalid list layout"
    );
    ensure!(matches!(delivery.as_str(), "pool" | "payload"), "expected pool or payload");
    let clear = action == "clear";
    let conflict = layout == "conflict";
    let mut genesis = test_genesis();
    let mut addresses = Vec::new();
    let mut list = Vec::new();
    let mut transactions = Vec::new();
    let mut alternate_parent = None;
    for i in 0..AUTHORITIES {
        // Derive deterministic, fixture-only keys outside the funded sender set.
        let key = keccak256(format!("state-workloads/authority/{i}"));
        let sign = |address| -> Result<_> {
            let auth = Authorization { chain_id: U256::ONE, address, nonce: u64::from(clear) };
            let signature = sign_message(key, auth.signature_hash())?;
            Ok(auth.into_signed(signature))
        };
        let entry = sign(if clear { Address::ZERO } else { DELEGATE })?;
        let address = entry.recover_authority()?;
        addresses.push(address);
        if clear {
            genesis.alloc.insert(
                address,
                GenesisAccount {
                    nonce: Some(1),
                    code: Some(designation(DELEGATE)),
                    ..Default::default()
                },
            );
        }
        if conflict && i == 0 {
            transactions.push(set_code(0, 0, vec![sign(RECIPIENT)?])?);
        } else if mode == "check" && layout == "single" && i == 0 {
            // Leave the original sponsor nonce untouched on the sibling branch.
            alternate_parent = Some(set_code(1, 0, vec![sign(RECIPIENT)?])?);
        }
        list.push(entry);
    }
    let width = if layout == "split" { 25 } else { list.len() };
    for chunk in list.chunks(width) {
        transactions.push(set_code(0, u64::try_from(transactions.len())?, chunk.to_vec())?);
    }
    if layout == "padded" {
        for nonce in 1..10 {
            transactions.push(transfer(nonce, RECIPIENT, Bytes::new(), 21_000)?);
        }
    }

    let nodes = Nodes::new(genesis, mode).await?;
    let (nodes, mut report) =
        nodes.validate(mode, &args[1..], &transactions, delivery == "pool", 0).await?;
    let validator = &nodes.validator;
    let provider = &validator.inner.provider;
    verify(&*provider.latest()?, &addresses, clear, false, conflict)?;
    verify(&*provider.history_by_block_number(0)?, &addresses, clear, true, false)?;
    let changed = provider
        .account_block_changeset(1)?
        .into_iter()
        .filter(|change| addresses.contains(&change.address))
        .count();
    ensure!(changed == addresses.len(), "unexpected authority history count");
    report["authority_history_entries"] = json!(changed);

    validator.reorg_to(nodes.parent).await?;
    verify(&*provider.latest()?, &addresses, clear, true, false)?;
    if let Some(prefix) = alternate_parent {
        let sibling = nodes.build(nodes.parent, 2, &[prefix]).await?;
        let sibling_hash =
            submit(&nodes.producer.auth_server_handle().http_client(), sibling.clone()).await?;
        nodes.producer.reorg_to(sibling_hash).await?;
        let engine = validator.auth_server_handle().http_client();
        submit(&engine, sibling).await?;
        validator.reorg_to(sibling_hash).await?;
        let child = nodes.build(sibling_hash, 3, &transactions).await?;
        let child_hash = submit(&engine, child).await?;
        validator.reorg_to(child_hash).await?;
        verify(&*provider.latest()?, &addresses, clear, false, true)?;
        report["changed_parent_verified"] = json!(true);
    }
    println!("{report}");
    Ok(())
}

fn verify(
    state: &dyn StateProvider,
    addresses: &[Address],
    clear: bool,
    parent: bool,
    conflict: bool,
) -> Result<()> {
    for (index, &address) in addresses.iter().enumerate() {
        let account = state.basic_account(&address)?.unwrap_or_default();
        let nonce = u64::from(clear) + u64::from(!parent);
        let delegate = if parent {
            clear.then_some(DELEGATE)
        } else if conflict && index == 0 {
            Some(RECIPIENT)
        } else {
            (!clear).then_some(DELEGATE)
        };
        let code = delegate.map(|a| keccak256(designation(a)));
        ensure!(
            account.nonce == nonce && account.bytecode_hash == code,
            "authority {index} has unexpected nonce or delegation: {account:?}"
        );
    }
    Ok(())
}

fn designation(address: Address) -> Bytes {
    [b"\xef\x01\x00".as_slice(), address.as_slice()].concat().into()
}

fn set_code(
    sponsor: u32,
    nonce: u64,
    authorization_list: Vec<SignedAuthorization>,
) -> Result<Bytes> {
    let tx = TxEip7702 {
        chain_id: 1,
        nonce,
        max_fee_per_gas: FEE,
        max_priority_fee_per_gas: 1_000_000_000,
        gas_limit: 21_000 + PER_EMPTY_ACCOUNT_COST * u64::try_from(authorization_list.len())?,
        to: RECIPIENT,
        authorization_list,
        ..Default::default()
    };
    let signature = test_signer(sponsor).sign_hash_sync(&tx.signature_hash())?;
    let signed: TransactionSigned = tx.into_signed(signature).into();
    Ok(signed.encoded_2718().into())
}
