//! Build a deterministic block and validate it on an isolated, restartable Osaka node.

use alloy_consensus::{
    proofs::calculate_receipt_root, SignableTransaction, Transaction, TxEip1559, TxReceipt,
};
use alloy_eips::{Decodable2718, Encodable2718};
use alloy_genesis::Genesis;
use alloy_primitives::{keccak256, Address, Bytes, TxKind, B256};
use alloy_rpc_client::RpcClient;
use alloy_rpc_types_engine::{ExecutionPayloadEnvelopeV5, PayloadStatus, PayloadStatusEnum};
use alloy_rpc_types_trace::geth::DefaultFrame;
use alloy_signer::SignerSync;
use eyre::{bail, ensure, OptionExt, Result};
use reth_chainspec::ChainSpec;
use reth_e2e_test_utils::{
    eth_payload_attributes, test_chain_spec_builder, trie::assert_trie_consistency,
    wallet::test_signer, E2ETestSetupExt, NodeHelperType,
};
use reth_ethereum_primitives::TransactionSigned;
use reth_node_ethereum::EthereumNode;
use reth_provider::{BlockHashReader, ReceiptProvider};
use reth_rpc_api::{TestingBuildBlockRequestV1, TestingBuildBlockResponseV1};
use reth_rpc_server_types::{RethRpcModule, RpcModuleSelection};
use reth_transaction_pool::TransactionPool;
use serde_json::{json, Value};
use std::{sync::Arc, time::Instant};

type Node = NodeHelperType<EthereumNode>;

pub(super) const FEE: u128 = 3_000_000_000;

pub(super) fn transfer(nonce: u64, to: Address, input: Bytes, gas_limit: u64) -> Result<Bytes> {
    let tx = TxEip1559 {
        chain_id: 1,
        nonce,
        max_fee_per_gas: FEE,
        max_priority_fee_per_gas: 1_000_000_000,
        to: TxKind::Call(to),
        input,
        gas_limit,
        ..Default::default()
    };
    let signature = test_signer(0).sign_hash_sync(&tx.signature_hash())?;
    let signed: TransactionSigned = tx.into_signed(signature).into();
    Ok(signed.encoded_2718().into())
}

pub(super) struct Nodes {
    pub(super) producer: Node,
    pub(super) validator: Node,
    pub(super) parent: B256,
    spec: Arc<ChainSpec>,
}

impl Nodes {
    pub(super) async fn new(genesis: Genesis, mode: &str) -> Result<Self> {
        ensure!(matches!(mode, "check" | "trace" | "measure"), "invalid mode");
        if mode == "trace" {
            reth_tracing::tracing_subscriber::fmt()
                .with_env_filter("state_workloads=trace")
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .init();
        }
        let spec = Arc::new(test_chain_spec_builder().genesis(genesis).osaka_activated().build());
        let (mut nodes, _) = EthereumNode::test_setup(2, spec.clone())
            .with_connect_nodes(false)
            .with_restartable_nodes()
            .with_tree_config_modifier(|cfg| {
                cfg.with_persistence_threshold(0)
                    .with_memory_block_buffer_target(0)
                    .with_num_state_masking_blocks(0)
                    .with_always_process_payload_attributes_on_canonical_head(true)
                    .with_unwind_canonical_header(true)
            })
            .with_rpc_modifier(|rpc| {
                rpc.with_http_api(RpcModuleSelection::from([
                    RethRpcModule::Eth,
                    RethRpcModule::Testing,
                    RethRpcModule::Debug,
                ]))
            })
            .build()
            .await?;
        let validator = nodes.pop().ok_or_eyre("missing validator")?;
        let producer = nodes.pop().ok_or_eyre("missing producer")?;
        let parent = validator.block_hash(0);
        Ok(Self { producer, validator, parent, spec })
    }

    pub(super) async fn build(
        &self,
        parent: B256,
        timestamp: u64,
        transactions: &[Bytes],
    ) -> Result<ExecutionPayloadEnvelopeV5> {
        let TestingBuildBlockResponseV1::V5(envelope) = self
            .producer
            .testing_build_block_v1(TestingBuildBlockRequestV1 {
                parent_block_hash: parent,
                payload_attributes: eth_payload_attributes(&self.spec, timestamp),
                transactions: transactions.to_vec(),
                extra_data: None,
            })
            .await?
        else {
            bail!("expected an Osaka envelope")
        };
        ensure!(
            envelope.execution_payload.payload_inner.payload_inner.transactions == transactions,
            "producer changed the transaction sequence"
        );
        Ok(envelope)
    }

    pub(super) async fn validate(
        mut self,
        mode: &str,
        workload: &[String],
        transactions: &[Bytes],
        admit: bool,
        stores_per_tx: usize,
    ) -> Result<(Self, Value)> {
        let envelope = self.build(self.parent, 1, transactions).await?;
        let block = &envelope.execution_payload.payload_inner.payload_inner;
        let (hash, root, receipts_root, gas) =
            (block.block_hash, block.state_root, block.receipts_root, block.gas_used);
        let hashes = transactions.iter().map(keccak256).collect::<Vec<_>>();
        let validator = &self.validator;
        let engine = validator.auth_server_handle().http_client();
        let pool = &validator.inner.pool;
        ensure!(pool.pending_and_queued_txn_count() == (0, 0), "validator pool was not empty");
        tracing::trace!(target: "state_workloads", phase = "admission", %hash, admit);
        let start = Instant::now();
        if admit {
            for (raw, &expected_hash) in transactions.iter().cloned().zip(&hashes) {
                ensure!(
                    validator.rpc.inject_tx(raw).await? == expected_hash,
                    "wrong admission hash"
                );
            }
            ensure!(
                pool.pending_and_queued_txn_count() == (hashes.len(), 0),
                "unexpected pool state"
            );
        }
        tracing::trace!(target: "state_workloads", phase = "validation", %hash);
        let admitted = Instant::now();
        submit(&engine, envelope).await?;
        let validated = Instant::now();
        tracing::trace!(target: "state_workloads", phase = "forkchoice", %hash);
        let fc = validator.update_forkchoice(self.parent, hash).await?;
        ensure!(
            fc.payload_status.status.is_valid() &&
                fc.payload_status.latest_valid_hash == Some(hash),
            "unexpected forkchoice response: {fc:?}"
        );
        let canonical = Instant::now();
        validator.wait_for_persisted_block(1).await?;
        let drained = Instant::now();
        tracing::trace!(target: "state_workloads", phase = "verify", %hash);

        // Trace replay and provider reads must stay outside the timed section.
        let receipts =
            validator.inner.provider.receipts_by_block(1.into())?.ok_or_eyre("no receipts")?;
        ensure!(
            receipts.len() == hashes.len() && receipts.iter().all(TxReceipt::status),
            "missing or failed transactions"
        );
        ensure!(receipts.last().map(TxReceipt::cumulative_gas_used) == Some(gas), "gas mismatch");
        let blooms = receipts.iter().map(TxReceipt::with_bloom_ref).collect::<Vec<_>>();
        ensure!(calculate_receipt_root(&blooms) == receipts_root, "receipt root mismatch");
        let mut report = json!({
            "workload": workload, "block": hash, "state_root": root, "receipts_root": receipts_root,
            "gas": gas, "transactions": hashes.len()
        });
        if mode == "trace" {
            report["trace"] = check_trace(validator, transactions, gas, stores_per_tx).await?;
        }
        if mode == "measure" {
            report["time_us"] = json!({
                "admission": admit.then(|| (admitted - start).as_micros()),
                "payload": (validated - admitted).as_micros(),
                "forkchoice": (canonical - validated).as_micros(),
                "drain": (drained - canonical).as_micros(),
                "total": (drained - start).as_micros()
            });
        }
        self.validator = self.validator.restart().await?;
        let provider = &self.validator.inner.provider;
        ensure!(provider.block_hash(1)? == Some(hash), "persisted hash mismatch");
        assert_trie_consistency(provider)?;
        Ok((self, report))
    }
}

pub(super) async fn submit(
    engine: &RpcClient,
    envelope: ExecutionPayloadEnvelopeV5,
) -> Result<B256> {
    let payload = envelope.execution_payload;
    let hash = payload.payload_inner.payload_inner.block_hash;
    let status = engine
        .request::<_, PayloadStatus>(
            "engine_newPayloadV4",
            (payload, Vec::<B256>::new(), B256::ZERO, envelope.execution_requests),
        )
        .await?;
    ensure!(
        status.status == PayloadStatusEnum::Valid && status.latest_valid_hash == Some(hash),
        "invalid payload response: {status:?}"
    );
    Ok(hash)
}

async fn check_trace(
    node: &Node,
    transactions: &[Bytes],
    gas: u64,
    stores_per_tx: usize,
) -> Result<Value> {
    let client = node.rpc_client().ok_or_eyre("missing debug RPC")?;
    let mut stores = 0;
    let mut charged = 0;
    let mut refunds = Vec::new();
    let mut intrinsic = 0;
    for raw in transactions {
        let tx = TransactionSigned::decode_2718(&mut raw.as_ref())?;
        let hash = keccak256(raw);
        let options = json!({"disableStack": true, "disableStorage": true, "enableMemory": false});
        let trace =
            client.request::<_, DefaultFrame>("debug_traceTransaction", (hash, options)).await?;
        ensure!(!trace.failed, "trace failed for {hash}");
        charged += trace.gas;
        // Osaka can omit gasRefund. These fixtures either stop at a zero-cost STOP or
        // call an empty account with exactly the intrinsic gas limit.
        let remaining = if let Some(stop) = trace.struct_logs.last() {
            ensure!(stop.op == "STOP" && stop.gas_cost == 0, "unexpected terminal opcode");
            stop.gas
        } else {
            0
        };
        let execution_gas = trace.struct_logs.first().map_or(0, |step| step.gas);
        intrinsic += tx.gas_limit().checked_sub(execution_gas).ok_or_eyre("invalid initial gas")?;
        let refund =
            tx.gas_limit().checked_sub(remaining + trace.gas).ok_or_eyre("invalid gas balance")?;
        refunds.push(refund);
        let count = trace.struct_logs.iter().filter(|step| step.op == "SSTORE").count();
        ensure!(count == stores_per_tx, "unexpected SSTORE count {count} for {hash}");
        stores += count;
    }
    ensure!(charged == gas, "trace and receipt gas disagree");
    Ok(json!({"sstores": stores, "applied_refunds": refunds, "intrinsic_gas": intrinsic}))
}
