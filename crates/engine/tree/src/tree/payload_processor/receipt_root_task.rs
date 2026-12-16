//! Receipt root computation in a background task.
//!
//! This module provides a streaming receipt root builder that computes the receipt trie root
//! in a background thread. Receipts are sent via a channel with their index, and for each
//! receipt received, the builder incrementally flushes leaves to the underlying
//! [`OrderedTrieRootEncodedBuilder`] when possible. When the channel closes, the task returns the
//! computed root.

use alloy_consensus::TxReceipt;
use alloy_primitives::{map::HashMap, Bloom, Log, B256};
use reth_concurrency::sync::channel::Receiver;
use reth_primitives_traits::Receipt;
use reth_trie_common::ordered_root::OrderedTrieRootEncodedBuilder;
use tokio::sync::oneshot;
use tracing::debug_span;

const RECEIPT_ENCODE_BUF_INITIAL_CAPACITY: usize = 512;

/// Receipt with index, ready to be sent to the background task for encoding and trie building.
#[derive(Debug, Clone)]
pub struct IndexedReceipt<R> {
    /// The transaction index within the block.
    pub index: usize,
    /// The receipt.
    pub receipt: R,
}

impl<R> IndexedReceipt<R> {
    /// Creates a new indexed receipt.
    #[inline]
    pub const fn new(index: usize, receipt: R) -> Self {
        Self { index, receipt }
    }
}

/// Handle for running the receipt root computation in a background task.
///
/// This struct holds the channels needed to receive receipts and send the result.
/// Use [`Self::run`] to execute the computation (typically in a spawned blocking task).
#[derive(Debug)]
pub struct ReceiptRootTaskHandle<R> {
    /// Receiver for indexed receipts.
    receipt_rx: Receiver<IndexedReceipt<R>>,
    /// Sender for the computed result.
    result_tx: oneshot::Sender<(B256, Bloom)>,
}

impl<R: Receipt> ReceiptRootTaskHandle<R> {
    /// Creates a new handle from the receipt receiver and result sender channels.
    pub const fn new(
        receipt_rx: Receiver<IndexedReceipt<R>>,
        result_tx: oneshot::Sender<(B256, Bloom)>,
    ) -> Self {
        Self { receipt_rx, result_tx }
    }

    /// Runs the receipt root computation, consuming the handle.
    ///
    /// This method receives indexed receipts from the channel, encodes them,
    /// and builds the trie incrementally. When all receipts have been received
    /// (channel closed), it sends the result through the oneshot channel.
    ///
    /// Run this on a background worker, for example with
    /// `runtime.spawn_blocking_named("receipt-root", move || handle.run(receipts_len))`.
    ///
    /// # Arguments
    ///
    /// * `receipts_len` - The total number of receipts expected. This is needed to correctly order
    ///   the trie keys according to RLP encoding rules.
    pub fn run(self, receipts_len: impl Into<Option<usize>>) {
        let receipts_len = receipts_len.into();

        let _span = debug_span!(
            target: "engine::tree::payload_processor",
            "receipt_root",
            receipts_len,
        )
        .entered();

        let mut builder = OrderedTrieRootEncodedBuilder::new();
        let mut aggregated_bloom = Bloom::ZERO;
        let mut encode_buf = Vec::with_capacity(RECEIPT_ENCODE_BUF_INITIAL_CAPACITY);
        let mut next = 0usize;
        let mut pending = HashMap::new();

        let mut push = |receipt: R| {
            let bloom = receipt_bloom(&receipt);

            encode_buf.clear();
            receipt.eip2718_encode_with_bloom(&bloom, &mut encode_buf);

            aggregated_bloom |= bloom;
            builder.push_next(&encode_buf);
        };

        for indexed_receipt in self.receipt_rx {
            if indexed_receipt.index == next {
                push(indexed_receipt.receipt);
                next += 1;

                while let Some(receipt) = pending.remove(&next) {
                    push(receipt);
                    next += 1;
                }
            } else {
                pending.insert(indexed_receipt.index, indexed_receipt.receipt);
            }
        }

        if receipts_len.is_some_and(|len| len != next) {
            tracing::error!(
                target: "engine::tree::payload_processor",
                expected = receipts_len,
                received = next,
                "Receipt root task received incomplete receipts, execution likely aborted"
            );
            return;
        }

        if !pending.is_empty() {
            tracing::error!(
                target: "engine::tree::payload_processor",
                received = next,
                pending = pending.len(),
                "Receipt root task received gapped receipts"
            );
            return;
        }

        let _ = self.result_tx.send((builder.finalize(), aggregated_bloom));
    }
}

/// Skips adjacent duplicate log fields while computing a receipt bloom.
fn receipt_bloom(receipt: &impl TxReceipt<Log = Log>) -> Bloom {
    if let Some(bloom) = receipt.bloom_cheap() {
        return bloom;
    }

    let Some((first, remaining)) = receipt.logs().split_first() else { return Bloom::ZERO };
    let mut bloom = Bloom::ZERO;
    bloom.accrue_log(first);
    let mut previous = first;
    for log in remaining {
        // Identical bytes only set bits already present in this receipt's bloom.
        if previous.address != log.address {
            bloom.m3_2048(log.address.as_slice());
        }
        for (index, topic) in log.topics().iter().enumerate() {
            if previous.topics().get(index) != Some(topic) {
                bloom.m3_2048(topic.as_slice());
            }
        }
        previous = log;
    }
    bloom
}

#[cfg(test)]
mod tests {

    use super::*;
    use alloy_consensus::{
        proofs::calculate_receipt_root, Eip2718EncodableReceipt, ReceiptWithBloom,
    };
    use alloy_eips::Encodable2718;
    use alloy_primitives::{b256, Address, Bytes, Log};
    use proptest::prelude::*;
    use reth_concurrency::sync::{channel::bounded, thread};
    use reth_ethereum_primitives::{Receipt, TxType};

    #[reth_concurrency::test]
    fn test_receipt_root_task_empty() {
        let (_tx, rx) = bounded::<IndexedReceipt<Receipt>>(1);
        let (result_tx, mut result_rx) = oneshot::channel();
        drop(_tx);

        let handle = ReceiptRootTaskHandle::new(rx, result_tx);
        thread::spawn(move || handle.run(0)).join().unwrap();

        let (root, bloom) = result_rx.try_recv().unwrap();

        // Empty trie root
        assert_eq!(root, reth_trie_common::EMPTY_ROOT_HASH);
        assert_eq!(bloom, Bloom::ZERO);
    }

    #[reth_concurrency::test]
    fn test_receipt_root_task_single_receipt() {
        let receipts: Vec<Receipt> = vec![Receipt::default()];

        let (tx, rx) = bounded(1);
        let (result_tx, mut result_rx) = oneshot::channel();
        let receipts_len = receipts.len();

        let handle = ReceiptRootTaskHandle::new(rx, result_tx);
        let join_handle = thread::spawn(move || handle.run(receipts_len));

        for (i, receipt) in receipts.clone().into_iter().enumerate() {
            tx.send(IndexedReceipt::new(i, receipt)).unwrap();
        }
        drop(tx);

        join_handle.join().unwrap();
        let (root, _bloom) = result_rx.try_recv().unwrap();

        // Verify against the standard calculation
        let receipts_with_bloom: Vec<_> = receipts.iter().map(|r| r.with_bloom_ref()).collect();
        let expected_root = calculate_receipt_root(&receipts_with_bloom);

        assert_eq!(root, expected_root);
    }

    #[reth_concurrency::test]
    fn test_receipt_root_task_multiple_receipts() {
        let receipts: Vec<Receipt> = vec![Receipt::default(); 5];

        let (tx, rx) = bounded(4);
        let (result_tx, mut result_rx) = oneshot::channel();
        let receipts_len = receipts.len();

        let handle = ReceiptRootTaskHandle::new(rx, result_tx);
        let join_handle = thread::spawn(move || handle.run(receipts_len));

        for (i, receipt) in receipts.into_iter().enumerate() {
            tx.send(IndexedReceipt::new(i, receipt)).unwrap();
        }
        drop(tx);

        join_handle.join().unwrap();
        let (root, bloom) = result_rx.try_recv().unwrap();

        // Verify against expected values from existing test
        assert_eq!(
            root,
            b256!("0x61353b4fb714dc1fccacbf7eafc4273e62f3d1eed716fe41b2a0cd2e12c63ebc")
        );
        assert_eq!(bloom, Bloom::ZERO);
    }

    #[reth_concurrency::test]
    fn test_receipt_root_matches_standard_calculation() {
        // Create some receipts with actual data
        let receipts = vec![
            Receipt {
                tx_type: TxType::Legacy,
                cumulative_gas_used: 21000,
                success: true,
                logs: vec![],
            },
            Receipt {
                tx_type: TxType::Eip1559,
                cumulative_gas_used: 42000,
                success: true,
                logs: vec![Log {
                    address: Address::ZERO,
                    data: alloy_primitives::LogData::new_unchecked(vec![B256::ZERO], Bytes::new()),
                }],
            },
            Receipt {
                tx_type: TxType::Eip2930,
                cumulative_gas_used: 63000,
                success: false,
                logs: vec![],
            },
        ];

        // Calculate expected values first (before we move receipts)
        let receipts_with_bloom: Vec<_> = receipts.iter().map(|r| r.with_bloom_ref()).collect();
        let expected_root = calculate_receipt_root(&receipts_with_bloom);
        let expected_bloom =
            receipts_with_bloom.iter().fold(Bloom::ZERO, |bloom, r| bloom | r.bloom_ref());

        // Calculate using the task
        let (tx, rx) = bounded(4);
        let (result_tx, mut result_rx) = oneshot::channel();
        let receipts_len = receipts.len();

        let handle = ReceiptRootTaskHandle::new(rx, result_tx);
        let join_handle = thread::spawn(move || handle.run(receipts_len));

        for (i, receipt) in receipts.into_iter().enumerate() {
            tx.send(IndexedReceipt::new(i, receipt)).unwrap();
        }
        drop(tx);

        join_handle.join().unwrap();
        let (task_root, task_bloom) = result_rx.try_recv().unwrap();

        assert_eq!(task_root, expected_root);
        assert_eq!(task_bloom, expected_bloom);
    }

    #[reth_concurrency::test]
    fn test_receipt_root_task_out_of_order() {
        let receipts: Vec<Receipt> = vec![Receipt::default(); 5];

        // Calculate expected values first (before we move receipts)
        let receipts_with_bloom: Vec<_> = receipts.iter().map(|r| r.with_bloom_ref()).collect();
        let expected_root = calculate_receipt_root(&receipts_with_bloom);

        let (tx, rx) = bounded(4);
        let (result_tx, mut result_rx) = oneshot::channel();
        let receipts_len = receipts.len();

        let handle = ReceiptRootTaskHandle::new(rx, result_tx);
        let join_handle = thread::spawn(move || handle.run(receipts_len));

        // Send in reverse order to test out-of-order handling
        for (i, receipt) in receipts.into_iter().enumerate().rev() {
            tx.send(IndexedReceipt::new(i, receipt)).unwrap();
        }
        drop(tx);

        join_handle.join().unwrap();
        let (root, _bloom) = result_rx.try_recv().unwrap();

        assert_eq!(root, expected_root);
    }

    #[reth_concurrency::test]
    fn test_receipt_bloom_repeated_fields_preserve_encoding() {
        let topics = [B256::with_last_byte(1), B256::with_last_byte(2)];
        let logs = vec![
            Log::new_unchecked(Address::ZERO, topics.to_vec(), Bytes::new()),
            Log::new_unchecked(Address::ZERO, topics.to_vec(), Bytes::new()),
            Log::new_unchecked(Address::with_last_byte(1), vec![], Bytes::new()),
            Log::new_unchecked(Address::ZERO, vec![topics[1]], Bytes::new()),
            Log::new_unchecked(Address::ZERO, topics.to_vec(), Bytes::new()),
        ];
        for tx_type in
            [TxType::Legacy, TxType::Eip2930, TxType::Eip1559, TxType::Eip4844, TxType::Eip7702]
        {
            let receipt = Receipt {
                tx_type,
                cumulative_gas_used: 100_000,
                success: true,
                logs: logs.clone(),
            };
            let expected = receipt.with_bloom_ref();
            let bloom = receipt_bloom(&receipt);
            assert_eq!(bloom, *expected.bloom_ref());
            let mut encoded = Vec::new();
            receipt.eip2718_encode_with_bloom(&bloom, &mut encoded);
            assert_eq!(encoded, expected.encoded_2718());
        }
    }

    #[reth_concurrency::test]
    fn test_receipt_bloom_preserves_cached_bloom() {
        let receipt = ReceiptWithBloom {
            receipt: Receipt::<TxType>::default(),
            logs_bloom: Bloom::with_last_byte(1),
        };
        assert_eq!(receipt_bloom(&receipt), receipt.logs_bloom);
    }

    proptest! {
        #[test]
        fn receipt_bloom_matches_standard(
            addresses in proptest::collection::vec(any::<[u8; 20]>(), 1..8),
            topics in proptest::collection::vec(any::<[u8; 32]>(), 1..8),
            fields in proptest::collection::vec(
                (0usize..8, proptest::collection::vec(0usize..8, 0..5)),
                0..64,
            ),
        ) {
            let receipt = Receipt::<TxType> {
                success: true,
                logs: fields.into_iter().map(|(address, indices)| {
                    Log::new_unchecked(
                        Address::from(addresses[address % addresses.len()]),
                        indices.into_iter().map(|index| B256::from(topics[index % topics.len()])).collect(),
                        Bytes::new(),
                    )
                }).collect(),
                ..Default::default()
            };
            prop_assert_eq!(receipt_bloom(&receipt), receipt.bloom());
        }
    }
}
