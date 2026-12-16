//! Local release-mode persistence experiments using the engine's normal test harness.

use super::*;
use std::{hint::black_box, time::Instant as Clock};

fn measure(case: &str, gap: usize, mut run: impl FnMut()) {
    for _ in 0..256 {
        run();
    }
    let start = Clock::now();
    for _ in 0..20_000 {
        run();
    }
    println!("SAMPLE,{case},{gap},{}", start.elapsed().as_nanos() / 20_000);
}

#[reth_concurrency::test]
#[ignore = "local benchmark"]
fn bench_persistence() {
    let chain: Vec<_> = TestBlockBuilder::eth().get_executed_blocks(0..51).collect();
    for gap in [0, 1, 5, 12, 20] {
        let mut h = TestHarness::new(MAINNET.clone()).with_blocks(chain[1..=30 + gap].to_vec());
        let tip = chain[30].recovered_block().num_hash();
        h.tree.persistence_state.finish(tip, chain[0].recovered_block().num_hash());
        assert_eq!(h.tree.find_disk_reorg().unwrap(), None);
        measure("lookup", gap, || {
            assert_eq!(black_box(&h.tree).find_disk_reorg().unwrap(), None);
        });
        measure("advance", gap, || {
            black_box(&mut h.tree).advance_persistence().unwrap();
        });
        assert!(!h.tree.persistence_state.in_progress());
        let (_tx, rx) = channel::bounded(1);
        h.tree.persistence_state.start_save(tip, rx);
        measure("gate", gap, || {
            black_box(black_box(&h.tree).should_backpressure());
        });
    }
    let mut h = TestHarness::new(MAINNET.clone()).with_blocks(chain[31..36].to_vec());
    let tip = chain[30].recovered_block().num_hash();
    h.tree.persistence_state.finish(tip, tip);
    measure("pruned", 5, || {
        assert_eq!(black_box(&h.tree).find_disk_reorg().unwrap(), None);
    });
    let sibling = h.block_builder.create_fork(chain[32].recovered_block(), 2);
    let side_tip = sibling.last().unwrap().num_hash();
    h.persist_blocks(sibling);
    h.tree.persistence_state.finish(side_tip, tip);
    measure("fork", 1, || {
        assert_eq!(black_box(&h.tree).find_disk_reorg().unwrap(), Some(32));
    });
    // The engine head may temporarily disagree with the in-memory canonical view.
    h.tree.persistence_state.finish(chain[33].recovered_block().num_hash(), tip);
    h.tree.state.tree_state.set_canonical_head(side_tip);
    assert_eq!(h.tree.find_disk_reorg().unwrap(), Some(32));
}

#[reth_concurrency::test]
#[ignore = "local benchmark"]
fn bench_attribution() {
    for mode in ["queue", "explicit", "mixed", "gate", "idle"] {
        let chain: Vec<_> = TestBlockBuilder::eth().get_executed_blocks(0..4).collect();
        let mut h = TestHarness::new(MAINNET.clone()).with_blocks(chain.clone());
        let tip = chain[1].recovered_block().num_hash();
        h.tree.persistence_state.finish(tip, chain[0].recovered_block().num_hash());
        let (tx, mut rx) = oneshot::channel();
        let wait = matches!(mode, "explicit" | "mixed");
        let payload = EthPayloadTypes::block_to_payload(chain[3].sealed_block().clone(), None);
        let enqueued_at = Clock::now();
        h.to_tree_tx
            .send(FromEngine::Request(
                BeaconEngineMessage::RethNewPayload {
                    cause: tracing::Span::none(),
                    payload,
                    wait_for_persistence: wait,
                    wait_for_caches: false,
                    tx,
                    enqueued_at,
                }
                .into(),
            ))
            .unwrap();
        if matches!(mode, "queue" | "mixed" | "gate") {
            thread::sleep(Duration::from_millis(8));
        }
        if wait || mode == "gate" {
            let (send, recv) = channel::bounded(1);
            h.tree.persistence_state.start_save(tip, recv);
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(5));
                send.send(PersistenceResult {
                    last_block: tip,
                    last_state_trie_block: tip,
                    commit_duration: Some(Duration::ZERO),
                })
                .unwrap();
            });
        }
        if mode == "gate" {
            h.tree.config = h
                .tree
                .config
                .with_persistence_threshold(0)
                .with_memory_block_buffer_target(0)
                .with_persistence_backpressure_threshold(1);
            assert!(h.tree.should_backpressure());
            let LoopEvent::PersistenceComplete { result, start_time } =
                h.tree.wait_for_persistence_event()
            else {
                panic!("expected persistence")
            };
            h.tree.on_persistence_complete(result, start_time).unwrap();
        }
        let msg = h.tree.incoming.try_recv().unwrap();
        let queued = enqueued_at.elapsed();
        let _ = h.tree.on_engine_message(msg).unwrap();
        let (status, timing) = rx.try_recv().unwrap().unwrap();
        assert!(status.is_valid(), "{status:?}");
        println!(
            "TIMING,{mode},{},{},{}",
            queued.as_nanos(),
            timing.persistence_wait.as_nanos(),
            enqueued_at.elapsed().as_nanos()
        );
    }
}
