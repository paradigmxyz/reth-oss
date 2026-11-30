//! Bounded, commitment-authenticated EIP-8512 retrieval for block synchronization.

use crate::{eth_requests::DEPENDENCY_PROOF_REQUEST_INTERVAL, NetworkHandle};
use alloy_primitives::{map::B256Map, Bytes};
use futures::{
    future::{join_all, BoxFuture},
    stream::FuturesUnordered,
    FutureExt, StreamExt,
};
use reth_eth_wire::{
    DependencyProofs, DisconnectReason, EthVersion, GetDependencyProofs, NetworkPrimitives,
};
use reth_network_api::{
    events::{NetworkEvent, PeerEvent, PeerRequest, PeerRequestSender},
    NetworkEventListenerProvider, PeerId, Peers,
};
use reth_network_p2p::error::RequestResult;
use reth_storage_api::{DependencyProofFetcher, DependencyProofRequest};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound::{Excluded, Unbounded},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

const CAPACITY: usize = 16;
const MAX_PEERS: usize = 128;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const PEER_RETRY_DELAY: Duration = Duration::from_secs(3);

/// A bounded source of eth/74 proofs authenticated against the requested header commitment.
#[derive(Debug)]
pub struct PeerDependencyProofFetcher(mpsc::Sender<Request>);

impl PeerDependencyProofFetcher {
    /// Subscribes before peers connect. Run the returned task for the node's lifetime.
    pub fn new<N: NetworkPrimitives>(
        network: NetworkHandle<N>,
    ) -> (Arc<Self>, BoxFuture<'static, ()>) {
        let events = network.event_listener();
        let (sender, requests) = mpsc::channel(CAPACITY);
        (Arc::new(Self(sender)), run(network, events, requests).boxed())
    }
}

impl DependencyProofFetcher for PeerDependencyProofFetcher {
    fn fetch(&self, request: DependencyProofRequest) -> reth_storage_api::DependencyProofFuture {
        let sender = self.0.clone();
        async move {
            let (response, receiver) = oneshot::channel();
            if sender.try_send(Request { request, response }).is_err() {
                return Ok(None)
            }
            Ok(
                match tokio::time::timeout(REQUEST_TIMEOUT + Duration::from_secs(1), receiver).await
                {
                    Ok(Ok(proof)) => proof,
                    Ok(Err(_)) | Err(_) => None,
                },
            )
        }
        .boxed()
    }
}

#[derive(Debug)]
struct Request {
    request: DependencyProofRequest,
    response: oneshot::Sender<Option<Bytes>>,
}

struct Pending {
    request: DependencyProofRequest,
    responses: Vec<oneshot::Sender<Option<Bytes>>>,
    tried: BTreeSet<PeerId>,
    active: BTreeMap<PeerId, Instant>,
    deadline: Instant,
    cancellation: CancellationToken,
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

async fn run<N: NetworkPrimitives>(
    network: NetworkHandle<N>,
    mut events: impl futures::Stream<Item = NetworkEvent<PeerRequest<N>>> + Unpin,
    mut requests: mpsc::Receiver<Request>,
) {
    let mut peers = BTreeMap::<PeerId, PeerRequestSender<PeerRequest<N>>>::new();
    let mut pending = B256Map::<Pending>::default();
    let mut downloads = FuturesUnordered::<
        BoxFuture<
            'static,
            Option<(
                Vec<(DependencyProofRequest, CancellationToken)>,
                PeerId,
                RequestResult<DependencyProofs>,
            )>,
        >,
    >::new();
    let mut next_request = BTreeMap::<PeerId, Instant>::new();
    // Preserve rotation across fetches so silent peers cannot monopolize every deadline.
    let mut last_peer = None;
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            request = requests.recv() => {
                let Some(Request { request, response }) = request else { return };
                if let Some(existing) = pending.get_mut(&request.block_hash) {
                    if existing.request.commitment == request.commitment && existing.responses.len() < CAPACITY {
                        existing.responses.push(response);
                    }
                } else if pending.len() < CAPACITY {
                    pending.insert(request.block_hash, Pending {
                        request, responses: vec![response], tried: BTreeSet::new(), active: BTreeMap::new(),
                        deadline: Instant::now() + REQUEST_TIMEOUT, cancellation: CancellationToken::new(),
                    });
                }
            },
            event = events.next() => match event {
                None => return,
                Some(NetworkEvent::ActivePeerSession { info, messages }) => {
                    peers.retain(|_, sender| !sender.to_session_tx.is_closed());
                    if info.version >= EthVersion::Eth74 && peers.len() < MAX_PEERS {
                        peers.insert(info.peer_id, messages);
                    }
                },
                Some(NetworkEvent::Peer(PeerEvent::SessionClosed { peer_id, .. })) => { peers.remove(&peer_id); },
                Some(NetworkEvent::Peer(_)) => {},
            },
            Some(download) = downloads.next(), if !downloads.is_empty() => {
                let Some((batch, peer, result)) = download else { continue };
                let proofs = match result {
                    Ok(proofs) => {
                        let commitments = batch.iter().map(|(request, _)| request.commitment).collect::<Vec<_>>();
                        if let Err(error) = proofs.validate_response(&commitments) {
                            warn!(target: "net::eth", %peer, %error, "Invalid dependency proof response");
                            network.disconnect_peer_with_reason(peer, DisconnectReason::SubprotocolSpecific);
                            peers.remove(&peer);
                            None
                        } else { Some(proofs) }
                    },
                    Err(error) => {
                        debug!(target: "net::eth", %peer, %error, "Dependency proof request failed");
                        None
                    },
                };
                let mut proofs = proofs.map(|proofs| proofs.0.into_iter());
                for (request, cancellation) in batch {
                    let proof = proofs.as_mut().and_then(Iterator::next);
                    // A canceled entry may have been requested again while its batch was pending.
                    if let Some(download) = pending.get_mut(&request.block_hash) &&
                        !cancellation.is_cancelled() && download.deadline > Instant::now() &&
                        download.request.commitment == request.commitment &&
                        download.active.remove(&peer).is_some()
                    {
                        if let Some(proof) = proof {
                            if (!proof.is_empty() || request.commitment == alloy_consensus::constants::KECCAK_EMPTY) &&
                                let Some(mut download) = pending.remove(&request.block_hash)
                            {
                                for response in download.responses.drain(..) {
                                    if response.send(Some(proof.clone())).is_err() {
                                        debug!(target: "net::eth", "Proof requester left");
                                    }
                                }
                            }
                        } else if proofs.is_some() {
                            // Truncated suffixes were not served: retry this peer after its quota resets.
                            download.tried.remove(&peer);
                        }
                    }
                }
            },
            _ = interval.tick() => {
                peers.retain(|_, sender| !sender.to_session_tx.is_closed());
                next_request.retain(|peer, _| peers.contains_key(peer));
                pending.retain(|_, download| {
                    download.responses.retain(|response| !response.is_closed());
                    !download.responses.is_empty() && download.deadline > Instant::now()
                });
            },
        }
        // Unavailable proofs and request failures are transient. After trying every connected
        // peer, permit another round, still respecting each peer's request cooldown.
        for download in pending.values_mut() {
            if peers.keys().all(|peer| download.tried.contains(peer)) {
                download.tried.clear();
            }
        }
        // Coalesce concurrent block requests to share peer quotas and avoid per-proof round trips.
        let start = last_peer.map_or(Unbounded, Excluded);
        for (peer, sender) in peers.range((start, Unbounded)).chain(peers.iter()) {
            if downloads.len() >= CAPACITY ||
                next_request.get(peer).is_some_and(|until| *until > Instant::now())
            {
                continue
            }
            let batch = pending
                .values()
                .filter(|download| {
                    download.deadline > Instant::now() &&
                        !download.active.contains_key(peer) &&
                        download
                            .active
                            .values()
                            .all(|started| *started + PEER_RETRY_DELAY <= Instant::now()) &&
                        download.tried.len() < MAX_PEERS &&
                        !download.tried.contains(peer)
                })
                .map(|download| (download.request, download.cancellation.clone()))
                .collect::<Vec<_>>();
            if batch.is_empty() {
                continue
            }
            let (response, receiver) = oneshot::channel();
            let request = PeerRequest::GetDependencyProofs {
                request: GetDependencyProofs(
                    batch.iter().map(|(request, _)| request.block_hash).collect(),
                ),
                response,
            };
            // Full session queues are transient and do not consume the peer's retry attempt.
            if sender.try_send(request).is_ok() {
                for (request, _) in &batch {
                    if let Some(download) = pending.get_mut(&request.block_hash) {
                        download.tried.insert(*peer);
                        download.active.insert(*peer, Instant::now());
                    }
                }
                next_request.insert(*peer, Instant::now() + DEPENDENCY_PROOF_REQUEST_INTERVAL);
                last_peer = Some(*peer);
                let peer = *peer;
                downloads.push(
                    async move {
                        // Retry another peer after the delay, but keep this response eligible.
                        // A batch is canceled when all its callers finish, leave, or time out.
                        let result = tokio::select! {
                            biased;
                            _ = join_all(batch.iter().map(|(_, token)| token.cancelled())) => return None,
                            result = receiver => match result {
                                Ok(result) => result,
                                Err(_) => Err(reth_network_p2p::error::RequestError::ChannelClosed),
                            },
                        };
                        Some((batch, peer, result))
                    }
                    .boxed(),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::PeerConfig;
    use alloy_primitives::{keccak256, B256};
    use reth_eth_wire::{Capabilities, DependencyProofs};
    use reth_network_api::events::SessionInfo;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    fn session(peer: PeerId, version: EthVersion) -> (NetworkEvent, mpsc::Receiver<PeerRequest>) {
        let (sender, receiver) = mpsc::channel(2);
        (
            NetworkEvent::ActivePeerSession {
                info: SessionInfo {
                    peer_id: peer,
                    remote_addr: "127.0.0.1:1".parse().unwrap(),
                    client_version: "test".into(),
                    capabilities: Arc::new(Capabilities::new(vec![
                        reth_eth_wire::Capability::eth(version),
                    ])),
                    status: Arc::new(Default::default()),
                    version,
                    peer_kind: Default::default(),
                },
                messages: PeerRequestSender::new(peer, sender),
            },
            receiver,
        )
    }

    async fn request(
        receiver: &mut mpsc::Receiver<PeerRequest>,
    ) -> (
        GetDependencyProofs,
        oneshot::Sender<reth_network_p2p::error::RequestResult<DependencyProofs>>,
    ) {
        let message =
            tokio::time::timeout(Duration::from_secs(5), receiver.recv()).await.unwrap().unwrap();
        let PeerRequest::GetDependencyProofs { request, response } = message else {
            panic!("expected dependency proof request")
        };
        (request, response)
    }

    async fn wait_for_peer_close(messages: &mpsc::Receiver<PeerRequest>) {
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut interval = tokio::time::interval(Duration::from_millis(1));
            while !messages.is_closed() {
                interval.tick().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn unavailable_invalid_and_truncated_responses_retry() {
        for mode in 0..4 {
            let peer = PeerConfig::default().launch().await.unwrap();
            let network = peer.handle();
            let (events, incoming) = mpsc::unbounded_channel();
            let (sender, requests) = mpsc::channel(CAPACITY);
            let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
            let (first, mut first_messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
            let (second, mut second_messages) = session(PeerId::repeat_byte(2), EthVersion::Eth74);
            events.send(first).unwrap();
            events.send(second).unwrap();
            let driver =
                tokio::spawn(run(network, UnboundedReceiverStream::new(incoming), requests));
            let proof = Bytes::from_static(b"authenticated proof");
            let expected = DependencyProofRequest {
                block_hash: B256::repeat_byte(3),
                commitment: keccak256(&proof),
            };
            let requester = Arc::clone(&fetcher);
            let fetched = tokio::spawn(async move { requester.fetch(expected).await });
            let (hashes, response) = request(&mut first_messages).await;
            assert_eq!(hashes.0, vec![expected.block_hash]);
            let bad = match mode {
                0 => DependencyProofs(vec![Bytes::new()]),
                1 => DependencyProofs(vec![Bytes::from_static(b"wrong")]),
                2 => DependencyProofs(vec![]),
                _ => DependencyProofs(vec![proof.clone(), Bytes::new()]),
            };
            response.send(Ok(bad)).unwrap();
            let (_, response) = request(&mut second_messages).await;
            response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
            assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
            assert_eq!(first_messages.is_closed(), matches!(mode, 1 | 3));
            driver.abort();
            assert!(driver.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn truncated_suffix_is_retried_without_losing_batch_positions() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let mut responses = Vec::new();
        for index in 0..3 {
            let (response, receiver) = oneshot::channel();
            sender
                .send(Request {
                    request: DependencyProofRequest {
                        block_hash: B256::repeat_byte(index),
                        commitment: keccak256([index]),
                    },
                    response,
                })
                .await
                .unwrap();
            responses.push(receiver);
        }
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        // Wait until the driver has received the complete batch before announcing a peer.
        tokio::time::timeout(Duration::from_secs(5), async {
            while sender.capacity() != CAPACITY {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let (hashes, response) = request(&mut messages).await;
        assert_eq!(hashes.0.len(), 3);
        response
            .send(Ok(DependencyProofs(vec![Bytes::copy_from_slice(&hashes.0[0][..1])])))
            .unwrap();
        let (retry, response) = request(&mut messages).await;
        assert_eq!(retry.0, hashes.0[1..]);
        response
            .send(Ok(DependencyProofs(
                retry.0.iter().map(|hash| Bytes::copy_from_slice(&hash[..1])).collect(),
            )))
            .unwrap();
        for (index, receiver) in responses.into_iter().enumerate() {
            assert_eq!(
                receiver.await.unwrap(),
                Some(Bytes::from(vec![u8::try_from(index).unwrap()]))
            );
        }
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn older_sessions_are_skipped_and_empty_proof_is_available() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (old, mut old_messages) = session(PeerId::repeat_byte(1), EthVersion::Eth73);
        let (new, mut new_messages) = session(PeerId::repeat_byte(2), EthVersion::Eth74);
        events.send(old).unwrap();
        events.send(new).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let requester = Arc::clone(&fetcher);
        let fetched = tokio::spawn(async move {
            requester
                .fetch(DependencyProofRequest {
                    block_hash: B256::ZERO,
                    commitment: keccak256(b""),
                })
                .await
        });
        let (_, response) = request(&mut new_messages).await;
        response.send(Ok(DependencyProofs(vec![Bytes::new()]))).unwrap();
        assert_eq!(fetched.await.unwrap().unwrap(), Some(Bytes::new()));
        assert!(matches!(old_messages.try_recv(), Err(mpsc::error::TryRecvError::Disconnected)));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn proof_fetch_rotation_survives_peer_cooldown() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (first, mut first_messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        let (second, mut second_messages) = session(PeerId::repeat_byte(2), EthVersion::Eth74);
        events.send(first).unwrap();
        events.send(second).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        for messages in [&mut first_messages, &mut second_messages] {
            let requester = Arc::clone(&fetcher);
            let proof = Bytes::from_static(b"authenticated proof");
            let expected = DependencyProofRequest {
                block_hash: B256::repeat_byte(3),
                commitment: keccak256(&proof),
            };
            let fetched = tokio::spawn(async move { requester.fetch(expected).await });
            let (hashes, response) = request(messages).await;
            assert_eq!(hashes.0, vec![expected.block_hash]);
            response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
            assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
            // The next fetch must rotate even after the first peer's quota resets.
            tokio::time::sleep(DEPENDENCY_PROOF_REQUEST_INTERVAL).await;
        }
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn one_peer_retries_unavailable_proofs_after_cooldown() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let proof = Bytes::from_static(b"temporarily unavailable proof");
        let expected = DependencyProofRequest {
            block_hash: B256::repeat_byte(3),
            commitment: keccak256(&proof),
        };
        let first_request = Instant::now();
        let requester = Arc::clone(&fetcher);
        let fetched = tokio::spawn(async move { requester.fetch(expected).await });
        let (hashes, response) = request(&mut messages).await;
        assert_eq!(hashes.0, vec![expected.block_hash]);
        response.send(Ok(DependencyProofs(vec![Bytes::new()]))).unwrap();

        let (hashes, response) = request(&mut messages).await;
        assert!(first_request.elapsed() >= DEPENDENCY_PROOF_REQUEST_INTERVAL);
        assert!(first_request.elapsed() < PEER_RETRY_DELAY);
        assert_eq!(hashes.0, vec![expected.block_hash]);
        response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
        assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn consecutive_proof_fetches_share_the_peer_cooldown() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let mut previous_request = None;
        for index in [1, 2] {
            let requester = Arc::clone(&fetcher);
            let proof = Bytes::from(vec![index]);
            let expected = DependencyProofRequest {
                block_hash: B256::repeat_byte(index),
                commitment: keccak256(&proof),
            };
            let started = Instant::now();
            let fetched = tokio::spawn(async move { requester.fetch(expected).await });
            let (hashes, response) = request(&mut messages).await;
            if let Some(previous) = previous_request {
                assert!(Instant::now() - previous >= DEPENDENCY_PROOF_REQUEST_INTERVAL);
            }
            previous_request = Some(started);
            assert_eq!(hashes.0, vec![expected.block_hash]);
            response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
            assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
        }
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn slow_single_peer_reply_remains_available() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let proof = Bytes::from_static(b"slow authenticated proof");
        let commitment = keccak256(&proof);
        let requester = fetcher.clone();
        let fetched = tokio::spawn(async move {
            requester
                .fetch(DependencyProofRequest { block_hash: B256::repeat_byte(3), commitment })
                .await
        });
        let (_, response) = request(&mut messages).await;
        tokio::time::advance(PEER_RETRY_DELAY + Duration::from_millis(250)).await;
        assert!(!response.is_closed());
        assert!(matches!(messages.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
        assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn peer_failover_accepts_either_reply_and_cancels_the_other() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        for earlier_reply_wins in [true, false] {
            let (events, incoming) = mpsc::unbounded_channel();
            let (sender, requests) = mpsc::channel(CAPACITY);
            let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
            let (first, mut first_messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
            let (second, mut second_messages) = session(PeerId::repeat_byte(2), EthVersion::Eth74);
            events.send(first).unwrap();
            events.send(second).unwrap();
            let driver =
                tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
            let proof = Bytes::from_static(b"authenticated proof");
            let commitment = keccak256(&proof);
            let requester = fetcher.clone();
            let fetched = tokio::spawn(async move {
                requester
                    .fetch(DependencyProofRequest { block_hash: B256::repeat_byte(3), commitment })
                    .await
            });
            let (first_request, first_response) = request(&mut first_messages).await;
            tokio::time::advance(PEER_RETRY_DELAY + Duration::from_millis(250)).await;
            let (second_request, second_response) = request(&mut second_messages).await;
            assert_eq!(first_request, second_request);
            assert!(!first_response.is_closed());
            let mut remaining = if earlier_reply_wins {
                first_response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
                second_response
            } else {
                second_response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
                first_response
            };
            assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
            tokio::time::timeout(Duration::from_secs(1), remaining.closed()).await.unwrap();
            driver.abort();
            assert!(driver.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn failed_attempt_does_not_cancel_another_pending_reply() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        for earlier_reply_fails in [true, false] {
            for failure in 0..4 {
                let (events, incoming) = mpsc::unbounded_channel();
                let (sender, requests) = mpsc::channel(CAPACITY);
                let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
                let (first, mut first_messages) =
                    session(PeerId::repeat_byte(1), EthVersion::Eth74);
                let (second, mut second_messages) =
                    session(PeerId::repeat_byte(2), EthVersion::Eth74);
                events.send(first).unwrap();
                events.send(second).unwrap();
                let driver = tokio::spawn(run(
                    peer.handle(),
                    UnboundedReceiverStream::new(incoming),
                    requests,
                ));
                let proof = Bytes::from_static(b"authenticated proof");
                let commitment = keccak256(&proof);
                let requester = fetcher.clone();
                let fetched = tokio::spawn(async move {
                    requester
                        .fetch(DependencyProofRequest {
                            block_hash: B256::repeat_byte(3),
                            commitment,
                        })
                        .await
                });
                let (_, first_response) = request(&mut first_messages).await;
                tokio::time::advance(PEER_RETRY_DELAY + Duration::from_millis(250)).await;
                let (_, second_response) = request(&mut second_messages).await;
                let (failed, valid, messages) = if earlier_reply_fails {
                    (first_response, second_response, &mut first_messages)
                } else {
                    (second_response, first_response, &mut second_messages)
                };
                failed
                    .send(match failure {
                        0 => Ok(DependencyProofs(vec![Bytes::new()])),
                        1 => Ok(DependencyProofs::default()),
                        2 => Err(reth_network_p2p::error::RequestError::Timeout),
                        _ => Ok(DependencyProofs(vec![Bytes::from_static(b"wrong proof")])),
                    })
                    .unwrap();
                let retry = if failure == 3 {
                    wait_for_peer_close(messages).await;
                    None
                } else {
                    Some(request(messages).await.1)
                };
                assert!(!valid.is_closed());
                valid.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
                assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
                if let Some(mut retry) = retry {
                    tokio::time::timeout(Duration::from_secs(1), retry.closed()).await.unwrap();
                }
                driver.abort();
                assert!(driver.await.unwrap_err().is_cancelled());
            }
        }
    }

    #[tokio::test]
    async fn caller_cancellation_frees_bounded_download_slots() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let mut peers = Vec::new();
        for index in 1..=CAPACITY + 1 {
            let (event, messages) =
                session(PeerId::repeat_byte(u8::try_from(index).unwrap()), EthVersion::Eth74);
            events.send(event).unwrap();
            peers.push(messages);
        }
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let proof = Bytes::from_static(b"authenticated proof");
        let mut callers = Vec::new();
        let mut responses = Vec::new();
        for (index, messages) in peers.iter_mut().take(CAPACITY).enumerate() {
            let requester = fetcher.clone();
            let commitment = keccak256(&proof);
            callers.push(tokio::spawn(async move {
                requester
                    .fetch(DependencyProofRequest {
                        block_hash: B256::repeat_byte(u8::try_from(index).unwrap()),
                        commitment,
                    })
                    .await
            }));
            responses.push(request(messages).await.1);
        }
        let expected = DependencyProofRequest {
            block_hash: B256::repeat_byte(99),
            commitment: keccak256(&proof),
        };
        assert_eq!(fetcher.fetch(expected).await.unwrap(), None);
        assert!(responses.iter().all(|response| !response.is_closed()));
        assert!(matches!(
            peers.last_mut().unwrap().try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        for caller in callers {
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
        }
        for mut response in responses {
            tokio::time::timeout(Duration::from_secs(1), response.closed()).await.unwrap();
        }
        let requester = fetcher.clone();
        let fetched = tokio::spawn(async move { requester.fetch(expected).await });
        let (_, response) = request(peers.last_mut().unwrap()).await;
        response.send(Ok(DependencyProofs(vec![proof.clone()]))).unwrap();
        assert_eq!(fetched.await.unwrap().unwrap(), Some(proof));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn overall_deadline_cancels_silent_requests() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let fetcher = Arc::new(PeerDependencyProofFetcher(sender));
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        let requester = fetcher.clone();
        let fetched = tokio::spawn(async move {
            requester
                .fetch(DependencyProofRequest {
                    block_hash: B256::repeat_byte(3),
                    commitment: keccak256(b"missing"),
                })
                .await
        });
        let (_, mut response) = request(&mut messages).await;
        tokio::time::advance(REQUEST_TIMEOUT + Duration::from_millis(250)).await;
        assert_eq!(fetched.await.unwrap().unwrap(), None);
        tokio::time::timeout(Duration::from_secs(1), response.closed()).await.unwrap();
        assert!(matches!(messages.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn invalid_late_batch_discards_its_valid_prefix() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let mut responses = Vec::new();
        for index in 0..2 {
            let (response, receiver) = oneshot::channel();
            sender
                .send(Request {
                    request: DependencyProofRequest {
                        block_hash: B256::repeat_byte(index),
                        commitment: keccak256([index]),
                    },
                    response,
                })
                .await
                .unwrap();
            responses.push(receiver);
        }
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut interval = tokio::time::interval(Duration::from_millis(1));
            while sender.capacity() != CAPACITY {
                interval.tick().await;
            }
        })
        .await
        .unwrap();
        let (first, mut first_messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(first).unwrap();
        let (hashes, response) = request(&mut first_messages).await;
        assert_eq!(hashes.0.len(), 2);
        tokio::time::advance(PEER_RETRY_DELAY + Duration::from_millis(250)).await;
        let (second, mut second_messages) = session(PeerId::repeat_byte(2), EthVersion::Eth74);
        events.send(second).unwrap();
        let (retry, valid) = request(&mut second_messages).await;
        assert_eq!(retry, hashes);
        response
            .send(Ok(DependencyProofs(vec![
                Bytes::copy_from_slice(&hashes.0[0][..1]),
                Bytes::from_static(b"wrong"),
            ])))
            .unwrap();
        wait_for_peer_close(&first_messages).await;
        for response in &mut responses {
            assert!(matches!(response.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        }
        valid
            .send(Ok(DependencyProofs(
                retry.0.iter().map(|hash| Bytes::copy_from_slice(&hash[..1])).collect(),
            )))
            .unwrap();
        for (index, response) in responses.into_iter().enumerate() {
            assert_eq!(
                response.await.unwrap(),
                Some(Bytes::from(vec![u8::try_from(index).unwrap()]))
            );
        }
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn abandoned_batch_entry_cannot_cancel_a_new_fetch() {
        let peer = PeerConfig::default().launch().await.unwrap();
        tokio::time::pause();
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(CAPACITY);
        let mut responses = Vec::new();
        for index in 0..2 {
            let (response, receiver) = oneshot::channel();
            sender
                .send(Request {
                    request: DependencyProofRequest {
                        block_hash: B256::repeat_byte(index),
                        commitment: keccak256([index]),
                    },
                    response,
                })
                .await
                .unwrap();
            responses.push(receiver);
        }
        let driver =
            tokio::spawn(run(peer.handle(), UnboundedReceiverStream::new(incoming), requests));
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut interval = tokio::time::interval(Duration::from_millis(1));
            while sender.capacity() != CAPACITY {
                interval.tick().await;
            }
        })
        .await
        .unwrap();
        let (event, mut messages) = session(PeerId::repeat_byte(1), EthVersion::Eth74);
        events.send(event).unwrap();
        let (hashes, old_response) = request(&mut messages).await;
        assert_eq!(hashes.0.len(), 2);
        drop(responses.remove(0));
        // Let the cleanup tick retire the abandoned caller before reusing its hash.
        tokio::time::sleep(Duration::from_millis(251)).await;
        let (response, receiver) = oneshot::channel();
        sender
            .send(Request {
                request: DependencyProofRequest {
                    block_hash: B256::ZERO,
                    commitment: keccak256([0]),
                },
                response,
            })
            .await
            .unwrap();
        let (retry, new_response) = request(&mut messages).await;
        assert_eq!(retry.0, vec![B256::ZERO]);
        old_response
            .send(Ok(DependencyProofs(
                hashes
                    .0
                    .iter()
                    .map(|hash| {
                        if *hash == B256::ZERO {
                            Bytes::new()
                        } else {
                            Bytes::copy_from_slice(&hash[..1])
                        }
                    })
                    .collect(),
            )))
            .unwrap();
        assert_eq!(responses.remove(0).await.unwrap(), Some(Bytes::from_static(&[1])));
        new_response.send(Ok(DependencyProofs(vec![Bytes::from_static(&[0])]))).unwrap();
        assert_eq!(receiver.await.unwrap(), Some(Bytes::from_static(&[0])));
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
    }
}
