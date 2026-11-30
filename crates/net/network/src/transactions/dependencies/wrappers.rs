//! Native eth/75 wrapper propagation. Only full wrappers are requested or served; compact
//! omission is optional in EIP-8437 and therefore needs no connection encoding cache here.

use super::{
    additional_wrapper_dependencies, rotate_pending, DependencyAdmission, DependencyAdmissionError,
    Snapshot, AGGREGATION_INTERVAL, VALIDATION_CONCURRENCY,
};
use crate::{message::PeerMessage, NetworkHandle};
use alloy_consensus::{
    transaction::{PooledTransaction, TxHashRef},
    Transaction,
};
use alloy_eips::{
    eip2718::{Decodable2718, Encodable2718},
    eip4844::env_settings::EnvKzgSettings,
    eip7594::{BlobCellMask, CELLS_PER_EXT_BLOB},
    eip8288::{
        prove, DependencyEvidence, DependencyWrapper, ProofError, MAX_AGGREGATE_DEPENDENCIES,
        MAX_DEPENDENCY_PROOF_BYTES,
    },
    Typed2718,
};
use alloy_primitives::{
    keccak256,
    map::{B256Map, B256Set},
    Bytes, B128, B256,
};
use alloy_rlp::{Encodable, Header};
use futures::{future::BoxFuture, stream::FuturesUnordered, FutureExt, StreamExt};
use reth_eth_wire_types::{
    EncodedProofWrapper, EthVersion, GetProofWrapperManifests, GetProofWrappers, NetworkPrimitives,
    NewProofWrapperHashes, ProofWrapperAnnouncement, ProofWrapperFees, ProofWrapperManifest,
    ProofWrapperManifests, ProofWrapperMetadata, ProofWrapperMode, ProofWrapperResponse,
    ProofWrappers, MAX_INLINE_WRAPPER_TRANSACTIONS, MAX_PROOF_WRAPPER_BYTES,
};
use reth_lru::LruMap;
use reth_network_api::{
    events::PeerEvent, NetworkEvent, NetworkEventListenerProvider, NetworkInfo, PeerId,
    PeerRequest, PeerRequestSender, Peers,
};
use reth_network_p2p::error::RequestResult;
use reth_primitives_traits::InMemorySize;
use reth_transaction_pool::{
    blobstore::BlobTxCellSidecar, PoolTransaction, TransactionOrigin, TransactionPool,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::debug;

const MAX_PEERS: usize = 128;
const MAX_CLAIMS_PER_PEER: usize = 64;
const MAX_CLAIM_BYTES_PER_PEER: usize = 1 << 20;
const MAX_CLAIM_BYTES: usize = 8 << 20;
const HELD_WRAPPERS: u32 = 16;
const MAX_PENDING_BLOBS: usize = 32;
const MAX_PENDING_BLOBS_PER_PEER: usize = 8;
const MAX_PENDING_BLOB_BYTES: usize = 8 << 20;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
// Local conservative work policy, in addition to the shared blocking-worker semaphore.
const GLOBAL_VERIFY_INTERVAL: Duration = Duration::from_millis(250);
const PEER_VERIFY_INTERVAL: Duration = Duration::from_secs(1);
const GLOBAL_SERVING_BYTES: usize = 32 << 20;
const PEER_SERVING_BYTES: usize = 8 << 20;

/// Bounded events passed from the transaction manager to the eth/75 worker.
#[derive(Debug)]
pub enum ProofWrapperEvent {
    /// A nondependency frame blob body fetched through the ordinary transaction channel.
    Transaction {
        /// Peer supplying the body.
        peer_id: PeerId,
        /// Complete pooled encoding with blob data elided.
        raw: Bytes,
    },
    /// Frame-cell offers received through the ordinary hash announcement message.
    Cells {
        /// Provider or sampler identity.
        peer_id: PeerId,
        /// Frame transaction hashes only.
        hashes: Vec<B256>,
        /// Cells the announcing peer holds for every blob.
        mask: B128,
    },
    /// Received announcements; claims belong solely to this connection.
    Announcements {
        /// Announcing peer.
        peer_id: PeerId,
        /// Supported wrapper offers.
        msg: NewProofWrapperHashes,
    },
    /// Request for wrappers previously offered on the connection.
    GetWrappers {
        /// Requesting peer.
        peer_id: PeerId,
        /// Requested hashes.
        request: GetProofWrappers,
        /// Response channel.
        response: oneshot::Sender<RequestResult<ProofWrappers>>,
    },
    /// Request for complete cached manifests.
    GetManifests {
        /// Requesting peer.
        peer_id: PeerId,
        /// Requested hashes.
        request: GetProofWrapperManifests,
        /// Response channel.
        response: oneshot::Sender<RequestResult<ProofWrapperManifests>>,
    },
}

impl ProofWrapperEvent {
    /// Responds neutrally when the worker's bounded queue is unavailable.
    pub fn unavailable(self) {
        match self {
            Self::Announcements { .. } | Self::Cells { .. } | Self::Transaction { .. } => {}
            Self::GetWrappers { response, .. } => {
                drop(response.send(Ok(ProofWrappers::default())));
            }
            Self::GetManifests { response, .. } => {
                drop(response.send(Ok(ProofWrapperManifests::default())));
            }
        }
    }
}

impl InMemorySize for ProofWrapperEvent {
    fn size(&self) -> usize {
        match self {
            // Include the expansion of short integers and list elements into Rust values.
            Self::Announcements { msg, .. } => msg.length().saturating_mul(64),
            Self::GetWrappers { request, .. } => request.hashes.capacity() * 32,
            Self::GetManifests { request, .. } => request.0.capacity() * 32,
            Self::Cells { hashes, .. } => hashes.capacity() * 32,
            Self::Transaction { raw, .. } => raw.len(),
        }
    }
}

/// Frontend for the bounded native wrapper worker.
#[derive(Clone, Debug)]
pub struct ProofWrapperHandle(mpsc::Sender<ProofWrapperEvent>);

impl ProofWrapperHandle {
    /// Creates the bounded channel before constructing the network manager.
    pub fn channel() -> (Self, mpsc::Receiver<ProofWrapperEvent>) {
        let (sender, receiver) = mpsc::channel(4);
        (Self(sender), receiver)
    }

    /// Creates a worker before starting the network, so peer lifecycle events cannot be missed.
    pub fn task<P: TransactionPool + 'static, N: NetworkPrimitives>(
        admission: DependencyAdmission<P>,
        network: NetworkHandle<N>,
        activation: u64,
        fork_timestamps: Vec<u64>,
        receiver: mpsc::Receiver<ProofWrapperEvent>,
    ) -> BoxFuture<'static, ()> {
        let events = network.event_listener();
        run(admission, network, events, receiver, activation, fork_timestamps).boxed()
    }

    /// Forwards without blocking ordinary transaction propagation.
    pub fn send(&self, event: ProofWrapperEvent) {
        if let Err(error) = self.0.try_send(event) {
            error.into_inner().unavailable();
        }
    }
}

struct Peer<N: NetworkPrimitives> {
    connection: u64,
    sender: PeerRequestSender<PeerRequest<N>>,
    cancellation: CancellationToken,
    claims: B256Map<ProofWrapperAnnouncement>,
    announced: LruMap<B256, ()>,
    received: LruMap<B256, ()>,
    pending: Option<B256>,
    serving: ServingBudget,
    providers: LruMap<B256, B128>,
    sent_cells: LruMap<B256, B128>,
}

#[derive(Clone)]
struct HeldWrapper {
    body: EncodedProofWrapper,
    announcement: ProofWrapperAnnouncement,
    manifest: ProofWrapperMetadata,
    manifest_length: usize,
    blobs: B256Set,
}

type AggregateResult = Result<Option<(HeldWrapper, Snapshot)>, ProofError>;

struct PendingBlob {
    source: PeerId,
    raw: Bytes,
    evidence: Option<Arc<DependencyEvidence>>,
    wrapper: Option<B256>,
    busy: bool,
    tried: LruMap<PeerId, Instant>,
    deadline: Instant,
}

fn can_queue_blob(blobs: &B256Map<PendingBlob>, source: PeerId, size: usize) -> bool {
    blobs.len() < MAX_PENDING_BLOBS &&
        blobs.values().filter(|blob| blob.source == source).count() < MAX_PENDING_BLOBS_PER_PEER &&
        blobs.values().map(|blob| blob.raw.len()).sum::<usize>() + size <= MAX_PENDING_BLOB_BYTES
}

impl HeldWrapper {
    fn announcement(&self) -> ProofWrapperAnnouncement {
        self.announcement.clone()
    }
}

struct ServingBudget {
    bytes: usize,
    reset: Instant,
}

impl ServingBudget {
    fn new() -> Self {
        Self { bytes: 0, reset: Instant::now() }
    }

    fn available(&mut self, bytes: usize, limit: usize) -> bool {
        if self.reset.elapsed() >= Duration::from_secs(1) {
            self.bytes = 0;
            self.reset = Instant::now();
        }
        self.bytes.checked_add(bytes).is_some_and(|total| total <= limit)
    }
}

fn epoch(activation: u64, forks: &[u64]) -> Option<u64> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    (now >= activation)
        .then(|| forks.iter().copied().filter(|fork| *fork <= now).max().unwrap_or(activation))
}

fn metadata(transactions: &[&[u8]]) -> Result<(ProofWrapperMetadata, B256Set), alloy_rlp::Error> {
    let mut metadata = ProofWrapperMetadata::default();
    let mut blobs = B256Set::default();
    let mut types = Vec::with_capacity(transactions.len());
    for raw in transactions {
        let transaction = PooledTransaction::decode_2718_exact(raw)
            .map_err(|_| alloy_rlp::Error::Custom("invalid pooled wrapper transaction"))?;
        let frame = transaction
            .as_eip8141()
            .ok_or(alloy_rlp::Error::Custom("wrapper transaction is not a frame transaction"))?;
        let tx = frame.tx();
        if !tx.blob_versioned_hashes.is_empty() {
            blobs.insert(*transaction.tx_hash());
            let sidecar =
                frame.sidecar().ok_or(alloy_rlp::Error::Custom("missing frame blob metadata"))?;
            if !sidecar.blobs.is_empty() ||
                sidecar.commitments.len() != tx.blob_versioned_hashes.len() ||
                sidecar.cell_proofs.len() != sidecar.commitments.len() * CELLS_PER_EXT_BLOB ||
                !sidecar.versioned_hashes().eq(tx.blob_versioned_hashes.iter().copied())
            {
                return Err(alloy_rlp::Error::Custom("invalid elided frame blob metadata"))
            }
        } else if frame.sidecar().is_some() {
            return Err(alloy_rlp::Error::Custom("unexpected frame blob metadata"))
        }
        let gas = tx
            .frames
            .iter()
            .try_fold(0u64, |total, frame| {
                total.checked_add(frame.limits.execution)?.checked_add(frame.limits.state)
            })
            .ok_or(alloy_rlp::Error::Overflow)?;
        types.push(alloy_consensus::TxEip8141::tx_type());
        metadata.sizes.push(raw.len() as u64);
        metadata.hashes.push(*transaction.tx_hash());
        metadata.sources.push(tx.sender);
        metadata.nonces.push(tx.nonce);
        metadata.fees.push(ProofWrapperFees::try_from(Bytes::from(alloy_rlp::encode(tx.fees)))?);
        metadata.gas.push(gas);
    }
    metadata.types = types.into();
    Ok((metadata, blobs))
}

// No evidence constructor or verifier runs until these checks have succeeded.
fn inspect(
    body: EncodedProofWrapper,
    claim: Option<&ProofWrapperAnnouncement>,
) -> Result<HeldWrapper, alloy_rlp::Error> {
    let hash = keccak256(body.as_bytes());
    if claim.is_some_and(|claim| claim.hash != hash || claim.length != body.as_bytes().len() as u64)
    {
        return Err(alloy_rlp::Error::Custom("wrapper hash or length mismatch"))
    }
    let fields = body.inspect()?;
    let (manifest, blobs) = metadata(&fields.transactions)?;
    let announcement = ProofWrapperAnnouncement {
        mode: fields.mode,
        length: body.as_bytes().len() as u64,
        hash,
        dependencies_hash: fields.dependencies_hash,
        transactions_hash: manifest.transactions_hash(),
        metadata: if fields.mode == ProofWrapperMode::Direct &&
            manifest.types.len() <= MAX_INLINE_WRAPPER_TRANSACTIONS
        {
            manifest.clone()
        } else {
            ProofWrapperMetadata::default()
        },
    };
    manifest.validate(announcement.length, announcement.transactions_hash)?;
    if claim.is_some_and(|claim| *claim != announcement) {
        return Err(alloy_rlp::Error::Custom("wrapper announcement mismatch"))
    }
    let manifest_length = Header { list: true, payload_length: hash.length() + manifest.length() }
        .length_with_payload();
    Ok(HeldWrapper { body, announcement, manifest, manifest_length, blobs })
}

fn held_claim_matches<P: TransactionPool>(pool: &P, claim: &ProofWrapperAnnouncement) -> bool {
    let metadata = &claim.metadata;
    for (index, hash) in metadata.hashes.iter().enumerate() {
        let Some(held) = pool.get(hash) else { continue };
        let consensus = held.transaction.consensus_ref();
        let Some(frame) = consensus.frame_transaction() else { return false };
        let gas = frame.frames.iter().try_fold(0u64, |total, frame| {
            total.checked_add(frame.limits.execution)?.checked_add(frame.limits.state)
        });
        if consensus.ty() != metadata.types[index] ||
            frame.sender != metadata.sources[index] ||
            frame.nonce != metadata.nonces[index] ||
            gas != Some(metadata.gas[index]) ||
            alloy_rlp::encode(frame.fees) != metadata.fees[index].as_rlp()
        {
            return false
        }
    }
    true
}

fn metadata_matches_held(claim: &ProofWrapperMetadata, held: &ProofWrapperMetadata) -> bool {
    claim.hashes.iter().enumerate().all(|(index, hash)| {
        let Ok(actual) = held.hashes.binary_search(hash) else { return true };
        // A consensus hash authenticates these fields, but not the pooled encoding's size.
        claim.types[index] == held.types[actual] &&
            claim.sources[index] == held.sources[actual] &&
            claim.nonces[index] == held.nonces[actual] &&
            claim.fees[index] == held.fees[actual] &&
            claim.gas[index] == held.gas[actual]
    })
}

fn announce<N: NetworkPrimitives>(
    network: &NetworkHandle<N>,
    peers: &mut BTreeMap<PeerId, Peer<N>>,
    wrapper: &HeldWrapper,
    held: &LruMap<B256, HeldWrapper>,
) {
    for (id, peer) in peers {
        if peer.announced.contains(&wrapper.announcement.hash) ||
            peer.received.contains(&wrapper.announcement.hash) ||
            peer.claims.contains_key(&wrapper.announcement.hash)
        {
            continue
        }
        // Both hints identify coverage only when the referenced wrapper is locally validated.
        // A smaller offer or a recursive proof replacing direct witnesses remains useful.
        if held.iter().any(|(hash, previous)| {
            (peer.announced.contains(hash) || peer.received.contains(hash)) &&
                previous.announcement.dependencies_hash == wrapper.announcement.dependencies_hash &&
                previous.announcement.transactions_hash == wrapper.announcement.transactions_hash &&
                previous.announcement.length <= wrapper.announcement.length &&
                !(previous.announcement.mode == ProofWrapperMode::Direct &&
                    wrapper.announcement.mode == ProofWrapperMode::Recursive)
        }) {
            continue
        }
        network.send_eth_message(
            *id,
            PeerMessage::ProofWrapperHashes(NewProofWrapperHashes(vec![wrapper.announcement()])),
        );
        peer.announced.insert(wrapper.announcement.hash, ());
    }
}

async fn run<P: TransactionPool + 'static, N: NetworkPrimitives>(
    admission: DependencyAdmission<P>,
    network: NetworkHandle<N>,
    mut events: impl futures::Stream<Item = NetworkEvent<PeerRequest<N>>> + Unpin,
    mut requests: mpsc::Receiver<ProofWrapperEvent>,
    activation: u64,
    forks: Vec<u64>,
) {
    let mut peers = BTreeMap::<PeerId, Peer<N>>::new();
    let mut next_connection = 0u64;
    let mut held = LruMap::<B256, HeldWrapper>::new(HELD_WRAPPERS);
    // Deadlines survive reconnects and bound repeated invalid-proof work by node identity.
    let mut standing = LruMap::<PeerId, Instant>::new(1024);
    let mut inflight = B256Map::<(PeerId, u64)>::default();
    let mut peer_order = Vec::with_capacity(MAX_PEERS);
    let mut last_peer = None;
    let mut last_cell_peer = None;
    let mut next_global = Instant::now();
    let mut serving = ServingBudget::new();
    let mut active_epoch = None;
    let mut cancellation = CancellationToken::new();
    let mut downloads = FuturesUnordered::<
        BoxFuture<
            'static,
            (PeerId, u64, u64, B256, Result<Downloaded<P::Transaction>, DownloadError>),
        >,
    >::new();
    let mut imports =
        FuturesUnordered::<BoxFuture<'static, (Option<HeldWrapper>, usize, usize)>>::new();
    let mut blobs = B256Map::<PendingBlob>::default();
    let mut cells =
        FuturesUnordered::<BoxFuture<'static, (B256, u64, Option<P::Transaction>)>>::new();
    let mut aggregate: Option<tokio::task::JoinHandle<AggregateResult>> = None;
    let mut aggregate_epoch = None;
    let mut last_aggregate = Instant::now() - AGGREGATION_INTERVAL;
    let mut last_cells = Instant::now();
    let mut cursor = None;
    let mut previous: Option<Snapshot> = None;
    let mut interval = tokio::time::interval(Duration::from_millis(100));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let current_epoch = epoch(activation, &forks);
        if current_epoch != active_epoch {
            active_epoch = current_epoch;
            cancellation.cancel();
            cancellation = CancellationToken::new();
            held.clear();
            inflight.clear();
            admission.verified.lock().clear();
            admission.pool.set_dependency_aggregate(None);
            previous = None;
            blobs.clear();
            for peer in peers.values_mut() {
                peer.claims.clear();
                peer.announced.clear();
                peer.received.clear();
                peer.providers.clear();
                peer.sent_cells.clear();
                peer.pending = None;
            }
        }
        tokio::select! {
            event = events.next() => match event {
                None => return,
                Some(NetworkEvent::ActivePeerSession { info, messages }) if info.version >= EthVersion::Eth75 && peers.len() < MAX_PEERS => {
                    let peer = Peer { connection: next_connection, sender: messages, cancellation: CancellationToken::new(), claims: B256Map::default(), announced: LruMap::new(64), received: LruMap::new(64), pending: None, serving: ServingBudget::new(), providers: LruMap::new(128), sent_cells: LruMap::new(1024) };
                    next_connection = next_connection.wrapping_add(1);
                    if let Some(old) = peers.insert(info.peer_id, peer) { old.cancellation.cancel(); inflight.retain(|_, owner| *owner != (info.peer_id, old.connection)); }
                    if active_epoch.is_some() {
                        // Select the most recent offered wrappers, then encode in hash order.
                        let mut backlog = held.iter().filter(|(_, wrapper)| wrapper.manifest.hashes.iter().any(|hash| admission.pool.get(hash).is_some())).take(64).map(|(_, wrapper)| wrapper.clone()).collect::<Vec<_>>();
                        backlog.sort_unstable_by_key(|wrapper| wrapper.announcement.hash);
                        for wrapper in backlog { announce(&network, &mut peers, &wrapper, &held); announce_cells(&network, &mut peers, &admission.pool, &wrapper); }
                    }
                },
                Some(NetworkEvent::Peer(PeerEvent::SessionClosed { peer_id, .. })) => {
                    if let Some(peer) = peers.remove(&peer_id) { peer.cancellation.cancel(); inflight.retain(|_, owner| *owner != (peer_id, peer.connection)); }
                },
                _ => {},
            },
            request = requests.recv() => {
                let Some(request) = request else { return };
                if active_epoch.is_none() { request.unavailable(); continue }
                match request {
                    ProofWrapperEvent::Transaction { peer_id, raw } => {
                        if !peers.contains_key(&peer_id) || raw.len() > MAX_PROOF_WRAPPER_BYTES || !can_queue_blob(&blobs, peer_id, raw.len()) { continue }
                        let Ok(transaction) = PooledTransaction::decode_2718_exact(&raw) else { continue };
                        if super::super::requires_dependency_wrapper(&transaction) { continue }
                        let Ok((metadata, hashes)) = metadata(&[&raw]) else { network.disconnect_peer(peer_id); continue };
                        let hash = metadata.hashes[0];
                        if hashes.contains(&hash) && admission.pool.get(&hash).is_none() {
                            blobs.entry(hash).or_insert_with(|| PendingBlob { source: peer_id, raw, evidence: None, wrapper: None, busy: false, tried: LruMap::new(32), deadline: Instant::now() + REQUEST_TIMEOUT * 2 });
                        }
                    },
                    ProofWrapperEvent::Cells { peer_id, hashes, mask } => {
                        if let Some(peer) = peers.get_mut(&peer_id) {
                            for hash in hashes.into_iter().take(128) { peer.providers.insert(hash, mask); }
                        }
                    },
                    ProofWrapperEvent::Announcements { peer_id, msg } => {
                        let total = peers.values().flat_map(|peer| peer.claims.values()).map(|claim| claim.length()).sum::<usize>();
                        let Some(peer) = peers.get_mut(&peer_id) else { continue };
                        let mut bytes = peer.claims.values().map(Encodable::length).sum::<usize>();
                        let mut total = total;
                        for claim in msg.0 {
                            if let Some(previous) = peer.claims.get(&claim.hash) {
                                if *previous != claim { network.disconnect_peer(peer_id); peer.cancellation.cancel(); break }
                                continue
                            }
                            if !held_claim_matches(&admission.pool, &claim) || held.peek(&claim.hash).is_some_and(|wrapper| wrapper.announcement != claim) || held.iter().any(|(_, wrapper)| !metadata_matches_held(&claim.metadata, &wrapper.manifest)) {
                                network.disconnect_peer(peer_id); peer.cancellation.cancel(); break
                            }
                            let length = claim.length();
                            if peer.claims.len() >= MAX_CLAIMS_PER_PEER || bytes + length > MAX_CLAIM_BYTES_PER_PEER || total + length > MAX_CLAIM_BYTES { continue }
                            bytes += length; total += length;
                            peer.received.insert(claim.hash, ());
                            peer.claims.insert(claim.hash, claim);
                        }
                    },
                    ProofWrapperEvent::GetWrappers { peer_id, request, response } => {
                        let mut result = ProofWrappers::default();
                        if let Some(peer) = peers.get_mut(&peer_id).filter(|peer| !peer.cancellation.is_cancelled()) {
                            let mut bytes = 0;
                            for hash in request.hashes {
                                if !peer.announced.contains(&hash) { continue }
                                let Some(wrapper) = held.peek(&hash) else { continue };
                                let item = ProofWrapperResponse { hash, wrapper: wrapper.body.clone() };
                                bytes += item.length(); result.0.push(item);
                                if bytes >= MAX_PROOF_WRAPPER_BYTES { break }
                            }
                            if serving.available(bytes, GLOBAL_SERVING_BYTES) && peer.serving.available(bytes, PEER_SERVING_BYTES) {
                                serving.bytes += bytes; peer.serving.bytes += bytes;
                            } else { result.0.clear(); }
                        }
                        drop(response.send(Ok(result)));
                    },
                    ProofWrapperEvent::GetManifests { peer_id, request, response } => {
                        let mut result = ProofWrapperManifests::default();
                        if let Some(peer) = peers.get_mut(&peer_id).filter(|peer| !peer.cancellation.is_cancelled()) {
                            let mut bytes = 0;
                            let mut available = Vec::new();
                            for hash in request.0 {
                                if !peer.announced.contains(&hash) { continue }
                                let Some(wrapper) = held.peek(&hash) else { continue };
                                bytes += wrapper.manifest_length; available.push(wrapper);
                                if bytes >= MAX_PROOF_WRAPPER_BYTES { break }
                            }
                            if serving.available(bytes, GLOBAL_SERVING_BYTES) && peer.serving.available(bytes, PEER_SERVING_BYTES) {
                                serving.bytes += bytes; peer.serving.bytes += bytes;
                                result.0.extend(available.into_iter().map(|wrapper| ProofWrapperManifest { hash: wrapper.announcement.hash, metadata: wrapper.manifest.clone() }));
                            }
                        }
                        drop(response.send(Ok(result)));
                    },
                }
            },
            Some((id, connection, validation_epoch, requested_hash, result)) = downloads.next(), if !downloads.is_empty() => {
                let Some(peer) = peers.get_mut(&id) else { continue };
                if peer.connection != connection || active_epoch != Some(validation_epoch) { continue }
                let canonical = matches!(&result, Ok(Downloaded::Canonical { .. }));
                if !canonical && inflight.get(&requested_hash) == Some(&(id, connection)) { inflight.remove(&requested_hash); }
                if !canonical { peer.pending = None; }
                if peer.cancellation.is_cancelled() { inflight.remove(&requested_hash); peer.pending = None; continue }
                match result {
                    Ok(Downloaded::Canonical { wrapper, deadline }) => {
                        for (claimant, other) in &peers {
                            if other.claims.values().any(|claim| (claim.hash == wrapper.announcement.hash && *claim != wrapper.announcement) || !metadata_matches_held(&claim.metadata, &wrapper.manifest)) {
                                network.disconnect_peer(*claimant); other.cancellation.cancel();
                            }
                        }
                        let Some(peer) = peers.get_mut(&id) else { continue };
                        if peer.cancellation.is_cancelled() { inflight.remove(&requested_hash); peer.pending = None; continue }
                        let disconnected = peer.cancellation.clone();
                        let cancelled = cancellation.clone();
                        let admission = admission.clone();
                        downloads.push(async move {
                            let verify = async {
                                let (transactions, evidence) = admission.verify(wrapper.body.as_bytes().clone()).await.map_err(|error| {
                                    if matches!(error, DependencyAdmissionError::Busy) { DownloadError::Unavailable } else { DownloadError::Invalid(error) }
                                })?;
                                Ok(Downloaded::Verified { wrapper, transactions, evidence })
                            };
                            let mut result = tokio::select! {
                                _ = cancelled.cancelled() => Err(DownloadError::Unavailable),
                                _ = disconnected.cancelled() => Err(DownloadError::Unavailable),
                                result = tokio::time::timeout_at(deadline, verify) => result.unwrap_or(Err(DownloadError::Unavailable)),
                            };
                            if cancelled.is_cancelled() || disconnected.is_cancelled() { result = Err(DownloadError::Unavailable); }
                            (id, connection, validation_epoch, requested_hash, result)
                        }.boxed());
                    },
                    Ok(Downloaded::Verified { wrapper, transactions, evidence }) => {
                        peer.claims.remove(&requested_hash);
                        admission.verified.lock().insert(wrapper.announcement.hash, evidence.clone());
                        held.insert(wrapper.announcement.hash, wrapper.clone());
                        if let Ok(fields) = wrapper.body.inspect() {
                            for (hash, raw) in wrapper.manifest.hashes.iter().zip(fields.transactions) {
                                if !wrapper.blobs.contains(hash) || admission.pool.get(hash).is_some() { continue }
                                if let Some(pending) = blobs.get_mut(hash) {
                                    // Alternate pooled encodings may carry correct cell proofs.
                                    // Keep provider history, retries and the original deadline.
                                    if pending.raw.as_ref() != raw && pending.raw.len() == raw.len() {
                                        pending.raw = Bytes::copy_from_slice(raw);
                                        pending.evidence = Some(evidence.clone());
                                        pending.wrapper = Some(wrapper.announcement.hash);
                                    }
                                    continue
                                }
                                if !can_queue_blob(&blobs, id, raw.len()) { continue }
                                blobs.insert(*hash, PendingBlob { source: id, raw: Bytes::copy_from_slice(raw), evidence: Some(evidence.clone()), wrapper: Some(wrapper.announcement.hash), busy: false, tried: LruMap::new(32), deadline: Instant::now() + REQUEST_TIMEOUT * 2 });
                            }
                        }
                        // A covering wrapper may circulate before blob availability is established.
                        if !wrapper.blobs.is_empty() { announce(&network, &mut peers, &wrapper, &held); }
                        let pool = admission.pool.clone();
                        let cancelled = cancellation.clone();
                        imports.push(async move {
                            let mut admitted = 0; let mut rejected = 0;
                            for transaction in transactions {
                                if cancelled.is_cancelled() { break }
                                if pool.get(transaction.hash()).is_some() { continue }
                                if transaction.is_blob_transaction() {
                                    // Availability is handled separately; an elided sidecar must
                                    // never reach ordinary pool admission.
                                    rejected += 1; continue
                                }
                                let result = tokio::select! {
                                    _ = cancelled.cancelled() => break,
                                    result = pool.add_transaction(TransactionOrigin::External, transaction) => result,
                                };
                                match result {
                                    Ok(_) => admitted += 1,
                                    Err(error) => { rejected += 1; debug!(target: "net::eth", %error, "Pool rejected a verified wrapper transaction"); },
                                }
                            }
                            (Some(wrapper), admitted, rejected)
                        }.boxed());
                    },
                    Err(DownloadError::Malformed) => { network.disconnect_peer(id); peer.cancellation.cancel(); },
                    Err(DownloadError::Invalid(error)) => {
                        peer.claims.remove(&requested_hash);
                        debug!(target: "net::eth", %id, %error, "Invalid dependency evidence");
                    },
                    Err(DownloadError::Unavailable) => {},
                    Err(DownloadError::TimedOut) => { standing.insert(id, Instant::now() + Duration::from_secs(5)); },
                }
            },
            Some((wrapper, admitted, rejected)) = imports.next(), if !imports.is_empty() => {
                let Some(wrapper) = wrapper else { continue };
                if held.contains(&wrapper.announcement.hash) && admitted > 0 && admitted >= rejected {
                    announce(&network, &mut peers, &wrapper, &held);
                    announce_cells(&network, &mut peers, &admission.pool, &wrapper);
                }
            },
            Some((hash, validation_epoch, transaction)) = cells.next(), if !cells.is_empty() => {
                if active_epoch != Some(validation_epoch) { continue }
                let Some(blob) = blobs.get_mut(&hash) else { continue };
                blob.busy = false;
                let Some(transaction) = transaction else { continue };
                let wrapper = blob.wrapper.and_then(|hash| held.peek(&hash).cloned());
                blobs.remove(&hash);
                let pool = admission.pool.clone();
                let cancelled = cancellation.clone();
                imports.push(async move {
                    if cancelled.is_cancelled() || pool.get(&hash).is_some() { return (wrapper, 0, 0) }
                    let result = tokio::select! {
                        _ = cancelled.cancelled() => return (wrapper, 0, 0),
                        result = pool.add_transaction(TransactionOrigin::External, transaction) => result,
                    };
                    match result { Ok(_) => (wrapper, 1, 0), Err(_) => (wrapper, 0, 1) }
                }.boxed());
            },
            result = async { match &mut aggregate { Some(job) => job.await, None => std::future::pending().await } } => {
                aggregate = None;
                if let Ok(Ok(Some((wrapper, snapshot)))) = result &&
                    active_epoch.is_some() && active_epoch == aggregate_epoch && wrapper.manifest.hashes.iter().all(|hash| admission.pool.get(hash).is_some()) {
                        cursor = wrapper.manifest.hashes.last().copied();
                        admission.pool.set_dependency_aggregate(Some(snapshot.evidence.clone()));
                        previous = Some(snapshot);
                        held.insert(wrapper.announcement.hash, wrapper.clone());
                        announce(&network, &mut peers, &wrapper, &held);
                        announce_cells(&network, &mut peers, &admission.pool, &wrapper);
                }
            },
            _ = interval.tick() => {
                if active_epoch.is_none() || network.is_initially_syncing() { continue }
                blobs.retain(|hash, blob| blob.deadline > Instant::now() && admission.pool.get(hash).is_none());
                if last_cells.elapsed() >= AGGREGATION_INTERVAL {
                    last_cells = Instant::now();
                    for (_, wrapper) in &held { announce_cells(&network, &mut peers, &admission.pool, wrapper); }
                }
                if aggregate.is_none() && !peers.is_empty() && last_aggregate.elapsed() >= AGGREGATION_INTERVAL {
                    last_aggregate = Instant::now();
                    let pool = admission.pool.clone();
                    let previous = previous.clone();
                    aggregate_epoch = active_epoch;
                    aggregate = Some(tokio::task::spawn_blocking(move || aggregate_wrapper(&pool, cursor, previous.as_ref())));
                }
                if cells.len() < VALIDATION_CONCURRENCY && imports.len() < VALIDATION_CONCURRENCY && Instant::now() >= next_global {
                    for (hash, blob) in &mut blobs {
                        if blob.busy { continue }
                        let provider = peers.iter().filter(|(id, peer)| !peer.cancellation.is_cancelled() && peer.providers.peek(hash) == Some(&B128::repeat_byte(255)) && blob.tried.peek(*id).is_none_or(|time| time.elapsed() >= Duration::from_secs(5)) && standing.peek(*id).is_none_or(|deadline| *deadline <= Instant::now())).min_by_key(|(id, _)| (last_cell_peer.is_some_and(|last| **id <= last), **id));
                        let Some((id, provider)) = provider else { continue };
                        let id = *id;
                        last_cell_peer = Some(id);
                        blob.busy = true; blob.tried.insert(id, Instant::now());
                        next_global = Instant::now() + GLOBAL_VERIFY_INTERVAL;
                        standing.insert(id, Instant::now() + PEER_VERIFY_INTERVAL);
                        let hash = *hash; let validation_epoch = active_epoch.unwrap_or(activation);
                        let raw = blob.raw.clone(); let evidence = blob.evidence.clone();
                        let sender = provider.sender.clone(); let cancelled = cancellation.clone(); let disconnected = provider.cancellation.clone();
                        let permits = admission.permits.clone();
                        let network = network.clone();
                        cells.push(async move {
                            let fetch = fetch_blob::<P, N>(hash, raw, evidence, sender, network, id, permits);
                            let mut transaction = tokio::select! {
                                _ = cancelled.cancelled() => None,
                                _ = disconnected.cancelled() => None,
                                result = tokio::time::timeout(REQUEST_TIMEOUT, fetch) => result.unwrap_or(None),
                            };
                            if cancelled.is_cancelled() || disconnected.is_cancelled() { transaction = None; }
                            (hash, validation_epoch, transaction)
                        }.boxed());
                        break
                    }
                }
                if downloads.len() >= VALIDATION_CONCURRENCY || imports.len() >= VALIDATION_CONCURRENCY || Instant::now() < next_global { continue }
                peer_order.clear(); peer_order.extend(peers.keys().copied());
                let start = last_peer.map_or(0, |last| peer_order.partition_point(|id| *id <= last));
                peer_order.rotate_left(start);
                for id in &peer_order {
                    let Some(peer) = peers.get_mut(id) else { continue };
                    if peer.pending.is_some() || peer.cancellation.is_cancelled() || standing.peek(id).is_some_and(|deadline| *deadline > Instant::now()) { continue }
                    let offer = peer.claims.values().find(|claim| !inflight.contains_key(&claim.hash) && !held.contains(&claim.hash) && !held.iter().any(|(_, wrapper)| wrapper.announcement.dependencies_hash == claim.dependencies_hash && wrapper.announcement.transactions_hash == claim.transactions_hash && wrapper.blobs.iter().all(|hash| admission.pool.get(hash).is_some()))).cloned();
                    let Some(claim) = offer else { continue };
                    // Retain offers across empty replies, full queues and local verifier backpressure.
                    let (response, receiver) = oneshot::channel();
                    let request = GetProofWrappers { compact: false, hashes: vec![claim.hash] };
                    if peer.sender.try_send(PeerRequest::GetProofWrappers { request, response }).is_err() { continue }
                    peer.pending = Some(claim.hash);
                    inflight.insert(claim.hash, (*id, peer.connection));
                    last_peer = Some(*id);
                    standing.insert(*id, Instant::now() + PEER_VERIFY_INTERVAL);
                    next_global = Instant::now() + GLOBAL_VERIFY_INTERVAL;
                    let id = *id; let connection = peer.connection; let validation_epoch = active_epoch.unwrap_or(activation);
                    let cancelled = cancellation.clone(); let disconnected = peer.cancellation.clone();
                    let deadline = Instant::now() + REQUEST_TIMEOUT;
                    let requested_hash = claim.hash;
                    let permits = admission.permits.clone();
                    downloads.push(async move {
                        let fetch = async {
                            let response = tokio::time::timeout_at(deadline, receiver).await.map_err(|_| DownloadError::TimedOut)?.map_err(|_| DownloadError::Unavailable)?.map_err(|_| DownloadError::Unavailable)?;
                            response.validate_response(&[claim.hash]).map_err(|_| DownloadError::Malformed)?;
                            let Some(item) = response.0.into_iter().next() else { return Err(DownloadError::Unavailable) };
                            let permit = permits.try_acquire_owned().map_err(|_| DownloadError::Unavailable)?;
                            let wrapper = tokio::time::timeout_at(deadline, tokio::task::spawn_blocking(move || { let _permit = permit; inspect(item.wrapper, Some(&claim)) })).await.map_err(|_| DownloadError::Unavailable)?.map_err(|_| DownloadError::Unavailable)?.map_err(|_| DownloadError::Malformed)?;
                            Ok(Downloaded::Canonical { wrapper, deadline })
                        };
                            let mut result = tokio::select! {
                            _ = cancelled.cancelled() => Err(DownloadError::Unavailable),
                            _ = disconnected.cancelled() => Err(DownloadError::Unavailable),
                            result = fetch => result,
                        };
                        if cancelled.is_cancelled() || disconnected.is_cancelled() { result = Err(DownloadError::Unavailable); }
                        (id, connection, validation_epoch, requested_hash, result)
                    }.boxed());
                    break
                }
            },
        }
    }
}

enum DownloadError {
    Malformed,
    Invalid(DependencyAdmissionError),
    Unavailable,
    TimedOut,
}

enum Downloaded<T> {
    Canonical { wrapper: HeldWrapper, deadline: Instant },
    Verified { wrapper: HeldWrapper, transactions: Vec<T>, evidence: Arc<DependencyEvidence> },
}

fn aggregate_wrapper<P: TransactionPool>(
    pool: &P,
    cursor: Option<B256>,
    previous: Option<&Snapshot>,
) -> AggregateResult {
    let mut pending = pool.pending_transactions_max(MAX_AGGREGATE_DEPENDENCIES);
    rotate_pending(&mut pending, cursor);
    let mut transactions = Vec::new();
    let mut inputs = Vec::new();
    let mut input_ids = HashSet::new();
    let mut dependencies = BTreeSet::new();
    let mut bytes = 0;
    for tx in pending {
        if !tx.propagate {
            continue
        }
        let consensus = tx.transaction.consensus_ref();
        if let Some(evidence) = tx.transaction.dependency_evidence() &&
            let Some(frame) = consensus.frame_transaction()
        {
            let deps = frame.signature_dependencies()?;
            let Some(added) = additional_wrapper_dependencies(&dependencies, &deps) else {
                continue
            };
            let Some(pooled) = pool.get_pooled_transaction_element(*tx.transaction.hash()) else {
                continue
            };
            let mut pooled = PooledTransaction::decode_2718_exact(&pooled.encoded_2718())
                .map_err(|_| ProofError::Wrapper)?;
            pooled.clear_eip7594_blobs();
            let raw = Bytes::from(pooled.encoded_2718());
            let next_bytes = bytes + raw.len() + added * 100 + 16;
            if next_bytes > MAX_PROOF_WRAPPER_BYTES - MAX_DEPENDENCY_PROOF_BYTES {
                continue
            }
            bytes = next_bytes;
            dependencies.extend(deps);
            transactions.push((*tx.transaction.hash(), raw));
            if input_ids.insert(Arc::as_ptr(evidence) as usize) {
                inputs.push(evidence.clone());
            }
        }
    }
    if transactions.is_empty() {
        return Ok(None)
    }
    transactions.sort_unstable_by_key(|(hash, _)| *hash);
    if previous.is_some_and(|last| last.transactions == transactions) {
        return Ok(None)
    }
    if let Some(previous) = previous {
        inputs.retain(|input| {
            input
                .dependencies()
                .iter()
                .any(|dep| previous.evidence.dependencies().binary_search(dep).is_err())
        });
        inputs.push(previous.evidence.clone());
    }
    let dependencies = dependencies.into_iter().collect::<Vec<_>>();
    let proof = prove(&dependencies, &inputs)?;
    let evidence = Arc::new(DependencyEvidence::aggregate(dependencies, proof)?);
    evidence.verify()?;
    let body = DependencyWrapper {
        transactions: transactions.iter().map(|(_, raw)| raw.clone()).collect(),
        evidence: evidence.clone(),
    }
    .encode()?;
    let wrapper = inspect(EncodedProofWrapper::new(body).map_err(|_| ProofError::Wrapper)?, None)
        .map_err(|_| ProofError::Wrapper)?;
    let hashes = Arc::new(transactions.iter().map(|(hash, _)| *hash).collect());
    Ok(Some((wrapper, Snapshot { transactions, hashes, evidence })))
}

fn announce_cells<P: TransactionPool, N: NetworkPrimitives>(
    network: &NetworkHandle<N>,
    peers: &mut BTreeMap<PeerId, Peer<N>>,
    pool: &P,
    wrapper: &HeldWrapper,
) {
    if wrapper.blobs.is_empty() {
        return
    }
    let available = wrapper
        .manifest
        .hashes
        .iter()
        .enumerate()
        .filter_map(|(index, hash)| {
            if !wrapper.blobs.contains(hash) {
                return None
            }
            let transaction = pool.get(hash)?;
            let mask = transaction
                .transaction
                .blob_cell_availability()
                .map_or(B128::repeat_byte(255), |availability| {
                    super::super::encode_cell_mask(availability.get())
                });
            Some((*hash, wrapper.manifest.sizes[index] as usize, mask))
        })
        .collect::<Vec<_>>();
    for (id, peer) in peers {
        if peer.cancellation.is_cancelled() {
            continue
        }
        let mut messages =
            BTreeMap::<B128, reth_eth_wire_types::NewPooledTransactionHashes72>::new();
        for &(hash, size, mask) in &available {
            if peer.sent_cells.peek(&hash) == Some(&mask) {
                continue
            }
            let msg = messages.entry(mask).or_insert_with(|| {
                reth_eth_wire_types::NewPooledTransactionHashes72 {
                    cell_mask: Some(mask),
                    ..Default::default()
                }
            });
            msg.types.push(alloy_consensus::constants::EIP8141_TX_TYPE_ID);
            msg.sizes.push(size);
            msg.hashes.push(hash);
            peer.sent_cells.insert(hash, mask);
        }
        for msg in messages.into_values() {
            network.send_transactions_hashes(*id, msg.into());
        }
    }
}

// Reth's local payload builder operates eagerly: validate and recover full blobs before admission.
// Providers are selected only from 0x08 cell offers, never from wrapper announcements.
async fn fetch_blob<P: TransactionPool, N: NetworkPrimitives>(
    hash: B256,
    raw: Bytes,
    evidence: Option<Arc<DependencyEvidence>>,
    sender: PeerRequestSender<PeerRequest<N>>,
    network: NetworkHandle<N>,
    provider: PeerId,
    permits: Arc<tokio::sync::Semaphore>,
) -> Option<P::Transaction> {
    let request = reth_eth_wire_types::GetCells {
        hashes: vec![hash],
        cell_mask: B128::repeat_byte(255).into(),
    };
    let (response, receiver) = oneshot::channel();
    if sender.try_send(PeerRequest::GetCells { request: request.clone(), response }).is_err() {
        return None
    }
    let cells = receiver.await.ok()?.ok()?;
    if cells.validate_response(&request).is_err() {
        network.disconnect_peer(provider);
        return None
    }
    if cells.hashes.is_empty() {
        return None
    }
    let mask = BlobCellMask::new(cells.cell_mask.mask_at(0)?);
    if mask.count() < CELLS_PER_EXT_BLOB / 2 {
        return None
    }
    let permit = permits.try_acquire_owned().ok()?;
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut pooled = PooledTransaction::decode_2718_exact(&raw).ok()?;
        let frame = pooled.as_eip8141()?;
        let sidecar = frame.sidecar()?;
        let partial = BlobTxCellSidecar::new(
            sidecar.commitments.clone(),
            sidecar.cell_proofs.clone(),
            cells.cells.into_iter().next()?,
            mask,
        )?;
        let settings = EnvKzgSettings::Default;
        partial.validate(&frame.tx().blob_versioned_hashes, settings.get()).ok()?;
        let mut full = partial.recover(settings.get()).ok()?;
        full.cell_proofs.clone_from(&sidecar.cell_proofs);
        // A truncated response leaves some original proofs unchecked; a full response has
        // already authenticated every proof, so avoid repeating the same batch verification.
        if mask.count() != CELLS_PER_EXT_BLOB {
            full.validate(&frame.tx().blob_versioned_hashes, settings.get()).ok()?;
        }
        let PooledTransaction::Eip8141(frame) = &mut pooled else { return None };
        *frame.inner_mut().sidecar_mut()? = full;
        let mut transaction =
            P::Transaction::recover_raw_transaction(&pooled.encoded_2718()).ok()?;
        if let Some(evidence) = evidence {
            transaction.set_dependency_evidence(evidence).ok()?;
        }
        Some(transaction)
    })
    .await
    .ok()?;
    // Cell bytes and wrapper-supplied proofs can come from different peers. A failed KZG
    // check does not establish which supplied bad data, so it carries no peer penalty.
    verified
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::PeerConfig;
    use alloy_consensus::{transaction::TxEip8141WithSidecar, TxEip8141};
    use alloy_eips::{
        eip4844::{Blob, Bytes48},
        eip7594::BlobTransactionSidecarEip7594,
        eip8141::{Frame, FrameLimits, FrameMode, TransactionFees},
        eip8288::{SignatureDependency, LEANSPHINCS_SCHEME, LEANSPHINCS_VERIFICATION_GAS},
    };
    use alloy_primitives::Address;
    use reth_eth_wire_types::{Capabilities, Capability};
    use reth_network_api::events::SessionInfo;
    use reth_transaction_pool::{
        blobstore::InMemoryBlobStore, test_utils::OkValidator, CoinbaseTipOrdering,
        EthPooledTransaction, Pool,
    };
    use test_case::test_case;
    use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};

    fn wrapper(blob: bool) -> (HeldWrapper, Arc<DependencyEvidence>) {
        let seed = [7; lean_vm::lean_sphincs::SECRET_KEY_LEN];
        let key = lean_vm::lean_sphincs::key_gen(&seed);
        let dependency = SignatureDependency {
            scheme: LEANSPHINCS_SCHEME,
            data_hash: B256::repeat_byte(1),
            verification_key_hash: B256::from(key.to_bytes()),
        };
        let mut tx = TxEip8141 {
            chain_id: 1,
            fees: TransactionFees {
                max_fee: alloy_primitives::U256::from(1_000_000_000_000_000_000u64),
                max_priority_fee_per_gas: alloy_primitives::U256::from(10),
            },
            sender: Address::repeat_byte(0x41),
            nonce_keys: Some(vec![]),
            frames: vec![Frame {
                mode: FrameMode::DependencyVerify,
                limits: FrameLimits { execution: LEANSPHINCS_VERIFICATION_GAS, state: 0 },
                data: dependency.encode().into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let pooled: PooledTransaction = if blob {
            let sidecar = BlobTransactionSidecarEip7594::new(
                vec![],
                vec![Bytes48::ZERO],
                vec![Bytes48::ZERO; CELLS_PER_EXT_BLOB],
            );
            tx.blob_versioned_hashes = sidecar.versioned_hashes().collect();
            TxEip8141WithSidecar::new(tx, sidecar).into()
        } else {
            tx.try_into().unwrap()
        };
        let signature = lean_vm::lean_sphincs::sign(&seed, &dependency.data_hash.0);
        let evidence = Arc::new(
            DependencyEvidence::direct(
                vec![dependency],
                vec![signature.to_bytes().to_vec().into()],
            )
            .unwrap(),
        );
        let raw = DependencyWrapper {
            transactions: vec![pooled.encoded_2718().into()],
            evidence: evidence.clone(),
        }
        .encode()
        .unwrap();
        (inspect(EncodedProofWrapper::new(raw).unwrap(), None).unwrap(), evidence)
    }

    #[test]
    fn metadata_uses_sender_sequence_and_declared_frame_gas() {
        let (wrapper, _) = wrapper(false);
        assert_eq!(wrapper.manifest.sources, [Address::repeat_byte(0x41)]);
        assert_eq!(wrapper.manifest.nonces, [0]);
        assert_eq!(wrapper.manifest.gas, [LEANSPHINCS_VERIFICATION_GAS]);
        let claim = wrapper.announcement();
        assert!(inspect(wrapper.body.clone(), Some(&claim)).is_ok());
        for index in 0..8 {
            let mut false_claim = claim.clone();
            match index {
                0 => false_claim.metadata = ProofWrapperMetadata::default(),
                1 => false_claim.metadata.sources[0] = Address::ZERO,
                2 => false_claim.metadata.nonces[0] = u64::MAX,
                3 => false_claim.metadata.gas[0] += 1,
                4 => false_claim.metadata.fees[0] = ProofWrapperFees::new(&[]),
                5 => false_claim.dependencies_hash = B256::ZERO,
                6 => false_claim.transactions_hash = B256::ZERO,
                _ => false_claim.metadata.sizes[0] += 1,
            }
            assert!(matches!(
                inspect(wrapper.body.clone(), Some(&false_claim)),
                Err(alloy_rlp::Error::Custom("wrapper announcement mismatch"))
            ));
        }
    }

    #[test]
    fn blob_metadata_requires_elision_and_all_proofs() {
        let (wrapper, _) = wrapper(true);
        assert_eq!(wrapper.blobs.len(), 1);
        let fields = wrapper.body.inspect().unwrap();
        let pooled = PooledTransaction::decode_2718_exact(fields.transactions[0]).unwrap();
        for full in [true, false] {
            let mut pooled = pooled.clone();
            let PooledTransaction::Eip8141(frame) = &mut pooled else { panic!("frame") };
            let sidecar = frame.inner_mut().sidecar_mut().unwrap();
            if full {
                sidecar.blobs.push(Blob::default());
            } else {
                sidecar.cell_proofs.pop();
            }
            assert!(matches!(
                metadata(&[&pooled.encoded_2718()]),
                Err(alloy_rlp::Error::Custom("invalid elided frame blob metadata"))
            ));
        }
    }

    #[test_case(u128::MAX, false, false; "full")]
    #[test_case(u128::MAX / 3, false, false; "truncated")]
    #[test_case(u128::MAX, true, false; "corrupt_cell")]
    #[test_case(u128::MAX / 3, false, true; "omitted_cell_bad_proof")]
    #[tokio::test]
    async fn native_blob_fetch_checks_cells_and_preserves_wrapper_proofs(
        bits: u128,
        corrupt_cell: bool,
        corrupt_proof: bool,
    ) {
        let peer = PeerConfig::default().launch().await.unwrap();
        let mut blob = Blob::default();
        blob[31] = 1;
        let full = BlobTransactionSidecarEip7594::try_from_blobs(vec![blob]).unwrap();
        let mask = BlobCellMask::from_bits(bits);
        let all = BlobTxCellSidecar::from_full(&full, EnvKzgSettings::Default.get()).unwrap();
        let mut cells = all.get_cells(mask).unwrap();
        if corrupt_cell {
            cells[0][31] ^= 1;
        }
        let (wrapper, evidence) = wrapper(false);
        let fields = wrapper.body.inspect().unwrap();
        let pooled = PooledTransaction::decode_2718_exact(fields.transactions[0]).unwrap();
        let mut frame = pooled.as_eip8141().unwrap().tx().clone();
        frame.blob_versioned_hashes = full.versioned_hashes().collect();
        let mut elided = full.clone();
        elided.blobs.clear();
        if corrupt_proof {
            // The odd index is absent from the alternating 64-cell response. Its original
            // wrapper proof must still be verified after recovering the complete blob.
            elided.cell_proofs[1] = Bytes48::ZERO;
        }
        let pooled: PooledTransaction = TxEip8141WithSidecar::new(frame, elided).into();
        let hash = *pooled.tx_hash();
        let id = PeerId::repeat_byte(1);
        let (sender, mut requests) = mpsc::channel(1);
        let fetch = fetch_blob::<
            Pool<
                OkValidator<EthPooledTransaction>,
                CoinbaseTipOrdering<EthPooledTransaction>,
                InMemoryBlobStore,
            >,
            reth_eth_wire_types::EthNetworkPrimitives,
        >(
            hash,
            pooled.encoded_2718().into(),
            Some(evidence.clone()),
            PeerRequestSender::new(id, sender),
            peer.handle(),
            id,
            Arc::new(tokio::sync::Semaphore::new(1)),
        );
        let respond = async {
            let PeerRequest::GetCells { request, response } = requests.recv().await.unwrap() else {
                panic!("cell request")
            };
            assert_eq!(request.hashes, [hash]);
            assert_eq!(request.cell_mask.mask_at(0), Some(B128::repeat_byte(255)));
            response
                .send(Ok(reth_eth_wire_types::Cells {
                    hashes: vec![hash],
                    cells: vec![cells],
                    cell_mask: super::super::super::encode_cell_mask(mask).into(),
                }))
                .unwrap();
        };
        let (transaction, ()) =
            tokio::time::timeout(REQUEST_TIMEOUT, async { tokio::join!(fetch, respond) })
                .await
                .unwrap();
        if corrupt_cell || corrupt_proof {
            assert!(transaction.is_none());
        } else {
            let transaction = transaction.unwrap();
            assert_eq!(transaction.hash(), &hash);
            assert!(Arc::ptr_eq(transaction.dependency_evidence().unwrap(), &evidence));
            assert_eq!(transaction.blob_sidecar.maybe_sidecar().unwrap().as_eip7594(), Some(&full));
        }
    }

    fn session(id: u8) -> (NetworkEvent, mpsc::Receiver<PeerRequest>) {
        let peer = PeerId::repeat_byte(id);
        let (sender, receiver) = mpsc::channel(2);
        (
            NetworkEvent::ActivePeerSession {
                info: SessionInfo {
                    peer_id: peer,
                    remote_addr: "127.0.0.1:1".parse().unwrap(),
                    client_version: "test".into(),
                    capabilities: Arc::new(Capabilities::new(vec![Capability::eth_75()])),
                    status: Arc::new(Default::default()),
                    version: EthVersion::Eth75,
                    peer_kind: Default::default(),
                },
                messages: PeerRequestSender::new(peer, sender),
            },
            receiver,
        )
    }

    #[test_case(false; "serving")]
    #[test_case(true; "metadata_isolation")]
    #[tokio::test]
    async fn native_fetch_admits_then_serves_only_announced_hashes(false_claimant: bool) {
        let peer = PeerConfig::default().launch().await.unwrap();
        let pool = Pool::new(
            OkValidator::<EthPooledTransaction>::default().set_propagate_transactions(true),
            CoinbaseTipOrdering::default(),
            InMemoryBlobStore::default(),
            Default::default(),
        );
        let mut admission = DependencyAdmission::new(pool.clone());
        admission.permits = Arc::new(tokio::sync::Semaphore::new(2));
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(4);
        let (first, mut messages) = session(1);
        let (second, _second_messages) = session(2);
        events.send(first).unwrap();
        events.send(second).unwrap();
        let task = tokio::spawn(run(
            admission.clone(),
            peer.handle(),
            UnboundedReceiverStream::new(incoming),
            requests,
            0,
            vec![0],
        ));
        let (wrapper, _) = wrapper(false);
        let request = tokio::time::timeout(Duration::from_secs(5), async {
            let mut interval = tokio::time::interval(Duration::from_millis(10));
            loop {
                tokio::select! {
                    message = messages.recv() => break message.unwrap(),
                    _ = interval.tick() => sender.send(ProofWrapperEvent::Announcements { peer_id: PeerId::repeat_byte(1), msg: NewProofWrapperHashes(vec![wrapper.announcement()]) }).await.unwrap(),
                }
            }
        }).await.unwrap();
        let PeerRequest::GetProofWrappers { request, response } = request else {
            panic!("wrapper request")
        };
        assert!(!request.compact);
        assert_eq!(request.hashes, [wrapper.announcement.hash]);
        if false_claimant {
            let mut false_offer = wrapper.announcement();
            false_offer.metadata.sources[0] = Address::ZERO;
            sender
                .send(ProofWrapperEvent::Announcements {
                    peer_id: PeerId::repeat_byte(2),
                    msg: NewProofWrapperHashes(vec![false_offer]),
                })
                .await
                .unwrap();
        }
        response
            .send(Ok(ProofWrappers(vec![ProofWrapperResponse {
                hash: wrapper.announcement.hash,
                wrapper: wrapper.body.clone(),
            }])))
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut interval = tokio::time::interval(Duration::from_millis(1));
            while pool.get(&wrapper.manifest.hashes[0]).is_none() {
                interval.tick().await;
            }
        })
        .await
        .unwrap();
        for (id, expected) in [(1, 0), (2, usize::from(!false_claimant))] {
            let returned = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let (response, receiver) = oneshot::channel();
                    sender
                        .send(ProofWrapperEvent::GetWrappers {
                            peer_id: PeerId::repeat_byte(id),
                            request: GetProofWrappers {
                                compact: true,
                                hashes: vec![wrapper.announcement.hash, B256::ZERO],
                            },
                            response,
                        })
                        .await
                        .unwrap();
                    let returned = receiver.await.unwrap().unwrap();
                    if expected == 0 || !returned.0.is_empty() {
                        break returned
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(returned.0.len(), expected);
            if expected != 0 {
                assert_eq!(returned.0[0].wrapper, wrapper.body);
            }
        }
        assert!(admission.verified.lock().contains(&wrapper.announcement.hash));
        if !false_claimant {
            let (response, receiver) = oneshot::channel();
            sender
                .send(ProofWrapperEvent::GetManifests {
                    peer_id: PeerId::repeat_byte(2),
                    request: GetProofWrapperManifests(vec![wrapper.announcement.hash, B256::ZERO]),
                    response,
                })
                .await
                .unwrap();
            let returned = tokio::time::timeout(Duration::from_secs(5), receiver)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(
                returned,
                ProofWrapperManifests(vec![ProofWrapperManifest {
                    hash: wrapper.announcement.hash,
                    metadata: wrapper.manifest
                }])
            );
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[test]
    fn held_consensus_metadata_does_not_authenticate_pooled_size() {
        let (wrapper, _) = wrapper(false);
        let mut claim = wrapper.manifest.clone();
        claim.sizes[0] += 1;
        assert!(metadata_matches_held(&claim, &wrapper.manifest));
        claim.sources[0] = Address::ZERO;
        assert!(!metadata_matches_held(&claim, &wrapper.manifest));
    }

    #[test]
    fn cancelled_verification_does_not_cache_or_admit() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let pool = Pool::new(
                OkValidator::<EthPooledTransaction>::default(),
                CoinbaseTipOrdering::default(),
                InMemoryBlobStore::default(),
                Default::default(),
            );
            let mut admission = DependencyAdmission::new(pool.clone());
            admission.permits = Arc::new(tokio::sync::Semaphore::new(1));
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || wait.recv().unwrap());
            let (wrapper, _) = wrapper(false);
            let verifier = admission.clone();
            let raw = wrapper.body.as_bytes().clone();
            let attempt = tokio::spawn(async move { verifier.verify(raw).await });
            tokio::time::timeout(Duration::from_secs(5), async {
                while admission.permits.available_permits() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            attempt.abort();
            assert!(attempt.await.unwrap_err().is_cancelled());
            release.send(()).unwrap();
            blocker.await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while admission.permits.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(admission.verified.lock().is_empty());
            assert_eq!(pool.pool_size().total, 0);
        });
    }

    #[test]
    fn local_clock_activation_and_serving_budget() {
        assert_eq!(epoch(u64::MAX, &[0]), None);
        assert_eq!(epoch(0, &[0, 1, u64::MAX]), Some(1));
        let mut budget = ServingBudget::new();
        assert!(budget.available(PEER_SERVING_BYTES, PEER_SERVING_BYTES));
        budget.bytes += PEER_SERVING_BYTES;
        assert!(!budget.available(1, PEER_SERVING_BYTES));
        budget.reset = Instant::now() - Duration::from_secs(1);
        assert!(budget.available(1, PEER_SERVING_BYTES));
    }

    #[tokio::test]
    async fn one_announcer_at_a_time_and_empty_responses_retry() {
        let peer = PeerConfig::default().launch().await.unwrap();
        let admission = DependencyAdmission::new(reth_transaction_pool::test_utils::testing_pool());
        let (events, incoming) = mpsc::unbounded_channel();
        let (sender, requests) = mpsc::channel(4);
        let (first, mut first_messages) = session(1);
        let (second, mut second_messages) = session(2);
        events.send(first).unwrap();
        events.send(second).unwrap();
        let task = tokio::spawn(run(
            admission,
            peer.handle(),
            UnboundedReceiverStream::new(incoming),
            requests,
            0,
            vec![0],
        ));
        let offer = ProofWrapperAnnouncement {
            mode: ProofWrapperMode::Recursive,
            length: 1,
            hash: B256::repeat_byte(1),
            dependencies_hash: B256::ZERO,
            transactions_hash: B256::ZERO,
            metadata: ProofWrapperMetadata::default(),
        };
        let first = tokio::time::timeout(Duration::from_secs(5), async {
            let mut interval = tokio::time::interval(Duration::from_millis(10));
            loop {
                tokio::select! {
                    message = first_messages.recv() => break message.unwrap(),
                    _ = interval.tick() => sender.send(ProofWrapperEvent::Announcements { peer_id: PeerId::repeat_byte(1), msg: NewProofWrapperHashes(vec![offer.clone()]) }).await.unwrap(),
                }
            }
        }).await.unwrap();
        sender
            .send(ProofWrapperEvent::Announcements {
                peer_id: PeerId::repeat_byte(2),
                msg: NewProofWrapperHashes(vec![offer]),
            })
            .await
            .unwrap();
        assert!(tokio::time::timeout(GLOBAL_VERIFY_INTERVAL * 2, second_messages.recv())
            .await
            .is_err());
        let PeerRequest::GetProofWrappers { response, .. } = first else {
            panic!("wrapper request")
        };
        response.send(Ok(ProofWrappers::default())).unwrap();
        let second = tokio::time::timeout(Duration::from_secs(5), second_messages.recv())
            .await
            .unwrap()
            .unwrap();
        let PeerRequest::GetProofWrappers { response, .. } = second else {
            panic!("wrapper retry")
        };
        response.send(Ok(ProofWrappers::default())).unwrap();
        assert!(!first_messages.is_closed());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[test_case(false, false; "empty_response")]
    #[test_case(true, false; "full_session_queue")]
    #[test_case(false, true; "busy_verifier")]
    #[tokio::test]
    async fn transient_failures_retain_the_only_offer(full_queue: bool, busy_verifier: bool) {
        let peer = PeerConfig::default().launch().await.unwrap();
        let mut admission =
            DependencyAdmission::new(reth_transaction_pool::test_utils::testing_pool());
        admission.permits = Arc::new(tokio::sync::Semaphore::new(usize::from(!busy_verifier)));
        let (events, incoming) = mpsc::channel(1);
        let (sender, requests) = mpsc::channel(4);
        let (event, mut messages) = session(1);
        if full_queue {
            let NetworkEvent::ActivePeerSession { messages, .. } = &event else {
                panic!("active session")
            };
            for _ in 0..2 {
                let (response, _) = oneshot::channel();
                messages
                    .try_send(PeerRequest::GetDependencyProofs {
                        request: Default::default(),
                        response,
                    })
                    .unwrap();
            }
        }
        let (wrapper, _) = wrapper(false);
        tokio::time::pause();
        events.send(event).await.unwrap();
        let task = tokio::spawn(run(
            admission,
            peer.handle(),
            ReceiverStream::new(incoming),
            requests,
            0,
            vec![0],
        ));
        // Process the session before sending its sole announcement on the other channel.
        tokio::time::timeout(Duration::from_secs(1), async {
            while events.capacity() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        sender
            .send(ProofWrapperEvent::Announcements {
                peer_id: PeerId::repeat_byte(1),
                msg: NewProofWrapperHashes(vec![wrapper.announcement()]),
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while sender.capacity() != 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if full_queue {
            tokio::time::advance(GLOBAL_VERIFY_INTERVAL).await;
            tokio::task::yield_now().await;
            for _ in 0..2 {
                assert!(matches!(
                    messages.try_recv().unwrap(),
                    PeerRequest::GetDependencyProofs { .. }
                ));
            }
        } else {
            let first = tokio::time::timeout(Duration::from_secs(5), messages.recv())
                .await
                .unwrap()
                .unwrap();
            let PeerRequest::GetProofWrappers { response, .. } = first else {
                panic!("wrapper request")
            };
            let reply = if busy_verifier {
                ProofWrappers(vec![ProofWrapperResponse {
                    hash: wrapper.announcement.hash,
                    wrapper: wrapper.body.clone(),
                }])
            } else {
                ProofWrappers::default()
            };
            response.send(Ok(reply)).unwrap();
        }
        let retry =
            tokio::time::timeout(Duration::from_secs(5), messages.recv()).await.unwrap().unwrap();
        let PeerRequest::GetProofWrappers { request, response } = retry else {
            panic!("wrapper retry")
        };
        assert_eq!(request.hashes, [wrapper.announcement.hash]);
        response.send(Ok(ProofWrappers::default())).unwrap();
        assert!(!messages.is_closed());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
}
