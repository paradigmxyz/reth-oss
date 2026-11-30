//! EIP-8437 proof-wrapper announcements and retrieval over eth/75.

use alloc::vec::Vec;
use alloy_primitives::{Address, Bytes, Keccak256, B256, U256};
use alloy_rlp::{BufMut, Decodable, Encodable, Error, Header, RlpEncodableWrapper};

/// Hard limit on a complete canonical eth/75 wrapper, independent of fork validity limits.
pub const MAX_PROOF_WRAPPER_BYTES: usize = 1 << 21;
/// Maximum announcements in one eth/75 message.
pub const MAX_PROOF_WRAPPER_ANNOUNCEMENTS: usize = 64;
/// Maximum distinct hashes in a wrapper or manifest request.
pub const MAX_PROOF_WRAPPER_REQUESTS: usize = 32;
/// Fixed eth/75 threshold for inline direct-witness transaction metadata.
pub const MAX_INLINE_WRAPPER_TRANSACTIONS: usize = 17;

/// The supported EIP-8288 witness representations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum ProofWrapperMode {
    /// One witness per dependency.
    Direct,
    /// A recursive proof covering the dependencies.
    Recursive,
}

impl Encodable for ProofWrapperMode {
    fn encode(&self, out: &mut dyn BufMut) {
        u8::from(matches!(self, Self::Recursive)).encode(out);
    }

    fn length(&self) -> usize {
        1
    }
}

/// A canonical RLP fee list, retained encoded to avoid allocating 32 bytes per tiny wire integer.
///
/// Eth/75 permits any fee-list length. The transaction decoder enforces the active transaction
/// rules only after fetching the wrapper.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "Bytes", into = "Bytes"))]
pub struct ProofWrapperFees(Bytes);

impl ProofWrapperFees {
    /// Encodes a transaction's fee list without imposing a transport-level field count.
    pub fn new(fees: &[U256]) -> Self {
        let mut encoded = Vec::new();
        alloy_rlp::encode_list(fees, &mut encoded);
        Self(encoded.into())
    }

    /// Returns the validated, canonical list encoding for comparison with a held transaction.
    pub fn as_rlp(&self) -> &[u8] {
        &self.0
    }
}

impl Encodable for ProofWrapperFees {
    fn encode(&self, out: &mut dyn BufMut) {
        out.put_slice(&self.0);
    }

    fn length(&self) -> usize {
        self.0.len()
    }
}

impl Decodable for ProofWrapperFees {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let original = *buf;
        let mut fees = Header::decode_bytes(buf, true)?;
        if fees.len() > MAX_PROOF_WRAPPER_BYTES {
            return Err(Error::Custom("wrapper fee list exceeds complete wrapper limit"))
        }
        while !fees.is_empty() {
            // Validate integer bounds without constructing a 256-bit value for each fee.
            let fee = Header::decode_bytes(&mut fees, false)?;
            if fee.len() > 32 {
                return Err(Error::Overflow)
            }
            if fee.first() == Some(&0) {
                return Err(Error::LeadingZero)
            }
        }
        Ok(Self(Bytes::copy_from_slice(&original[..original.len() - buf.len()])))
    }
}

impl TryFrom<Bytes> for ProofWrapperFees {
    type Error = Error;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        alloy_rlp::decode_exact(bytes)
    }
}

impl From<ProofWrapperFees> for Bytes {
    fn from(fees: ProofWrapperFees) -> Self {
        fees.0
    }
}

/// Parallel transaction metadata lists in canonical consensus-hash order.
///
/// An empty value encodes as `[]`, not seven empty lists. Nonempty metadata describes every
/// transaction. Nonces are frame sequence numbers and do not establish account nonce gaps.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrapperMetadata {
    /// EIP-2718 type bytes.
    pub types: Bytes,
    /// Complete pooled encoding sizes.
    pub sizes: Vec<u64>,
    /// Consensus transaction hashes.
    pub hashes: Vec<B256>,
    /// Explicit transaction senders, rather than recovered signers.
    pub sources: Vec<Address>,
    /// Nonces or keyed-nonce sequence numbers.
    pub nonces: Vec<u64>,
    /// Canonical fee lists, whose lengths are not fixed by eth/75.
    pub fees: Vec<ProofWrapperFees>,
    /// Sums of frame execution and state gas limits.
    pub gas: Vec<u64>,
}

impl ProofWrapperMetadata {
    /// Whether this carries the empty inline-metadata marker.
    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }

    /// Hashes the concatenated consensus hashes without a temporary buffer.
    pub fn transactions_hash(&self) -> B256 {
        let mut hash = Keccak256::new();
        for transaction in &self.hashes {
            hash.update(transaction);
        }
        hash.finalize()
    }

    /// Checks arrival-time bounds and the announced transaction digest.
    ///
    /// This does not authenticate peer claims against transaction contents. Empty metadata is
    /// only permitted where the announcement's mode and transaction count allow its omission.
    pub fn validate(&self, wrapper_length: u64, transactions_hash: B256) -> alloy_rlp::Result<()> {
        let count = self.types.len();
        if count == 0 ||
            [
                self.sizes.len(),
                self.hashes.len(),
                self.sources.len(),
                self.nonces.len(),
                self.fees.len(),
                self.gas.len(),
            ]
            .into_iter()
            .any(|length| length != count) ||
            self.hashes.windows(2).any(|pair| pair[0] >= pair[1]) ||
            self.sizes.contains(&0)
        {
            return Err(Error::Custom("invalid proof wrapper metadata"))
        }
        let size = self.sizes.iter().try_fold(0u64, |total, size| total.checked_add(*size));
        if size.is_none_or(|size| size >= wrapper_length) ||
            self.transactions_hash() != transactions_hash
        {
            return Err(Error::Custom("invalid proof wrapper metadata"))
        }
        Ok(())
    }
}

impl Encodable for ProofWrapperMetadata {
    fn encode(&self, out: &mut dyn BufMut) {
        if self.is_empty() {
            Header { list: true, payload_length: 0 }.encode(out);
            return
        }
        let length = self.types.length() +
            self.sizes.length() +
            self.hashes.length() +
            self.sources.length() +
            self.nonces.length() +
            self.fees.length() +
            self.gas.length();
        Header { list: true, payload_length: length }.encode(out);
        self.types.encode(out);
        self.sizes.encode(out);
        self.hashes.encode(out);
        self.sources.encode(out);
        self.nonces.encode(out);
        self.fees.encode(out);
        self.gas.encode(out);
    }

    fn length(&self) -> usize {
        if self.is_empty() {
            return 1
        }
        Header {
            list: true,
            payload_length: self.types.length() +
                self.sizes.length() +
                self.hashes.length() +
                self.sources.length() +
                self.nonces.length() +
                self.fees.length() +
                self.gas.length(),
        }
        .length_with_payload()
    }
}

impl Decodable for ProofWrapperMetadata {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut fields = Header::decode_bytes(buf, true)?;
        if fields.is_empty() {
            return Ok(Self::default())
        }
        let types = Bytes::decode(&mut fields)?;
        if types.is_empty() {
            return Err(Error::Custom("empty proof wrapper metadata"))
        }
        // Each remaining list is bounded by the already-decoded type count, before allocation.
        let count = types.len();
        let metadata = Self {
            types,
            sizes: decode_sized_list(&mut fields, count)?,
            hashes: decode_sized_list(&mut fields, count)?,
            sources: decode_sized_list(&mut fields, count)?,
            nonces: decode_sized_list(&mut fields, count)?,
            fees: decode_sized_list(&mut fields, count)?,
            gas: decode_sized_list(&mut fields, count)?,
        };
        if !fields.is_empty() {
            return Err(Error::Custom("invalid proof wrapper metadata"))
        }
        Ok(metadata)
    }
}

/// One held wrapper offered by a peer. Claims are scoped to the announcing connection.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrapperAnnouncement {
    /// Supported witness mode.
    pub mode: ProofWrapperMode,
    /// Complete canonical wrapper size, including transactions omitted by compact transport.
    pub length: u64,
    /// Keccak-256 of the complete canonical wrapper.
    pub hash: B256,
    /// Keccak-256 of the concatenated 96-byte dependency entries.
    pub dependencies_hash: B256,
    /// Keccak-256 of the concatenated consensus transaction hashes.
    pub transactions_hash: B256,
    /// Inline metadata for direct wrappers with at most 17 transactions, otherwise empty.
    pub metadata: ProofWrapperMetadata,
}

impl Encodable for ProofWrapperAnnouncement {
    fn encode(&self, out: &mut dyn BufMut) {
        Header {
            list: true,
            payload_length: self.mode.length() +
                self.length.length() +
                self.hash.length() +
                self.dependencies_hash.length() +
                self.transactions_hash.length() +
                self.metadata.length(),
        }
        .encode(out);
        self.mode.encode(out);
        self.length.encode(out);
        self.hash.encode(out);
        self.dependencies_hash.encode(out);
        self.transactions_hash.encode(out);
        self.metadata.encode(out);
    }

    fn length(&self) -> usize {
        Header {
            list: true,
            payload_length: self.mode.length() +
                self.length.length() +
                self.hash.length() +
                self.dependencies_hash.length() +
                self.transactions_hash.length() +
                self.metadata.length(),
        }
        .length_with_payload()
    }
}

/// Up to 64 ascending wrapper announcements. Unsupported modes are ignored on decoding.
#[derive(Clone, Debug, Default, PartialEq, Eq, RlpEncodableWrapper)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NewProofWrapperHashes(pub Vec<ProofWrapperAnnouncement>);

impl Decodable for NewProofWrapperHashes {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut entries = Header::decode_bytes(buf, true)?;
        let mut announcements = Vec::new();
        let mut previous = None;
        let mut count = 0;
        while !entries.is_empty() {
            if count == MAX_PROOF_WRAPPER_ANNOUNCEMENTS {
                return Err(Error::Custom("too many proof wrapper announcements"))
            }
            count += 1;
            let mut fields = Header::decode_bytes(&mut entries, true)?;
            let mode = decode_mode(&mut fields)?;
            let length = u64::decode(&mut fields)?;
            let hash = B256::decode(&mut fields)?;
            let dependencies_hash = B256::decode(&mut fields)?;
            let transactions_hash = B256::decode(&mut fields)?;
            if length == 0 ||
                length > MAX_PROOF_WRAPPER_BYTES as u64 ||
                previous.is_some_and(|previous| previous >= hash)
            {
                return Err(Error::Custom("invalid proof wrapper announcement"))
            }
            previous = Some(hash);
            let Some(mode) = mode else {
                skip_canonical_item(&mut fields)?;
                if !fields.is_empty() {
                    return Err(Error::UnexpectedLength)
                }
                continue
            };
            // Reject forbidden inline metadata before allocating its parallel lists. Manifests
            // deliberately have no transaction-count threshold, so their decoder is shared.
            let mut metadata_buf = fields;
            let mut metadata_fields = Header::decode_bytes(&mut metadata_buf, true)?;
            if !metadata_fields.is_empty() {
                let types = Header::decode_bytes(&mut metadata_fields, false)?;
                if mode != ProofWrapperMode::Direct || types.len() > MAX_INLINE_WRAPPER_TRANSACTIONS
                {
                    return Err(Error::Custom("unexpected inline wrapper metadata"))
                }
            }
            let metadata = ProofWrapperMetadata::decode(&mut fields)?;
            if !fields.is_empty() {
                return Err(Error::UnexpectedLength)
            }
            if !metadata.is_empty() {
                metadata.validate(length, transactions_hash)?;
            }
            announcements.push(ProofWrapperAnnouncement {
                mode,
                length,
                hash,
                dependencies_hash,
                transactions_hash,
                metadata,
            });
        }
        if count == 0 {
            return Err(Error::Custom("empty proof wrapper announcements"))
        }
        Ok(Self(announcements))
    }
}

/// Requests complete or optionally compact wrappers. `RequestPair` supplies the request ID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GetProofWrappers {
    /// Whether the responder may replace encodings it previously sent with encoding hashes.
    pub compact: bool,
    /// One to 32 distinct hashes, in response order.
    pub hashes: Vec<B256>,
}

impl GetProofWrappers {
    /// Checks the nonempty, bounded, distinct request hashes before sending.
    pub fn validate(&self) -> alloy_rlp::Result<()> {
        validate_request_hashes(&self.hashes)
    }
}

impl Encodable for GetProofWrappers {
    fn encode(&self, out: &mut dyn BufMut) {
        self.compact.encode(out);
        self.hashes.encode(out);
    }

    fn length(&self) -> usize {
        self.compact.length() + self.hashes.length()
    }
}

impl Decodable for GetProofWrappers {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        Ok(Self { compact: bool::decode(buf)?, hashes: decode_request_hashes(buf)? })
    }
}

/// Requests the complete manifests of previously announced wrappers.
#[derive(Clone, Debug, Default, PartialEq, Eq, RlpEncodableWrapper)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GetProofWrapperManifests(pub Vec<B256>);

impl GetProofWrapperManifests {
    /// Checks the nonempty, bounded, distinct request hashes before sending.
    pub fn validate(&self) -> alloy_rlp::Result<()> {
        validate_request_hashes(&self.0)
    }
}

impl Decodable for GetProofWrapperManifests {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        decode_request_hashes(buf).map(Self)
    }
}

/// One canonical wrapper, embedded as an RLP item rather than an enclosing byte string.
///
/// The network decoder checks the outer bound. Contents must be inspected and authenticated
/// against the serving peer's announcement before cryptographic validation or use.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(try_from = "Bytes", into = "Bytes"))]
pub struct EncodedProofWrapper(Bytes);

impl EncodedProofWrapper {
    /// Checks the complete wrapper's outer framing and fixed transport byte limit.
    pub fn new(bytes: Bytes) -> alloy_rlp::Result<Self> {
        let mut buf = bytes.as_ref();
        Header::decode_bytes(&mut buf, true)?;
        if bytes.len() > MAX_PROOF_WRAPPER_BYTES || !buf.is_empty() {
            return Err(Error::Custom("invalid proof wrapper length"))
        }
        Ok(Self(bytes))
    }

    /// Returns the complete embedded RLP encoding.
    pub const fn as_bytes(&self) -> &Bytes {
        &self.0
    }

    /// Checks canonical full-wrapper structure, before transaction or proof validation.
    ///
    /// Hash references are rejected: callers using full requests must never accept them.
    /// Dependency schemes and active fork limits are intentionally left to proof validation.
    pub fn inspect(&self) -> alloy_rlp::Result<ProofWrapperData<'_>> {
        let mut fields = Header::decode_bytes(&mut self.0.as_ref(), true)?;
        let mut encoded_transactions = Header::decode_bytes(&mut fields, true)?;
        let mut transactions = Vec::new();
        while !encoded_transactions.is_empty() {
            let transaction = Header::decode_bytes(&mut encoded_transactions, false)?;
            if transaction.is_empty() {
                return Err(Error::Custom("empty wrapper transaction"))
            }
            transactions.push(transaction);
        }
        if transactions.is_empty() {
            return Err(Error::Custom("empty wrapper transactions"))
        }
        let mode =
            decode_mode(&mut fields)?.ok_or(Error::Custom("unsupported proof wrapper mode"))?;
        let mut content = Header::decode_bytes(&mut fields, true)?;
        if !fields.is_empty() {
            return Err(Error::UnexpectedLength)
        }
        let mut dependencies = Header::decode_bytes(&mut content, true)?;
        let mut previous = None;
        let mut count = 0;
        let mut dependencies_hash = Keccak256::new();
        while !dependencies.is_empty() {
            let dependency = Header::decode_bytes(&mut dependencies, false)?;
            if dependency.len() != 96 || previous.is_some_and(|previous| previous >= dependency) {
                return Err(Error::Custom("invalid wrapper dependency ordering or length"))
            }
            dependencies_hash.update(dependency);
            previous = Some(dependency);
            count += 1;
        }
        if count == 0 {
            return Err(Error::Custom("empty wrapper dependencies"))
        }
        match mode {
            ProofWrapperMode::Direct => {
                let mut witnesses = Header::decode_bytes(&mut content, true)?;
                let mut witness_count = 0;
                while !witnesses.is_empty() {
                    Header::decode_bytes(&mut witnesses, false)?;
                    witness_count += 1;
                }
                if count != witness_count {
                    return Err(Error::Custom("wrapper witness count mismatch"))
                }
            }
            ProofWrapperMode::Recursive => {
                if Header::decode_bytes(&mut content, false)?.is_empty() {
                    return Err(Error::Custom("empty recursive wrapper proof"))
                }
            }
        }
        if !content.is_empty() {
            return Err(Error::UnexpectedLength)
        }
        Ok(ProofWrapperData { transactions, mode, dependencies_hash: dependencies_hash.finalize() })
    }
}

impl Encodable for EncodedProofWrapper {
    fn encode(&self, out: &mut dyn BufMut) {
        out.put_slice(&self.0);
    }

    fn length(&self) -> usize {
        self.0.len()
    }
}

impl Decodable for EncodedProofWrapper {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let original = *buf;
        Header::decode_bytes(buf, true)?;
        let length = original.len() - buf.len();
        if length > MAX_PROOF_WRAPPER_BYTES {
            return Err(Error::Custom("proof wrapper too large"))
        }
        Ok(Self(Bytes::copy_from_slice(&original[..length])))
    }
}

impl TryFrom<Bytes> for EncodedProofWrapper {
    type Error = Error;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        Self::new(bytes)
    }
}

impl From<EncodedProofWrapper> for Bytes {
    fn from(wrapper: EncodedProofWrapper) -> Self {
        wrapper.0
    }
}

/// Borrowed transport inspection, which establishes structure rather than proof validity.
#[derive(Debug)]
pub struct ProofWrapperData<'a> {
    /// Complete pooled transaction encodings, whose hashes and ordering remain to be checked.
    pub transactions: Vec<&'a [u8]>,
    /// Supported witness representation.
    pub mode: ProofWrapperMode,
    /// Digest over canonical dependency encodings, independent of the proof's circuit digest.
    pub dependencies_hash: B256,
}

/// A returned wrapper paired with its canonical hash.
#[derive(Clone, Debug, PartialEq, Eq, alloy_rlp::RlpEncodable, alloy_rlp::RlpDecodable)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrapperResponse {
    /// Hash of the complete canonical wrapper.
    pub hash: B256,
    /// Embedded wrapper item.
    pub wrapper: EncodedProofWrapper,
}

/// Returned wrappers in request order, with omissions and an empty response permitted.
#[derive(Clone, Debug, Default, PartialEq, Eq, RlpEncodableWrapper)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrappers(pub Vec<ProofWrapperResponse>);

impl ProofWrappers {
    /// Rejects unsolicited, duplicate, or reordered entries before any proof is consumed.
    pub fn validate_response(&self, requested: &[B256]) -> alloy_rlp::Result<()> {
        validate_response_order(self.0.iter().map(|entry| entry.hash), requested)
    }
}

impl Decodable for ProofWrappers {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        decode_bounded_list(buf, MAX_PROOF_WRAPPER_REQUESTS).map(Self)
    }
}

/// One complete manifest, paired with its wrapper's canonical hash.
#[derive(Clone, Debug, PartialEq, Eq, alloy_rlp::RlpEncodable, alloy_rlp::RlpDecodable)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrapperManifest {
    /// Canonical wrapper hash.
    pub hash: B256,
    /// Metadata for every transaction, independent of the witness mode and transaction count.
    pub metadata: ProofWrapperMetadata,
}

/// Complete manifests in request order, with omissions permitted.
#[derive(Clone, Debug, Default, PartialEq, Eq, RlpEncodableWrapper)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ProofWrapperManifests(pub Vec<ProofWrapperManifest>);

impl ProofWrapperManifests {
    /// Checks response matching. Callers must also check each manifest against its announcement.
    pub fn validate_response(&self, requested: &[B256]) -> alloy_rlp::Result<()> {
        validate_response_order(self.0.iter().map(|entry| entry.hash), requested)
    }
}

impl Decodable for ProofWrapperManifests {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let manifests =
            decode_bounded_list::<ProofWrapperManifest>(buf, MAX_PROOF_WRAPPER_REQUESTS)?;
        if manifests.iter().any(|manifest| manifest.metadata.is_empty()) {
            return Err(Error::Custom("empty proof wrapper manifest"))
        }
        Ok(Self(manifests))
    }
}

fn decode_mode(buf: &mut &[u8]) -> alloy_rlp::Result<Option<ProofWrapperMode>> {
    let mode = Header::decode_bytes(buf, false)?;
    if mode.first() == Some(&0) {
        return Err(Error::LeadingZero)
    }
    Ok(match mode {
        [] => Some(ProofWrapperMode::Direct),
        [1] => Some(ProofWrapperMode::Recursive),
        _ => None,
    })
}

fn decode_bounded_list<T: Decodable>(buf: &mut &[u8], limit: usize) -> alloy_rlp::Result<Vec<T>> {
    let mut payload = Header::decode_bytes(buf, true)?;
    let mut values = Vec::new();
    while !payload.is_empty() {
        if values.len() == limit {
            return Err(Error::Custom("too many proof wrapper items"))
        }
        values.push(T::decode(&mut payload)?);
    }
    Ok(values)
}

fn decode_request_hashes(buf: &mut &[u8]) -> alloy_rlp::Result<Vec<B256>> {
    let hashes = decode_bounded_list(buf, MAX_PROOF_WRAPPER_REQUESTS)?;
    validate_request_hashes(&hashes)?;
    Ok(hashes)
}

fn validate_request_hashes(hashes: &[B256]) -> alloy_rlp::Result<()> {
    if hashes.is_empty() ||
        hashes.len() > MAX_PROOF_WRAPPER_REQUESTS ||
        hashes.iter().enumerate().any(|(index, hash)| hashes[..index].contains(hash))
    {
        return Err(Error::Custom("invalid proof wrapper request hashes"))
    }
    Ok(())
}

fn decode_sized_list<T: Decodable>(buf: &mut &[u8], count: usize) -> alloy_rlp::Result<Vec<T>> {
    let values = decode_bounded_list(buf, count)?;
    if values.len() != count {
        return Err(Error::Custom("uneven proof wrapper metadata"))
    }
    Ok(values)
}

fn validate_response_order(
    hashes: impl Iterator<Item = B256>,
    requested: &[B256],
) -> alloy_rlp::Result<()> {
    let mut remaining = requested;
    for hash in hashes {
        let Some(index) = remaining.iter().position(|requested| *requested == hash) else {
            return Err(Error::Custom("unexpected or reordered proof wrapper response"))
        };
        remaining = &remaining[index + 1..];
    }
    Ok(())
}

fn skip_canonical_item(buf: &mut &[u8]) -> alloy_rlp::Result<()> {
    let header = Header::decode(buf)?;
    let (mut items, rest) = buf.split_at(header.payload_length);
    *buf = rest;
    if !header.list {
        return Ok(())
    }
    // Iterative traversal accepts opaque modes without an arbitrary nesting limit or stack
    // recursion. Only nonempty sibling tails consume space, bounded by the encoded packet.
    let mut siblings = Vec::new();
    loop {
        if items.is_empty() {
            let Some(next) = siblings.pop() else { break };
            items = next;
            continue
        }
        let header = Header::decode(&mut items)?;
        let (item, rest) = items.split_at(header.payload_length);
        if header.list && !item.is_empty() {
            if !rest.is_empty() {
                siblings.push(rest);
            }
            items = item;
        } else {
            items = rest;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        message::{MessageError, ProtocolMessage, RequestPair},
        EthMessage, EthNetworkPrimitives, EthVersion,
    };
    use alloy_primitives::{hex, keccak256};

    fn fixture() -> serde_json::Value {
        // Official EIP-8437 synthetic encoding vectors; these do not establish proof validity.
        serde_json::from_str(include_str!("../testdata/eip8437/wrapper-vectors.json")).unwrap()
    }

    fn bytes(value: &serde_json::Value, field: &str) -> Vec<u8> {
        hex::decode(value[field].as_str().unwrap()).unwrap()
    }

    fn list(payload: &[u8]) -> Vec<u8> {
        let mut encoded = Vec::new();
        Header { list: true, payload_length: payload.len() }.encode(&mut encoded);
        encoded.extend_from_slice(payload);
        encoded
    }

    #[test]
    fn official_wrapper_vectors() {
        let fixture = fixture();
        for mode in ["mode0", "mode1"] {
            let vector = &fixture[mode];
            let body = bytes(vector, "body");
            let wrapper = EncodedProofWrapper::new(body.clone().into()).unwrap();
            let inspected = wrapper.inspect().unwrap();
            assert_eq!(
                inspected.dependencies_hash,
                vector["deps_hash"].as_str().unwrap().parse::<B256>().unwrap()
            );
            assert_eq!(
                keccak256(&body),
                vector["content_hash"].as_str().unwrap().parse::<B256>().unwrap()
            );
            let metadata: ProofWrapperMetadata =
                alloy_rlp::decode_exact(bytes(vector, "transaction_metadata_rlp")).unwrap();
            metadata.validate(body.len() as u64, metadata.transactions_hash()).unwrap();
            assert_eq!(
                metadata.sizes,
                inspected.transactions.iter().map(|tx| tx.len() as u64).collect::<Vec<_>>()
            );
            let announcements: NewProofWrapperHashes =
                alloy_rlp::decode_exact(list(&bytes(vector, "announcement_rlp"))).unwrap();
            assert_eq!(announcements.0.len(), 1);
            let response: RequestPair<ProofWrappers> =
                alloy_rlp::decode_exact(bytes(vector, "response_rlp")).unwrap();
            response.message.validate_response(&[announcements.0[0].hash]).unwrap();
            assert_eq!(response.message.0[0].wrapper, wrapper);
            assert_eq!(alloy_rlp::encode(&response), bytes(vector, "response_rlp"));
            let manifests: RequestPair<ProofWrapperManifests> =
                alloy_rlp::decode_exact(bytes(vector, "manifest_response_rlp")).unwrap();
            assert_eq!(manifests.message.0[0].metadata, metadata);
            let request: RequestPair<GetProofWrappers> =
                alloy_rlp::decode_exact(bytes(vector, "full_request_rlp")).unwrap();
            assert!(!request.message.compact);
            assert_eq!(alloy_rlp::encode(&request), bytes(vector, "full_request_rlp"));
            let compact: RequestPair<GetProofWrappers> =
                alloy_rlp::decode_exact(bytes(vector, "compact_request_rlp")).unwrap();
            assert!(compact.message.compact);
            let compact_response: RequestPair<ProofWrappers> =
                alloy_rlp::decode_exact(bytes(vector, "compact_response_rlp")).unwrap();
            assert_eq!(
                compact_response.message.0[0].wrapper.inspect().unwrap_err(),
                Error::UnexpectedList
            );
        }
    }

    #[test]
    fn announcement_limits_and_unknown_wide_modes() {
        let fixture: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../testdata/eip8437/announcement-vectors.json"))
                .unwrap();
        for vector in fixture {
            let entry = bytes(&vector, "announcement_rlp");
            let decoded: NewProofWrapperHashes = alloy_rlp::decode_exact(list(&entry)).unwrap();
            assert_eq!(decoded.0[0].length, vector["size"].as_u64().unwrap());
            assert_eq!(alloy_rlp::encode(&decoded), list(&entry));
            // An arbitrarily wide canonical integer is an unsupported mode, not u8 overflow.
            let mut fields = Header::decode_bytes(&mut entry.as_slice(), true).unwrap();
            decode_mode(&mut fields).unwrap();
            let mut unsupported = alloy_rlp::encode(Bytes::from(vec![1; 40]));
            unsupported.extend_from_slice(fields);
            let decoded: NewProofWrapperHashes =
                alloy_rlp::decode_exact(list(&list(&unsupported))).unwrap();
            assert!(decoded.0.is_empty());
        }
        assert_eq!(
            alloy_rlp::decode_exact::<NewProofWrapperHashes>([0xc0]),
            Err(Error::Custom("empty proof wrapper announcements"))
        );
    }

    #[test]
    fn requests_and_response_order() {
        let hashes = (0..32).map(B256::repeat_byte).collect::<Vec<_>>();
        let request = GetProofWrapperManifests(hashes.clone());
        assert_eq!(
            alloy_rlp::decode_exact::<GetProofWrapperManifests>(alloy_rlp::encode(&request))
                .unwrap(),
            request
        );
        let mut excess = hashes.clone();
        excess.push(B256::repeat_byte(32));
        assert_eq!(
            alloy_rlp::decode_exact::<GetProofWrapperManifests>(alloy_rlp::encode(&excess)),
            Err(Error::Custom("too many proof wrapper items"))
        );
        assert_eq!(validate_response_order([hashes[1], hashes[4]].into_iter(), &hashes), Ok(()));
        for bad in [[hashes[1], hashes[1]], [hashes[4], hashes[1]]] {
            assert_eq!(
                validate_response_order(bad.into_iter(), &hashes),
                Err(Error::Custom("unexpected or reordered proof wrapper response"))
            );
        }
        assert_eq!(
            alloy_rlp::decode_exact::<GetProofWrapperManifests>(alloy_rlp::encode(vec![
                hashes[0];
                2
            ])),
            Err(Error::Custom("invalid proof wrapper request hashes"))
        );
    }

    #[test]
    fn variable_fee_counts_and_wire_integer_bounds() {
        for count in [0, 1, 2, 3, 1000] {
            let fees = ProofWrapperFees::new(&vec![U256::MAX; count]);
            assert_eq!(
                alloy_rlp::decode_exact::<ProofWrapperFees>(alloy_rlp::encode(&fees)).unwrap(),
                fees
            );
        }
        let oversized = list(&alloy_rlp::encode(Bytes::from(vec![1; 33])));
        assert_eq!(alloy_rlp::decode_exact::<ProofWrapperFees>(oversized), Err(Error::Overflow));
    }

    #[test]
    fn wrapper_packets_reject_trailing_bytes() {
        let request = GetProofWrappers { compact: false, hashes: vec![B256::ZERO] };
        for message in [
            EthMessage::<EthNetworkPrimitives>::NewProofWrapperHashes(NewProofWrapperHashes(vec![
                ProofWrapperAnnouncement {
                    mode: ProofWrapperMode::Recursive,
                    length: 1,
                    hash: B256::ZERO,
                    dependencies_hash: B256::ZERO,
                    transactions_hash: B256::ZERO,
                    metadata: ProofWrapperMetadata::default(),
                },
            ])),
            EthMessage::<EthNetworkPrimitives>::GetProofWrappers(RequestPair {
                request_id: 1,
                message: request,
            }),
            EthMessage::ProofWrappers(RequestPair {
                request_id: 1,
                message: ProofWrappers::default(),
            }),
            EthMessage::GetProofWrapperManifests(RequestPair {
                request_id: 1,
                message: GetProofWrapperManifests(vec![B256::ZERO]),
            }),
            EthMessage::ProofWrapperManifests(RequestPair {
                request_id: 1,
                message: ProofWrapperManifests::default(),
            }),
        ] {
            let mut packet = alloy_rlp::encode(ProtocolMessage::from(message));
            packet.push(0xc0);
            assert!(matches!(
                ProtocolMessage::<EthNetworkPrimitives>::decode_message(
                    EthVersion::Eth75,
                    &mut packet.as_slice()
                ),
                Err(MessageError::RlpError(Error::UnexpectedLength))
            ));
        }
    }

    #[test]
    fn announcement_count_order_and_complete_wrapper_boundary() {
        let entries = (0..64)
            .map(|index| ProofWrapperAnnouncement {
                mode: ProofWrapperMode::Recursive,
                length: MAX_PROOF_WRAPPER_BYTES as u64,
                hash: B256::repeat_byte(index),
                dependencies_hash: B256::ZERO,
                transactions_hash: B256::ZERO,
                metadata: ProofWrapperMetadata::default(),
            })
            .collect::<Vec<_>>();
        let encoded = alloy_rlp::encode(NewProofWrapperHashes(entries.clone()));
        assert_eq!(alloy_rlp::decode_exact::<NewProofWrapperHashes>(&encoded).unwrap().0, entries);
        let mut excess = entries.clone();
        excess.push(ProofWrapperAnnouncement { hash: B256::repeat_byte(64), ..entries[0].clone() });
        assert_eq!(
            alloy_rlp::decode_exact::<NewProofWrapperHashes>(alloy_rlp::encode(
                NewProofWrapperHashes(excess)
            )),
            Err(Error::Custom("too many proof wrapper announcements"))
        );
        let mut repeated = entries;
        repeated[1] = repeated[0].clone();
        assert_eq!(
            alloy_rlp::decode_exact::<NewProofWrapperHashes>(alloy_rlp::encode(
                NewProofWrapperHashes(repeated)
            )),
            Err(Error::Custom("invalid proof wrapper announcement"))
        );
        // Exercise the outer transport cap independently of content/proof validity.
        for size in [MAX_PROOF_WRAPPER_BYTES, MAX_PROOF_WRAPPER_BYTES + 1] {
            let mut body = Vec::new();
            Header { list: true, payload_length: size - 4 }.encode(&mut body);
            body.resize(size, 0x80);
            let result = EncodedProofWrapper::new(body.into());
            if size == MAX_PROOF_WRAPPER_BYTES {
                let response = RequestPair {
                    request_id: 1,
                    message: ProofWrappers(vec![ProofWrapperResponse {
                        hash: B256::ZERO,
                        wrapper: result.unwrap(),
                    }]),
                };
                let encoded = alloy_rlp::encode(&response);
                assert!(encoded.len() > MAX_PROOF_WRAPPER_BYTES);
                assert_eq!(
                    alloy_rlp::decode_exact::<RequestPair<ProofWrappers>>(encoded).unwrap(),
                    response
                );
            } else {
                assert_eq!(result, Err(Error::Custom("invalid proof wrapper length")));
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn untrusted_rlp_does_not_panic(input in proptest::collection::vec(proptest::arbitrary::any::<u8>(), 0..4096)) {
            let _ = alloy_rlp::decode_exact::<NewProofWrapperHashes>(&input);
            let _ = alloy_rlp::decode_exact::<GetProofWrappers>(&input);
            let _ = alloy_rlp::decode_exact::<ProofWrappers>(&input);
            let _ = alloy_rlp::decode_exact::<ProofWrapperManifests>(&input);
            if let Ok(wrapper) = EncodedProofWrapper::new(input.into()) { let _ = wrapper.inspect(); }
        }
    }
}
