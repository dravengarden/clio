//! Authenticated transport binds the tenant outside this envelope.
use crate::protocol::{PartitionIdentity, Resolution, TimeRange};
use base64::prelude::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum BatchTier {
    RawRelay,
    L1Summary,
    L2Episode,
    L3Alert,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PayloadEncoding {
    Json,
    ZstdJson,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceRange {
    pub stream_id: String,
    pub epoch: Option<String>,
    pub start_generation: u64,
    pub start_byte: u64,
    pub end_generation: u64,
    pub end_byte: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchEnvelopeV1 {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_range: Option<SourceRange>,
    pub v: u8,
    pub batch_id: String,
    pub node_id: String,
    pub tier: BatchTier,
    pub signal: String,
    pub created_ms: u64,
    pub from_ms: u64,
    pub to_ms: u64,
    pub payload_encoding: PayloadEncoding,
    pub payload_sha256: String,
    pub encoded_bytes: u64,
    pub decoded_bytes: u64,
    pub item_count: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchImportResponse {
    pub accepted: bool,
    pub deduplicated: bool,
    pub batch_id: String,
    pub payload_sha256: String,
    pub node_id: String,
    pub tenant_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub envelope: BatchEnvelopeV1,
    pub payload_b64: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayLeaseItem {
    pub batch_id: String,
    pub node_id: String,
    pub lease_id: u64,
    pub lease_expires_ms: u64,
    pub payload_sha256: String,
    pub envelope: BatchEnvelopeV1,
    pub payload_b64: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelayAckRequest {
    pub batch_id: String,
    pub node_id: String,
    pub lease_id: u64,
    pub payload_sha256: String,
}
#[must_use]
pub fn safe_id(s: &str) -> bool {
    (1..=96).contains(&s.len())
        && !s.starts_with('.')
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
#[must_use]
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
impl BatchEnvelopeV1 {
    #[must_use]
    pub fn content_id(&self) -> String {
        let base = digest(
            &serde_json::to_vec(&(
                self.v,
                &self.node_id,
                self.tier,
                &self.signal,
                self.from_ms,
                self.to_ms,
                self.payload_encoding,
                &self.payload_sha256,
                self.item_count,
            ))
            .expect("scalar metadata"),
        );
        match &self.source_range {
            None => base,
            Some(range) => digest(&serde_json::to_vec(&(base, range)).expect("source identity")),
        }
    }
    pub fn validate(&self, encoded: u64, decoded: u64) -> Result<(), &'static str> {
        if self.source_range.as_ref().is_some_and(|r| {
            !safe_id(&r.stream_id)
                || (r.start_generation, r.start_byte) >= (r.end_generation, r.end_byte)
                || r.epoch
                    .as_ref()
                    .is_some_and(|s| s.len() != 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
        }) || self.v != 1
            || ![&self.node_id, &self.signal, &self.batch_id]
                .iter()
                .all(|s| safe_id(s))
            || self.from_ms >= self.to_ms
            || self.item_count == 0
            || !(1..=encoded).contains(&self.encoded_bytes)
            || !(1..=decoded).contains(&self.decoded_bytes)
            || self.payload_sha256.len() != 64
            || !self
                .payload_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            || (self.payload_encoding == PayloadEncoding::Json
                && self.encoded_bytes != self.decoded_bytes)
        {
            return Err("invalid batch envelope");
        }
        Ok(())
    }
    #[must_use]
    pub fn partition(&self) -> PartitionIdentity {
        PartitionIdentity {
            node: self.node_id.clone(),
            signal: self.signal.clone(),
            range: TimeRange {
                from_ms: self.from_ms,
                to_ms: self.to_ms,
            },
            resolution: match self.tier {
                BatchTier::RawRelay => Resolution::L0,
                BatchTier::L1Summary => Resolution::L1,
                _ => Resolution::L2,
            },
        }
    }
}
impl Batch {
    pub fn verified_bytes(&self, encoded: u64, decoded: u64) -> Result<Vec<u8>, &'static str> {
        self.envelope.validate(encoded, decoded)?;
        if self.payload_b64.len() as u64
            != self.envelope.encoded_bytes.div_ceil(3).saturating_mul(4)
        {
            return Err("bad base64 length");
        }
        let bytes = BASE64_STANDARD
            .decode(&self.payload_b64)
            .map_err(|_| "bad base64")?;
        if bytes.len() as u64 != self.envelope.encoded_bytes
            || digest(&bytes) != self.envelope.payload_sha256
        {
            return Err("batch digest mismatch");
        }
        Ok(bytes)
    }
    #[must_use]
    pub fn seal(mut envelope: BatchEnvelopeV1, bytes: &[u8]) -> Self {
        envelope.payload_sha256 = digest(bytes);
        envelope.encoded_bytes = bytes.len() as u64;
        if envelope.payload_encoding == PayloadEncoding::Json {
            envelope.decoded_bytes = envelope.encoded_bytes;
        }
        envelope.batch_id = envelope.content_id();
        Self {
            envelope,
            payload_b64: BASE64_STANDARD.encode(bytes),
        }
    }
}
#[test]
fn batch_golden_vector() {
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("../../../../contracts/batch-envelope-v1.json")).unwrap();
    let e: BatchEnvelopeV1 = serde_json::from_value(schema["examples"][0].clone()).unwrap();
    let mut b = Batch::seal(e.clone(), b"{}");
    assert_eq!(b.envelope.batch_id, e.batch_id);
    assert_eq!(b.envelope.payload_sha256, e.payload_sha256);
    assert_eq!(b.verified_bytes(2, 2).unwrap(), b"{}");
    assert!(b.verified_bytes(2, 1).is_err());
    b.payload_b64 = "W10=".into();
    assert!(b.verified_bytes(2, 2).is_err());
    b.envelope.to_ms = b.envelope.from_ms;
    assert!(b.envelope.validate(2, 2).is_err());
}

#[must_use]
pub fn sha256_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
