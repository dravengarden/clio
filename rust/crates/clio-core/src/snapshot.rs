//! Reproducible read frontiers. A frontier names the exact committed data a
//! query observed, so a replay is either `reproducible` or `snapshot_expired`.
//!
//! Zero filesystem or network I/O. Frontiers arrive from callers: every range
//! is checked arithmetically and is never expanded into individual generations.

use crate::assertion::decimal;
use crate::diagnostics::Sha256Digest;
use crate::protocol::{OperationV1, QueryV1, canonical_jcs_json};
use crate::{ValidationError, batch::safe_id};
use serde::{Deserialize, Serialize};

pub const SNAPSHOT_VERSION: u8 = 1;
/// Hard serialized ceiling. A frontier above it is refused, never truncated.
pub const MAX_SNAPSHOT_FRONTIER_BYTES: usize = 32_768;
pub const MAX_SNAPSHOT_TARGETS: usize = 64;
pub const MAX_SNAPSHOT_STREAMS: usize = 256;
pub const MAX_GENERATION_RANGES: usize = 64;
pub const MAX_SNAPSHOT_PINS: usize = 64;
pub const MAX_PINNED_ARTIFACTS: usize = 64;

pub const SNAPSHOT_TOO_LARGE: &str = "snapshot_too_large";
pub const UNSUPPORTED_SNAPSHOT_OPERATION: &str = "unsupported_snapshot_operation";
pub const SEMANTIC_HASH_MISMATCH: &str = "semantic_hash_mismatch";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotStatus {
    Reproducible,
    SnapshotExpired,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotFrontierV1 {
    pub v: u8,
    pub snapshot_id: String,
    pub created_ms: u64,
    pub as_of_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pin_ids: Vec<String>,
    pub targets: Vec<TargetFrontierV1>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetFrontierV1 {
    pub target_id: String,
    /// Canonical store identity (`<data_dir>/node-id`), never a target alias.
    pub node_id: String,
    pub streams: Vec<StreamFrontierV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assertions: Option<AssertionFrontierV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifacts: Option<ArtifactFrontierV1>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamFrontierV1 {
    /// `<kind>/<stream_slug>`.
    pub stream_id: String,
    /// Sorted, disjoint, closed inclusive intervals of captured generations.
    pub generation_ranges: Vec<(u64, u64)>,
    /// Inclusive end of the last captured interval, or `0` when none.
    pub max_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ordinal: Option<String>,
    /// Epoch marker owning `(max_generation, max_ordinal)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ordinal_epoch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pruned_through_ms: Option<u64>,
    #[serde(default)]
    pub legacy: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssertionFrontierV1 {
    pub manifest_generation: u64,
    pub manifest_sha256: String,
    pub last_recorded_ns: String,
    pub pruned_through_ns: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactFrontierV1 {
    pub manifest_generation: u64,
    pub manifest_sha256: String,
    pub domain_key_fingerprint: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pinned_artifact_ids: Vec<String>,
}

const fn invalid() -> ValidationError {
    ValidationError::InvalidFormat("invalid_argument")
}
const fn too_large() -> ValidationError {
    ValidationError::InvalidFormat(SNAPSHOT_TOO_LARGE)
}
fn lower_hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn bounded(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control)
}
fn sorted_unique<T: Ord>(mut items: impl Iterator<Item = T>) -> bool {
    let Some(mut prev) = items.next() else {
        return true;
    };
    items.all(|next| {
        let ok = prev < next;
        prev = next;
        ok
    })
}
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

impl StreamFrontierV1 {
    /// Compress sorted unique generations into closed intervals.
    #[must_use]
    pub fn ranges(generations: &[u64]) -> Vec<(u64, u64)> {
        let mut out: Vec<(u64, u64)> = Vec::new();
        for &g in generations {
            match out.last_mut() {
                Some(last) if last.1.checked_add(1) == Some(g) => last.1 = g,
                _ => out.push((g, g)),
            }
        }
        out
    }
    #[must_use]
    pub fn contains(&self, generation: u64) -> bool {
        self.generation_ranges
            .iter()
            .any(|(a, b)| (*a..=*b).contains(&generation))
    }
    /// Number of captured generations, saturating on hostile widths.
    #[must_use]
    pub fn generation_count(&self) -> u64 {
        self.generation_ranges.iter().fold(0, |n, (a, b)| {
            n.saturating_add(b.saturating_sub(*a).saturating_add(1))
        })
    }
    /// Inclusive record cutoff within `max_generation`.
    #[must_use]
    pub fn ordinal(&self) -> Option<u64> {
        self.max_ordinal.as_deref().and_then(decimal)
    }
    fn validate(&self) -> Result<(), ValidationError> {
        let r = &self.generation_ranges;
        if r.len() > MAX_GENERATION_RANGES {
            return Err(too_large());
        }
        let slug = self
            .stream_id
            .split_once('/')
            .filter(|(kind, _)| matches!(*kind, "logs" | "traces"))
            .map(|(_, slug)| slug)
            .ok_or_else(invalid)?;
        let tail = match (&self.max_ordinal, &self.max_ordinal_epoch) {
            (Some(o), Some(e)) => decimal(o).is_some() && lower_hex(e, 32),
            (None, None) => r.is_empty() || self.legacy,
            (Some(o), None) => self.legacy && decimal(o).is_some(),
            (None, Some(_)) => false,
        };
        if !bounded(slug, 255)
            || slug.contains(['/', '\\'])
            || matches!(slug, "." | "..")
            || r.iter().any(|(a, b)| a > b)
            || r.windows(2).any(|w| w[0].1 >= w[1].0)
            || self.max_generation != r.last().map_or(0, |x| x.1)
            || r.is_empty() && self.max_ordinal.is_some()
            || !tail
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl TargetFrontierV1 {
    fn validate(&self) -> Result<(), ValidationError> {
        if self.streams.len() > MAX_SNAPSHOT_STREAMS {
            return Err(too_large());
        }
        if !bounded(&self.target_id, 128)
            || !bounded(&self.node_id, 512)
            || !sorted_unique(self.streams.iter().map(|s| &s.stream_id))
        {
            return Err(invalid());
        }
        self.streams
            .iter()
            .try_for_each(StreamFrontierV1::validate)?;
        if self.assertions.as_ref().is_some_and(|a| {
            !lower_hex(&a.manifest_sha256, 64)
                || decimal(&a.last_recorded_ns).is_none()
                || decimal(&a.pruned_through_ns).is_none()
        }) {
            return Err(invalid());
        }
        if let Some(a) = &self.artifacts {
            if a.pinned_artifact_ids.len() > MAX_PINNED_ARTIFACTS {
                return Err(too_large());
            }
            if !lower_hex(&a.manifest_sha256, 64)
                || !bounded(&a.domain_key_fingerprint, 128)
                || !a.pinned_artifact_ids.iter().all(|id| bounded(id, 128))
                || !sorted_unique(a.pinned_artifact_ids.iter())
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

impl SnapshotFrontierV1 {
    /// Sort, stamp the deterministic `snapshot_id` and validate every cap.
    pub fn seal(
        created_ms: u64,
        as_of_ms: u64,
        mut targets: Vec<TargetFrontierV1>,
        semantic_hash: Option<String>,
        sha256: Sha256Digest,
    ) -> Result<Self, ValidationError> {
        targets.sort_by(|a, b| a.target_id.cmp(&b.target_id));
        for t in &mut targets {
            t.streams.sort_by(|a, b| a.stream_id.cmp(&b.stream_id));
        }
        let mut out = Self {
            v: SNAPSHOT_VERSION,
            snapshot_id: String::new(),
            created_ms,
            as_of_ms,
            semantic_hash,
            pin_ids: vec![],
            targets,
        };
        out.snapshot_id = out.compute_id(sha256)?;
        out.validate(sha256)?;
        Ok(out)
    }
    /// `snap_` + sha256 over the canonical frontier without its own identity,
    /// creation time or retention pins.
    pub fn compute_id(&self, sha256: Sha256Digest) -> Result<String, ValidationError> {
        let mut value = serde_json::to_value(self).map_err(|_| invalid())?;
        if let Some(m) = value.as_object_mut() {
            for key in ["snapshot_id", "created_ms", "pin_ids"] {
                m.remove(key);
            }
        }
        Ok(format!(
            "snap_{}",
            hex(&sha256(canonical_jcs_json(&value).as_bytes()))
        ))
    }
    pub fn validate(&self, sha256: Sha256Digest) -> Result<(), ValidationError> {
        self.validate_shape()?;
        if self.snapshot_id != self.compute_id(sha256)? {
            return Err(invalid());
        }
        Ok(())
    }
    /// Structural checks that need no digest.
    pub fn validate_shape(&self) -> Result<(), ValidationError> {
        if self.targets.len() > MAX_SNAPSHOT_TARGETS || self.pin_ids.len() > MAX_SNAPSHOT_PINS {
            return Err(too_large());
        }
        if self.v != SNAPSHOT_VERSION
            || self.targets.is_empty()
            || !sorted_unique(self.targets.iter().map(|t| &t.target_id))
            || !self.pin_ids.iter().all(|id| safe_id(id))
            || self
                .semantic_hash
                .as_deref()
                .is_some_and(|h| !h.strip_prefix("sha256:").is_some_and(|h| lower_hex(h, 64)))
            || !self
                .snapshot_id
                .strip_prefix("snap_")
                .is_some_and(|h| lower_hex(h, 64))
        {
            return Err(invalid());
        }
        self.targets
            .iter()
            .try_for_each(TargetFrontierV1::validate)?;
        if self.encoded_len() > MAX_SNAPSHOT_FRONTIER_BYTES {
            return Err(too_large());
        }
        Ok(())
    }
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        serde_json::to_vec(self).map_or(usize::MAX, |v| v.len())
    }
    #[must_use]
    pub fn target(&self, id: &str) -> Option<&TargetFrontierV1> {
        self.targets.iter().find(|t| t.target_id == id)
    }
    /// The frontier a coordinator hands out for one leaf's capture: the leaf's
    /// `local` target under its coordinator name and the caller's question.
    pub fn lift(
        self,
        id: &str,
        semantic_hash: String,
        sha256: Sha256Digest,
    ) -> Result<Self, ValidationError> {
        self.validate(sha256)?;
        let mut targets = self.targets;
        match targets.as_mut_slice() {
            [target] if target.target_id == "local" => target.target_id = id.into(),
            _ => return Err(invalid()),
        }
        Self::seal(
            self.created_ms,
            self.as_of_ms,
            targets,
            Some(semantic_hash),
            sha256,
        )
    }
    /// The frontier one leaf verifies: its own target renamed `local`, without
    /// the coordinator's `semantic_hash` (a rewritten leaf query cannot match).
    pub fn slice(&self, id: &str, sha256: Sha256Digest) -> Option<Result<Self, ValidationError>> {
        let mut target = self.target(id)?.clone();
        target.target_id = "local".into();
        Some(Self::seal(
            self.created_ms,
            self.as_of_ms,
            vec![target],
            None,
            sha256,
        ))
    }
}

/// Operations that can execute under a captured frontier.
#[must_use]
pub const fn supports_snapshot(op: &OperationV1) -> bool {
    matches!(
        op,
        OperationV1::Records { .. }
            | OperationV1::Trace { .. }
            | OperationV1::Logs { .. }
            | OperationV1::Aggregate { .. }
            | OperationV1::Assertions(_)
            | OperationV1::Plan { .. }
            | OperationV1::Compare(_)
    )
}

impl QueryV1 {
    #[must_use]
    pub fn captures(&self) -> bool {
        self.capture_snapshot == Some(true)
    }
    /// Identity of the logical question, independent of budget, presentation,
    /// page position and frontier.
    pub fn semantic_hash(&self, sha256: Sha256Digest) -> Result<String, ValidationError> {
        let mut value = serde_json::to_value(self).map_err(|_| invalid())?;
        if let Some(m) = value.as_object_mut() {
            for key in [
                "budget",
                "encoding",
                "depth",
                "snapshot",
                "capture_snapshot",
            ] {
                m.remove(key);
            }
        }
        if let Some(op) = value["operation"].as_object_mut() {
            op.remove("cursor");
        }
        Ok(format!(
            "sha256:{}",
            hex(&sha256(canonical_jcs_json(&value).as_bytes()))
        ))
    }
    /// The query a caller sends to read page 2 of a captured result.
    #[must_use]
    pub fn replaying(&self, frontier: SnapshotFrontierV1) -> Self {
        Self {
            capture_snapshot: None,
            snapshot: Some(Box::new(frontier)),
            ..self.clone()
        }
    }
    pub(crate) fn validate_snapshot(&self) -> Result<(), ValidationError> {
        if self.snapshot.is_none() && !self.captures() {
            return Ok(());
        }
        if !supports_snapshot(&self.operation) {
            return Err(ValidationError::InvalidFormat(
                UNSUPPORTED_SNAPSHOT_OPERATION,
            ));
        }
        // A cursor belongs to the frontier of an earlier page.
        if self.captures() && (self.snapshot.is_some() || self.operation.cursor().is_some()) {
            return Err(invalid());
        }
        if let Some(s) = &self.snapshot {
            s.validate(crate::batch::sha256_bytes)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::sha256_bytes;
    use crate::protocol::OutputEncoding;
    use serde_json::{Value, json};

    fn stream() -> StreamFrontierV1 {
        StreamFrontierV1 {
            stream_id: "logs/app".into(),
            generation_ranges: vec![(1, 3), (5, 5)],
            max_generation: 5,
            max_ordinal: Some("9".into()),
            max_ordinal_epoch: Some("a".repeat(32)),
            pruned_through_ms: None,
            legacy: false,
        }
    }
    fn target(id: &str) -> TargetFrontierV1 {
        TargetFrontierV1 {
            target_id: id.into(),
            node_id: "node-a".into(),
            streams: vec![stream()],
            assertions: None,
            artifacts: None,
        }
    }
    fn query() -> QueryV1 {
        serde_json::from_value(json!({"v":1,"operation":{"op":"records","service":"app"},
            "range":{"from_ms":1,"to_ms":2}}))
        .unwrap()
    }

    #[test]
    fn frontier_identity_is_deterministic_and_closed() {
        let seal = |created, targets| {
            SnapshotFrontierV1::seal(created, 7, targets, None, sha256_bytes).unwrap()
        };
        let mut a = seal(1, vec![target("b"), target("a")]);
        let b = seal(2, vec![target("a"), target("b")]);
        assert_eq!(a.snapshot_id, b.snapshot_id);
        a.pin_ids = vec!["p1".into()];
        a.validate(sha256_bytes).unwrap();
        let leaf = a.slice("b", sha256_bytes).unwrap().unwrap();
        assert_eq!(leaf.targets[0].target_id, "local");
        assert_eq!(leaf.targets[0].node_id, "node-a");
        assert!(a.slice("missing", sha256_bytes).is_none());

        a.targets[0].streams[0].max_ordinal = Some("8".into());
        assert!(a.validate(sha256_bytes).is_err(), "tampered identity");
        let mut raw = json!(b);
        raw["extra"] = json!(1);
        assert!(serde_json::from_value::<SnapshotFrontierV1>(raw).is_err());

        assert_eq!(
            StreamFrontierV1::ranges(&[1, 2, 4, 5, 9]),
            [(1, 2), (4, 5), (9, 9)]
        );
        let wide = StreamFrontierV1 {
            generation_ranges: vec![(0, u64::MAX)],
            max_generation: u64::MAX,
            ..stream()
        };
        assert_eq!(wide.generation_count(), u64::MAX);
        wide.validate().unwrap();
    }

    #[test]
    fn frontier_shape_and_size_fail_closed() {
        let bad = |f: fn(&mut StreamFrontierV1)| {
            let mut s = stream();
            f(&mut s);
            s.validate().unwrap_err()
        };
        for e in [
            bad(|s| s.generation_ranges = vec![(3, 1)]),
            bad(|s| s.generation_ranges = vec![(1, 5), (5, 5)]),
            bad(|s| s.max_generation = 6),
            bad(|s| s.max_ordinal = None),
            bad(|s| s.max_ordinal = Some("09".into())),
            bad(|s| s.max_ordinal_epoch = None),
            bad(|s| s.generation_ranges.clear()),
            bad(|s| s.stream_id = "metrics/app".into()),
            bad(|s| s.stream_id = "logs/../x".into()),
        ] {
            assert_eq!(e, invalid());
        }
        assert_eq!(
            bad(|s| s.generation_ranges = (0..65).map(|g| (g * 2, g * 2)).collect()),
            too_large()
        );
        let mut t = target("local");
        t.streams = (0..200)
            .map(|i| StreamFrontierV1 {
                stream_id: format!("logs/{i:03}"),
                ..stream()
            })
            .collect();
        assert_eq!(
            SnapshotFrontierV1::seal(1, 1, vec![t], None, sha256_bytes).unwrap_err(),
            too_large()
        );
    }

    #[test]
    fn semantic_and_query_hash_separate_execution_from_question() {
        let q = query();
        assert_eq!(
            json!(q).as_object().unwrap().keys().collect::<Vec<_>>(),
            [
                "budget",
                "depth",
                "encoding",
                "operation",
                "range",
                "targets",
                "v"
            ],
            "unused snapshot fields stay off the wire"
        );
        let semantic = q.semantic_hash(sha256_bytes).unwrap();
        let hash = q.canonical_hash(sha256_bytes).unwrap();
        let mut other = q.clone();
        other.budget.max_rows = 7;
        other.encoding = OutputEncoding::Rows;
        assert_eq!(other.semantic_hash(sha256_bytes).unwrap(), semantic);
        assert_ne!(other.canonical_hash(sha256_bytes).unwrap(), hash);

        let mut capture = q.clone();
        capture.capture_snapshot = Some(true);
        assert_eq!(capture.canonical_hash(sha256_bytes).unwrap(), hash);
        assert_eq!(capture.semantic_hash(sha256_bytes).unwrap(), semantic);
        capture.validate().unwrap();

        let frontier = |node: &str| {
            let mut t = target("local");
            t.node_id = node.into();
            SnapshotFrontierV1::seal(1, 1, vec![t], Some(semantic.clone()), sha256_bytes).unwrap()
        };
        let one = capture.replaying(frontier("one"));
        let two = capture.replaying(frontier("two"));
        one.validate().unwrap();
        assert_ne!(
            one.canonical_hash(sha256_bytes).unwrap(),
            two.canonical_hash(sha256_bytes).unwrap(),
            "a cursor cannot cross snapshots"
        );
        assert_eq!(one.semantic_hash(sha256_bytes).unwrap(), semantic);
        let sliced = capture.replaying(
            one.snapshot
                .as_ref()
                .unwrap()
                .slice("local", sha256_bytes)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(
            one.canonical_hash(sha256_bytes).unwrap(),
            sliced.canonical_hash(sha256_bytes).unwrap(),
            "a leaf cursor survives the coordinator's semantic restamp"
        );

        let mut both = one.clone();
        both.capture_snapshot = Some(true);
        assert!(both.validate().is_err());
        let mut live: QueryV1 = q;
        live.operation = OperationV1::Status { service: None };
        live.capture_snapshot = Some(true);
        assert_eq!(
            live.validate().unwrap_err(),
            ValidationError::InvalidFormat(UNSUPPORTED_SNAPSHOT_OPERATION)
        );
    }

    #[test]
    fn contract_example_is_a_valid_frontier() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../contracts/snapshot-frontier-v1.json"
        ))
        .unwrap();
        for example in schema["examples"].as_array().unwrap() {
            let f: SnapshotFrontierV1 = serde_json::from_value(example.clone()).unwrap();
            f.validate(sha256_bytes).unwrap();
            assert_eq!(&json!(f), example);
        }
    }
}
