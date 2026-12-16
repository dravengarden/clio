//! Opaque, domain-bound content handles. Digests are binary inputs to HMAC.
use base64::prelude::*;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::io::{Error, Result};

#[must_use]
pub fn keyed(key: &[u8; 32], tag: &[u8], digest: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(tag);
    mac.update(digest);
    format!("{:x}", mac.finalize().into_bytes())
}
#[must_use]
pub fn artifact_id(key: &[u8; 32], kind: &str, digest: &[u8; 32]) -> String {
    format!("art_{}", keyed(key, kind.as_bytes(), digest))
}
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct ArtifactRef {
    pub artifact_id: String,
    pub kind: String,
    pub media_type: String,
    pub byte_len: u64,
}
#[derive(Clone, Serialize, Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct ArtifactManifestV1 {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    pub entries: Vec<Entry>,
    pub kind: String,
    pub v: u8,
}
#[derive(Clone, Serialize, Deserialize, Debug)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Entry {
    BlobRef {
        artifact_id: String,
    },
    SubtreeRef {
        artifact_id: String,
        entry_count: u32,
    },
    Inline {
        data: String,
    },
}
#[derive(Clone, Copy, Default, Serialize, Deserialize, Debug)]
pub struct Shape {
    pub base_chain_len: u8,
    pub subtree_depth: u8,
    pub resolved_entries: u32,
}

impl ArtifactManifestV1 {
    #[must_use]
    pub fn node(entries: Vec<Entry>) -> Self {
        Self {
            base: None,
            entries,
            kind: "manifest".into(),
            v: 1,
        }
    }
    // Closed schema with ASCII keys, integer numbers and no optional nulls.
    pub fn canonical(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&serde_json::to_value(self)?)?)
    }
    pub fn validate(&self, mut lookup: impl FnMut(&str, bool) -> Result<Shape>) -> Result<Shape> {
        let bad = || Error::other("invalid manifest");
        if self.v != 1 || self.kind != "manifest" || self.entries.len() > 64 {
            return Err(bad());
        }
        let mut s = Shape::default();
        if let Some(id) = &self.base {
            s = lookup(id, true)?;
            s.base_chain_len += 1;
        }
        for e in &self.entries {
            s.resolved_entries += match e {
                Entry::BlobRef { artifact_id } => {
                    lookup(artifact_id, false)?;
                    1
                }
                Entry::SubtreeRef {
                    artifact_id,
                    entry_count,
                } => {
                    let child = lookup(artifact_id, true)?;
                    if child.resolved_entries != *entry_count {
                        return Err(bad());
                    }
                    s.subtree_depth = s.subtree_depth.max(child.subtree_depth + 1);
                    *entry_count
                }
                Entry::Inline { data } => {
                    if data.len() > 5464
                        || BASE64_STANDARD.decode(data).map_err(|_| bad())?.len() > 4096
                    {
                        return Err(bad());
                    }
                    1
                }
            };
        }
        if s.resolved_entries > 16384 || s.subtree_depth > 8 || s.base_chain_len > 8 {
            return Err(bad());
        }
        Ok(s)
    }
}
// Carry full groups up the tree, reusing unchanged nodes through CAS.
pub fn rollup(
    entries: Vec<(u8, Entry)>,
    mut commit: impl FnMut(ArtifactManifestV1) -> Result<Entry>,
) -> Result<ArtifactManifestV1> {
    let mut stack = Vec::new();
    for item in entries {
        stack.push(item);
        while stack.len() >= 8 {
            let start = stack.len() - 8;
            let level = stack[start].0;
            if !stack[start..].iter().all(|(l, _)| *l == level) {
                break;
            }
            let child = ArtifactManifestV1::node(stack.drain(start..).map(|(_, e)| e).collect());
            stack.push((level + 1, commit(child)?));
        }
    }
    let mut entries: Vec<_> = stack.into_iter().map(|(_, e)| e).collect();
    while entries.len() > 64 {
        entries = entries
            .chunks(64)
            .map(|c| commit(ArtifactManifestV1::node(c.to_vec())))
            .collect::<Result<_>>()?;
    }
    Ok(ArtifactManifestV1::node(entries))
}

#[test]
fn artifact_identity_and_canonical_manifest() {
    use sha2::Digest;
    let digest = Sha256::digest(b"abc").into();
    assert_eq!(
        artifact_id(&[0; 32], "blob", &digest),
        "art_d39e2868f0a516c30e9130f2ea00cef1556dbc9fb6f8703f71db2bd8dff95913"
    );
    let n = ArtifactManifestV1::node(vec![Entry::Inline {
        data: "YWJj".into(),
    }]);
    assert_eq!(
        n.canonical().unwrap(),
        br#"{"entries":[{"data":"YWJj","kind":"inline"}],"kind":"manifest","v":1}"#
    );
    assert_eq!(
        n.validate(|_, _| unreachable!()).unwrap().resolved_entries,
        1
    );
    let bad = ArtifactManifestV1::node(vec![Entry::Inline {
        data: BASE64_STANDARD.encode([0; 4097]),
    }]);
    assert!(bad.validate(|_, _| unreachable!()).is_err());
}
