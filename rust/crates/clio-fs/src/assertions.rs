//! Snapshot publication for assertions. CURRENT is the only commit point.
use crate::fs_security::{
    atomic_write_private as write, create_private_temp_file, ensure_private_dir,
    open_private_file_rw, read_private_file as read, sync_dir,
};
use clio_core::assertion::{AssertionV1, Input, Source, TargetRef};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_slice, json, to_vec};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Error, Read, Result, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
fn hash(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
fn initialize_node(dir: &Path) -> Result<()> {
    let path = dir.join("node-id");
    if !path.try_exists()? {
        let id = node_id(dir)?;
        let (tmp, mut f) = create_private_temp_file(dir, "node")?;
        f.write_all(id.as_bytes())?;
        f.sync_all()?;
        let result = fs::hard_link(&tmp, &path);
        fs::remove_file(tmp)?;
        if !path.exists() {
            result?;
        }
        sync_dir(dir)?;
    }
    Ok(())
}
/// Uninitialized stores must remain readable on read-only mounts. The first
/// owner persists the same identity, so enabling writes preserves prior refs.
pub fn node_id(dir: &Path) -> Result<String> {
    let path = dir.join("node-id");
    if !path.try_exists()? {
        let canonical = dir.canonicalize()?;
        let created = dir.metadata()?.created().unwrap_or(UNIX_EPOCH);
        return Ok(hash(&to_vec(&(
            canonical.as_os_str().as_encoded_bytes(),
            created,
        ))?));
    }
    let id = String::from_utf8(crate::fs_security::read_regular_file_bounded(&path, 512)?)
        .map_err(Error::other)?;
    if id.trim().is_empty() {
        return Err(Error::other("empty node id"));
    }
    Ok(id.trim().into())
}
#[derive(Clone, Copy)]
pub struct Limits {
    pub max_bytes: u64,
    pub max_age_ns: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 512 << 20,
            max_age_ns: 365 * 86400 * 1_000_000_000,
        }
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Reference {
    generation: u64,
    sha256: String,
}
impl Reference {
    fn get(&self, dir: &Path, prefix: &str) -> Result<Vec<u8>> {
        let b = read(&dir.join(format!("{prefix}-{}.json", self.generation)))?;
        if hash(&b) != self.sha256 {
            return Err(Error::other("assertion checksum mismatch"));
        }
        Ok(b)
    }
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Manifest {
    generation: u64,
    last_recorded_ns: u64,
    pruned_through_ns: u64,
    loss: BTreeMap<String, u64>,
    required_gc_features: Vec<String>,
    pins: Reference,
    wal: Vec<Reference>,
    index: Option<Reference>,
    bytes: u64,
    oldest_ns: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Entry {
    row: AssertionV1,
    digest: String,
}
type Chain = (String, TargetRef, String, String);
fn chain(r: &AssertionV1) -> Chain {
    (
        r.tenant_id.clone(),
        r.input.target.clone(),
        r.input.key.clone(),
        r.input.lineage_id.clone(),
    )
}
type Pins = BTreeMap<String, Chain>;
#[derive(Serialize, Deserialize)]
struct Frame {
    recorded_ns: u64,
    offset: u64,
    len: u64,
    sha256: String,
}
#[derive(Default, Serialize, Deserialize)]
struct Index {
    frames: Vec<Frame>,
    postings: BTreeMap<String, Vec<usize>>,
}
fn posting(v: &Value) -> String {
    hash(v.to_string().as_bytes())
}
impl Index {
    fn push(&mut self, row: &AssertionV1, frame: Frame) {
        let (t, x, k, l) = chain(row);
        for selector in [
            json!([t]),
            json!([t, "id", row.input.assertion_id]),
            json!([t, "target", x]),
            json!([t, "chain", x, k, l]),
            json!([t, "key", k]),
        ] {
            self.postings
                .entry(posting(&selector))
                .or_default()
                .push(self.frames.len());
        }
        self.frames.push(frame);
    }
}
type Cache = Option<(String, Arc<Index>)>;
static CACHE: Mutex<Cache> = Mutex::new(None);
pub struct Snapshot {
    m: Manifest,
    sha256: String,
    index: Arc<Index>,
    block: Option<File>,
    wal: Vec<Entry>,
}
impl Snapshot {
    pub fn open(root: &Path) -> Result<Self> {
        let dir = root.join("assertions-v1");
        let current: Reference = from_slice(&read(&dir.join("CURRENT"))?)?;
        let m: Manifest = from_slice(&current.get(&dir, "manifest")?)?;
        if !m.required_gc_features.is_empty() || m.generation != current.generation {
            return Err(Error::other("refused_unknown_gc_feature"));
        }
        let mut wal = vec![];
        for w in &m.wal {
            wal.extend(from_slice::<Vec<Entry>>(&w.get(&dir, "wal")?)?);
        }
        let (index, block) = if let Some(i) = &m.index {
            let mut cache = CACHE
                .lock()
                .map_err(|_| Error::other("index unavailable"))?;
            let index = if let Some((digest, index)) = &*cache
                && digest == &i.sha256
            {
                index.clone()
            } else {
                let index: Arc<Index> = Arc::new(from_slice(&i.get(&dir, "index")?)?);
                *cache = Some((i.sha256.clone(), index.clone()));
                index
            };
            (
                index,
                Some(File::open(dir.join(format!("block-{}.zst", i.generation)))?),
            )
        } else {
            (Arc::default(), None)
        };
        Ok(Self {
            m,
            sha256: current.sha256,
            index,
            block,
            wal,
        })
    }
    /// Identity of the manifest this snapshot reads.
    #[must_use]
    pub fn frontier(&self) -> clio_core::snapshot::AssertionFrontierV1 {
        clio_core::snapshot::AssertionFrontierV1 {
            manifest_generation: self.m.generation,
            manifest_sha256: self.sha256.clone(),
            last_recorded_ns: self.m.last_recorded_ns.to_string(),
            pruned_through_ns: self.m.pruned_through_ns.to_string(),
        }
    }
    #[must_use]
    pub fn watermark(&self) -> u64 {
        self.m.last_recorded_ns
    }
    #[must_use]
    pub fn reasons(&self, from: u64) -> Vec<String> {
        self.m
            .loss
            .keys()
            .filter(|k| k.as_str() != "retention_gap" || from <= self.m.pruned_through_ns)
            .cloned()
            .collect()
    }
    fn visit(
        &self,
        filter: Option<Value>,
        range: std::ops::RangeInclusive<u64>,
        mut visit: impl FnMut(&Entry) -> Result<bool>,
    ) -> Result<()> {
        if let Some(file) = &self.block {
            let mut file = file.try_clone()?;
            let mut fetch = |i: usize| -> Result<bool> {
                let f = &self.index.frames[i];
                file.seek(SeekFrom::Start(f.offset))?;
                let mut b = vec![0; f.len as usize];
                file.read_exact(&mut b)?;
                if hash(&b) != f.sha256 {
                    return Err(Error::other("corrupt assertion block"));
                }
                let e: Entry = from_slice(&zstd::decode_all(&b[..])?)?;
                visit(&e)
            };
            if let Some(v) = filter {
                if let Some(ids) = self.index.postings.get(&posting(&v)) {
                    let start =
                        ids.partition_point(|&i| self.index.frames[i].recorded_ns < *range.start());
                    let end =
                        ids.partition_point(|&i| self.index.frames[i].recorded_ns <= *range.end());
                    for &i in ids.get(start..end).unwrap_or_default() {
                        if !fetch(i)? {
                            return Ok(());
                        }
                    }
                }
            } else {
                for i in 0..self.index.frames.len() {
                    if !fetch(i)? {
                        return Ok(());
                    }
                }
            }
        }
        for e in &self.wal {
            if range.contains(&e.row.recorded_time_ns.parse().unwrap()) && !visit(e)? {
                break;
            }
        }
        Ok(())
    }
    fn entries(
        &self,
        filter: Option<Value>,
        range: std::ops::RangeInclusive<u64>,
        matches: impl Fn(&AssertionV1) -> bool,
    ) -> Result<Vec<Entry>> {
        let mut rows = vec![];
        self.visit(filter, range, |e| {
            if matches(&e.row) {
                rows.push(e.clone());
            }
            Ok(true)
        })?;
        Ok(rows)
    }
    pub fn lookup(
        &self,
        t: &str,
        x: Option<&TargetRef>,
        k: Option<&str>,
        l: Option<&str>,
    ) -> Result<Vec<AssertionV1>> {
        let mut rows = vec![];
        self.visit_range(t, x, k, l, 0..=u64::MAX, |row| {
            rows.push(row.clone());
            true
        })?;
        Ok(rows)
    }
    pub fn visit_range(
        &self,
        t: &str,
        x: Option<&TargetRef>,
        k: Option<&str>,
        l: Option<&str>,
        range: std::ops::RangeInclusive<u64>,
        mut visit: impl FnMut(&AssertionV1) -> bool,
    ) -> Result<()> {
        let filter = match (x, k, l) {
            (Some(x), Some(k), Some(l)) => json!([t, "chain", x, k, l]),
            (Some(x), _, _) => json!([t, "target", x]),
            (_, Some(k), _) => json!([t, "key", k]),
            _ => json!([t]),
        };
        self.visit(Some(filter), range, |e| {
            let row = &e.row;
            Ok(row.tenant_id != t
                || x.is_some_and(|v| v != &row.input.target)
                || k.is_some_and(|v| v != row.input.key)
                || l.is_some_and(|v| v != row.input.lineage_id)
                || visit(row))
        })
    }
}
pub struct Owner {
    _lock: File,
    root: PathBuf,
    dir: PathBuf,
    limits: Limits,
}
impl Owner {
    pub fn open(root: &Path, limits: Limits) -> Result<Self> {
        let dir = root.join("assertions-v1");
        fs::create_dir_all(root)?;
        ensure_private_dir(&dir)?;
        sync_dir(root)?;
        let lock = open_private_file_rw(&dir.join("owner.lock"), true)?;
        lock.try_lock()
            .map_err(|_| Error::other("assertions owner busy"))?;
        initialize_node(root)?;
        let owner = Self {
            _lock: lock,
            root: root.into(),
            dir,
            limits,
        };
        if !owner.dir.join("CURRENT").try_exists()? {
            let pins = owner.save("pins", 1, &Pins::new())?;
            owner.commit(Manifest {
                pins,
                ..Default::default()
            })?;
        }
        owner.snapshot()?;
        Ok(owner)
    }
    fn snapshot(&self) -> Result<Snapshot> {
        let s = Snapshot::open(&self.root)?;
        s.m.pins.get(&self.dir, "pins")?;
        Ok(s)
    }
    fn save(&self, prefix: &str, g: u64, v: &impl Serialize) -> Result<Reference> {
        let b = to_vec(v)?;
        write(&self.dir.join(format!("{prefix}-{g}.json")), &b)?;
        Ok(Reference {
            generation: g,
            sha256: hash(&b),
        })
    }
    fn commit(&self, mut m: Manifest) -> Result<()> {
        m.generation += 1;
        let next = self.save("manifest", m.generation, &m)?;
        write(&self.dir.join("CURRENT"), &to_vec(&next)?)?;
        sync_dir(&self.dir)?;
        if m.generation > 1 {
            let _ = fs::remove_file(self.dir.join(format!("manifest-{}.json", m.generation - 1)));
        }
        Ok(())
    }
    pub fn loss(&mut self, reason: &str, count: u64) -> Result<()> {
        let mut m = self.snapshot()?.m;
        *m.loss.entry(reason.into()).or_default() += count;
        self.commit(m)
    }
    pub fn pin(
        &mut self,
        tenant: &str,
        id: &str,
        chain: Option<(TargetRef, String, String)>,
    ) -> Result<()> {
        let mut m = self.snapshot()?.m;
        let mut pins: Pins = from_slice(&m.pins.get(&self.dir, "pins")?)?;
        if id.is_empty() || id.len() > 128 {
            return Err(Error::other("invalid pin"));
        }
        let name = json!([tenant, id]).to_string();
        if let Some((x, k, l)) = chain {
            if !x.valid() || k.is_empty() || l.is_empty() || k.len() > 128 || l.len() > 128 {
                return Err(Error::other("invalid chain"));
            }
            pins.insert(name, (tenant.into(), x, k, l));
        } else {
            pins.remove(&name);
        }
        if pins.len() > 4096 || to_vec(&pins)?.len() > 1 << 20 {
            return Err(Error::other("pin cap"));
        }
        let old = m.pins.generation;
        m.pins = self.save("pins", m.generation + 1, &pins)?;
        self.commit(m)?;
        let _ = fs::remove_file(self.dir.join(format!("pins-{old}.json")));
        Ok(())
    }
    pub fn put(&mut self, t: &str, source: Source, items: Vec<Value>) -> Result<Vec<Value>> {
        if items.is_empty() || items.len() > 256 {
            return Err(Error::other("invalid batch"));
        }
        let mut s = self.snapshot()?;
        let mut results = vec![];
        let mut added = vec![];
        for mut v in items {
            if let Some(m) = v.as_object_mut() {
                for key in ["tenant_id", "source", "recorded_time_ns", "role"] {
                    m.remove(key);
                }
            }
            let Some(mut r) = serde_json::from_value::<Input>(v.clone())
                .ok()
                .and_then(|i| i.prepare(t, source).ok())
            else {
                results.push(json!({"assertion_id":v["assertion_id"],"status":"invalid_argument"}));
                continue;
            };
            let id = &r.input.assertion_id;
            let digest = hash(&to_vec(&(t, &r.input))?);
            let existing = s.entries(Some(json!([t, "id", id])), 0..=u64::MAX, |a| {
                a.tenant_id == t && a.input.assertion_id == *id
            })?;
            let same = |a: &&Entry| a.row.input.assertion_id == *id;
            let is_fork = |a: &AssertionV1| {
                a.input.target == r.input.target
                    && a.input.key == r.input.key
                    && a.input.lineage_id == r.input.lineage_id
                    && a.input.revision == r.input.revision
                    && a.input.assertion_id != *id
            };
            let mut fork = added.iter().any(|e: &Entry| is_fork(&e.row));
            s.visit_range(
                t,
                Some(&r.input.target),
                Some(&r.input.key),
                Some(&r.input.lineage_id),
                0..=u64::MAX,
                |row| {
                    fork |= is_fork(row);
                    !fork
                },
            )?;
            if let Some(old) = existing.iter().chain(&added).find(same) {
                let (status, reason) = if old.digest == digest {
                    ("deduplicated", "")
                } else if old.row.redaction_policy_version != r.redaction_policy_version {
                    ("policy_mismatch", "assertion_id_policy_mismatch")
                } else {
                    ("conflict", "assertion_id_conflict")
                };
                results.push(json!({"assertion_id":id,"status":status,"reason":reason,"recorded_time_ns":old.row.recorded_time_ns,"fork_detected":fork}));
                continue;
            }
            s.m.last_recorded_ns = now().max(
                s.m.last_recorded_ns
                    .checked_add(1)
                    .ok_or_else(|| Error::other("clock exhausted"))?,
            );
            r.recorded_time_ns = s.m.last_recorded_ns.to_string();
            if s.m.oldest_ns == 0 {
                s.m.oldest_ns = s.m.last_recorded_ns;
            }
            results.push(json!({"assertion_id":id,"status":"created","recorded_time_ns":r.recorded_time_ns,"fork_detected":fork}));
            added.push(Entry { row: r, digest });
        }
        if !added.is_empty() {
            s.m.bytes += to_vec(&added)?.len() as u64;
            if s.m.wal.len() >= 32
                || s.m.bytes > self.limits.max_bytes
                || self.expired(s.m.oldest_ns)
            {
                self.rebuild(&s, &added)?;
            } else {
                s.m.wal.push(self.save("wal", s.m.generation + 1, &added)?);
                self.commit(s.m)?;
            }
        }
        Ok(results)
    }
    fn expired(&self, time: u64) -> bool {
        self.limits.max_age_ns > 0 && now().saturating_sub(time) > self.limits.max_age_ns
    }
    pub fn compact(&mut self) -> Result<()> {
        self.rebuild(&self.snapshot()?, &[])
    }
    fn rebuild(&self, s: &Snapshot, added: &[Entry]) -> Result<()> {
        let mut m = s.m.clone();
        let stream = |consume: &mut dyn FnMut(&Entry) -> Result<()>| -> Result<()> {
            s.visit(None, 0..=u64::MAX, |e| {
                consume(e)?;
                Ok(true)
            })?;
            for e in added {
                consume(e)?;
            }
            Ok(())
        };
        let mut pinned: BTreeSet<_> = from_slice::<Pins>(&m.pins.get(&self.dir, "pins")?)?
            .into_values()
            .collect();
        pinned.extend(added.iter().map(|e| chain(&e.row)));

        let time = |e: &Entry| e.row.recorded_time_ns.parse::<u64>().unwrap();
        let mut chains = BTreeMap::new();
        m.bytes = 0;
        stream(&mut |e| {
            let size = to_vec(e)?.len() as u64;
            m.bytes += size;
            let c = chains.entry(chain(&e.row)).or_insert((0, 0));
            c.0 = time(e);
            c.1 += size;
            Ok(())
        })?;
        let mut order: Vec<_> = chains.into_iter().collect();
        order.sort_by_key(|a| a.1.0);
        let mut removed = BTreeSet::new();
        for (c, (ts, size)) in order {
            if !pinned.contains(&c) && (self.expired(ts) || m.bytes > self.limits.max_bytes) {
                m.bytes -= size;
                m.pruned_through_ns = m.pruned_through_ns.max(ts);
                *m.loss.entry("retention_gap".into()).or_default() += 1;
                removed.insert(c);
            }
        }
        if m.bytes > self.limits.max_bytes {
            return Err(Error::other("assertion capacity exhausted"));
        }
        m.oldest_ns = 0;
        let g = m.generation + 1;
        let mut index = Index::default();
        let (tmp, mut file) = create_private_temp_file(&self.dir, "block")?;
        stream(&mut |e| {
            if removed.contains(&chain(&e.row)) {
                return Ok(());
            }
            if m.oldest_ns == 0 {
                m.oldest_ns = time(e);
            }
            let b = zstd::encode_all(&to_vec(&e)?[..], 1)?;
            index.push(
                &e.row,
                Frame {
                    recorded_ns: time(e),
                    offset: file.stream_position()?,
                    len: b.len() as u64,
                    sha256: hash(&b),
                },
            );
            file.write_all(&b)
        })?;
        file.sync_all()?;
        fs::rename(tmp, self.dir.join(format!("block-{g}.zst")))?;
        let old = m.index.replace(self.save("index", g, &index)?);
        let wal = std::mem::take(&mut m.wal);
        self.commit(m)?;
        for w in wal {
            let _ = fs::remove_file(self.dir.join(format!("wal-{}.json", w.generation)));
        }
        if let Some(i) = old {
            let _ = fs::remove_file(self.dir.join(format!("block-{}.zst", i.generation)));
            let _ = fs::remove_file(self.dir.join(format!("index-{}.json", i.generation)));
        }
        Ok(())
    }
}

#[test]
fn assertion_snapshot_chain_retention_and_integrity() {
    let root = std::env::temp_dir().join(format!("assert-store-{}", now()));
    let mut store = Owner::open(&root, Limits::default()).unwrap();
    let node = node_id(&root).unwrap();
    assert!(Owner::open(&root, Limits::default()).is_err());
    let target = TargetRef::Entity {
        kind: "item".into(),
        id: "a".into(),
    };
    let mut input = json!({"assertion_id":"a","target":target,"key":"valid","lineage_id":"one","revision":"1","op":{"type":"set","value":{"type":"json","value":{"password":"not-visible","n":u64::MAX}}}});
    let first = store
        .put("default", Source::Cli, vec![input.clone()])
        .unwrap();
    assert_eq!(first[0]["status"], "created");
    let snap = store.snapshot().unwrap();
    let row = &snap.lookup("default", None, None, None).unwrap()[0];
    assert!(!json!(row).to_string().contains("not-visible"));
    assert_eq!(row.redaction, ["[redacted_key]"]);
    assert_eq!(json!(row)["op"]["value"]["value"]["n"]["@t"], "u64");
    assert_eq!(
        store
            .put("default", Source::Api, vec![input.clone()])
            .unwrap()[0]["status"],
        "deduplicated"
    );
    input["op"] = json!({"type":"retract"});
    assert_eq!(
        store
            .put("default", Source::Cli, vec![input.clone()])
            .unwrap()[0]["status"],
        "conflict"
    );
    input["assertion_id"] = json!("b");
    let next = store
        .put("default", Source::Cli, vec![input.clone()])
        .unwrap();
    assert_eq!(next[0]["fork_detected"], true);
    assert!(store.snapshot().unwrap().watermark() > snap.watermark());
    input["revision"] = json!("2");
    input["assertion_id"] = json!("c");
    store.put("default", Source::Cli, vec![input]).unwrap();
    store
        .pin(
            "default",
            "p",
            Some((target.clone(), "valid".into(), "one".into())),
        )
        .unwrap();
    store.limits.max_age_ns = 1;
    store.compact().unwrap();
    let snap = store.snapshot().unwrap();
    assert!(snap.block.is_some());
    assert_eq!(
        snap.lookup("default", Some(&target), Some("valid"), Some("one"))
            .unwrap()
            .len(),
        3
    );
    assert!(snap.lookup("other", None, None, None).unwrap().is_empty());
    store.pin("default", "p", None).unwrap();
    store.compact().unwrap();
    let mut snap = store.snapshot().unwrap();
    assert_eq!(snap.reasons(0), ["retention_gap"]);
    assert!(snap.lookup("default", None, None, None).unwrap().is_empty());
    assert_eq!(node_id(&root).unwrap(), node);
    snap.m.required_gc_features.push("future".into());
    store.commit(snap.m).unwrap();
    assert!(Snapshot::open(&root).is_err());
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn assertion_commit_point_policy_and_pin_integrity() {
    let root = std::env::temp_dir().join(format!("assert-commit-{}", now()));
    let mut owner = Owner::open(&root, Limits::default()).unwrap();
    let item = json!({"assertion_id":"one","key":"label","lineage_id":"source","revision":"1","target":{"type":"entity","kind":"a","id":"b"},"op":{"type":"retract"}});
    owner
        .put("default", Source::Cli, vec![item.clone()])
        .unwrap();
    let mut snapshot = owner.snapshot().unwrap();
    let committed = snapshot.watermark();
    // A complete but unpublished generation must not change the snapshot.
    let mut future = snapshot.m.clone();
    future.last_recorded_ns += 1;
    future.generation += 1;
    owner.save("manifest", future.generation, &future).unwrap();
    assert_eq!(owner.snapshot().unwrap().watermark(), committed);
    snapshot.wal[0].row.redaction_policy_version = 0;
    snapshot.wal[0].digest = hash(b"previous policy");
    let mut manifest = snapshot.m;
    manifest.wal = vec![
        owner
            .save("wal", manifest.generation + 1, &snapshot.wal)
            .unwrap(),
    ];
    owner.commit(manifest).unwrap();
    assert_eq!(
        owner.put("default", Source::Cli, vec![item]).unwrap()[0]["status"],
        "policy_mismatch"
    );
    let pins = owner.snapshot().unwrap().m.pins;
    write(
        &owner.dir.join(format!("pins-{}.json", pins.generation)),
        b"[]",
    )
    .unwrap();
    assert!(owner.compact().is_err());
    drop(owner);
    assert!(Owner::open(&root, Limits::default()).is_err());
    fs::remove_dir_all(root).unwrap();
}

pub(crate) fn artifact_roots(
    root: &Path,
    tenant: &str,
    roots: &mut BTreeSet<String>,
) -> Result<()> {
    let s = Snapshot::open(root)?;
    if let Some(i) = &s.m.index {
        i.get(&root.join("assertions-v1"), "index")?;
        let mut end = 0;
        for frame in &s.index.frames {
            if frame.offset != end {
                return Err(Error::other("assertion block gap"));
            }
            end += frame.len;
        }
        if s.block.as_ref().unwrap().metadata()?.len() != end {
            return Err(Error::other("assertion block length"));
        }
    }
    s.visit(None, 0..=u64::MAX, |e| {
        if e.row.tenant_id == tenant
            && let clio_core::assertion::AssertionOp::Set { evidence_refs, .. } = &e.row.input.op
        {
            for r in evidence_refs {
                if let Some(id) = r["artifact_id"].as_str() {
                    roots.insert(id.into());
                }
            }
        }
        Ok(true)
    })
}
