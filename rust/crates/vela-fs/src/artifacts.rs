//! Single-writer, per-domain CAS. CURRENT commits an exact WAL prefix.
//! Content digests exist only in flight. Only domain-keyed tags reach disk.
use crate::{
    fs_security::{
        atomic_write_private as write, create_private_temp_file, ensure_private_dir,
        open_private_file_rw, read_private_file as read, sync_dir,
    },
    now_epoch_ms,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_slice, json, to_vec};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Error, Read, Result, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use vela_core::artifact::{
    ArtifactManifestV1 as Node, ArtifactRef, Entry, Shape, artifact_id, keyed, rollup,
};
const M: u64 = 1 << 20;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_bytes: u64,
    pub max_pack_bytes: u64,
    pub max_wal_bytes: u64,
    pub max_objects: usize,
    pub max_blob_bytes: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_bytes: 4096 * M,
            max_pack_bytes: 64 * M,
            max_wal_bytes: 16 * M,
            max_objects: 1_000_000,
            max_blob_bytes: 16 * M,
        }
    }
}
impl Limits {
    pub fn validate(&self) -> Result<()> {
        if !(1..=64 * M).contains(&self.max_blob_bytes)
            || !(2 * M..=64 * M).contains(&self.max_pack_bytes)
            || self.max_bytes <= self.max_pack_bytes
            || self.max_wal_bytes == 0
            || self.max_objects == 0
        {
            return Err(Error::other("invalid artifact limits"));
        }
        Ok(())
    }
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn missing() -> Error {
    Error::other("not_found")
}
fn mismatch() -> Error {
    Error::other("artifact_key_mismatch")
}
fn full() -> Error {
    Error::other("artifact_quota")
}
#[derive(Clone, Serialize, Deserialize)]
struct Head {
    generation: u64,
    domain_key_fingerprint: String,
    required_gc_features: Vec<String>,
    root_namespaces: Vec<String>,
    assertions_seen: bool,
    segment: u64,
    index_hash: String,
    wal_len: u64,
    wal_hash: String,
    active_pack: u64,
    pack_len: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Object {
    descriptor: ArtifactRef,
    shape: Shape,
    lease_expires_ms: u64,
    deny_tag: String,
    redacted: bool,
    purge_pending: bool,
    pack: Option<u64>,
    offset: u64,
    len: u64,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Binding {
    pub ref_id: String,
    pub artifact_id: String,
    pub expires_ms: u64,
}
#[derive(Serialize, Deserialize)]
enum Change {
    Put(Object),
    Bind(Binding),
    Remove(String),
}
#[derive(Default, Serialize, Deserialize)]
struct Index {
    objects: BTreeMap<String, Object>,
    refs: BTreeMap<String, Binding>,
    denied: BTreeSet<String>,
}
impl Index {
    fn apply(&mut self, op: Change) {
        match op {
            Change::Put(o) => {
                if o.redacted {
                    self.denied.insert(o.deny_tag.clone());
                }
                self.objects.insert(o.descriptor.artifact_id.clone(), o);
            }
            Change::Bind(r) => {
                self.refs.insert(r.ref_id.clone(), r);
            }
            Change::Remove(id) => {
                self.refs.remove(&id);
            }
        }
    }
    fn live(&self, id: &str) -> Result<&Object> {
        let o = self.objects.get(id).ok_or_else(missing)?;
        if o.redacted {
            return Err(Error::other("gone"));
        }
        Ok(o)
    }
}
struct Domain {
    dir: PathBuf,
    key: [u8; 32],
    h: Head,
    index: Index,
    wal: Sha256,
    poison: bool,
}
fn pack(g: u64) -> String {
    format!("pack-{g}.vela-pack")
}
fn idx(g: u64) -> String {
    format!("idx-{g}.zst")
}
fn wal(g: u64) -> String {
    format!("wal-{g}.log")
}
fn manifest(g: u64) -> String {
    format!("manifest-{g}")
}
fn fingerprint(k: &[u8; 32]) -> String {
    keyed(k, b"key-fingerprint\0", &[])
}
impl Domain {
    fn create(dir: PathBuf) -> Result<Self> {
        ensure_private_dir(&dir)?;
        sync_dir(dir.parent().unwrap())?;
        let mut key = [0; 32];
        getrandom::getrandom(&mut key).map_err(|_| mismatch())?;
        write(&dir.join("domain_key"), &key)?;
        let h = Head {
            generation: 0,
            domain_key_fingerprint: fingerprint(&key),
            required_gc_features: vec![],
            root_namespaces: vec!["ref_ledger".into(), "assertions".into()],
            assertions_seen: false,
            segment: 0,
            index_hash: String::new(),
            wal_len: 0,
            wal_hash: String::new(),
            active_pack: 0,
            pack_len: 0,
        };
        let mut d = Self {
            dir,
            key,
            h,
            index: Index::default(),
            wal: Sha256::new(),
            poison: false,
        };
        d.publish(None, 0)?;
        Ok(d)
    }
    fn open(dir: PathBuf) -> Result<Self> {
        if !dir.symlink_metadata()?.is_dir() {
            return Err(mismatch());
        }
        let (g, sum): (u64, String) = from_slice(&read(&dir.join("CURRENT"))?)?;
        let b = crate::fs_security::read_private_file_bounded(&dir.join(manifest(g)), 4 << 20)?;
        if b.len() > 4 << 20 || hash(&b) != sum {
            return Err(Error::other("artifact manifest checksum"));
        }
        let h: Head = from_slice(&b)?;
        let key = Self::key(&dir, &h)?;
        if !h.required_gc_features.is_empty() || h.root_namespaces != ["ref_ledger", "assertions"] {
            return Err(Error::other("refused_unknown_gc_feature"));
        }
        let b = read(&dir.join(idx(h.segment)))?;
        if hash(&b) != h.index_hash || g != h.generation {
            return Err(Error::other("artifact index checksum"));
        }
        let mut index: Index = serde_json::from_reader(zstd::Decoder::new(&b[..])?)?;
        let mut bytes = Vec::new();
        crate::fs_security::open_private_file_read(&dir.join(wal(h.segment)))?
            .take(h.wal_len)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 != h.wal_len || hash(&bytes) != h.wal_hash {
            return Err(Error::other("artifact wal checksum"));
        }
        for op in serde_json::Deserializer::from_slice(&bytes).into_iter::<Change>() {
            index.apply(op?);
        }
        let mut wal = Sha256::new();
        wal.update(bytes);
        Ok(Self {
            dir,
            key,
            h,
            index,
            wal,
            poison: false,
        })
    }
    fn key(dir: &Path, h: &Head) -> Result<[u8; 32]> {
        let p = dir.join("domain_key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if fs::symlink_metadata(&p)
                .map_err(|_| mismatch())?
                .permissions()
                .mode()
                & 0o777
                != 0o600
            {
                return Err(mismatch());
            }
        }
        let k = crate::fs_security::read_private_file_bounded(&p, 32)
            .map_err(|_| mismatch())?
            .try_into()
            .map_err(|_| mismatch())?;
        if fingerprint(&k) != h.domain_key_fingerprint {
            return Err(mismatch());
        }
        Ok(k)
    }
    // An ambiguous fsync failure fences the writer until recovery from CURRENT.
    fn publish(&mut self, op: Option<Change>, limit: u64) -> Result<()> {
        self.poison = true;
        let h = &mut self.h;
        let old = h.segment;
        h.generation += 1;
        let mut delta = Vec::new();
        if let Some(op) = op {
            delta = to_vec(&op)?;
            delta.push(b'\n');
            self.index.apply(op);
        }
        if delta.is_empty() || h.wal_len + delta.len() as u64 > limit {
            h.segment = h.generation;
            let mut enc = zstd::Encoder::new(Vec::new(), 1)?;
            serde_json::to_writer(&mut enc, &self.index)?;
            let data = enc.finish()?;
            h.index_hash = hash(&data);
            write(&self.dir.join(idx(h.segment)), &data)?;
            write(&self.dir.join(wal(h.segment)), &[])?;
            h.wal_len = 0;
            self.wal = Sha256::new();
        } else {
            append(&self.dir.join(wal(h.segment)), h.wal_len, &delta)?;
            self.wal.update(&delta);
            h.wal_len += delta.len() as u64;
        }
        h.wal_hash = format!("{:x}", self.wal.clone().finalize());
        let b = to_vec(h)?;
        if b.len() > 4 << 20 {
            return Err(full());
        }
        write(&self.dir.join(manifest(h.generation)), &b)?;
        write(
            &self.dir.join("CURRENT"),
            &to_vec(&(h.generation, hash(&b)))?,
        )?;
        self.poison = false;
        if old != h.segment && old != 0 {
            for p in [idx(old), wal(old)] {
                fs::remove_file(self.dir.join(p))?;
            }
        }
        if h.generation > 1 {
            fs::remove_file(self.dir.join(manifest(h.generation - 1)))?;
        }
        Ok(())
    }
    fn reader(&self, id: &str) -> Result<Download> {
        let o = self.index.live(id)?;
        let body = if let Some(g) = o.pack {
            let mut f = crate::fs_security::open_private_file_read(&self.dir.join(pack(g)))?;
            f.seek(SeekFrom::Start(o.offset))?;
            Payload::Packed(Box::new(zstd::Decoder::new(f.take(o.len))?))
        } else {
            Payload::Loose(crate::fs_security::open_private_file_read(
                &self.dir.join(id),
            )?)
        };
        Ok(Download {
            descriptor: o.descriptor.clone(),
            body,
        })
    }
    fn node(&self, id: &str) -> Result<Node> {
        let d = self.reader(id)?;
        if d.descriptor.kind != "manifest" {
            return Err(missing());
        }
        let mut bytes = Vec::new();
        d.body.take(M + 1).read_to_end(&mut bytes)?;
        if artifact_id(&self.key, "manifest", &Sha256::digest(&bytes).into()) != id {
            return Err(Error::other("corrupt manifest node"));
        }
        Ok(from_slice(&bytes)?)
    }
    fn validate(&self, n: &Node) -> Result<Shape> {
        n.validate(|id, is_node| {
            let o = self.index.live(id)?;
            if (o.descriptor.kind == "manifest") != is_node {
                return Err(missing());
            }
            Ok(o.shape)
        })
    }
}
fn append(path: &Path, offset: u64, b: &[u8]) -> Result<()> {
    let mut f = open_private_file_rw(path, true)?;
    if f.metadata()?.len() < offset {
        return Err(Error::other("short artifact file"));
    }
    f.set_len(offset)?;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(b)?;
    f.sync_all()
}
pub struct Download {
    pub descriptor: ArtifactRef,
    pub body: Payload,
}
pub enum Payload {
    Packed(Box<dyn Read + Send>),
    Loose(File),
}
impl Read for Payload {
    fn read(&mut self, b: &mut [u8]) -> Result<usize> {
        match self {
            Self::Packed(r) => r.read(b),
            Self::Loose(f) => f.read(b),
        }
    }
}
impl Payload {
    pub fn skip(&mut self, n: u64) -> Result<()> {
        match self {
            Self::Loose(f) => {
                f.seek(SeekFrom::Start(n))?;
            }
            Self::Packed(r) => {
                if std::io::copy(&mut r.take(n), &mut std::io::sink())? != n {
                    return Err(Error::other("short pack"));
                }
            }
        }
        Ok(())
    }
}
/// Identity of one domain's manifest, plus which of `ids` are no longer live.
/// `None` when the domain was never created. Lock-free; never reads payloads.
pub fn frontier(
    root: &Path,
    domain: &str,
    ids: &[String],
) -> Result<Option<(vela_core::snapshot::ArtifactFrontierV1, Vec<String>)>> {
    let dir = root
        .join("artifacts-v1/domains")
        .join(hash(domain.as_bytes()));
    if !dir.try_exists()? {
        return Ok(None);
    }
    let mut attempt = 0;
    loop {
        // The owner may publish a new manifest and unlink the old one while
        // this reader opens it.
        let (generation, sha): (u64, String) = from_slice(&read(&dir.join("CURRENT"))?)?;
        match Domain::open(dir.clone()) {
            Ok(d) if d.h.generation == generation => {
                let gone = ids
                    .iter()
                    .filter(|id| d.index.live(id).is_err())
                    .cloned()
                    .collect();
                return Ok(Some((
                    vela_core::snapshot::ArtifactFrontierV1 {
                        manifest_generation: generation,
                        manifest_sha256: sha,
                        domain_key_fingerprint: d.h.domain_key_fingerprint,
                        pinned_artifact_ids: ids.to_vec(),
                    },
                    gone,
                )));
            }
            Err(e) if attempt == 3 => return Err(e),
            Ok(_) if attempt == 3 => return Err(Error::other("artifact manifest is changing")),
            _ => attempt += 1,
        }
    }
}
pub fn download(root: &Path, domain: &str, id: &str) -> Result<Download> {
    let dir = root
        .join("artifacts-v1/domains")
        .join(hash(domain.as_bytes()));
    if !dir.try_exists()? {
        return Err(missing());
    }
    Domain::open(dir)?.reader(id)
}
pub struct Upload {
    path: PathBuf,
    file: File,
    digest: Sha256,
    len: u64,
    limit: u64,
}
impl Upload {
    #[must_use]
    pub fn sha256(&self) -> String {
        format!("{:x}", self.digest.clone().finalize())
    }
}
impl Drop for Upload {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}
impl Write for Upload {
    fn write(&mut self, b: &[u8]) -> Result<usize> {
        if self.len + b.len() as u64 > self.limit {
            return Err(full());
        }
        let n = self.file.write(b)?;
        self.digest.update(&b[..n]);
        self.len += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> Result<()> {
        self.file.flush()
    }
}
#[derive(Serialize)]
pub struct Receipt {
    #[serde(flatten)]
    pub descriptor: ArtifactRef,
    #[serde(flatten)]
    pub shape: Shape,
    pub deduplicated: bool,
    pub lease_expires_ms: u64,
}
pub struct Store {
    _lock: File,
    root: PathBuf,
    domains: BTreeMap<String, Domain>,
    limits: Limits,
    used: u64,
}
impl Store {
    pub fn open(root: &Path, limits: Limits) -> Result<Self> {
        limits.validate()?;
        let base = root.join("artifacts-v1");
        ensure_private_dir(&base)?;
        let lock = open_private_file_rw(&base.join("owner.lock"), true)?;
        lock.try_lock().map_err(Error::other)?;
        let dirs = base.join("domains");
        ensure_private_dir(&dirs)?;
        sync_dir(&base)?;
        sync_dir(root)?;
        let mut domains = BTreeMap::new();
        let mut used = 0;
        for e in fs::read_dir(&dirs)? {
            let path = e?.path();
            let mut d = Domain::open(path.clone())?;
            d.recover()?;
            used += d.bytes()?;
            domains.insert(path.file_name().unwrap().to_string_lossy().into_owned(), d);
        }
        for e in fs::read_dir(&base)? {
            let p = e?.path();
            if p.is_file()
                && p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(".upload.")
            {
                fs::remove_file(p)?;
            }
        }
        Ok(Self {
            root: root.into(),
            _lock: lock,
            domains,
            used,
            limits,
        })
    }
    fn domain(&mut self, name: &str, create: bool) -> Result<&mut Domain> {
        if name.is_empty() {
            return Err(missing());
        }
        let k = hash(name.as_bytes());
        if !self.domains.contains_key(&k) {
            if !create {
                return Err(missing());
            }
            let dir = self.root.join("artifacts-v1/domains").join(&k);
            if dir.try_exists()? {
                return Err(mismatch());
            }
            self.domains.insert(k.clone(), Domain::create(dir)?);
        }
        let d = self.domains.get_mut(&k).unwrap();
        if d.poison || Domain::key(&d.dir, &d.h)? != d.key {
            return Err(mismatch());
        }
        Ok(d)
    }
    pub fn get(&mut self, name: &str, id: &str) -> Result<Download> {
        self.domain(name, false)?.reader(id)
    }
    pub fn upload(&self) -> Result<Upload> {
        let (path, file) = create_private_temp_file(&self.root.join("artifacts-v1"), "upload")?;
        Ok(Upload {
            path,
            file,
            digest: Sha256::new(),
            len: 0,
            limit: self.limits.max_blob_bytes,
        })
    }
    pub fn put(
        &mut self,
        name: &str,
        upload: Upload,
        media: &str,
        expected: &str,
        ttl: u64,
    ) -> Result<Receipt> {
        if upload.len == 0
            || media.is_empty()
            || media.len() > 256
            || !media.bytes().all(|b| b.is_ascii_graphic() || b == 32)
            || format!("{:x}", upload.digest.clone().finalize()) != expected
        {
            return Err(Error::other("invalid blob or digest"));
        }
        self.commit(name, upload, media, ttl, None)
    }
    fn commit(
        &mut self,
        name: &str,
        upload: Upload,
        media: &str,
        ttl: u64,
        shape: Option<Shape>,
    ) -> Result<Receipt> {
        let limits = self.limits.clone();
        let free = limits
            .max_bytes
            .saturating_sub(limits.max_pack_bytes)
            .saturating_sub(self.used);
        let d = self.domain(name, true)?;
        let kind = if shape.is_some() { "manifest" } else { "blob" };
        let digest = upload.digest.clone().finalize().into();
        let id = artifact_id(&d.key, kind, &digest);
        let tag = keyed(&d.key, b"deny\0", &digest);
        if d.index.denied.contains(&tag) {
            return Err(Error::other("artifact_redacted_denylisted"));
        }
        let until = now_epoch_ms() + ttl.clamp(10_000, 86_400_000);
        let deduplicated = d.index.objects.contains_key(&id);
        let mut charged = 0;
        let o = if let Some(existing) = d.index.objects.get(&id) {
            let mut o = existing.clone();
            o.lease_expires_ms = o.lease_expires_ms.max(until);
            o
        } else {
            if d.index.objects.len() >= limits.max_objects {
                return Err(full());
            }
            let mut o = Object {
                descriptor: ArtifactRef {
                    artifact_id: id.clone(),
                    kind: kind.into(),
                    media_type: media.into(),
                    byte_len: upload.len,
                },
                shape: shape.unwrap_or_default(),
                lease_expires_ms: until,
                deny_tag: tag,
                redacted: false,
                purge_pending: false,
                pack: None,
                offset: 0,
                len: upload.len,
            };
            if upload.len <= M {
                let b = zstd::encode_all(File::open(&upload.path)?, 1)?;
                o.len = b.len() as u64;
                if o.len > free {
                    return Err(full());
                }
                if d.h.active_pack == 0 || d.h.pack_len + o.len > limits.max_pack_bytes {
                    d.h.active_pack = d.h.generation + 1;
                    d.h.pack_len = 0;
                }
                o.pack = Some(d.h.active_pack);
                o.offset = d.h.pack_len;
                append(&d.dir.join(pack(d.h.active_pack)), o.offset, &b)?;
                d.h.pack_len += o.len;
            } else {
                if o.len > free {
                    return Err(full());
                }
                upload.file.sync_all()?;
                fs::rename(&upload.path, d.dir.join(&id))?;
            }
            charged = o.len;
            o
        };
        let receipt = Receipt {
            descriptor: o.descriptor.clone(),
            shape: o.shape,
            deduplicated,
            lease_expires_ms: o.lease_expires_ms,
        };
        d.publish(Some(Change::Put(o)), limits.max_wal_bytes)?;
        drop(upload);
        self.used += charged;
        Ok(receipt)
    }
    fn save_node(&mut self, name: &str, node: &Node, ttl: u64) -> Result<Receipt> {
        let shape = self.domain(name, true)?.validate(node)?;
        let mut upload = self.upload()?;
        upload.limit = M;
        upload.write_all(&node.canonical()?)?;
        self.commit(name, upload, "application/json", ttl, Some(shape))
    }
    pub fn manifest(&mut self, name: &str, node: Node, auto: bool, ttl: u64) -> Result<Receipt> {
        let Some(base) = node.base.as_ref() else {
            return self.save_node(name, &node, ttl);
        };
        let d = self.domain(name, false)?;
        let parent = d.index.live(base)?;
        if !auto || parent.shape.base_chain_len < 8 {
            return self.save_node(name, &node, ttl);
        }
        let mut tail = node;
        let mut chain = vec![];
        while let Some(id) = tail.base.take() {
            d.validate(&tail)?;
            chain.push(tail.entries);
            tail = d.node(&id)?;
        }
        d.validate(&tail)?;
        let mut entries = tail.entries;
        entries.extend(chain.into_iter().rev().flatten());
        // Carry complete groups of leaves into the right spine. Existing
        // subtrees are opaque here and can be shared by consecutive roots.
        let mut levels = Vec::new();
        let mut count = 0;
        for e in entries {
            let level = if let Entry::SubtreeRef {
                artifact_id,
                entry_count,
            } = &e
            {
                count += entry_count;
                d.index.live(artifact_id)?.shape.subtree_depth + 1
            } else {
                count += 1;
                0
            };
            levels.push((level, e));
        }
        if count > 16384 {
            return Err(full());
        }
        let n = rollup(levels, |child| {
            let r = self.save_node(name, &child, ttl)?;
            Ok(Entry::SubtreeRef {
                artifact_id: r.descriptor.artifact_id,
                entry_count: r.shape.resolved_entries,
            })
        })?;
        self.save_node(name, &n, ttl)
    }
    pub fn bind(&mut self, name: &str, r: Binding) -> Result<()> {
        let limit = self.limits.max_wal_bytes;
        let d = self.domain(name, false)?;
        d.index.live(&r.artifact_id)?;
        let now = now_epoch_ms();
        if r.ref_id.is_empty() || r.ref_id.len() > 128 || r.expires_ms <= now {
            return Err(Error::other("invalid ref"));
        }
        d.index.refs.retain(|_, v| v.expires_ms > now);
        if d.index.refs.len() >= 100_000 && !d.index.refs.contains_key(&r.ref_id) {
            return Err(full());
        }
        d.publish(Some(Change::Bind(r)), limit)
    }
    pub fn unbind(&mut self, name: &str, id: &str) -> Result<()> {
        let limit = self.limits.max_wal_bytes;
        self.domain(name, false)?
            .publish(Some(Change::Remove(id.into())), limit)
    }
    pub fn redact(&mut self, name: &str, id: &str) -> Result<Value> {
        let limit = self.limits.max_wal_bytes;
        let d = self.domain(name, false)?;
        let mut o = d.index.objects.get(id).ok_or_else(missing)?.clone();
        if !o.redacted {
            o.redacted = true;
            o.purge_pending = true;
            d.publish(Some(Change::Put(o)), limit)?;
        }
        let completed = d.recover().is_ok();
        self.recount()?;
        Ok(
            json!({"redacted":true,"access_denied":true,"physical_purge":if completed{"completed"}else{"pending"}}),
        )
    }
    fn recount(&mut self) -> Result<()> {
        self.used = self
            .domains
            .values()
            .map(Domain::bytes)
            .sum::<Result<_>>()?;
        Ok(())
    }
    pub fn gc(&mut self, name: &str) -> Result<Value> {
        self.collect(name, now_epoch_ms())
    }
    fn collect(&mut self, name: &str, now: u64) -> Result<Value> {
        let root = self.root.clone();
        let before = self.used;
        let d = self.domain(name, false)?;
        let mut roots = BTreeSet::new();
        if root.join("assertions-v1").try_exists()? {
            if !d.h.assertions_seen {
                d.h.assertions_seen = true;
                d.publish(None, 0)?;
            }
            crate::assertions::artifact_roots(&root, name, &mut roots)?;
        } else if d.h.assertions_seen {
            return Err(Error::other("assertions missing"));
        }
        d.index.refs.retain(|_, r| r.expires_ms > now);
        roots.extend(d.index.refs.values().map(|r| r.artifact_id.clone()));
        roots.extend(
            d.index
                .objects
                .iter()
                .filter(|(_, o)| o.lease_expires_ms > now)
                .map(|(id, _)| id.clone()),
        );
        let mut todo: Vec<_> = roots.iter().cloned().collect();
        while let Some(id) = todo.pop() {
            if let Some(o) = d.index.objects.get(&id)
                && !o.redacted
                && o.descriptor.kind == "manifest"
            {
                let n = d.node(&id)?;
                for child in
                    n.base
                        .into_iter()
                        .chain(n.entries.into_iter().filter_map(|e| match e {
                            Entry::BlobRef { artifact_id }
                            | Entry::SubtreeRef { artifact_id, .. } => Some(artifact_id),
                            Entry::Inline { .. } => None,
                        }))
                {
                    if roots.insert(child.clone()) {
                        todo.push(child);
                    }
                }
            }
        }
        let old = d.index.objects.len();
        d.index
            .objects
            .retain(|id, o| o.redacted || roots.contains(id));
        let swept = old - d.index.objects.len();
        d.publish(None, 0)?;
        d.recover()?;
        self.recount()?;
        Ok(json!({"swept":swept,"reclaimed_bytes":before.saturating_sub(self.used)}))
    }
}
impl Domain {
    fn bytes(&self) -> Result<u64> {
        let mut n = 0;
        for e in fs::read_dir(&self.dir)? {
            let e = e?;
            let name = e.file_name();
            let s = name.to_string_lossy();
            if s.starts_with("art_") || s.starts_with("pack-") {
                n += e.metadata()?.len();
            }
        }
        Ok(n)
    }
    fn recover(&mut self) -> Result<()> {
        let mut packs: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        let mut forced = BTreeSet::new();
        for (id, o) in &self.index.objects {
            if let Some(g) = o.pack {
                if o.purge_pending {
                    forced.insert(g);
                }
                if !o.redacted {
                    packs.entry(g).or_default().push(id.clone());
                }
            }
        }
        // Discard uncommitted tail bytes before accounting or compacting.
        if self.h.active_pack != 0 {
            let f = open_private_file_rw(&self.dir.join(pack(self.h.active_pack)), false)?;
            let len = f.metadata()?.len();
            if len < self.h.pack_len {
                return Err(Error::other("short pack"));
            }
            if len > self.h.pack_len {
                f.set_len(self.h.pack_len)?;
                f.sync_all()?;
            }
        }
        let mut files = vec![];
        for e in fs::read_dir(&self.dir)? {
            files.push(e?.file_name().to_string_lossy().into_owned());
        }
        // Retire stale metadata and uncommitted packs before publishing any replacement.
        files.sort_by_key(|s| {
            s.strip_prefix("pack-")
                .and_then(|v| v.strip_suffix(".vela-pack"))
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|g| g <= self.h.generation)
        });
        for s in files {
            let p = self.dir.join(&s);
            if let Some(g) = s
                .strip_prefix("pack-")
                .and_then(|s| s.strip_suffix(".vela-pack"))
                .and_then(|s| s.parse::<u64>().ok())
            {
                let ids = packs.remove(&g).unwrap_or_default();
                let live: u64 = ids.iter().map(|id| self.index.objects[id].len).sum();
                let size = p.metadata()?.len();
                if live > size {
                    return Err(Error::other("short pack"));
                }
                if forced.contains(&g) || live * 4 <= size * 3 {
                    let new = self.h.generation + 1;
                    let mut src = File::open(&p)?;
                    let mut out = Vec::new();
                    for id in &ids {
                        let o = &self.index.objects[id];
                        src.seek(SeekFrom::Start(o.offset))?;
                        let start = out.len();
                        out.resize(start + o.len as usize, 0);
                        src.read_exact(&mut out[start..])?;
                    }
                    if !out.is_empty() {
                        write(&self.dir.join(pack(new)), &out)?;
                    }
                    let mut offset = 0;
                    for id in ids {
                        let o = self.index.objects.get_mut(&id).unwrap();
                        o.pack = Some(new);
                        o.offset = offset;
                        offset += o.len;
                    }
                    if self.h.active_pack == g {
                        self.h.active_pack = 0;
                        self.h.pack_len = 0;
                    }
                    self.publish(None, 0)?;
                    fs::remove_file(p)?;
                }
            } else if (s.starts_with("art_")
                && self.index.objects.get(&s).is_none_or(|o| o.redacted))
                || (s.starts_with("wal-") && s != wal(self.h.segment))
                || (s.starts_with("idx-") && s != idx(self.h.segment))
                || (s.starts_with("manifest-") && s != manifest(self.h.generation))
            {
                fs::remove_file(p)?;
            }
        }
        if !packs.is_empty() {
            return Err(Error::other("missing pack"));
        }
        sync_dir(&self.dir)?;
        if self.index.objects.values().any(|o| o.purge_pending) {
            for o in self.index.objects.values_mut().filter(|o| o.purge_pending) {
                o.purge_pending = false;
                o.pack = None;
                o.offset = 0;
                o.len = 0;
            }
            self.publish(None, 0)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assertions;
    use vela_core::assertion::Source;
    fn setup(case: &str) -> (PathBuf, Store) {
        let root = std::env::temp_dir().join(format!(
            "artifact-{case}-{}-{}",
            now_epoch_ms(),
            std::process::id()
        ));
        ensure_private_dir(&root).unwrap();
        let s = Store::open(
            &root,
            Limits {
                max_wal_bytes: 2048,
                ..Limits::default()
            },
        )
        .unwrap();
        (root, s)
    }
    fn put(s: &mut Store, name: &str, data: &[u8]) -> Result<String> {
        let mut f = s.upload()?;
        f.write_all(data)?;
        Ok(s.put(name, f, "text/plain", &hash(data), 1)?
            .descriptor
            .artifact_id)
    }
    #[test]
    fn keyed_pack_wal_rollup_and_resumable_purge() {
        let (root, mut s) = setup("cas");
        assert!(Store::open(&root, Limits::default()).is_err());
        let id = put(&mut s, "a", b"abc").unwrap();
        assert_ne!(id, put(&mut s, "b", b"abc").unwrap());
        assert!(s.get("b", &id).is_err());
        let big = put(&mut s, "a", &vec![7; 1_048_577]).unwrap();
        let dir = s.domain("a", false).unwrap().dir.clone();
        assert!(dir.join(&big).exists());
        s.redact("a", &big).unwrap();
        assert!(!dir.join(&big).exists());
        let mut base = None;
        for i in 1..=300 {
            let mut n = Node::node(vec![Entry::BlobRef {
                artifact_id: id.clone(),
            }]);
            n.base = base;
            let r = s.manifest("a", n, true, 0).unwrap();
            assert!(r.shape.subtree_depth <= 8 && r.shape.base_chain_len <= 8);
            assert_eq!(r.shape.resolved_entries, i);
            base = Some(r.descriptor.artifact_id);
        }
        let n = Node::node(vec![Entry::SubtreeRef {
            artifact_id: base.clone().unwrap(),
            entry_count: 2,
        }]);
        assert!(s.manifest("a", n, true, 0).is_err());
        s.limits.max_bytes = s.used + s.limits.max_pack_bytes;
        assert!(put(&mut s, "a", b"new").is_err());
        let d = s.domain("a", false).unwrap();
        assert!(d.h.segment > 1 && d.h.wal_len <= 2048);
        let mut o = d.index.live(&id).unwrap().clone();
        let old = dir.join(pack(o.pack.unwrap()));
        o.redacted = true;
        o.purge_pending = true;
        d.publish(Some(Change::Put(o)), 2048).unwrap();
        let limits = s.limits.clone();
        drop(s);
        let mut s = Store::open(&root, limits).unwrap();
        assert!(!old.exists());
        assert!(s.get("a", &base.unwrap()).is_ok());
        assert_eq!(
            put(&mut s, "a", b"abc").unwrap_err().to_string(),
            "artifact_redacted_denylisted"
        );
        assert!(s.get("a", &id).is_err());
        drop(s);
        write(&dir.join("domain_key"), &[1; 32]).unwrap();
        assert!(Store::open(&root, Limits::default()).is_err());
        fs::remove_file(dir.join("domain_key")).unwrap();
        assert!(Store::open(&root, Limits::default()).is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn frozen_gc_retains_retracted_roots_and_ref_closure() {
        let (root, mut s) = setup("gc");
        let id = put(&mut s, "a", b"abc").unwrap();
        let other = put(&mut s, "a", b"child").unwrap();
        let r = s
            .manifest(
                "a",
                Node::node(vec![Entry::BlobRef {
                    artifact_id: other.clone(),
                }]),
                false,
                1,
            )
            .unwrap();
        let now = r.lease_expires_ms + 1;
        s.bind(
            "a",
            Binding {
                ref_id: "r".into(),
                artifact_id: r.descriptor.artifact_id,
                expires_ms: now + 10_000,
            },
        )
        .unwrap();
        let expired = put(&mut s, "a", b"expired").unwrap();
        let frozen = s.domain("a", false).unwrap().index.objects[&expired].lease_expires_ms;
        s.collect("a", frozen - 10_000).unwrap();
        assert!(s.get("a", &expired).is_ok());
        let mut a = assertions::Owner::open(&root, assertions::Limits::default()).unwrap();
        let mut input = json!({"assertion_id":"a","target":{"type":"entity","kind":"item","id":"a"},"key":"valid","lineage_id":"one","revision":"1","op":{"type":"set","value":{"type":"bool","value":true},"evidence_refs":[{"artifact_id":id}]}});
        assert_eq!(
            a.put("a", Source::Cli, vec![input.clone()]).unwrap()[0]["status"],
            "created"
        );
        let dir = root.join("assertions-v1");
        let wal = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.file_name().unwrap().to_string_lossy().starts_with("wal-"))
            .unwrap();
        let good = read(&wal).unwrap();
        write(&wal, b"[]").unwrap();
        assert!(s.collect("a", now).is_err());
        assert!(s.get("a", &id).is_ok());
        write(&wal, &good).unwrap();
        input["assertion_id"] = json!("b");
        input["revision"] = json!("2");
        input["op"] = json!({"type":"retract"});
        a.put("a", Source::Cli, vec![input]).unwrap();
        a.compact().unwrap();
        s.collect("a", now).unwrap();
        assert!(s.get("a", &id).is_ok() && s.get("a", &other).is_ok());
        s.collect("a", now.max(frozen) + 10_000).unwrap();
        assert!(s.get("a", &expired).is_err() && s.get("a", &other).is_err());
        for e in fs::read_dir(&dir).unwrap() {
            let p = e.unwrap().path();
            if p.extension().is_some_and(|v| v == "zst") {
                fs::write(p, b"bad").unwrap();
            }
        }
        assert!(s.gc("a").is_err());
        fs::rename(dir, root.join("offline")).unwrap();
        assert!(s.gc("a").is_err());
        let d = s.domain("a", false).unwrap();
        d.h.required_gc_features.push("future".into());
        d.publish(None, 0).unwrap();
        drop(s);
        assert!(Store::open(&root, Limits::default()).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
