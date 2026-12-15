//! Standalone forwarding. Only this process mutates its private queue.
use anyhow::{Context, Result, ensure};
use clio_core::batch::{Batch, BatchEnvelopeV1, BatchTier, PayloadEncoding, safe_id};
use clio_fs::{durable, now_epoch_ms};
use clio_query::targets::{token, validate_origin};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};
mod send;
use clio_core::batch::SourceRange;
use clio_fs::compute::Position;
#[derive(Serialize, Deserialize)]
struct LocalBatch {
    #[serde(flatten)]
    batch: Batch,
    #[serde(default)]
    last_ordinal: u64,
    #[serde(default)]
    marker_byte: u64,
    #[serde(default)]
    revision: u64,
}
#[derive(Serialize, Deserialize, Clone)]
struct Cursor {
    stream_id: String,
    tier: BatchTier,
    #[serde(flatten)]
    pos: Position,
    revision: u64,
}
fn key(stream: &str, tier: BatchTier) -> String {
    format!("{stream}:{tier:?}")
}
#[derive(Default)]
struct Chunk {
    start: u64,
    last: Option<Position>,
    min: u64,
    max: u64,
    size: u64,
    items: Vec<Value>,
}

#[derive(Default, Deserialize, Debug, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    Tiny,
    #[default]
    Standard,
    Generous,
}
#[derive(Default, Deserialize, Debug, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub enum Eviction {
    #[default]
    DropOldest,
    DropLowestPriority,
}
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero(n: &u64) -> bool {
    *n == 0
}
fn enabled() -> bool {
    true
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShipConfig {
    pub data_dir: Option<PathBuf>,
    pub node_id: Option<String>,
    pub spool_dir: PathBuf,
    pub hub_url: Option<String>,
    pub relay_url: Option<String>,
    #[serde(default)]
    pub stream_push: bool,
    pub bearer_token_file: Option<PathBuf>,
    pub relay_pull_url: Option<String>,
    pub relay_token_file: Option<PathBuf>,
    #[serde(default)]
    pub profile: Profile,
    pub max_bytes: Option<u64>,
    pub max_rate_bytes_per_sec: Option<u64>,
    pub concurrency: Option<usize>,
    pub max_batch_bytes: Option<u64>,
    pub max_rejected_bytes: Option<u64>,
    #[serde(default)]
    pub eviction_policy: Eviction,
    #[serde(default)]
    pub allow_raw_relay: bool,
    #[serde(default = "enabled")]
    pub priority_isolation: bool,
}
#[derive(Serialize, Clone, Copy, Debug)]
pub struct Limits {
    pub max_bytes: u64,
    pub max_rate_bytes_per_sec: u64,
    pub concurrency: usize,
    pub max_batch_bytes: u64,
    pub max_rejected_bytes: u64,
}
#[derive(Default, Serialize, Deserialize)]
struct State {
    #[serde(default, skip_serializing_if = "is_zero")]
    watermark: u64,
    #[serde(default)]
    cursors: BTreeMap<String, Cursor>,
    #[serde(default)]
    loss_count: u64,
    #[serde(default)]
    gaps: Vec<Value>,
    #[serde(default)]
    evicted_batches: u64,
    #[serde(default)]
    evicted_bytes: u64,
    #[serde(default)]
    retries: BTreeMap<String, (u32, u64)>,
}
#[derive(Default, Serialize)]
struct Count {
    count: u64,
    bytes: u64,
}
#[derive(Default, Serialize)]
pub struct Status {
    ready: Count,
    inflight: Count,
    rejected: Count,
    unknown: Count,
    #[serde(flatten)]
    state: State,
}
struct Entry {
    path: PathBuf,
    bytes: u64,
    tier: BatchTier,
    created: u64,
}
impl Entry {
    fn is(&self, ext: &str) -> bool {
        self.path.extension().is_some_and(|x| x == ext)
    }
    fn key(&self) -> String {
        self.path
            .file_stem()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    }
}
impl State {
    fn advance(&mut self, stream: &str, tier: BatchTier, pos: Position) -> u64 {
        let k = key(stream, tier);
        let revision = self.cursors.get(&k).map_or(1, |c| c.revision + 1);
        self.cursors.insert(
            k,
            Cursor {
                stream_id: stream.into(),
                tier,
                pos,
                revision,
            },
        );
        revision
    }
}
impl ShipConfig {
    #[must_use]
    pub fn limits(&self) -> Limits {
        let (capacity, rate, n, size) = match self.profile {
            Profile::Tiny => (32, 64, 1, 256),
            Profile::Standard => (512, 1024, 2, 1024),
            Profile::Generous => (4096, 16384, 4, 4096),
        };
        let max_bytes = self.max_bytes.unwrap_or(capacity << 20);
        Limits {
            max_bytes,
            max_rate_bytes_per_sec: self.max_rate_bytes_per_sec.unwrap_or(rate << 10),
            concurrency: self.concurrency.unwrap_or(n),
            max_batch_bytes: self.max_batch_bytes.unwrap_or(size << 10),
            max_rejected_bytes: self.max_rejected_bytes.unwrap_or(max_bytes / 8),
        }
    }
    pub fn check(&self) -> Result<Limits> {
        let l = self.limits();
        ensure!(
            l.max_bytes > 0
                && l.max_rate_bytes_per_sec > 0
                && (1..=64).contains(&l.concurrency)
                && (1..=16 << 20).contains(&l.max_batch_bytes),
            "invalid limits"
        );
        ensure!(
            self.hub_url.is_some() != self.relay_url.is_some(),
            "choose hub_url or relay_url"
        );
        ensure!(
            !self.spool_dir.as_os_str().is_empty(),
            "empty spool directory"
        );
        if let Some(url) = &self.relay_pull_url {
            ensure!(
                self.hub_url.is_some() && self.data_dir.is_none(),
                "pull requires a hub and no local source"
            );
            validate_origin(url, self.relay_token_file.is_some())?;
        } else {
            ensure!(
                self.node_id.as_deref().is_some_and(safe_id)
                    && self
                        .data_dir
                        .as_ref()
                        .is_some_and(|p| p.is_dir() && p != &self.spool_dir),
                "invalid source"
            );
        }
        validate_origin(self.destination(), self.bearer_token_file.is_some())?;
        for p in [&self.bearer_token_file, &self.relay_token_file]
            .into_iter()
            .flatten()
        {
            token(p)?;
        }
        Ok(l)
    }
    fn destination(&self) -> &str {
        self.hub_url
            .as_deref()
            .or(self.relay_url.as_deref())
            .unwrap_or("")
    }
    fn state_file(&self) -> PathBuf {
        self.spool_dir.join("ship-state.json")
    }
    fn save(&self, state: &State) -> Result<()> {
        Ok(durable::save(
            &self.state_file(),
            &serde_json::to_vec(state)?,
        )?)
    }
    fn scan(&self) -> Result<(Status, Vec<Entry>)> {
        let mut s = Status::default();
        let mut files = Vec::new();
        if !self.spool_dir.try_exists()? {
            return Ok((s, files));
        }
        if self.state_file().try_exists()? {
            s.state = serde_json::from_slice(&fs::read(self.state_file())?)?;
        }
        for f in fs::read_dir(&self.spool_dir)? {
            let f = f?;
            let path = f.path();
            let mut count = match path.extension().and_then(|v| v.to_str()) {
                Some("ready") => &mut s.ready,
                Some("inflight") => &mut s.inflight,
                Some("rejected") => &mut s.rejected,
                _ => continue,
            };
            let bytes = f.metadata()?.len();
            if f.file_type()?.is_file()
                && bytes <= 32 << 20
                && serde_json::from_reader::<_, Header>(std::io::BufReader::new(fs::File::open(
                    &path,
                )?))
                .is_ok_and(|h| h.envelope.v == 1)
            {
                let LocalBatch {
                    batch: b,
                    last_ordinal,
                    marker_byte,
                    revision,
                } = serde_json::from_slice(&fs::read(&path)?)?;
                if path.extension().is_some_and(|x| x != "rejected")
                    && let Some(src) = &b.envelope.source_range
                {
                    let tier = b.envelope.tier;
                    let k = key(&src.stream_id, tier);
                    if s.state
                        .cursors
                        .get(&k)
                        .is_none_or(|c| c.revision < revision)
                    {
                        s.state.cursors.insert(
                            k,
                            Cursor {
                                revision,
                                tier,
                                stream_id: src.stream_id.clone(),
                                pos: Position {
                                    generation: src.end_generation,
                                    epoch: src.epoch.clone(),
                                    start_byte: src.start_byte,
                                    end_byte: src.end_byte,
                                    last_ordinal,
                                    marker_byte,
                                },
                            },
                        );
                    }
                }
                files.push(Entry {
                    path,
                    bytes,
                    tier: b.envelope.tier,
                    created: b.envelope.created_ms,
                });
            } else {
                count = &mut s.unknown;
            }
            count.count += 1;
            count.bytes += bytes;
        }
        files.sort_by_key(|e| (e.created, e.path.clone()));
        Ok((s, files))
    }
    pub fn status(&self) -> Result<Status> {
        Ok(self.scan()?.0)
    }
    fn trim(&self, state: &mut State, l: Limits) -> Result<()> {
        let (s, mut files) = self.scan()?;
        let mut active = s.ready.bytes + s.inflight.bytes + s.unknown.bytes;
        let mut rejected = s.rejected.bytes;
        if matches!(self.eviction_policy, Eviction::DropLowestPriority) {
            files.sort_by_key(|e| e.tier);
        }
        for e in files {
            if e.is("ready") && active > l.max_bytes {
                active -= e.bytes;
                clio_meta::emit(clio_meta::Event::Pruned(e.bytes));
                state.evicted_batches += 1;
                state.evicted_bytes += e.bytes;
                self.save(state)?;
                durable::remove(&e.path)?;
            } else if e.is("rejected") && rejected > l.max_rejected_bytes {
                rejected -= e.bytes;
                durable::remove(&e.path)?;
            }
        }
        Ok(())
    }
    fn seal(&self, state: &mut State, l: Limits) -> Result<()> {
        let Some(root) = &self.data_dir else {
            return Ok(());
        };
        let mut dirs = Vec::new();
        if root.join("logs").is_dir() {
            let issues = clio_fs::visit_log_streams(&root.join("logs"), None, |p| {
                dirs.push(p.to_owned());
                Ok(vec![])
            })?;
            ensure!(issues.is_empty(), "incomplete source listing");
        } else {
            dirs.push(root.clone());
        }
        dirs.sort();
        let mut listed = std::collections::BTreeSet::new();
        let mut changed = state.watermark != 0;
        for dir in dirs {
            let stream = clio_core::batch::digest(
                dir.strip_prefix(root)
                    .unwrap_or(&dir)
                    .as_os_str()
                    .as_encoded_bytes(),
            );
            let mut chunks: BTreeMap<BatchTier, Chunk> = BTreeMap::new();
            let mut failure = None;
            let mut last = None;
            listed.insert(stream.clone());
            let tiers: &[BatchTier] = if self.allow_raw_relay && self.relay_url.is_some() {
                &[BatchTier::RawRelay]
            } else {
                &[
                    BatchTier::L1Summary,
                    BatchTier::L2Episode,
                    BatchTier::L3Alert,
                ]
            };
            let mut prior = Vec::new();
            for &tier in tiers {
                if let Some(c) = state.cursors.get(&key(&stream, tier)).cloned()
                    && c.pos.end_byte > 0
                {
                    if clio_fs::compute::checkpoint_present(&dir, &c.pos)? {
                        prior.push(c);
                    } else {
                        self.gap(state, &stream, tier, "rollback", &c.pos)?;
                    }
                }
            }
            let floor = if prior.len() == tiers.len() {
                prior
                    .iter()
                    .map(|c| (c.pos.generation, c.pos.end_byte))
                    .min()
            } else {
                None
            };
            let issues = clio_fs::compute::visit_committed_from(
                &dir,
                0,
                true,
                floor.map_or(0, |x| x.0),
                |p, rec, def| {
                    if failure.is_some() {
                        return;
                    }
                    let result = (|| -> Result<()> {
                        for c in &mut prior {
                            if c.pos.generation == p.generation
                                && p.end_byte == c.pos.end_byte
                                && p.epoch == c.pos.epoch
                            {
                                c.pos.end_byte = 0;
                            }
                            if c.pos.end_byte > 0
                                && (p.generation, p.end_byte) >= (c.pos.generation, c.pos.end_byte)
                            {
                                self.gap(state, &stream, c.tier, "source_gap", &c.pos)?;
                                c.pos.end_byte = 0;
                            }
                        }
                        last = Some(p.clone());
                        if floor.is_some_and(|min| (p.generation, p.end_byte) < min) {
                            return Ok(());
                        }
                        let row = rec.to_row(def);
                        let received = if rec.received_unix_nano == 0 {
                            row.ts_ms
                        } else {
                            rec.received_unix_nano / 1_000_000
                        };
                        let (tier, item) = if self.allow_raw_relay && self.relay_url.is_some() {
                            (BatchTier::RawRelay, json!(row))
                        } else if let Some(key) =
                            row.fields.get("clio.episode_key").and_then(Value::as_str)
                        {
                            (
                                BatchTier::L2Episode,
                                json!({"service":row.service,"episode_key":key,"state":row.fields.get("clio.episode.state").and_then(Value::as_str),"ts_ms":row.ts_ms}),
                            )
                        } else {
                            (
                                if row.level >= clio_core::Severity::Error {
                                    BatchTier::L3Alert
                                } else {
                                    BatchTier::L1Summary
                                },
                                json!({"service":row.service,"severity":row.level.as_str(),"ts_ms":row.ts_ms,"count":1}),
                            )
                        };

                        let k = key(&stream, tier);
                        if received < state.watermark
                            || state.cursors.get(&k).is_some_and(|c| {
                                (p.generation, p.end_byte) <= (c.pos.generation, c.pos.end_byte)
                            })
                        {
                            return Ok(());
                        }
                        let n = serde_json::to_vec(&item)?.len() as u64;
                        let chunk = chunks.entry(tier).or_default();
                        if chunk.last.as_ref().is_some_and(|q| {
                            q.generation != p.generation
                                || q.epoch != p.epoch
                                || chunk.size + n + 2 > l.max_batch_bytes
                        }) {
                            self.enqueue(state, &stream, tier, std::mem::take(chunk))?;
                            self.trim(state, l)?;
                        }
                        if n + 2 > l.max_batch_bytes {
                            self.gap(state, &stream, tier, "oversized", p)?;
                            let evidence = serde_json::to_vec(
                                &json!({"bytes":n,"sha256":clio_core::batch::digest(item.to_string().as_bytes()),"position":p}),
                            )?;
                            if evidence.len() as u64 <= l.max_rejected_bytes {
                                durable::save(&self.spool_dir.join("last.quarantine"), &evidence)?;
                            }
                            return Ok(());
                        }
                        if chunk.items.is_empty() {
                            chunk.start = p.start_byte;
                            chunk.min = received;
                        }
                        chunk.min = chunk.min.min(received);
                        chunk.max = chunk.max.max(received);
                        chunk.last = Some(p.clone());
                        chunk.size += n + 1;
                        chunk.items.push(item);
                        Ok(())
                    })();
                    failure = result.err();
                },
            )?;
            if let Some(e) = failure {
                return Err(e);
            }
            for c in prior {
                if c.pos.end_byte > 0 {
                    self.gap(state, &stream, c.tier, "rollback", &c.pos)?;
                }
            }
            if !issues.is_empty()
                && !state
                    .gaps
                    .iter()
                    .any(|g| g["stream_id"] == stream && g["reason"] == "pruned")
            {
                changed = true;
                state.loss_count += 1;
                state
                    .gaps
                    .push(json!({"reason":"pruned","stream_id":stream,"issues":issues}));
            }
            for (tier, chunk) in chunks {
                if !chunk.items.is_empty() {
                    self.enqueue(state, &stream, tier, chunk)?;
                }
            }
            if let Some(p) = last {
                for &tier in tiers {
                    if state
                        .cursors
                        .get(&key(&stream, tier))
                        .is_none_or(|c| c.pos != p)
                    {
                        state.advance(&stream, tier, p.clone());
                        changed = true;
                    }
                }
            }
        }
        let missing = state
            .cursors
            .values()
            .filter(|c| c.pos.end_byte > 0 && !listed.contains(&c.stream_id))
            .cloned()
            .collect::<Vec<_>>();
        for c in missing {
            self.gap(state, &c.stream_id, c.tier, "missing", &c.pos)?;
        }
        state.watermark = 0;
        if changed {
            if state.gaps.len() > 128 {
                state.gaps.drain(..state.gaps.len() - 128);
            }
            self.save(state)?;
        }
        Ok(())
    }
    fn gap(
        &self,
        state: &mut State,
        stream: &str,
        tier: BatchTier,
        reason: &str,
        p: &Position,
    ) -> Result<()> {
        state.loss_count += 1;
        state
            .gaps
            .push(json!({"reason":reason,"stream_id":stream,"tier":tier,"position":p}));
        if state.gaps.len() > 128 {
            state.gaps.remove(0);
        }
        let mut reset = p.clone();
        if reason != "oversized" {
            reset.generation = 0;
            reset.end_byte = 0;
        }
        state.advance(stream, tier, reset);
        self.save(state)
    }
    fn enqueue(
        &self,
        state: &mut State,
        stream: &str,
        tier: BatchTier,
        chunk: Chunk,
    ) -> Result<()> {
        let pos = chunk.last.context("empty chunk")?;
        let items = &chunk.items;
        let ts = chunk.min;
        let to_ms = chunk.max.saturating_add(1);
        let range = SourceRange {
            stream_id: stream.into(),
            epoch: pos.epoch.clone(),
            start_generation: pos.generation,
            end_generation: pos.generation,
            start_byte: chunk.start,
            end_byte: pos.end_byte,
        };
        let bytes = serde_json::to_vec(items)?;
        let batch = Batch::seal(
            BatchEnvelopeV1 {
                source_range: Some(range),
                v: 1,
                batch_id: String::new(),
                node_id: self.node_id.clone().context("missing node")?,
                tier,
                signal: "logs".into(),
                created_ms: now_epoch_ms(),
                from_ms: ts,
                to_ms,
                payload_encoding: PayloadEncoding::Json,
                payload_sha256: String::new(),
                encoded_bytes: 0,
                decoded_bytes: bytes.len() as u64,
                item_count: items.len() as u64,
            },
            &bytes,
        );
        clio_meta::emit(clio_meta::Event::Spool(batch.envelope.encoded_bytes));
        let p = self.spool_dir.join(&batch.envelope.batch_id);
        for ext in ["inflight", "rejected", "ready"] {
            if p.with_extension(ext).try_exists()? {
                return Ok(());
            }
        }
        let marker_byte = pos.marker_byte;
        let last_ordinal = pos.last_ordinal;
        let revision = state.advance(stream, tier, pos);
        durable::save(
            &p.with_extension("ready"),
            &serde_json::to_vec(&LocalBatch {
                batch,
                last_ordinal,
                marker_byte,
                revision,
            })?,
        )?;
        self.save(state)?;
        Ok(())
    }
    pub fn drain(&self, once: bool, continuous: bool) -> Result<Status> {
        let l = self.check()?;
        let _owner =
            durable::owner(&self.spool_dir).context("spool already owned or inaccessible")?;
        #[cfg(target_os = "linux")]
        if self.priority_isolation {
            for (cmd, args) in [
                ("renice", vec!["10", "-p"]),
                ("ionice", vec!["-c", "3", "-p"]),
            ] {
                let _ = std::process::Command::new(cmd)
                    .args(args)
                    .arg(std::process::id().to_string())
                    .output();
            }
        }
        let mut state = self.status()?.state;
        let mut pace = send::Pacer::new(l.max_rate_bytes_per_sec);
        loop {
            self.seal(&mut state, l)?;
            self.trim(&mut state, l)?;
            let progress = self.deliver(&mut state, l, &mut pace)?;
            if progress {
                clio_meta::emit(clio_meta::Event::Relay(1));
            }
            self.trim(&mut state, l)?;
            if once || (!continuous && !progress) {
                return self.status();
            }
            if !progress {
                thread::sleep(Duration::from_secs(1));
            }
        }
    }
}
// Peek only at the version before interpreting any v1 fields.
#[derive(Deserialize)]
struct Header {
    envelope: Version,
}
#[derive(Deserialize)]
struct Version {
    v: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profiles_eviction_and_future_versions() {
        let dir = std::env::temp_dir().join(format!("clio-evict-{}", std::process::id()));
        let mut cfg: ShipConfig = toml::from_str(
            "data_dir='.'\nnode_id='n'\nspool_dir='queue'\nhub_url='https://hub.example'",
        )
        .unwrap();
        cfg.spool_dir = dir.clone();
        for (profile, capacity, rate, n, batch) in [
            (Profile::Tiny, 32, 64, 1, 256),
            (Profile::Standard, 512, 1024, 2, 1024),
            (Profile::Generous, 4096, 16384, 4, 4096),
        ] {
            cfg.profile = profile;
            let l = cfg.check().unwrap();
            assert_eq!(
                (
                    l.max_bytes,
                    l.max_rate_bytes_per_sec,
                    l.concurrency,
                    l.max_batch_bytes
                ),
                (capacity << 20, rate << 10, n, batch << 10)
            );
        }
        for policy in [Eviction::DropLowestPriority, Eviction::DropOldest] {
            cfg.eviction_policy = policy;
            let owner = durable::owner(&dir).unwrap();
            assert!(durable::owner(&dir).is_err());
            fs::write(
                dir.join("future.ready"),
                r#"{"envelope":{"v":2},"payload":"unknown"}"#,
            )
            .unwrap();
            for (ts, tier) in [
                (1, BatchTier::L3Alert),
                (2, BatchTier::L1Summary),
                (3, BatchTier::RawRelay),
            ] {
                cfg.enqueue(
                    &mut State::default(),
                    "test",
                    tier,
                    Chunk {
                        min: ts,
                        max: ts,
                        items: vec![json!({})],
                        last: Some(Position {
                            generation: 1,
                            start_byte: 0,
                            end_byte: ts,
                            epoch: None,
                            last_ordinal: ts,
                            marker_byte: 0,
                        }),
                        ..Default::default()
                    },
                )
                .unwrap();
                let (_, files) = cfg.scan().unwrap();
                let p = &files.iter().find(|e| e.tier == tier).unwrap().path;
                let mut b = serde_json::from_slice::<LocalBatch>(&fs::read(p).unwrap())
                    .unwrap()
                    .batch;
                b.envelope.created_ms = ts;
                durable::save(p, &serde_json::to_vec(&b).unwrap()).unwrap();
                if ts == 3 {
                    durable::rename(p, &p.with_extension("inflight")).unwrap();
                }
            }
            let s = cfg.status().unwrap();
            let mut l = cfg.limits();
            l.max_bytes = s.ready.bytes + s.unknown.bytes + s.inflight.bytes - 1;
            cfg.trim(&mut State::default(), l).unwrap();
            let (s, files) = cfg.scan().unwrap();
            assert_eq!(
                (
                    s.ready.count,
                    s.inflight.count,
                    s.unknown.count,
                    s.state.evicted_batches
                ),
                (1, 1, 1, 1)
            );
            assert_eq!(
                files.iter().find(|e| e.is("ready")).unwrap().tier,
                match policy {
                    Eviction::DropOldest => BatchTier::L1Summary,
                    Eviction::DropLowestPriority => BatchTier::L3Alert,
                }
            );
            drop(owner);
            fs::remove_dir_all(&dir).unwrap();
        }
    }
}

#[test]
fn cursor_recovery_migration_gaps_and_quarantine() {
    use clio_core::{LocalSink, LogRecord};
    let root = std::env::temp_dir().join(format!("clio-source-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let dir = root.join("logs/api");
    let mut cfg: ShipConfig = toml::from_str(
        "data_dir='.'\nnode_id='n'\nspool_dir='queue'\nhub_url='https://hub.example'",
    )
    .unwrap();
    cfg.spool_dir = root.join("queue");
    cfg.data_dir = Some(root.clone());
    let _lock = durable::owner(&cfg.spool_dir).unwrap();
    let write = |path: &Path, rows: &[(u64, u8)]| {
        let mut store = clio_fs::LogFsStore::open(path, None).unwrap();
        for &(ts, severity) in rows {
            let rec = LogRecord {
                severity_number: Some(severity),
                received_unix_nano: ts * 1_000_000,
                ..Default::default()
            };
            store.write(&rec, None).unwrap();
        }
        store.flush().unwrap();
    };
    write(&dir, &[(1, 9), (2, 9), (2, 9), (2, 17)]);
    write(&root.join("logs/web"), &[(2, 9)]);
    let mut limits = cfg.limits();
    limits.max_batch_bytes = 100;
    let mut state = State {
        watermark: 2,
        ..Default::default()
    };
    cfg.seal(&mut state, limits).unwrap();
    let (status, files) = cfg.scan().unwrap();
    assert_eq!(status.ready.count, 4);
    assert_eq!(status.state.cursors.len(), 6);
    let mut ids = std::collections::BTreeSet::new();
    for e in &files {
        let b: LocalBatch = serde_json::from_slice(&fs::read(&e.path).unwrap()).unwrap();
        assert!(ids.insert(b.batch.envelope.batch_id));
        assert_eq!(b.batch.envelope.from_ms, 2);
        if e.tier == BatchTier::L3Alert {
            durable::remove(&e.path).unwrap();
        }
    }
    // Simulate losing state after summary publication and before alert publication.
    cfg.save(&State {
        watermark: 2,
        ..Default::default()
    })
    .unwrap();
    let mut recovered = cfg.status().unwrap().state;
    cfg.seal(&mut recovered, limits).unwrap();
    assert_eq!(cfg.status().unwrap().ready.count, 4);
    write(&dir, &[(2, 17)]);
    cfg.seal(&mut recovered, limits).unwrap();
    assert_eq!(cfg.status().unwrap().ready.count, 5);
    assert_eq!(recovered.loss_count, 0);
    write(&dir, &[(3, 9)]);
    limits.max_batch_bytes = 1;
    cfg.seal(&mut recovered, limits).unwrap();
    assert_eq!(recovered.loss_count, 1);
    assert!(cfg.spool_dir.join("last.quarantine").exists());
    fs::remove_dir_all(&dir).unwrap();
    write(&dir, &[(4, 9)]);
    cfg.seal(&mut recovered, limits).unwrap();
    assert!(recovered.gaps.iter().any(|g| g["reason"] == "rollback"));
    fs::remove_dir_all(root).unwrap();
}
