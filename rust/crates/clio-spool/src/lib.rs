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
    watermark: u64,
    evicted_batches: u64,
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
                let b: Batch = serde_json::from_slice(&fs::read(&path)?)?;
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
        // Keep an oldest prefix by receive time, including late event timestamps.
        // Discard whole milliseconds from the in-memory tail only. The next
        // cycle rereads that tail after the durable prefix has been sealed.
        let mut groups: BTreeMap<u64, (usize, Vec<(BatchTier, Value)>)> = BTreeMap::new();
        let mut pending = 0;
        let mut stop = u64::MAX;
        let cap = (l.max_batch_bytes as usize * 4).clamp(1 << 20, 64 << 20);
        for dir in dirs {
            let issues = clio_fs::compute::visit_history(
                &dir,
                state.watermark,
                |row, _, received| {
                    if received < state.watermark || received >= stop {
                        return;
                    }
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
                    let n = item.to_string().len() + 128;
                    let group = groups.entry(received).or_default();
                    group.0 += n;
                    group.1.push((tier, item));
                    pending += n;
                    while pending > cap {
                        let (ts, (size, _)) = groups.pop_last().unwrap();
                        stop = ts;
                        pending -= size;
                    }
                },
            )?;
            ensure!(
                !issues.iter().any(|v| v.contains("unreadable")),
                "unreadable source"
            );
        }
        ensure!(
            stop == u64::MAX || !groups.is_empty(),
            "source millisecond exceeds scan budget"
        );
        let mut watermark = state.watermark;
        let mut chunks: BTreeMap<BatchTier, (u64, u64, u64, Vec<Value>)> = BTreeMap::new();
        for (ts, (_, items)) in groups {
            for (tier, item) in items {
                let n = serde_json::to_vec(&item)?.len() as u64;
                ensure!(n + 2 <= l.max_batch_bytes, "oversized source item");
                let (start, last, size, chunk) = chunks.entry(tier).or_insert((ts, ts, 1, vec![]));
                if *size + n + 1 > l.max_batch_bytes {
                    self.enqueue(*start, *last + 1, tier, chunk)?;
                    chunk.clear();
                    *start = ts;
                    *size = 1;
                }
                *last = ts;
                *size += n + 1;
                chunk.push(item);
            }
            watermark = ts + 1;
        }
        for (tier, (start, last, _, chunk)) in chunks {
            self.enqueue(start, last + 1, tier, &chunk)?;
        }
        if watermark != state.watermark {
            state.watermark = watermark;
            self.save(state)?;
        }
        Ok(())
    }
    fn enqueue(&self, ts: u64, to_ms: u64, tier: BatchTier, items: &[Value]) -> Result<()> {
        let bytes = serde_json::to_vec(items)?;
        let batch = Batch::seal(
            BatchEnvelopeV1 {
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
        let p = self.spool_dir.join(&batch.envelope.batch_id);
        for ext in ["inflight", "rejected", "ready"] {
            if p.with_extension(ext).try_exists()? {
                return Ok(());
            }
        }
        durable::save(&p.with_extension("ready"), &serde_json::to_vec(&batch)?)?;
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
            let before = state.watermark;
            self.seal(&mut state, l)?;
            self.trim(&mut state, l)?;
            let progress = self.deliver(&mut state, l, &mut pace)?;
            self.trim(&mut state, l)?;
            if once || (!continuous && !progress && before == state.watermark) {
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
                cfg.enqueue(ts, ts + 1, tier, &[json!({})]).unwrap();
                let (_, files) = cfg.scan().unwrap();
                let p = &files.iter().find(|e| e.tier == tier).unwrap().path;
                let mut b: Batch = serde_json::from_slice(&fs::read(p).unwrap()).unwrap();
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
