use super::{
    BTreeMap, BTreeSet, Deserialize, Digest, EvidenceAccess, File, Frame, Hash, Loss, MAX_FRAME,
    MAX_MANIFEST, Manifest, Path, PathBuf, Position, ROOT, Record, Sample, Serialize, Sha256,
    codec, fs, hash, invalid, io, secure, small,
};
use std::hash::BuildHasher;
use std::io::{Seek, SeekFrom, Write};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_series: usize,
    pub max_labels: usize,
    pub resident_bytes: usize,
    pub overlap_bytes: usize,
    pub overlap_chunks: usize,
    pub late_window_ms: u64,
    pub block_width_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_series: 30_000,
            max_labels: 100_000,
            resident_bytes: 32 << 20,
            overlap_bytes: 2 << 20,
            overlap_chunks: 256,
            late_window_ms: 3_600_000,
            block_width_ms: 3_600_000,
        }
    }
}
impl Limits {
    pub fn validate(&self) -> io::Result<()> {
        if !(3_600_000..=7_200_000).contains(&self.block_width_ms)
            || self.max_series == 0
            || self.max_labels == 0
            || self.overlap_bytes == 0
            || self.overlap_chunks == 0
            || self.late_window_ms == 0
            || self.late_window_ms.checked_mul(1_000_000).is_none()
            || self.overlap_bytes > self.resident_bytes
            || self.resident_bytes < 4096
            || self
                .max_series
                .saturating_mul(256)
                .saturating_add(self.max_labels.saturating_mul(80))
                .saturating_add(self.overlap_bytes)
                > self.resident_bytes
            || self.overlap_chunks > self.overlap_bytes
        {
            return Err(io::Error::other("inconsistent raw metric limits"));
        }
        Ok(())
    }
}
#[derive(Default)]
pub struct Outcome {
    pub accepted: Vec<usize>,
    pub rejected: u64,
    pub reason: Option<String>,
    pub position: Option<Position>,
}

// Count serialized bytes without allocating another copy of shared labels.
// Charge tree nodes, the pending record and the temporary postings separately.
fn charge(sample: &Sample) -> io::Result<usize> {
    #[derive(Default)]
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut bytes = Counter::default();
    serde_json::to_writer(&mut bytes, sample)?;
    let series = &sample.series;
    let pairs = series.resource.len() + series.labels.len() + series.scope_labels.len();
    Ok(bytes
        .0
        .saturating_add(512)
        .saturating_add(pairs.saturating_mul(128)))
}

#[derive(Default)]
struct Catalog {
    heads: BTreeMap<Hash, u64>,
    labels: BTreeSet<Hash>,
    services: BTreeSet<Hash>,
    // Bound pending late contributions separately for each time partition.
    late: BTreeMap<u64, (usize, usize)>,
}
impl Catalog {
    fn bytes(&self) -> usize {
        128 * (self.heads.len() + self.services.len() + self.late.len()) + 80 * self.labels.len()
    }
}

pub struct Writer {
    root: PathBuf,
    access: EvidenceAccess,
    _owner: File,
    m: Manifest,
    limits: Limits,
    catalog: Catalog,
    failed: bool,
}

#[cfg(test)]
thread_local! {pub(super) static FAIL:std::cell::Cell<&'static str>=const{std::cell::Cell::new("")};}
#[cfg_attr(not(test), allow(clippy::unnecessary_wraps, unused_variables))]
pub(crate) fn boundary(point: &str) -> io::Result<()> {
    #[cfg(test)]
    if FAIL.get() == point {
        return Err(io::Error::other("injected raw publication failure"));
    }
    Ok(())
}
fn epoch() -> String {
    let random = || std::collections::hash_map::RandomState::new().hash_one(0u64);
    format!("{:016x}{:016x}", random(), random())
}
const UNCERTAIN_LOSS: &str = "uncertain OTLP loss on recovery";
impl Manifest {
    fn loss(&mut self, mut l: Loss) {
        if self.losses.len() >= 254 && l.cause != UNCERTAIN_LOSS {
            // A single conservative catch-all prevents unbounded source churn.
            l.source = "*".into();
            l.cause = "coalesced OTLP loss".into();
        }
        if let Some(old) = self
            .losses
            .iter_mut()
            .find(|x| x.source == l.source && x.cause == l.cause)
        {
            old.from_ns = old.from_ns.min(l.from_ns);
            old.through_ns = old.through_ns.max(l.through_ns);
            old.count = old.count.saturating_add(l.count);
        } else {
            self.losses.push(l);
        }
    }
    fn wal_bytes(&self) -> usize {
        self.frames
            .iter()
            .filter(|f| !f.block)
            .map(|f| f.decoded)
            .sum()
    }
}
impl Writer {
    pub fn open(
        dir: &Path,
        access: EvidenceAccess,
        limits: Limits,
        now_ns: u64,
    ) -> io::Result<Self> {
        limits.validate()?;
        let root = dir.join(ROOT);
        secure::ensure_dir_with_access(&root, access)?;
        secure::sync_dir(dir)?;
        let owner = secure::open_private_file_rw(&root.join("owner.lock"), true)?;
        owner.try_lock().map_err(io::Error::other)?;
        let width_ns = limits.block_width_ms * 1_000_000;
        let m = if root.join("CURRENT").try_exists()? {
            Manifest::load(&root)?
        } else {
            // A missing pointer after an established incarnation must never reset high.
            if root.join("ESTABLISHED").try_exists()?
                || root.join("UNCERTAIN").try_exists()?
                    && small(&root.join("UNCERTAIN"), 1)? == b"E"
            {
                return Err(invalid());
            }
            Manifest {
                version: 1,
                width_ns,
                epoch: epoch(),
                cutover_ns: now_ns,
                ..Manifest::default()
            }
        };
        if m.width_ns != width_ns {
            return Err(io::Error::other(
                "raw block width differs from published width",
            ));
        }
        let mut w = Self {
            root,
            access,
            _owner: owner,
            m,
            limits,
            catalog: Catalog::default(),
            failed: false,
        };
        w.rebuild()?;
        if w.root.join("UNCERTAIN").try_exists()? {
            w.m.loss(Loss {
                source: "*".into(),
                cause: UNCERTAIN_LOSS.into(),
                from_ns: 0,
                through_ns: u64::MAX,
                count: 0,
            });
        }
        secure::sync_dir(&w.root)?;
        w.reclaim()?;
        Ok(w)
    }
    #[must_use]
    pub fn position(&self) -> Option<Position> {
        (!self.failed && self.m.high > 0).then(|| self.m.position())
    }
    fn rebuild(&mut self) -> io::Result<()> {
        let mut c = Catalog::default();
        let mut count = 0;
        for f in &self.m.frames {
            for r in f.read(&self.root)? {
                let s = &r.sample;
                let key = hash(&serde_json::to_vec(&s.series)?);
                let last = c.heads.entry(key).or_default();
                if s.event_ns < *last && !f.block {
                    let late = c.late.entry(s.event_ns / self.m.width_ns).or_default();
                    late.0 += 1;
                    late.1 += charge(s)?;
                }
                *last = (*last).max(s.event_ns);
                c.services.insert(hash(s.series.service.as_bytes()));
                c.labels.extend(codec::labels(&s.series)?);
                if c.bytes() > self.limits.resident_bytes {
                    return Err(io::Error::other("retained catalog exceeds resident budget"));
                }
                count += 1;
            }
        }
        if count != self.m.high - self.m.pruned {
            return Err(invalid());
        }
        self.catalog = c;
        Ok(())
    }
    fn reclaim(&self) -> io::Result<()> {
        let live: BTreeSet<_> = self.m.frames.iter().map(Frame::name).collect();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let generated = ["wal-", "block-", "manifest-"].iter().any(|p| {
                name.strip_prefix(p)
                    .is_some_and(|n| n.split('-').all(|s| s.parse::<u64>().is_ok()))
            });
            if generated && name != self.m.name() && !live.contains(name.as_ref())
                || name.starts_with('.') && name.ends_with(".tmp")
            {
                fs::remove_file(entry.path())?;
            }
        }
        if let Some(f) = self.m.frames.iter().rev().find(|f| !f.block) {
            let wal = secure::open_evidence_file_rw(&self.root.join(f.name()), false, self.access)?;
            let len = f.offset.checked_add(f.len).ok_or_else(invalid)?;
            if wal.metadata()?.len() > len {
                wal.set_len(len)?;
                wal.sync_all()?;
            }
        }
        secure::sync_dir(&self.root)
    }
    fn admit(
        &mut self,
        sample: &Sample,
        parts: &mut BTreeSet<(Hash, u64)>,
        pending: usize,
        max_services: usize,
        wal_limit: usize,
    ) -> Result<usize, &'static str> {
        if !sample.valid()
            || sample.series.name.is_empty()
            || sample.series.name.len() > 256
            || sample.series.unit.len() > 64
            || sample.series.service.len() > 128
        {
            return Err("invalid raw metric");
        }
        let service = hash(sample.series.service.as_bytes());
        let partition = sample.event_ns / self.m.width_ns;
        let catalog = &mut self.catalog;
        let limits = &self.limits;
        if parts.len() >= 128 && !parts.contains(&(service, partition)) {
            return Err("metric partition fanout");
        }
        if catalog.services.len() >= max_services && !catalog.services.contains(&service) {
            return Err("metric service limit");
        }
        let mem = "raw resident byte limit";
        let bytes = charge(sample).map_err(|_| mem)?;
        if pending.saturating_add(bytes) > wal_limit {
            return Err("raw WAL workspace limit");
        }
        if pending + bytes > MAX_FRAME / 2
            || catalog.bytes() + pending + bytes > limits.resident_bytes
        {
            return Err(mem);
        }
        let id = hash(&serde_json::to_vec(&sample.series).map_err(|_| mem)?);
        let last = catalog.heads.get(&id);
        if last.is_none() && catalog.heads.len() >= limits.max_series {
            return Err("raw series limit");
        }
        let labels = codec::labels(&sample.series).map_err(|_| mem)?;
        let extra = labels.difference(&catalog.labels).count();
        if catalog.labels.len() + extra > limits.max_labels {
            return Err("raw label limit");
        }
        if catalog.bytes() + pending + bytes + 384 + 80 * extra > limits.resident_bytes {
            return Err(mem);
        }
        if let Some(&t) = last
            && sample.event_ns < t
        {
            if t - sample.event_ns > limits.late_window_ms * 1_000_000 {
                return Err("raw lateness limit");
            }
            let (n, b) = catalog.late.get(&partition).copied().unwrap_or_default();
            if n >= limits.overlap_chunks || b + bytes > limits.overlap_bytes {
                return Err("raw overlap limit");
            }
            catalog.late.insert(partition, (n + 1, b + bytes));
        }
        catalog.labels.extend(labels);
        catalog.services.insert(service);
        parts.insert((service, partition));
        let head = catalog.heads.entry(id).or_default();
        *head = (*head).max(sample.event_ns);
        Ok(bytes)
    }
}

/// Maximum total bytes in this root during publication (including old files).
/// The caller reserves the difference from current usage in the global budget.
#[derive(Clone, Copy)]
pub struct Budget {
    pub peak: u64,
    pub max_services: usize,
    pub now_ns: u64,
    pub cutoff_ns: u64,
}

impl Budget {
    // Keep space for a replacement partition and both manifests, even while
    // a reader holds the previous generation. The global reservation may be
    // smaller than the metric cap, so bound the reserve on larger stores.
    fn retained(self) -> u64 {
        self.peak - self.peak.div_ceil(3).min(16 << 20)
    }
}

impl Writer {
    pub fn bytes(&self) -> io::Result<u64> {
        fs::read_dir(&self.root)?.try_fold(0u64, |n, e| Ok(n.saturating_add(e?.metadata()?.len())))
    }
    fn room(&self, peak: u64, extra: usize) -> io::Result<()> {
        if self.bytes()?.saturating_add(extra as u64) > peak {
            return Err(io::Error::other("raw metric disk budget"));
        }
        Ok(())
    }
    fn begin(&mut self, peak: u64) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("raw writer needs recovery"));
        }
        self.failed = true;
        // If no new bytes can be written, move the established marker in
        // place. An existing CURRENT still identifies the durable prefix.
        let pending = self.root.join("UNCERTAIN");
        if let Err(error) = self
            .room(peak, 1)
            .and_then(|()| secure::atomic_write_evidence(&pending, b"1", self.access))
        {
            let established = self.root.join("ESTABLISHED");
            if established.try_exists()? && !pending.try_exists()? {
                fs::rename(established, pending)?;
                secure::sync_dir(&self.root)?;
            }
            return Err(error);
        }
        self.m.generation = self.m.generation.checked_add(1).ok_or_else(invalid)?;
        Ok(())
    }
    fn publish(&mut self, peak: u64) -> io::Result<()> {
        let data = serde_json::to_vec(&self.m)?;
        if data.len() > MAX_MANIFEST {
            return Err(invalid());
        }
        let pointer = serde_json::to_vec(&(self.m.generation, hash(&data)))?;
        self.room(peak, data.len() + pointer.len() + 1)?;
        boundary("manifest")?;
        secure::atomic_write_evidence(&self.root.join(self.m.name()), &data, self.access)?;
        if small(&self.root.join(self.m.name()), MAX_MANIFEST)? != data {
            return Err(invalid());
        }
        boundary("manifest_synced")?;
        secure::atomic_write_evidence(&self.root.join("CURRENT"), &pointer, self.access)?;
        boundary("current_synced")?;
        if !self.root.join("ESTABLISHED").try_exists()? {
            secure::atomic_write_evidence(&self.root.join("ESTABLISHED"), b"E", self.access)?;
        }
        boundary("reclaim")?;
        self.reclaim()?;
        fs::remove_file(self.root.join("UNCERTAIN"))?;
        secure::sync_dir(&self.root)?;
        self.failed = false;
        Ok(())
    }
    fn write_frame(&mut self, rows: &[Record], block: bool, peak: u64) -> io::Result<()> {
        let first = rows.iter().map(|r| r.sequence).min().ok_or_else(invalid)?;
        let last = rows.iter().map(|r| r.sequence).max().ok_or_else(invalid)?;
        let (file, offset) = if block {
            (first, 0)
        } else {
            self.m
                .frames
                .iter()
                .rev()
                .find(|f| !f.block)
                .map_or((self.m.generation, 0), |f| (f.file, f.offset + f.len))
        };
        let data = if block {
            codec::block(rows)?
        } else {
            serde_json::to_vec(rows)?
        };
        let bytes = zstd::bulk::compress(&data, 1)?;
        let f = Frame {
            block,
            generation: self.m.generation,
            file,
            offset,
            len: bytes.len() as u64,
            decoded: data.len(),
            digest: hash(&bytes),
            first,
            last,
            count: rows.len() as u64,
            min_ns: rows
                .iter()
                .map(|r| r.sample.event_ns)
                .min()
                .ok_or_else(invalid)?,
            max_ns: rows
                .iter()
                .map(|r| r.sample.event_ns)
                .max()
                .ok_or_else(invalid)?,
        };
        let path = self.root.join(f.name());
        self.room(peak, bytes.len())?;
        if block {
            boundary("block")?;
            secure::atomic_write_evidence(&path, &bytes, self.access)?;
            boundary("block_synced")?;
        } else {
            let mut wal = secure::open_evidence_file_rw(&path, true, self.access)?;
            if wal.metadata()?.len() != offset {
                return Err(invalid());
            }
            wal.seek(SeekFrom::Start(offset))?;
            boundary("wal")?;
            let (head, tail) = bytes.split_at(bytes.len() / 2);
            wal.write_all(head)?;
            boundary("short_wal")?;
            wal.write_all(tail)?;
            boundary("wal_written")?;
            wal.sync_all()?;
            secure::sync_dir(&self.root)?;
            boundary("wal_synced")?;
        }
        let mut actual = f.read(&self.root)?;
        actual.sort_unstable_by_key(Record::key);
        let mut expected: Vec<_> = rows.iter().collect();
        expected.sort_unstable_by_key(|r| r.key());
        if serde_json::to_vec(&actual)? != serde_json::to_vec(&expected)? {
            return Err(invalid());
        }
        self.m.frames.push(f);
        Ok(())
    }

    /// Seal pending WAL frames and merge bounded overlaps into fresh immutable blocks.
    pub fn compact(&mut self, b: Budget) -> io::Result<()> {
        self.begin(b.peak)?;
        let mut partitions = BTreeMap::<u64, Vec<Record>>::new();
        let width = self.m.width_ns;
        let old = std::mem::take(&mut self.m.frames);
        for f in old.iter().filter(|f| !f.block) {
            for r in f.read(&self.root)? {
                partitions
                    .entry(r.sample.event_ns / width)
                    .or_default()
                    .push(r);
            }
        }
        let mut workspace = self.limits.resident_bytes.min(4 << 20) / 2;
        for f in old.into_iter().filter(|f| f.block) {
            if let Some(group) = partitions.get_mut(&(f.min_ns / width))
                && f.decoded <= workspace
            {
                workspace -= f.decoded;
                group.extend(f.read(&self.root)?);
            } else {
                self.m.frames.push(f);
            }
        }
        for mut group in partitions.into_values() {
            group.sort_unstable_by_key(Record::key);
            self.write_frame(&group, true, b.peak)?;
        }
        boundary("compacted")?;
        let previous = self.m.pruned;
        self.prune(b);
        self.publish(b.peak)?;
        if previous == self.m.pruned {
            self.catalog.late.clear();
        } else if let Err(e) = self.rebuild() {
            self.failed = true;
            return Err(e);
        }
        Ok(())
    }

    fn prune(&mut self, b: Budget) {
        self.m.frames.sort_by_key(|f| f.max_ns);
        let mut used = self.m.frames.iter().map(|f| f.len).sum::<u64>()
            + serde_json::to_vec(&self.m).map_or(u64::MAX / 2, |buf| buf.len() as u64)
            + 256;
        self.m.frames.retain(|f| {
            if f.block && (f.max_ns < b.cutoff_ns || used > b.retained()) {
                used -= f.len;
                self.m.pruned += f.count;
                self.m.pruned_through =
                    Some(self.m.pruned_through.unwrap_or_default().max(f.max_ns));
                false
            } else {
                true
            }
        });
        self.m.losses.retain(|l| l.through_ns >= b.cutoff_ns);
    }

    pub fn maintain(&mut self, b: Budget) -> io::Result<()> {
        let seal = self.m.frames.iter().any(|f| {
            f.max_ns < b.cutoff_ns
                || (!f.block && f.min_ns / self.m.width_ns < b.now_ns / self.m.width_ns)
        }) || self.m.wal_bytes() >= self.limits.resident_bytes.min(4 << 20) / 4
            || self.m.wal_bytes() as u64 > b.peak / 16
            || self.m.frames.iter().filter(|f| !f.block).count() >= 64
            || self.bytes()? > b.retained();
        if seal {
            self.compact(b)?;
        }
        Ok(())
    }

    /// Inputs are streamed to avoid expanding shared request metadata before admission.
    pub fn append(
        &mut self,
        points: impl IntoIterator<Item = Result<Sample, Loss>>,
        losses: impl IntoIterator<Item = Loss>,
        b: Budget,
    ) -> io::Result<Outcome> {
        self.maintain(b)?;
        self.begin(b.peak)?;
        for loss in losses {
            self.m.loss(loss);
        }
        let mut result = Outcome::default();
        let mut rows = vec![];
        let mut pending = self.m.wal_bytes();
        let wal_limit = usize::try_from(b.peak / 8).unwrap_or(usize::MAX);
        let mut partitions = BTreeSet::new();
        for (i, item) in points.into_iter().enumerate() {
            let loss = match item {
                Err(loss) => loss,
                Ok(s) => {
                    let decision = if s.event_ns < b.cutoff_ns {
                        Err("expired raw metric")
                    } else if s.event_ns > b.now_ns.saturating_add(300_000_000_000) {
                        Err("future raw metric")
                    } else {
                        self.admit(&s, &mut partitions, pending, b.max_services, wal_limit)
                    };
                    match decision {
                        Ok(bytes) => {
                            pending += bytes;
                            self.m.high = self.m.high.checked_add(1).ok_or_else(invalid)?;
                            rows.push(Record {
                                sequence: self.m.high,
                                sample: s,
                            });
                            result.accepted.push(i);
                            continue;
                        }
                        Err(cause) => Loss {
                            source: format!("{:x}", Sha256::digest(s.series.service.as_bytes())),
                            cause: cause.into(),
                            from_ns: s.event_ns,
                            through_ns: s.event_ns,
                            count: 1,
                        },
                    }
                }
            };
            result.rejected += loss.count;
            result.reason.get_or_insert_with(|| loss.cause.clone());
            self.m.loss(loss);
        }
        if !rows.is_empty() {
            self.write_frame(&rows, false, b.peak)?;
            result.position = Some(self.m.position());
        }
        self.publish(b.peak)?;
        Ok(result)
    }
}
