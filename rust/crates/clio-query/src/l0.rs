//! Opt-in L0 imports: lossless records shipped off-host under ADR-0009.
//!
//! The Hub writes an expiry ledger before it unlinks anything, and readers load
//! it after the batches they list, so a vanished batch is always explained.
use super::{
    AggregateSpec, AlgebraicPartial, BTreeMap, BTreeSet, Coverage, Deserialize, Groups,
    OperationV1, QueryV1, Resolution, Result, Serialize, Value, bail, group_rows, import, json,
    pages::{Page, Place},
    snapshots,
};
use anyhow::ensure;
use clio_core::{
    assertion::decimal,
    batch::{Batch, BatchEnvelopeV1, BatchTier, L0RecordV1, SourceRange, digest},
    protocol::{PartitionIdentity, TimeRange},
};
use std::{
    collections::VecDeque,
    fs,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
};

pub const LEDGER_FILE: &str = "l0-expiry.json";
pub const MAX_TOMBSTONES: usize = 16_384;
/// Streams tracked exactly; older ones fold into one entry per tenant.
pub const MAX_EXPIRED_STREAMS: usize = 16_384;
pub const RETENTION_GAP: &str = "l0_hub_retention_gap";
const SOURCE_GAP: &str = "l0_source_gap";
const L1_EXCLUDED: &str = "l1_only_streams_excluded";
/// Imported L0 files carry their receipt time, so expiry needs no payload read.
pub const FILE_TAG: &str = "l0-";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExpiredStream {
    pub tenant_id: String,
    /// `*` stands for every node and stream folded out of the bounded list.
    pub node_id: String,
    pub stream_id: String,
    pub expired_event_max_ms: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Tombstone {
    pub tenant_id: String,
    pub receipt: String,
    pub created_ms: u64,
}
/// `<hub_dir>/l0-expiry.json`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExpiryLedger {
    pub v: u8,
    pub streams: Vec<ExpiredStream>,
    pub tombstones: VecDeque<Tombstone>,
    pub tombstone_evicted_through_ms: u64,
}
impl Default for ExpiryLedger {
    fn default() -> Self {
        Self {
            v: 1,
            streams: vec![],
            tombstones: VecDeque::new(),
            tombstone_evicted_through_ms: 0,
        }
    }
}
/// Receipt identity, shared with the Hub's file names.
#[must_use]
pub fn receipt_id(node_id: &str, batch_id: &str) -> String {
    digest(format!("{node_id}~{batch_id}").as_bytes())
}
impl ExpiryLedger {
    /// Absence means nothing ever expired. Damage is an error.
    pub fn load(dir: &Path) -> io::Result<Self> {
        let bytes = match fs::read(dir.join(LEDGER_FILE)) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Self::default()),
            other => other?,
        };
        let ledger: Self = serde_json::from_slice(&bytes)?;
        if ledger.v != 1 {
            return Err(io::Error::other("unsupported expiry ledger"));
        }
        Ok(ledger)
    }
    pub fn save(&self, dir: &Path) -> io::Result<()> {
        clio_fs::durable::save(&dir.join(LEDGER_FILE), &serde_json::to_vec(self)?)
    }
    /// Remember that this batch's events are gone, whether or not it was stored.
    pub fn lose(&mut self, tenant: &str, e: &BatchEnvelopeV1) {
        let stream = e.source_range.as_ref().map_or("*", |r| &r.stream_id);
        self.raise(tenant, &e.node_id, stream, e.to_ms.saturating_sub(1));
        while self.streams.len() > MAX_EXPIRED_STREAMS {
            let Some(oldest) = self
                .streams
                .iter()
                .enumerate()
                .filter(|(_, s)| s.node_id != "*")
                .min_by_key(|(_, s)| s.expired_event_max_ms)
                .map(|(i, _)| i)
            else {
                return;
            };
            let s = self.streams.swap_remove(oldest);
            self.raise(&s.tenant_id, "*", "*", s.expired_event_max_ms);
        }
    }
    fn raise(&mut self, tenant: &str, node: &str, stream: &str, through: u64) {
        match self
            .streams
            .iter_mut()
            .find(|s| s.tenant_id == tenant && s.node_id == node && s.stream_id == stream)
        {
            Some(s) => s.expired_event_max_ms = s.expired_event_max_ms.max(through),
            None => self.streams.push(ExpiredStream {
                tenant_id: tenant.into(),
                node_id: node.into(),
                stream_id: stream.into(),
                expired_event_max_ms: through,
            }),
        }
    }
    /// Record a stored batch that is about to be unlinked.
    pub fn expire(&mut self, tenant: &str, e: &BatchEnvelopeV1, received_ms: u64) {
        self.lose(tenant, e);
        self.tombstones.push_back(Tombstone {
            tenant_id: tenant.into(),
            receipt: receipt_id(&e.node_id, &e.batch_id),
            // A producer clock ahead of ours must not condemn later batches.
            created_ms: e.created_ms.min(received_ms),
        });
        while self.tombstones.len() > MAX_TOMBSTONES {
            if let Some(t) = self.tombstones.pop_front() {
                self.tombstone_evicted_through_ms =
                    self.tombstone_evicted_through_ms.max(t.created_ms);
            }
        }
    }
    /// An expired batch, or one too old to prove that it is not.
    #[must_use]
    pub fn expired(&self, tenant: &str, e: &BatchEnvelopeV1) -> bool {
        let receipt = receipt_id(&e.node_id, &e.batch_id);
        e.created_ms <= self.tombstone_evicted_through_ms
            || self
                .tombstones
                .iter()
                .any(|t| t.tenant_id == tenant && t.receipt == receipt)
    }
    /// Streams whose lost events may fall at or after `from_ms`.
    fn gaps(&self, tenant: &str, from_ms: u64) -> BTreeSet<(String, String)> {
        self.streams
            .iter()
            .filter(|s| s.tenant_id == tenant && from_ms <= s.expired_event_max_ms)
            .map(|s| (s.node_id.clone(), s.stream_id.clone()))
            .collect()
    }
}

/// Decode one `l0_record_v1` batch. Provenance is mandatory: every item names
/// its canonical origin inside the envelope's source range, in stream order.
pub fn records(batch: &Batch) -> Result<Vec<L0RecordV1>> {
    let e = &batch.envelope;
    ensure!(
        e.tier == BatchTier::RawRelay && e.source_range.as_ref().is_some_and(|r| r.epoch.is_some()),
        "missing source range"
    );
    let items: Vec<L0RecordV1> = serde_json::from_value(import::decode(batch)?)?;
    let mut prev = None;
    for item in &items {
        ensure!(item.belongs(e), "foreign record");
        let at = (
            decimal(&item.origin.generation),
            decimal(&item.origin.ordinal),
        );
        ensure!(prev.is_none_or(|p| p < at), "unordered records");
        prev = Some(at);
    }
    Ok(items)
}

/// The envelope of a stored commit, without its payload.
#[derive(Deserialize)]
struct Slim {
    batch: SlimBatch,
    receipt: SlimReceipt,
}
#[derive(Deserialize)]
struct SlimBatch {
    envelope: BatchEnvelopeV1,
}
#[derive(Deserialize)]
struct SlimReceipt {
    tenant_id: String,
}
struct Item {
    path: PathBuf,
    e: BatchEnvelopeV1,
}
impl Item {
    fn overlaps(&self, r: TimeRange) -> bool {
        self.e.from_ms < r.to_ms && r.from_ms < self.e.to_ms
    }
    fn batch(&self) -> Result<Option<Batch>> {
        Ok(read_present(&self.path)?
            .map(|b| serde_json::from_slice::<import::Commit>(&b))
            .transpose()?
            .map(|c| c.batch))
    }
}
/// A batch expired by the Hub during this scan is explained by its ledger.
pub(super) fn read_present(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(b) => Ok(Some(b)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}
fn index(dir: &Path, tenant: &str, tier: BatchTier) -> Result<Vec<Item>> {
    let l0 = format!("{tenant}~{FILE_TAG}");
    let own = format!("{tenant}~");
    let mut out = vec![];
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.extension().is_none_or(|v| v != "batch")
            || !name.starts_with(&own)
            || (tier == BatchTier::RawRelay) != name.starts_with(&l0)
        {
            continue;
        }
        let Some(bytes) = read_present(&path)? else {
            continue;
        };
        let c: Slim = serde_json::from_slice(&bytes)?;
        if c.receipt.tenant_id == tenant && c.batch.envelope.tier == tier {
            out.push(Item {
                path,
                e: c.batch.envelope,
            });
        }
    }
    out.sort_by(|a, b| {
        let key = |i: &Item| {
            let r = i.e.source_range.clone();
            (
                i.e.node_id.clone(),
                r.as_ref().map(|r| r.stream_id.clone()),
                r.as_ref().map(|r| (r.start_generation, r.start_byte)),
                i.e.batch_id.clone(),
            )
        };
        key(a).cmp(&key(b))
    });
    Ok(out)
}

/// Uncompressed byte extent of one generation.
type Extent = (u64, u64, u64);
/// `l0_ranges` row: node plus the exact source it was read from.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct NodeRange {
    pub node_id: String,
    #[serde(flatten)]
    pub range: SourceRange,
}
/// No two ranges may hold the same source bytes.
pub(super) fn disjoint(mut all: Vec<NodeRange>) -> Result<()> {
    let start = |r: &SourceRange| (r.start_generation, r.start_byte);
    all.sort_by(|a, b| {
        (
            &a.node_id,
            &a.range.stream_id,
            &a.range.epoch,
            start(&a.range),
        )
            .cmp(&(
                &b.node_id,
                &b.range.stream_id,
                &b.range.epoch,
                start(&b.range),
            ))
    });
    for w in all.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        if a.node_id == b.node_id
            && a.range.stream_id == b.range.stream_id
            && a.range.epoch == b.range.epoch
            && start(&b.range) < (a.range.end_generation, a.range.end_byte)
        {
            bail!("overlapping_partition");
        }
    }
    Ok(())
}

/// Everything imported for one stream of one node.
#[derive(Default)]
struct Stream {
    signal: String,
    /// Coalesced extents of every batch, whatever its time.
    extents: BTreeMap<Option<String>, Vec<Extent>>,
    window: Vec<Item>,
}
impl Stream {
    fn covers(&self, r: &SourceRange) -> bool {
        r.start_generation == r.end_generation
            && self.extents.get(&r.epoch).is_some_and(|all| {
                all.iter().any(|(g, a, b)| {
                    *g == r.start_generation && *a <= r.start_byte && r.end_byte <= *b
                })
            })
    }
    /// Is something missing between the batches that answer this window?
    fn holed(&self, has_prior_expiry: bool) -> bool {
        let touched: BTreeSet<u64> = self
            .window
            .iter()
            .filter_map(|i| i.e.source_range.as_ref())
            .map(|r| r.start_generation)
            .collect();
        let (Some(first), Some(last)) = (touched.first(), touched.last()) else {
            return false;
        };
        let mut all: Vec<_> = self
            .extents
            .values()
            .flatten()
            .filter(|(g, _, _)| (first..=last).contains(&g))
            .collect();
        all.sort_unstable();
        if all.first().is_some_and(|e| e.1 != 0) && !has_prior_expiry {
            return true;
        }
        all.windows(2).any(|w| {
            if w[0].0 == w[1].0 {
                w[0].2 != w[1].1
            } else {
                w[0].0 + 1 != w[1].0 || w[1].1 != 0
            }
        })
    }
    fn partition(&self, node: &str, stream: &str) -> PartitionIdentity {
        let edge = |f: fn(&Item) -> u64| self.window.iter().map(f);
        PartitionIdentity {
            node: node.into(),
            signal: self.signal.clone(),
            resolution: Resolution::L0,
            range: TimeRange {
                from_ms: edge(|i| i.e.from_ms).min().unwrap_or(0),
                to_ms: edge(|i| i.e.to_ms).max().unwrap_or(0),
            },
            stream_id: Some(stream.into()),
        }
    }
}
type Streams = BTreeMap<(String, String), Stream>;
fn streams(dir: &Path, tenant: &str, range: TimeRange) -> Result<Streams> {
    let mut out = Streams::new();
    for item in index(dir, tenant, BatchTier::RawRelay)? {
        let Some(r) = item.e.source_range.clone() else {
            bail!("overlapping_partition");
        };
        let s = out
            .entry((item.e.node_id.clone(), r.stream_id.clone()))
            .or_default();
        s.signal.clone_from(&item.e.signal);
        let extents = s.extents.entry(r.epoch).or_default();
        match extents.last_mut() {
            Some(x) if x.0 == r.start_generation && x.2 == r.start_byte => x.2 = r.end_byte,
            _ => extents.push((r.start_generation, r.start_byte, r.end_byte)),
        }
        if item.overlaps(range) {
            s.window.push(item);
        }
    }
    out.retain(|_, s| !s.window.is_empty());
    Ok(out)
}
/// Exact extents, or one conservative span per epoch when there are too many.
fn ranges(chosen: &Streams) -> Vec<NodeRange> {
    const EXACT: usize = 64;
    let mut exact: Vec<NodeRange> = vec![];
    let mut spans: BTreeMap<(String, String, Option<String>), SourceRange> = BTreeMap::new();
    for item in chosen.values().flat_map(|s| &s.window) {
        let Some(r) = &item.e.source_range else {
            continue;
        };
        let node_id = &item.e.node_id;
        match exact.last_mut() {
            Some(x)
                if x.node_id == *node_id
                    && x.range.stream_id == r.stream_id
                    && x.range.epoch == r.epoch
                    && (x.range.end_generation, x.range.end_byte)
                        == (r.start_generation, r.start_byte) =>
            {
                x.range.end_byte = r.end_byte;
            }
            _ => exact.push(NodeRange {
                node_id: node_id.clone(),
                range: r.clone(),
            }),
        }
        spans
            .entry((node_id.clone(), r.stream_id.clone(), r.epoch.clone()))
            .and_modify(|s| {
                (s.end_generation, s.end_byte) =
                    (s.end_generation, s.end_byte).max((r.end_generation, r.end_byte));
            })
            .or_insert_with(|| r.clone());
    }
    if exact.len() <= EXACT {
        return exact;
    }
    spans
        .into_iter()
        .map(|((node_id, _, _), range)| NodeRange { node_id, range })
        .collect()
}
fn verify(chosen: &Streams) -> Result<()> {
    disjoint(
        chosen
            .values()
            .flat_map(|s| &s.window)
            .filter_map(|i| {
                Some(NodeRange {
                    node_id: i.e.node_id.clone(),
                    range: i.e.source_range.clone()?,
                })
            })
            .collect(),
    )
}
/// Ledger state, read after the batches it must explain.
fn gaps(dir: &Path, tenant: &str, from_ms: u64) -> BTreeSet<(String, String)> {
    ExpiryLedger::load(dir).map_or_else(
        |_| BTreeSet::from([("*".into(), "*".into())]),
        |l| l.gaps(tenant, from_ms),
    )
}

/// One imported answer. Hub data is a subset by nature, never `complete`.
pub(super) struct Imported {
    pub data: Value,
    pub resolution: Resolution,
    pub truncated: bool,
    pub reasons: Vec<String>,
}
impl Imported {
    pub(super) fn coverage(&self) -> Coverage {
        if self.reasons.is_empty() {
            Coverage::Unverified
        } else {
            Coverage::Partial
        }
    }
}
fn publish(data: &mut Value, chosen: &Streams, l1: Vec<PartitionIdentity>) {
    let mut parts: Vec<_> = chosen
        .iter()
        .map(|((node, stream), s)| s.partition(node, stream))
        .collect();
    parts.extend(l1);
    data["partitions"] = json!(parts);
    if !chosen.is_empty() {
        data["l0_ranges"] = json!(ranges(chosen));
    }
}

/// `records` and `trace` over imported L0.
pub(super) fn page(dir: &Path, tenant: &str, q: &QueryV1) -> Result<Imported> {
    let mut page = Page::new(q)?;
    let chosen = streams(dir, tenant, q.range)?;
    verify(&chosen)?;
    let mut vanished = false;
    for item in chosen.values().flat_map(|s| &s.window) {
        let Some(batch) = item.batch()? else {
            vanished = true;
            continue;
        };
        for r in records(&batch)? {
            let place = Place {
                node: &r.origin.node_id,
                stream: &r.origin.stream_id,
                generation: decimal(&r.origin.generation).unwrap_or(0),
                ordinal: decimal(&r.origin.ordinal).unwrap_or(0),
                epoch: Some(&r.origin.epoch),
            };
            page.observe(&r.origin.node_id, &place, &r.record, r.definition.as_ref());
        }
    }
    let mut reasons = vec![];
    if vanished || !gaps(dir, tenant, q.range.from_ms).is_empty() {
        reasons.push(RETENTION_GAP.into());
    }
    let prior_gaps = gaps(dir, tenant, 0);
    if chosen.iter().any(|((node, stream), s)| {
        let prior = prior_gaps.contains(&(node.clone(), stream.clone()))
            || prior_gaps.contains(&("*".into(), "*".into()));
        s.holed(prior)
    }) {
        reasons.push(SOURCE_GAP.into());
    }
    let (mut data, truncated) = page.finish(Coverage::Partial)?;
    publish(&mut data, &chosen, vec![]);
    Ok(Imported {
        data,
        resolution: Resolution::L0,
        truncated,
        reasons,
    })
}

/// L1 summaries of one stream, already reduced to the requested groups.
#[derive(Default)]
struct Summary {
    groups: Groups,
    batches: Vec<Item>,
}
fn summaries(
    dir: &Path,
    tenant: &str,
    q: &QueryV1,
    spec: &AggregateSpec,
    truncated: &mut bool,
) -> Result<BTreeMap<(String, Option<String>), Summary>> {
    let mut out: BTreeMap<(String, Option<String>), Summary> = BTreeMap::new();
    let mut total = 0;
    for item in index(dir, tenant, BatchTier::L1Summary)? {
        if !item.overlaps(q.range) {
            continue;
        }
        let Some(batch) = item.batch()? else {
            continue;
        };
        let payload = import::decode(&batch)?;
        let mut groups = Groups::new();
        for row in payload
            .as_array()
            .map_or(std::slice::from_ref(&payload), Vec::as_slice)
        {
            let ts = row["ts_ms"].as_u64().unwrap_or(item.e.from_ms);
            let service = row["service"].as_str().unwrap_or_default();
            if !(q.range.from_ms..q.range.to_ms).contains(&ts)
                || spec.filter.service.as_deref().is_some_and(|s| s != service)
            {
                continue;
            }
            let key = spec
                .group_by
                .iter()
                .map(|dim| {
                    let v = match dim.as_str() {
                        "service" => service,
                        "level" => row["severity"].as_str().unwrap_or("-"),
                        _ => "-",
                    };
                    (dim.clone(), v.to_owned())
                })
                .collect();
            let bucket = spec.bucket_ms.filter(|b| *b > 0).map(|b| ts / b * b);
            let part = AlgebraicPartial {
                count: row["count"].as_i64().filter(|n| *n >= 0).unwrap_or(1),
                ..AlgebraicPartial::default()
            };
            if !groups.entry((bucket, key)).or_default().merge(&part) {
                bail!("invalid_aggregate");
            }
        }
        if groups.is_empty() {
            continue;
        }
        let stream = item.e.source_range.as_ref().map(|r| r.stream_id.clone());
        let s = out.entry((item.e.node_id.clone(), stream)).or_default();
        for (key, part) in groups {
            if !s.groups.contains_key(&key) {
                if total >= clio_fs::MAX_AGGREGATE_GROUPS {
                    *truncated = true;
                    continue;
                }
                total += 1;
            }
            if !s.groups.entry(key).or_default().merge(&part) {
                bail!("invalid_aggregate");
            }
        }
        s.batches.push(item);
    }
    Ok(out)
}

/// `aggregate` picks exactly one resolution per stream, so a record shipped at
/// both L0 and L1 is counted once and an L1-only stream is never forgotten.
/// `None` defers to the plain L1 listing.
pub(super) fn aggregate(
    dir: &Path,
    tenant: &str,
    q: &QueryV1,
    spec: &AggregateSpec,
) -> Result<(Option<Imported>, Vec<String>)> {
    let OperationV1::Aggregate {
        filter,
        metric_field,
        ..
    } = &q.operation
    else {
        unreachable!()
    };
    let l0_only = filter.is_some() || metric_field.is_some();
    let mut chosen = streams(dir, tenant, q.range)?;
    // Live `aggregate` counts log streams only.
    chosen.retain(|_, s| s.signal == "logs");
    let mut truncated = false;
    let mut l1 = summaries(dir, tenant, q, spec, &mut truncated)?;
    let gaps = gaps(dir, tenant, q.range.from_ms);
    let gapped = |node: &str, stream: &str| {
        gaps.iter()
            .any(|(n, s)| (n == "*" || n == node) && (s == "*" || s == stream))
    };
    let covered = |chosen: &Streams, (node, stream): &(String, Option<String>), s: &Summary| {
        stream.as_ref().is_some_and(|stream| {
            chosen
                .get(&(node.clone(), stream.clone()))
                .is_some_and(|l0| {
                    s.batches
                        .iter()
                        .all(|b| b.e.source_range.as_ref().is_some_and(|r| l0.covers(r)))
                })
        })
    };
    let mut reasons = BTreeSet::new();
    if l0_only {
        if l1.iter().any(|(key, s)| !covered(&chosen, key, s)) {
            reasons.insert(L1_EXCLUDED);
        }
        l1.clear();
    } else {
        let unkeyed: BTreeSet<String> = l1
            .keys()
            .filter(|(_, stream)| stream.is_none())
            .map(|(node, _)| node.clone())
            .collect();
        l1.retain(|key, s| {
            unkeyed.contains(&key.0)
                || gapped(&key.0, key.1.as_deref().unwrap_or("*"))
                || !covered(&chosen, key, s)
        });
        chosen.retain(|(node, stream), _| {
            !unkeyed.contains(node) && !l1.contains_key(&(node.clone(), Some(stream.clone())))
        });
        // A gap matters unless an L1 tier answered for that stream.
        if gaps.iter().any(|(node, stream)| {
            !unkeyed.contains(node) && !l1.contains_key(&(node.clone(), Some(stream.clone())))
        }) {
            reasons.insert(RETENTION_GAP);
        }
    }
    if l0_only && !gaps.is_empty() {
        reasons.insert(RETENTION_GAP);
    }
    let prior_gaps = self::gaps(dir, tenant, 0);
    if chosen.iter().any(|((node, stream), s)| {
        let prior = prior_gaps.contains(&(node.clone(), stream.clone()))
            || prior_gaps.contains(&("*".into(), "*".into()));
        s.holed(prior)
    }) {
        reasons.insert(SOURCE_GAP);
    }
    let list = |reasons: BTreeSet<&str>| reasons.into_iter().map(str::to_owned).collect();
    if chosen.is_empty() && !l0_only {
        return Ok((None, list(reasons)));
    }
    if !l1.is_empty()
        && spec
            .group_by
            .iter()
            .any(|d| !matches!(d.as_str(), "service" | "level"))
    {
        reasons.insert("l1_dimension_unavailable");
    }
    verify(&chosen)?;
    disjoint(
        l1.values()
            .flat_map(|s| &s.batches)
            .filter_map(|b| {
                Some(NodeRange {
                    node_id: b.e.node_id.clone(),
                    range: b.e.source_range.clone()?,
                })
            })
            .collect(),
    )?;

    let mut acc = clio_fs::Aggregator::new(spec);
    for item in chosen.values().flat_map(|s| &s.window) {
        let Some(batch) = item.batch()? else {
            reasons.insert(RETENTION_GAP);
            continue;
        };
        for r in records(&batch)? {
            acc.observe(&r.record.to_row(r.definition.as_ref()));
        }
    }
    let report = acc.finish(vec![]);
    truncated |= report.truncated;
    let mut groups = Groups::new();
    let l0 = report
        .groups
        .iter()
        .map(|g| ((g.bucket_ms, g.key.clone()), snapshots::partial(g)));
    let mut parts = vec![];
    for s in l1.values() {
        parts.extend(s.batches.iter().map(|b| b.e.partition()));
    }
    let resolution = match (chosen.is_empty(), parts.is_empty()) {
        (_, true) => Resolution::L0,
        (true, false) => Resolution::L1,
        (false, false) => Resolution::Mixed,
    };
    for (key, part) in l0.chain(l1.into_values().flat_map(|s| s.groups)) {
        if !groups.entry(key).or_default().merge(&part) {
            bail!("invalid_aggregate");
        }
    }
    let limit = q.budget.max_groups as usize;
    truncated |= groups.len() > limit;
    let mut data = json!({"groups": group_rows(groups, limit)});
    publish(&mut data, &chosen, parts);
    Ok((
        Some(Imported {
            data,
            resolution,
            truncated,
            reasons: list(reasons),
        }),
        vec![],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AuthContext, QueryContext,
        exec::ExecPolicy,
        execute,
        import::Commit,
        targets::{TargetEntry, TargetsConfig},
    };
    use clio_core::{
        Definition, LogRecord,
        batch::{BatchImportResponse, PayloadEncoding},
        protocol::{OriginId, TargetSelector},
    };
    const EPOCH: &str = "0123456789abcdef0123456789abcdef";
    const TRACE: &str = "123456789abcdef0123456789abcdef0";

    struct Hub(PathBuf);
    impl Drop for Hub {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Hub {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("clio-l0-{label}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn commit(&self, name: &str, batch: Batch) {
            let e = &batch.envelope;
            let c = Commit {
                receipt: BatchImportResponse {
                    accepted: true,
                    deduplicated: false,
                    batch_id: e.batch_id.clone(),
                    payload_sha256: e.payload_sha256.clone(),
                    node_id: e.node_id.clone(),
                    tenant_id: "t".into(),
                },
                partition: e.partition(),
                batch,
                received_ms: 1,
                lease: None,
            };
            let file = self.0.join(format!("t~{name}.batch"));
            fs::write(file, serde_json::to_vec(&c).unwrap()).unwrap();
        }
        /// Ordinals `from..to` of one stream; record `n` is at `n * 100` ms.
        fn l0(&self, node: &str, stream: &str, from: u64, to: u64) {
            let batch = raw(node, stream, from, to);
            records(&batch).unwrap();
            self.commit(&format!("l0-{node}-{stream}-{from}"), batch);
        }
        fn l1(&self, node: &str, stream: Option<&str>, from: u64, to: u64) {
            let items: Vec<_> = (from..to)
                .map(|n| json!({"service":"api","severity":"info","ts_ms":n*100,"count":1}))
                .collect();
            let range = stream.map(|s| range(s, from, to));
            let e = envelope(node, BatchTier::L1Summary, range, from, to);
            let batch = Batch::seal(e, json!(items).to_string().as_bytes());
            self.commit(
                &format!("{node}-{}-{from}", stream.unwrap_or("none")),
                batch,
            );
        }
        fn context(&self) -> QueryContext {
            AuthContext::bind(
                Some("t".into()),
                None,
                ExecPolicy::default(),
                Some(self.0.clone()),
                TargetsConfig::default(),
            )
        }
        fn run(&self, q: &QueryV1) -> crate::ResultV1<Value> {
            execute(q, &self.context()).unwrap()
        }
    }
    fn range(stream: &str, from: u64, to: u64) -> SourceRange {
        SourceRange {
            stream_id: stream.into(),
            epoch: Some(EPOCH.into()),
            start_generation: 1,
            start_byte: from.saturating_sub(1) * 10,
            end_generation: 1,
            end_byte: to.saturating_sub(1) * 10,
        }
    }
    fn envelope(
        node: &str,
        tier: BatchTier,
        source_range: Option<SourceRange>,
        from: u64,
        to: u64,
    ) -> BatchEnvelopeV1 {
        BatchEnvelopeV1 {
            source_range,
            v: 1,
            batch_id: String::new(),
            node_id: node.into(),
            tier,
            signal: "logs".into(),
            created_ms: 1,
            from_ms: from * 100,
            to_ms: (to - 1) * 100 + 1,
            payload_encoding: PayloadEncoding::Json,
            payload_sha256: String::new(),
            encoded_bytes: 0,
            decoded_bytes: 0,
            item_count: to - from,
        }
    }
    fn item(node: &str, stream: &str, n: u64) -> L0RecordV1 {
        L0RecordV1 {
            v: 1,
            origin: OriginId {
                node_id: node.into(),
                stream_id: stream.into(),
                generation: "1".into(),
                ordinal: n.to_string(),
                epoch: EPOCH.into(),
            },
            record: LogRecord {
                time_unix_nano: Some(n * 100_000_000),
                received_unix_nano: 9_000_000_000,
                trace_id: Some(TRACE.into()),
                span_id: Some(format!("{n:016x}")),
                event_name: Some("otel.span".into()),
                attributes: json!({"n":n,"otel.span":{"projection":"full"}})
                    .as_object()
                    .unwrap()
                    .clone(),
                ..Default::default()
            },
            definition: Some(Definition::service("api")),
        }
    }
    fn raw(node: &str, stream: &str, from: u64, to: u64) -> Batch {
        let items: Vec<_> = (from..to).map(|n| item(node, stream, n)).collect();
        let e = envelope(
            node,
            BatchTier::RawRelay,
            Some(range(stream, from, to)),
            from,
            to,
        );
        Batch::seal(e, json!(items).to_string().as_bytes())
    }
    fn query(op: &Value, from_ms: u64, to_ms: u64) -> QueryV1 {
        serde_json::from_value(json!({"v":1,"operation":op,"budget":{"max_bytes":65536},
            "range":{"from_ms":from_ms,"to_ms":to_ms}}))
        .unwrap()
    }
    fn total(r: &crate::ResultV1<Value>) -> i64 {
        let groups = r.data["groups"].as_array().unwrap();
        groups.iter().map(|g| g["count"].as_i64().unwrap()).sum()
    }
    fn plain() -> Value {
        json!({"op":"aggregate"})
    }

    #[test]
    fn items_must_prove_their_origin() {
        let good = raw("n", "s", 1, 3);
        assert_eq!(records(&good).unwrap().len(), 2);
        let reseal = |change: &dyn Fn(&mut BatchEnvelopeV1, &mut Vec<Value>)| {
            let mut e = good.envelope.clone();
            let mut items: Vec<Value> = [1, 2].map(|n| json!(item("n", "s", n))).into();
            change(&mut e, &mut items);
            records(&Batch::seal(e, json!(items).to_string().as_bytes()))
        };
        assert!(reseal(&|_, _| ()).is_ok());
        assert!(reseal(&|e, _| e.source_range = None).is_err());
        assert!(reseal(&|e, _| e.source_range.as_mut().unwrap().epoch = None).is_err());
        assert!(reseal(&|_, i| i[0] = json!({"service":"api","ts_ms":1})).is_err());
        assert!(reseal(&|_, i| i[0]["v"] = json!(2)).is_err());
        assert!(reseal(&|_, i| i[0]["origin"]["node_id"] = json!("other")).is_err());
        assert!(reseal(&|_, i| i.swap(0, 1)).is_err());
        assert!(reseal(&|e, _| e.to_ms = 150).is_err(), "event time bound");
    }

    #[test]
    fn records_and_traces_keep_exact_origins_and_half_open_event_time() {
        let hub = Hub::new("records");
        hub.l0("n", "s", 1, 4);
        hub.l0("n", "s", 4, 7);
        // 600 is excluded; 200 is included although its batch starts earlier.
        let mut q = query(&json!({"op":"records"}), 200, 600);
        let r = hub.run(&q);
        assert_eq!(
            (r.resolution, r.coverage),
            (Resolution::L0, Coverage::Unverified)
        );
        let ordinals = |r: &crate::ResultV1<Value>| -> Vec<String> {
            r.data["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    assert_eq!(v["origin"]["node_id"], "n");
                    v["origin"]["ordinal"].as_str().unwrap().to_owned()
                })
                .collect()
        };
        assert_eq!(ordinals(&r), ["2", "3", "4", "5"]);
        assert_eq!(r.reasons, ["imported_subset"]);
        q.budget.max_rows = 3;
        let first = hub.run(&q);
        let OperationV1::Records { cursor, .. } = &mut q.operation else {
            unreachable!()
        };
        *cursor = first.next.unwrap().cursor;
        assert_eq!(ordinals(&hub.run(&q)), ["5"]);
        let r = hub.run(&query(&json!({"op":"trace","trace_id":TRACE}), 1, 1000));
        assert_eq!(r.data["spans"].as_array().unwrap().len(), 6);
        assert_eq!(r.data["spans"][0]["origin"]["epoch"], EPOCH);
        // A batch missing from the middle is never silent.
        hub.l0("n", "s", 9, 10);
        let r = hub.run(&query(&json!({"op":"records"}), 1, 2000));
        assert_eq!(r.reasons, ["imported_subset", SOURCE_GAP]);
        assert_eq!(r.coverage, Coverage::Partial);
        // The same bytes twice would double count.
        hub.commit("l0-again", raw("n", "s", 5, 8));
        let e = execute(&query(&json!({"op":"records"}), 1, 2000), &hub.context());
        assert_eq!(e.unwrap_err().to_string(), "overlapping_partition");
    }

    #[test]
    fn aggregate_selects_one_resolution_per_stream() {
        let hub = Hub::new("select");
        // Listed stream at both tiers, and an unlisted L1-only stream.
        hub.l0("n", "listed", 1, 5);
        hub.l1("n", Some("listed"), 1, 5);
        hub.l1("n", Some("unlisted"), 1, 4);
        let r = hub.run(&query(&plain(), 1, 1000));
        assert_eq!(total(&r), 4 + 3, "{r:?}");
        assert_eq!(r.resolution, Resolution::Mixed);
        assert_eq!(r.coverage, Coverage::Unverified);
        // Filters and metrics need records, so the L1-only stream is declared.
        for op in [
            json!({"op":"aggregate","metric_field":"n"}),
            json!({"op":"aggregate","filter":"n>=1"}),
        ] {
            let r = hub.run(&query(&op, 1, 1000));
            assert_eq!(total(&r), 4);
            assert_eq!(r.resolution, Resolution::L0);
            assert_eq!(r.coverage, Coverage::Partial);
            assert!(r.reasons.contains(&L1_EXCLUDED.into()));
        }
        let r = hub.run(&query(
            &json!({"op":"aggregate","metric_field":"n"}),
            1,
            1000,
        ));
        assert_eq!(r.data["groups"][0]["sum_exact"], "10");
        // L0 that does not cover its L1 tier yields to it.
        hub.l1("n", Some("listed"), 5, 7);
        let r = hub.run(&query(&plain(), 1, 1000));
        assert_eq!((total(&r), r.resolution), (4 + 2 + 3, Resolution::L1));
        // An L1 batch without a stream may be any stream of its node.
        let hub = Hub::new("unkeyed");
        hub.l0("n", "listed", 1, 5);
        hub.l1("n", None, 1, 5);
        hub.l0("m", "listed", 1, 3);
        let r = hub.run(&query(&plain(), 1, 1000));
        assert_eq!((total(&r), r.resolution), (4 + 2, Resolution::Mixed));
        let parts = r.data["partitions"].as_array().unwrap();
        assert!(
            parts
                .iter()
                .all(|p| (p["node"] == "n") == (p["resolution"] == json!(Resolution::L1)))
        );
    }

    #[test]
    fn expiry_is_durable_bounded_and_visible() {
        let hub = Hub::new("expiry");
        hub.l0("n", "s", 5, 8);
        hub.l1("n", Some("s"), 1, 8);
        let gone = raw("n", "s", 1, 5).envelope;
        let mut ledger = ExpiryLedger::default();
        ledger.expire("t", &gone, 50);
        ledger.save(&hub.0).unwrap();
        let mut ledger = ExpiryLedger::load(&hub.0).unwrap();
        assert!(ledger.expired("t", &gone));
        assert!(!ledger.expired("other", &gone));
        let records = json!({"op":"records"});
        let r = hub.run(&query(&records, 300, 1000));
        assert_eq!(r.reasons, ["imported_subset", RETENTION_GAP]);
        assert_eq!(r.coverage, Coverage::Partial);
        let r = hub.run(&query(&records, 401, 1000));
        assert_eq!(r.coverage, Coverage::Unverified, "after the lost events");
        // The gap moves an unfiltered aggregate back to the complete L1 tier.
        let r = hub.run(&query(&plain(), 1, 1000));
        assert_eq!((total(&r), r.resolution), (7, Resolution::L1));
        assert_eq!(r.coverage, Coverage::Unverified);
        fs::write(hub.0.join(LEDGER_FILE), "{").unwrap();
        let r = hub.run(&query(&records, 700, 1000));
        assert!(r.reasons.contains(&RETENTION_GAP.into()));

        // Evicted tombstones still condemn batches of their age.
        for n in 0..MAX_TOMBSTONES as u64 {
            ledger.tombstones.push_back(Tombstone {
                tenant_id: "t".into(),
                receipt: n.to_string(),
                created_ms: 10,
            });
        }
        let mut other = gone.clone();
        other.batch_id = "other".into();
        other.created_ms = u64::MAX;
        ledger.expire("t", &other, 20);
        assert_eq!(ledger.tombstones.len(), MAX_TOMBSTONES);
        assert_eq!(ledger.tombstone_evicted_through_ms, 10);
        assert!(ledger.expired("t", &gone), "old enough to be unprovable");
        let mut fresh = gone.clone();
        fresh.batch_id = "fresh".into();
        fresh.created_ms = 11;
        assert!(!ledger.expired("t", &fresh));
        for n in 0..=MAX_EXPIRED_STREAMS {
            ledger.streams.push(ExpiredStream {
                tenant_id: "u".into(),
                node_id: "n".into(),
                stream_id: n.to_string(),
                expired_event_max_ms: n as u64,
            });
        }
        ledger.lose("t", &gone);
        assert!(ledger.streams.len() <= MAX_EXPIRED_STREAMS + 1);
        assert!(ledger.gaps("u", 0).contains(&("*".into(), "*".into())));
    }

    #[test]
    fn federation_proves_l0_disjointness_by_canonical_identity() {
        let (a, b) = (Hub::new("fed-a"), Hub::new("fed-b"));
        let live = Hub::new("fed-live");
        crate::protocol_test::record_store(&live.0.join("logs/api"), &[200]);
        fs::write(live.0.join("node-id"), "live").unwrap();
        a.l0("n", "listed", 1, 5);
        a.l1("n", Some("listed"), 1, 5);
        a.l1("n", Some("unlisted"), 1, 4);
        b.l0("n", "listed", 5, 7);
        let serve = |hub: &Hub| -> TargetEntry {
            // A loopback Hub answering exactly one tenant.
            let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let origin = format!("http://{}", server.local_addr().unwrap());
            let dir = hub.0.clone();
            std::thread::spawn(move || {
                let hub = std::mem::ManuallyDrop::new(Hub(dir));
                for sock in server.incoming() {
                    answer_http(&hub.context(), sock.unwrap());
                }
            });
            serde_json::from_value(json!({ "via": [origin] })).unwrap()
        };
        let mut ctx = QueryContext::default();
        let mut catalog = TargetsConfig::default();
        catalog.targets.insert("hub-a".into(), serve(&a));
        catalog.targets.insert("hub-b".into(), serve(&b));
        catalog.targets.insert(
            "edge".into(),
            serde_json::from_value(json!({"via":["local"],"data_dir":live.0})).unwrap(),
        );
        ctx.targets = Some(catalog);
        let run = |op: &Value, ids: &[&str]| {
            let mut q = query(op, 1, 1000);
            q.targets = TargetSelector::Ids {
                ids: ids.iter().map(|s| (*s).into()).collect(),
            };
            execute(&q, &ctx)
        };
        // One listed L0+L1 stream and one L1-only stream, through federation.
        let r = run(&plain(), &["hub-a", "edge"]).unwrap();
        assert_eq!(total(&r), 4 + 3 + 1, "{r:?}");
        assert_eq!(r.resolution, Resolution::Mixed);
        let records = json!({"op":"records"});
        let r = run(&records, &["hub-a", "hub-b", "edge"]).unwrap();
        assert_eq!(r.data["records"].as_array().unwrap().len(), 4 + 2 + 1);
        let overlap = |op: &Value, ids: &[&str]| {
            assert_eq!(
                run(op, ids).unwrap_err().to_string(),
                "overlapping_partition"
            );
        };
        // The edge is the shipped node under another alias.
        fs::write(live.0.join("node-id"), "n").unwrap();
        overlap(&records, &["hub-a", "edge"]);
        overlap(&plain(), &["hub-a", "edge"]);
        // An identity that cannot be read cannot be disjoint either.
        fs::write(live.0.join("node-id"), "").unwrap();
        overlap(&plain(), &["hub-a", "edge"]);
        // Two Hubs holding the same source bytes.
        b.commit("l0-copy", raw("n", "listed", 4, 5));
        overlap(&records, &["hub-a", "hub-b"]);
        overlap(&plain(), &["hub-a", "hub-b"]);
    }

    #[test]
    fn missing_start_of_second_generation_reports_source_gap() {
        let hub = Hub::new("gen-start-hole");
        // Generation 1 starts cleanly at byte 0.
        hub.l0("n", "s", 1, 3);
        // Generation 2 drops its first batch [0..20) and begins at byte 20.
        let mut items: Vec<_> = (4..6).map(|n| item("n", "s", n)).collect();
        for rec in &mut items {
            rec.origin.generation = "2".into();
        }
        let gen2_range = SourceRange {
            stream_id: "s".into(),
            epoch: Some(EPOCH.into()),
            start_generation: 2,
            start_byte: 20,
            end_generation: 2,
            end_byte: 40,
        };
        let e = envelope("n", BatchTier::RawRelay, Some(gen2_range), 4, 6);
        hub.commit(
            "l0-gen2",
            Batch::seal(e, json!(items).to_string().as_bytes()),
        );
        let r = hub.run(&query(&json!({"op":"records"}), 1, 1000));
        assert_eq!(r.coverage, Coverage::Partial, "{r:?}");
        assert!(r.reasons.contains(&SOURCE_GAP.into()), "{r:?}");
        // Even a query targeting only generation 2 detects its missing [0..20) prefix.
        let r = hub.run(&query(&json!({"op":"records"}), 350, 1000));
        assert_eq!(r.coverage, Coverage::Partial, "{r:?}");
        assert!(r.reasons.contains(&SOURCE_GAP.into()), "{r:?}");
    }
    fn answer_http(ctx: &QueryContext, mut sock: std::net::TcpStream) {
        use std::io::{BufRead, BufReader, Read, Write};
        let mut reader = BufReader::new(sock.try_clone().unwrap());
        let (mut line, mut len) = (String::new(), 0);
        while reader.read_line(&mut line).unwrap_or(0) > 2 {
            if let Some((k, v)) = line.split_once(':')
                && k.eq_ignore_ascii_case("content-length")
            {
                len = v.trim().parse().unwrap();
            }
            line.clear();
        }
        let mut body = vec![0; len];
        reader.read_exact(&mut body).unwrap();
        let reply = serde_json::from_slice(&body)
            .map_err(anyhow::Error::from)
            .and_then(|q| execute(&q, ctx))
            .map_or_else(|e| json!(e.to_string()), |r| json!(r))
            .to_string();
        write!(
            sock,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
            reply.len()
        )
        .unwrap();
    }
}
