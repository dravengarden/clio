use super::{
    BTreeMap, BTreeSet, Checked, LabelSet, MetricType, Result, Series, cost::SAMPLE_BYTES, error,
};
use crate::{EXHAUSTED, Pacer};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};
use vela_core::{
    Coverage, ExplicitHistogram,
    raw::{Kind, Sample, SampleValue as V},
};

/// A value that is not a distribution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    Stale,
    Int(i64),
    /// IEEE 754 bits.
    Double(u64),
}
impl Reading {
    #[must_use]
    pub fn of(value: &V) -> Option<Self> {
        match value {
            V::Stale => Some(Self::Stale),
            V::Int(x) => Some(Self::Int(*x)),
            V::Double(x) => Some(Self::Double(*x)),
            _ => None,
        }
    }
}
/// Where the intervals of samples began. It mostly stays the same.
#[derive(Debug)]
pub enum Starts {
    Same(u64),
    Each(Vec<u64>),
}
impl Starts {
    #[must_use]
    pub fn at(&self, i: usize) -> u64 {
        match self {
            Self::Same(x) => *x,
            Self::Each(all) => all[i],
        }
    }
    fn pick(&mut self, order: &[usize]) {
        if let Self::Each(all) = self {
            *all = order.iter().map(|&i| all[i]).collect();
        }
    }
    /// Append `n` starts to the `len` that are here.
    fn extend(&mut self, len: usize, other: &Self, n: usize) {
        match (&mut *self, other) {
            (Self::Same(a), Self::Same(b)) if len == 0 || a == b => *a = *b,
            _ => {
                if let Self::Same(x) = *self {
                    *self = Self::Each(vec![x; len]);
                }
                let Self::Each(all) = self else {
                    unreachable!()
                };
                match other {
                    Self::Same(x) => all.resize(len + n, *x),
                    Self::Each(more) => all.extend(more),
                }
            }
        }
    }
}
/// The samples of one series of numbers by column, ordered by event time and
/// committed sequence. Columns are of equal length.
#[derive(Debug)]
pub struct Numbers {
    pub series: Arc<Series>,
    pub at_ns: Vec<u64>,
    pub start_ns: Starts,
    pub values: Vec<Reading>,
}
impl Numbers {
    /// Whether a series can be read by column. Evidence of scrapes is looked
    /// at sample by sample.
    #[must_use]
    pub fn fit(series: &Series) -> bool {
        matches!(series.kind, Kind::Gauge | Kind::Sum { .. }) && !evidence(series)
    }
    #[must_use]
    pub fn new(series: Arc<Series>, capacity: usize) -> Self {
        Self {
            series,
            at_ns: Vec::with_capacity(capacity),
            start_ns: Starts::Same(0),
            values: Vec::with_capacity(capacity),
        }
    }
    /// Append later samples of the same series.
    pub fn extend(&mut self, other: &Self) {
        self.start_ns
            .extend(self.at_ns.len(), &other.start_ns, other.len());
        self.at_ns.extend(&other.at_ns);
        self.values.extend(&other.values);
    }
    pub fn push(&mut self, at_ns: u64, start_ns: u64, value: Reading) {
        self.start_ns
            .extend(self.at_ns.len(), &Starts::Same(start_ns), 1);
        self.at_ns.push(at_ns);
        self.values.push(value);
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.at_ns.len()
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.at_ns.is_empty()
    }
    fn pick(&mut self, order: &[usize]) {
        self.start_ns.pick(order);
        self.at_ns = order.iter().map(|&i| self.at_ns[i]).collect();
        self.values = order.iter().map(|&i| self.values[i]).collect();
    }
    /// Order the samples by time. Those of the same time stay as they are.
    pub fn sort(&mut self) {
        self.pick(&by_time(&self.at_ns));
    }
}
/// The samples of one series of explicit histograms by column, ordered as
/// [`Numbers`] are. All have the same bounds.
#[derive(Debug)]
pub struct Distributions {
    pub series: Arc<Series>,
    pub at_ns: Vec<u64>,
    pub start_ns: Starts,
    pub counts: Vec<u64>,
    pub sums: Vec<Option<f64>>,
    pub bounds: Arc<[f64]>,
    /// The number of buckets of a sample.
    pub width: usize,
    /// Of all samples, one after the other.
    pub bucket_counts: Vec<u64>,
}
impl Distributions {
    #[must_use]
    pub fn new(series: Arc<Series>, bounds: Arc<[f64]>, width: usize, capacity: usize) -> Self {
        Self {
            series,
            at_ns: Vec::with_capacity(capacity),
            start_ns: Starts::Same(0),
            counts: Vec::with_capacity(capacity),
            sums: Vec::with_capacity(capacity),
            bounds,
            width,
            bucket_counts: Vec::with_capacity(capacity * width),
        }
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.at_ns.len()
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.at_ns.is_empty()
    }
    /// The bucket counts of a sample.
    #[must_use]
    pub fn buckets(&self, i: usize) -> &[u64] {
        &self.bucket_counts[i * self.width..(i + 1) * self.width]
    }
    /// Whether samples with these bounds and buckets belong here.
    #[must_use]
    pub fn fits(&self, bounds: &[f64], width: usize) -> bool {
        let bits = |x: &f64| x.to_bits();
        self.width == width && self.bounds.iter().map(bits).eq(bounds.iter().map(bits))
    }
    /// Append later samples of the same series, which have to fit.
    pub fn extend(&mut self, other: &Self) {
        self.start_ns
            .extend(self.at_ns.len(), &other.start_ns, other.len());
        self.at_ns.extend(&other.at_ns);
        self.counts.extend(&other.counts);
        self.sums.extend(&other.sums);
        self.bucket_counts.extend(&other.bucket_counts);
    }
    pub fn push(&mut self, at_ns: u64, start_ns: u64, h: &ExplicitHistogram) {
        self.start_ns
            .extend(self.at_ns.len(), &Starts::Same(start_ns), 1);
        self.at_ns.push(at_ns);
        self.counts.push(h.count);
        self.sums.push(h.sum);
        self.bucket_counts.extend(&h.bucket_counts);
    }
    /// As samples. Nothing but what a query evaluates is known.
    pub fn samples(&self) -> impl Iterator<Item = Sample> + '_ {
        (0..self.len()).map(|i| Sample {
            series: Arc::clone(&self.series),
            start_ns: self.start_ns.at(i),
            event_ns: self.at_ns[i],
            received_ns: self.at_ns[i],
            explicit_time: true,
            flags: 0,
            value: V::Explicit(Box::new(ExplicitHistogram {
                count: self.counts[i],
                sum: self.sums[i],
                min: None,
                max: None,
                bounds: self.bounds.to_vec(),
                bucket_counts: self.buckets(i).to_vec(),
            })),
        })
    }
    /// Take the samples at these places, in this order.
    fn pick(&mut self, order: &[usize]) {
        let buckets = order.iter().flat_map(|&i| self.buckets(i)).copied();
        self.bucket_counts = buckets.collect();
        self.start_ns.pick(order);
        self.at_ns = order.iter().map(|&i| self.at_ns[i]).collect();
        self.counts = order.iter().map(|&i| self.counts[i]).collect();
        self.sums = order.iter().map(|&i| self.sums[i]).collect();
    }
    pub fn sort(&mut self) {
        self.pick(&by_time(&self.at_ns));
    }
}
/// The places of samples in the order of their times. Those of the same time
/// stay as they are.
fn by_time(at_ns: &[u64]) -> Vec<usize> {
    let mut order: Vec<_> = (0..at_ns.len()).collect();
    order.sort_by_key(|&i| at_ns[i]);
    order
}
/// The places of the samples that count: of those at the same time, the last
/// one. Nothing if all do.
fn distinct(at_ns: &[u64]) -> Option<Vec<usize>> {
    let later = |i: &usize| at_ns.get(i + 1) != Some(&at_ns[*i]);
    let all = at_ns.windows(2).all(|w| w[0] != w[1]);
    (!all).then(|| (0..at_ns.len()).filter(later).collect())
}
/// The samples of one series. A list of samples is ordered as [`Numbers`] are.
#[derive(Debug)]
pub enum SeriesData {
    Samples(Vec<Sample>),
    Numbers(Numbers),
    Distributions(Distributions),
}
impl SeriesData {
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Samples(s) => s.len(),
            Self::Numbers(n) => n.len(),
            Self::Distributions(d) => d.len(),
        }
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Gap {
    pub source: String,
    pub cause: String,
    pub from_ns: u64,
    pub through_ns: u64,
    pub count: u64,
}
#[derive(Debug, Clone, Serialize, Default)]
pub struct Tick {
    pub at_ns: u64,
    pub expected_ms: Option<u64>,
    pub interval_ms: u64,
    pub duration_seconds: f64,
    pub samples: u64,
    pub missed: u64,
    pub gaps: u64,
    pub gap_start_ms: Option<u64>,
    pub up: bool,
    pub complete: bool,
}
impl Tick {
    #[must_use]
    pub fn healthy(&self) -> bool {
        self.complete
            && self.up
            && self.interval_ms > 0
            && self.expected_ms.is_some_and(|t| {
                t <= self.at_ns / 1_000_000 && self.at_ns / 1_000_000 - t < self.interval_ms
            })
    }
    #[allow(clippy::float_cmp)]
    fn field(&mut self, name: &str, x: f64) {
        match name {
            "scrape_interval_ms" => self.interval_ms = x as u64,
            "scrape_expected_ms" => self.expected_ms = Some(x as u64),
            "scrape_complete" => self.complete = x == 1.,
            "up" => self.up = x == 1.,
            "scrape_missed" => self.missed = x as u64,
            "scrape_gaps" => self.gaps = x as u64,
            "scrape_gap_start_ms" => self.gap_start_ms = Some(x as u64),
            "scrape_duration_seconds" => self.duration_seconds = x,
            "scrape_samples_scraped" => self.samples = x as u64,
            _ => {}
        }
    }
}
#[must_use]
pub fn opaque(id: &str) -> String {
    format!("{:x}", Sha256::digest(id.as_bytes()))[..24].into()
}

#[must_use]
pub fn labels(s: &Series) -> LabelSet {
    let mut l = LabelSet::new();
    for (prefix, map) in [
        ("resource.", s.resource.as_ref()),
        ("scope.", &s.scope_labels),
        ("", &s.labels),
    ] {
        for (k, v) in map {
            let mut key = format!("{prefix}{k}");
            if prefix.is_empty()
                && (k.starts_with("resource.")
                    || k.starts_with("scope.")
                    || k.starts_with("__")
                    || k.starts_with("point."))
            {
                key = format!("point.{k}");
            }
            l.insert(key, v.as_str().map_or_else(|| v.to_string(), str::to_owned));
        }
    }
    for (k, v) in [
        ("__name__", s.name.as_ref()),
        ("__service__", &s.service),
        ("__scope__", &s.scope),
        ("__version__", &s.scope_version),
        ("__scope_schema__", &s.scope_schema),
        ("__resource_schema__", &s.resource_schema),
    ] {
        if !v.is_empty() {
            l.insert(k.into(), v.into());
        }
    }
    l
}

/// The scrape target of a series that `vela pull` collected.
fn target<'a>(s: &Series, l: &'a LabelSet) -> Option<&'a String> {
    (s.scope == "vela.pull" && s.service.as_ref() == "prometheus")
        .then(|| l.get("target_id"))
        .flatten()
}

/// What [`Dataset::ingest`] has learned about one shared [`Series`].
struct Known {
    /// Keeps the address, which is the key, from being used again.
    _series: Arc<Series>,
    /// Present until the first sample decides about the series.
    labels: Option<Arc<LabelSet>>,
    size: usize,
    target: Option<String>,
    slot: Option<usize>,
}
impl Known {
    fn new(series: &Arc<Series>) -> Self {
        let l = labels(series);
        Self {
            _series: Arc::clone(series),
            size: label_bytes(&l),
            target: target(series, &l).cloned(),
            labels: Some(Arc::new(l)),
            slot: None,
        }
    }
}

/// Whether the samples of a series tell about the scrape itself.
fn evidence(s: &Series) -> bool {
    s.name.as_ref() == "up" || s.name.starts_with("scrape_")
}

fn collision() -> super::Error {
    error(
        "METRIC_IDENTITY",
        [0, 0],
        "disambiguate colliding or incompatible series",
    )
}

/// What one call of [`Dataset::load`] keeps. The series move to
/// [`Dataset::series`] at the end.
struct Load<'a> {
    c: &'a Checked,
    diagnostic: bool,
    max_bytes: usize,
    known: HashMap<*const Series, usize>,
    identities: Vec<Known>,
    /// The series of the last sample.
    current: (*const Series, usize),
    slots: Slots,
    catalog: BTreeMap<usize, (Kind, String)>,
    samples: u64,
    buckets: u64,
    bytes: usize,
}
impl Load<'_> {
    /// Samples of one series share it, so its labels are projected once.
    fn identity(&mut self, s: &Arc<Series>) -> &mut Known {
        let series = Arc::as_ptr(s);
        if self.current.0 != series {
            let next = self.identities.len();
            let i = *self.known.entry(series).or_insert(next);
            if i == next {
                let known = Known::new(s);
                self.bytes = self.bytes.saturating_add(known.size);
                self.identities.push(known);
            }
            self.current = (series, i);
        }
        &mut self.identities[self.current.1]
    }
}
#[derive(Default)]
struct Slots {
    by_labels: HashMap<Arc<LabelSet>, usize>,
    all: Vec<(Arc<LabelSet>, SeriesData)>,
}
impl Slots {
    fn add(&mut self, l: Arc<LabelSet>, points: SeriesData) -> usize {
        self.by_labels.insert(Arc::clone(&l), self.all.len());
        self.all.push((l, points));
        self.all.len() - 1
    }
}

/// Where the series of a selector come from.
#[derive(Clone, Copy, Default)]
pub(super) struct Origin {
    push: bool,
    /// Scrapes can tell whether samples are missing.
    pull: bool,
}

#[derive(Debug, Default)]
pub struct Dataset {
    pub series: BTreeMap<LabelSet, Vec<Sample>>,
    pub targets: BTreeMap<String, BTreeMap<u64, Tick>>,
    pub gaps: Vec<Gap>,
    pub exhausted: bool,
    pub sources_tried: Vec<String>,
    pub unavailable: bool,
    /// Series that are not in `series`. None is a list of samples.
    pub(super) columns: HashMap<Arc<LabelSet>, SeriesData>,
    pub(super) index: BTreeMap<usize, Vec<Arc<LabelSet>>>,
    pub(super) regex_work: u64,
    pub(super) retained_bytes: u64,
}
impl Dataset {
    /// The labels of all series.
    fn labels(&self) -> impl Iterator<Item = &LabelSet> {
        let columns = self.columns.keys().map(AsRef::as_ref);
        self.series.keys().chain(columns)
    }
    /// A populated vector can still be missing an expected group.
    /// A push sibling cannot prove the absent group was scraped.
    #[must_use]
    pub fn proves_membership(&self, target: Option<&str>) -> bool {
        !self.targets.is_empty()
            && target.is_none_or(|id| self.targets.contains_key(id))
            && self.labels().all(|l| {
                l.get("__scope__").is_some_and(|s| s == "vela.pull")
                    && l.get("__service__").is_some_and(|s| s == "prometheus")
                    && l.get("target_id")
                        .is_some_and(|id| self.targets.contains_key(id))
            })
    }

    /// The samples of each series must be ordered by (event time, committed
    /// sequence). The order of the series among each other is free.
    pub fn load(
        &mut self,
        c: &Checked,
        rows: impl IntoIterator<Item = Sample>,
        pace: &Pacer,
    ) -> Result<Vec<MetricType>> {
        self.ingest(c, rows, pace, false)
    }
    pub fn catalog(
        &mut self,
        c: &Checked,
        rows: impl IntoIterator<Item = Sample>,
        pace: &Pacer,
    ) -> Result<()> {
        self.ingest(c, rows, pace, true).map(|_| ())
    }
    /// As [`Dataset::load`]. No list has samples of more than one series, and
    /// no series is in more than one list.
    pub fn load_series(
        &mut self,
        c: &Checked,
        series: Vec<SeriesData>,
        pace: &Pacer,
    ) -> Result<Vec<MetricType>> {
        self.fill(c, pace, false, |data, load| {
            for samples in series {
                if !pace.batch(0) {
                    data.exhausted = true;
                    break;
                }
                let samples = match samples {
                    SeriesData::Samples(samples) => samples,
                    columns => {
                        if !data.add_columns(load, columns)? {
                            return Ok(());
                        }
                        continue;
                    }
                };
                let Err(samples) = data.add_series(load, samples)? else {
                    continue;
                };
                for s in samples {
                    if !data.add(load, s)? {
                        return Ok(());
                    }
                }
            }
            Ok(())
        })
    }
    fn ingest(
        &mut self,
        c: &Checked,
        rows: impl IntoIterator<Item = Sample>,
        pace: &Pacer,
        diagnostic: bool,
    ) -> Result<Vec<MetricType>> {
        self.fill(c, pace, diagnostic, |data, load| {
            for (j, s) in rows.into_iter().enumerate() {
                if j % 128 == 0 && !pace.batch(0) {
                    data.exhausted = true;
                    break;
                }
                if !data.add(load, s)? {
                    break;
                }
            }
            Ok(())
        })
    }
    fn fill(
        &mut self,
        c: &Checked,
        pace: &Pacer,
        diagnostic: bool,
        rows: impl FnOnce(&mut Self, &mut Load) -> Result<()>,
    ) -> Result<Vec<MetricType>> {
        let mut load = Load {
            c,
            diagnostic,
            max_bytes: pace
                .limits
                .max_memory_bytes
                .min(c.plan.limits.max_intermediate_bytes as usize),
            known: HashMap::new(),
            identities: vec![],
            current: (std::ptr::null(), 0),
            slots: Slots::default(),
            catalog: BTreeMap::new(),
            samples: 0,
            buckets: 0,
            bytes: 0,
        };
        let result = rows(self, &mut load);
        for (l, points) in load.slots.all {
            match points {
                SeriesData::Samples(s) => drop(self.series.insert(Arc::unwrap_or_clone(l), s)),
                columns => drop(self.columns.insert(l, columns)),
            }
        }
        result?;
        self.retained_bytes = load.bytes as u64;
        self.finish_ticks();
        c.infer(&load.catalog)
    }
    /// Takes all samples of a series at once, or returns them if they have to
    /// be looked at one by one.
    fn add_series(
        &mut self,
        load: &mut Load,
        samples: Vec<Sample>,
    ) -> Result<std::result::Result<(), Vec<Sample>>> {
        let Some(first) = samples.first() else {
            return Ok(Ok(()));
        };
        let target = load.identity(&first.series).target.clone();
        let histograms = matches!(first.series.kind, Kind::Explicit(_) | Kind::Exponential(_));
        let simple = !(histograms || target.is_some() && evidence(&first.series))
            && samples
                .windows(2)
                .all(|w| w[0].event_ns < w[1].event_ns && Arc::ptr_eq(&w[0].series, &w[1].series));
        let count = samples.len();
        let bytes = load
            .bytes
            .saturating_add(count.saturating_mul(SAMPLE_BYTES as usize));
        if !simple
            || bytes > load.max_bytes
            || load.samples + count as u64 > load.c.plan.limits.max_scanned_samples
            || load.identity(&first.series).slot.is_some()
        {
            return Ok(Err(samples));
        }
        if let Some(id) = target {
            self.targets.entry(id).or_default();
        }
        let before = std::mem::replace(&mut load.bytes, bytes);
        load.samples += count as u64;
        if self.select(load, &first.series)?
            && let Some(slot) = load.identity(&first.series).slot
        {
            let points = &mut load.slots.all[slot].1;
            if !points.is_empty() {
                // Another identity has the same labels.
                load.samples -= count as u64;
                load.bytes = before;
                return Ok(Err(samples));
            }
            *points = SeriesData::Samples(samples);
        }
        Ok(Ok(()))
    }
    /// Takes all samples of a series at once. Returns false when a limit does
    /// not permit that. The answer is truncated then, so none of them count.
    fn add_columns(&mut self, load: &mut Load, mut columns: SeriesData) -> Result<bool> {
        let (series, width) = match &columns {
            SeriesData::Samples(_) => unreachable!("samples are not columns"),
            SeriesData::Numbers(n) => (Arc::clone(&n.series), 0),
            SeriesData::Distributions(d) => (Arc::clone(&d.series), d.width),
        };
        let count = columns.len() as u64;
        if count == 0 {
            return Ok(true);
        }
        if let Some(id) = &load.identity(&series).target
            && !self.targets.contains_key(id)
        {
            self.targets.insert(id.clone(), BTreeMap::new());
        }
        let limits = &load.c.plan.limits;
        let bytes = count.saturating_mul(SAMPLE_BYTES + width as u64 * 48);
        load.bytes = load.bytes.saturating_add(bytes as usize);
        load.buckets = load.buckets.saturating_add(count * width as u64);
        load.samples = load.samples.saturating_add(count);
        if load.bytes > load.max_bytes
            || load.buckets > limits.max_histogram_buckets
            || load.samples > limits.max_scanned_samples
        {
            self.exhausted = true;
            return Ok(false);
        }
        if !self.select(load, &series)? {
            return Ok(false);
        }
        if let Some(slot) = load.identity(&series).slot {
            let points = &mut load.slots.all[slot].1;
            if !points.is_empty() {
                return Err(collision());
            }
            match &mut columns {
                SeriesData::Samples(_) => {}
                SeriesData::Numbers(n) => {
                    if let Some(places) = distinct(&n.at_ns) {
                        n.pick(&places);
                    }
                }
                SeriesData::Distributions(d) => {
                    if let Some(places) = distinct(&d.at_ns) {
                        d.pick(&places);
                    }
                }
            }
            *points = columns;
        }
        Ok(true)
    }
    /// Returns false when a limit does not permit more samples.
    fn add(&mut self, load: &mut Load, s: Sample) -> Result<bool> {
        let limits = &load.c.plan.limits;
        let b = match &s.value {
            V::Explicit(h) => h.bucket_counts.len(),
            V::Exponential(h) => {
                1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
            }
            _ => 0,
        };
        let known = load.identity(&s.series);
        if let Some(id) = &known.target {
            self.observe_target(&s, id);
        }
        load.buckets = load.buckets.saturating_add(b as u64);
        load.bytes = load.bytes.saturating_add(SAMPLE_BYTES as usize + b * 48);
        if load.bytes > load.max_bytes
            || load.buckets > limits.max_histogram_buckets
            || load.samples >= limits.max_scanned_samples
        {
            self.exhausted = true;
            return Ok(false);
        }
        load.samples += 1;
        if !self.select(load, &s.series)? {
            return Ok(false);
        }
        let Some(slot) = load.identity(&s.series).slot else {
            return Ok(true);
        };
        let SeriesData::Samples(points) = &mut load.slots.all[slot].1 else {
            return Err(collision());
        };
        if let Some(last) = points.last() {
            if !Arc::ptr_eq(&last.series, &s.series) && last.series != s.series {
                return Err(collision());
            }
            if last.event_ns == s.event_ns {
                points.pop();
            }
        }
        points.push(s);
        Ok(true)
    }
    /// Find out where the samples of a series belong. Returns false when a
    /// limit does not permit more samples.
    fn select(&mut self, load: &mut Load, s: &Arc<Series>) -> Result<bool> {
        let c = load.c;
        let known = load.identity(s);
        let size = known.size;
        if known.slot.is_some() {
            return Ok(true);
        }
        let Some(l) = known.labels.take() else {
            return Ok(true);
        };
        // Another identity can project to the same labels.
        let mut slot = load.slots.by_labels.get(&*l).copied();
        if slot.is_none()
            && let Some((l, points)) = self.series.remove_entry(&*l)
        {
            slot = Some(load.slots.add(Arc::new(l), SeriesData::Samples(points)));
        } else if slot.is_none()
            && let Some((l, columns)) = self.columns.remove_entry(&*l)
        {
            slot = Some(load.slots.add(l, columns));
        }
        if slot.is_none() {
            let mut keep = false;
            for (i, n) in c
                .plan
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, n)| n.op == "select")
            {
                for m in n.matchers.iter().filter(|m| m.op.ends_with('~')) {
                    self.regex_work = self.regex_work.saturating_add(
                        (l.get(&m.key).map_or(0, String::len) + 1) as u64
                            * (m.value.len() + 1) as u64,
                    );
                }
                if self.regex_work > c.plan.limits.max_regex_work {
                    self.exhausted = true;
                    break;
                }
                if c.matches(i, &l) {
                    let meta = (s.kind, s.unit.to_string());
                    if !load.diagnostic
                        && load
                            .catalog
                            .insert(i, meta.clone())
                            .is_some_and(|old| old != meta)
                    {
                        return Err(error(
                            "METRIC_TYPE",
                            n.span,
                            "select one compatible kind, unit and temporality",
                        ));
                    }
                    load.bytes = load.bytes.saturating_add(size);
                    if load.bytes > load.max_bytes {
                        self.exhausted = true;
                        return Ok(false);
                    }
                    self.index.entry(i).or_default().push(Arc::clone(&l));
                    keep = true;
                }
            }
            if !keep {
                return Ok(true);
            }
            if (self.series.len() + self.columns.len() + load.slots.all.len()) as u64
                >= c.plan.limits.max_selected_series
            {
                self.exhausted = true;
                return Ok(false);
            }
            slot = Some(load.slots.add(l, SeriesData::Samples(vec![])));
        }
        load.identity(s).slot = slot;
        Ok(true)
    }
    /// Returns true when a new scheduled tick was allocated.
    pub fn observe_tick(&mut self, s: &Sample, l: &LabelSet) -> bool {
        target(&s.series, l).is_some_and(|id| self.observe_target(s, id))
    }
    fn observe_target(&mut self, s: &Sample, id: &str) -> bool {
        let mut added = false;
        {
            let ticks = if let Some(ticks) = self.targets.get_mut(id) {
                ticks
            } else {
                self.targets.entry(id.to_owned()).or_default()
            };
            if evidence(&s.series) {
                let tick = ticks.entry(s.event_ns).or_insert_with(|| {
                    added = true;
                    Tick::default()
                });
                tick.at_ns = s.event_ns;
                tick.field(
                    &s.series.name,
                    match s.value {
                        V::Int(x) => x as f64,
                        V::Double(x) => f64::from_bits(x),
                        _ => 0.,
                    },
                );
            }
        }
        added
    }
    /// Derive gaps once all fields of each scrape have arrived.
    pub fn finish_ticks(&mut self) {
        for (id, ticks) in &self.targets {
            let mut next = None;
            for t in ticks.values() {
                let expected = t.expected_ms.unwrap_or(t.at_ns / 1_000_000);
                let skipped = next.is_some_and(|p| p < expected);
                if !t.healthy() || t.missed > 0 || t.gaps > 0 || skipped {
                    let missed = t.missed.max(t.gaps);
                    let from = t
                        .gap_start_ms
                        .or(next)
                        .unwrap_or_else(|| {
                            expected.saturating_sub(missed.saturating_mul(t.interval_ms))
                        })
                        .min(expected);
                    self.gaps.push(Gap {
                        source: opaque(id),
                        cause: if t.healthy() {
                            "scrape_skipped"
                        } else {
                            "scrape_incomplete"
                        }
                        .into(),
                        from_ns: from.saturating_mul(1_000_000),
                        through_ns: if t.healthy() {
                            expected.saturating_mul(1_000_000).saturating_sub(1)
                        } else {
                            t.at_ns
                        },
                        count: t.missed.max(t.gaps).max(1),
                    });
                }
                next = Some(expected.saturating_add(t.interval_ms));
            }
        }
    }
    pub(super) fn origin(&self, c: &Checked, i: usize) -> Origin {
        let labels = || self.index.get(&i).into_iter().flatten();
        // A successful pull cannot certify a push series, nor a different
        // service. A stale push marker by itself is never proof of absence.
        let push = labels().any(|l| {
            l.get("__scope__").is_none_or(|s| s != "vela.pull")
                || l.get("__service__").is_none_or(|s| s != "prometheus")
        });
        let other = c.plan.nodes[i].matchers.iter().any(|m| {
            m.op == "="
                && matches!(m.key.as_str(), "__service__" | "__scope__")
                && m.value
                    != if m.key == "__service__" {
                        "prometheus"
                    } else {
                        "vela.pull"
                    }
        });
        let pull = !other && (!push || labels().any(|l| l.contains_key("target_id")));
        Origin { push, pull }
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn evidence(
        &self,
        c: &Checked,
        (i, origin): (usize, Origin),
        from: u64,
        to: u64,
        empty: bool,
        instant: bool,
        q: &mut Quality,
    ) {
        let n = &c.plan.nodes[i];
        let matches = |id: &str| {
            n.matchers
                .iter()
                .enumerate()
                .filter(|(_, m)| m.key == "target_id")
                .all(|(j, m)| match m.op.as_str() {
                    "=" => m.value == id,
                    "!=" => m.value != id,
                    _ => c.patterns[&(i, j)].is_match(id) == (m.op == "=~"),
                })
        };
        let mut known = false;
        let Origin { push, pull } = origin;
        if empty && push {
            q.note(Coverage::Unverified, "push_silence");
        }
        let mut relevant = BTreeSet::new();
        for (id, ticks) in &self.targets {
            if !pull || !matches(id) {
                continue;
            }
            known = true;
            relevant.insert(opaque(id));
            let Some((_, last)) = ticks.range(..=to).next_back() else {
                q.note(Coverage::Unverified, "scrape_unknown");
                continue;
            };
            if !last.healthy()
                || last
                    .expected_ms
                    .unwrap_or_default()
                    .saturating_add(last.interval_ms)
                    <= to / 1_000_000
            {
                q.note(Coverage::Partial, "scrape_incomplete");
            }
            if empty
                && (last.at_ns < from
                    || !instant
                        && ticks.range(..=from).next_back().is_none()
                        && ticks.first_key_value().is_none_or(|(_, t)| {
                            t.at_ns > from.saturating_add(t.interval_ms.saturating_mul(1_000_000))
                        }))
            {
                q.note(Coverage::Unverified, "scrape_history_unknown");
            }
        }
        if empty && !known {
            q.note(Coverage::Unverified, "absence_unverified");
        }
        for g in &self.gaps {
            if g.from_ns <= to
                && g.through_ns >= from
                && (!g.cause.starts_with("scrape_") || relevant.contains(&g.source))
            {
                q.note(Coverage::Partial, &g.cause);
            }
        }
        if self.exhausted {
            q.note(Coverage::Partial, EXHAUSTED);
        }
        if self.unavailable {
            q.note(Coverage::Unavailable, "raw_unavailable");
        }
    }
}
pub(super) fn label_bytes(l: &LabelSet) -> usize {
    l.iter().map(|(k, v)| k.len() + v.len() + 128).sum()
}
#[derive(Debug, Serialize)]
pub struct Quality {
    pub coverage: Coverage,
    pub reasons: BTreeSet<String>,
    pub population: usize,
    pub sources_tried: Vec<String>,
}
impl Quality {
    pub(super) fn new(data: &Dataset) -> Self {
        Self {
            coverage: Coverage::Complete,
            reasons: BTreeSet::new(),
            population: 0,
            sources_tried: data.sources_tried.clone(),
        }
    }
    pub(super) fn note(&mut self, c: Coverage, r: &str) {
        self.coverage = self.coverage.max(c);
        self.reasons.insert(r.into());
    }
}

impl Checked {
    /// Disjunction of necessary conjunctions. An empty conjunction permits
    /// every identity. Reserved metadata other than name/service has no posting.
    #[must_use]
    pub fn equalities(&self) -> Vec<Vec<(&str, &str)>> {
        self.plan
            .nodes
            .iter()
            .filter(|n| n.op == "select")
            .map(|n| {
                n.matchers
                    .iter()
                    .filter(|m| {
                        m.op == "="
                            && !m.value.is_empty()
                            // These namespaces are projected by labels(), not raw point postings.
                            && !["resource.", "scope.", "point."].iter().any(|p| m.key.starts_with(p))
                            && (!m.key.starts_with("__")
                                || matches!(m.key.as_str(), "__name__" | "__service__"))
                    })
                    .map(|m| (m.key.as_str(), m.value.as_str()))
                    .collect()
            })
            .collect()
    }
}
