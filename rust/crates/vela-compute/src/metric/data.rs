use super::{BTreeMap, BTreeSet, Checked, LabelSet, MetricType, Result, Series, error};
use crate::{EXHAUSTED, Pacer};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
};
use vela_core::{
    Coverage,
    raw::{Sample, SampleValue as V},
};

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
    labels: Option<LabelSet>,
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
            labels: Some(l),
            slot: None,
        }
    }
}

/// Series under construction. They move to [`Dataset::series`] at the end.
#[derive(Default)]
struct Loaded {
    known: HashMap<*const Series, Known>,
    slots: Slots,
}
#[derive(Default)]
struct Slots {
    by_labels: BTreeMap<LabelSet, usize>,
    all: Vec<(LabelSet, Vec<Sample>)>,
}
impl Slots {
    fn add(&mut self, l: LabelSet, points: Vec<Sample>) -> usize {
        self.by_labels.insert(l.clone(), self.all.len());
        self.all.push((l, points));
        self.all.len() - 1
    }
}

#[derive(Debug, Default)]
pub struct Dataset {
    pub series: BTreeMap<LabelSet, Vec<Sample>>,
    pub targets: BTreeMap<String, BTreeMap<u64, Tick>>,
    pub gaps: Vec<Gap>,
    pub exhausted: bool,
    pub sources_tried: Vec<String>,
    pub unavailable: bool,
    pub(super) index: BTreeMap<usize, Vec<LabelSet>>,
    pub(super) regex_work: u64,
    pub(super) retained_bytes: u64,
}
impl Dataset {
    /// A populated vector can still be missing an expected group.
    /// A push sibling cannot prove the absent group was scraped.
    #[must_use]
    pub fn proves_membership(&self, target: Option<&str>) -> bool {
        !self.targets.is_empty()
            && target.is_none_or(|id| self.targets.contains_key(id))
            && self.series.keys().all(|l| {
                l.get("__scope__").is_some_and(|s| s == "vela.pull")
                    && l.get("__service__").is_some_and(|s| s == "prometheus")
                    && l.get("target_id")
                        .is_some_and(|id| self.targets.contains_key(id))
            })
    }

    /// Input must be ordered by (event time, committed sequence).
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
    fn ingest(
        &mut self,
        c: &Checked,
        rows: impl IntoIterator<Item = Sample>,
        pace: &Pacer,
        diagnostic: bool,
    ) -> Result<Vec<MetricType>> {
        let mut loaded = Loaded::default();
        let result = self.ingest_rows(c, rows, pace, diagnostic, &mut loaded);
        self.series.extend(loaded.slots.all);
        result
    }
    fn ingest_rows(
        &mut self,
        c: &Checked,
        rows: impl IntoIterator<Item = Sample>,
        pace: &Pacer,
        diagnostic: bool,
        loaded: &mut Loaded,
    ) -> Result<Vec<MetricType>> {
        let Loaded { known, slots } = loaded;
        let mut catalog = BTreeMap::new();
        let mut buckets = 0u64;
        let mut bytes = 0usize;
        let max_bytes = pace
            .limits
            .max_memory_bytes
            .min(c.plan.limits.max_intermediate_bytes as usize);
        for (j, s) in rows.into_iter().enumerate() {
            if j % 128 == 0 && !pace.batch(0) {
                self.exhausted = true;
                break;
            }
            // Samples of one series share it, so its labels are projected once.
            let known = match known.entry(Arc::as_ptr(&s.series)) {
                Entry::Occupied(e) => e.into_mut(),
                Entry::Vacant(e) => e.insert(Known::new(&s.series)),
            };
            let size = known.size;
            let b = match &s.value {
                V::Explicit(h) => h.bucket_counts.len(),
                V::Exponential(h) => {
                    1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
                }
                _ => 0,
            };
            buckets = buckets.saturating_add(b as u64);
            bytes = bytes.saturating_add(size + 512 + b * 48);
            if bytes
                > pace
                    .limits
                    .max_memory_bytes
                    .min(c.plan.limits.max_intermediate_bytes as usize)
                || buckets > c.plan.limits.max_histogram_buckets
                || j as u64 >= c.plan.limits.max_scanned_samples
            {
                self.exhausted = true;
                break;
            }
            if let Some(id) = &known.target {
                self.observe_target(&s, id);
            }
            if known.slot.is_none()
                && let Some(l) = known.labels.take()
            {
                // Another identity can project to the same labels.
                known.slot = slots.by_labels.get(&l).copied();
                if known.slot.is_none()
                    && let Some((l, points)) = self.series.remove_entry(&l)
                {
                    known.slot = Some(slots.add(l, points));
                }
                if known.slot.is_none() {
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
                            let meta = (s.series.kind, s.series.unit.to_string());
                            if !diagnostic
                                && catalog
                                    .insert(i, meta.clone())
                                    .is_some_and(|old| old != meta)
                            {
                                return Err(error(
                                    "METRIC_TYPE",
                                    n.span,
                                    "select one compatible kind, unit and temporality",
                                ));
                            }
                            bytes = bytes.saturating_add(size);
                            if bytes > max_bytes {
                                self.exhausted = true;
                                return c.infer(&catalog);
                            }
                            self.index.entry(i).or_default().push(l.clone());
                            keep = true;
                        }
                    }
                    if !keep {
                        continue;
                    }
                    if (self.series.len() + slots.all.len()) as u64
                        >= c.plan.limits.max_selected_series
                    {
                        self.exhausted = true;
                        break;
                    }
                    known.slot = Some(slots.add(l, vec![]));
                }
            }
            let Some(slot) = known.slot else {
                continue;
            };
            let points = &mut slots.all[slot].1;
            if let Some(last) = points.last() {
                if !Arc::ptr_eq(&last.series, &s.series) && last.series != s.series {
                    return Err(error(
                        "METRIC_IDENTITY",
                        [0, 0],
                        "disambiguate colliding or incompatible series",
                    ));
                }
                if last.event_ns == s.event_ns {
                    points.pop();
                }
            }
            points.push(s);
        }
        self.retained_bytes = bytes as u64;
        self.finish_ticks();
        c.infer(&catalog)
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
            if s.series.name.as_ref() == "up" || s.series.name.starts_with("scrape_") {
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
    #[allow(clippy::too_many_arguments)]
    pub(super) fn evidence(
        &self,
        c: &Checked,
        i: usize,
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
        // A successful pull cannot certify a push series, nor a different
        // service. A stale push marker by itself is never proof of absence.
        let push = self.index.get(&i).into_iter().flatten().any(|l| {
            l.get("__scope__").is_none_or(|s| s != "vela.pull")
                || l.get("__service__").is_none_or(|s| s != "prometheus")
        });
        let other = n.matchers.iter().any(|m| {
            m.op == "="
                && matches!(m.key.as_str(), "__service__" | "__scope__")
                && m.value
                    != if m.key == "__service__" {
                        "prometheus"
                    } else {
                        "vela.pull"
                    }
        });
        let pull = !other
            && (!push
                || self
                    .index
                    .get(&i)
                    .into_iter()
                    .flatten()
                    .any(|l| l.contains_key("target_id")));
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
