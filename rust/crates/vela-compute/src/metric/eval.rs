#![allow(clippy::many_single_char_names)]
use super::{
    AGG, BINARY, BTreeMap, BTreeSet, COUNTER, Checked, Dataset, GAUGE, Grid, LabelSet, Node,
    Quality, ROLLUP, Result, Shape,
    data::label_bytes,
    error,
    histogram::{Histogram, INVALID},
};
use crate::{EXHAUSTED, Pacer};
use serde::Serialize;
use vela_core::{
    Coverage,
    raw::{Sample, SampleValue as V},
};
mod ops;
use ops::{aggregate, binary, distribution, rollup};

#[derive(Clone, Debug, Serialize)]
pub struct Point {
    pub at_ns: u64,
    #[serde(skip)]
    start_ns: u64,
    #[serde(skip)]
    distribution_reset: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub integer: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<Box<Histogram>>,
    pub value: f64,
}
impl Point {
    fn new(at_ns: u64, value: f64) -> Self {
        Self {
            at_ns,
            value,
            start_ns: 0,
            distribution_reset: false,
            integer: None,
            histogram: None,
        }
    }
    fn raw(s: &Sample) -> Self {
        let mut p = Self::new(s.event_ns, f64::NAN);
        p.start_ns = s.start_ns;
        match s.value {
            V::Int(x) => {
                p.integer = Some(x);
                p.value = x as f64;
            }
            V::Double(x) => p.value = f64::from_bits(x),
            _ => p.histogram = Histogram::raw(&s.value).map(Box::new),
        }
        p
    }
}
#[derive(Clone, Debug, Serialize)]
pub struct Row {
    pub labels: LabelSet,
    pub samples: Vec<Point>,
}
type Rows = Vec<Row>;
impl Row {
    fn single(labels: LabelSet, p: Point) -> Self {
        Self {
            labels,
            samples: vec![p],
        }
    }
    fn point(&self) -> &Point {
        self.samples.last().unwrap()
    }
    fn value(&self) -> f64 {
        self.point().value
    }
}
fn scalar(t: u64, x: f64) -> Rows {
    vec![Row::single(LabelSet::new(), Point::new(t, x))]
}
#[derive(Debug, Serialize)]
pub struct Step {
    pub at_ms: u64,
    pub quality: Quality,
    pub rows: Rows,
}
#[derive(Debug, Serialize)]
pub struct Output {
    pub coverage: Coverage,
    pub reasons: BTreeSet<String>,
    pub sources_tried: Vec<String>,
    pub steps: Vec<Step>,
    pub truncated: bool,
    pub throttled_ms: u64,
}
struct Eval<'a> {
    c: &'a Checked,
    data: &'a Dataset,
    /// Series of each selector, ordered by labels.
    selected: BTreeMap<usize, Vec<(&'a LabelSet, &'a [Sample])>>,
    pace: &'a Pacer,
    q: Quality,
    work: u64,
    regex: u64,
    bytes: u64,
    stopped: bool,
}
impl Checked {
    pub fn run(&self, grid: Grid, data: &Dataset, pace: &Pacer) -> Result<Output> {
        self.admit(grid, super::Bounds::default(), pace.limits.max_memory_bytes)?;
        let mut e = Eval {
            c: self,
            data,
            selected: data
                .index
                .iter()
                .map(|(i, all)| {
                    let mut all: Vec<_> = all.iter().map(|l| (l, &*data.series[l])).collect();
                    all.sort_unstable_by_key(|(l, _)| *l);
                    (*i, all)
                })
                .collect(),
            pace,
            q: Quality::new(data),
            work: 0,
            regex: data.regex_work,
            bytes: 0,
            stopped: data.exhausted,
        };
        let mut out = Output {
            coverage: Coverage::Complete,
            reasons: BTreeSet::new(),
            steps: vec![],
            sources_tried: data.sources_tried.clone(),
            truncated: false,
            throttled_ms: 0,
        };
        let mut output = 0;
        let mut retained = data.retained_bytes;
        for k in 0..=(grid.to_ms - grid.from_ms) / grid.step_ms {
            let t = grid.from_ms + k * grid.step_ms;
            e.bytes = retained;
            let rows = e.eval(self.plan.nodes.len() - 1, t * 1_000_000, false)?;
            output += rows.iter().map(|r| r.samples.len() as u64).sum::<u64>();
            if e.stopped || output > self.plan.limits.max_output_samples || !pace.batch(0) {
                out.truncated = true;
                out.coverage = out.coverage.max(Coverage::Partial);
                out.reasons.insert(EXHAUSTED.into());
                break;
            }
            retained = retained.saturating_add(size(&rows) + 256);
            out.coverage = out.coverage.max(e.q.coverage);
            out.reasons.extend(e.q.reasons.iter().cloned());
            out.steps.push(Step {
                at_ms: t,
                quality: std::mem::replace(&mut e.q, Quality::new(data)),
                rows,
            });
        }
        out.throttled_ms = pace.throttled_ms();
        Ok(out)
    }
}
fn size(rows: &Rows) -> u64 {
    rows.iter()
        .map(|r| {
            (label_bytes(&r.labels)
                + 128
                + r.samples
                    .iter()
                    .map(|p| 192 + p.histogram.as_ref().map_or(0, |h| h.len()) * 128)
                    .sum::<usize>()) as u64
        })
        .sum()
}
fn remove_name(l: &mut LabelSet) {
    l.remove("__name__");
}
impl Eval<'_> {
    fn charge(&mut self, amount: u64) -> bool {
        self.bytes = self.bytes.saturating_add(amount);
        self.stopped |= self.bytes
            > self
                .c
                .plan
                .limits
                .max_intermediate_bytes
                .min(self.pace.limits.max_memory_bytes as u64)
            || self.pace.expired();
        !self.stopped
    }
    fn eval(&mut self, i: usize, t: u64, pre: bool) -> Result<Rows> {
        if self.stopped {
            return Ok(vec![]);
        }
        let n = &self.c.plan.nodes[i];
        let op = n.op.as_str();
        let Some(end) = t.checked_sub(n.offset_ms * 1_000_000) else {
            self.q.note(Coverage::Unverified, "before_epoch");
            return Ok(vec![]);
        };
        let start = end.saturating_sub(n.window_ms * 1_000_000);
        let mut rows = match op {
            "literal" => scalar(t, n.number.unwrap()),
            "time" => scalar(t, t as f64 / 1e9),
            "select" => self.select(i, start, end, pre),
            "subquery" => {
                let stride = n.resolution_ms * 1_000_000;
                let mut map = BTreeMap::<LabelSet, Vec<Point>>::new();
                let mut count = 0;
                let first = if pre {
                    start / stride
                } else {
                    start / stride + 1
                };
                if first > end / stride {
                    self.q.note(Coverage::Unverified, "empty_subquery_grid");
                }
                for j in first..=end / stride {
                    let at = j * stride;
                    if at < start.saturating_sub(self.c.plan.lookback_ms * 1_000_000) {
                        continue;
                    }
                    let mut series = self.eval(n.args[0], at, false)?;
                    if pre {
                        let present: BTreeSet<_> = series.iter().map(|r| &r.labels).collect();
                        map.retain(|l, _| present.contains(l));
                    }
                    for r in series.drain(..) {
                        let mut p = r.point().clone();
                        p.at_ns = at;
                        map.entry(r.labels).or_default().push(p);
                        count += 1;
                    }
                    if count > self.c.plan.limits.max_window_samples || self.stopped {
                        self.stopped = true;
                        break;
                    }
                }
                if pre {
                    map.retain(|_, points| points.last().is_some_and(|p| p.at_ns > start));
                    if map.values().any(|points| points[0].at_ns > start) {
                        self.q.note(Coverage::Partial, "lost_predecessor");
                    }
                }
                map.into_iter()
                    .map(|(labels, samples)| Row { labels, samples })
                    .collect()
            }
            _ => {
                let mut args = vec![];
                // Compute each branch with independent evidence before union.
                // A gap on the left must not change a right-side absent().
                let mut combined = std::mem::replace(&mut self.q, Quality::new(self.data));
                for a in &n.args {
                    args.push(self.eval(*a, t, COUNTER.contains(&op))?);
                    combined.coverage = combined.coverage.max(self.q.coverage);
                    combined.population += self.q.population;
                    combined.reasons.append(&mut self.q.reasons);
                    self.q = Quality::new(self.data);
                }
                self.q = combined;
                if self.stopped {
                    return Ok(vec![]);
                }
                let params: Vec<f64> = args
                    .iter()
                    .zip(&n.args)
                    .filter(|(_, a)| self.c.types[**a].shape == Shape::Scalar)
                    .map(|(v, _)| v.first().map_or(f64::NAN, Row::value))
                    .collect();
                if BINARY.contains(&op) {
                    let right = args.pop().unwrap();
                    let left = args.pop().unwrap();
                    let scalars =
                        [n.args[0], n.args[1]].map(|a| self.c.types[a].shape == Shape::Scalar);
                    if scalars == [false, false]
                        && (left.len() + right.len()) as u64 > self.c.plan.limits.max_join_entries
                    {
                        self.stopped = true;
                        return Ok(vec![]);
                    }
                    binary(n, left, right, scalars, t)?
                } else {
                    let v = n
                        .args
                        .iter()
                        .position(|a| self.c.types[*a].shape != Shape::Scalar)
                        .unwrap_or(0);
                    let mut input = args.swap_remove(v);
                    if COUNTER.contains(&op) {
                        ops::classic_resets(&mut input, &mut self.q);
                    }
                    if AGG.contains(&op) {
                        aggregate(n, input, &params, t, &mut self.q)
                    } else if op.starts_with("histogram_") {
                        distribution(op, input, &params, t, &mut self.q)
                    } else if matches!(op, "absent" | "absent_over_time") {
                        if input.is_empty() && self.q.coverage == Coverage::Complete {
                            let mut labels = LabelSet::new();
                            let child = &self.c.plan.nodes[n.args[0]];
                            for m in &child.matchers {
                                if m.op == "=" && m.key != "__name__" {
                                    labels.insert(m.key.clone(), m.value.clone());
                                }
                            }
                            vec![Row::single(labels, Point::new(t, 1.))]
                        } else {
                            vec![]
                        }
                    } else if COUNTER.contains(&op) || ROLLUP.contains(&op) || GAUGE.contains(&op) {
                        input
                            .into_iter()
                            .filter_map(|mut r| {
                                remove_name(&mut r.labels);
                                match rollup(op, &r.samples, &params, t) {
                                    Ok(p) => Some(Row::single(r.labels, p)),
                                    Err(reason) => {
                                        self.q.note(Coverage::Partial, reason);
                                        None
                                    }
                                }
                            })
                            .collect()
                    } else {
                        self.transform(i, input, &params, t)
                    }
                }
            }
        };
        self.work = self.work.saturating_add(rows.len().max(1) as u64);
        if self.work > self.c.plan.limits.max_evaluation_steps
            || !self.charge(if op == "select" { 0 } else { size(&rows) })
            || !self.pace.batch(0)
        {
            self.stopped = true;
            return Ok(vec![]);
        }
        if op == "select" {
            // Ordered and distinct already.
            return Ok(rows);
        }
        rows.sort_by(|a, b| a.labels.cmp(&b.labels));
        if rows.windows(2).any(|p| p[0].labels == p[1].labels) {
            return Err(error(
                "METRIC_DUPLICATE",
                n.span,
                "retain distinguishing output labels",
            ));
        }
        Ok(rows)
    }
    fn select(&mut self, i: usize, start: u64, end: u64, pre: bool) -> Rows {
        let instant = self.c.plan.nodes[i].window_ms == 0;
        let from = if instant || pre {
            start.saturating_sub(self.c.plan.lookback_ms * 1_000_000)
        } else {
            start.saturating_add(1)
        };
        let mut rows = vec![];
        let mut count = 0;
        for k in 0..self.selected.get(&i).map_or(0, Vec::len) {
            let (l, all) = self.selected[&i][k];
            let hi = all.partition_point(|s| s.event_ns <= end);
            let mut lo = all[..hi].partition_point(|s| s.event_ns <= start);
            if instant || pre {
                lo = lo.saturating_sub(1);
            }
            let mut slice = &all[lo..hi];
            if slice.first().is_some_and(|s| s.event_ns < from) {
                slice = &slice[1..];
            }
            if let Some(j) = slice.iter().rposition(|s| matches!(s.value, V::Stale)) {
                slice = &slice[j + 1..];
                if pre && !slice.is_empty() {
                    self.q.note(Coverage::Partial, "stale_boundary");
                }
            }
            if slice.is_empty() || pre && slice.last().unwrap().event_ns <= start {
                continue;
            }
            if pre && slice[0].event_ns > start {
                self.q.note(Coverage::Partial, "lost_predecessor");
            }
            count += slice.len() as u64;
            if !instant && count > self.c.plan.limits.max_window_samples || !self.charge(0) {
                self.stopped = true;
                break;
            }
            let allocation = slice.iter().fold(label_bytes(l) + 128, |total, s| {
                let buckets = match &s.value {
                    V::Explicit(h) => h.bucket_counts.len(),
                    V::Exponential(h) => {
                        1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
                    }
                    _ => 0,
                };
                total.saturating_add(192 + buckets * 128)
            });
            if !self.charge(allocation as u64) {
                break;
            }
            rows.push(Row {
                labels: l.clone(),
                samples: slice.iter().map(Point::raw).collect(),
            });
        }
        self.q.population += rows.len();
        self.data
            .evidence(self.c, i, from, end, rows.is_empty(), instant, &mut self.q);
        rows
    }
    fn transform(&mut self, i: usize, mut rows: Rows, p: &[f64], t: u64) -> Rows {
        let n = &self.c.plan.nodes[i];
        let op = n.op.as_str();
        if op == "scalar" {
            return scalar(
                t,
                if rows.len() == 1 {
                    rows[0].value()
                } else {
                    f64::NAN
                },
            );
        }
        if op == "vector" {
            return scalar(t, p[0]);
        }
        if op == "clamp" && p[0] > p[1] {
            return vec![];
        }
        for r in &mut rows {
            let s = &n.strings;
            if matches!(op, "label_join" | "label_replace") {
                let get = |k: &String| r.labels.get(k).map_or("", String::as_str);
                let value = if op == "label_join" {
                    let count = s[2..]
                        .iter()
                        .map(|k| get(k).len() + s[1].len())
                        .sum::<usize>();
                    if count > 65536 {
                        self.stopped = true;
                        break;
                    }
                    s[2..].iter().map(get).collect::<Vec<_>>().join(&s[1])
                } else {
                    let v = get(&s[2]);
                    let re = &self.c.patterns[&(i, 0)];
                    self.regex = self
                        .regex
                        .saturating_add((v.len() + 1) as u64 * (s[3].len() + 1) as u64);
                    if self.regex > self.c.plan.limits.max_regex_work {
                        self.stopped = true;
                        break;
                    }
                    if !re.is_match(v) {
                        continue;
                    }
                    if v.len().saturating_mul(s[1].matches('$').count()) > 65536 {
                        self.stopped = true;
                        break;
                    }
                    re.replace(v, s[1].as_str()).into_owned()
                };
                if value.len() > 65536 || !self.charge(value.len() as u64) {
                    self.stopped = true;
                    break;
                }
                if value.is_empty() {
                    r.labels.remove(&s[0]);
                } else {
                    r.labels.insert(s[0].clone(), value);
                }
                continue;
            }
            let x = r.value();
            let y = match op {
                "abs" => x.abs(),
                "floor" => x.floor(),
                "ceil" => x.ceil(),
                "round" => {
                    let d = p.first().copied().unwrap_or(1.);
                    (x / d + 0.5).floor() * d
                }
                "clamp" => x.max(p[0]).min(p[1]),
                "clamp_min" => x.max(p[0]),
                "clamp_max" => x.min(p[0]),
                "timestamp" => r.point().at_ns as f64 / 1e9,
                _ => unreachable!(),
            };
            remove_name(&mut r.labels);
            r.samples = vec![Point::new(t, y)];
        }
        rows
    }
}
