#![allow(clippy::many_single_char_names)]
use super::{
    AGG, BINARY, BTreeMap, BTreeSet, COUNTER, Checked, Dataset, Grid, LabelSet, Node, Quality,
    Result, Shape,
    data::{Origin, Reading, label_bytes},
    error,
    histogram::{Histogram, INVALID},
};
use crate::{
    EXHAUSTED, Pacer,
    pool::{Speed, with_pool},
};
use serde::Serialize;
use std::{
    borrow::Cow,
    collections::HashMap,
    ops::{ControlFlow, Range},
    sync::Arc,
};
use vela_core::{Coverage, raw::Sample};
mod fused;
mod labels;
mod observed;
mod ops;
pub use labels::Labels;
use labels::{Derive, Interner, Positions, sort_key, without};
pub(super) use observed::restarted;
use observed::{Bounds, Observed, Samples, Window};
use ops::Rollup;
use ops::{aggregate, binary, distribution};

#[derive(Clone, Debug, Serialize)]
pub struct Point {
    pub at_ns: u64,
    #[serde(skip)]
    start_ns: u64,
    #[serde(skip)]
    distribution_reset: bool,
    /// When the sample was taken, which a subquery or a rollup gives another time.
    #[serde(skip)]
    seen_ns: u64,
    /// How many times its series had ended before.
    #[serde(skip)]
    ended: usize,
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
            seen_ns: at_ns,
            ended: 0,
            integer: None,
            histogram: None,
        }
    }
    fn buckets(&self) -> usize {
        self.histogram.as_ref().map_or(0, |h| h.len())
    }
    fn raw(s: &Sample) -> Self {
        let Some(x) = Reading::of(&s.value) else {
            let mut p = Self::read(s.event_ns, s.start_ns, Reading::Stale);
            p.histogram = Histogram::raw(&s.value).map(Box::new);
            return p;
        };
        Self::read(s.event_ns, s.start_ns, x)
    }
    fn read(at_ns: u64, start_ns: u64, x: Reading) -> Self {
        let mut p = Self::new(at_ns, number(x));
        p.start_ns = start_ns;
        if let Reading::Int(x) = x {
            p.integer = Some(x);
        }
        p
    }
}
fn number(x: Reading) -> f64 {
    match x {
        Reading::Stale => f64::NAN,
        Reading::Int(x) => x as f64,
        Reading::Double(x) => f64::from_bits(x),
    }
}
#[derive(Clone, Debug, Serialize)]
pub struct Row {
    pub labels: Labels,
    pub samples: Vec<Point>,
}
/// A row during evaluation. A selection lends its samples.
struct Series<'a> {
    labels: Labels,
    samples: Samples<'a>,
}
type Rows<'a> = Vec<Series<'a>>;
impl Series<'_> {
    fn single(labels: Labels, p: Point) -> Self {
        Self {
            labels,
            samples: Samples::One(p),
        }
    }
    fn point(&self) -> Cow<'_, Point> {
        self.samples.last()
    }
    fn value(&self) -> f64 {
        self.samples.value()
    }
}
#[derive(Debug, Serialize)]
pub struct Step {
    pub at_ms: u64,
    pub quality: Quality,
    pub rows: Vec<Row>,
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
/// Series of one selector, ordered by labels.
type Selected<'a> = Vec<(Labels, &'a Observed<'a>)>;
struct Eval<'a> {
    c: &'a Checked,
    data: &'a Dataset,
    selected: Arc<BTreeMap<usize, Selected<'a>>>,
    labels: Interner,
    /// The last input order of each node and the order by labels.
    orders: Vec<Order>,
    /// Where the windows of each series began and ended in the last step.
    hints: Vec<Vec<[usize; 2]>>,
    origins: Vec<Origin>,
    pace: &'a Pacer,
    q: Quality,
    work: u64,
    regex: u64,
    bytes: u64,
    max_bytes: u64,
    stopped: bool,
}
#[derive(Clone, Default)]
struct Order {
    input: Vec<usize>,
    /// Empty if the input is in order.
    sorted: Vec<usize>,
}
impl Order {
    /// Sorts by labels. Steps mostly repeat the series of the step before, so
    /// their order is known. Returns false if two rows have equal labels.
    fn apply(&mut self, rows: &mut Rows) -> bool {
        if !self
            .input
            .iter()
            .copied()
            .eq(rows.iter().map(|r| r.labels.id()))
        {
            self.input.clear();
            let mut sorted: Vec<_> = (0..rows.len()).collect();
            sorted.sort_by_cached_key(|i| sort_key(&rows[*i].labels));
            if sorted
                .windows(2)
                .any(|p| rows[p[0]].labels.id() == rows[p[1]].labels.id())
            {
                return false;
            }
            self.input.extend(rows.iter().map(|r| r.labels.id()));
            if sorted.is_sorted() {
                sorted.clear();
            }
            self.sorted = sorted;
        }
        if !self.sorted.is_empty() {
            let mut input: Vec<_> = std::mem::take(rows).into_iter().map(Some).collect();
            rows.extend(self.sorted.iter().map(|i| input[*i].take().unwrap()));
        }
        true
    }
}
/// What all steps of a query share.
struct Input<'a> {
    c: &'a Checked,
    data: &'a Dataset,
    selected: BTreeMap<usize, Selected<'a>>,
    labels: Interner,
    origins: Vec<Origin>,
    pace: &'a Pacer,
}
/// What a query has used of the limits that count all steps.
#[derive(Clone, Copy, Default)]
struct Used {
    work: u64,
    regex: u64,
    bytes: u64,
    output: u64,
}
impl Used {
    /// An upper bound of what two parts use one after the other, if `start` is
    /// what both began with.
    fn then(self, next: Self, start: Self) -> Self {
        let add = |a: u64, b: u64, start: u64| a.saturating_add(b.saturating_sub(start));
        Self {
            work: add(self.work, next.work, start.work),
            regex: add(self.regex, next.regex, start.regex),
            bytes: add(self.bytes, next.bytes, start.bytes),
            output: add(self.output, next.output, start.output),
        }
    }
}
/// For the windows of selected series.
static SPEED: Speed = Speed::new(200_000);
/// Enough windows for a thread to take at a time.
const WINDOWS: u64 = 1024;
impl Checked {
    fn bounds(&self, i: usize, start: u64, end: u64, pre: bool) -> Bounds {
        let instant = self.plan.nodes[i].window_ms == 0;
        let from = if instant || pre {
            start.saturating_sub(self.plan.lookback_ms * 1_000_000)
        } else {
            start.saturating_add(1)
        };
        Bounds {
            from,
            start,
            end,
            instant,
            pre,
        }
    }
    pub fn run(&self, grid: Grid, data: &Dataset, pace: &Pacer) -> Result<Output> {
        self.run_with(grid, data, pace, true)
    }
    /// `fuse` only says how to evaluate. The answer is the same.
    fn run_with(&self, grid: Grid, data: &Dataset, pace: &Pacer, fuse: bool) -> Result<Output> {
        self.admit(grid, super::Bounds::default(), pace.limits.max_memory_bytes)?;
        let mut labels = Interner::default();
        let observed: HashMap<&LabelSet, _> = data
            .series
            .iter()
            .map(|(l, samples)| (l, Observed::new(samples)))
            .chain(
                data.columns
                    .iter()
                    .map(|(l, n)| (l.as_ref(), Observed::columns(n))),
            )
            .collect();
        let selected: BTreeMap<usize, Selected> = data
            .index
            .iter()
            .map(|(i, all)| {
                let mut all: Vec<_> = all.iter().collect();
                all.sort_by_cached_key(|l| sort_key(l));
                let all = all
                    .into_iter()
                    .map(|l| (labels.intern(Arc::clone(l)), &observed[l.as_ref()]))
                    .collect();
                (*i, all)
            })
            .collect();
        let steps = (grid.to_ms - grid.from_ms) / grid.step_ms + 1;
        let windows = selected.values().map(Vec::len).sum::<usize>() as u64 * steps;
        let input = Input {
            c: self,
            data,
            selected,
            labels,
            origins: (0..self.plan.nodes.len())
                .map(|i| data.origin(self, i))
                .collect(),
            pace,
        };
        // Threads would not keep to a share of the CPU time.
        let threads = if pace.limits.max_cpu_ratio < 1. {
            1
        } else {
            pace.limits.max_threads
        };
        let mut out = fuse.then(|| input.fuse(grid, steps, threads)).flatten();
        if out.is_none() && threads > 1 && windows > 2 * WINDOWS {
            out = input.parallel(grid, steps, windows / steps, threads);
        }
        let mut out = out.unwrap_or_else(|| {
            let mut eval = input.evaluator(input.labels.copy());
            input.steps(&mut eval, grid, 0..steps).0
        })?;
        out.throttled_ms = pace.throttled_ms();
        Ok(out)
    }
}
impl<'a> Input<'a> {
    /// Evaluates several parts of the grid at a time. Returns nothing if the
    /// query could reach a limit that counts all steps, so that the answer ends
    /// at the same step for any number of threads.
    fn parallel(
        &self,
        grid: Grid,
        steps: u64,
        width: u64,
        threads: usize,
    ) -> Option<Result<Output>> {
        // Every step needs the labels that the first one derives.
        let mut eval = self.evaluator(self.labels.copy());
        let first = self.steps(&mut eval, grid, 0..1);
        let labels = eval.labels;
        let mut all = self.output();
        let start = self.start();
        let mut used = start;
        let mut error = None;
        let mut limited = false;
        let mut accept = |(part, more): (Result<Output>, Used)| {
            used = used.then(more, start);
            let part = match part {
                _ if self.exceeded(used) => {
                    limited = true;
                    return ControlFlow::Break(());
                }
                Ok(part) => part,
                Err(e) => {
                    error = Some(e);
                    return ControlFlow::Break(());
                }
            };
            if part.truncated && !self.pace.expired() {
                limited = true;
                return ControlFlow::Break(());
            }
            all.coverage = all.coverage.max(part.coverage);
            all.reasons.extend(part.reasons);
            all.steps.extend(part.steps);
            all.truncated = part.truncated;
            if part.truncated {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        };
        if accept(first).is_continue() {
            let size = WINDOWS.div_ceil(width);
            // All parts are in the answer, so none has to wait for the others.
            let _ = with_pool(
                threads,
                usize::MAX,
                &SPEED,
                || self.evaluator(labels.copy()),
                |eval, part| self.steps(eval, grid, part),
                |pool| {
                    let mut from = 1;
                    while from < steps {
                        let to = steps.min(from + size);
                        pool.push((to - from) * width, from..to, &mut accept)?;
                        from = to;
                    }
                    pool.finish(&mut accept)
                },
            );
        }
        (!limited).then(|| error.map_or(Ok(all), Err))
    }
    fn output(&self) -> Output {
        Output {
            coverage: Coverage::Complete,
            reasons: BTreeSet::new(),
            steps: vec![],
            sources_tried: self.data.sources_tried.clone(),
            truncated: false,
            throttled_ms: 0,
        }
    }
    fn start(&self) -> Used {
        Used {
            regex: self.data.regex_work,
            bytes: self.data.retained_bytes,
            ..Used::default()
        }
    }
    fn max_bytes(&self) -> u64 {
        let limit = self.c.plan.limits.max_intermediate_bytes;
        limit.min(self.pace.limits.max_memory_bytes as u64)
    }
    fn exceeded(&self, used: Used) -> bool {
        let limits = &self.c.plan.limits;
        used.work > limits.max_evaluation_steps
            || used.regex > limits.max_regex_work
            || used.bytes > self.max_bytes()
            || used.output > limits.max_output_samples
    }
    fn evaluator(&self, labels: Interner) -> Eval<'a> {
        let nodes = self.c.plan.nodes.len();
        let own = |all: &Selected<'a>| all.iter().map(|(l, data)| (l.copy(), *data)).collect();
        let selected = self.selected.iter().map(|(i, all)| (*i, own(all)));
        Eval {
            c: self.c,
            data: self.data,
            selected: Arc::new(selected.collect()),
            labels,
            orders: vec![Order::default(); nodes],
            hints: vec![vec![]; nodes],
            origins: self.origins.clone(),
            pace: self.pace,
            q: Quality::new(self.data),
            work: 0,
            regex: 0,
            bytes: 0,
            max_bytes: self.max_bytes(),
            stopped: self.data.exhausted,
        }
    }
    /// Evaluates some steps of the grid, one after the other.
    fn steps(&self, e: &mut Eval<'a>, grid: Grid, steps: Range<u64>) -> (Result<Output>, Used) {
        let (c, data) = (self.c, self.data);
        let mut used = self.start();
        (e.work, e.regex) = (used.work, used.regex);
        let mut out = self.output();
        let mut retained = used.bytes;
        // The input has been counted with its labels.
        let interned = e.labels.bytes;
        for k in steps {
            let t = grid.from_ms + k * grid.step_ms;
            e.bytes = retained.saturating_add(e.labels.bytes - interned);
            let rows = e.eval(c.plan.nodes.len() - 1, t * 1_000_000, false);
            (used.work, used.regex) = (e.work, e.regex);
            used.bytes = used.bytes.max(e.bytes);
            let rows = match rows {
                Ok(rows) => rows,
                Err(error) => return (Err(error), used),
            };
            used.output += rows.iter().map(|r| r.samples.len() as u64).sum::<u64>();
            if e.stopped || used.output > c.plan.limits.max_output_samples || !self.pace.batch(0) {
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
                rows: rows
                    .into_iter()
                    .map(|r| Row {
                        labels: r.labels,
                        samples: r.samples.into_points(),
                    })
                    .collect(),
            });
        }
        // What later steps would begin with.
        let end = retained.saturating_add(e.labels.bytes - interned);
        used.bytes = used.bytes.max(end);
        (Ok(out), used)
    }
}
fn size(rows: &Rows) -> u64 {
    rows.iter()
        .map(|r| {
            (r.labels.bytes() + 128 + r.samples.len() * 192 + r.samples.buckets() * 128) as u64
        })
        .sum()
}
impl<'a> Eval<'a> {
    fn scalar(&mut self, t: u64, x: f64) -> Rows<'a> {
        let labels = self.labels.intern(LabelSet::new());
        vec![Series::single(labels, Point::new(t, x))]
    }
    fn charge(&mut self, amount: u64) -> bool {
        self.stopped |= self.pace.expired();
        self.count(amount)
    }
    fn count(&mut self, amount: u64) -> bool {
        self.bytes = self.bytes.saturating_add(amount);
        self.stopped |= self.bytes > self.max_bytes;
        !self.stopped
    }
    fn eval(&mut self, i: usize, t: u64, pre: bool) -> Result<Rows<'a>> {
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
            "literal" => self.scalar(t, n.number.unwrap()),
            "time" => self.scalar(t, t as f64 / 1e9),
            "select" => self.select(i, start, end, pre),
            "subquery" => {
                let stride = n.resolution_ms * 1_000_000;
                let mut found = Positions::new(&self.labels);
                let mut all: Vec<(Labels, Vec<Point>)> = vec![];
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
                    let series = self.eval(n.args[0], at, false)?;
                    if pre {
                        // A series that is absent here starts again.
                        let mut present = Positions::new(&self.labels);
                        for r in &series {
                            let _ = present.get_or_set(&r.labels, 0);
                        }
                        for (l, points) in &mut all {
                            if present.get(l).is_none() {
                                points.clear();
                            }
                        }
                    }
                    for r in series {
                        let mut p = r.point().into_owned();
                        p.at_ns = at;
                        match found.get_or_set(&r.labels, all.len()) {
                            Ok(k) => {
                                let points = &mut all[k].1;
                                // One that ended in between starts again too.
                                if pre && points.last().is_some_and(|old| old.ended != p.ended) {
                                    points.clear();
                                }
                                points.push(p);
                            }
                            Err(_) => all.push((r.labels, vec![p])),
                        }
                        count += 1;
                    }
                    if count > self.c.plan.limits.max_window_samples || self.stopped {
                        self.stopped = true;
                        break;
                    }
                }
                if pre {
                    all.retain(|(_, points)| points.last().is_some_and(|p| p.at_ns > start));
                    if all.iter().any(|(_, points)| points[0].at_ns > start) {
                        self.q.note(Coverage::Partial, "lost_predecessor");
                    }
                }
                all.into_iter()
                    .map(|(labels, samples)| Series {
                        labels,
                        samples: Samples::Points(samples),
                    })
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
                    .map(|(v, _)| v.first().map_or(f64::NAN, Series::value))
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
                    binary(i, n, left, right, scalars, t, &mut self.labels)?
                } else {
                    let v = n
                        .args
                        .iter()
                        .position(|a| self.c.types[*a].shape != Shape::Scalar)
                        .unwrap_or(0);
                    let mut input = args.swap_remove(v);
                    if COUNTER.contains(&op) {
                        ops::classic_resets(i, &mut input, &mut self.labels, &mut self.q);
                    }
                    if AGG.contains(&op) {
                        aggregate(i, n, input, &params, t, &mut self.labels, &mut self.q)
                    } else if op.starts_with("histogram_") {
                        distribution(i, op, input, &params, t, &mut self.labels, &mut self.q)
                    } else if matches!(op, "absent" | "absent_over_time") {
                        if input.is_empty() && self.q.coverage == Coverage::Complete {
                            let mut labels = LabelSet::new();
                            let child = &self.c.plan.nodes[n.args[0]];
                            for m in &child.matchers {
                                if m.op == "=" && m.key != "__name__" {
                                    labels.insert(m.key.clone(), m.value.clone());
                                }
                            }
                            vec![Series::single(
                                self.labels.intern(labels),
                                Point::new(t, 1.),
                            )]
                        } else {
                            vec![]
                        }
                    } else if let Some(rollup) = Rollup::new(op) {
                        input
                            .into_iter()
                            .filter_map(|r| match r.samples.rollup(rollup, &params, t) {
                                Ok(p) => {
                                    Some(Series::single(self.labels.nameless(i, &r.labels), p))
                                }
                                Err(reason) => {
                                    self.q.note(Coverage::Partial, reason);
                                    None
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
        if !self.orders[i].apply(&mut rows) {
            return Err(error(
                "METRIC_DUPLICATE",
                n.span,
                "retain distinguishing output labels",
            ));
        }
        Ok(rows)
    }
    fn select(&mut self, i: usize, start: u64, end: u64, pre: bool) -> Rows<'a> {
        let bounds = self.c.bounds(i, start, end, pre);
        let Bounds { from, instant, .. } = bounds;
        let selected = Arc::clone(&self.selected);
        let selected = selected.get(&i).map_or(&[][..], Vec::as_slice);
        let mut rows = Vec::with_capacity(selected.len());
        let mut count = 0;
        let mut hints = std::mem::take(&mut self.hints[i]);
        hints.resize(selected.len(), [0; 2]);
        for (k, (labels, all)) in selected.iter().enumerate() {
            let Some(Window { lo, hi, lost }) = all.window(bounds, &mut hints[k]) else {
                continue;
            };
            for reason in lost.into_iter().flatten() {
                self.q.note(Coverage::Partial, reason);
            }
            count += (hi - lo) as u64;
            if !instant && count > self.c.plan.limits.max_window_samples
                || k % 64 == 0 && self.pace.expired()
            {
                self.stopped = true;
                break;
            }
            // The samples are counted with the input.
            if !self.count((labels.bytes() + 128) as u64) {
                break;
            }
            rows.push(Series {
                labels: labels.clone(),
                samples: Samples::Window(all, lo, hi),
            });
        }
        self.hints[i] = hints;
        self.q.population += rows.len();
        self.data.evidence(
            self.c,
            (i, self.origins[i]),
            from,
            end,
            rows.is_empty(),
            instant,
            &mut self.q,
        );
        rows
    }
    fn transform(&mut self, i: usize, mut rows: Rows<'a>, p: &[f64], t: u64) -> Rows<'a> {
        let n = &self.c.plan.nodes[i];
        let op = n.op.as_str();
        if op == "scalar" {
            return self.scalar(
                t,
                if rows.len() == 1 {
                    rows[0].value()
                } else {
                    f64::NAN
                },
            );
        }
        if op == "vector" {
            return self.scalar(t, p[0]);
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
                let mut labels = without(&r.labels, &s[0]);
                if !value.is_empty() {
                    labels.insert(s[0].clone(), value);
                }
                r.labels = self.labels.intern(labels);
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
                "clamp" | "clamp_min" | "clamp_max"
                    if x.is_nan() || p.iter().any(|p| p.is_nan()) =>
                {
                    f64::NAN
                }
                "clamp" => x.max(p[0]).min(p[1]),
                "clamp_min" => x.max(p[0]),
                "clamp_max" => x.min(p[0]),
                "timestamp" => r.point().at_ns as f64 / 1e9,
                _ => unreachable!(),
            };
            r.labels = self.labels.nameless(i, &r.labels);
            r.samples = Samples::One(Point::new(t, y));
        }
        rows
    }
}
