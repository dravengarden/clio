//! An aggregation of a rollup of one selector, for many steps at a time.
//!
//! The general evaluation makes rows for each step. Here each series goes
//! through some steps before the next one, and adds to its group at each. The
//! order of series is that of the rows, so that sums of doubles are the same.
//! Whatever could reach a limit is left to the general evaluation, which knows
//! the step at which to stop.
use super::{
    BTreeSet, COUNTER, ControlFlow, Coverage, EXHAUSTED, Grid, Input, Interner, Labels, Observed,
    Output, Point, Quality, Range, Result, Rollup, Row, SPEED, Samples, Step, WINDOWS, Window, ops,
    sort_key, with_pool,
};

/// Steps that one thread takes at a time.
const BATCH: u64 = 32;

#[derive(Clone, Copy)]
enum Reduce {
    Sum,
    Count,
    Avg,
    Min,
    Max,
}
impl Reduce {
    fn new(op: &str) -> Option<Self> {
        Some(match op {
            "sum" => Self::Sum,
            "count" => Self::Count,
            "avg" => Self::Avg,
            "min" => Self::Min,
            "max" => Self::Max,
            _ => return None,
        })
    }
    fn start(self) -> f64 {
        match self {
            Self::Min => f64::INFINITY,
            Self::Max => f64::NEG_INFINITY,
            // What a sum of nothing is, which can be a negative zero.
            _ => std::iter::empty::<f64>().sum(),
        }
    }
    fn add(self, all: f64, x: f64) -> f64 {
        match self {
            Self::Sum | Self::Avg => all + x,
            Self::Min => all.min(x),
            Self::Max => all.max(x),
            Self::Count => all,
        }
    }
    fn finish(self, all: f64, count: u64) -> f64 {
        match self {
            Self::Count => count as f64,
            Self::Avg => all / count as f64,
            _ => all,
        }
    }
}

struct Member<'a> {
    data: &'a Observed<'a>,
    group: usize,
    /// What its row takes after the selection, and after the rollup.
    bytes: [u64; 2],
}
pub(super) struct Fused<'a> {
    select: usize,
    rollup: Rollup<'a>,
    /// Whether a window needs the sample before it.
    pre: bool,
    reduce: Reduce,
    /// Ordered by their labels without a name.
    members: Vec<Member<'a>>,
    /// Ordered by their labels.
    groups: Vec<Labels>,
    /// What the labels take that the input did not have.
    labels: u64,
}

/// One evaluated step, and what it used.
struct Part {
    step: Step,
    work: u64,
    /// While it was evaluated, and what its rows keep.
    bytes: u64,
    kept: u64,
    samples: u64,
}
#[derive(Clone, Copy)]
struct Cell {
    value: f64,
    count: u64,
}
#[derive(Default)]
struct Tally {
    rows: u64,
    values: u64,
    bytes: u64,
    samples: u64,
}

impl<'a> Input<'a> {
    fn fused(&self) -> Option<Fused<'a>> {
        let c = self.c;
        let [select, rollup, aggregate] = &c.plan.nodes[..] else {
            return None;
        };
        let reduce = Reduce::new(&aggregate.op)?;
        let op = &*rollup.op;
        if select.op != "select"
            || rollup.args != [0]
            || aggregate.args != [1]
            || self.data.exhausted
            || !matches!(op, "rate" | "increase") && !op.ends_with("_over_time")
            || op == "absent_over_time"
        {
            return None;
        }
        let pre = COUNTER.contains(&op);
        let selected = self.selected.get(&0).map_or(&[][..], Vec::as_slice);
        let mut labels: Interner = self.labels.copy();
        let mut rows = Vec::with_capacity(selected.len());
        for (from, data) in selected {
            // Buckets of one distribution restart together.
            if data.has_histograms() || pre && from.is_bucket() {
                return None;
            }
            let nameless = labels.nameless(1, from);
            rows.push((nameless, *data, from.bytes() as u64 + 128));
        }
        if !rows.is_sorted_by(|a, b| *a.0 <= *b.0) {
            rows.sort_by_cached_key(|row| sort_key(&row.0));
        }
        // Whether this is an error depends on the steps that have both.
        if rows.windows(2).any(|two| two[0].0.id() == two[1].0.id()) {
            return None;
        }
        let mut groups: Vec<Labels> = Vec::new();
        let mut known = super::Positions::new(&labels);
        let all = labels.intern(super::LabelSet::new());
        let mut members = Vec::with_capacity(rows.len());
        for (nameless, data, bytes) in rows {
            let key = if aggregate.grouping.is_some() {
                ops::key(2, aggregate, &nameless, &mut labels)
            } else {
                all.clone()
            };
            let group = known.get_or_set(&key, groups.len()).unwrap_or_else(|new| {
                groups.push(key);
                new
            });
            members.push(Member {
                data,
                group,
                bytes: [bytes, nameless.bytes() as u64 + 128 + 192],
            });
        }
        let mut order: Vec<usize> = (0..groups.len()).collect();
        order.sort_by_cached_key(|&group| sort_key(&groups[group]));
        let mut places = vec![0; groups.len()];
        for (place, &group) in order.iter().enumerate() {
            places[group] = place;
        }
        for member in &mut members {
            member.group = places[member.group];
        }
        Some(Fused {
            select: 0,
            rollup: Rollup::new(op)?,
            pre,
            reduce,
            members,
            groups: order.iter().map(|&group| groups[group].clone()).collect(),
            labels: labels.bytes - self.labels.bytes,
        })
    }

    /// Evaluates a plan of this form. None leaves it to the general evaluation.
    pub(super) fn fuse(&self, grid: Grid, steps: u64, threads: usize) -> Option<Result<Output>> {
        let fused = self.fused()?;
        let select = &self.c.plan.nodes[fused.select];
        if grid.from_ms < select.offset_ms {
            return None;
        }
        let cells = (fused.groups.len() as u64).checked_mul(steps.min(BATCH))?;
        let cells = cells.checked_mul(size_of::<Cell>() as u64 * threads as u64)?;
        let mut kept = self.start().bytes.saturating_add(fused.labels);
        if kept.saturating_add(cells) > self.max_bytes() {
            return None;
        }
        let limits = &self.c.plan.limits;
        let (mut work, mut output) = (0_u64, 0_u64);
        let mut out = self.output();
        // Whether a limit could be reached.
        let mut limited = false;
        let mut accept = |parts: Option<Vec<Part>>| {
            let Some(parts) = parts else {
                out.truncated = true;
                out.coverage = out.coverage.max(Coverage::Partial);
                out.reasons.insert(EXHAUSTED.into());
                return ControlFlow::Break(());
            };
            for part in parts {
                work = work.saturating_add(part.work);
                output += part.step.rows.len() as u64;
                let most = kept.saturating_add(part.bytes);
                kept = kept.saturating_add(part.kept);
                limited |= work > limits.max_evaluation_steps
                    || output > limits.max_output_samples
                    || part.samples > limits.max_window_samples
                    || most.max(kept).saturating_add(cells) > self.max_bytes();
                if limited {
                    return ControlFlow::Break(());
                }
                out.coverage = out.coverage.max(part.step.quality.coverage);
                let reasons = part.step.quality.reasons.iter();
                for reason in reasons {
                    if !out.reasons.contains(reason) {
                        out.reasons.insert(reason.clone());
                    }
                }
                out.steps.push(part.step);
            }
            ControlFlow::Continue(())
        };
        let width = fused.members.len() as u64;
        let threads = if width * steps > 2 * WINDOWS {
            threads
        } else {
            1
        };
        // As few batches as let all threads work until the end.
        let size = steps.div_ceil(2 * threads as u64).clamp(1, BATCH);
        let size = size.max(WINDOWS.div_ceil(width.max(1)).min(BATCH));
        let batches = (0..steps.div_ceil(size)).map(|n| n * size..steps.min((n + 1) * size));
        if threads == 1 {
            for batch in batches {
                if accept(self.batch(&fused, grid, batch)).is_break() {
                    break;
                }
            }
        } else {
            let _ = with_pool(
                threads,
                usize::MAX,
                &SPEED,
                || (),
                |(), batch| self.batch(&fused, grid, batch),
                |pool| {
                    for batch in batches {
                        pool.push((batch.end - batch.start) * width, batch, &mut accept)?;
                    }
                    pool.finish(&mut accept)
                },
            );
        }
        #[cfg(test)]
        tests::FUSED.set(tests::FUSED.get() + u64::from(!limited));
        (!limited).then_some(Ok(out))
    }

    /// None if the time is over.
    fn batch(&self, fused: &Fused<'a>, grid: Grid, steps: Range<u64>) -> Option<Vec<Part>> {
        let node = &self.c.plan.nodes[fused.select];
        let count = (steps.end - steps.start) as usize;
        let times: Vec<u64> = steps
            .map(|k| (grid.from_ms + k * grid.step_ms) * 1_000_000)
            .collect();
        let bounds: Vec<_> = times
            .iter()
            .map(|t| {
                let end = t - node.offset_ms * 1_000_000;
                let start = end.saturating_sub(node.window_ms * 1_000_000);
                self.c.bounds(fused.select, start, end, fused.pre)
            })
            .collect();
        let empty = Cell {
            value: fused.reduce.start(),
            count: 0,
        };
        let mut cells = vec![empty; fused.groups.len() * count];
        let mut tallies: Vec<Tally> = times.iter().map(|_| Tally::default()).collect();
        let mut notes: Vec<BTreeSet<&'static str>> = vec![BTreeSet::new(); count];
        for (at, member) in fused.members.iter().enumerate() {
            if at % 64 == 0 && !self.pace.batch(0) {
                return None;
            }
            let cells = &mut cells[member.group * count..][..count];
            let mut hint = [0; 2];
            for (k, cell) in cells.iter_mut().enumerate() {
                let Some(Window { lo, hi, lost }) = member.data.window(bounds[k], &mut hint) else {
                    continue;
                };
                notes[k].extend(lost.into_iter().flatten());
                let tally = &mut tallies[k];
                tally.rows += 1;
                tally.samples += (hi - lo) as u64;
                tally.bytes += member.bytes[0];
                match Samples::Window(member.data, lo, hi).rollup(fused.rollup, &[], times[k]) {
                    Ok(point) => {
                        tally.values += 1;
                        tally.bytes += member.bytes[1];
                        cell.value = fused.reduce.add(cell.value, point.value);
                        cell.count += 1;
                    }
                    Err(reason) => {
                        notes[k].insert(reason);
                    }
                }
            }
        }
        if !self.pace.batch(0) {
            return None;
        }
        let mut parts = Vec::with_capacity(count);
        for (k, (tally, notes)) in tallies.into_iter().zip(notes).enumerate() {
            let mut quality = Quality::new(self.data);
            for reason in notes {
                quality.note(Coverage::Partial, reason);
            }
            quality.population = tally.rows as usize;
            self.data.evidence(
                self.c,
                (fused.select, self.origins[fused.select]),
                bounds[k].from,
                bounds[k].end,
                tally.rows == 0,
                bounds[k].instant,
                &mut quality,
            );
            let mut kept = 0;
            let mut rows = Vec::new();
            for (group, labels) in fused.groups.iter().enumerate() {
                let cell = cells[group * count + k];
                if cell.count > 0 {
                    kept += labels.bytes() as u64 + 128 + 192;
                    rows.push(Row {
                        labels: labels.clone(),
                        samples: vec![Point::new(
                            times[k],
                            fused.reduce.finish(cell.value, cell.count),
                        )],
                    });
                }
            }
            parts.push(Part {
                work: tally.rows.max(1) + tally.values.max(1) + (rows.len() as u64).max(1),
                bytes: tally.bytes + kept,
                kept: kept + 256,
                samples: tally.samples,
                step: Step {
                    at_ms: times[k] / 1_000_000,
                    quality,
                    rows,
                },
            });
        }
        Some(parts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Limits, Pacer,
        metric::{Checked, Dataset, Gap, MetricPlanV1, Node, Numbers, Reading, SeriesData},
    };
    use serde_json::json;
    use std::sync::Arc;
    use vela_core::raw::{Kind, Labels as Set, Sample, SampleValue as V, Series, Temporality};

    const STEP: u64 = 1_000_000_000;
    thread_local! {
        /// Plans that this thread evaluated here.
        pub(super) static FUSED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    /// Deterministic numbers below `n`.
    fn random(state: &mut u64, n: u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (*state >> 33) % n
    }
    fn pace(threads: usize) -> Pacer {
        let limits = Limits {
            max_threads: Some(threads),
            max_cpu_ratio: Some(1.),
            ..Limits::default()
        };
        Pacer::new(limits.resolve().unwrap(), false)
    }
    fn labels(pairs: &[(&str, String)]) -> Set {
        serde_json::from_value(json!(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), json!(v)))
                .collect::<serde_json::Map<_, _>>()
        ))
        .unwrap()
    }
    /// Many ways in which a counter or gauge can be odd.
    fn samples(series: u64, seed: u64, names: u64) -> Vec<Vec<Sample>> {
        let mut state = seed;
        (0..series)
            .map(|n| {
                let identity = Arc::new(Series {
                    service: "s".into(),
                    resource: Arc::default(),
                    resource_schema: "".into(),
                    scope: String::new(),
                    scope_version: String::new(),
                    scope_schema: String::new(),
                    scope_labels: Set::default(),
                    name: format!("m{}", n % names).into(),
                    unit: "".into(),
                    labels: labels(&[
                        ("mode", format!("mode{}", n % 5)),
                        ("cpu", format!("{}", n / names)),
                    ]),
                    kind: Kind::Sum {
                        temporality: Temporality::Cumulative,
                        monotonic: true,
                    },
                });
                let kind = random(&mut state, 8);
                let mut start_ns = 1;
                let (mut total, mut whole) = (0.1_f64, 5_i64);
                let mut out = vec![];
                for i in 1..=120 {
                    // Scrapes are missed, sometimes for long.
                    if random(&mut state, 15) == 0 || kind == 7 && (30..70).contains(&i) {
                        continue;
                    }
                    let event_ns = i * STEP + random(&mut state, STEP / 2);
                    match random(&mut state, 30) {
                        0 => start_ns = event_ns - 1,
                        1 => (total, whole) = (0.3, 1),
                        _ => {}
                    }
                    total += random(&mut state, 1000) as f64 / 7.;
                    whole += random(&mut state, 1000).cast_signed();
                    let value = match (kind, random(&mut state, 40)) {
                        (3, 0) => V::Double(f64::NAN.to_bits()),
                        (3, 1) => V::Double(f64::INFINITY.to_bits()),
                        (4 | 2, 0) => V::Int((1 << 60) + whole),
                        (_, 2) => V::Stale,
                        (2 | 5, _) => V::Int(whole),
                        (4, x) if x % 2 == 0 => V::Int(whole),
                        _ => V::Double(total.to_bits()),
                    };
                    out.push(Sample {
                        series: identity.clone(),
                        start_ns,
                        event_ns,
                        received_ns: 0,
                        explicit_time: true,
                        flags: u32::from(matches!(value, V::Stale)),
                        value,
                    });
                }
                out
            })
            .collect()
    }
    fn plan(rollup: &str, aggregate: &str, group: usize, window_ms: u64, names: &str) -> Checked {
        let aggregate = match group {
            0 => json!({"op":aggregate,"args":[1]}),
            1 => json!({"op":aggregate,"args":[1],"grouping":"by","labels":["mode"]}),
            2 => json!({"op":aggregate,"args":[1],"grouping":"without","labels":["cpu"]}),
            _ => json!({"op":aggregate,"args":[1],"grouping":"by","labels":["absent"]}),
        };
        let nodes: Vec<Node> = serde_json::from_value(json!([
            {"op":"select","window_ms":window_ms,"offset_ms":group as u64 * 700,
             "matchers":[{"key":"__name__","op":"=~","value":names}]},
            {"op":rollup,"args":[0]},
            aggregate
        ]))
        .unwrap();
        MetricPlanV1::new(nodes).check().unwrap()
    }
    fn dataset(c: &Checked, all: &[Vec<Sample>]) -> Dataset {
        let mut data = Dataset::default();
        let series = all.iter().enumerate().map(|(n, samples)| {
            // Both ways in which a series can be read.
            if n % 4 == 3 {
                return SeriesData::Samples(samples.clone());
            }
            let mut numbers = Numbers::new(samples[0].series.clone(), samples.len());
            for s in samples {
                numbers.push(s.event_ns, s.start_ns, Reading::of(&s.value).unwrap());
            }
            SeriesData::Numbers(numbers)
        });
        data.load_series(c, series.collect(), &pace(1)).unwrap();
        data.gaps.push(Gap {
            source: "x".into(),
            cause: "writer_gap".into(),
            from_ns: 50 * STEP,
            through_ns: 52 * STEP,
            count: 1,
        });
        data
    }
    fn answer(out: Result<Output>) -> Vec<String> {
        let out = match out {
            Ok(out) => out,
            Err(error) => return vec![error.code.into()],
        };
        let mut text = vec![format!(
            "{:?} {:?} {}",
            out.coverage, out.reasons, out.truncated
        )];
        for step in &out.steps {
            // Text has all digits, but no sign of a NaN and the like.
            let bits = step.rows.iter().flat_map(|row| &row.samples);
            let bits: Vec<_> = bits.map(|p| (p.at_ns, p.value.to_bits())).collect();
            text.push(format!(
                "{} {bits:x?}",
                serde_json::to_string(step).unwrap()
            ));
        }
        text
    }
    const GRID: Grid = Grid {
        from_ms: 2_500,
        to_ms: 130_000,
        step_ms: 1_700,
    };

    #[test]
    fn the_answer_is_that_of_the_general_evaluation() {
        for seed in 0..3 {
            let all = samples(90, seed, 1);
            for rollup in [
                "rate",
                "increase",
                "sum_over_time",
                "avg_over_time",
                "min_over_time",
                "max_over_time",
                "count_over_time",
                "last_over_time",
                "stddev_over_time",
            ] {
                for (n, aggregate) in ["sum", "count", "avg", "min", "max"].iter().enumerate() {
                    let group = (n + seed as usize) % 4;
                    let window = [10_000, 1_500, 40_000][(n + rollup.len()) % 3];
                    let c = plan(rollup, aggregate, group, window, "m0");
                    let data = dataset(&c, &all);
                    let general = answer(c.run_with(GRID, &data, &pace(1), false));
                    assert!(general.len() > 70 && general.iter().any(|s| s.contains("samples")));
                    for threads in [1, 4] {
                        let out = answer(c.run_with(GRID, &data, &pace(threads), true));
                        assert_eq!(out, general, "{rollup} {aggregate} {group} {seed}");
                    }
                }
            }
        }
        assert_eq!(FUSED.get(), 270);
    }

    #[test]
    fn limits_end_the_answer_at_the_same_step() {
        let all = samples(60, 9, 1);
        let mut cut = BTreeSet::new();
        for share in 0..40 {
            for which in 0..4 {
                let mut c = plan("rate", "sum", 1, 10_000, "m0");
                let data = dataset(&c, &all);
                let share = share * share;
                let limits = &mut c.plan.limits;
                match which {
                    0 => limits.max_evaluation_steps = 5_000 + share * 10,
                    1 => limits.max_output_samples = 76 + share,
                    2 => limits.max_window_samples = 300 + share,
                    _ => limits.max_intermediate_bytes = data.retained_bytes + share * 500,
                }
                let general = answer(c.run_with(GRID, &data, &pace(1), false));
                for threads in [1, 4] {
                    let out = answer(c.run_with(GRID, &data, &pace(threads), true));
                    assert_eq!(out, general, "{which} {share}");
                }
                if general[0].contains(EXHAUSTED) && general.len() > 2 {
                    cut.insert(which);
                }
            }
        }
        assert!(cut.len() >= 2, "{cut:?}");
    }

    #[test]
    fn labels_that_meet_without_a_name_are_an_error() {
        // Two names for each other label set.
        let all = samples(40, 3, 2);
        let c = plan("rate", "sum", 1, 10_000, "m.*");
        let mut meeting = all.clone();
        for (n, series) in meeting.iter_mut().enumerate() {
            for sample in series {
                let mut identity = Series::clone(&sample.series);
                identity.labels = labels(&[("cpu", format!("{}", n / 2))]);
                sample.series = Arc::new(identity);
            }
        }
        let meeting: Vec<Vec<Sample>> = meeting
            .into_iter()
            .map(|series| {
                let first = series[0].series.clone();
                let same = |mut sample: Sample| {
                    sample.series = first.clone();
                    sample
                };
                series.into_iter().map(same).collect()
            })
            .collect();
        for (data, code) in [(&all, None), (&meeting, Some("METRIC_DUPLICATE"))] {
            let data = dataset(&c, data);
            let general = answer(c.run_with(GRID, &data, &pace(1), false));
            assert_eq!(answer(c.run_with(GRID, &data, &pace(4), true)), general);
            assert_eq!(code.is_some(), general.len() == 1);
            if let Some(code) = code {
                assert_eq!(general[0], code);
            }
        }
    }

    #[test]
    fn a_wall_limit_leaves_whole_steps() {
        let all = samples(20, 5, 1);
        let c = plan("rate", "sum", 1, 10_000, "m0");
        let data = dataset(&c, &all);
        let limits = Limits {
            max_wall_ms: Some(0),
            ..Limits::default()
        };
        let pace = Pacer::new(limits.resolve().unwrap(), false);
        let out = c.run(GRID, &data, &pace).unwrap();
        assert!(out.truncated && out.reasons.contains(EXHAUSTED));
        assert!(out.steps.is_empty());
    }
}
