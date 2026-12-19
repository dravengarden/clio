use super::{
    BTreeMap, BTreeSet, Coverage, Derive, Histogram, INVALID, Interner, LabelSet, Labels, Node,
    Point, Positions, Quality, Result, Rows, Series, error, restarted, without,
};
pub(super) type Estimate<T> = std::result::Result<T, &'static str>;
pub(super) fn key(i: usize, n: &Node, l: &Labels, labels: &mut Interner) -> Labels {
    labels.derive(i, Derive::Key, l, |l| select(n, l))
}
fn select(n: &Node, l: &LabelSet) -> LabelSet {
    let keep = matches!(n.grouping.as_deref(), Some("on" | "by"));
    l.iter()
        .filter(|(k, _)| {
            if keep {
                n.labels.contains(k)
            } else {
                *k != "__name__" && !n.labels.contains(k)
            }
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}
#[allow(clippy::float_cmp)]
pub(super) fn binary<'a>(
    i: usize,
    n: &Node,
    left: Rows<'a>,
    right: Rows<'a>,
    scalars: [bool; 2],
    t: u64,
    names: &mut Interner,
) -> Result<Rows<'a>> {
    let op = n.op.as_str();
    let [ls, rs] = scalars;
    let mut rows = vec![];
    if matches!(op, "and" | "or" | "unless") {
        let (mut base, other) = if op == "or" {
            (left, right)
        } else {
            (right, left)
        };
        let mut keys = Positions::new(names);
        for r in &base {
            let _ = keys.get_or_set(&key(i, n, &r.labels, names), 0);
        }
        if op != "or" {
            base.clear();
        }
        base.extend(
            other
                .into_iter()
                .filter(|r| keys.get(&key(i, n, &r.labels, names)).is_some() == (op == "and")),
        );
        return Ok(base);
    }
    let flip = ls || n.side.as_deref() == Some("group_right");
    let (many, one) = if flip { (right, left) } else { (left, right) };
    let mut index = Positions::new(names);
    let mut seen = Positions::new(names);
    let ambiguous = || {
        error(
            "METRIC_MATCH",
            n.span,
            "aggregate to unique match keys or declare the many side",
        )
    };
    let match_key = |l: &Labels, names: &mut Interner| {
        if ls || rs {
            names.intern(LabelSet::new())
        } else {
            key(i, n, l, names)
        }
    };
    for (j, r) in one.iter().enumerate() {
        if index.get_or_set(&match_key(&r.labels, names), j).is_ok() {
            return Err(ambiguous());
        }
    }
    for r in many {
        let k = match_key(&r.labels, names);
        if !(ls || rs) && n.side.is_none() && seen.get_or_set(&k, 0).is_ok() {
            return Err(ambiguous());
        }
        let Some(other) = index.get(&k).map(|j| &one[j]) else {
            continue;
        };
        let (a, b) = if flip {
            (other.value(), r.value())
        } else {
            (r.value(), other.value())
        };
        let mut labels = r.labels;
        if !(ls || rs) && n.side.is_none() && n.grouping.is_some() {
            labels = k;
        }
        if !n.include.is_empty() {
            let mut set = LabelSet::clone(&labels);
            for name in &n.include {
                if let Some(v) = other.labels.get(name) {
                    set.insert(name.clone(), v.clone());
                } else {
                    set.remove(name);
                }
            }
            labels = names.intern(set);
        }
        let compare = match op {
            "==" => Some(a == b),
            "!=" => Some(a != b),
            ">" => Some(a > b),
            "<" => Some(a < b),
            ">=" => Some(a >= b),
            "<=" => Some(a <= b),
            _ => None,
        };
        let x = if let Some(ok) = compare {
            if n.boolean {
                f64::from(ok)
            } else if ok {
                if ls { b } else { a }
            } else {
                continue;
            }
        } else {
            match op {
                "+" => a + b,
                "-" => a - b,
                "*" => a * b,
                "/" => a / b,
                "%" => a % b,
                "^" => a.powf(b),
                _ => unreachable!(),
            }
        };
        if compare.is_none() || n.boolean || n.grouping.as_deref() == Some("on") && n.side.is_none()
        {
            labels = names.nameless(i, &labels);
        }
        rows.push(Series::single(labels, Point::new(t, x)));
    }
    Ok(rows)
}
/// The smaller one. A NaN is only the answer if there is nothing else.
pub(super) fn least(a: f64, b: f64) -> f64 {
    if b < a || a.is_nan() { b } else { a }
}
/// As [`least`], the larger one.
pub(super) fn greatest(a: f64, b: f64) -> f64 {
    if b > a || a.is_nan() { b } else { a }
}
/// As [`statistic`], for those that need no list of the values.
pub(super) fn folded(op: &str, xs: impl ExactSizeIterator<Item = f64>) -> Option<f64> {
    let len = xs.len() as f64;
    Some(match op {
        "count" => len,
        "sum" => xs.sum(),
        "avg" => xs.sum::<f64>() / len,
        "min" => xs.fold(f64::NAN, least),
        "max" => xs.fold(f64::NAN, greatest),
        _ => return None,
    })
}
pub(super) fn statistic(op: &str, mut xs: Vec<f64>, p: &[f64]) -> Estimate<f64> {
    let len = xs.len() as f64;
    let mean = || xs.iter().sum::<f64>() / len;
    Ok(match op {
        "count" => len,
        "group" | "present" => 1.,
        "sum" => xs.iter().sum(),
        "avg" => mean(),
        "min" => xs.into_iter().fold(f64::NAN, least),
        "max" => xs.into_iter().fold(f64::NAN, greatest),
        "stdvar" | "stddev" => {
            let m = mean();
            let var = xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / len;
            if op == "stddev" { var.sqrt() } else { var }
        }
        "quantile" => {
            if !(0.0..=1.).contains(&p[0]) {
                return Err("invalid_quantile");
            }
            // A NaN counts as the smallest, whatever its sign.
            xs.sort_by(|a, b| b.is_nan().cmp(&a.is_nan()).then(a.total_cmp(b)));
            let i = p[0] * (len - 1.);
            xs[i as usize] + (xs[i.ceil() as usize] - xs[i as usize]) * i.fract()
        }
        _ => unreachable!(),
    })
}
pub(super) fn aggregate<'a>(
    i: usize,
    n: &Node,
    input: Rows<'a>,
    p: &[f64],
    t: u64,
    names: &mut Interner,
    q: &mut Quality,
) -> Rows<'a> {
    let op = n.op.as_str();
    let mut found = Positions::new(names);
    let all = names.intern(LabelSet::new());
    let mut group = |l: &Labels, next: usize| {
        let k = if n.grouping.is_some() {
            key(i, n, l, names)
        } else {
            all.clone()
        };
        found.get_or_set(&k, next).map_err(|_| k)
    };
    let mut out = vec![];
    let whole_rows = matches!(op, "topk" | "bottomk")
        || matches!(op, "sum" | "avg") && input.iter().any(|r| r.samples.is_histogram());
    if !whole_rows {
        let mut groups: Vec<(Labels, Vec<f64>)> = vec![];
        for r in input {
            match group(&r.labels, groups.len()) {
                Ok(g) => groups[g].1.push(r.value()),
                Err(k) => groups.push((k, vec![r.value()])),
            }
        }
        for (l, values) in groups {
            match statistic(op, values, p) {
                Ok(x) => out.push(Series::single(l, Point::new(t, x))),
                Err(r) => q.note(Coverage::Partial, r),
            }
        }
        return out;
    }
    let mut groups: Vec<(Labels, Rows)> = vec![];
    for r in input {
        match group(&r.labels, groups.len()) {
            Ok(g) => groups[g].1.push(r),
            Err(k) => groups.push((k, vec![r])),
        }
    }
    for (l, mut group) in groups {
        if matches!(op, "topk" | "bottomk") {
            group.sort_by(|a, b| {
                let (a, b) = (a.value(), b.value());
                let cmp = a.total_cmp(&b);
                let cmp = if op == "topk" { cmp.reverse() } else { cmp };
                // A NaN is neither large nor small.
                match (a.is_nan(), b.is_nan()) {
                    (false, false) => cmp,
                    (a, b) => a.cmp(&b),
                }
            });
            out.extend(group.into_iter().take(p[0] as usize));
            continue;
        }
        let mut point = Point::new(t, f64::NAN);
        if matches!(op, "sum" | "avg")
            && let Some(mut h) = group[0].point().histogram.clone()
        {
            if group[1..].iter().any(|r| {
                r.point()
                    .histogram
                    .as_ref()
                    .is_none_or(|x| h.add(x, false).is_err())
            }) {
                q.note(Coverage::Partial, INVALID);
                continue;
            }
            if op == "avg" {
                h.divide(group.len() as f64);
            }
            point.histogram = Some(h);
        } else {
            match statistic(op, group.iter().map(Series::value).collect(), p) {
                Ok(x) => point.value = x,
                Err(r) => {
                    q.note(Coverage::Partial, r);
                    continue;
                }
            }
        }
        out.push(Series::single(l, point));
    }
    out
}
pub(super) fn distribution<'a>(
    i: usize,
    op: &str,
    input: Rows<'a>,
    p: &[f64],
    t: u64,
    names: &mut Interner,
    q: &mut Quality,
) -> Rows<'a> {
    let mut found = Positions::new(names);
    let mut classic: Vec<(Labels, Vec<(f64, f64)>)> = vec![];
    let mut native = vec![];
    for r in input {
        let x = r.value();
        let l = names.nameless(i, &r.labels);
        if let Some(h) = r.samples.into_points().swap_remove(0).histogram {
            native.push((l, Ok(h)));
        } else {
            let le = l.get("le").and_then(|v| v.parse().ok()).unwrap_or(f64::NAN);
            let l = names.derive(i, Derive::Bucketless, &l, |l| without(l, "le"));
            match found.get_or_set(&l, classic.len()) {
                Ok(g) => classic[g].1.push((le, x)),
                Err(_) => classic.push((l, vec![(le, x)])),
            }
        }
    }
    native.extend(
        classic
            .into_iter()
            .map(|(l, v)| (l, Histogram::classic(v).map(Box::new))),
    );
    native
        .into_iter()
        .filter_map(|(l, h)| match h.and_then(|v| v.estimate(op, p)) {
            Ok(x) => Some(Series::single(l, Point::new(t, x))),
            Err(r) => {
                q.note(Coverage::Partial, r);
                None
            }
        })
        .collect()
}
fn elapsed(a: u64, b: u64) -> f64 {
    (b - a) as f64 / 1e9
}
/// A rollup by its name, resolved once for all series.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Rollup<'a> {
    Last,
    Statistic(&'a str),
    Changes,
    Delta,
    Idelta,
    Deriv,
    Predict,
    Resets,
    Increase,
    Rate,
    Irate,
}
impl<'a> Rollup<'a> {
    pub(super) fn new(op: &'a str) -> Option<Self> {
        Some(match op {
            "last_over_time" => Self::Last,
            "changes" => Self::Changes,
            "delta" => Self::Delta,
            "idelta" => Self::Idelta,
            "deriv" => Self::Deriv,
            "predict_linear" => Self::Predict,
            "resets" => Self::Resets,
            "increase" => Self::Increase,
            "rate" => Self::Rate,
            "irate" => Self::Irate,
            _ => Self::Statistic(op.strip_suffix("_over_time")?),
        })
    }
    pub(super) fn of_increases(self) -> bool {
        matches!(
            self,
            Self::Resets | Self::Increase | Self::Rate | Self::Irate
        )
    }
    /// The answer of a counter function from the sums over its window.
    pub(super) fn finish(
        self,
        t: u64,
        integer: i128,
        double: f64,
        resets: u64,
        seconds: f64,
        histogram: Option<Box<Histogram>>,
    ) -> Estimate<Point> {
        if self == Self::Resets {
            return Ok(Point::new(t, resets as f64));
        }
        let divisor = if self == Self::Increase { 1. } else { seconds };
        let mut p = Point::new(t, (integer as f64 + double) / divisor);
        if !p.value.is_finite() {
            return Err("arithmetic_overflow");
        }
        if let Some(mut h) = histogram {
            h.divide(divisor);
            p.histogram = Some(h);
            p.value = f64::NAN;
        }
        Ok(p)
    }
}
pub(super) fn seconds(first: u64, last: u64) -> Estimate<f64> {
    let seconds = elapsed(first, last);
    if seconds <= 0. {
        return Err("insufficient_observations");
    }
    Ok(seconds)
}
#[allow(clippy::float_cmp)]
pub(super) fn rollup(op: Rollup, xs: &[Point], params: &[f64], t: u64) -> Estimate<Point> {
    let last = xs.last().unwrap();
    if op == Rollup::Last {
        let mut p = last.clone();
        p.at_ns = t;
        return Ok(p);
    }
    if let Rollup::Statistic(stat) = op {
        return statistic(stat, xs.iter().map(|p| p.value).collect(), params)
            .map(|x| Point::new(t, x));
    }
    if op == Rollup::Changes {
        return Ok(Point::new(
            t,
            xs.windows(2)
                .filter(|w| match (w[0].integer, w[1].integer) {
                    (Some(a), Some(b)) => a != b,
                    _ => w[0].value != w[1].value && !(w[0].value.is_nan() && w[1].value.is_nan()),
                })
                .count() as f64,
        ));
    }
    if xs.len() < 2 {
        return Err("insufficient_observations");
    }
    let xs = if matches!(op, Rollup::Irate | Rollup::Idelta) {
        &xs[xs.len() - 2..]
    } else {
        xs
    };
    let first = &xs[0];
    let seconds = seconds(first.at_ns, last.at_ns)?;
    if matches!(op, Rollup::Delta | Rollup::Idelta) {
        return Ok(Point::new(
            t,
            match (first.integer, last.integer) {
                (Some(a), Some(b)) => (i128::from(b) - i128::from(a)) as f64,
                _ => last.value - first.value,
            },
        ));
    }
    if matches!(op, Rollup::Deriv | Rollup::Predict) {
        let len = xs.len() as f64;
        let time = |p: &Point| elapsed(first.at_ns, p.at_ns);
        let mt = xs.iter().map(time).sum::<f64>() / len;
        let my = xs.iter().map(|p| p.value).sum::<f64>() / len;
        let slope = xs
            .iter()
            .map(|p| (time(p) - mt) * (p.value - my))
            .sum::<f64>()
            / xs.iter().map(|p| (time(p) - mt).powi(2)).sum::<f64>();
        return Ok(Point::new(
            t,
            if op == Rollup::Deriv {
                slope
            } else {
                my + slope * (elapsed(first.at_ns, t) + params[0] - mt)
            },
        ));
    }
    let mut integer = 0i128;
    let mut double = 0.;
    let mut resets = 0u64;
    let mut hist: Option<Box<Histogram>> = None;
    for w in xs.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        let restart = b.distribution_reset || restarted(a.seen_ns, a.start_ns, b.start_ns);
        let reset = if let (Some(old), Some(mut new)) = (&a.histogram, b.histogram.clone()) {
            let reset = new.difference(old, restart)?;
            if let Some(h) = &mut hist {
                h.add(&new, true)?;
            } else {
                hist = Some(new);
            }
            reset
        } else if let (Some(x), Some(y)) = (a.integer, b.integer) {
            let reset = restart || y < x;
            integer = integer
                .checked_add(i128::from(y) - if reset { 0 } else { i128::from(x) })
                .ok_or("arithmetic_overflow")?;
            reset
        } else {
            if !a.value.is_finite() || !b.value.is_finite() {
                return Err("non_finite_sample");
            }
            if a.integer
                .or(b.integer)
                .is_some_and(|v| v.unsigned_abs() > 1 << 53)
            {
                return Err("integer_precision_loss");
            }
            let reset = restart || b.value < a.value;
            double += if reset { b.value } else { b.value - a.value };
            reset
        };
        resets += u64::from(reset);
    }
    op.finish(t, integer, double, resets, seconds, hist)
}

/// Classic buckets are separate counters. A drop anywhere restarts the
/// entire distribution, including buckets whose new count exceeds the old.
pub(super) fn classic_resets(i: usize, rows: &mut Rows, names: &mut Interner, q: &mut Quality) {
    let mut groups = BTreeMap::<usize, Vec<usize>>::new();
    for (j, r) in rows.iter().enumerate() {
        if r.labels.is_bucket() {
            let key = names.derive(i, Derive::Bucketless, &r.labels, |l| without(l, "le"));
            groups.entry(key.id()).or_default().push(j);
        }
    }
    let mut invalid = BTreeSet::new();
    for group in groups.values() {
        let reference = rows[group[0]].samples.points();
        if group.iter().any(|i| {
            rows[*i]
                .samples
                .points()
                .iter()
                .map(|p| p.at_ns)
                .ne(reference.iter().map(|p| p.at_ns))
        }) {
            invalid.extend(group.iter().copied());
            q.note(Coverage::Partial, INVALID);
            continue;
        }
        let mut resets = BTreeSet::new();
        for i in group {
            for (j, w) in rows[*i].samples.points().windows(2).enumerate() {
                let (a, b) = (&w[0], &w[1]);
                if restarted(a.seen_ns, a.start_ns, b.start_ns)
                    || match (a.integer, b.integer) {
                        (Some(x), Some(y)) => x > y,
                        _ => a.value > b.value,
                    }
                {
                    resets.insert(j + 1);
                }
            }
        }
        for i in group {
            for j in &resets {
                rows[*i].samples.to_mut()[*j].distribution_reset = true;
            }
        }
    }
    if !invalid.is_empty() {
        let mut i = 0;
        rows.retain(|_| {
            i += 1;
            !invalid.contains(&(i - 1))
        });
    }
}
