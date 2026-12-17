use super::{
    BTreeMap, BTreeSet, Coverage, Histogram, INVALID, LabelSet, Node, Point, Quality, Result, Row,
    Rows, error, remove_name,
};
type Estimate<T> = std::result::Result<T, &'static str>;
fn key(n: &Node, l: &LabelSet) -> LabelSet {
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
pub(super) fn binary(
    n: &Node,
    left: Rows,
    right: Rows,
    scalars: [bool; 2],
    t: u64,
) -> Result<Rows> {
    let op = n.op.as_str();
    let [ls, rs] = scalars;
    let mut rows = vec![];
    if matches!(op, "and" | "or" | "unless") {
        let (mut base, other) = if op == "or" {
            (left, right)
        } else {
            (right, left)
        };
        let keys: BTreeSet<_> = base.iter().map(|r| key(n, &r.labels)).collect();
        if op != "or" {
            base.clear();
        }
        base.extend(
            other
                .into_iter()
                .filter(|r| keys.contains(&key(n, &r.labels)) == (op == "and")),
        );
        return Ok(base);
    }
    let flip = ls || n.side.as_deref() == Some("group_right");
    let (many, one) = if flip { (right, left) } else { (left, right) };
    let mut index = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let ambiguous = || {
        error(
            "METRIC_MATCH",
            n.span,
            "aggregate to unique match keys or declare the many side",
        )
    };
    for r in one {
        if index
            .insert(
                if ls || rs {
                    LabelSet::new()
                } else {
                    key(n, &r.labels)
                },
                r,
            )
            .is_some()
        {
            return Err(ambiguous());
        }
    }
    for r in many {
        let k = if ls || rs {
            LabelSet::new()
        } else {
            key(n, &r.labels)
        };
        if !(ls || rs) && n.side.is_none() && !seen.insert(k.clone()) {
            return Err(ambiguous());
        }
        let Some(other) = index.get(&k) else { continue };
        let (a, b) = if flip {
            (other.value(), r.value())
        } else {
            (r.value(), other.value())
        };
        let mut labels = r.labels;
        if !(ls || rs) && n.side.is_none() && n.grouping.is_some() {
            labels = k;
        }
        for name in &n.include {
            if let Some(v) = other.labels.get(name) {
                labels.insert(name.clone(), v.clone());
            } else {
                labels.remove(name);
            }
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
            remove_name(&mut labels);
        }
        rows.push(Row::single(labels, Point::new(t, x)));
    }
    Ok(rows)
}
fn statistic(op: &str, mut xs: Vec<f64>, p: &[f64]) -> Estimate<f64> {
    let len = xs.len() as f64;
    let mean = || xs.iter().sum::<f64>() / len;
    Ok(match op {
        "count" => len,
        "group" | "present" => 1.,
        "sum" => xs.iter().sum(),
        "avg" => mean(),
        "min" => xs.into_iter().fold(f64::INFINITY, f64::min),
        "max" => xs.into_iter().fold(f64::NEG_INFINITY, f64::max),
        "stdvar" | "stddev" => {
            let m = mean();
            let var = xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / len;
            if op == "stddev" { var.sqrt() } else { var }
        }
        "quantile" => {
            if !(0.0..=1.).contains(&p[0]) {
                return Err("invalid_quantile");
            }
            xs.sort_by(f64::total_cmp);
            let i = p[0] * (len - 1.);
            xs[i as usize] + (xs[i.ceil() as usize] - xs[i as usize]) * i.fract()
        }
        _ => unreachable!(),
    })
}
pub(super) fn aggregate(n: &Node, input: Rows, p: &[f64], t: u64, q: &mut Quality) -> Rows {
    let mut groups = BTreeMap::<LabelSet, Rows>::new();
    let mut out = vec![];
    for r in input {
        groups
            .entry(if n.grouping.is_some() {
                key(n, &r.labels)
            } else {
                LabelSet::new()
            })
            .or_default()
            .push(r);
    }
    let op = n.op.as_str();
    for (l, mut group) in groups {
        if matches!(op, "topk" | "bottomk") {
            group.sort_by(|a, b| {
                let cmp = a.value().total_cmp(&b.value());
                if op == "topk" { cmp.reverse() } else { cmp }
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
            match statistic(op, group.iter().map(Row::value).collect(), p) {
                Ok(x) => point.value = x,
                Err(r) => {
                    q.note(Coverage::Partial, r);
                    continue;
                }
            }
        }
        out.push(Row::single(l, point));
    }
    out
}
pub(super) fn distribution(op: &str, input: Rows, p: &[f64], t: u64, q: &mut Quality) -> Rows {
    let mut classic = BTreeMap::<LabelSet, Vec<(f64, f64)>>::new();
    let mut native = vec![];
    for r in input {
        let x = r.value();
        let mut l = r.labels;
        remove_name(&mut l);
        if let Some(h) = r.samples.into_iter().next().unwrap().histogram {
            native.push((l, Ok(h)));
        } else {
            let le = l
                .remove("le")
                .and_then(|v| v.parse().ok())
                .unwrap_or(f64::NAN);
            classic.entry(l).or_default().push((le, x));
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
            Ok(x) => Some(Row::single(l, Point::new(t, x))),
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
#[allow(clippy::float_cmp)]
pub(super) fn rollup(op: &str, xs: &[Point], params: &[f64], t: u64) -> Estimate<Point> {
    let last = xs.last().unwrap();
    if op == "last_over_time" {
        let mut p = last.clone();
        p.at_ns = t;
        return Ok(p);
    }
    if let Some(stat) = op.strip_suffix("_over_time") {
        return statistic(stat, xs.iter().map(|p| p.value).collect(), params)
            .map(|x| Point::new(t, x));
    }
    if op == "changes" {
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
    let xs = if matches!(op, "irate" | "idelta") {
        &xs[xs.len() - 2..]
    } else {
        xs
    };
    let first = &xs[0];
    let seconds = elapsed(first.at_ns, last.at_ns);
    if seconds <= 0. {
        return Err("insufficient_observations");
    }
    if matches!(op, "delta" | "idelta") {
        return Ok(Point::new(
            t,
            match (first.integer, last.integer) {
                (Some(a), Some(b)) => (i128::from(b) - i128::from(a)) as f64,
                _ => last.value - first.value,
            },
        ));
    }
    if matches!(op, "deriv" | "predict_linear") {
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
            if op == "deriv" {
                slope
            } else {
                my + slope * (elapsed(first.at_ns, t) + params[0] - mt)
            },
        ));
    }
    let mut integer = 0i128;
    let mut double = 0.;
    let mut resets = 0;
    let mut hist: Option<Box<Histogram>> = None;
    for w in xs.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        let restart = b.distribution_reset
            || b.start_ns != 0 && b.start_ns != a.start_ns && b.start_ns >= a.at_ns;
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
    if op == "resets" {
        return Ok(Point::new(t, resets as f64));
    }
    let divisor = if op == "increase" { 1. } else { seconds };
    let mut p = Point::new(t, (integer as f64 + double) / divisor);
    if !p.value.is_finite() {
        return Err("arithmetic_overflow");
    }
    if let Some(mut h) = hist {
        h.divide(divisor);
        p.histogram = Some(h);
        p.value = f64::NAN;
    }
    Ok(p)
}

/// Classic buckets are separate counters. A drop anywhere restarts the
/// entire distribution, including buckets whose new count exceeds the old.
pub(super) fn classic_resets(rows: &mut Rows, q: &mut Quality) {
    let mut groups = BTreeMap::<LabelSet, Vec<usize>>::new();
    for (i, r) in rows.iter().enumerate() {
        if r.labels.contains_key("le") {
            let mut key = r.labels.clone();
            key.remove("le");
            groups.entry(key).or_default().push(i);
        }
    }
    let mut invalid = BTreeSet::new();
    for group in groups.values() {
        let reference = &rows[group[0]].samples;
        if group.iter().any(|i| {
            rows[*i]
                .samples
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
            for (j, w) in rows[*i].samples.windows(2).enumerate() {
                let (a, b) = (&w[0], &w[1]);
                if (b.start_ns != 0 && b.start_ns != a.start_ns && b.start_ns >= a.at_ns)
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
                rows[*i].samples[*j].distribution_reset = true;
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
