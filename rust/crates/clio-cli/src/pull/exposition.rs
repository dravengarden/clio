//! Bounded text exposition. Validate the entire scrape before sending any data.
use super::prometheus::Target;
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Labels = BTreeMap<String, String>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) enum Kind {
    Gauge,
    Counter,
    Histogram,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) struct Series {
    name: String,
    labels: Labels,
    kind: Kind,
}

impl Series {
    pub fn synthetic(name: &str) -> Self {
        Self {
            name: name.into(),
            labels: Labels::new(),
            kind: Kind::Gauge,
        }
    }

    pub fn metric(&self, id: &str, ns: u64, mut point: Value) -> Value {
        let mut attrs = vec![json!({"key":"target_id","value":{"stringValue":id}})];
        attrs.extend(
            self.labels
                .iter()
                .map(|(k, v)| json!({"key":k,"value":{"stringValue":v}})),
        );
        point["attributes"] = Value::Array(attrs);
        point["timeUnixNano"] = json!(ns.to_string());
        match self.kind {
            Kind::Gauge => json!({"name":self.name,"gauge":{"dataPoints":[point]}}),
            Kind::Counter => {
                json!({"name":self.name,"sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[point]}})
            }
            Kind::Histogram => {
                json!({"name":self.name,"histogram":{"aggregationTemporality":2,"dataPoints":[point]}})
            }
        }
    }
}

pub(super) type Points = BTreeMap<Series, Vec<Value>>;

fn identifier(s: &str, metric: bool) -> bool {
    !s.is_empty()
        && s.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_alphabetic()
                || b == b'_'
                || metric && b == b':'
                || i > 0 && b.is_ascii_digit()
        })
}

fn allowed(name: &str) -> Result<()> {
    ensure!(
        identifier(name, true) && name.len() <= 255 && name != "up" && !name.starts_with("scrape_"),
        "invalid or reserved metric"
    );
    Ok(())
}

fn labels<'a>(mut s: &'a str, target: &Target) -> Result<(Labels, &'a str)> {
    let mut out = Labels::new();
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix('}') {
            return Ok((out, rest));
        }
        ensure!(out.len() < target.max_labels, "label cap");
        let (key, rest) = s.split_once('=').context("missing label assignment")?;
        let key = key.trim_end();
        ensure!(
            identifier(key, false)
                && key.len() <= target.max_label_bytes
                && key != "target_id"
                && !key.starts_with("__"),
            "invalid label"
        );
        let mut chars = rest
            .trim_start()
            .strip_prefix('"')
            .context("unquoted label")?
            .chars();
        let mut value = String::new();
        loop {
            match chars.next().context("unterminated label")? {
                '"' => break,
                '\\' => value.push(match chars.next() {
                    Some('n') => '\n',
                    Some(c @ ('"' | '\\')) => c,
                    _ => bail!("bad label escape"),
                }),
                c => value.push(c),
            }
            ensure!(value.len() <= target.max_label_bytes, "label length cap");
        }
        ensure!(out.insert(key.into(), value).is_none(), "duplicate label");
        s = chars.as_str().trim_start();
        if !s.starts_with('}') {
            s = s.strip_prefix(',').context("missing comma")?;
        }
    }
}

fn scalar(s: &str) -> Result<Value> {
    if let Ok(i) = s.parse::<i64>()
        && !(i == 0 && s.starts_with('-'))
    {
        return Ok(json!({"asInt":i.to_string()}));
    }
    let value = match s {
        "+Inf" | "Inf" => json!("Infinity"),
        "-Inf" => json!("-Infinity"),
        "NaN" => json!("NaN"),
        _ => {
            let d = s.parse::<f64>()?;
            ensure!(d.is_finite(), "nonfinite number");
            json!(d)
        }
    };
    Ok(json!({"asDouble":value}))
}

#[derive(Default)]
struct Histogram {
    bounds: Vec<f64>,
    counts: Vec<String>,
    previous: u64,
    count: Option<u64>,
    sum: Option<f64>,
    terminal: bool,
}
impl Histogram {
    fn add(&mut self, part: &str, bound: Option<String>, value: &str) -> Result<()> {
        match part {
            "count" => ensure!(
                self.count.replace(count(value)?).is_none(),
                "duplicate count"
            ),
            "sum" => {
                let sum = value.parse::<f64>()?;
                ensure!(
                    sum.is_finite() && self.sum.replace(sum).is_none(),
                    "invalid sum"
                );
            }
            _ => {
                ensure!(!self.terminal, "bucket after infinity");
                let bound = bound.context("missing le")?;
                if bound == "+Inf" {
                    self.terminal = true;
                } else {
                    let b = bound.parse::<f64>()?;
                    ensure!(
                        b.is_finite()
                            && self.bounds.last().is_none_or(|last| *last < b)
                            && self.bounds.len() < clio_core::MAX_EXPLICIT_HISTOGRAM_BOUNDS,
                        "invalid bucket bound"
                    );
                    self.bounds.push(b);
                }
                let current = count(value)?;
                self.counts.push(
                    current
                        .checked_sub(self.previous)
                        .context("decreasing bucket")?
                        .to_string(),
                );
                self.previous = current;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<Value> {
        ensure!(
            self.terminal && self.count == Some(self.previous),
            "missing or mismatched terminal bucket"
        );
        let mut point = json!({"count":self.previous.to_string(),"explicitBounds":self.bounds,"bucketCounts":self.counts});
        if let Some(sum) = self.sum {
            point["sum"] = json!(sum);
        }
        Ok(point)
    }
}

fn count(s: &str) -> Result<u64> {
    let integer = s
        .split_once('.')
        .filter(|(_, frac)| frac.bytes().all(|b| b == b'0'))
        .map_or(s, |(i, _)| i);
    Ok(integer.parse()?)
}

// The scrape clock identifies the observation. Explicit source timestamps must
// agree across histogram components but never become labels.
pub(super) fn parse(
    target: &Target,
    body: &str,
    open: bool,
    samples: &mut usize,
) -> Result<Points> {
    let mut types = BTreeMap::new();
    let mut families = BTreeSet::new();
    let mut rows = Vec::new();
    let mut eof = false;
    for line in body.lines().map(str::trim).filter(|l| !l.is_empty()) {
        ensure!(!eof, "content after EOF");
        if let Some(comment) = line.strip_prefix('#') {
            let mut words = comment.split_ascii_whitespace();
            match words.next() {
                Some("EOF") => {
                    ensure!(words.next().is_none(), "invalid EOF");
                    eof = true;
                }
                Some("TYPE") => {
                    let name = words.next().context("missing name")?;
                    allowed(name)?;
                    let kind = words.next().context("missing type")?;
                    ensure!(
                        matches!(
                            kind,
                            "counter"
                                | "gauge"
                                | "untyped"
                                | "unknown"
                                | "info"
                                | "histogram"
                                | "summary"
                                | "stateset"
                        ) && words.next().is_none()
                            && types.len() < target.max_samples
                            && types.insert(name, kind).is_none(),
                        "invalid TYPE"
                    );
                    if kind == "histogram" {
                        families.insert(name);
                    }
                }
                _ => {}
            }
            continue;
        }
        *samples += 1;
        ensure!(*samples <= target.max_samples, "sample cap");
        let end = line.find(['{', ' ', '\t']).context("missing value")?;
        let name = &line[..end];
        allowed(name)?;
        if let Some(base) = name.strip_suffix("_bucket") {
            families.insert(base);
        }
        rows.push((name, &line[end..]));
    }
    ensure!(!open || eof, "missing OpenMetrics EOF");
    let mut points = Points::new();
    let mut groups = BTreeMap::<Series, BTreeMap<&str, Histogram>>::new();
    for (name, rest) in rows {
        let (mut labels, tail) = if let Some(s) = rest.trim_start().strip_prefix('{') {
            labels(s, target)?
        } else {
            (Labels::new(), rest)
        };
        ensure!(tail.starts_with([' ', '\t']), "missing value separator");
        let (fields, exemplar) = tail
            .split_once('#')
            .map_or((tail, None), |(s, e)| (s, Some(e)));
        if let Some(e) = exemplar {
            let (_, values) = labels_for_exemplar(e, target)?;
            let mut tokens = values.split_ascii_whitespace();
            scalar(tokens.next().context("missing exemplar")?)?;
            timestamp(tokens.next())?;
            ensure!(tokens.next().is_none(), "invalid exemplar");
        }
        let mut tokens = fields.split_ascii_whitespace();
        let value = tokens.next().context("missing value")?;
        let stamp = timestamp(tokens.next())?;
        ensure!(tokens.next().is_none(), "extra fields");
        if let Some((base, part @ ("bucket" | "count" | "sum"))) = name.rsplit_once('_')
            && families.contains(base)
        {
            allowed(base)?;
            ensure!(
                types.get(base).is_none_or(|k| *k == "histogram"),
                "conflicting family type"
            );
            let bound = if part == "bucket" {
                labels.remove("le")
            } else {
                None
            };
            let series = Series {
                name: base.into(),
                labels,
                kind: Kind::Histogram,
            };
            groups
                .entry(series)
                .or_default()
                .entry(stamp)
                .or_default()
                .add(part, bound, value)?;
        } else {
            ensure!(!families.contains(name), "invalid histogram component");
            let counter = types.get(name) == Some(&"counter")
                || name
                    .strip_suffix("_total")
                    .is_some_and(|n| types.get(n) == Some(&"counter"));
            let series = Series {
                name: name.into(),
                labels,
                kind: if counter { Kind::Counter } else { Kind::Gauge },
            };
            ensure!(
                points.insert(series, vec![scalar(value)?]).is_none(),
                "duplicate series"
            );
        }
        ensure!(
            points.len() + groups.len() <= target.max_series,
            "series cap"
        );
    }
    for (key, h) in groups {
        points.insert(
            key,
            h.into_values()
                .map(Histogram::finish)
                .collect::<Result<_>>()?,
        );
    }
    Ok(points)
}

fn timestamp(token: Option<&str>) -> Result<&str> {
    if let Some(s) = token {
        ensure!(s.parse::<f64>()?.is_finite(), "invalid timestamp");
    }
    Ok(token.unwrap_or_default())
}

fn labels_for_exemplar<'a>(e: &'a str, target: &Target) -> Result<(Labels, &'a str)> {
    labels(
        e.trim_start()
            .strip_prefix('{')
            .context("invalid exemplar")?,
        target,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_text(body: &str, open: bool) -> Result<Points> {
        let target:Target=toml::from_str("id='example'\nurl='http://127.0.0.1:9100/metrics'\ninterval_ms=1000\ntimeout_ms=500\nmax_labels=2\nmax_label_bytes=10\nmax_series=3").unwrap();
        parse(&target, body, open, &mut 0)
    }

    #[test]
    fn malformed_or_incomplete_families_fail_the_scrape() {
        let start = "other 1\n# TYPE h histogram\nh_bucket{le=\"1\"} 2\n";
        for end in [
            "h_count 2",
            "h_bucket{le=\"+Inf\"} 1\nh_count 1",
            "h_bucket{le=\"+Inf\"} 2\nh_count 3",
            "h_bucket{le=\"+Inf\"} 2",
            "h_bucket{le=\"+Inf\"} 2.5\nh_count 2",
            "h_bucket{le=\"+Inf\"} 2\nh_count 2 12",
            "h_bucket{le=\"+Inf\"} 2\nh_count 2\nh_sum 2\nh_sum 3",
            "h_bucket{le=\"1\"} 2\nh_bucket{le=\"+Inf\"} 2\nh_count 2",
            "h_bucket{le=\"+Inf\"} 2\nh_count 2\nh_bucket{le=\"3\"} 2",
        ] {
            assert!(
                parse_text(&format!("{start}{end}"), false).is_err(),
                "{end}"
            );
        }
    }

    #[test]
    fn escaping_openmetrics_exemplars_and_untyped() {
        let points = parse_text(
            r#"# TYPE build info
build_info{v="a\n\"b\\c"} 1
# TYPE x unknown
x -3
# TYPE jobs counter
jobs_total 5 # {id="ab"} 1 123.4
# EOF"#,
            true,
        )
        .unwrap();
        assert_eq!(points.len(), 3);
        assert!(points.iter().any(|(s, v)| s.kind == Kind::Gauge
            && s.name == "build_info"
            && s.labels["v"] == "a\n\"b\\c"
            && v[0]["asInt"] == "1"));
        assert!(
            points
                .iter()
                .any(|(s, v)| s.kind == Kind::Counter && v[0]["asInt"] == "5")
        );
        assert!(parse_text("x 1", true).is_err());
        assert!(parse_text("# EOF\nx 1", true).is_err());
        assert!(parse_text("# TYPE x untyped\nx NaN", false).is_ok());
    }

    #[test]
    fn interleaved_histograms_group_by_timestamp_and_labels() {
        let points = parse_text(
            r#"h_bucket{le="+Inf"} 4 100
h_bucket{le="+Inf",k="a"} 9 100
h_bucket{le="+Inf"} 8 200
h_count 8 200
h_count{k="a"} 9 100
h_count 4 100"#,
            false,
        )
        .unwrap();
        assert_eq!(points.len(), 2);
        let plain = points.iter().find(|(k, _)| k.labels.is_empty()).unwrap().1;
        assert_eq!(plain.len(), 2);
        assert_eq!(plain[0]["count"], "4");
        assert_eq!(plain[1]["count"], "8");
    }

    #[test]
    fn reserved_collisions_and_limits() {
        for bad in [
            "up 2",
            "scrape_duration_seconds 3",
            "x{target_id=\"a\"} 2",
            "x{y=\"1\",y=\"2\"} 3",
            "x{y=\"12345678901\"} 2",
            "x{a=\"a\",b=\"b\",c=\"c\"} 2",
            "x 1\ny 2\nz 3\nw 4",
            "x 1\nx 2",
        ] {
            assert!(parse_text(bad, false).is_err(), "{bad}");
        }
    }
}
