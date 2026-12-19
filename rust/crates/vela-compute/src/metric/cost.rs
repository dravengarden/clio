use super::{AGG, BINARY, COUNTER, Checked, Error, MAX_MS, Result, Shape, error};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricLimits {
    pub max_selected_series: u64,
    pub max_scanned_samples: u64,
    pub max_decoded_bytes: u64,
    pub max_output_samples: u64,
    pub max_evaluation_steps: u64,
    pub max_window_samples: u64,
    pub max_join_entries: u64,
    pub max_histogram_buckets: u64,
    pub max_regex_work: u64,
    pub max_intermediate_bytes: u64,
}
impl Default for MetricLimits {
    fn default() -> Self {
        Self {
            max_selected_series: 100_000,
            max_scanned_samples: 10_000_000,
            max_decoded_bytes: 256 << 20,
            max_output_samples: 1_000_000,
            max_evaluation_steps: 10_000_000,
            max_window_samples: 2_000_000,
            max_join_entries: 200_000,
            max_histogram_buckets: 1_000_000,
            max_regex_work: 64 << 20,
            max_intermediate_bytes: 256 << 20,
        }
    }
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Grid {
    pub from_ms: u64,
    pub to_ms: u64,
    pub step_ms: u64,
}
#[derive(Default, Debug, Clone, Copy, Serialize)]
pub struct Bounds {
    pub workspace_bytes: u64,
    /// Distinct candidate identities across all selected frames.
    pub series: u64,
    /// Those of them that only tell whether scrapes were complete. They are
    /// read, but no node of the plan selects them.
    #[serde(skip)]
    pub evidence: u64,
    pub samples: u64,
    pub decoded_bytes: u64,
    pub frame_bytes: u64,
}
/// What a sample takes in memory while it is read, loaded and evaluated. The
/// labels of its series and the buckets of a histogram are charged apart.
/// Columnar `Numbers` holds `at_ns` (8 B), optional `start_ns` (0–8 B), and
/// `Reading` (16 B), plus vector growth and transient decode overhead.
pub const SAMPLE_BYTES: u64 = 64;
impl Bounds {
    /// Resident input charge before allocating evaluation and output vectors.
    #[must_use]
    pub fn input_bytes(self) -> u64 {
        self.decoded_bytes
            .saturating_add(self.frame_bytes)
            .saturating_add(self.workspace_bytes)
            .saturating_add(self.samples.saturating_mul(SAMPLE_BYTES))
    }
}
#[derive(Debug, Serialize)]
pub struct Cost {
    pub bytes_read: u64,
    pub grid: Grid,
    pub steps: u64,
    pub lookbehind_ms: u64,
    pub bounds: Bounds,
    pub selected_series: u64,
    pub evaluation_steps: u64,
    pub window_samples: u64,
    pub join_entries: u64,
    pub output_samples: u64,
    pub regex_work: u64,
    pub histogram_buckets: u64,
    pub intermediate_bytes: u64,
    pub nodes: Vec<u64>,
    pub limits: MetricLimits,
}
pub(super) fn exceeded(code: &'static str, span: [usize; 2], estimate: u64, limit: u64) -> Error {
    Error {
        estimate: Some(estimate),
        limit: Some(limit),
        ..error(
            code,
            span,
            "narrow selector, shorten window or increase step",
        )
    }
}
impl Checked {
    #[must_use]
    pub fn lookbehind(&self) -> u64 {
        let mut spans: Vec<u64> = vec![];
        for n in &self.plan.nodes {
            let mut ms = n.args.iter().map(|j| spans[*j]).max().unwrap_or_default()
                + n.offset_ms
                + n.window_ms;
            if n.op == "select" && n.window_ms == 0 || COUNTER.contains(&n.op.as_str()) {
                ms += self.plan.lookback_ms;
            }
            spans.push(ms);
        }
        *spans.last().unwrap()
    }
    /// Validate work independently of the number of rows kept in memory.
    pub fn check_scan(&self, b: Bounds) -> Result<()> {
        let l = &self.plan.limits;
        for (code, count, limit) in [
            ("max_scanned_samples", b.samples, l.max_scanned_samples),
            ("max_decoded_bytes", b.decoded_bytes, l.max_decoded_bytes),
        ] {
            if count > limit || count == u64::MAX {
                return Err(exceeded(
                    code,
                    self.plan.nodes.last().unwrap().span,
                    count,
                    limit,
                ));
            }
        }
        Ok(())
    }
    pub fn admit(&self, g: Grid, b: Bounds, memory: usize) -> Result<Cost> {
        if g.step_ms == 0 || g.from_ms > g.to_ms || g.to_ms > MAX_MS {
            return Err(error(
                "METRIC_GRID",
                [0, 0],
                "use ordered epoch milliseconds and a positive step",
            ));
        }
        let steps = (g.to_ms - g.from_ms) / g.step_ms + 1;
        let mut l = self.plan.limits.clone();
        l.max_intermediate_bytes = l.max_intermediate_bytes.min(memory as u64);
        let last = self.plan.nodes.len() - 1;
        let mut predecessor = vec![false; last + 1];
        for n in &self.plan.nodes {
            if COUNTER.contains(&n.op.as_str()) {
                predecessor[n.args[0]] = true;
            }
        }
        let mut visits = vec![0u64; last + 1];
        visits[last] = steps;
        let mut window = 0;
        let mut joins = 0;
        let mut work = 0u64;
        let mut regex = 0u64;
        let mut widths: Vec<u64> = vec![];
        let mut nodes = vec![0; last + 1];
        let mut bytes = b.input_bytes();
        let check = |i: usize, code, x: u64, max: u64| {
            if x > max || x == u64::MAX {
                Err(exceeded(code, self.plan.nodes[i].span, x, max))
            } else {
                Ok(())
            }
        };
        self.check_scan(b)?;
        check(last, "max_selected_series", b.series, l.max_selected_series)?;
        for (i, n) in self.plan.nodes.iter().enumerate() {
            let op = n.op.as_str();
            let width = if self.types[i].shape == Shape::Scalar
                || matches!(op, "vector" | "absent" | "absent_over_time")
                || (AGG.contains(&op) && n.grouping.is_none())
            {
                1
            } else if op == "select" {
                b.series.saturating_sub(b.evidence).max(1)
            } else if op == "or" {
                widths[n.args[0]].saturating_add(widths[n.args[1]])
            } else {
                n.args.iter().map(|a| widths[*a]).max().unwrap_or(1)
            };
            widths.push(width);
        }
        for (i, n) in self.plan.nodes.iter().enumerate().rev() {
            let count = visits[i];
            let width = widths[i];
            let mult = if n.resolution_ms == 0 {
                1
            } else {
                n.window_ms.div_ceil(n.resolution_ms) + u64::from(predecessor[i])
            };
            for a in &n.args {
                visits[*a] = visits[*a].saturating_add(count.saturating_mul(mult));
            }
            nodes[i] = count.saturating_mul(width);
            work = work.saturating_add(nodes[i]);
            check(i, "max_evaluation_steps", work, l.max_evaluation_steps)?;
            if self.types[i].shape == Shape::RangeVector {
                // A raw range can contain many observations per series.
                let points = if n.op == "select" {
                    b.samples
                } else {
                    width.saturating_mul(mult)
                };
                window = window.max(points);
                check(i, "max_window_samples", window, l.max_window_samples)?;
            }
            if BINARY.contains(&n.op.as_str())
                && n.args
                    .iter()
                    .all(|a| self.types[*a].shape == Shape::InstantVector)
            {
                joins = joins.max(widths[n.args[0]].saturating_add(widths[n.args[1]]));
                check(i, "max_join_entries", joins, l.max_join_entries)?;
            }
            let patterns = n.matchers.iter().filter(|m| m.op.ends_with('~')).count() as u64
                + u64::from(n.op == "label_replace");
            regex = regex.saturating_add(patterns.saturating_mul(nodes[i]));
            check(i, "max_regex_work", regex, l.max_regex_work)?;
            bytes = bytes
                .saturating_add(width.saturating_mul(mult).saturating_mul(128))
                .saturating_add(patterns.saturating_mul(131_072));
        }
        // Each encoded numeric bucket has at least one byte, which gives an
        // upper bound. It can be many times the actual number, so refuse only
        // what cannot fit: a histogram has a bucket, and a classic bucket is a
        // sample. Loading counts the actual buckets and stops at the limit.
        let (fewest, histogram_buckets) = if self.plan.nodes.iter().any(|n| {
            n.op.starts_with("histogram_")
                || matches!(
                    n.kind,
                    Some(super::Kind::Explicit(_) | super::Kind::Exponential(_))
                )
        }) {
            (b.samples, b.decoded_bytes.max(b.samples))
        } else {
            (0, 0)
        };
        check(
            last,
            "max_histogram_buckets",
            fewest,
            l.max_histogram_buckets,
        )?;
        let output = if self.types[last].shape == Shape::RangeVector {
            steps.saturating_mul(window)
        } else {
            nodes[last]
        };
        check(last, "max_output_samples", output, l.max_output_samples)?;
        bytes = bytes.saturating_add(output.saturating_mul(96));
        check(
            last,
            "max_intermediate_bytes",
            bytes,
            l.max_intermediate_bytes,
        )?;
        Ok(Cost {
            bytes_read: 0,
            grid: g,
            steps,
            lookbehind_ms: self.lookbehind(),
            bounds: b,
            selected_series: b.series,
            evaluation_steps: work,
            window_samples: window,
            join_entries: joins,
            output_samples: output,
            regex_work: regex,
            histogram_buckets,
            intermediate_bytes: bytes,
            nodes,
            limits: l,
        })
    }
}
