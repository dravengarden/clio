//! Offline raw diagnostics and typed queries. No collector initialization.
use crate::compute::{Offline, parse_time_arg};
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use vela_compute::{
    EXHAUSTED, MAX_PLAN, Pacer,
    metric::{self, Checked, Dataset, Error, Gap, Grid, MetricLimits, MetricPlanV1, error},
};
use vela_core::{
    Coverage,
    raw::{Kind, Sample, SampleValue as V, Temporality},
};
use vela_fs::raw::{ROOT, metric_series, metric_snapshot};
pub fn capabilities(pace: &Pacer) -> Value {
    json!({
        "schema":"contracts/metric-plan-v1.json","version":1,"source":ROOT,"frontend":"promql-subset","commands":["schema","cardinality","targets","gaps","query"],"modes":["check","explain","run"],
        "aggregations":metric::AGG,"binary":metric::BINARY,"functions":metric::FUNCTIONS,"counters":metric::COUNTER,"gauges":metric::GAUGE,"rollups":metric::ROLLUP,
        "limits":MetricLimits{max_intermediate_bytes:pace.limits.max_memory_bytes as u64,..MetricLimits::default()},
        "max_depth":metric::MAX_DEPTH,"max_nodes":metric::MAX_NODES,"expression_bytes":16384,"plan_bytes":MAX_PLAN,"lookback_ms":300_000,
        "counter_semantics":"observed elapsed time with predecessor, no extrapolation"})
}
#[derive(Subcommand)]
pub enum Action {
    /// Inspect metric kinds, units, labels and sample cadence.
    Schema(Inspect),
    /// Count retained and active series by metric.
    Cardinality(Inspect),
    /// Inspect opaque scrape targets and health.
    Targets(Inspect),
    /// Inspect retained loss and schedule gaps.
    Gaps(Inspect),
    /// Evaluate a `PromQL` subset expression or JSON/TOML `MetricPlanV1`.
    Query(Query),
}
#[derive(Args)]
pub struct Common {
    #[command(flatten)]
    pub(crate) offline: Offline,
    #[arg(long, alias = "data-dir", default_value = ".")]
    pub(crate) dir: PathBuf,
    #[arg(long)]
    pub(crate) from: Option<String>,
    #[arg(long)]
    pub(crate) to: Option<String>,
    #[arg(long)]
    pub(crate) json: bool,
}
const ALL_METRICS: &str = r#"{__name__=~".+"}"#;
#[derive(Args)]
pub struct Inspect {
    #[command(flatten)]
    common: Common,
    #[arg(long, alias = "name", default_value = ALL_METRICS)]
    selector: String,
    #[arg(long, default_value_t = 100)]
    limit: usize,
}
#[derive(Args)]
pub struct Query {
    #[command(flatten)]
    common: Common,
    #[arg(long, required_unless_present = "file", conflicts_with = "file")]
    expr: Option<String>,
    #[arg(long)]
    file: Option<PathBuf>,
    #[arg(long, default_value = "1m")]
    step: String,
    #[arg(long)]
    lookback: Option<String>,
    #[arg(long, conflicts_with = "explain")]
    check: bool,
    #[arg(long)]
    explain: bool,
}
#[allow(clippy::needless_pass_by_value)]
fn fail(e: Error) -> ! {
    println!("{}", json!({"ok":false,"diagnostics":[e]}));
    crate::exit_with_meta(2)
}
fn duration(s: &str) -> u64 {
    s.parse()
        .ok()
        .or_else(|| crate::parse_duration_ms(s).ok())
        .filter(|v| *v > 0)
        .unwrap_or_else(|| {
            fail(error(
                "METRIC_DURATION",
                [0, s.len()],
                "use positive milliseconds or a duration",
            ))
        })
}
fn decode_error() -> Error {
    error(
        "METRIC_DECODE",
        [0, 0],
        "use a readable JSON/TOML MetricPlanV1 up to 64 KiB or a .promql file",
    )
}
fn read(path: &Path) -> MetricPlanV1 {
    let mut text = String::new();
    if std::fs::File::open(path)
        .and_then(|f| f.take(MAX_PLAN as u64 + 1).read_to_string(&mut text))
        .is_err()
        || text.len() > MAX_PLAN
    {
        fail(decode_error())
    }
    decode(path, &text)
}
pub fn decode(path: &Path, text: &str) -> MetricPlanV1 {
    if text.len() > MAX_PLAN {
        fail(decode_error())
    }
    if path.extension().is_some_and(|s| s == "promql") {
        vela_promql::parse(text).unwrap_or_else(|e| fail(e))
    } else if text.trim_start().starts_with('{') {
        serde_json::from_str(text).unwrap_or_else(|_| fail(decode_error()))
    } else {
        toml::from_str(text).unwrap_or_else(|_| fail(decode_error()))
    }
}
pub fn execute(action: &Action) -> ! {
    let (common, selector) = match action {
        Action::Query(q) => {
            let mut plan = q.file.as_deref().map_or_else(
                || vela_promql::parse(q.expr.as_deref().unwrap()).unwrap_or_else(|e| fail(e)),
                read,
            );
            if let Some(s) = &q.lookback {
                plan.lookback_ms = duration(s);
            }
            let common = &q.common;
            plan_query(plan, common, q.check, q.explain, &q.step)
        }
        Action::Schema(x) | Action::Cardinality(x) | Action::Targets(x) | Action::Gaps(x) => {
            (&x.common, x)
        }
    };
    let c = vela_promql::compile(&selector.selector).unwrap_or_else(|e| fail(e));
    if c.plan.nodes.len() != 1
        || c.plan.nodes[0].op != "select"
        || c.plan.nodes[0].window_ms + c.plan.nodes[0].offset_ms > 0
    {
        fail(error(
            "METRIC_SELECTOR",
            [0, 0],
            "use an instant metric selector",
        ))
    }
    let to = common.end();
    let from = common.from.as_deref().map_or_else(
        || to.saturating_sub(3_600_000),
        |s| parse_time_arg(s, to, "from"),
    );
    let grid = Grid {
        from_ms: from,
        to_ms: to,
        step_ms: to.saturating_sub(from).saturating_add(1),
    };
    run(&c, common, grid, false, Some((action, selector.limit)))
}
impl Common {
    fn end(&self) -> u64 {
        let now = vela_fs::now_epoch_ms();
        self.to
            .as_deref()
            .map_or(now, |s| parse_time_arg(s, now, "to"))
    }
}
pub fn plan_query(
    plan: MetricPlanV1,
    common: &Common,
    check: bool,
    explain: bool,
    step: &str,
) -> ! {
    let c = plan.check().unwrap_or_else(|e| fail(e));
    let to = common.end();
    let from = common
        .from
        .as_deref()
        .map_or(to, |s| parse_time_arg(s, to, "from"));
    let grid = Grid {
        from_ms: from,
        to_ms: to,
        step_ms: duration(step),
    };
    if check {
        c.admit(
            grid,
            metric::Bounds::default(),
            common.offline.pacer().limits.max_memory_bytes,
        )
        .unwrap_or_else(|e| fail(e));
        println!("{}", json!({"ok":true,"plan":c.plan,"types":c.types}));
        crate::exit_with_meta(0)
    }
    run(&c, common, grid, explain, None)
}
fn run(
    c: &Checked,
    common: &Common,
    grid: Grid,
    explain: bool,
    diag: Option<(&Action, usize)>,
) -> ! {
    let pace = common.offline.pacer();
    if let Some((action, limit)) = diag {
        let evidence_only = matches!(action, Action::Gaps(x) | Action::Targets(x)
            if x.selector == ALL_METRICS);
        let mut summary = Summary::default();
        if let Some(view) = vela_fs::raw::visit_diagnostic(
            &common.dir,
            c,
            grid,
            &pace,
            evidence_only,
            |sample, available| summary.push(sample, c, grid, available),
        )
        .unwrap_or_else(|e| fail(e))
            && view.coverage != Coverage::Unavailable
        {
            let mut data = view.evidence();
            data.targets = summary.evidence.targets;
            data.finish_ticks();
            inspect(
                action,
                limit,
                &data,
                &pace,
                grid,
                summary.stats,
                &target_ids(summary.last.keys()),
            )
        }
    }
    let constant = !c.plan.nodes.iter().any(|n| n.op == "select");
    let mut data = Dataset::default();
    if constant {
        let cost = c
            .admit(
                grid,
                metric::Bounds::default(),
                pace.limits.max_memory_bytes,
            )
            .unwrap_or_else(|e| fail(e));
        if explain {
            println!(
                "{}",
                json!({"ok":true,"plan":c.plan,"types":c.types,"cost":cost,"active_limits":pace.limits})
            );
            crate::exit_with_meta(0)
        }
    } else {
        let (mut snap, series, cost) = if diag.is_some() {
            let (snap, cost) =
                metric_snapshot(&common.dir, c, grid, &pace, explain).unwrap_or_else(|e| fail(e));
            (snap, vec![], cost)
        } else {
            metric_series(&common.dir, c, grid, &pace, explain).unwrap_or_else(|e| fail(e))
        };
        // Optional sizing counters stay off the diagnostic JSON stream.
        if (std::env::var_os("VELA_METRIC_SIZING").is_some()
            || std::env::var_os("CLIO_METRIC_SIZING").is_some())
            && let Some(c) = &cost
        {
            eprintln!(
                "{}",
                json!({"charged":c.intermediate_bytes,"read":c.bytes_read})
            );
        }
        if snap.coverage == Coverage::Unavailable {
            println!(
                "{}",
                json!({"coverage":snap.coverage,"reasons":["raw_unavailable"],"sources_tried":[ROOT],"limits":pace.limits,"truncated":false,"results":[]})
            );
            crate::exit_with_meta(1)
        }
        if explain {
            println!(
                "{}",
                json!({"ok":true,"plan":c.plan,"types":c.types,"cost":cost,"active_limits":pace.limits,"coverage":snap.coverage,"reasons":snap.reasons,"sources_tried":[ROOT]})
            );
            crate::exit_with_meta(snap.coverage.exit_code())
        }
        let records = std::mem::take(&mut snap.records);
        data = snap.evidence();
        if let Some((action, limit)) = diag {
            let rows = records
                .into_iter()
                .map(|r| r.sample)
                .filter(|s| s.event_ns >= grid.from_ms * 1_000_000);
            data.catalog(c, rows, &pace).unwrap_or_else(|e| fail(e));
            let mut stats = Metrics::new();
            for (labels, points) in &data.series {
                for (i, point) in points.iter().enumerate() {
                    observe(
                        &mut stats,
                        labels,
                        point,
                        i.checked_sub(1).map(|j| &points[j]),
                        grid,
                    );
                }
            }
            inspect(
                action,
                limit,
                &data,
                &pace,
                grid,
                stats,
                &target_ids(data.series.keys()),
            )
        }
        data.load_series(c, series, &pace)
            .unwrap_or_else(|e| fail(e));
    }
    let out = c.run(grid, &data, &pace).unwrap_or_else(|e| fail(e));
    // Standard output by itself writes a kilobyte at a time.
    let mut stdout = std::io::BufWriter::with_capacity(1 << 16, std::io::stdout().lock());
    if serde_json::to_writer(&mut stdout, &out).is_err() || stdout.flush().is_err() {
        crate::exit_with_meta(1)
    }
    drop(stdout);
    println!();
    crate::exit_with_meta(out.coverage.exit_code())
}
#[derive(Default)]
struct Stats {
    kind: Option<Kind>,
    keys: BTreeSet<String>,
    series: usize,
    active: usize,
    started: usize,
    stale: usize,
    samples: usize,
    resets: usize,
    intervals: BTreeMap<u64, usize>,
    last: u64,
    layouts: BTreeSet<String>,
}
fn reset(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Int(x), V::Int(y)) => x > y,
        (V::Double(x), V::Double(y)) => f64::from_bits(*x) > f64::from_bits(*y),
        (V::Explicit(x), V::Explicit(y)) => {
            x.count > y.count
                || x.bucket_counts
                    .iter()
                    .zip(&y.bucket_counts)
                    .any(|(a, b)| a > b)
        }
        (V::Exponential(x), V::Exponential(y)) => x.count > y.count || x.zero_count > y.zero_count,
        _ => false,
    }
}
type Metrics = BTreeMap<(String, String, String), Stats>;

fn target_ids<'a>(keys: impl Iterator<Item = &'a metric::LabelSet>) -> BTreeSet<String> {
    keys.filter_map(|l| l.get("target_id"))
        .map(|id| metric::opaque(id))
        .collect()
}

#[derive(Default)]
struct Summary {
    last: BTreeMap<metric::LabelSet, Sample>,
    evidence: Dataset,
    regex_work: u64,
    buckets: u64,
    stats: Metrics,
    bytes: usize,
}
impl Summary {
    fn push(&mut self, s: Sample, c: &Checked, grid: Grid, available: usize) -> bool {
        let labels = metric::labels(&s.series);
        if self.evidence.observe_tick(&s, &labels) {
            self.bytes = self.bytes.saturating_add(512);
        }
        let buckets = match &s.value {
            V::Explicit(h) => h.bucket_counts.len(),
            V::Exponential(h) => {
                1 + h.positive.bucket_counts.len() + h.negative.bucket_counts.len()
            }
            _ => 0,
        };
        self.buckets = self.buckets.saturating_add(buckets as u64);
        if self.buckets > c.plan.limits.max_histogram_buckets {
            return false;
        }
        self.bytes = self.bytes.saturating_add(buckets * 48);
        let previous = self.last.get(&labels);
        if previous.is_none() {
            for m in c.plan.nodes[0]
                .matchers
                .iter()
                .filter(|m| m.op.ends_with('~'))
            {
                self.regex_work = self.regex_work.saturating_add(
                    (labels.get(&m.key).map_or(0, String::len) + 1) as u64
                        * (m.value.len() + 1) as u64,
                );
            }
            if self.regex_work > c.plan.limits.max_regex_work {
                return false;
            }
        }
        if previous.is_some() || c.matches(0, &labels) {
            if let Some(old) = previous {
                // A sorted snapshot resolves late arrivals and last-sequence ties.
                if old.event_ns >= s.event_ns || old.series != s.series {
                    return false;
                }
            } else {
                self.bytes = self.bytes.saturating_add(
                    768 + labels
                        .iter()
                        .map(|(k, v)| 128 + k.len() + v.len())
                        .sum::<usize>(),
                );
            }
            self.bytes =
                self.bytes
                    .saturating_add(observe(&mut self.stats, &labels, &s, previous, grid));
            self.last.insert(labels, s);
        }
        self.bytes <= available
    }
}

fn active(s: &Sample, grid: Grid) -> usize {
    usize::from(
        !matches!(s.value, V::Stale) && grid.to_ms * 1_000_000 - s.event_ns <= 300_000_000_000,
    )
}

// Keep one predecessor per identity and an exact frequency table for cadence.
fn observe(
    stats: &mut Metrics,
    labels: &metric::LabelSet,
    row: &Sample,
    previous: Option<&Sample>,
    grid: Grid,
) -> usize {
    let s = &row.series;
    let x = stats
        .entry((
            s.name.to_string(),
            s.unit.to_string(),
            format!("{:?}", s.kind),
        ))
        .or_default();
    let mut bytes = 0;
    x.kind = Some(s.kind);
    x.samples += 1;
    x.last = x.last.max(row.event_ns);
    x.active += active(row, grid);
    if let Some(a) = previous {
        x.active -= active(a, grid);
        let count = x.intervals.entry(row.event_ns - a.event_ns).or_default();
        if *count == 0 {
            bytes += 64;
        }
        *count += 1;
        if matches!(
            s.kind,
            Kind::Sum {
                temporality: Temporality::Cumulative,
                monotonic: true
            } | Kind::Explicit(Temporality::Cumulative)
                | Kind::Exponential(Temporality::Cumulative)
        ) && (reset(&a.value, &row.value)
            || row.start_ns != a.start_ns && row.start_ns >= a.event_ns)
        {
            x.resets += 1;
        }
    } else {
        x.series += 1;
        x.keys
            .extend(labels.keys().filter(|k| !k.starts_with("__")).cloned());
        x.started += usize::from(row.event_ns > grid.from_ms * 1_000_000);
    }
    match &row.value {
        V::Stale => x.stale += 1,
        V::Explicit(h) => {
            x.layouts.insert(format!("{:?}", h.bounds));
        }
        V::Exponential(h) => {
            x.layouts
                .insert(format!("{}/{}", h.scale, h.zero_threshold));
        }
        _ => {}
    }
    bytes
}

#[allow(clippy::many_single_char_names)]
fn inspect(
    action: &Action,
    limit: usize,
    d: &Dataset,
    pace: &Pacer,
    g: Grid,
    stats: Metrics,
    targets: &BTreeSet<String>,
) -> ! {
    let mut results = vec![];
    let mut reasons = BTreeSet::new();
    let from = g.from_ms * 1_000_000;
    let to = g.to_ms * 1_000_000;
    let mut gaps: Vec<_> = d
        .gaps
        .iter()
        .filter(|v| {
            v.through_ns >= from
                && v.from_ns <= to
                && (!v.cause.starts_with("scrape_") || targets.contains(&v.source))
        })
        .cloned()
        .collect();
    for (id, ticks) in &d.targets {
        let opaque = metric::opaque(id);
        if !targets.contains(&opaque) {
            continue;
        }
        let Some((_, t)) = ticks.last_key_value() else {
            continue;
        };
        let next = t
            .expected_ms
            .unwrap_or(t.at_ns / 1_000_000)
            .saturating_add(t.interval_ms);
        if t.interval_ms > 0 && next <= g.to_ms {
            gaps.push(Gap {
                source: opaque.clone(),
                cause: "scrape_overdue".into(),
                from_ns: next * 1_000_000,
                through_ns: to,
                count: (g.to_ms - next) / t.interval_ms + 1,
            });
        }
        if matches!(action, Action::Targets(_)) {
            results.push(json!({"target_id":opaque,"interval_ms":t.interval_ms,"expected_ms":t.expected_ms,"last_success_ns":ticks.values().rev().find(|r|r.healthy()).map(|r|r.at_ns),"healthy":t.healthy()&&next>g.to_ms,"duration_seconds":t.duration_seconds,"samples":t.samples,"missed":ticks.values().fold(0u64,|n,r|n.saturating_add(r.missed)),"freshness_ns":to.saturating_sub(t.at_ns)}));
        }
    }
    for gap in gaps {
        reasons.insert(gap.cause.clone());
        if matches!(action, Action::Gaps(_)) {
            results.push(json!(gap));
        }
    }
    if matches!(action, Action::Schema(_) | Action::Cardinality(_)) {
        for ((name, unit, _), x) in stats {
            let intervals = x.samples - x.series;
            let mut n = intervals / 2;
            let median = x.intervals.iter().find_map(|(delta, count)| {
                if n < *count {
                    return Some(*delta);
                }
                n -= count;
                None
            });
            let temporality = match x.kind.unwrap() {
                Kind::Gauge => None,
                Kind::Sum { temporality, .. }
                | Kind::Explicit(temporality)
                | Kind::Exponential(temporality) => Some(temporality),
            };
            results.push(json!({
                "name":name,"unit":unit,"kind":x.kind,"temporality":temporality,"series":x.series,"active":x.active,"samples":x.samples,
                "churn":{"first_seen_after_start":x.started,"stale_markers":x.stale},"estimate_error":0,"label_keys":x.keys,
                "median_interval_ns":median,"freshness_ns":to-x.last,"resets":x.resets,
                "reset_frequency":x.resets as f64/intervals.max(1) as f64,
                "histogram_compatible":(!x.layouts.is_empty()).then_some(x.layouts.len()==1)}));
        }
        if matches!(action, Action::Cardinality(_)) {
            results.sort_by_key(|v| std::cmp::Reverse(v["series"].as_u64()));
        }
    }
    let truncated = !pace.batch(0) || results.len() > limit || d.exhausted;
    if results.len() > limit {
        reasons.insert("result_limit".into());
    }
    if d.exhausted || pace.expired() {
        reasons.insert(EXHAUSTED.into());
    }
    results.truncate(limit);
    let coverage = if reasons.is_empty() {
        Coverage::Complete
    } else {
        Coverage::Partial
    };
    println!(
        "{}",
        json!({"results":results,"coverage":coverage,"reasons":reasons,"sources_tried":d.sources_tried,"from_ns":from,"through_ns":to,"limits":pace.limits,"limit":limit,"truncated":truncated,"throttled_ms":pace.throttled_ms()})
    );
    crate::exit_with_meta(coverage.exit_code())
}
