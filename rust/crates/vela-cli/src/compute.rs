use anyhow::Result;
use clap::{Args, Subcommand};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
};
use vela_compute::{Diagnostic, MAX_CODE, MAX_PLAN, MAX_STATE, MAX_TEXT, PlanV1};
use vela_core::{Coverage, QueryResult, QuerySpec, Severity};

#[derive(Args)]
pub struct Input {
    #[command(flatten)]
    offline: Offline,
    #[arg(long, required_unless_present = "expr", conflicts_with = "expr")]
    file: Option<PathBuf>,
    /// Strict `PromQL` subset.
    #[arg(long)]
    expr: Option<String>,
    #[arg(long, default_value = "1m")]
    step: String,
    #[arg(long)]
    json: bool,
}
#[derive(Subcommand)]
pub enum Action {
    Check(Input),
    Explain {
        #[command(flatten)]
        input: Input,
        #[command(flatten)]
        scan: Scan,
    },
    Run {
        #[command(flatten)]
        input: Input,
        #[command(flatten)]
        scan: Scan,
    },
}
#[derive(Args)]
pub struct Scan {
    #[arg(long, default_value = ".")]
    dir: PathBuf,
    /// Discover all service streams under a vela serve data directory.
    #[arg(long, conflicts_with_all=["dir","sources"])]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    sources: Option<PathBuf>,
    #[arg(long,default_value="fanout",value_parser=["fanout","fallback"])]
    mode: String,
    /// Inclusive start bound (epoch ms, RFC 3339, or relative duration like 30m, 1h).
    #[arg(long)]
    from: Option<String>,
    /// Inclusive end bound (epoch ms, RFC 3339, or relative duration like 5m).
    #[arg(long)]
    to: Option<String>,

    /// Match a service name with or without its systemd .service suffix.
    #[arg(long)]
    service: Option<String>,
    /// Match text in the message, code or string fields.
    #[arg(long)]
    contains: Option<String>,
    /// Minimum severity.
    #[arg(long, value_parser = parse_level)]
    level: Option<Severity>,
    /// Restrict `--data-dir` discovery to a single signal (`all`, `logs`, or `traces`).
    #[arg(long, value_parser = ["all", "logs", "traces"])]
    signal: Option<String>,
}

fn parse_level(value: &str) -> Result<Severity, String> {
    Severity::parse(value).ok_or_else(|| format!("unknown severity `{value}`"))
}

impl Scan {
    fn signal_filter(&self) -> vela_fs::SignalFilter {
        match self.signal.as_deref() {
            Some("logs") => vela_fs::SignalFilter::Logs,
            Some("traces") => vela_fs::SignalFilter::Traces,
            _ => vela_fs::SignalFilter::All,
        }
    }
    fn filters(&self) -> QuerySpec {
        let now = vela_fs::now_epoch_ms();
        let to_ms = self.to.as_deref().map(|s| parse_time_arg(s, now, "to"));
        let from_ms = self
            .from
            .as_deref()
            .map(|s| parse_time_arg(s, to_ms.unwrap_or(now), "from"));
        if let (Some(lo), Some(hi)) = (from_ms, to_ms)
            && lo > hi
        {
            fail(&Diagnostic {
                code: "PLAN_TIME",
                path: "from".into(),
                span: [0, 0],
                suggestion: "--from must not be after --to".into(),
            });
        }

        QuerySpec {
            from_ms,
            to_ms,
            service: self.service.clone(),
            contains: self.contains.clone(),
            min_level: self.level,
            ..Default::default()
        }
    }

    fn query(
        &self,
        path: &Path,
        mut spec: QuerySpec,
        pace: &Pacer,
        room: usize,
    ) -> Result<QueryResult> {
        use vela_sources::{ChainMode, SourcesConfig};
        if room < 65536 {
            invalid_limit("reserve memory for source rows")
        }
        let chain = SourcesConfig::load(path)?.build_chain()?;
        spec.limit = (room / 2048).min(100_000);
        // Leave half for decoding, sorting and source buffers.
        spec.max_bytes = room / 2;
        let mode = if self.mode == "fanout" {
            ChainMode::FanOut
        } else {
            ChainMode::Fallback
        };
        let mut q = chain.query_paced(&spec, pace, mode);
        if q.truncated {
            q.coverage = q.coverage.max(Coverage::Partial);
        }
        if q.coverage != Coverage::Complete {
            q.reasons.push(format!(
                "source coverage {:?}, truncated={}",
                q.coverage, q.truncated
            ));
        }

        Ok(q)
    }
}

use vela_compute::{Limits, Pacer, Size};
#[derive(Args, Default)]
#[group(id = "compute-limits")]
pub struct Options {
    #[arg(long)]
    profile: Option<String>,
    #[arg(long)]
    max_threads: Option<usize>,
    #[arg(long)]
    max_cpu_ratio: Option<f64>,
    #[arg(long)]
    max_read_bytes_per_sec: Option<String>,
    #[arg(long)]
    max_memory_bytes: Option<String>,
    #[arg(long)]
    max_wall_ms: Option<u64>,
}
impl Options {
    /// For someone who is waiting for the answer, unless other limits are given.
    pub fn interactive(&self) -> Pacer {
        self.pacer(Some(self.interactive_limits()))
    }
    /// The same limits for [`vela_query::QueryContext`].
    pub fn interactive_limits(&self) -> Limits {
        let limits = self.limits(Some(Limits {
            profile: Some("interactive".into()),
            ..Default::default()
        }));
        if let Err(e) = limits.resolve() {
            invalid_limit(&e);
        }
        limits
    }
    fn pacer(&self, base: Option<Limits>) -> Pacer {
        let limits = self.limits(base).resolve();
        Pacer::new(limits.unwrap_or_else(|e| invalid_limit(&e)), false)
    }
    fn limits(&self, base: Option<Limits>) -> Limits {
        let mut l = base.unwrap_or_default();
        if let Some(p) = &self.profile {
            l = Limits {
                profile: Some(p.clone()),
                ..Default::default()
            };
        }
        l.max_threads = self.max_threads.or(l.max_threads);
        l.max_cpu_ratio = self.max_cpu_ratio.or(l.max_cpu_ratio);
        l.max_wall_ms = self.max_wall_ms.or(l.max_wall_ms);
        l.max_read_bytes_per_sec = self
            .max_read_bytes_per_sec
            .clone()
            .map(Size::Text)
            .or(l.max_read_bytes_per_sec);
        l.max_memory_bytes = self
            .max_memory_bytes
            .clone()
            .map(Size::Text)
            .or(l.max_memory_bytes);
        l
    }
}
fn invalid_limit(s: &str) -> ! {
    fail(&Diagnostic {
        code: "COMPUTE_LIMIT",
        path: "compute.limits".into(),
        suggestion: s.into(),
        span: [0, 0],
    })
}
#[derive(Args)]
pub struct Offline {
    #[command(flatten)]
    options: Options,
    #[arg(long)]
    config: Option<PathBuf>,
}
impl Offline {
    pub(crate) fn pacer(&self) -> Pacer {
        let base = self.config.as_ref().map(|path| {
            #[derive(serde::Deserialize, Default)]
            struct File {
                #[serde(default)]
                compute: Section,
            }
            #[derive(serde::Deserialize, Default)]
            struct Section {
                #[serde(default)]
                limits: Limits,
            }
            toml::from_str::<File>(
                &std::fs::read_to_string(path).unwrap_or_else(|e| unavailable(e)),
            )
            .unwrap_or_else(|_| invalid_limit("invalid configuration"))
            .compute
            .limits
        });
        self.options.pacer(base)
    }
}
/// The `[limits]` of a server.
fn server_limits(config: Option<&Path>) -> serde_json::Value {
    #[derive(serde::Deserialize, Default)]
    #[serde(default)]
    struct File {
        limits: vela_server::limits::LimitsConfig,
        server: vela_server::config::ServerConfig,
    }
    let Some(path) = config else {
        // Without a configuration, do not ask whichever server listens here.
        let nowhere = vela_server::config::ServerConfig {
            http_listen: Some(String::new()),
            ..Default::default()
        };
        return vela_server::limits::report(
            &vela_server::limits::LimitsConfig::default(),
            &nowhere,
        )
        .unwrap_or_default();
    };
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| unavailable(e));
    toml::from_str::<File>(&text)
        .map_err(|e| e.message().to_owned())
        .and_then(|file| vela_server::limits::report(&file.limits, &file.server))
        .unwrap_or_else(|e| invalid_limit(&e))
}
pub fn capabilities(options: &Offline) {
    let pace = options.pacer();
    let mut limits = json!({
        "memory_bytes":MAX_STATE, "expression_ops":MAX_CODE, "scalar_bytes":MAX_TEXT,
        "plan_bytes":MAX_PLAN, "groups":4096, "fields":64, "windows":8, "histogram_bounds":64,
        "expression_bytes":4096, "total_ops":1024, "reducers":32, "post":16, "group_keys":4
    });
    limits
        .as_object_mut()
        .unwrap()
        .extend(json!(pace.limits).as_object().unwrap().clone());
    let profile = json!({
        "metrics":crate::metric::capabilities(&pace),
        "rules":"contracts/rule-v1.json","replay":["recompute","decision"],"track":["sequence","consecutive","without"],"populations":true,"profiles":["constrained","standard","interactive","performance"],"throttled_ms":0,"active_limits":pace.limits,"version":1,"profile":"cel-v1","source":"log_fs","schema":"contracts/plan-v1.json",
        "types":["bool","int","double","string","bytes","duration","timestamp"],
        "functions":["size","contains","startsWith","endsWith","double","bytes","duration","timestamp"],
        "reducers":["count","count_if","sum","min","max","first","last","histogram"],
        "limits":limits,
        "server":server_limits(options.config.as_deref())
    });
    println!("{profile}");
}
fn unavailable(error: impl std::fmt::Display) -> ! {
    println!(
        "{}",
        json!({"coverage":Coverage::Unavailable,"reasons":[error.to_string()],"sources_tried":["log_fs"],"results":[]})
    );
    crate::exit(1)
}
fn fail(error: &Diagnostic) -> ! {
    println!("{}", json!({"ok":false,"diagnostics":[error]}));
    crate::exit(2)
}
fn decode_row(file: &Path, src: &str) -> PlanV1 {
    let invalid = |span, suggestion| {
        fail(&Diagnostic {
            code: "PLAN_DECODE",
            path: "file".into(),
            span,
            suggestion,
        })
    };
    if src.len() > MAX_PLAN {
        invalid([MAX_PLAN, src.len()], "reduce plan to 65536 bytes".into());
    }
    if file.extension().is_some_and(|s| s == "toml") || !src.trim_start().starts_with('{') {
        toml::from_str(src).unwrap_or_else(|e| {
            let span = e.span().unwrap_or_default();
            invalid([span.start, span.end], e.message().into())
        })
    } else {
        serde_json::from_str(src).unwrap_or_else(|e| {
            let offset = src
                .split_inclusive('\n')
                .take(e.line().saturating_sub(1))
                .map(str::len)
                .sum::<usize>()
                + e.column().saturating_sub(1);
            invalid([offset, offset + 1], e.to_string())
        })
    }
}
#[derive(serde::Serialize)]
struct RunOutput<'a> {
    #[serde(flatten)]
    result: &'a vela_compute::Output,
    limits: &'a vela_compute::Budget,
    throttled_ms: u64,
}
pub(crate) fn parse_time_arg(raw: &str, now_ms: u64, field: &str) -> u64 {
    if let Ok(t) = raw.parse::<u64>() {
        return t;
    }
    if let Some(t) = vela_core::parse_rfc3339_ms(raw) {
        return t;
    }
    if let Ok(d) = super::parse_duration_ms(raw) {
        return now_ms.saturating_sub(d);
    }
    fail(&Diagnostic {
        code: "PLAN_TIME",
        path: field.into(),
        span: [0, raw.len()],
        suggestion: "use epoch milliseconds, RFC 3339 timestamp, or duration (e.g. 30m, 1h)".into(),
    })
}

fn suggest_binding_name(path: &str, used: &BTreeMap<String, serde_json::Value>) -> String {
    let raw = path.strip_prefix("attributes.").unwrap_or(path);
    let mut base = String::with_capacity(raw.len().min(64));
    let mut prev_sep = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            base.push(ch);
            prev_sep = false;
        } else if !prev_sep && !base.is_empty() {
            base.push('_');
            prev_sep = true;
        }
        if base.len() >= 56 {
            break;
        }
    }
    while base.ends_with('_') {
        base.pop();
    }
    if base.is_empty()
        || base.as_bytes()[0].is_ascii_digit()
        || matches!(
            base.as_str(),
            "attributes"
                | "true"
                | "false"
                | "null"
                | "in"
                | "as"
                | "break"
                | "const"
                | "continue"
                | "else"
                | "for"
                | "function"
                | "if"
                | "import"
                | "let"
                | "loop"
                | "package"
                | "namespace"
                | "return"
                | "var"
                | "void"
                | "while"
        )
    {
        base = format!("f_{base}");
    }
    if base.len() > 64 {
        base.truncate(64);
    }
    if !used.contains_key(&base) {
        return base;
    }
    for n in 2..=128 {
        let suffix = format!("_{n}");
        let mut candidate = base.clone();
        if candidate.len() + suffix.len() > 64 {
            candidate.truncate(64 - suffix.len());
        }
        candidate.push_str(&suffix);
        if !used.contains_key(&candidate) {
            return candidate;
        }
    }
    format!("field_{}", used.len())
}

pub fn plan(action: Action) -> Result<()> {
    let input = match &action {
        Action::Check(i) | Action::Explain { input: i, .. } | Action::Run { input: i, .. } => i,
    };
    let mut src = String::new();
    if let Some(path) = &input.file {
        std::fs::File::open(path)?
            .take(MAX_PLAN as u64 + 1)
            .read_to_string(&mut src)?;
    }
    let metric = input.expr.is_some()
        || input
            .file
            .as_ref()
            .is_some_and(|p| p.extension().is_some_and(|s| s == "promql"))
        || if src.trim_start().starts_with('{') {
            serde_json::from_str::<serde_json::Value>(&src).is_ok_and(|v| v.get("nodes").is_some())
        } else {
            toml::from_str::<toml::Value>(&src).is_ok_and(|v| v.get("nodes").is_some())
        };
    if metric {
        let check = matches!(action, Action::Check(_));
        let explain = matches!(action, Action::Explain { .. });
        let (input, dir, from, to) = match action {
            Action::Check(i) => (i, PathBuf::from("."), None, None),
            Action::Explain { input, scan } | Action::Run { input, scan } => {
                if scan.sources.is_some()
                    || scan.level.is_some()
                    || scan.service.is_some()
                    || scan.contains.is_some()
                    || scan.signal.is_some()
                {
                    invalid_limit("use metric label selectors for raw queries")
                }
                (input, scan.data_dir.unwrap_or(scan.dir), scan.from, scan.to)
            }
        };
        let plan = if let Some(expr) = input.expr {
            vela_promql::parse(&expr).unwrap_or_else(|e| {
                println!("{}", json!({"ok":false,"diagnostics":[e]}));
                crate::exit(2)
            })
        } else {
            crate::metric::decode(input.file.as_ref().unwrap(), &src)
        };
        crate::metric::plan_query(
            plan,
            &crate::metric::Common {
                offline: input.offline,
                dir,
                from,
                to,
                json: input.json,
            },
            check,
            explain,
            &input.step,
        )
    }
    let checked = vela_cel::check(decode_row(input.file.as_ref().unwrap(), &src))
        .unwrap_or_else(|e| fail(&e));
    let pace = input.offline.pacer();
    if checked.logical.state_bytes > pace.limits.max_memory_bytes {
        invalid_limit("plan exceeds max_memory_bytes")
    }
    match action {
        Action::Check(_) => println!("{}", json!({"ok":true,"diagnostics":checked.logical.lints})),
        Action::Explain { .. } => {
            let mut v = json!(checked);
            v["limits"] = json!(pace.limits);
            v["throttled_ms"] = json!(0);
            println!("{v}");
        }
        Action::Run { scan, .. } => {
            let spec = scan.filters();
            let mut attempts = None;
            let result = if let Some(path) = &scan.sources {
                let room = pace.limits.max_memory_bytes - checked.logical.state_bytes;
                let mut q = scan.query(path, spec, &pace, room)?;
                let mut engine = vela_compute::Engine::new(&checked);
                let mut slots = checked.row();
                if checked
                    .logical
                    .plan
                    .fields
                    .values()
                    .any(|b| b.attr == "event_name")
                    && q.records.iter().any(|r| r.code.is_none())
                {
                    q.reasons
                        .push("some source rows lack code for event_name".into());
                }
                q.records.sort_by_key(|r| r.ts_ms);
                for rows in q.records.chunks(256) {
                    if !pace.batch(0) {
                        break;
                    }
                    for row in rows {
                        slots.project(&checked, row, row.code.as_deref());
                        engine.push(row.ts_ms, &mut slots);
                    }
                }
                pace.report(&mut q.reasons);
                let mut out = engine.finish(q.reasons);
                if matches!(q.coverage, Coverage::Unavailable | Coverage::Unverified)
                    && !pace.expired()
                {
                    out.coverage = q.coverage;
                }
                attempts = Some(q.sources_tried);
                out
            } else if let Some(root) = &scan.data_dir {
                vela_fs::compute::data_scan_signal(
                    root,
                    scan.signal_filter(),
                    &checked,
                    &pace,
                    &spec,
                )
                .unwrap_or_else(|e| unavailable(e))
            } else {
                vela_fs::compute::filtered_scan(&scan.dir, &checked, &pace, &spec)
                    .unwrap_or_else(|e| unavailable(e))
            };
            let mut result = result;
            if let Some(a) = attempts {
                result.sources_tried = json!(a).into();
                for w in &mut result.results {
                    for value in w.values.values_mut() {
                        value.sources_tried = result.sources_tried.clone();
                        if result.coverage == Coverage::Unavailable {
                            value.coverage = result.coverage;
                        }
                    }
                }
            }
            serde_json::to_writer(
                std::io::stdout().lock(),
                &RunOutput {
                    result: &result,
                    limits: &pace.limits,
                    throttled_ms: pace.throttled_ms(),
                },
            )?;
            println!();
            crate::exit(result.coverage.exit_code())
        }
    }
    Ok(())
}

pub fn schema(scan: &Scan, options: &Offline) -> Result<()> {
    let pace = options.pacer();
    if pace.limits.max_memory_bytes < 4 << 20 {
        invalid_limit("reserve at least 4 MiB for schema discovery")
    }
    let spec = scan.filters();
    let (catalog, mut reasons, sources_tried, source_coverage) = if let Some(path) = &scan.sources {
        let q = scan.query(
            path,
            spec,
            &pace,
            pace.limits.max_memory_bytes.saturating_sub(4 << 20),
        )?;
        let mut catalog = vela_fs::compute::CatalogBuilder::default();
        for batch in q.records.chunks(256) {
            if !pace.batch(0) {
                break;
            }
            for row in batch {
                catalog.observe_source(row);
            }
        }
        (
            catalog.finish(),
            q.reasons,
            json!(q.sources_tried),
            q.coverage,
        )
    } else {
        let (catalog, reasons) = if let Some(root) = &scan.data_dir {
            vela_fs::compute::data_schema_signal(root, scan.signal_filter(), &pace, &spec)
        } else {
            vela_fs::compute::filtered_schema(&scan.dir, &pace, &spec)
        }
        .unwrap_or_else(|e| unavailable(e));
        let coverage = if reasons.is_empty() {
            Coverage::Complete
        } else {
            Coverage::Partial
        };
        (catalog, reasons, json!(["log_fs"]), coverage)
    };
    pace.report(&mut reasons);
    let total = catalog.total;
    let fields = catalog.fields;
    let capped = catalog.capped;
    if capped {
        reasons.push("field catalog limit reached".into());
    }
    let coverage = if pace.expired() || capped {
        Coverage::Partial
    } else {
        source_coverage
    };
    let mut observed = BTreeMap::new();
    let mut suggestions = BTreeMap::new();
    for (path, f) in fields {
        let mut info = json!({"types":f.types,"present":f.present,"missing":total-f.present,"cardinality":f.distinct.len().min(128),"capped":f.distinct.len()>128});
        if let Some((ty, _)) = f
            .types
            .iter()
            .filter(|(k, _)| matches!(k.as_str(), "int" | "double" | "string" | "bool"))
            .max_by_key(|(_, n)| *n)
            && suggestions.len() < 64
        {
            let name = suggest_binding_name(&path, &suggestions);
            suggestions.insert(name, json!({"attr":path,"type":ty}));
        }
        if !f.top.is_empty() {
            let mut top: Vec<_> = f.top.into_iter().collect();
            top.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            top.truncate(10);
            info["top"] = json!(top);
        }
        observed.insert(path, info);
    }
    println!(
        "{}",
        json!({"limits":pace.limits,"throttled_ms":pace.throttled_ms(),"records":total,"paths":observed,"fields":suggestions,"coverage":coverage,"reasons":reasons,"sources_tried":sources_tried})
    );
    crate::exit(coverage.exit_code())
}

#[derive(Subcommand)]
pub enum RuleAction {
    Check {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        json: bool,
    },
}
pub fn rule(RuleAction::Check { config, .. }: RuleAction) {
    let report = vela_server::check_config_file(&config);
    println!("{}", serde_json::to_string(&report).unwrap());
    if !report.ok {
        crate::exit(2)
    }
}

#[derive(Args)]
pub struct Replay {
    #[command(flatten)]
    options: Options,
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    rule: String,
    /// Optional standalone `LogFs` stream directory (overrides `data_dir/logs/<service>` discovery).
    #[arg(long)]
    dir: Option<PathBuf>,
    /// Epoch milliseconds, RFC 3339 or a duration before --until.
    #[arg(long)]
    since: String,
    #[arg(long)]
    until: Option<u64>,
    #[arg(long,default_value="recompute",value_parser=["recompute","decision"])]
    mode: String,
    #[arg(long)]
    json: bool,
}

pub fn replay(args: &Replay) -> Result<()> {
    use vela_compute::{EvalContext, Signal};
    let end = args.until.unwrap_or_else(vela_fs::now_epoch_ms);
    let start = if let Ok(t) = args.since.parse::<u64>() {
        t
    } else if let Some(t) = vela_core::parse_rfc3339_ms(&args.since) {
        t
    } else {
        end.saturating_sub(super::parse_duration_ms(&args.since)?)
    };
    // Recompute is an offline reader. No sink initialization or secret file access.
    let mut cfg: vela_server::VelaConfig = toml::from_str(&std::fs::read_to_string(&args.config)?)
        .map_err(|_| anyhow::anyhow!("invalid configuration, run vela rule check"))?;
    let pace = args.options.pacer(Some(cfg.compute.limits.clone()));
    let epoch = vela_server::journal::epoch(&cfg.compute);
    cfg.compute.limits = Limits {
        max_memory_bytes: Some(Size::Bytes(pace.limits.max_memory_bytes as u64)),
        ..Limits::default()
    };
    cfg.compute.rules.retain(|r| r.id == args.rule);
    let [rule] = cfg.compute.rules.as_slice() else {
        fail(&Diagnostic {
            code: "RULE_ID",
            path: "rule".into(),
            span: [0, 0],
            suggestion: "choose one configured rule id".into(),
        })
    };
    cfg.compute.max_memory_bytes = cfg
        .compute
        .max_memory_bytes
        .min(pace.limits.max_memory_bytes);
    if rule.step_ms == 0
        || start >= end
        || end > u64::MAX / 1_000_000
        || (end - start) / rule.step_ms > 1_000_000
    {
        fail(&Diagnostic {
            code: "RULE_RANGE",
            path: "since".into(),
            span: [0, args.since.len()],
            suggestion: "use a positive range of at most 1000000 steps".into(),
        })
    }
    let root = &cfg.storage.data_dir;
    if args.mode == "decision" {
        let replay = vela_server::journal::read(root, &epoch, rule, start, end, &pace);
        let mut reasons: Vec<_> = replay.reasons.into_iter().collect();
        pace.report(&mut reasons);
        let coverage = if reasons.is_empty() {
            Coverage::Complete
        } else {
            Coverage::Partial
        };
        println!(
            "{}",
            json!({"limits":pace.limits,"throttled_ms":pace.throttled_ms(),"mode":args.mode,"rule":rule.id,"config_epoch":epoch,"ticks":replay.ticks,"coverage":coverage,"sources_tried":["decision_journal"],"reasons":reasons,"limitations":reasons,"transitions":replay.transitions,"intervals":replay.intervals})
        );
        crate::exit(coverage.exit_code());
    }
    let (mut engine, mut queries) =
        vela_server::metric_rules::compile(&cfg.compute, start).unwrap_or_else(|d| fail(&d));
    let signal = rule.input;
    let source = match signal {
        Signal::Log => "logs",
        Signal::Span => "traces",
        Signal::Metric if rule.raw_metric() => vela_fs::raw::ROOT,
        Signal::Metric => "metrics",
    };
    let check_dir = if signal == Signal::Metric {
        root.join(source)
    } else {
        args.dir.clone().unwrap_or_else(|| root.join(source))
    };
    if !vela_fs::fs_security::readable_replay_dir(&check_dir) {
        println!(
            "{}",
            json!({"limits":pace.limits,"throttled_ms":pace.throttled_ms(),"mode":args.mode,"rule":rule.id,"coverage":Coverage::Unavailable,"sources_tried":[source],"reasons":["missing or inaccessible signal directory"],"transitions":[]})
        );
        crate::exit(1);
    }
    let mut limits =
        vec!["recompute uses retained inputs, excludes original queue loss and delivery history"];
    if signal == Signal::Span {
        if cfg.signals.traces.retain_if.is_some() {
            limits.push(
                "pre-storage retain_if discarded spans and their attributes cannot be replayed",
            );
        }
        if cfg.signals.traces.mode != vela_server::TraceMode::Full {
            limits.push("span attributes omitted by trace retention cannot be reconstructed");
        }
    }
    let mut reasons = vec![];
    let mut transitions = vec![];
    let mut intervals = vec![];
    let mut bytes = 0;
    let mut advance = |engine: &mut vela_compute::Live, t| {
        let out = engine.advance(t);
        bytes += out.transitions.len() * 512
            + out
                .intervals
                .iter()
                .map(|m| 256 + 256 * m.points.len())
                .sum::<usize>();
        if bytes > pace.limits.max_memory_bytes / 4 {
            unavailable("replay output exceeds budget, narrow --since")
        }
        transitions.extend(out.transitions);
        intervals.extend(out.intervals);
    };
    let mut sources = vec![source];
    let mut metric_coverage = None;
    if let Some(query) = queries.first_mut() {
        if cfg.compute.decision_journal {
            sources.push("decision_journal");
            let journal = vela_server::journal::clock(root, &epoch, start, end, &pace);
            if journal.incomplete_clock {
                reasons.push("metric restart history incomplete".into());
            }
            query.set_restarts(journal.restarts);
        } else {
            limits.push("evaluator restart times unavailable without decision_journal");
        }
        let mut out = vela_compute::Decisions::default();
        let evidence = query.advance(root, &mut engine, end, &pace, &mut out);
        metric_coverage = Some(evidence.coverage);
        reasons.extend(evidence.reasons);
        transitions.extend(out.transitions);
    } else if signal == Signal::Metric {
        limits.push("OTLP intervals use retained minute deltas and latest gauges, original arrival order unavailable");
        for minute in start / 60000 + 1..=end / 60000 {
            if !pace.batch(0) {
                break;
            }
            let t = minute * 60000;
            if !vela_fs::metric_minute_paced(root, t, Some(&pace), |row, name, kind| {
                engine.push(
                    signal,
                    EvalContext {
                        event_time: row.ts_ms,
                        receive_time: t - 1,
                        evaluation_time: t,
                    },
                    &row,
                    Some(&name),
                    Some(kind),
                );
            })
            .unwrap_or(false)
            {
                engine.gap(signal, t);
            }
            advance(&mut engine, t);
        }
        if pace.batch(0) {
            advance(&mut engine, end);
        }
    } else {
        let mut rows = vec![];
        let mut budget = pace.limits.max_memory_bytes / 2;
        let mut paths = vec![];
        if let Some(dir) = &args.dir {
            paths.push(dir.clone());
        } else {
            let base = root.join(source);
            let mut has_stream_files = false;
            for entry in base.read_dir().unwrap_or_else(|e| unavailable(e)) {
                let entry = entry?;
                let ft = entry.file_type()?;
                if ft.is_dir() {
                    let name = entry.file_name();
                    if !name.to_string_lossy().starts_with('.') {
                        paths.push(entry.path());
                    }
                } else if ft.is_file() {
                    let name = entry.file_name();
                    let s = name.to_string_lossy();
                    if [".jsonl", ".jsonl.zst", ".col"]
                        .iter()
                        .any(|end| s.ends_with(end))
                    {
                        has_stream_files = true;
                    }
                }
                if paths.len() > 4096 {
                    unavailable("too many streams")
                }
            }
            if paths.is_empty() && has_stream_files {
                paths.push(base);
            }
            paths.sort();
        }
        for dir in paths {
            if pace.expired() {
                break;
            }
            let issues = vela_fs::compute::history(&dir, start, &pace, |row, event, received| {
                if received < start
                    || received >= end
                    || rule.service.as_ref().is_some_and(|s| s != &row.service)
                {
                    return;
                }
                let Some(input) = engine.project_replay(signal, received, row, event) else {
                    return;
                };
                let cost = input.sort_bytes();
                budget = budget
                    .checked_sub(cost)
                    .unwrap_or_else(|| unavailable("replay sort budget exceeded, narrow --since"));
                rows.push(input);
            })
            .unwrap_or_else(|e| unavailable(e));
            reasons.extend(issues);
        }
        if !reasons.is_empty() {
            engine.gap(signal, end);
        }
        rows.sort_by_key(vela_compute::ReplayInput::sort_key);
        let mut clock = start;
        // Each advance has its own output ceiling. Close at most one tick
        // per call, independent of how many excluded inputs were discarded.
        let mut advance_to = |engine: &mut vela_compute::Live, target| {
            let mut ticks = 0;
            while target - clock > rule.step_ms {
                if ticks % 1024 == 0 && !pace.batch(0) {
                    return false;
                }
                clock += rule.step_ms;
                advance(engine, clock);
                ticks += 1;
            }
            advance(engine, target);
            clock = target;
            true
        };
        for (i, input) in rows.into_iter().enumerate() {
            if (i % 256 == 0 && !pace.batch(0)) || !advance_to(&mut engine, input.sort_key().0) {
                break;
            }
            engine.push_replay(signal, input);
        }
        if pace.batch(0) {
            advance_to(&mut engine, end);
        }
    }
    pace.report(&mut reasons);
    let health = engine.health(&rule.id).unwrap();
    if let Some(reason) = &health.burn_unknown {
        reasons.push(format!("burn_rate unknown: {reason}"));
    }
    if health.warming {
        reasons.push("warming".into());
    }
    if health.gaps > 0 {
        reasons.push("incomplete or late evidence".into());
    }
    if health.track_loss > 0 {
        reasons.push("track correlation evidence loss".into());
    }
    if health.overflow > 0 {
        reasons.push("key or group overflow".into());
    }
    if !health.complete() && reasons.is_empty() {
        reasons.push("unknown decision input".into());
    }
    let coverage = if let Some(c) = metric_coverage.filter(|c| *c != Coverage::Complete) {
        c
    } else if reasons.is_empty() {
        Coverage::Complete
    } else {
        Coverage::Partial
    };
    let quality = if health.overflow > 0 {
        "overflowed"
    } else {
        "final"
    };
    println!(
        "{}",
        json!({"limits":pace.limits,"throttled_ms":pace.throttled_ms(),"mode":args.mode,"rule":rule.id,"coverage":coverage,"reasons":reasons,"population":health.population,"quality":quality,"health":health,"sources_tried":sources,"limitations":limits,"transitions":transitions,"intervals":intervals})
    );
    crate::exit(coverage.exit_code())
}
