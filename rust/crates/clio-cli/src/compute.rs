use anyhow::Result;
use clap::{Args, Subcommand};
use clio_compute::{Diagnostic, MAX_CODE, MAX_PLAN, MAX_STATE, MAX_TEXT, PlanV1};
use clio_core::Coverage;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    io::Read,
    path::{Path, PathBuf},
};

#[derive(Args)]
pub struct Input {
    #[arg(long)]
    file: PathBuf,
    #[arg(long)]
    json: bool,
}
#[derive(Subcommand)]
pub enum Action {
    Check(Input),
    Explain(Input),
    Run {
        #[command(flatten)]
        input: Input,
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
}
pub fn capabilities() {
    let limits = json!({
        "memory_bytes":MAX_STATE, "expression_ops":MAX_CODE, "scalar_bytes":MAX_TEXT,
        "plan_bytes":MAX_PLAN, "groups":4096, "fields":64, "windows":8, "histogram_bounds":64,
        "expression_bytes":4096, "total_ops":1024, "reducers":32, "post":16, "group_keys":4
    });
    let profile = json!({
        "rules":"contracts/rule-v1.json","replay":["recompute"],"version":1,"profile":"cel-v1","source":"log_fs","schema":"contracts/plan-v1.json",
        "types":["bool","int","double","string","bytes","duration","timestamp"],
        "functions":["size","contains","startsWith","endsWith","double","bytes","duration","timestamp"],
        "reducers":["count","count_if","sum","min","max","first","last","histogram"],
        "limits":limits
    });
    println!("{profile}");
}
fn unavailable(error: impl std::fmt::Display) -> ! {
    println!(
        "{}",
        json!({"coverage":Coverage::Unavailable,"reasons":[error.to_string()],"sources_tried":["log_fs"],"results":[]})
    );
    std::process::exit(1)
}
fn fail(error: &Diagnostic) -> ! {
    println!("{}", json!({"ok":false,"diagnostics":[error]}));
    std::process::exit(2)
}
fn load(file: &Path) -> Result<PlanV1> {
    let mut src = String::new();
    std::fs::File::open(file)?
        .take(MAX_PLAN as u64 + 1)
        .read_to_string(&mut src)?;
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
        Ok(toml::from_str(&src).unwrap_or_else(|e| {
            let span = e.span().unwrap_or_default();
            invalid([span.start, span.end], e.message().into())
        }))
    } else {
        Ok(serde_json::from_str(&src).unwrap_or_else(|e| {
            let offset = src
                .split_inclusive('\n')
                .take(e.line().saturating_sub(1))
                .map(str::len)
                .sum::<usize>()
                + e.column().saturating_sub(1);
            invalid([offset, offset + 1], e.to_string())
        }))
    }
}
pub fn plan(action: Action) -> Result<()> {
    let input = match &action {
        Action::Check(i) | Action::Explain(i) | Action::Run { input: i, .. } => i,
    };
    let checked = clio_cel::check(load(&input.file)?).unwrap_or_else(|e| fail(&e));
    match action {
        Action::Check(_) => println!("{}", json!({"ok":true,"diagnostics":checked.logical.lints})),
        Action::Explain(_) => println!("{}", serde_json::to_string(&checked)?),
        Action::Run { dir, .. } => {
            let result =
                clio_fs::compute::optimized_scan(&dir, &checked).unwrap_or_else(|e| unavailable(e));
            serde_json::to_writer(std::io::stdout().lock(), &result)?;
            println!();
            std::process::exit(result.coverage.exit_code())
        }
    }
    Ok(())
}

#[derive(Default)]
struct Field {
    types: BTreeMap<&'static str, u64>,
    distinct: BTreeSet<u64>,
    top: BTreeMap<String, u64>,
    omit: bool,
}
impl Field {
    fn add(&mut self, ty: &'static str, value: &Value, structural: bool) {
        *self.types.entry(ty).or_default() += 1;
        if self.distinct.len() <= 128 {
            let mut h = DefaultHasher::new();
            value.hash(&mut h);
            self.distinct.insert(h.finish());
        }
        if structural && !self.omit {
            let s = value.as_str().unwrap();
            if s.len() > 128
                || s.chars().any(char::is_control)
                || (self.top.len() >= 32 && !self.top.contains_key(s))
            {
                self.top.clear();
                self.omit = true;
            } else {
                *self.top.entry(s.to_owned()).or_default() += 1;
            }
        }
    }
}
pub fn schema(dir: &Path) -> ! {
    let mut fields = BTreeMap::<String, Field>::new();
    let mut total = 0_u64;
    let mut capped = false;
    let mut reasons = clio_fs::compute::visit_rows(dir, |row, event| {
        total += 1;
        for (name, text) in [
            ("service", Some(row.service.as_str())),
            ("level", Some(row.level.as_str())),
            ("event_name", event),
            ("trace_id", row.trace_id.as_deref()),
            ("msg", Some(row.msg.as_str())),
        ] {
            if let Some(s) = text {
                fields.entry(name.into()).or_default().add(
                    "string",
                    &Value::from(s),
                    matches!(name, "service" | "level" | "event_name"),
                );
            }
        }
        fields
            .entry("ts_ms".into())
            .or_default()
            .add("int", &row.ts_ms.into(), false);
        for (k, v) in &row.fields {
            if k.len() > 256 || k.is_empty() {
                capped = true;
                continue;
            }
            let path = format!("attributes.{k}");
            if fields.len() >= 512 && !fields.contains_key(&path) {
                capped = true;
                continue;
            }
            let ty = match v {
                Value::Null => "null",
                Value::Bool(_) => "bool",
                Value::String(_) => "string",
                Value::Number(n) if n.is_i64() => "int",
                Value::Number(n) if n.is_f64() => "double",
                Value::Number(_) => "uint",
                Value::Object(_) => "object",
                Value::Array(_) => "array",
            };
            fields.entry(path).or_default().add(ty, v, false);
        }
    })
    .unwrap_or_else(|e| unavailable(e));
    if capped {
        reasons.push("field catalog limit reached".into());
    }
    let coverage = if reasons.is_empty() {
        Coverage::Complete
    } else {
        Coverage::Partial
    };
    let mut observed = BTreeMap::new();
    let mut suggestions = BTreeMap::new();
    for (path, f) in fields {
        let mut info = json!({"types":f.types,"missing":total-f.types.values().sum::<u64>(),"cardinality":f.distinct.len().min(128),"capped":f.distinct.len()>128});
        if let Some((ty, _)) = f
            .types
            .iter()
            .filter(|(k, _)| matches!(**k, "int" | "double" | "string" | "bool"))
            .max_by_key(|(_, n)| *n)
            && suggestions.len() < 64
        {
            suggestions.insert(
                format!("field_{}", suggestions.len()),
                json!({"attr":path,"type":ty}),
            );
        }
        if !f.top.is_empty() {
            let mut top: Vec<_> = f.top.into_iter().collect();
            top.sort_by_key(|v| std::cmp::Reverse(v.1));
            top.truncate(5);
            info["top"] = json!(top);
        }
        observed.insert(path, info);
    }
    println!(
        "{}",
        json!({"records":total,"paths":observed,"fields":suggestions,"coverage":coverage,"reasons":reasons,"sources_tried":["log_fs"]})
    );
    std::process::exit(coverage.exit_code())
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
    let report = clio_server::check_config_file(&config);
    println!("{}", serde_json::to_string(&report).unwrap());
    if !report.ok {
        std::process::exit(2)
    }
}

#[derive(Args)]
pub struct Replay {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    rule: String,
    /// Epoch milliseconds, RFC 3339 or a duration before --until.
    #[arg(long)]
    since: String,
    #[arg(long)]
    until: Option<u64>,
    #[arg(long,default_value="recompute",value_parser=["recompute"])]
    mode: String,
    #[arg(long)]
    json: bool,
}

pub fn replay(args: &Replay) -> Result<()> {
    use clio_compute::{EvalContext, Signal};
    let end = args.until.unwrap_or_else(clio_fs::now_epoch_ms);
    let start = if let Ok(t) = args.since.parse::<u64>() {
        t
    } else if let Some(t) = clio_core::parse_rfc3339_ms(&args.since) {
        t
    } else {
        end.saturating_sub(super::parse_duration_ms(&args.since)?)
    };
    // Recompute is an offline reader. No sink initialization or secret file access.
    let mut cfg: clio_server::ClioConfig = toml::from_str(&std::fs::read_to_string(&args.config)?)
        .map_err(|_| anyhow::anyhow!("invalid configuration, run clio rule check"))?;
    cfg.compute.rules.retain(|r| r.id == args.rule);
    let [rule] = cfg.compute.rules.as_slice() else {
        fail(&Diagnostic {
            code: "RULE_ID",
            path: "rule".into(),
            span: [0, 0],
            suggestion: "choose one configured rule id".into(),
        })
    };
    let mut engine = clio_cel::live(&cfg.compute, start).unwrap_or_else(|d| fail(&d));
    if start >= end || end > u64::MAX / 1_000_000 || (end - start) / rule.step_ms > 1_000_000 {
        fail(&Diagnostic {
            code: "RULE_RANGE",
            path: "since".into(),
            span: [0, args.since.len()],
            suggestion: "use a positive range of at most 1000000 steps".into(),
        })
    }
    let root = &cfg.storage.data_dir;
    let signal = rule.input;
    let source = match signal {
        Signal::Log => "logs",
        Signal::Span => "traces",
        Signal::Metric => "metrics",
    };
    if !clio_fs::fs_security::validate_dir_read_only(&root.join(source)).unwrap_or(false) {
        println!(
            "{}",
            json!({"mode":args.mode,"rule":rule.id,"coverage":Coverage::Unavailable,"sources_tried":[source],"reasons":["missing or inaccessible signal directory"],"transitions":[]})
        );
        std::process::exit(1);
    }
    let mut limits =
        vec!["recompute uses retained inputs, excludes original queue loss and delivery history"];
    if signal == Signal::Span {
        if cfg.signals.traces.retain_if.is_some() {
            limits.push(
                "pre-storage retain_if discarded spans and their attributes cannot be replayed",
            );
        }
        if cfg.signals.traces.mode != clio_server::TraceMode::Full {
            limits.push("span attributes omitted by trace retention cannot be reconstructed");
        }
    }
    let mut reasons = vec![];
    let mut transitions = vec![];
    let mut intervals = vec![];
    let mut bytes = 0;
    let mut advance = |engine: &mut clio_compute::Live, t| {
        let out = engine.advance(t);
        bytes += out.transitions.len() * 512
            + out
                .intervals
                .iter()
                .map(|m| 256 + 256 * m.points.len())
                .sum::<usize>();
        if bytes > 8 << 20 {
            unavailable("replay output exceeds 8 MiB, narrow --since")
        }
        transitions.extend(out.transitions);
        intervals.extend(out.intervals);
    };
    if signal == Signal::Metric {
        limits.push("OTLP intervals use retained minute deltas and latest gauges, original arrival order unavailable");
        for minute in start / 60000 + 1..=end / 60000 {
            let t = minute * 60000;
            if !clio_fs::metric_minute(root, t, |row, name, kind| {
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
    } else {
        let mut rows = vec![];
        let mut budget = 16_usize << 20;
        let mut paths = vec![];
        for entry in root
            .join(source)
            .read_dir()
            .unwrap_or_else(|e| unavailable(e))
        {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                paths.push(entry.path());
            }
            if paths.len() > 4096 {
                unavailable("too many streams")
            }
        }
        paths.sort();
        for dir in paths {
            let issues = clio_fs::compute::visit_history(&dir, start, |row, event, received| {
                if received < start
                    || received >= end
                    || rule.service.as_ref().is_some_and(|s| s != &row.service)
                {
                    return;
                }
                let cost = 512 + serde_json::to_vec(row).unwrap().len() * 4;
                budget = budget
                    .checked_sub(cost)
                    .unwrap_or_else(|| unavailable("replay sort budget exceeded, narrow --since"));
                rows.push((received, row.clone(), event.map(str::to_owned)));
            })
            .unwrap_or_else(|e| unavailable(e));
            reasons.extend(issues);
        }
        if !reasons.is_empty() {
            engine.gap(signal, end);
        }
        rows.sort_by_key(|(t, row, _)| (*t, row.ts_ms));
        let mut clock = start;
        for (received, row, event) in rows {
            while received - clock > rule.step_ms * 1024 {
                clock += rule.step_ms * 1024;
                advance(&mut engine, clock);
            }
            advance(&mut engine, received);
            clock = received;
            engine.push(
                signal,
                EvalContext {
                    event_time: row.ts_ms,
                    receive_time: received,
                    evaluation_time: received,
                },
                &row,
                event.as_deref(),
                None,
            );
        }
        while end - clock > rule.step_ms * 1024 {
            clock += rule.step_ms * 1024;
            advance(&mut engine, clock);
        }
    }
    advance(&mut engine, end);
    let health = engine.health(&rule.id).unwrap();
    if health.warming {
        reasons.push("warming".into());
    }
    if health.gaps > 0 {
        reasons.push("incomplete or late evidence".into());
    }
    if health.overflow > 0 {
        reasons.push("group overflow".into());
    }
    if !health.complete() && reasons.is_empty() {
        reasons.push("unknown decision input".into());
    }
    let coverage = if reasons.is_empty() {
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
        json!({"mode":args.mode,"rule":rule.id,"coverage":coverage,"reasons":reasons,"population":health.population,"quality":quality,"health":health,"sources_tried":[source],"limitations":limits,"transitions":transitions,"intervals":intervals})
    );
    std::process::exit(coverage.exit_code())
}
