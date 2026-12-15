use crate::{Symbols, compile};
use clio_compute::{
    CheckedLogicalPlan, Diagnostic, MAX_PLAN, MAX_STATE, MAX_TEXT, Op, PhysicalPlan, PlanV1,
    Policy, Scalar, Type,
};
use std::collections::BTreeMap;

fn error(path: &str, hint: &str) -> Diagnostic {
    Diagnostic {
        code: "PLAN_INVALID",
        path: path.into(),
        span: [0, path.len()],
        suggestion: hint.into(),
    }
}
fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && !s.as_bytes()[0].is_ascii_digit()
        && s.bytes().all(|c| c == b'_' || c.is_ascii_alphanumeric())
        && !matches!(
            s,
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
}
pub fn check(plan: PlanV1) -> Result<PhysicalPlan, Diagnostic> {
    if let Some(spec) = &plan.burn_rate {
        spec.validate(&plan.windows, &plan.reduce)
            .map_err(|e| error("burn_rate", e))?;
    }
    if plan.version != 1 || plan.profile != "cel-v1" {
        return Err(error("version", "set version to 1 and profile to cel-v1"));
    }
    if plan.fields.len() > 64
        || plan.reduce.is_empty()
        || plan.reduce.len() > 32
        || plan.post.len() > 16
        || plan.windows.len() > 8
        || plan.group_by.len() > 4
        || !(1..=4096).contains(&plan.max_groups)
        || serde_json::to_vec(&plan).map_or(true, |v| v.len() > MAX_PLAN * 2)
    {
        return Err(error(
            "plan",
            "use up to 64 fields, 1–32 reducers, 16 post expressions, 8 windows, 4 keys and 1–4096 groups",
        ));
    }
    for k in plan
        .fields
        .keys()
        .chain(plan.reduce.keys())
        .chain(plan.post.keys())
        .chain(plan.windows.keys())
    {
        if !identifier(k) {
            return Err(error(
                k,
                "use a non-reserved ASCII identifier of up to 64 characters",
            ));
        }
    }
    let mut symbols = Symbols::new();
    let mut attrs = Symbols::new();
    for (i, (name, b)) in plan.fields.iter().enumerate() {
        let path = format!("fields.{name}");
        let slot = (i as u16, b.ty);
        if let Some(k) = b
            .attr
            .strip_prefix("attributes.")
            .filter(|k| !k.is_empty() && k.len() <= 256)
        {
            if attrs.insert(k.into(), slot).is_some() {
                return Err(error(&path, "bind each attribute once"));
            }
        } else if !matches!(
            (b.attr.as_str(), b.ty),
            ("ts_ms", Type::Int)
                | (
                    "level" | "service" | "msg" | "trace_id" | "event_name",
                    Type::String
                )
        ) {
            return Err(error(
                &path,
                "use attributes.<key>, ts_ms (int) or a structural string field",
            ));
        }
        if (matches!(b.missing, Policy::Default)
            || matches!(b.invalid, Policy::Default)
            || b.default.is_some())
            && b.default
                .as_ref()
                .is_none_or(|v| Scalar::from_json(v).typed(b.ty) == Scalar::Invalid)
        {
            return Err(error(&path, "provide a default matching the binding type"));
        }
        symbols.insert(name.clone(), slot);
    }
    if plan.populations.len() > 8
        || (!plan.populations.is_empty() && !plan.windows.is_empty())
        || (!plan.populations.is_empty() && plan.populations.len() * plan.reduce.len() > 32)
    {
        return Err(error(
            "populations",
            "use up to eight cohorts and 32 combined columns, or aligned windows",
        ));
    }
    let mut ranges = BTreeMap::new();
    if plan.windows.is_empty() {
        if plan.populations.is_empty() {
            ranges.insert("all".into(), (0, u64::MAX));
        }
        for k in plan.populations.keys() {
            if !identifier(k) {
                return Err(error(k, "choose a population identifier"));
            }
            ranges.insert(k.clone(), (0, u64::MAX));
        }
    }
    for (name, w) in &plan.windows {
        let Some(t) = plan
            .evaluation_ms
            .filter(|_| w.width_ms > 0)
            .and_then(|t| t.checked_sub(w.offset_ms))
        else {
            return Err(error(
                name,
                "set evaluation_ms and positive width_ms with a valid offset_ms",
            ));
        };
        let end = if plan.burn_rate.is_some() {
            if t < w.width_ms {
                return Err(error(name, "burn windows require a full history"));
            }
            t
        } else {
            t - t % w.width_ms
        };
        if end == 0 {
            return Err(error(
                name,
                "choose an evaluation time after the first aligned window",
            ));
        }
        ranges.insert(name.clone(), (end - w.width_ms, end - 1));
    }
    let keys = plan
        .group_by
        .iter()
        .map(|n| {
            symbols
                .get(n)
                .map(|v| v.0)
                .ok_or_else(|| error(n, "group by a declared field"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut lints = vec![];
    let mut work = 0;
    let mut build = |expr: &str, path: &str, vars: &Symbols, map: &Symbols| {
        let (prog, warnings) = compile(expr, path, vars, map)?;
        lints.extend(warnings);
        work += prog.code.len();
        Ok::<_, Diagnostic>(prog)
    };
    let predicate = plan
        .select
        .as_ref()
        .map(|s| build(s, "select", &symbols, &attrs))
        .transpose()?;
    if predicate.as_ref().is_some_and(|p| p.ty != Type::Bool) {
        return Err(error("select", "use a boolean predicate"));
    }
    let mut boolean = |expr: &str, path: &str| {
        let p = build(expr, path, &symbols, &attrs)?;
        if p.ty != Type::Bool {
            return Err(error(path, "use a boolean predicate"));
        }
        Ok(p)
    };
    let populations = plan
        .populations
        .iter()
        .map(|(k, v)| boolean(v, k))
        .collect::<Result<Vec<_>, _>>()?;
    let mut track_bytes = 0;
    let track = if let Some(s) = &plan.track {
        use clio_compute::Pattern;
        let Some(&(key, Type::String)) = symbols.get(&s.key) else {
            return Err(error("track.key", "use a string field"));
        };
        if symbols.len() >= 64
            || symbols.contains_key("elapsed_ms")
            || !(1..=4096).contains(&s.max_keys)
            || !(1..=604_800_000).contains(&s.ttl_ms)
            || match s.pattern {
                Pattern::Consecutive => {
                    s.count.unwrap_or(0) == 0 || s.end.is_some() || s.duration_ms.is_some()
                }
                Pattern::Sequence => {
                    s.end.is_none() || s.count.is_some() || s.duration_ms.is_some()
                }
                Pattern::Without => {
                    s.end.is_none()
                        || s.count.is_some()
                        || !(1..=s.ttl_ms).contains(&s.duration_ms.unwrap_or(0))
                        || plan.evaluation_ms.is_none()
                }
            }
        {
            return Err(error(
                "track",
                "reserve elapsed_ms, set 1..4096 keys, positive ttl_ms up to 7d and pattern-specific count or end (without needs duration_ms <= ttl and evaluation_ms)",
            ));
        }
        track_bytes = s.charge(symbols.len());
        let a = clio_compute::Automaton {
            key: key as usize,
            spec: s.clone(),
            start: boolean(&s.start, "track.start")?,
            end: s
                .end
                .as_deref()
                .map(|e| boolean(e, "track.end"))
                .transpose()?,
        };
        symbols.insert("elapsed_ms".into(), (symbols.len() as u16, Type::Int));
        Some(a)
    } else {
        None
    };
    let mut reductions = vec![];
    let mut outputs = BTreeMap::new();
    let mut aggregates = Symbols::new();
    let mut per_window = 1024;
    for (i, (name, r)) in plan.reduce.iter().enumerate() {
        let path = format!("reduce.{name}");
        let prog = r
            .expr
            .as_ref()
            .map(|s| build(s, &path, &symbols, &attrs))
            .transpose()?;
        let ty = match (r.op, prog.as_ref().map(|p| p.ty)) {
            (Op::Count, None) | (Op::CountIf, Some(Type::Bool)) => Type::Int,
            (Op::Sum | Op::Histogram, Some(t @ (Type::Int | Type::Double)))
            | (Op::Min | Op::Max | Op::First | Op::Last, Some(t)) => t,
            _ => {
                return Err(error(
                    &path,
                    "omit expr for count, use bool for count_if, numbers for sum/histogram and scalars otherwise",
                ));
            }
        };
        if r.op == Op::Histogram {
            if r.bounds.is_empty()
                || r.bounds.len() > 64
                || r.bounds.iter().any(|n| !n.is_finite())
                || r.bounds.windows(2).any(|w| w[0] >= w[1])
            {
                return Err(error(
                    &path,
                    "provide 1–64 increasing finite histogram bounds",
                ));
            }
        } else {
            if !r.bounds.is_empty() {
                return Err(error(&path, "bounds apply only to histograms"));
            }
            aggregates.insert(name.clone(), (i as u16, ty));
            outputs.insert(name.clone(), ty);
        }
        per_window += 1536
            + 96 * r.bounds.len()
            + if matches!(ty, Type::String | Type::Bytes) {
                MAX_TEXT
            } else {
                0
            };
        reductions.push(prog);
    }
    if ranges.len() * plan.reduce.len() <= 32 && ranges.len() > 1 {
        for (i, w) in ranges.keys().enumerate() {
            for (j, k) in plan.reduce.keys().enumerate() {
                if let Some(&ty) = outputs.get(k) {
                    let name = format!("{w}_{k}");
                    aggregates
                        .entry(name)
                        .or_insert(((plan.reduce.len() * (i + 1) + j) as u16, ty));
                }
            }
        }
    }
    let mut post = vec![];
    for (name, s) in &plan.post {
        if plan.reduce.contains_key(name) {
            return Err(error(name, "choose a unique output name"));
        }
        let prog = build(s, &format!("post.{name}"), &aggregates, &Symbols::new())?;
        outputs.insert(name.clone(), prog.ty);
        post.push(prog);
    }
    // Reserve workspace for the projection cache, registers and compiler constants.
    // Include one overflow group and one temporary merge group.
    let state_bytes = track_bytes
        + (4 << 20)
        + (if keys.is_empty() {
            1
        } else {
            plan.max_groups + 2
        }) * (512
            + keys.len() * (MAX_TEXT + 64)
            + ranges.len() * (per_window + 2560 * post.len()));
    if work > 1024 || state_bytes > plan.memory_bytes || plan.memory_bytes > MAX_STATE {
        return Err(error(
            "memory_bytes",
            "reduce groups, windows, expression work (1024 instructions) or buckets to fit the 32 MiB budget",
        ));
    }
    if track.is_some() {
        symbols.remove("elapsed_ms");
    }
    let slots = symbols.into_iter().map(|(k, (i, _))| (k, i)).collect();
    Ok(PhysicalPlan {
        logical: CheckedLogicalPlan {
            plan,
            slots,
            outputs,
            ranges,
            state_bytes,
            lints,
        },
        predicate,
        track,
        populations,
        keys,
        reductions,
        post,
    })
}

use clio_compute::{CompiledRule, ComputeConfig, Live, Program, Retention, RuleV1, Signal};

pub fn retention(spec: &Retention) -> Result<Program, Diagnostic> {
    let mut plan: PlanV1 =
        serde_json::from_value(serde_json::json!({"version":1,"reduce":{"n":{"op":"count"}}}))
            .unwrap();
    plan.fields.clone_from(&spec.fields);
    plan.select = Some(spec.select.clone());
    Ok(check(plan)?.predicate.unwrap())
}

fn slug(s: &str, max: usize, colon: bool) -> bool {
    !s.is_empty()
        && s.len() <= max
        && !s.contains("..")
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.bytes().all(|c| {
            c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.') || (colon && c == b':')
        })
}

fn decision(rule: &RuleV1) -> Result<(CompiledRule, usize), Diagnostic> {
    if let Some(spec) = &rule.burn_rate {
        spec.validate(&rule.windows, &rule.reduce)
            .map_err(|e| error("burn_rate", e))?;
        if rule.when != "burn_rate" || rule.clear_when.is_some() || rule.missing_for.is_some() {
            return Err(error(
                "when",
                "use when = burn_rate without clear_when or missing_for",
            ));
        }
    }
    let step = rule.step_ms;
    if !slug(&rule.id, 64, false)
        || rule
            .episode_key
            .as_deref()
            .is_some_and(|k| !slug(k, 128, true))
        || rule.actions.len() > 16
        || rule.actions.iter().any(|s| s.is_empty() || s.len() > 128)
        || rule
            .service
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.len() > 128)
    {
        return Err(error(
            "id",
            "use ASCII slug identifiers (letters, digits, '.', '_', '-'; ':' allowed in episode_key) for id and episode_key, up to 16 named actions and a bounded service",
        ));
    }
    if !(100..=86_400_000).contains(&step)
        || rule.windows.is_empty()
        || rule.windows.len() > 8
        || rule.lateness_ms > 86_400_000
        || rule.windows.values().any(|w| {
            w.width_ms == 0
                || w.width_ms > 604_800_000
                || w.offset_ms > 604_800_000
                || w.width_ms % step != 0
                || w.offset_ms % step != 0
        })
    {
        return Err(error(
            "windows",
            "use 1–8 windows with widths and offsets aligned to step_ms (100..86400000), at most 7d per width/offset and 1d lateness",
        ));
    }
    if rule.input == Signal::Metric {
        if !step.is_multiple_of(60000)
            || rule
                .metric_name
                .as_ref()
                .is_none_or(|n| n.is_empty() || n.len() > 256)
            || rule.temporality.is_none()
        {
            return Err(error(
                "metric_name",
                "set metric_name and temporality (delta or gauge), align step_ms to whole minutes",
            ));
        }
    } else if rule.metric_name.is_some() || rule.temporality.is_some() {
        return Err(error(
            "input",
            "only metric inputs take metric_name and temporality",
        ));
    }
    if rule.emit_metric.is_some() && step < 10000 {
        return Err(error(
            "step_ms",
            "materialized intervals require at least 10000 ms",
        ));
    }
    if rule
        .group_by
        .as_ref()
        .is_some_and(|k| rule.fields.get(k).is_none_or(|b| b.ty != Type::String))
        || rule.expected_keys.len() > rule.max_groups
        || rule
            .expected_keys
            .iter()
            .any(|k| k.is_empty() || k.len() > 128)
        || rule.missing_for.is_some() == rule.expected_keys.is_empty()
        || rule
            .missing_for
            .is_some_and(|ms| ms == 0 || rule.group_by.is_none())
    {
        return Err(error(
            "expected_keys",
            "use a string group_by and up to max_groups expected keys (128 bytes each) with positive missing_for",
        ));
    }
    let base = check(PlanV1 {
        burn_rate: None,
        version: rule.version,
        profile: rule.profile.clone(),
        fields: rule.fields.clone(),
        select: rule.select.clone(),
        track: rule.track.clone(),
        populations: BTreeMap::new(),
        group_by: rule.group_by.iter().cloned().collect(),
        reduce: rule.reduce.clone(),
        windows: BTreeMap::new(),
        evaluation_ms: Some(0),
        post: BTreeMap::new(),
        max_groups: rule.max_groups,
        memory_bytes: MAX_STATE,
    })?;
    let mut symbols = Symbols::new();
    for w in rule.windows.keys() {
        if !identifier(w) {
            return Err(error("windows", "choose an ASCII window identifier"));
        }
        for name in rule.reduce.keys() {
            let Some(&ty @ (Type::Int | Type::Double)) = base.logical.outputs.get(name) else {
                return Err(error(
                    "reduce",
                    "live rules require numeric scalar reductions",
                ));
            };
            let key = format!("{w}_{name}");
            if symbols.insert(key, (symbols.len() as u16, ty)).is_some() {
                return Err(error("windows", "choose unambiguous window_reducer names"));
            }
        }
    }
    if rule.missing_for.is_some() {
        symbols.insert("missing".into(), (symbols.len() as u16, Type::Bool));
    }
    let build = |expr: &str, path: &str| {
        let (p, _) = compile(expr, path, &symbols, &Symbols::new())?;
        if if path == "emit_metric" {
            !matches!(p.ty, Type::Int | Type::Double)
        } else {
            p.ty != Type::Bool
        } {
            return Err(error(
                path,
                "use boolean decisions or numeric emit_metric over window_reducer variables",
            ));
        }
        Ok(p)
    };
    let when = build(
        if rule.burn_rate.is_some() {
            "false"
        } else {
            &rule.when
        },
        "when",
    )?;
    let clear = rule
        .clear_when
        .as_ref()
        .map(|s| build(s, "clear_when"))
        .transpose()?;
    let emit = rule
        .emit_metric
        .as_ref()
        .map(|s| build(s, "emit_metric"))
        .transpose()?;
    let buckets = (rule
        .windows
        .values()
        .map(|w| w.width_ms + w.offset_ms)
        .max()
        .unwrap()
        / step
        + rule.lateness_ms.div_ceil(step)
        + 2) as usize;
    let groups = if rule.group_by.is_some() {
        rule.max_groups + 1
    } else {
        1
    };
    let size = serde_json::to_vec(rule).unwrap().len();
    if buckets > 4096 || size > MAX_PLAN {
        return Err(error(
            "windows",
            "use at most 4096 buckets and 65536 bytes per rule",
        ));
    }
    let instructions = base
        .predicate
        .iter()
        .chain(base.reductions.iter().flatten())
        .chain([&when])
        .chain(clear.iter())
        .chain(emit.iter())
        .map(|p| p.code.len())
        .sum::<usize>();
    let charge = rule
        .track
        .as_ref()
        .map_or(0, |t| t.charge(rule.fields.len()))
        + 16384
        + instructions * 128
        + size * 8
        + rule.fields.len() * 2048
        + groups * (2048 + buckets * (384 + rule.reduce.len() * 512));
    if charge > rule.memory_bytes || rule.memory_bytes > MAX_STATE {
        return Err(error(
            "memory_bytes",
            "reduce max_groups, fields or window/step ratio (4096 buckets) to fit the per-rule budget",
        ));
    }
    Ok((
        CompiledRule {
            spec: rule.clone(),
            base,
            when,
            clear,
            emit,
            buckets,
        },
        charge,
    ))
}

pub fn live(config: &ComputeConfig, start: u64) -> Result<Live, Diagnostic> {
    let limits = config.limits.resolve().map_err(|e| error("limits", &e))?;
    let mut remaining = config.max_memory_bytes.min(limits.max_memory_bytes);
    if !(65536..=MAX_STATE).contains(&remaining) || config.rules.len() > 256 {
        return Err(error(
            "max_memory_bytes",
            "use 65536..33554432 bytes and at most 256 rules",
        ));
    }
    // Keep room for the post-admission queue and bounded tick outputs.
    remaining -= remaining / 4;
    let mut rules = vec![];
    let mut ids = std::collections::BTreeSet::new();
    for (i, r) in config.rules.iter().enumerate() {
        if !ids.insert(&r.id) {
            return Err(error("id", "choose a unique rule id"));
        }
        let (compiled, cost) = decision(r).map_err(|mut e| {
            e.path = format!("rules[{i}].{}", e.path);
            e.code = "RULE_INVALID";
            e
        })?;
        remaining = remaining.checked_sub(cost).ok_or_else(|| {
            error(
                "max_memory_bytes",
                "reduce rules, groups or buckets to fit global compute budget",
            )
        })?;
        rules.push(compiled);
    }
    Ok(Live::new(config, rules, start))
}
