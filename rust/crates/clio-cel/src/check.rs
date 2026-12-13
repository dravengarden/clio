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
    let mut ranges = BTreeMap::new();
    if plan.windows.is_empty() {
        ranges.insert("all".into(), (0, u64::MAX));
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
        let end = t - t % w.width_ms;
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
    let state_bytes = (4 << 20)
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
        keys,
        reductions,
        post,
    })
}
