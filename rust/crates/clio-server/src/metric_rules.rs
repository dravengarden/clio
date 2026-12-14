//! Shared admission and clock driver for serve and offline metric replay.
use clio_compute::{
    ComputeConfig, Decisions, Diagnostic, EvalContext, Live, Pacer, Signal, Type,
    metric::{Checked, Element, Grid, Shape},
};
use clio_core::Coverage;
use clio_fs::raw::metric_snapshot;
use std::{collections::BTreeSet, path::Path};

pub struct Query {
    id: String,
    step: u64,
    lag: u64,
    plan: Checked,
    expected: Option<(String, Vec<String>)>,
    restarts: Vec<(u64, u64)>,
}

pub fn compile(cfg: &ComputeConfig, start: u64) -> Result<(Live, Vec<Query>), Diagnostic> {
    let invalid = |path: &str, why: &str| Diagnostic {
        code: "RULE_INVALID",
        path: path.into(),
        span: [0, 0],
        suggestion: why.into(),
    };
    if !cfg.rules.iter().any(clio_compute::RuleV1::raw_metric) {
        return clio_cel::live(cfg, start).map(|live| (live, vec![]));
    }
    let mut ids = BTreeSet::new();
    if cfg.rules.len() > 256
        || cfg.rules.iter().any(|r| !ids.insert(&r.id))
        || cfg.max_memory_bytes > clio_compute::MAX_STATE
    {
        return Err(invalid(
            "rules",
            "use unique ids and at most 256 rules within the global memory limit",
        ));
    }
    let mut rows = cfg.clone();
    rows.rules.retain(|r| !r.raw_metric());
    let mut queries = vec![];
    let mut decisions = vec![];
    let mut remaining = cfg.max_memory_bytes.min(
        cfg.limits
            .resolve()
            .map_err(|e| invalid("limits", &e))?
            .max_memory_bytes,
    );
    let slug = |s: &str, n: usize| {
        !s.is_empty()
            && s.len() <= n
            && !s.contains("..")
            && s.as_bytes()[0].is_ascii_alphanumeric()
            && s.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(b, b'.' | b'-' | b'_')
                    || n == 128 && b == b':'
            })
    };
    for (i, r) in cfg.rules.iter().enumerate().filter(|(_, r)| r.raw_metric()) {
        let path = format!("rules[{i}]");
        if r.input != Signal::Metric
            || r.version != 1
            || r.profile != "cel-v1"
            || !slug(&r.id, 64)
            || r.episode_key.as_ref().is_some_and(|k| !slug(k, 128))
            || r.actions.len() > 16
            || r.actions.iter().any(|a| a.is_empty() || a.len() > 128)
            || r.metric_name.is_some()
            || r.temporality.is_some()
            || r.service.is_some()
            || r.emit_metric.is_some()
            || r.select.is_some()
            || r.track.is_some()
            || !r.fields.is_empty()
            || !r.windows.is_empty()
            || !r.reduce.is_empty()
            || !(100..=86_400_000).contains(&r.step_ms)
            || r.lateness_ms > 86_400_000
        {
            return Err(invalid(
                &path,
                "use a v1 metric rule with a slug id, step 100..86400000 ms, at most one day of lateness and no row inputs or outputs",
            ));
        }
        if r.group_by
            .as_ref()
            .is_some_and(|k| k.is_empty() || k.len() > 128)
            || r.expected_keys.len() > r.max_groups
            || r.expected_keys
                .iter()
                .any(|k| k.is_empty() || k.len() > 128)
            || r.missing_for.is_some() == r.expected_keys.is_empty()
            || r.missing_for
                .is_some_and(|ms| ms == 0 || r.group_by.is_none())
        {
            return Err(invalid(
                &path,
                "use a label group_by and bounded expected_keys with positive missing_for",
            ));
        }
        let size = serde_json::to_vec(r).unwrap().len();
        let charge = 65536 + size * 8 + r.max_groups.min(65536) * 2048;
        if size > clio_compute::MAX_PLAN
            || !(1..=4096).contains(&r.max_groups)
            || charge > r.memory_bytes
            || r.memory_bytes > clio_compute::MAX_STATE
        {
            return Err(invalid(
                &path,
                "reduce metric rule size or max_groups to fit the rule budget",
            ));
        }
        remaining = remaining
            .checked_sub(charge)
            .ok_or_else(|| invalid(&path, "reduce metric state to fit the compute budget"))?;
        let mut plan = match (&r.metric_query, &r.metric_plan) {
            (Some(expr), None) => clio_promql::compile(expr),
            (None, Some(p)) => p.clone().check(),
            _ => {
                return Err(invalid(
                    &path,
                    "choose exactly one metric_query or metric_plan",
                ));
            }
        }
        .map_err(|e| Diagnostic {
            code: e.code,
            path: path.clone(),
            span: e.span,
            suggestion: e.suggestion.into(),
        })?;
        let ty = plan.types.last().unwrap();
        if ty.shape == Shape::RangeVector
            || matches!(ty.element, Element::Histogram(_))
            || !plan.plan.nodes.iter().any(|n| n.op == "select")
        {
            return Err(invalid(
                &path,
                "return one numeric value per label set from a metric selector",
            ));
        }
        let mut symbols = clio_cel::Symbols::from([("value".into(), (0, Type::Double))]);
        if r.missing_for.is_some() {
            symbols.insert("missing".into(), (1, Type::Bool));
        }
        let boolean = |src: &str| {
            let (p, _) = clio_cel::compile(src, &path, &symbols, &clio_cel::Symbols::new())?;
            if p.ty != Type::Bool {
                return Err(invalid(
                    &path,
                    "use a boolean expression over value or missing",
                ));
            }
            Ok(p)
        };
        decisions.push((
            r.clone(),
            boolean(&r.when)?,
            r.clear_when.as_deref().map(boolean).transpose()?,
        ));
        plan.plan.limits.max_intermediate_bytes = plan
            .plan
            .limits
            .max_intermediate_bytes
            .min((r.memory_bytes - charge) as u64);
        queries.push(Query {
            id: r.id.clone(),
            step: r.step_ms,
            lag: r.lateness_ms,
            plan,
            expected: r.group_by.clone().map(|key| (key, r.expected_keys.clone())),
            restarts: vec![],
        });
    }
    // Queries execute serially. Reserve one shared scratch area in addition
    // to all resident episode histories and the row engine.
    rows.max_memory_bytes = remaining / 2;
    let mut live = clio_cel::live(&rows, start)?;
    for q in &mut queries {
        q.plan.plan.limits.max_intermediate_bytes = q
            .plan
            .plan
            .limits
            .max_intermediate_bytes
            .min((remaining / 2) as u64);
    }
    for (r, when, clear) in decisions {
        live.install_metric(cfg, r, when, clear, start);
    }
    Ok((live, queries))
}

pub struct Evidence {
    pub coverage: Coverage,
    pub reasons: BTreeSet<String>,
    pub ticks: u64,
}
impl Query {
    pub fn set_restarts(&mut self, windows: Vec<(u64, u64)>) {
        self.restarts = windows;
    }

    /// Pin once for the complete recompute interval. Build each event-time
    /// view from the visible receive prefix, retaining commit order for ties.
    pub fn advance(
        &self,
        root: &Path,
        live: &mut Live,
        now: u64,
        pace: &Pacer,
        out: &mut Decisions,
    ) -> Evidence {
        let mut result = Evidence {
            coverage: Coverage::Complete,
            reasons: BTreeSet::new(),
            ticks: 0,
        };
        let end = now.saturating_sub(self.lag) / self.step * self.step;
        let first = live
            .metric_watermark(&self.id)
            .unwrap()
            .saturating_add(self.step);
        if first > end {
            return result;
        }
        let grid = Grid {
            from_ms: first,
            to_ms: end,
            step_ms: self.step,
        };
        let mut snap = match metric_snapshot(root, &self.plan, grid, pace, false) {
            Ok((snap, _)) if snap.coverage != Coverage::Unavailable => snap,
            other => {
                live.metric_gap(&self.id, end);
                let (coverage, reason) = match other {
                    Err(e) => (Coverage::Partial, e.code),
                    Ok(_) => (Coverage::Unavailable, "raw_unavailable"),
                };
                result.coverage = coverage;
                result.reasons.insert(reason.into());
                return result;
            }
        };
        snap.records
            .sort_unstable_by_key(|r| (r.sample.received_ns, r.sequence));
        let mut restarts = self.restarts.iter().peekable();
        let mut visible = 0;
        let mut events = std::collections::BTreeMap::new();
        let horizon = self.plan.lookbehind();
        for t in (first..=end).step_by(self.step as usize) {
            if !pace.batch(0) {
                live.metric_gap(&self.id, end);
                result.coverage = Coverage::Partial;
                result.reasons.insert(clio_compute::EXHAUSTED.into());
                break;
            }
            result.ticks += 1;
            let at = t + self.lag;
            // A restored live engine skips watermarks through restart and
            // freezes any pending/clearing timer even for sub-step outages.
            while let Some(&&(last, restart)) = restarts.peek() {
                if last >= at {
                    break;
                }
                result.coverage = result.coverage.max(Coverage::Partial);
                result.reasons.insert("metric evaluator restart".into());
                live.metric_gap(
                    &self.id,
                    restart.saturating_sub(self.lag) / self.step * self.step,
                );
                restarts.next();
            }
            if live.metric_watermark(&self.id).is_some_and(|w| w >= t) {
                continue;
            }
            while let Some(r) = snap.records.get(visible) {
                let ctx = EvalContext {
                    event_time: r.sample.event_ns / 1_000_000,
                    receive_time: r.sample.received_ns.div_ceil(1_000_000),
                    evaluation_time: at,
                };
                if ctx.receive_time > ctx.evaluation_time {
                    break;
                }
                events.insert((r.sample.event_ns, r.sequence), &r.sample);
                visible += 1;
            }
            let mut data = snap.evidence();
            let range = (t.saturating_sub(horizon) * 1_000_000, 0)..=(t * 1_000_000, u64::MAX);
            let rows = events.range(range).map(|(_, s)| (*s).clone());
            let output = data.load(&self.plan, rows, pace).and_then(|_| {
                self.plan.run(
                    Grid {
                        from_ms: t,
                        to_ms: t,
                        ..grid
                    },
                    &data,
                    pace,
                )
            });
            match output {
                Ok(mut output) => {
                    result.coverage = result.coverage.max(output.coverage);
                    result.reasons.extend(output.reasons);
                    if output.coverage != Coverage::Complete || output.steps.is_empty() {
                        live.metric_gap(&self.id, t);
                    } else if self.expected.as_ref().is_some_and(|(label, keys)| {
                        keys.iter().any(|key| {
                            !output.steps[0]
                                .rows
                                .iter()
                                .any(|row| row.labels.get(label) == Some(key))
                                && !data.proves_membership(
                                    (label == "target_id").then_some(key.as_str()),
                                )
                        })
                    }) {
                        live.metric_gap(&self.id, t);
                        result.coverage = result.coverage.max(Coverage::Unverified);
                        result.reasons.insert("absence_unverified".into());
                    } else if let Err(reason) =
                        live.metric_step(&self.id, output.steps.pop().unwrap(), horizon, out)
                    {
                        result.coverage = Coverage::Partial;
                        result.reasons.insert(reason.into());
                    }
                }
                Err(e) => {
                    live.metric_gap(&self.id, t);
                    result.coverage = Coverage::Partial;
                    result.reasons.insert(e.code.into());
                }
            }
        }
        result
    }
}
