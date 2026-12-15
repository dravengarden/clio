//! Event-time windows close at an injected evaluation watermark. Only the caller
//! reads a clock, performs I/O or delivers transitions.
use crate::{
    Binding, MAX_STATE, Op, PhysicalPlan, Policy, Population, Program, Reducer, Registers,
    RowSlots, Scalar as S, Window, budget, groups, profile, reduce::State,
};
use clio_core::{AlertSeverity, Row};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Signal {
    Log,
    Span,
    Metric,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Temporality {
    Delta,
    Gauge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retention {
    #[serde(default)]
    pub fields: BTreeMap<String, Binding>,
    pub select: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleV1 {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burn_rate: Option<crate::BurnRateSpec>,
    pub version: u8,
    #[serde(default = "profile")]
    pub profile: String,
    pub id: String,
    pub input: Signal,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metric_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metric_query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metric_plan: Option<crate::metric::MetricPlanV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temporality: Option<Temporality>,
    #[serde(default)]
    pub fields: BTreeMap<String, Binding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub select: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track: Option<crate::Track>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_by: Option<String>,
    #[serde(default)]
    pub reduce: BTreeMap<String, Reducer>,
    #[serde(default)]
    pub windows: BTreeMap<String, Window>,
    pub step_ms: u64,
    #[serde(default)]
    pub lateness_ms: u64,
    pub when: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clear_when: Option<String>,
    #[serde(default, rename = "for")]
    pub for_ms: u64,
    #[serde(default, rename = "clear_for")]
    pub clear_ms: u64,
    #[serde(default, rename = "cooldown")]
    pub cooldown_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub episode_key: Option<String>,
    #[serde(default)]
    pub expected_keys: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing_for: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emit_metric: Option<String>,
    #[serde(default)]
    pub actions: Vec<String>,
    #[serde(default = "severity")]
    pub severity: AlertSeverity,
    #[serde(default = "groups")]
    pub max_groups: usize,
    #[serde(default = "budget")]
    pub memory_bytes: usize,
}
impl RuleV1 {
    #[must_use]
    pub fn raw_metric(&self) -> bool {
        self.metric_query.is_some() || self.metric_plan.is_some()
    }
}

fn severity() -> AlertSeverity {
    AlertSeverity::Error
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputeConfig {
    #[serde(default, skip_serializing_if = "default_limits")]
    pub limits: crate::Limits,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub decision_journal: bool,
    #[serde(default = "budget")]
    pub max_memory_bytes: usize,
    #[serde(default)]
    pub rules: Vec<RuleV1>,
}
fn default_limits(l: &crate::Limits) -> bool {
    *l == crate::Limits::default()
}
impl Default for ComputeConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: MAX_STATE,
            limits: crate::Limits::default(),
            decision_journal: false,
            rules: vec![],
        }
    }
}

pub struct CompiledRule {
    pub spec: RuleV1,
    pub base: PhysicalPlan,
    pub when: Program,
    pub clear: Option<Program>,
    pub emit: Option<Program>,
    pub buckets: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct EvalContext {
    pub event_time: u64,
    pub receive_time: u64,
    pub evaluation_time: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Episode {
    #[default]
    Inactive,
    Pending(u64),
    Firing,
    ClearPending(u64),
    Resolved,
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct Timer {
    #[serde(default)]
    priority: Option<u8>,
    #[serde(default)]
    burn: bool,
    state: Episode,
    last_delivery: Option<u64>,
}
impl Timer {
    fn pause(&mut self, step: u64) {
        if let Episode::Pending(s) | Episode::ClearPending(s) = &mut self.state {
            *s = s.saturating_add(step);
        }
    }
    fn freeze(&mut self) {
        if self.burn {
            return;
        }
        match self.state {
            Episode::Pending(_) => self.state = Episode::Inactive,
            Episode::ClearPending(_) => self.state = Episode::Firing,
            _ => (),
        }
    }
    fn update(&mut self, r: &RuleV1, t: u64, breach: bool, clear: bool) -> Option<(bool, bool)> {
        let active = matches!(self.state, Episode::Firing | Episode::ClearPending(_));
        if active {
            if !clear {
                self.state = Episode::Firing;
                return None;
            }
            let since = if let Episode::ClearPending(s) = self.state {
                s
            } else {
                t
            };
            if t - since < r.clear_ms {
                self.state = Episode::ClearPending(since);
                return None;
            }
            self.state = Episode::Resolved;
        } else {
            if !breach {
                self.state = Episode::Inactive;
                return None;
            }
            let since = if let Episode::Pending(s) = self.state {
                s
            } else {
                t
            };
            if t - since < r.for_ms {
                self.state = Episode::Pending(since);
                return None;
            }
            self.state = Episode::Firing;
        }
        let deliver = self
            .last_delivery
            .is_none_or(|last| t - last >= r.cooldown_ms);
        if deliver {
            self.last_delivery = Some(t);
        }
        Some((!active, deliver))
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Transition {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<u8>,
    pub rule: String,
    pub episode_key: String,
    pub transition_id: String,
    pub evaluation_time: u64,
    pub evidence_from_ms: u64,
    pub evidence_to_ms: u64,
    pub firing: bool,
    pub deliver: bool,
}
#[derive(Debug, Serialize)]
pub struct Materialized {
    pub rule: String,
    pub end_ms: u64,
    pub complete: bool,
    pub points: Vec<(String, S)>,
}
#[derive(Default, Debug, Serialize)]
pub struct Decisions {
    pub transitions: Vec<Transition>,
    pub intervals: Vec<Materialized>,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Health {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burn_unknown: Option<String>,
    pub population: Population,
    pub missing: u64,
    pub invalid: u64,
    pub late: u64,
    pub future: u64,
    pub overflow: u64,
    #[serde(default)]
    pub track_loss: u64,
    pub gaps: u64,
    pub warming: bool,
}
impl Health {
    #[must_use]
    pub fn complete(&self) -> bool {
        !self.warming && self.population.unknown == 0 && self.overflow == 0 && self.gaps == 0
    }
}

#[derive(Serialize, Deserialize)]
struct Bucket {
    start: u64,
    latest: u64,
    values: Vec<State>,
}
#[derive(Default, Serialize, Deserialize)]
struct Group {
    ring: BTreeMap<u64, Bucket>,
    timers: Vec<Timer>,
    last_seen: Option<u64>,
}
#[derive(Default, Serialize, Deserialize)]
struct History {
    #[serde(default, skip)]
    tracker: crate::track::Tracker,
    groups: BTreeMap<String, Group>,
    overflow: Group,
    health: Health,
    clean_since: u64,
    #[serde(skip)]
    last_restart: Option<u64>,
    watermark: u64,
}
struct Decision {
    spec: RuleV1,
    when: Program,
    clear: Option<Program>,
    emit: Option<Program>,
    columns: Vec<usize>,
}
struct Family {
    track: Option<crate::Automaton>,
    fields: Vec<usize>,
    predicate: Option<usize>,
    key: Option<usize>,
    reducers: Vec<(Op, Option<usize>)>,
    decisions: Vec<Decision>,
    buckets: usize,
    history: History,
}
struct Field {
    fresh: bool,
    binding: Binding,
    value: Option<S>,
    missing: bool,
    invalid: bool,
}
struct Expression {
    program: Program,
    value: Option<S>,
}
#[derive(Default)]
struct Graph {
    fields: Vec<Field>,
    expressions: Vec<Expression>,
    families: Vec<Family>,
}
pub struct Live {
    graphs: [Graph; 3],
    regs: Registers,
    slots: RowSlots,
    hash: String,
    limit: usize,
}
fn finite(v: &S) -> bool {
    v.ty().is_some() && !matches!(v,S::Double(n) if !n.is_finite())
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
const SINGLE: &str = "";
fn project(row: &Row, event: Option<&str>, attr: &str, previous: Option<&S>) -> S {
    let text = |s: &str| match previous {
        Some(S::String(last) | S::Bytes(last)) if last.as_ref() == s => S::String(last.clone()),
        _ => S::text(s),
    };
    let json = |v: &serde_json::Value| v.as_str().map_or_else(|| S::from_json(v), text);
    match attr {
        "service" => text(&row.service),
        "level" => text(row.level.as_str()),
        "event_name" => event.map_or(S::Missing, text),
        "ts_ms" => i64::try_from(row.ts_ms).map_or(S::Invalid, S::Int),
        "trace_id" => row.trace_id.as_deref().map_or(S::Missing, text),
        "msg" => text(&row.msg),
        k if k.starts_with("attributes.otel.span.") => row
            .fields
            .get("otel.span")
            .and_then(|v| v.get(&k["attributes.otel.span.".len()..]))
            .map_or(S::Missing, json),
        k => row
            .fields
            .get(k.strip_prefix("attributes.").unwrap_or(k))
            .map_or(S::Missing, json),
    }
}
impl Field {
    fn get(&mut self, row: &Row, event: Option<&str>) -> S {
        if self.fresh
            && let Some(v) = &self.value
        {
            return v.clone();
        }
        let b = &self.binding;
        let mut v = project(row, event, &b.attr, self.value.as_ref());
        self.fresh = true;
        self.missing = v == S::Missing;
        if !self.missing {
            v = v.typed(b.ty);
        }
        self.invalid = v == S::Invalid;
        if self.missing || self.invalid {
            match if self.missing { b.missing } else { b.invalid } {
                Policy::Default => v = S::from_json(b.default.as_ref().unwrap()).typed(b.ty),
                Policy::Exclude => v = S::Excluded,
                Policy::Unknown => (),
            }
        }
        self.value = Some(v.clone());
        v
    }
}
impl Retention {
    #[must_use]
    pub fn matches(&self, p: &Program, row: &Row, event: Option<&str>) -> bool {
        let mut missing = 0;
        let slots = RowSlots(
            self.fields
                .values()
                .enumerate()
                .map(|(i, b)| {
                    let mut field = Field {
                        binding: b.clone(),
                        fresh: false,
                        value: None,
                        missing: false,
                        invalid: false,
                    };
                    let v = field.get(row, event);
                    if field.missing {
                        missing |= 1 << i;
                    }
                    v
                })
                .collect(),
        );
        p.eval_bound(&slots, &mut Registers::default(), missing) == S::Bool(true)
    }
}

enum Selection {
    Selected(u64),
    Excluded,
    Unknown,
}

#[derive(Clone, Copy)]
enum TimeError {
    Future,
    Late,
}

struct SelectedFields {
    event_time: u64,
    slots: RowSlots,
    missing_mask: u64,
}

enum ReplayKind {
    Gap(u64, TimeError),
    Unknown(u64),
    Matched(Box<SelectedFields>),
}

/// Single-rule replay buffers only changes that must happen in receive order.
pub struct ReplayInput {
    received: u64,
    kind: ReplayKind,
}

impl ReplayInput {
    #[must_use]
    pub fn sort_key(&self) -> (u64, u64) {
        let event_time = match &self.kind {
            ReplayKind::Gap(t, _) | ReplayKind::Unknown(t) => *t,
            ReplayKind::Matched(fields) => fields.event_time,
        };
        (self.received, event_time)
    }

    /// Include vector growth and stable sort scratch, plus projected scalar storage.
    #[must_use]
    pub fn sort_bytes(&self) -> usize {
        let entry = 3 * size_of::<Self>();
        let ReplayKind::Matched(fields) = &self.kind else {
            return entry;
        };
        entry
            + size_of::<SelectedFields>()
            + 32
            + fields
                .slots
                .0
                .iter()
                .map(|s| {
                    size_of::<S>()
                        + match s {
                            S::String(t) | S::Bytes(t) => 32 + t.len(),
                            _ => 0,
                        }
                })
                .sum::<usize>()
    }
}

impl Graph {
    fn reset_row(&mut self) {
        for field in &mut self.fields {
            field.fresh = false;
        }
        for expr in &mut self.expressions {
            expr.value = None;
        }
    }
}

impl Expression {
    fn eval(&mut self, slots: &RowSlots, regs: &mut Registers, missing: u64) -> S {
        self.value
            .get_or_insert_with(|| self.program.eval_bound(slots, regs, missing))
            .clone()
    }
}

impl Family {
    fn time_error(&self, ctx: EvalContext) -> Option<TimeError> {
        let r = &self.decisions[0].spec;
        let t = ctx.event_time;
        if t > ctx.receive_time || ctx.receive_time > ctx.evaluation_time {
            return Some(TimeError::Future);
        }
        let start = t - t % r.step_ms;
        if start < self.history.watermark
            || start
                .saturating_add(r.step_ms)
                .saturating_add(r.lateness_ms)
                <= ctx.receive_time
        {
            return Some(TimeError::Late);
        }

        None
    }

    fn project(
        &mut self,
        fields: &mut [Field],
        expressions: &mut [Expression],
        slots: &mut RowSlots,
        regs: &mut Registers,
        row: &Row,
        event: Option<&str>,
    ) -> Selection {
        let mut missing = 0;
        slots.0.clear();
        for (i, &index) in self.fields.iter().enumerate() {
            let field = &mut fields[index];
            slots.0.push(field.get(row, event));
            if field.missing {
                missing |= 1 << i;
                self.history.health.missing += 1;
            }
            self.history.health.invalid += u64::from(field.invalid);
        }

        let predicate = self
            .predicate
            .map_or(S::Bool(true), |p| expressions[p].eval(slots, regs, missing));
        match predicate {
            S::Bool(true) if !slots.0.contains(&S::Excluded) => {
                if slots.0.iter().any(|s| s.ty().is_none()) {
                    Selection::Unknown
                } else {
                    Selection::Selected(missing)
                }
            }
            S::Bool(_) | S::Excluded => {
                self.history.health.population.observe(&S::Excluded);
                Selection::Excluded
            }
            _ => Selection::Unknown,
        }
    }

    fn record_selected(
        &mut self,
        ctx: EvalContext,
        expressions: &mut [Expression],
        slots: &mut RowSlots,
        regs: &mut Registers,
        missing: u64,
    ) {
        let t = ctx.event_time;
        if self.track.is_some() {
            self.expire(t, expressions, regs);
            let r = &self.decisions[0].spec;
            let h = &mut self.history;
            match h
                .tracker
                .observe(self.track.as_ref().unwrap(), t, slots, missing, regs)
            {
                Ok(false) => return,
                Err(e) => {
                    h.health.track_loss += 1;
                    if e == "track max_keys exceeded" {
                        // Reject only the new key. Preserve previously admitted keys,
                        // but freeze decisions over any affected evidence window.
                        h.health.overflow += 1;
                        let admitted = std::mem::take(&mut h.tracker);
                        h.unknown(ctx.evaluation_time);
                        h.tracker = admitted;
                    } else {
                        h.unknown(ctx.evaluation_time);
                    }
                    return;
                }
                Ok(true) => (),
            }
            h.record(
                r,
                self.key,
                self.buckets,
                &self.reducers,
                slots,
                t,
                ctx.evaluation_time,
                |i| expressions[i].program.eval_bound(slots, regs, missing),
            );
        } else {
            let r = &self.decisions[0].spec;
            let h = &mut self.history;
            h.record(
                r,
                self.key,
                self.buckets,
                &self.reducers,
                slots,
                t,
                ctx.evaluation_time,
                |i| expressions[i].eval(slots, regs, missing),
            );
        }
    }
}

impl Live {
    /// Construct from the admitted CEL compiler output.
    #[must_use]
    pub fn new(config: &ComputeConfig, rules: Vec<CompiledRule>, start: u64) -> Self {
        let mut live = Self {
            graphs: Default::default(),
            regs: Registers::default(),
            slots: RowSlots(Vec::with_capacity(64)),
            hash: digest(&serde_json::to_vec(config).unwrap()),
            limit: config.max_memory_bytes.min(
                config
                    .limits
                    .resolve()
                    .expect("admitted limits")
                    .max_memory_bytes,
            ),
        };
        let mut programs: [BTreeMap<Vec<u8>, usize>; 3] = Default::default();
        for CompiledRule {
            spec,
            base,
            when,
            clear,
            emit,
            buckets,
        } in rules
        {
            let graph = &mut live.graphs[spec.input as usize];
            let fields: Vec<_> = spec
                .fields
                .values()
                .map(|b| {
                    graph
                        .fields
                        .iter()
                        .position(|v| v.binding == *b)
                        .unwrap_or_else(|| {
                            graph.fields.push(Field {
                                binding: b.clone(),
                                fresh: false,
                                value: None,
                                missing: false,
                                invalid: false,
                            });
                            graph.fields.len() - 1
                        })
                })
                .collect();
            let mut intern = |program: Program| {
                let key = serde_json::to_vec(&(&fields, &program)).unwrap();
                *programs[spec.input as usize].entry(key).or_insert_with(|| {
                    graph.expressions.push(Expression {
                        program,
                        value: None,
                    });
                    graph.expressions.len() - 1
                })
            };
            let predicate = base.predicate.map(&mut intern);
            let key = base.keys.first().map(|i| *i as usize);
            let idx = graph
                .families
                .iter()
                .position(|f| {
                    let r = &f.decisions[0].spec;
                    // A wider ring can be shared only when its admission
                    // charge covers all columns already present.
                    (f.buckets == buckets
                        || (r.reduce == spec.reduce
                            && f.reducers.len() == spec.reduce.len()
                            && f.decisions.iter().all(|d| d.spec.reduce == spec.reduce)))
                        && spec.track.is_none()
                        && r.track.is_none()
                        && f.fields == fields
                        && f.key == key
                        && f.predicate == predicate
                        && r.service == spec.service
                        && r.metric_name == spec.metric_name
                        && r.temporality == spec.temporality
                        && r.step_ms == spec.step_ms
                        && r.lateness_ms == spec.lateness_ms
                        && r.max_groups == spec.max_groups
                        && r.expected_keys == spec.expected_keys
                })
                .unwrap_or_else(|| {
                    let mut history = History {
                        clean_since: start,
                        watermark: start.saturating_sub(spec.lateness_ms) / spec.step_ms
                            * spec.step_ms,
                        ..History::default()
                    };
                    history.health.warming = true;
                    if key.is_none() {
                        history.groups.insert(String::new(), Group::default());
                    }
                    for k in &spec.expected_keys {
                        history.groups.insert(k.clone(), Group::default());
                    }
                    graph.families.push(Family {
                        track: base.track,
                        fields: fields.clone(),
                        predicate,
                        key,
                        reducers: vec![],
                        decisions: vec![],
                        history,
                        buckets,
                    });
                    graph.families.len() - 1
                });
            let family = &mut graph.families[idx];
            family.buckets = family.buckets.max(buckets);
            let columns = spec
                .reduce
                .values()
                .zip(base.reductions)
                .map(|(reducer, p)| {
                    let col = (reducer.op, p.map(&mut intern));
                    family
                        .reducers
                        .iter()
                        .position(|c| *c == col)
                        .unwrap_or_else(|| {
                            family.reducers.push(col);
                            family.reducers.len() - 1
                        })
                })
                .collect();
            family.decisions.push(Decision {
                spec,
                when,
                clear,
                emit,
                columns,
            });
        }
        live
    }

    #[must_use]
    pub fn health(&self, id: &str) -> Option<&Health> {
        self.graphs
            .iter()
            .flat_map(|g| &g.families)
            .find(|f| f.decisions.iter().any(|d| d.spec.id == id))
            .map(|f| &f.history.health)
    }
    #[must_use]
    pub fn dispatch_counts(&self) -> (usize, usize, usize) {
        self.graphs
            .iter()
            .fold((0, 0, 0), |(fields, preds, reductions), g| {
                (
                    fields + g.fields.len(),
                    preds + g.expressions.len(),
                    reductions + g.families.iter().map(|f| f.reducers.len()).sum::<usize>(),
                )
            })
    }
    pub fn gap(&mut self, signal: Signal, t: u64) {
        for f in &mut self.graphs[signal as usize].families {
            f.history.gap(t);
        }
    }
    /// Legacy minute loss is independent of raw snapshot coverage.
    pub fn interval_gap(&mut self, t: u64) {
        for family in &mut self.graphs[Signal::Metric as usize].families {
            if !family.decisions[0].spec.raw_metric() {
                family.history.gap(t);
            }
        }
    }
    /// Push before advancing past this record's closing watermark.
    pub fn push(
        &mut self,
        signal: Signal,
        ctx: EvalContext,
        row: &Row,
        event: Option<&str>,
        kind: Option<Temporality>,
    ) {
        let graph = &mut self.graphs[signal as usize];
        graph.reset_row();
        for family in &mut graph.families {
            let r = &family.decisions[0].spec;
            if r.raw_metric()
                || r.service.as_ref().is_some_and(|s| s != &row.service)
                || r.metric_name.as_deref().is_some_and(|n| Some(n) != event)
                || r.temporality != kind
            {
                continue;
            }

            if let Some(error) = family.time_error(ctx) {
                family.history.time_gap(ctx.evaluation_time, error);
                continue;
            }
            match family.project(
                &mut graph.fields,
                &mut graph.expressions,
                &mut self.slots,
                &mut self.regs,
                row,
                event,
            ) {
                Selection::Selected(missing) => family.record_selected(
                    ctx,
                    &mut graph.expressions,
                    &mut self.slots,
                    &mut self.regs,
                    missing,
                ),
                Selection::Unknown => family.history.unknown(ctx.evaluation_time),
                Selection::Excluded => (),
            }
        }
    }

    /// Scan service-matched logs or spans before advancing a single-rule engine.
    /// Only additive health counters change here. An in-time exclusion needs
    /// no sort entry because no decision reads those counters.
    pub fn project_replay(
        &mut self,
        signal: Signal,
        received: u64,
        row: &Row,
        event: Option<&str>,
    ) -> Option<ReplayInput> {
        let graph = &mut self.graphs[signal as usize];
        graph.reset_row();
        let [family] = graph.families.as_mut_slice() else {
            panic!("replay requires one rule family")
        };
        // A bucket closed by any later watermark up to this receive time
        // already fails the bucket-end + lateness check at scan time.
        let ctx = EvalContext {
            event_time: row.ts_ms,
            receive_time: received,
            evaluation_time: received,
        };
        let kind = if let Some(error) = family.time_error(ctx) {
            ReplayKind::Gap(row.ts_ms, error)
        } else {
            match family.project(
                &mut graph.fields,
                &mut graph.expressions,
                &mut self.slots,
                &mut self.regs,
                row,
                event,
            ) {
                Selection::Excluded => return None,
                Selection::Unknown => ReplayKind::Unknown(row.ts_ms),
                Selection::Selected(missing_mask) => {
                    ReplayKind::Matched(Box::new(SelectedFields {
                        event_time: row.ts_ms,
                        slots: self.slots.clone(),
                        missing_mask,
                    }))
                }
            }
        };
        Some(ReplayInput { received, kind })
    }

    /// Apply a projection after advancing to its receive time.
    pub fn push_replay(&mut self, signal: Signal, input: ReplayInput) {
        let graph = &mut self.graphs[signal as usize];
        let family = &mut graph.families[0];
        let now = input.received;
        match input.kind {
            ReplayKind::Gap(_, error) => family.history.time_gap(now, error),
            ReplayKind::Unknown(_) => family.history.unknown(now),
            ReplayKind::Matched(mut fields) => {
                for expr in &mut graph.expressions {
                    expr.value = None;
                }
                family.record_selected(
                    EvalContext {
                        event_time: fields.event_time,
                        receive_time: now,
                        evaluation_time: now,
                    },
                    &mut graph.expressions,
                    &mut fields.slots,
                    &mut self.regs,
                    fields.missing_mask,
                );
            }
        }
    }

    pub fn advance(&mut self, now: u64) -> Decisions {
        let mut out = Decisions::default();
        let mut output_left = self.limit / 8;
        for graph in &mut self.graphs {
            for f in &mut graph.families {
                if f.decisions[0].spec.raw_metric() {
                    continue;
                }
                let step = f.decisions[0].spec.step_ms;
                let lag = f.decisions[0].spec.lateness_ms;
                let end = now.saturating_sub(lag) / step * step;
                if end.saturating_sub(f.history.watermark) / step > 4096 {
                    f.history.gap(now);
                    f.history.watermark = end;
                }
                while f.history.watermark < end {
                    if f.track.is_some() {
                        f.expire(
                            f.history.watermark + step - 1,
                            &graph.expressions,
                            &mut self.regs,
                        );
                    }
                    // Reserve the worst case for this tick before mutating episodes.
                    let cost = f
                        .decisions
                        .iter()
                        .map(|d| {
                            512 * f.history.groups.len()
                                + if d.emit.is_some() {
                                    256 + 256 * f.history.groups.len()
                                } else {
                                    0
                                }
                        })
                        .sum::<usize>();
                    if cost > output_left {
                        f.history.gap(now);
                        f.history.watermark = end;
                        break;
                    }
                    let before = out.transitions.len();
                    let intervals = out.intervals.len();
                    f.history.watermark += step;
                    f.tick(&mut self.slots, &mut self.regs, &mut out);
                    output_left -= (out.transitions.len() - before) * 512
                        + out.intervals[intervals..]
                            .iter()
                            .map(|m| 256 + 256 * m.points.len())
                            .sum::<usize>();
                }
            }
        }
        out
    }
    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        let histories: Vec<_> = self
            .graphs
            .iter()
            .flat_map(|g| g.families.iter().map(|f| &f.history))
            .collect();
        let mut bytes = serde_json::to_vec(&("cel-v1/live-1", &self.hash, histories))
            .map_err(|e| e.to_string())?;
        let checksum = Sha256::digest(&bytes);
        bytes.extend(checksum);
        if bytes.len() > self.limit {
            return Err("checkpoint exceeds compute budget".into());
        }
        Ok(bytes)
    }
    /// Restore into a freshly compiled engine. Downtime is an evidence gap.
    pub fn restore(&mut self, bytes: &[u8], now: u64) -> bool {
        if bytes.len() < 32 || bytes.len() > self.limit {
            return false;
        }
        let (body, checksum) = bytes.split_at(bytes.len() - 32);
        if Sha256::digest(body)[..] != *checksum {
            return false;
        }
        let Ok((version, hash, data)) =
            serde_json::from_slice::<(String, String, Vec<History>)>(body)
        else {
            return false;
        };
        if version != "cel-v1/live-1"
            || hash != self.hash
            || data.len() != self.graphs.iter().map(|g| g.families.len()).sum::<usize>()
        {
            return false;
        }
        for (f, mut h) in self
            .graphs
            .iter_mut()
            .flat_map(|g| &mut g.families)
            .zip(data)
        {
            let rule = &f.decisions[0].spec;
            h.gap(if rule.raw_metric() {
                now.saturating_sub(rule.lateness_ms)
            } else {
                now
            });
            h.last_restart = rule.raw_metric().then_some(h.clean_since);
            h.watermark = h.watermark.max(f.history.watermark);
            f.history = h;
        }
        true
    }
}
impl History {
    fn time_gap(&mut self, now: u64, error: TimeError) {
        match error {
            TimeError::Future => self.health.future += 1,
            TimeError::Late => self.health.late += 1,
        }
        self.gap(now);
    }
    fn unknown(&mut self, t: u64) {
        self.health.population.observe(&S::Error);
        self.gap(t);
    }
    fn gap(&mut self, t: u64) {
        self.tracker = crate::track::Tracker::default();
        self.clean_since = self.clean_since.max(t);
        self.health.gaps += 1;
        self.health.warming = true;
        for g in self.groups.values_mut() {
            for timer in &mut g.timers {
                timer.freeze();
            }
        }
    }
}

impl Family {
    fn tick(&mut self, slots: &mut RowSlots, regs: &mut Registers, out: &mut Decisions) {
        let h = &mut self.history;
        let end = h.watermark;
        // Only observations in closed buckets can influence absence.
        // Records already buffered in the lateness horizon are in the future.
        let step = self.decisions[0].spec.step_ms;
        let slot = (end / step - 1) % self.buckets as u64;
        for group in h.groups.values_mut() {
            if let Some(bucket) = group.ring.get(&slot)
                && bucket.start == end - step
            {
                group.last_seen = Some(bucket.latest);
            }
        }
        h.health.warming = false;
        for (index, d) in self.decisions.iter().enumerate() {
            let r = &d.spec;
            let horizon = r
                .windows
                .values()
                .map(|w| w.width_ms + w.offset_ms)
                .max()
                .unwrap()
                .max(r.missing_for.unwrap_or(0));
            let warm = end.saturating_sub(h.clean_since) < horizon;
            h.health.warming |= warm;
            let mut interval = Materialized {
                rule: r.id.clone(),
                end_ms: end,
                complete: !warm && h.health.overflow == 0,
                points: vec![],
            };
            if r.burn_rate.is_some() && h.groups.is_empty() {
                h.health.burn_unknown = Some("insufficient events".into());
            }
            for (key, g) in &mut h.groups {
                g.timers.resize_with(self.decisions.len(), Timer::default);
                let timer = &mut g.timers[index];
                timer.burn = r.burn_rate.is_some();
                if warm {
                    if timer.burn {
                        timer.pause(r.step_ms);
                        h.health.burn_unknown = Some("unverified coverage".into());
                    }
                    timer.freeze();
                    continue;
                }
                slots.0.clear();
                let mut evidence = true;
                let mut failed = false;
                let mut matched = [0_u64; 16];
                for w in r.windows.values() {
                    let until = end - w.offset_ms;
                    let mut seen = false;
                    for &column in &d.columns {
                        let op = self.reducers[column].0;
                        let mut total = State::default();
                        for bucket in g
                            .ring
                            .values()
                            .filter(|b| b.start >= until - w.width_ms && b.start < until)
                        {
                            let part = &bucket.values[column];
                            failed |= part.failed;
                            if timer.burn {
                                let n = &mut matched[slots.0.len()];
                                if let Some(sum) = n.checked_add(part.pop.valid) {
                                    *n = sum;
                                } else {
                                    failed = true;
                                }
                                failed |= part.pop.unknown > 0 || part.pop.excluded > 0;
                            }
                            if let Some(n) = part.exact {
                                seen = true;
                                total.add_exact(n);
                            } else if let Some(v) = &part.value {
                                seen = true;
                                total.fold(op, part.time, v.clone());
                            }
                        }
                        failed |= total.failed;
                        slots.0.push(total.scalar(op));
                    }
                    evidence &= seen;
                }
                if let Some(ms) = r.missing_for {
                    slots
                        .0
                        .push(S::Bool(g.last_seen.is_none_or(|s| s < end - ms)));
                }
                if let Some(p) = &d.emit {
                    let value = p.eval(slots, regs);
                    if !failed && finite(&value) {
                        interval.points.push((key.clone(), value));
                    } else {
                        interval.complete = false;
                    }
                }
                if let Some(spec) = &r.burn_rate {
                    let result = if failed || h.health.overflow > 0 {
                        Err("incomplete or overflowed population")
                    } else {
                        spec.slots(&r.windows, &slots.0, &matched)
                    };
                    match result {
                        Err(reason) => {
                            timer.pause(r.step_ms);
                            h.health.burn_unknown = Some(reason.into());
                            h.health.population.observe(&S::Error);
                            continue;
                        }
                        Ok(priority) => {
                            if priority.is_some() {
                                timer.priority = priority;
                            }
                            slots.0.clear();
                            slots.0.push(S::Bool(priority.is_some()));
                        }
                    }
                }
                if failed || (!evidence && r.missing_for.is_none()) {
                    timer.freeze();
                    continue;
                }
                d.decide(
                    key,
                    timer,
                    end,
                    horizon,
                    slots,
                    regs,
                    &mut h.health.population,
                    out,
                );
            }
            if d.emit.is_some() {
                out.intervals.push(interval);
            }
        }
    }
}

impl History {
    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        r: &RuleV1,
        key_slot: Option<usize>,
        buckets: usize,
        reducers: &[(Op, Option<usize>)],
        slots: &RowSlots,
        t: u64,
        now: u64,
        mut eval: impl FnMut(usize) -> S,
    ) {
        let h = self;
        let start = t - t % r.step_ms;
        let key = match key_slot.map(|k| &slots.0[k]) {
            None => SINGLE,
            Some(S::String(s)) if s.len() <= 128 => s.as_ref(),
            _ => {
                h.unknown(now);
                return;
            }
        };
        if !r.expected_keys.is_empty() && !h.groups.contains_key(key) {
            h.health.population.observe(&S::Excluded);
            return;
        }
        let group = if !h.groups.contains_key(key) && h.groups.len() >= r.max_groups {
            h.health.overflow += 1;
            &mut h.overflow
        } else {
            if !h.groups.contains_key(key) {
                h.groups.insert(key.into(), Group::default());
            }
            h.groups.get_mut(key).unwrap()
        };

        let index = (start / r.step_ms) % buckets as u64;
        let bucket = group.ring.entry(index).or_insert_with(|| Bucket {
            start,
            latest: t,
            values: vec![State::default(); reducers.len()],
        });
        if bucket.start != start {
            if bucket.start > start {
                h.unknown(now);
                return;
            }
            bucket.start = start;
            bucket.latest = t;
            bucket.values.fill_with(State::default);
        }
        bucket.latest = bucket.latest.max(t);
        let mut bad = false;
        for (state, &(op, program)) in bucket.values.iter_mut().zip(reducers) {
            let v = program.map_or(S::Int(1), &mut eval);
            bad |= !finite(&v);
            state.add(op, t, v, &[]);
            bad |= state.failed;
        }
        if bad {
            h.unknown(now);
        } else {
            h.health.population.observe(&S::Bool(true));
        }
    }
}
impl Family {
    fn expire(&mut self, t: u64, expressions: &[Expression], regs: &mut Registers) {
        while let Some((time, row, missing)) = self.history.tracker.expire(t) {
            self.history.record(
                &self.decisions[0].spec,
                self.key,
                self.buckets,
                &self.reducers,
                &row,
                time,
                t,
                |i| expressions[i].program.eval_bound(&row, regs, missing),
            );
        }
    }
}

impl Decision {
    #[allow(clippy::too_many_arguments)]
    fn decide(
        &self,
        key: &str,
        timer: &mut Timer,
        end: u64,
        horizon: u64,
        slots: &RowSlots,
        regs: &mut Registers,
        population: &mut Population,
        out: &mut Decisions,
    ) {
        let r = &self.spec;
        let S::Bool(breach) = (if r.burn_rate.is_some() {
            slots.0[0].clone()
        } else {
            self.when.eval(slots, regs)
        }) else {
            timer.freeze();
            population.observe(&S::Error);
            return;
        };
        let clear = if let Some(p) = &self.clear {
            let S::Bool(v) = p.eval(slots, regs) else {
                timer.freeze();
                population.observe(&S::Error);
                return;
            };
            v
        } else {
            !breach
        };
        if let Some((firing, deliver)) = timer.update(r, end, breach, clear && !breach) {
            let episode_key = format!(
                "{}:{}:{}",
                r.id,
                r.episode_key.as_deref().unwrap_or("default"),
                &digest(key.as_bytes())[..24]
            );
            let evaluation_time = end + r.lateness_ms;
            let transition_id =
                digest(format!("{episode_key}:{evaluation_time}:{firing}").as_bytes());
            out.transitions.push(Transition {
                priority: timer.priority,
                rule: r.id.clone(),
                episode_key,
                transition_id,
                evaluation_time,
                evidence_from_ms: end.saturating_sub(horizon).saturating_sub(if firing {
                    r.for_ms
                } else {
                    r.clear_ms
                }),
                evidence_to_ms: end,
                firing,
                deliver,
            });
        }
    }
}
mod metric_rules;

#[test]
fn burn_unknown_pauses_both_timers() {
    let r:RuleV1=serde_json::from_value(serde_json::json!({"version":1,"id":"availability","input":"log","when":"burn_rate","step_ms":1000,"for":2000,"clear_for":2000})).unwrap();
    let mut timer = Timer {
        burn: true,
        ..Default::default()
    };
    for (start, breach) in [(1000, true), (5000, false)] {
        assert!(timer.update(&r, start, breach, !breach).is_none());
        timer.freeze();
        timer.pause(1000);
        assert!(timer.update(&r, start + 2000, breach, !breach).is_none());
        assert_eq!(
            timer.update(&r, start + 3000, breach, !breach).unwrap().0,
            breach
        );
    }
}
