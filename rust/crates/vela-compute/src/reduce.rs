use crate::{Op, PhysicalPlan, Policy, Registers, RowSlots, Scalar as S};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use vela_core::Coverage;

#[derive(Default, Clone, Copy, Debug, Serialize, serde::Deserialize)]
pub struct Population {
    pub(crate) matched: u64,
    pub(crate) valid: u64,
    pub(crate) excluded: u64,
    pub(crate) unknown: u64,
}
impl Population {
    pub(crate) fn observe(&mut self, v: &S) {
        self.matched += 1;
        match v {
            S::Excluded => self.excluded += 1,
            S::Double(n) if !n.is_finite() => self.unknown += 1,
            _ if v.ty().is_none() => self.unknown += 1,
            _ => self.valid += 1,
        }
    }
    fn merge(&mut self, p: Self) {
        self.matched += p.matched;
        self.valid += p.valid;
        self.excluded += p.excluded;
        self.unknown += p.unknown;
    }
    fn times(&mut self, n: u64) {
        self.matched *= n;
        self.valid *= n;
        self.excluded *= n;
        self.unknown *= n;
    }
}
#[derive(Default, Serialize)]
struct Drift {
    missing: u64,
    invalid: u64,
}

#[derive(Default, Clone, Serialize, serde::Deserialize)]
pub(crate) struct State {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) exact: Option<i128>,
    pub(crate) pop: Population,
    pub(crate) value: Option<S>,
    pub(crate) time: u64,
    buckets: Vec<u64>,
    pub(crate) failed: bool,
}
impl State {
    pub(crate) fn add_exact(&mut self, n: i128) {
        self.exact = self.exact.unwrap_or_default().checked_add(n);
        self.failed |= self.exact.is_none();
        self.value = self.exact.and_then(|n| i64::try_from(n).ok()).map(S::Int);
    }
    pub(crate) fn fold(&mut self, op: Op, t: u64, v: S) {
        if op == Op::Sum
            && let S::Int(i) = v
        {
            self.add_exact(i128::from(i));
            return;
        }
        let Some(old) = self.value.as_ref() else {
            self.value = Some(v);
            self.time = t;
            return;
        };
        let replace = match op {
            Op::Count | Op::CountIf | Op::Sum => {
                self.value = match (old, v) {
                    (S::Int(a), S::Int(b)) => a.checked_add(b).map(S::Int),
                    (S::Double(a), S::Double(b)) if (a + b).is_finite() => Some(S::Double(a + b)),
                    _ => None,
                };
                self.failed |= self.value.is_none();
                return;
            }
            Op::Min => v < *old,
            Op::Max => v > *old,
            Op::First => (t, &v) < (self.time, old),
            Op::Last => (t, &v) > (self.time, old),
            Op::Histogram => false,
        };
        if replace {
            self.value = Some(v);
            self.time = t;
        }
    }
    pub(crate) fn add(&mut self, op: Op, t: u64, v: S, bounds: &[f64]) {
        let before = self.pop.valid;
        self.pop.observe(&v);
        if self.pop.valid == before {
            return;
        }
        match (op, v) {
            (Op::Histogram, n) => {
                let index = match n {
                    S::Double(d) => bounds.partition_point(|b| *b < d),
                    // In particular, 2^53+1 belongs above the 2^53 bound.
                    S::Int(i) => bounds.partition_point(|b| (b.floor() as i128) < i128::from(i)),
                    _ => unreachable!(),
                };
                self.buckets[index] += 1;
            }
            (Op::CountIf, S::Bool(b)) => self.fold(op, t, S::Int(i64::from(b))),
            (_, v) => self.fold(op, t, v),
        }
    }
    pub(crate) fn scalar(&self, op: Op) -> S {
        if self.failed {
            return S::Error;
        }
        self.value.clone().unwrap_or({
            if matches!(op, Op::Count | Op::CountIf) {
                S::Int(0)
            } else {
                S::Missing
            }
        })
    }
}

struct WindowState {
    reductions: Vec<State>,
    post: Vec<Population>,
    qualified: Vec<Population>,
}
type Group = Vec<WindowState>;
fn group(plan: &PhysicalPlan) -> Group {
    plan.logical
        .ranges
        .keys()
        .map(|_| WindowState {
            post: vec![Population::default(); plan.post.len()],
            qualified: vec![Population::default(); plan.post.len()],
            reductions: plan
                .logical
                .plan
                .reduce
                .values()
                .map(|r| State {
                    buckets: if r.op == Op::Histogram {
                        vec![0; r.bounds.len() + 1]
                    } else {
                        vec![]
                    },
                    ..State::default()
                })
                .collect(),
        })
        .collect()
}
fn merge(plan: &PhysicalPlan, target: &mut Group, from: Group) {
    for (dst, src) in target.iter_mut().zip(from) {
        for (a, b) in dst.qualified.iter_mut().zip(src.qualified) {
            a.merge(b);
        }
        for (a, b) in dst.post.iter_mut().zip(src.post) {
            a.merge(b);
        }
        for ((a, b), r) in dst
            .reductions
            .iter_mut()
            .zip(src.reductions)
            .zip(plan.logical.plan.reduce.values())
        {
            a.pop.merge(b.pop);
            a.failed |= b.failed;
            for (x, y) in a.buckets.iter_mut().zip(b.buckets) {
                *x += y;
            }
            if let Some(n) = b.exact {
                a.add_exact(n);
            } else if let Some(v) = b.value {
                a.fold(r.op, b.time, v);
            }
        }
    }
}
/// Turn the state after one row into that after `n` rows like it.
fn times(plan: &PhysicalPlan, group: &mut Group, n: u64) {
    for window in group {
        for pop in window.qualified.iter_mut().chain(&mut window.post) {
            pop.times(n);
        }
        for (state, r) in window
            .reductions
            .iter_mut()
            .zip(plan.logical.plan.reduce.values())
        {
            state.pop.times(n);
            for bucket in &mut state.buckets {
                *bucket *= n;
            }
            if matches!(r.op, Op::Count | Op::CountIf)
                && let Some(S::Int(one)) = state.value
            {
                state.value = i64::try_from(n)
                    .ok()
                    .and_then(|n| one.checked_mul(n))
                    .map(S::Int);
                state.failed |= state.value.is_none();
            }
        }
    }
}
#[derive(Debug, PartialEq)]
struct Key(Vec<S>);
// Only finite, type-checked scalars can be admitted.
impl Eq for Key {}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.partial_cmp(&other.0).unwrap()
    }
}

pub struct Engine<'a> {
    plan: &'a PhysicalPlan,
    tracker: crate::track::Tracker,
    loss: BTreeMap<&'static str, u64>,
    regs: Registers,
    groups: BTreeMap<Key, Group>,
    overflow: Option<Group>,
    drift: Vec<Drift>,
    selection: Population,
    uncertain_windows: u8,
    values: Vec<S>,
}

#[derive(Debug, Serialize)]
pub struct Output {
    pub coverage: Coverage,
    pub track_loss: BTreeMap<&'static str, u64>,
    pub reasons: Vec<String>,
    pub sources_tried: std::sync::Arc<Value>,
    pub selection: Population,
    pub fields: BTreeMap<String, Value>,
    pub results: Vec<WindowOutput>,
}
#[derive(Debug, Serialize)]
pub struct WindowOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burn_rate: Option<Value>,
    pub key: Option<Vec<S>>,
    pub overflow: bool,
    pub window: String,
    pub range_ms: (u64, u64),
    pub values: BTreeMap<String, Envelope>,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Quality {
    Final,
    Overflowed,
    Approximate,
}
#[derive(Debug, Serialize)]
pub struct Envelope {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sum_exact: Option<String>,
    pub value: Value,
    pub population: Population,
    pub quality: Quality,
    pub coverage: Coverage,
    pub reasons: Vec<String>,
    pub sources_tried: std::sync::Arc<Value>,
}

impl<'a> Engine<'a> {
    #[must_use]
    pub fn new(plan: &'a PhysicalPlan) -> Self {
        let mut groups = BTreeMap::new();
        if plan.keys.is_empty() {
            groups.insert(Key(vec![]), group(plan));
        }
        Self {
            plan,
            tracker: crate::track::Tracker::default(),
            loss: BTreeMap::new(),
            regs: Registers::default(),
            groups,
            overflow: None,
            drift: plan
                .logical
                .slots
                .keys()
                .map(|_| Drift::default())
                .collect(),
            selection: Population::default(),
            uncertain_windows: 0,
            values: vec![],
        }
    }
    fn rejected(&mut self, t: u64, value: &S) {
        self.selection.observe(value);
        if *value != S::Excluded {
            for (index, &(start, end)) in self.plan.logical.ranges.values().enumerate() {
                if (start..=end).contains(&t) {
                    self.uncertain_windows |= 1 << index;
                }
            }
        }
    }
    pub fn push(&mut self, t: u64, row: &mut RowSlots) {
        let p = self.plan;
        if !p.intersects(t, t) {
            return;
        }
        if p.track.is_some() {
            row.0.truncate(p.logical.slots.len());
            if p.logical.plan.evaluation_ms.is_some_and(|end| t > end) {
                return;
            }
            self.expire(t);
        }
        let mut missing = 0_u64;
        for (i, ((slot, b), drift)) in row
            .0
            .iter_mut()
            .zip(p.logical.plan.fields.values())
            .zip(&mut self.drift)
            .enumerate()
        {
            let policy = if *slot == S::Missing {
                missing |= 1 << i;
                drift.missing += 1;
                b.missing
            } else {
                *slot = slot.clone().typed(b.ty);
                if *slot != S::Invalid {
                    continue;
                }
                drift.invalid += 1;
                b.invalid
            };
            match policy {
                Policy::Default => *slot = S::from_json(b.default.as_ref().unwrap()).typed(b.ty),
                Policy::Exclude => *slot = S::Excluded,
                Policy::Unknown => {}
            }
        }
        if let Some(pred) = &p.predicate {
            match pred.eval_bound(row, &mut self.regs, missing) {
                S::Bool(true) => {}
                S::Bool(false) => return,
                v => {
                    self.rejected(t, &v);
                    return;
                }
            }
        }
        if let Some(a) = &p.track {
            match self.tracker.observe(a, t, row, missing, &mut self.regs) {
                Ok(true) => (),
                Ok(false) => return,
                Err(e) => {
                    *self.loss.entry(e).or_default() += 1;
                    if e != "track max_keys exceeded" {
                        self.tracker = crate::track::Tracker::default();
                    }
                    return;
                }
            }
        }
        self.reduce(t, row, missing);
    }
    fn expire(&mut self, t: u64) {
        while let Some((time, row, missing)) = self.tracker.expire(t) {
            self.reduce(time, &row, missing);
        }
    }

    /// Only order-independent reducers can merge partial state. Sums
    /// preserve their exact overflow and rounding order via projected rows.
    #[must_use]
    pub fn mergeable(&self) -> bool {
        self.plan.track.is_none()
            && self
                .plan
                .logical
                .plan
                .reduce
                .values()
                .all(|r| r.op != Op::Sum)
    }
    /// Whether [`Self::push_many`] can stand for rows that differ only in time.
    #[must_use]
    pub fn ignores_time(&self) -> bool {
        self.mergeable()
            && self
                .plan
                .logical
                .plan
                .reduce
                .values()
                .all(|r| !matches!(r.op, Op::First | Op::Last))
    }
    /// [`Self::push`] for `n` equal rows.
    pub fn push_many(&mut self, t: u64, row: &mut RowSlots, n: u64) {
        let mut one = Engine::new(self.plan);
        one.push(t, row);
        one.selection.times(n);
        for drift in &mut one.drift {
            drift.missing *= n;
            drift.invalid *= n;
        }
        for group in one.groups.values_mut().chain(&mut one.overflow) {
            times(self.plan, group, n);
        }
        self.append(one);
    }
    pub fn append(&mut self, other: Self) {
        assert!(std::ptr::eq(self.plan, other.plan) && self.mergeable());
        self.selection.merge(other.selection);
        self.uncertain_windows |= other.uncertain_windows;
        for (a, b) in self.drift.iter_mut().zip(other.drift) {
            a.invalid += b.invalid;
            a.missing += b.missing;
        }
        let p = self.plan;
        for (key, g) in other.groups {
            merge(p, admit(p, &mut self.groups, &mut self.overflow, key), g);
        }
        if let Some(g) = other.overflow {
            merge(p, self.overflow.get_or_insert_with(|| group(p)), g);
        }
    }
    fn reduce(&mut self, t: u64, row: &RowSlots, missing: u64) {
        let p = self.plan;
        let mut key = Key(Vec::with_capacity(p.keys.len()));
        for &i in &p.keys {
            let v = &row.0[i as usize];
            if v.ty().is_none() {
                self.rejected(t, v);
                return;
            }
            key.0.push(v.clone());
        }
        self.selection.observe(&S::Bool(true));
        self.values.clear();
        for r in &p.reductions {
            self.values.push(r.as_ref().map_or(S::Int(1), |expr| {
                expr.eval_bound(row, &mut self.regs, missing)
            }));
        }
        let g = admit(p, &mut self.groups, &mut self.overflow, key);
        for (idx, (states, &(lo, hi))) in g.iter_mut().zip(p.logical.ranges.values()).enumerate() {
            if let Some(pred) = p.populations.get(idx) {
                match pred.eval_bound(row, &mut self.regs, missing) {
                    S::Bool(true) => (),
                    S::Bool(false) | S::Excluded => continue,
                    _ => {
                        self.uncertain_windows |= 1 << idx;
                        continue;
                    }
                }
            }
            if !(lo..=hi).contains(&t) {
                continue;
            }
            let mut unknown = 0_u64;
            let mut excluded = 0_u64;
            for (i, ((s, v), r)) in states
                .reductions
                .iter_mut()
                .zip(&self.values)
                .zip(p.logical.plan.reduce.values())
                .enumerate()
            {
                let old = s.pop;
                s.add(r.op, t, v.clone(), &r.bounds);
                if old.unknown != s.pop.unknown {
                    unknown |= 1 << i;
                }
                if old.excluded != s.pop.excluded {
                    excluded |= 1 << i;
                }
            }
            // Count joint validity once per row, even when several
            // dependencies share the same missing or invalid binding.
            let n = p.reductions.len();
            let mask = (1_u64 << n) - 1;
            let observe = |pop: &mut Population, deps: u64| {
                pop.observe(&if unknown & deps != 0 {
                    S::Error
                } else if excluded & deps != 0 {
                    S::Excluded
                } else {
                    S::Bool(true)
                });
            };
            for ((pop, qualified), expr) in states
                .post
                .iter_mut()
                .zip(&mut states.qualified)
                .zip(&p.post)
            {
                let local = expr.dependencies & mask;
                let aligned = expr
                    .dependencies
                    .checked_shr(((idx + 1) * n) as u32)
                    .unwrap_or(0)
                    & mask;
                if aligned != 0 {
                    observe(qualified, aligned);
                }
                if local != 0 || expr.dependencies == 0 {
                    observe(pop, local | aligned);
                }
            }
        }
    }

    #[must_use]
    pub fn finish(mut self, mut reasons: Vec<String>) -> Output {
        const UNCERTAIN: &str = "unknown selection or group key";
        let p = self.plan;
        if let Some(end) = p.logical.plan.evaluation_ms {
            self.expire(end);
        }
        reasons.extend(self.loss.keys().map(|e| (*e).to_owned()));
        let acquisition_issues = reasons.len();
        let mut out = Output {
            coverage: Coverage::Complete,
            reasons,
            track_loss: self.loss,
            sources_tried: json!(["log_fs"]).into(),
            selection: self.selection,
            fields: p
                .logical
                .slots
                .keys()
                .zip(self.drift)
                .map(|(k, d)| (k.clone(), json!(d)))
                .collect(),
            results: vec![],
        };
        if self.uncertain_windows != 0 {
            out.reasons.push(UNCERTAIN.into());
        }
        if self.overflow.is_some() {
            out.reasons.push("group limit exceeded".into());
        }
        let groups = self
            .groups
            .into_iter()
            .map(|(k, g)| (Some(k.0), g))
            .chain(self.overflow.map(|g| (None, g)));
        for (key, g) in groups {
            let burn_rate = p.logical.plan.burn_rate.as_ref().map(|spec| {
                let decision = spec.evaluate(|name| {
                    let idx = p.logical.ranges.keys().position(|s| s == name)?;
                    let [bad, total] = g.get(idx)?.reductions.as_slice() else {
                        return None;
                    };
                    let (S::Int(b), S::Int(t)) = (bad.scalar(Op::CountIf), total.scalar(Op::Count))
                    else {
                        return None;
                    };
                    Some(crate::Counts {
                        bad: u64::try_from(b).ok()?,
                        total: u64::try_from(t).ok()?,
                        matched_bad: bad.pop.valid,
                        matched_total: total.pop.valid,
                        coverage: if key.is_some()
                            && acquisition_issues == 0
                            && self.uncertain_windows == 0
                            && bad.pop.unknown == 0
                            && total.pop.unknown == 0
                        {
                            Coverage::Complete
                        } else {
                            Coverage::Partial
                        },
                    })
                });
                match decision {
                    Ok(priority) => json!({"firing":priority.is_some(),"priority":priority}),
                    Err(reason) => {
                        if !out.reasons.iter().any(|r| r == reason) {
                            out.reasons.push(reason.into());
                        }
                        json!({"firing":false,"unknown":reason})
                    }
                }
            });
            let n = p.reductions.len();
            let aligned: Vec<_> = if g.len() > 1 && g.len() * n <= 32 && !p.post.is_empty() {
                g.iter()
                    .flat_map(|state| {
                        state
                            .reductions
                            .iter()
                            .zip(p.logical.plan.reduce.values())
                            .map(|(s, r)| (s.scalar(r.op), s.failed))
                    })
                    .collect()
            } else {
                vec![]
            };
            let mut joint = vec![Population::default(); p.post.len()];
            for state in &g {
                for (total, &pop) in joint.iter_mut().zip(&state.qualified) {
                    total.merge(pop);
                }
            }
            for (idx, ((window, range), states)) in p.logical.ranges.iter().zip(g).enumerate() {
                let mut values = BTreeMap::new();
                let mut emit = |name: &str,
                                value: Value,
                                pop: Population,
                                failed: bool,
                                exact: Option<i128>| {
                    let mut issues = out.reasons[..acquisition_issues].to_vec();
                    if self.uncertain_windows & (1 << idx) != 0 {
                        issues.push(UNCERTAIN.into());
                    }
                    if key.is_none() {
                        issues.push("group limit exceeded".into());
                    }
                    if failed || pop.unknown > 0 {
                        let reason = if failed {
                            "evaluation error"
                        } else {
                            "unknown input"
                        };
                        issues.push(reason.into());
                        if !out.reasons.iter().any(|s| s == reason) {
                            out.reasons.push(reason.into());
                        }
                    }
                    values.insert(
                        name.to_owned(),
                        Envelope {
                            sum_exact: exact.map(|n| n.to_string()),
                            value,
                            population: pop,
                            quality: if key.is_none() {
                                Quality::Overflowed
                            } else {
                                Quality::Final
                            },
                            coverage: if issues.is_empty() {
                                Coverage::Complete
                            } else {
                                Coverage::Partial
                            },
                            reasons: issues,
                            sources_tried: out.sources_tried.clone(),
                        },
                    );
                };
                let mut slots = RowSlots(vec![]);
                for ((name, r), s) in p.logical.plan.reduce.iter().zip(&states.reductions) {
                    let v = s.scalar(r.op);
                    let val = if r.op == Op::Histogram {
                        json!({"bounds":r.bounds,"counts":s.buckets})
                    } else {
                        json!(v)
                    };
                    emit(name, val, s.pop, s.failed, s.exact);
                    slots.0.push(v);
                }
                slots.0.extend(aligned.iter().map(|s| s.0.clone()));
                for (post_idx, ((name, prog), mut pop)) in p
                    .logical
                    .plan
                    .post
                    .keys()
                    .zip(&p.post)
                    .zip(states.post)
                    .enumerate()
                {
                    let v = prog.eval(&slots, &mut self.regs);
                    let mut cross_bad = false;
                    if prog.dependencies >> n != 0 {
                        if prog.dependencies & ((1 << n) - 1) == 0 {
                            pop = joint[post_idx];
                        } else {
                            let mut totals = joint[post_idx];
                            let overlap = states.qualified[post_idx];
                            totals.matched -= overlap.matched;
                            totals.valid -= overlap.valid;
                            totals.unknown -= overlap.unknown;
                            totals.excluded -= overlap.excluded;
                            pop.merge(totals);
                        }
                        for (j, (_, failed)) in aligned.iter().enumerate() {
                            if prog.dependencies & (1 << (n + j)) != 0 {
                                cross_bad |=
                                    *failed || self.uncertain_windows & (1 << (j / n)) != 0;
                            }
                        }
                    }
                    let bad = cross_bad
                        || states
                            .reductions
                            .iter()
                            .enumerate()
                            .any(|(i, s)| s.failed && prog.dependencies & (1 << i) != 0);
                    let failed =
                        bad || v.ty().is_none() || matches!(v,S::Double(d) if !d.is_finite());
                    emit(
                        name,
                        if failed { Value::Null } else { json!(v) },
                        pop,
                        failed,
                        None,
                    );
                }
                out.results.push(WindowOutput {
                    burn_rate: burn_rate.clone(),
                    key: key.clone(),
                    overflow: key.is_none(),
                    window: window.clone(),
                    range_ms: *range,
                    values,
                });
            }
        }
        if !out.reasons.is_empty() {
            out.coverage = Coverage::Partial;
        }
        out
    }
}

fn admit<'a>(
    p: &PhysicalPlan,
    groups: &'a mut BTreeMap<Key, Group>,
    extra: &'a mut Option<Group>,
    key: Key,
) -> &'a mut Group {
    // Keep the lexicographically smallest keys, independently of arrival order.
    // Evicted state is merged exactly once into a distinct, unforgeable bucket.
    if groups.len() == p.logical.plan.max_groups && !groups.contains_key(&key) {
        let overflow = extra.get_or_insert_with(|| group(p));
        if &key > groups.last_key_value().unwrap().0 {
            overflow
        } else {
            merge(p, overflow, groups.pop_last().unwrap().1);
            groups.entry(key).or_insert_with(|| group(p))
        }
    } else {
        groups.entry(key).or_insert_with(|| group(p))
    }
}

#[test]
fn assertion_plan_sum_preserves_wide_integer() {
    let mut state = State::default();
    for _ in 0..2 {
        state.fold(Op::Sum, 0, S::Int(i64::MAX));
    }
    assert_eq!(state.exact, Some(i128::from(i64::MAX) * 2));
    assert!(!state.failed);
    state.fold(Op::Sum, 0, S::Int(-i64::MAX));
    assert_eq!(state.scalar(Op::Sum), S::Int(i64::MAX));
}
