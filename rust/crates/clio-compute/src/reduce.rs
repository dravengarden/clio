use crate::{Op, PhysicalPlan, Policy, Registers, RowSlots, Scalar as S};
use clio_core::Coverage;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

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
}
#[derive(Default, Serialize)]
struct Drift {
    missing: u64,
    invalid: u64,
}

#[derive(Default, Clone, Serialize, serde::Deserialize)]
pub(crate) struct State {
    pop: Population,
    pub(crate) value: Option<S>,
    pub(crate) time: u64,
    buckets: Vec<u64>,
    pub(crate) failed: bool,
}
impl State {
    pub(crate) fn fold(&mut self, op: Op, t: u64, v: S) {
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
}
type Group = Vec<WindowState>;
fn group(plan: &PhysicalPlan) -> Group {
    plan.logical
        .ranges
        .keys()
        .map(|_| WindowState {
            post: vec![Population::default(); plan.post.len()],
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
            if let Some(v) = b.value {
                a.fold(r.op, b.time, v);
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
    pub reasons: Vec<String>,
    pub sources_tried: Vec<&'static str>,
    pub selection: Population,
    pub fields: BTreeMap<String, Value>,
    pub results: Vec<WindowOutput>,
}
#[derive(Debug, Serialize)]
pub struct WindowOutput {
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
    pub value: Value,
    pub population: Population,
    pub quality: Quality,
    pub coverage: Coverage,
    pub reasons: Vec<String>,
    pub sources_tried: [&'static str; 1],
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
        // Keep the lexicographically smallest keys, independently of arrival order.
        // Evicted state is merged exactly once into a distinct, unforgeable bucket.
        let g = if self.groups.len() == p.logical.plan.max_groups && !self.groups.contains_key(&key)
        {
            let overflow = self.overflow.get_or_insert_with(|| group(p));
            if &key > self.groups.last_key_value().unwrap().0 {
                overflow
            } else {
                merge(p, overflow, self.groups.pop_last().unwrap().1);
                self.groups.entry(key).or_insert_with(|| group(p))
            }
        } else {
            self.groups.entry(key).or_insert_with(|| group(p))
        };
        for (states, &(lo, hi)) in g.iter_mut().zip(p.logical.ranges.values()) {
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
            for (pop, expr) in states.post.iter_mut().zip(&p.post) {
                pop.observe(&if unknown & expr.dependencies != 0 {
                    S::Error
                } else if excluded & expr.dependencies != 0 {
                    S::Excluded
                } else {
                    S::Bool(true)
                });
            }
        }
    }

    #[must_use]
    pub fn finish(mut self, reasons: Vec<String>) -> Output {
        const UNCERTAIN: &str = "unknown selection or group key";
        let p = self.plan;
        let acquisition_issues = reasons.len();
        let mut out = Output {
            coverage: Coverage::Complete,
            reasons,
            sources_tried: vec!["log_fs"],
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
            for (idx, ((window, range), states)) in p.logical.ranges.iter().zip(g).enumerate() {
                let mut values = BTreeMap::new();
                let mut emit = |name: &str, value: Value, pop: Population, failed: bool| {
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
                            sources_tried: ["log_fs"],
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
                    emit(name, val, s.pop, s.failed);
                    slots.0.push(v);
                }
                for ((name, prog), pop) in p.logical.plan.post.keys().zip(&p.post).zip(states.post)
                {
                    let v = prog.eval(&slots, &mut self.regs);
                    let bad = states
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
                    );
                }
                out.results.push(WindowOutput {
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
