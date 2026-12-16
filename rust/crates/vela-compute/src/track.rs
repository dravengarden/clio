use crate::{Program, Registers, RowSlots, Scalar as S};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Pattern {
    Consecutive,
    Without,
    Sequence,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Track {
    pub key: String,
    #[serde(alias = "ttl")]
    pub ttl_ms: u64,
    pub max_keys: usize,
    pub pattern: Pattern,
    pub start: String,
    pub end: Option<String>,
    pub count: Option<u32>,
    pub duration_ms: Option<u64>,
}
impl Track {
    #[must_use]
    pub fn charge(&self, fields: usize) -> usize {
        self.max_keys.saturating_mul(
            4096 + if self.pattern == Pattern::Without {
                fields * 1152
            } else {
                0
            },
        )
    }
}
#[derive(Debug, Serialize)]
pub struct Automaton {
    pub key: usize,
    pub spec: Track,
    pub start: Program,
    pub end: Option<Program>,
}
#[derive(Default)]
pub(crate) struct Tracker {
    clock: u64,
    keys: BTreeMap<String, Register>,
    deadlines: BTreeSet<(u64, String)>,
}
struct Register {
    since: u64,
    deadline: u64,
    count: u32,
    snapshot: Option<(RowSlots, u64)>,
}
impl Tracker {
    pub fn expire(&mut self, t: u64) -> Option<(u64, RowSlots, u64)> {
        while self.deadlines.first().is_some_and(|d| d.0 <= t) {
            let (time, key) = self.deadlines.pop_first().unwrap();
            let reg = self.keys.remove(&key).unwrap();
            if let Some((mut row, missing)) = reg.snapshot {
                row.0.push(S::Int(i64::try_from(time - reg.since).unwrap()));
                return Some((time, row, missing));
            }
        }
        None
    }
    // One register per key. Deadlines are exclusive and duplicate starts do
    // not extend them. A completion consumes the event, without re-entry.
    pub fn observe(
        &mut self,
        a: &Automaton,
        t: u64,
        row: &mut RowSlots,
        missing: u64,
        regs: &mut Registers,
    ) -> Result<bool, &'static str> {
        if t < self.clock {
            return Err("track out of order");
        }
        self.clock = t;
        let S::String(key) = &row.0[a.key] else {
            return Err("track unknown key");
        };
        let key = key.as_ref();
        let spec = &a.spec;
        let consecutive = spec.pattern == Pattern::Consecutive;
        let exists = self.keys.contains_key(key);
        let p = if exists && !consecutive {
            a.end.as_ref().unwrap()
        } else {
            &a.start
        };
        let S::Bool(hit) = p.eval_bound(row, regs, missing) else {
            return Err("track unknown predicate");
        };
        if !hit && (!exists || !consecutive) {
            return Ok(false);
        }
        if exists {
            let r = self.keys.get_mut(key).unwrap();
            if consecutive && hit && r.count + 1 < spec.count.unwrap() {
                r.count += 1;
                return Ok(false);
            }
            let r = self.keys.remove(key).unwrap();
            self.deadlines.remove(&(r.deadline, key.to_owned()));
            if !hit || spec.pattern == Pattern::Without {
                return Ok(false);
            }
            row.0.push(S::Int(i64::try_from(t - r.since).unwrap()));
            return Ok(true);
        }
        if consecutive && spec.count == Some(1) {
            row.0.push(S::Int(0));
            return Ok(true);
        }
        if self.keys.len() >= spec.max_keys {
            return Err("track max_keys exceeded");
        }
        let deadline = t
            .checked_add(spec.duration_ms.unwrap_or(spec.ttl_ms))
            .ok_or("track deadline overflow")?;
        self.deadlines.insert((deadline, key.to_owned()));
        self.keys.insert(
            key.to_owned(),
            Register {
                since: t,
                deadline,
                count: 1,
                snapshot: (spec.pattern == Pattern::Without).then(|| (row.clone(), missing)),
            },
        );
        Ok(false)
    }
}
