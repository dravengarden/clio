//! Deterministic compute. All time bounds are supplied by the author.
mod burn;
pub use burn::*;
pub mod metric;
#[doc(hidden)]
pub mod pool;
mod track;
pub use track::*;
mod limits;
pub use limits::*;
mod live;
pub use live::*;
mod reduce;
mod vm;
pub use reduce::*;
pub use vm::*;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
pub const MAX_STATE: usize = 32 << 20;
pub const MAX_TEXT: usize = 1024;
pub const MAX_CODE: usize = 128;
pub const MAX_PLAN: usize = 65536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Type {
    Bool,
    Int,
    Double,
    String,
    Bytes,
    Timestamp,
    Duration,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    Exclude,
    #[default]
    Unknown,
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub attr: String,
    #[serde(rename = "type")]
    pub ty: Type,
    #[serde(default)]
    pub missing: Policy,
    #[serde(default)]
    pub invalid: Policy,
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Count,
    CountIf,
    Sum,
    Min,
    Max,
    First,
    Last,
    Histogram,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reducer {
    pub op: Op,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expr: Option<String>,
    #[serde(default)]
    pub bounds: Vec<f64>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub width_ms: u64,
    #[serde(default)]
    pub offset_ms: u64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanV1 {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burn_rate: Option<BurnRateSpec>,
    pub version: u8,
    #[serde(default = "profile")]
    pub profile: String,
    #[serde(default)]
    pub fields: BTreeMap<String, Binding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub select: Option<String>,
    pub track: Option<Track>,
    #[serde(default)]
    pub populations: BTreeMap<String, String>,
    #[serde(default)]
    pub group_by: Vec<String>,
    pub reduce: BTreeMap<String, Reducer>,
    #[serde(default)]
    pub windows: BTreeMap<String, Window>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evaluation_ms: Option<u64>,
    #[serde(default)]
    pub post: BTreeMap<String, String>,
    #[serde(default = "groups")]
    pub max_groups: usize,
    #[serde(default = "budget")]
    pub memory_bytes: usize,
}
fn profile() -> String {
    "cel-v1".into()
}
fn groups() -> usize {
    128
}
fn budget() -> usize {
    MAX_STATE
}

#[derive(Debug, Serialize, Clone)]
pub struct Diagnostic {
    pub code: &'static str,
    pub path: String,
    pub span: [usize; 2],
    pub suggestion: String,
}

#[derive(Debug, Serialize)]
pub struct CheckedLogicalPlan {
    pub plan: PlanV1,
    pub slots: BTreeMap<String, SlotId>,
    pub outputs: BTreeMap<String, Type>,
    pub ranges: BTreeMap<String, (u64, u64)>,
    pub state_bytes: usize,
    pub lints: Vec<Diagnostic>,
}

#[derive(Debug, Serialize)]
pub struct PhysicalPlan {
    pub logical: CheckedLogicalPlan,
    pub predicate: Option<Program>,
    pub track: Option<Automaton>,
    pub populations: Vec<Program>,
    pub keys: Vec<SlotId>,
    pub reductions: Vec<Option<Program>>,
    pub post: Vec<Program>,
}
impl PhysicalPlan {
    #[must_use]
    pub fn intersects(&self, min: u64, max: u64) -> bool {
        self.logical
            .ranges
            .values()
            .any(|&(lo, hi)| max >= lo && min <= hi)
    }
    #[must_use]
    pub fn row(&self) -> RowSlots {
        RowSlots(vec![Scalar::Missing; self.logical.slots.len()])
    }
}

#[derive(Clone, Debug)]
pub struct RowSlots(pub Vec<Scalar>);
impl RowSlots {
    pub fn project(&mut self, plan: &PhysicalPlan, row: &vela_core::Row, event: Option<&str>) {
        for (slot, b) in self.0.iter_mut().zip(plan.logical.plan.fields.values()) {
            *slot = match b.attr.as_str() {
                "service" => Scalar::text(&row.service),
                "level" => Scalar::text(row.level.as_str()),
                "event_name" => event.map_or(Scalar::Missing, Scalar::text),
                "ts_ms" => i64::try_from(row.ts_ms).map_or(Scalar::Invalid, Scalar::Int),
                "trace_id" => row
                    .trace_id
                    .as_deref()
                    .map_or(Scalar::Missing, Scalar::text),
                "msg" => Scalar::text(&row.msg),
                key => row
                    .fields
                    .get(key.strip_prefix("attributes.").unwrap_or(key))
                    .map_or(Scalar::Missing, Scalar::from_json),
            }
        }
    }
}
