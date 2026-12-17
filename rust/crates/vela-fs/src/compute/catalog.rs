use super::super::SegmentMeta;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    hash::{DefaultHasher, Hash, Hasher},
    path::Path,
};
use vela_compute::{Code, PhysicalPlan, Scalar};
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Field {
    pub min: Option<Value>,
    pub max: Option<Value>,
    pub types: BTreeMap<String, u64>,
    pub present: u64,
    pub distinct: BTreeSet<u64>,
    pub top: BTreeMap<String, u64>,
    omit: bool,
}
impl Field {
    /// Count a value of a structural field that [`Self::add`] has seen before.
    fn add_again(&mut self, s: &str) -> bool {
        let Some(count) = self.top.get_mut(s) else {
            return false;
        };
        *count += 1;
        self.present += 1;
        *self.types.get_mut("string").expect("has text") += 1;
        true
    }

    fn add(&mut self, ty: &'static str, value: &Value, structural: bool) {
        self.present += 1;
        if let Some(count) = self.types.get_mut(ty) {
            *count += 1;
        } else {
            self.types.insert(ty.into(), 1);
        }
        self.zone(value);
        if self.distinct.len() <= 128 {
            let mut h = DefaultHasher::new();
            value.hash(&mut h);
            self.distinct.insert(h.finish());
        }
        if structural && !self.omit {
            let s = value.as_str().unwrap();
            if s.len() > 128
                || s.chars().any(char::is_control)
                || (self.top.len() >= 128 && !self.top.contains_key(s))
            {
                self.top.clear();
                self.omit = true;
            } else if let Some(count) = self.top.get_mut(s) {
                *count += 1;
            } else {
                self.top.insert(s.to_owned(), 1);
            }
        }
    }
}

impl Field {
    fn zone(&mut self, v: &Value) {
        if !v.is_number() {
            return;
        }
        if self.min.as_ref().is_none_or(|n| numeric_lt(v, n)) {
            self.min = Some(v.clone());
        }
        if self.max.as_ref().is_none_or(|n| numeric_lt(n, v)) {
            self.max = Some(v.clone());
        }
    }
}
// Numeric zones span mixed JSON number types. Comparing scalar enum
// discriminants or converting wide integers to double loses ordering.
fn numeric_lt(a: &Value, b: &Value) -> bool {
    let integer = |n: &Value| {
        n.as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from))
    };
    match (integer(a), integer(b)) {
        (Some(x), Some(y)) => x < y,
        (Some(x), None) => x < (b.as_f64().unwrap().ceil() as i128),
        (None, Some(y)) => (a.as_f64().unwrap().floor() as i128) < y,
        (None, None) => a.as_f64() < b.as_f64(),
    }
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Catalog {
    pub fields: BTreeMap<String, Field>,
    pub total: u64,
    pub capped: bool,
    seal: u64,
}
/// Builds a [`Catalog`]. Records of one stream mostly have the same fields in
/// the same order, so each field is first looked for where the last one was.
#[derive(Default)]
pub struct CatalogBuilder {
    fields: Vec<(Box<str>, Field)>,
    places: HashMap<Box<str>, usize>,
    total: u64,
    capped: bool,
}
impl CatalogBuilder {
    /// The field `prefix` + `name`. `None` if it is new and there are too many.
    fn field(&mut self, at: &mut usize, prefix: &str, name: &str) -> Option<&mut Field> {
        let expected = self
            .fields
            .get(*at)
            .is_some_and(|(have, _)| have.strip_prefix(prefix) == Some(name));
        if !expected {
            let path: Box<str> = [prefix, name].concat().into();
            *at = if let Some(&place) = self.places.get(&path) {
                place
            } else if self.fields.len() >= 512 && !prefix.is_empty() {
                return None;
            } else {
                self.places.insert(path.clone(), self.fields.len());
                self.fields.push((path, Field::default()));
                self.fields.len() - 1
            };
        }
        *at += 1;
        Some(&mut self.fields[*at - 1].1)
    }

    pub(crate) fn observe(&mut self, row: &vela_core::Row, event: Option<&str>) {
        self.total += 1;
        let mut at = 0;
        for (name, text) in [
            ("service", Some(row.service.as_str())),
            ("level", Some(row.level.as_str())),
            ("event_name", event),
            ("trace_id", row.trace_id.as_deref()),
            ("msg", Some(row.msg.as_str())),
        ] {
            if let Some(s) = text
                && let Some(field) = self.field(&mut at, "", name)
            {
                let structural = matches!(name, "service" | "level" | "event_name");
                if structural && field.add_again(s) {
                    continue;
                }
                if structural || field.distinct.len() <= 128 {
                    field.add("string", &Value::from(s), structural);
                } else {
                    // Only the type still counts for this value.
                    field.add("string", &Value::Null, false);
                }
            }
        }
        if let Some(field) = self.field(&mut at, "", "ts_ms") {
            let int = i64::try_from(row.ts_ms).is_ok();
            field.add(if int { "int" } else { "uint" }, &row.ts_ms.into(), false);
        }
        for (k, v) in &row.fields {
            if k.len() > 256 || k.is_empty() {
                self.capped = true;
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
            if let Some(field) = self.field(&mut at, "attributes.", k) {
                field.add(ty, v, false);
            } else {
                self.capped = true;
            }
        }
    }

    /// Source chains expose the compatibility code as the event name.
    pub fn observe_source(&mut self, row: &vela_core::Row) {
        self.observe(row, row.code.as_deref());
    }

    #[must_use]
    pub fn finish(self) -> Catalog {
        Catalog {
            fields: self
                .fields
                .into_iter()
                .map(|(name, field)| (name.into(), field))
                .collect(),
            total: self.total,
            capped: self.capped,
            seal: 0,
        }
    }
}
impl Catalog {
    pub(super) fn merge(&mut self, other: Self) {
        self.total += other.total;
        self.capped |= other.capped;
        for (k, f) in other.fields {
            if self.fields.len() >= 512
                && k.starts_with("attributes.")
                && !self.fields.contains_key(&k)
            {
                self.capped = true;
                continue;
            }
            let dst = self.fields.entry(k).or_default();
            dst.present += f.present;
            for (ty, n) in f.types {
                *dst.types.entry(ty).or_default() += n;
            }
            for v in f.distinct {
                if dst.distinct.len() > 128 {
                    break;
                }
                dst.distinct.insert(v);
            }
            for v in [f.min, f.max].iter().flatten() {
                dst.zone(v);
            }
            dst.omit |= f.omit;
            for (v, n) in f.top {
                *dst.top.entry(v).or_default() += n;
            }
            if dst.omit || dst.top.len() > 128 {
                dst.omit = true;
                dst.top.clear();
            }
        }
    }
    // Bind the extension to the original v5 seal. Legacy readers can ignore
    // it and continue validating the original canonical metadata checksum.
    pub(crate) fn seal(&mut self, base: u64) {
        self.seal = 0;
        self.seal = serde_json::to_vec(&(base, &self))
            .unwrap()
            .iter()
            .fold(0xcbf2_9ce4_8422_2325, |h, b| {
                (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
            });
    }
    pub(super) fn load(path: &Path, meta: &SegmentMeta, pace: &super::Pacer) -> Option<Self> {
        #[derive(Deserialize)]
        struct Extra {
            catalog: Catalog,
        }
        let name = meta.file.strip_suffix(".jsonl.zst")?;
        if path.file_name()?.to_str()? != meta.file {
            return None;
        }
        let raw = super::bounded(
            &path.with_file_name(format!("{name}.idx.json")),
            4 << 20,
            Some(pace),
        )
        .ok()?;
        let mut c = serde_json::from_slice::<Extra>(&raw).ok()?.catalog;
        let seal = c.seal;
        c.seal(meta.meta_checksum?);
        (c.seal == seal && c.total == meta.record_count && c.fields.len() <= 518).then_some(c)
    }
    pub(super) fn excludes(&self, p: &PhysicalPlan) -> bool {
        // Only skip if all projected fields are present and well typed.
        // Otherwise pruning would hide drift or unknown-selection diagnostics.
        for b in p.logical.plan.fields.values() {
            let Some(f) = self.fields.get(&b.attr) else {
                return false;
            };
            if !matches!(b.ty, vela_compute::Type::Int | vela_compute::Type::Double)
                || f.types.len() != 1
                || f.types.get(if b.ty == vela_compute::Type::Int {
                    "int"
                } else {
                    "double"
                }) != Some(&self.total)
            {
                return false;
            }
        }
        p.predicate.as_ref().is_some_and(|pred| {
            pred.tests.iter().any(|test| {
                let b = p.logical.plan.fields.values().nth(test.0 as usize).unwrap();
                let f = &self.fields[&b.attr];
                let (Some(min), Some(max)) = (&f.min, &f.max) else {
                    return false;
                };
                let (lo, hi) = (Scalar::from_json(min), Scalar::from_json(max));
                let v = &test.2;
                match test.1 {
                    Code::Lt => lo >= *v,
                    Code::Le => lo > *v,
                    Code::Gt => hi <= *v,
                    Code::Ge => hi < *v,
                    Code::Eq => lo > *v || hi < *v,
                    Code::Ne => lo == *v && hi == *v,
                    _ => false,
                }
            })
        })
    }
}

#[test]
fn mixed_numeric_extrema_are_exact() {
    let mut f = Field::default();
    for n in [
        Value::from(9_007_199_254_740_993_i64),
        Value::from(-1.5),
        Value::from(9_007_199_254_740_992_f64),
        Value::from(-1),
    ] {
        f.zone(&n);
    }
    assert_eq!(f.min, Some(Value::from(-1.5)));
    assert_eq!(f.max, Some(Value::from(9_007_199_254_740_993_i64)));
}
