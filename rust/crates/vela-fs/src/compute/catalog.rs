use super::super::SegmentMeta;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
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
fn field_mut<'a>(fields: &'a mut BTreeMap<String, Field>, name: &str) -> &'a mut Field {
    if !fields.contains_key(name) {
        fields.insert(name.to_owned(), Field::default());
    }
    fields.get_mut(name).expect("inserted above")
}
impl Catalog {
    pub(crate) fn observe(&mut self, row: &vela_core::Row, event: Option<&str>) {
        let Self {
            fields,
            total,
            capped,
            ..
        } = self;
        *total += 1;
        for (name, text) in [
            ("service", Some(row.service.as_str())),
            ("level", Some(row.level.as_str())),
            ("event_name", event),
            ("trace_id", row.trace_id.as_deref()),
            ("msg", Some(row.msg.as_str())),
        ] {
            if let Some(s) = text {
                let structural = matches!(name, "service" | "level" | "event_name");
                let field = field_mut(fields, name);
                if structural || field.distinct.len() <= 128 {
                    field.add("string", &Value::from(s), structural);
                } else {
                    // Only the type still counts for this value.
                    field.add("string", &Value::Null, false);
                }
            }
        }
        field_mut(fields, "ts_ms").add(
            if i64::try_from(row.ts_ms).is_ok() {
                "int"
            } else {
                "uint"
            },
            &row.ts_ms.into(),
            false,
        );
        let mut path = String::from("attributes.");
        for (k, v) in &row.fields {
            if k.len() > 256 || k.is_empty() {
                *capped = true;
                continue;
            }
            path.truncate("attributes.".len());
            path.push_str(k);
            if fields.len() >= 512 && !fields.contains_key(&path) {
                *capped = true;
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
            field_mut(fields, &path).add(ty, v, false);
        }
    }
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
