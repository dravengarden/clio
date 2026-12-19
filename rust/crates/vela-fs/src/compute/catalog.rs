use super::super::SegmentMeta;
use crate::summary::{Record, fields_of};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    borrow::Borrow,
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    path::Path,
};
use vela_compute::{Code, PhysicalPlan, Scalar};
use vela_core::FieldView;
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
/// Names of [`Field::types`], in the order of [`Building::types`].
const TYPES: [&str; 8] = [
    "string", "null", "bool", "int", "double", "uint", "object", "array",
];
const TEXT: usize = 0;
fn type_of(value: &Value) -> usize {
    match value {
        Value::String(_) => TEXT,
        Value::Null => 1,
        Value::Bool(_) => 2,
        Value::Number(n) if n.is_i64() => 3,
        Value::Number(n) if n.is_f64() => 4,
        Value::Number(_) => 5,
        Value::Object(_) => 6,
        Value::Array(_) => 7,
    }
}

/// A [`Field`] whose frequent counts are cheap.
#[derive(Default)]
struct Building {
    field: Field,
    types: [u64; TYPES.len()],
}
impl Building {
    /// `count` more records have a value of this type.
    fn count(&mut self, ty: usize, count: u64) {
        self.types[ty] += count;
    }

    /// Note a value, apart from its count.
    fn value(&mut self, value: &Value) {
        self.field.zone(value);
        if self.open() {
            let mut h = DefaultHasher::new();
            value.hash(&mut h);
            self.field.distinct.insert(h.finish());
        }
    }
    /// Whether the value of a text still matters.
    fn open(&self) -> bool {
        self.field.distinct.len() <= 128
    }
    fn text(&mut self, text: &str) {
        if self.open() {
            self.value(&Value::from(text));
        }
    }

    /// Note a value, whose type this is.
    fn view(&mut self, value: &FieldView) -> usize {
        match value {
            FieldView::Text(text) => {
                self.text(text);
                TEXT
            }
            FieldView::Other(value) => {
                self.value(value);
                type_of(value)
            }
        }
    }

    fn structural(&mut self, text: &str) {
        self.count(TEXT, 1);
        if let Some(count) = self.field.top.get_mut(text) {
            *count += 1;
            return;
        }
        self.text(text);
        if self.field.omit {
            return;
        }
        if text.len() > 128 || text.chars().any(char::is_control) || self.field.top.len() >= 128 {
            self.field.top.clear();
            self.field.omit = true;
        } else {
            self.field.top.insert(text.to_owned(), 1);
        }
    }

    fn finish(mut self) -> Field {
        self.field.present = self.types.iter().sum();
        self.field.types = TYPES
            .into_iter()
            .zip(self.types)
            .filter(|&(_, count)| count > 0)
            .map(|(ty, count)| (ty.to_owned(), count))
            .collect();
        self.field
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
    fields: Vec<(Box<str>, Building)>,
    places: crate::raw::fold::Map<Box<str>, usize>,
    total: u64,
    capped: bool,
}
/// Distinct fields of a catalog. Attributes after that are left out.
const MAX_FIELDS: usize = 512;

impl CatalogBuilder {
    /// Where the field `prefix` + `name` is. `None` if it is new and there are
    /// too many.
    fn field(&mut self, at: &mut usize, prefix: &str, name: &str) -> Option<usize> {
        let expected = self
            .fields
            .get(*at)
            .is_some_and(|(have, _)| have.strip_prefix(prefix) == Some(name));
        if !expected {
            let path: Box<str> = [prefix, name].concat().into();
            *at = if let Some(&place) = self.places.get(&path) {
                place
            } else if self.fields.len() >= MAX_FIELDS && !prefix.is_empty() {
                return None;
            } else {
                self.places.insert(path.clone(), self.fields.len());
                self.fields.push((path, Building::default()));
                self.fields.len() - 1
            };
        }
        *at += 1;
        Some(*at - 1)
    }

    fn attribute(&mut self, at: &mut usize, name: &str) -> Option<usize> {
        let place = (!name.is_empty() && name.len() <= 256)
            .then(|| self.field(at, "attributes.", name))
            .flatten();
        self.capped |= place.is_none();
        place
    }

    pub(crate) fn observe(&mut self, row: &vela_core::Row, event: Option<&str>) {
        self.record(&Record::of(row, event), &fields_of(row));
    }

    pub(crate) fn record<K: Borrow<str>>(&mut self, record: &Record, fields: &[(K, FieldView)]) {
        self.total += 1;
        let mut at = 0;
        for (name, text) in [
            ("service", Some(record.service)),
            ("level", Some(record.level.as_str())),
            ("event_name", record.event),
            ("trace_id", record.trace_id),
            ("msg", Some(record.msg)),
        ] {
            if let Some(text) = text
                && let Some(place) = self.field(&mut at, "", name)
            {
                let field = &mut self.fields[place].1;
                if matches!(name, "service" | "level" | "event_name") {
                    field.structural(text);
                } else {
                    field.count(TEXT, 1);
                    field.text(text);
                }
            }
        }
        if let Some(place) = self.field(&mut at, "", "ts_ms") {
            let field = &mut self.fields[place].1;
            let ts_ms = record.ts_ms.into();
            field.count(type_of(&ts_ms), 1);
            field.value(&ts_ms);
        }
        for (name, value) in fields {
            if let Some(place) = self.attribute(&mut at, name.borrow()) {
                let field = &mut self.fields[place].1;
                let ty = field.view(value);
                field.count(ty, 1);
            }
        }
    }

    /// Whether a record can have `count` fields more without being left out.
    pub(crate) fn has_room(&self, count: usize) -> bool {
        self.fields.len() + count + 6 <= MAX_FIELDS
    }

    /// Note fields that many records have with the same value. [`Self::repeat`]
    /// counts them.
    pub(crate) fn places(&mut self, fields: &[(String, FieldView)]) -> Vec<(usize, usize)> {
        let mut at = 0;
        fields
            .iter()
            .filter_map(|(name, value)| {
                let place = self.attribute(&mut at, name)?;
                Some((place, self.fields[place].1.view(value)))
            })
            .collect()
    }
    /// `records` had the fields at these [`Self::places`].
    pub(crate) fn repeat(&mut self, places: &[(usize, usize)], records: u64) {
        for &(at, ty) in places {
            self.fields[at].1.count(ty, records);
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
                .map(|(name, field)| (name.into(), field.finish()))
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
        if meta.version >= 8 {
            let (file, footer) = meta.columns_of(path)?;
            let footer = crate::col::file::Footer::decode(footer).ok()?;
            let raw = crate::col::file::Reader::new(file)
                .ok()?
                .catalog(&footer)
                .ok()?;
            pace.batch(raw.len());
            let c: Self = serde_json::from_slice(&raw).ok()?;
            return (c.total == meta.record_count && c.fields.len() <= 518).then_some(c);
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
