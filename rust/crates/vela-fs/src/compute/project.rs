use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::{borrow::Cow, collections::BTreeMap, fmt};
use vela_compute::{PhysicalPlan, RowSlots, Scalar as S};
use vela_core::{Line, LogRecord, MAX_FILE_DEFS, Severity, classify, severity_from_number};

// Borrow ordinary keys from the input buffer. Escaped keys are compared
// after JSON unescaping, just like the reference decoder.
#[derive(serde::Deserialize)]
struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

// Consume unselected JSON with full string, number and nesting validation.
// IgnoredAny alone accepts invalid surrogate pairs and out-of-range numbers.
struct ScalarSeed(bool);
impl<'de> DeserializeSeed<'de> for ScalarSeed {
    type Value = S;
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<S, D::Error> {
        d.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for ScalarSeed {
    type Value = S;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("attribute value")
    }
    fn visit_bool<E>(self, b: bool) -> Result<S, E> {
        Ok(S::Bool(b))
    }
    fn visit_str<E>(self, s: &str) -> Result<S, E> {
        Ok(if self.0 { S::text(s) } else { S::Invalid })
    }
    fn visit_i64<E>(self, n: i64) -> Result<S, E> {
        Ok(S::Int(n))
    }
    fn visit_u64<E>(self, n: u64) -> Result<S, E> {
        Ok(i64::try_from(n).map_or(S::Invalid, S::Int))
    }
    fn visit_f64<E>(self, n: f64) -> Result<S, E> {
        Ok(S::Double(n))
    }
    fn visit_unit<E>(self) -> Result<S, E> {
        Ok(S::Invalid)
    }
    fn visit_map<M: MapAccess<'de>>(self, mut m: M) -> Result<S, M::Error> {
        while m.next_key_seed(ScalarSeed(false))?.is_some() {
            m.next_value_seed(ScalarSeed(false))?;
        }
        Ok(S::Invalid)
    }
    fn visit_seq<M: SeqAccess<'de>>(self, mut m: M) -> Result<S, M::Error> {
        while m.next_element_seed(ScalarSeed(false))?.is_some() {}
        Ok(S::Invalid)
    }
}

pub(super) struct Projection<'a> {
    plan: &'a PhysicalPlan,
    row: RowSlots,
    attrs: BTreeMap<&'a str, usize>,
    defs: BTreeMap<u32, Vec<(usize, S)>>,
    cache_bytes: usize,
}
impl<'a> Projection<'a> {
    pub(super) fn new(plan: &'a PhysicalPlan) -> Self {
        let attrs = plan
            .logical
            .plan
            .fields
            .values()
            .enumerate()
            .filter_map(|(i, b)| Some((b.attr.strip_prefix("attributes.")?, i)))
            .collect();
        Self {
            plan,
            row: plan.row(),
            attrs,
            defs: BTreeMap::new(),
            cache_bytes: 0,
        }
    }
    pub(super) fn line(&mut self, s: &str, push: &mut impl FnMut(u64, &mut RowSlots)) -> bool {
        if s.trim().is_empty() {
            return true;
        }
        self.row.0.fill(S::Missing);
        if !s.contains("\"vela_def\"")
            && !s.contains("\"clio_def\"")
            && (s.contains("\"received_unix_nano\"") || s.contains("\"vela_c\""))
        {
            let mut de = serde_json::Deserializer::from_str(s);
            if let Ok(header) = serde::Deserializer::deserialize_map(&mut de, &mut *self)
                && de.end().is_ok()
            {
                let t = header.time;
                let mut ok = true;
                let definition = header.res.and_then(|id| self.defs.get(&id));
                if header.res.is_some() && definition.is_none() {
                    ok = false;
                }
                for (i, b) in self.plan.logical.plan.fields.values().enumerate() {
                    let value = match b.attr.as_str() {
                        "level" => S::text(header.level.as_str()),
                        "service" => S::text("unknown"),
                        "ts_ms" => S::Int(i64::try_from(t).unwrap()),
                        "trace_id" => header.trace.clone(),
                        "msg" if header.msg == S::Missing => S::text(""),
                        "msg" => header.msg.clone(),
                        "event_name" => header.event.clone(),
                        "attributes.event_name" if self.row.0[i] == S::Missing => {
                            header.event.clone()
                        }
                        "attributes.span_id" if header.span != S::Missing => header.span.clone(),
                        _ => continue,
                    };
                    self.row.0[i] = value;
                }
                if let Some(def) = definition {
                    for (i, v) in def {
                        self.row.0[*i] = v.clone();
                    }
                }
                push(t, &mut self.row);
                return ok;
            }
        }
        // Compatibility fallback for legacy and unusual records, including
        // non-string bodies when the plan explicitly requests msg.
        match classify(s) {
            Some(Line::UnknownKind | Line::Epoch(..)) => true,
            Some(Line::Definition(id, def)) => {
                if self.defs.len() >= MAX_FILE_DEFS && !self.defs.contains_key(&id) {
                    return true;
                }
                self.row
                    .project(self.plan, &LogRecord::default().to_row(Some(&def)), None);
                let projected: Vec<_> = self
                    .plan
                    .logical
                    .plan
                    .fields
                    .values()
                    .enumerate()
                    .filter(|(i, b)| {
                        self.row.0[*i] != S::Missing
                            && (b.attr == "service"
                                || b.attr.starts_with("attributes.resource.")
                                || b.attr.starts_with("attributes.scope."))
                    })
                    .map(|(i, _)| (i, self.row.0[i].clone()))
                    .collect();
                let size = |items: &Vec<(usize, S)>| {
                    128 + items.capacity() * 48
                        + items
                            .iter()
                            .map(|(_, v)| {
                                if let S::String(t) = v {
                                    t.len() + 32
                                } else {
                                    0
                                }
                            })
                            .sum::<usize>()
                };
                if let Some(old) = self.defs.remove(&id) {
                    self.cache_bytes -= size(&old);
                }
                if self.cache_bytes + size(&projected) > 2 << 20 {
                    return false;
                }
                self.cache_bytes += size(&projected);
                self.defs.insert(id, projected);
                true
            }
            Some(Line::Legacy(row)) => {
                self.row.project(self.plan, &row, row.code.as_deref());
                push(row.ts_ms, &mut self.row);
                true
            }
            Some(Line::Record(rec)) => {
                let (event, res) = (rec.event_name.clone(), rec.res);
                let row = rec.into_row(None);
                self.row.project(self.plan, &row, event.as_deref());
                let definition = res.and_then(|id| self.defs.get(&id));
                if let Some(def) = definition {
                    for (i, v) in def {
                        self.row.0[*i] = v.clone();
                    }
                }
                push(row.ts_ms, &mut self.row);
                res.is_none() || definition.is_some()
            }
            None => false,
        }
    }
}
pub(super) struct Header {
    time: u64,
    res: Option<u32>,
    level: Severity,
    trace: S,
    span: S,
    event: S,

    msg: S,
}

struct Attributes<'a, 'b>(&'a mut Projection<'b>);
impl<'de> DeserializeSeed<'de> for Attributes<'_, '_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_map(self)
    }
}
impl<'de> Visitor<'de> for Attributes<'_, '_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("attributes")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        while let Some(Key(k)) = map.next_key()? {
            let slot = self.0.attrs.get(k.as_ref());
            let mut value = map.next_value_seed(ScalarSeed(slot.is_some()))?;
            if slot.is_some() && matches!(k.as_ref(), "legacy.code" | "legacy.id") {
                match value {
                    S::String(_) => value = S::Missing,
                    // Distinguish an oversize string (moved by to_row)
                    // from another invalid scalar via the full decoder.
                    S::Invalid => return Err(M::Error::custom("legacy attribute")),
                    _ => {}
                }
            }
            if let Some(i) = slot {
                self.0.row.0[*i] = value;
            }
        }
        Ok(())
    }
}

impl<'de> Visitor<'de> for &mut Projection<'_> {
    type Value = Header;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("stored log record")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Header, M::Error> {
        let mut received = None;
        let mut compact = None;
        let mut source = None;
        let mut observed = None;
        let mut severity = None;
        let mut text = None;
        let mut header = Header {
            time: 0,
            res: None,
            level: Severity::Info,
            trace: S::Missing,
            span: S::Missing,
            event: S::Missing,

            msg: S::Missing,
        };
        let mut seen = 0_u32;
        while let Some(Key(k)) = map.next_key()? {
            let string = |s: Option<String>| s.as_deref().map_or(S::Missing, S::text);
            let bit = match k.as_ref() {
                "received_unix_nano" => {
                    received = Some(map.next_value::<u64>()?);
                    1
                }
                "vela_c" => {
                    compact = Some(map.next_value::<vela_core::compact::Compact>()?);
                    1
                }
                "time_unix_nano" => {
                    source = map.next_value::<Option<u64>>()?;
                    2
                }
                "observed_time_unix_nano" => {
                    observed = map.next_value::<Option<u64>>()?;
                    4
                }
                "severity_number" => {
                    severity = map.next_value::<Option<u8>>()?;
                    8
                }
                "severity_text" => {
                    text = map.next_value::<Option<String>>()?;
                    16
                }
                "trace_id" => {
                    header.trace = string(map.next_value()?);
                    32
                }
                "span_id" => {
                    header.span = string(map.next_value()?);
                    64
                }
                "event_name" => {
                    header.event = string(map.next_value()?);
                    128
                }
                "res" => {
                    header.res = map.next_value()?;
                    256
                }
                "attributes" => {
                    map.next_value_seed(Attributes(self))?;
                    512
                }
                "flags" => {
                    map.next_value::<u32>()?;
                    1024
                }
                "dropped_attributes_count" => {
                    map.next_value::<u32>()?;
                    2048
                }
                "vela_service_id" => {
                    map.next_value::<Option<String>>()?;
                    4096
                }
                "body" => {
                    if self
                        .plan
                        .logical
                        .plan
                        .fields
                        .values()
                        .any(|b| b.attr == "msg")
                    {
                        header.msg =
                            S::text(&map.next_value::<Option<String>>()?.unwrap_or_default());
                    } else {
                        map.next_value_seed(ScalarSeed(false))?;
                    }
                    8192
                }
                _ => {
                    map.next_value::<serde::de::IgnoredAny>()?;
                    0
                }
            };
            if seen & bit != 0 {
                return Err(M::Error::custom("duplicate record field"));
            }
            seen |= bit;
        }
        if let Some(compact) = compact {
            use vela_core::compact as c;
            // Restoring changes nothing here but the event name and members
            // of `otel.span`, which the full decoder restores when asked for.
            if compact.mask & c::SPAN_BITS != 0 && self.attrs.contains_key(c::SPAN) {
                return Err(M::Error::custom("restore otel.span"));
            }
            if compact.mask & c::EVENT != 0 {
                if header.event != S::Missing {
                    return Err(M::Error::custom("inconsistent compact record"));
                }
                header.event = S::text(c::SPAN);
            }
            received = Some(compact.received);
        }
        let received = received.ok_or_else(|| M::Error::missing_field("received_unix_nano"))?;
        header.time = source
            .filter(|n| *n > 0)
            .or(observed.filter(|n| *n > 0))
            .unwrap_or(received)
            / 1_000_000;
        header.level = severity
            .filter(|n| *n > 0)
            .map(severity_from_number)
            .or_else(|| text.and_then(|s| Severity::parse(&s.to_ascii_lowercase())))
            .unwrap_or(Severity::Info);
        Ok(header)
    }
}
