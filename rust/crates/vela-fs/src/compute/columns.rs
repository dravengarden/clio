//! Plans on the columns of a block, without putting its lines together.
//!
//! The result is that of decoding the lines. What is rare enough not to be
//! worth a second implementation is refused, and those lines are decoded:
//! records in an older form, ids that change their definition, attributes that
//! stand for something else, and filter expressions.

use crate::blocks::Blocks;
use crate::col::damaged;
use crate::col::file::{Footer, Reader};
use crate::col::shred::{Column, ColumnId, Got, Part, Places, SPAN, Value, Values};
use crate::col::text::Texts;
use crate::prefilter::IgnoreCase;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use vela_compute::{Pacer, PhysicalPlan, RowSlots, Scalar as S};
use vela_core::{Line, QuerySpec, Severity, classify, compact, severity_from_number};

/// Combinations of two values up to this are numbered without hashing.
const SMALL_TABLE: usize = 1 << 14;

/// Where a field of a plan, or a member of a condition, comes from.
#[derive(Debug, Clone, PartialEq)]
enum Origin {
    Service,
    Level,
    Time,
    Message,
    Event,
    Trace,
    Span,
    /// A member of the definition.
    Defined(String),
    /// An attribute by the number of its name. `None` is in no record.
    Attribute(Option<u32>),
}

impl Origin {
    /// Of a member of the fields of a record.
    fn field(footer: &Footer, name: &str) -> Option<Self> {
        Some(match name {
            // An object, and attributes that a record shows elsewhere.
            SPAN | "legacy.code" | "legacy.id" => return None,
            _ => {
                let attribute = footer.attribute(name);
                let other = match name {
                    "span_id" => Self::Span,
                    "event_name" => Self::Event,
                    _ if name.starts_with("resource.") || name.starts_with("scope.") => {
                        Self::Defined(name.to_owned())
                    }
                    _ => return Some(Self::Attribute(attribute)),
                };
                // Which of the two a record shows is up to the record.
                if attribute.is_some() {
                    return None;
                }
                other
            }
        })
    }
}

/// What a plan and a query need of one segment.
pub(super) struct Columnar<'a> {
    footer: &'a Footer,
    plan: &'a PhysicalPlan,
    spec: &'a QuerySpec,
    origins: Vec<Origin>,
    equal: Vec<(Origin, &'a str)>,
    contains: Option<IgnoreCase>,
    /// The definition of each id.
    definitions: HashMap<u64, Definition>,
    reader: Reader,
}

/// What the records with one definition have because of it.
struct Definition {
    number: u32,
    service: String,
    fields: BTreeMap<String, serde_json::Value>,
}
impl Definition {
    fn parse(number: u32, line: &str) -> Option<Self> {
        let Some(Line::Definition(_, definition)) = classify(line) else {
            return None;
        };
        let fields = definition.row_fields();
        Some(Self {
            number,
            service: definition.row_service().to_owned(),
            fields: fields.map(|(name, value)| (name, value.clone())).collect(),
        })
    }
}
/// The service of records without a definition.
const NO_SERVICE: &str = "unknown";

/// A column by rows: the place of each value, and the values.
struct Cells<'c> {
    places: Cow<'c, Places>,
    data: Data<'c>,
}
#[derive(Clone, Copy)]
enum Data<'c> {
    Texts(&'c Texts),
    Values(&'c Values),
}

fn text(bytes: &[u8]) -> io::Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| damaged())
}
fn parse(bytes: &[u8]) -> io::Result<serde_json::Value> {
    serde_json::from_slice(bytes).map_err(|_| damaged())
}

/// A value as decoding its line gives it.
enum Decoded<'a> {
    Text(Cow<'a, str>),
    Other(serde_json::Value),
}
impl<'a> Decoded<'a> {
    fn of(value: Got<'a>) -> io::Result<Self> {
        Ok(match value {
            Got::Digits(number) => Self::Text(number.to_string().into()),
            Got::Value(Value::Text(bytes)) => Self::Text(text(bytes)?.into()),
            Got::Value(Value::Int(number)) => Self::Other(number.into()),
            Got::Value(Value::Bool(bool)) => Self::Other(bool.into()),
            Got::Value(Value::Float(bytes) | Value::Json(bytes)) => match parse(bytes)? {
                serde_json::Value::String(text) => Self::Text(text.into()),
                other => Self::Other(other),
            },
        })
    }
    fn scalar(&self) -> S {
        match self {
            Self::Text(text) => S::text(text),
            Self::Other(value) => S::from_json(value),
        }
    }
    /// The message of a record with this body.
    fn message(self) -> Cow<'a, str> {
        match self {
            Self::Text(text) => text,
            Self::Other(serde_json::Value::Null) => "".into(),
            Self::Other(value) => value.to_string().into(),
        }
    }
}

impl<'c> Data<'c> {
    fn get(self, at: usize) -> io::Result<Decoded<'c>> {
        match self {
            Self::Texts(texts) => Ok(Decoded::Text(text(texts.get(at))?.into())),
            Self::Values(values) => Decoded::of(values.get(at)),
        }
    }
}

impl Cells<'_> {
    fn get(&self, row: usize) -> io::Result<Option<Decoded<'_>>> {
        self.places.get(row).map(|at| self.data.get(at)).transpose()
    }

    /// Equal numbers for equal values of these rows, and 0 for none. Rows can
    /// have another number in spite of an equal value.
    fn codes(&self, rows: &[u32]) -> Vec<u32> {
        let mut known: HashMap<u64, u32> = HashMap::new();
        rows.iter()
            .map(|&row| {
                let Some(at) = self.places.get(row as usize) else {
                    return 0;
                };
                match self.data {
                    Data::Texts(texts) => texts.code(at) + 1,
                    Data::Values(values) => match values.code(at) {
                        Ok(code) => code + 1,
                        // Numbers, which have no dictionary.
                        Err(number) => {
                            let next = values.codes() + known.len() as u32 + 1;
                            *known.entry(number).or_insert(next)
                        }
                    },
                }
            })
            .collect()
    }

    /// Drop those rows whose value fails `test`, which runs once for each
    /// distinct text.
    fn retain(
        &self,
        rows: &mut Vec<u32>,
        missing: bool,
        mut test: impl FnMut(Decoded<'_>) -> bool,
    ) -> io::Result<()> {
        let codes = self.codes(rows);
        let mut known: Vec<Option<bool>> = Vec::new();
        let mut result = Ok(());
        let mut at = 0;
        rows.retain(|&row| {
            let code = codes[at] as usize;
            at += 1;
            if known.len() <= code {
                known.resize(code + 1, None);
            }
            *known[code].get_or_insert_with(|| match self.get(row as usize) {
                Ok(Some(value)) => test(value),
                Ok(None) => missing,
                Err(err) => {
                    result = Err(err);
                    false
                }
            })
        });
        result
    }
}

/// The columns of one block that were read.
struct Block {
    columns: Vec<(ColumnId, Column)>,
    rows: usize,
    first_ms: u64,
}

impl Block {
    fn column(&self, id: ColumnId) -> Option<&Column> {
        let at = self.columns.binary_search_by_key(&id, |(id, _)| *id).ok()?;
        Some(&self.columns[at].1)
    }
    fn cells(&self, id: ColumnId) -> Option<Cells<'_>> {
        let (places, data) = match self.column(id)? {
            Column::Texts(places, texts) => (places, Data::Texts(texts)),
            Column::Values(places, values) => (places, Data::Values(values)),
            _ => return None,
        };
        Some(Cells {
            places: Cow::Borrowed(places),
            data,
        })
    }
    fn number(&self, part: Part, row: usize) -> Option<u64> {
        match self.column((part, 0))? {
            Column::Numbers(all) => Some(all[row]),
            Column::Optional(places, all) => places.get(row).map(|at| all[at]),
            _ => None,
        }
    }
    fn attribute(&self, name: u32) -> Option<Cells<'_>> {
        if let Some(cells) = self.cells((Part::Attribute, name)) {
            return Some(cells);
        }
        let Column::Rest(rest) = self.column((Part::Rest, 0))? else {
            return None;
        };
        let (_, range) = rest.names.iter().find(|(other, _)| *other == name)?;
        Some(Cells {
            places: Cow::Owned(Places::of(
                self.rows,
                &rest.rows[range.clone()],
                range.start,
            )),
            data: Data::Values(&rest.values),
        })
    }

    /// The event name that a compact record leaves out.
    fn implied_event(&self, row: usize) -> bool {
        self.number(Part::Compact, row)
            .is_some_and(|mask| mask & u64::from(compact::EVENT) != 0)
    }

    fn level(&self, row: usize) -> Severity {
        if let Some(number) = self.number(Part::Severity, row).filter(|&n| n > 0) {
            return severity_from_number(number as u8);
        }
        let Some(Column::Texts(places, texts)) = self.column((Part::SeverityText, 0)) else {
            return Severity::Info;
        };
        let text = places.get(row).map(|at| texts.get(at));
        text.and_then(|text| std::str::from_utf8(text).ok())
            .and_then(|text| Severity::parse(&text.to_ascii_lowercase()))
            .unwrap_or(Severity::Info)
    }
    /// The time of a row, or one that does as well if it was not read.
    fn ms(&self, row: usize) -> u64 {
        self.number(Part::Time, row)
            .map_or(self.first_ms, |ns| ns / 1_000_000)
    }
}

/// What takes the records of a plan.
pub(super) trait Push {
    fn one(&mut self, ts_ms: u64, row: &mut RowSlots);
    /// Whether records that differ in nothing but their time can be counted.
    fn counts(&self) -> bool {
        false
    }
    fn many(&mut self, ts_ms: u64, row: &mut RowSlots, count: u64);
}

impl<'a> Columnar<'a> {
    /// `None` if lines of this segment have to be decoded.
    pub(super) fn new(
        blocks: &'a Blocks,
        plan: &'a PhysicalPlan,
        spec: &'a QuerySpec,
    ) -> Option<Self> {
        let footer = blocks.columns.as_deref()?;
        if spec.filter.is_some()
            || !blocks.is_stable()
            || footer.defined.len() > vela_core::MAX_FILE_DEFS
            || spec.code.is_some() && footer.attribute("legacy.code").is_some()
        {
            return None;
        }
        // Attributes that are not searched as such, or not always.
        if spec.contains.is_some()
            && footer.names.iter().any(|name| {
                let text = &*name.text;
                !name.span
                    && (matches!(text, "legacy.code" | "legacy.id" | "event_name")
                        || text.starts_with("resource.")
                        || text.starts_with("scope."))
            })
        {
            return None;
        }
        let origins = plan
            .logical
            .plan
            .fields
            .values()
            .map(|binding| match binding.attr.as_str() {
                "service" => Some(Origin::Service),
                "level" => Some(Origin::Level),
                "ts_ms" => Some(Origin::Time),
                "msg" => Some(Origin::Message),
                "event_name" => Some(Origin::Event),
                "trace_id" => Some(Origin::Trace),
                other => Origin::field(footer, other.strip_prefix("attributes.")?),
            })
            .collect::<Option<_>>()?;
        let equal = spec
            .field_equals
            .iter()
            .map(|(name, value)| Some((Origin::field(footer, name)?, value.as_str())))
            .collect::<Option<_>>()?;
        Some(Self {
            footer,
            plan,
            spec,
            origins,
            equal,
            contains: match spec.contains.as_deref() {
                None => None,
                Some("") => return None,
                Some(needle) => Some(IgnoreCase::new(needle)),
            },
            definitions: footer
                .defined
                .iter()
                .map(|&(_, id, number)| {
                    let line = &footer.definitions[number as usize];
                    Some((u64::from(id), Definition::parse(number, line)?))
                })
                .collect::<Option<_>>()?,
            reader: blocks.open_columns().ok()?,
        })
    }

    /// Whether a column is needed. `time` is one whether each time matters.
    fn needs(&self, (part, name): ColumnId, time: bool) -> bool {
        let origins = || self.origins.iter().chain(self.equal.iter().map(|e| &e.0));
        let any = |wanted: &[Origin]| origins().any(|origin| wanted.contains(origin));
        let search = self.contains.is_some();
        match part {
            Part::Time => time,
            Part::Severity | Part::SeverityText => {
                self.spec.min_level.is_some() || any(&[Origin::Level])
            }
            Part::Body => search || any(&[Origin::Message]),
            Part::Event | Part::Compact => {
                search || self.spec.code.is_some() || any(&[Origin::Event])
            }
            Part::Trace => any(&[Origin::Trace]),
            Part::Span => search || any(&[Origin::Span]),
            Part::Definition => {
                search
                    || self.spec.service.is_some()
                    || origins()
                        .any(|origin| matches!(origin, Origin::Service | Origin::Defined(_)))
            }
            Part::Attribute => {
                search && !self.footer.names[name as usize].span
                    || any(&[Origin::Attribute(Some(name))])
            }
            Part::Rest => {
                search || origins().any(|origin| matches!(origin, Origin::Attribute(Some(_))))
            }
            _ => false,
        }
    }

    /// Give `push` the matching records of a block. `None` if its lines have to
    /// be decoded, before any record was given.
    pub(super) fn block(
        &mut self,
        number: usize,
        pace: &Pacer,
        push: &mut impl Push,
    ) -> io::Result<Option<()>> {
        let footer = self.footer;
        let (counted, parts) = &footer.blocks[number];
        // Sealing refuses a line that does not decode, so each row is a record.
        // Any other record is in an older form.
        if counted.records != parts.rows as u64 {
            return Ok(None);
        }
        if parts.rows == 0 {
            return Ok(Some(()));
        }
        // Attributes have columns of their own where they are frequent.
        let equal = self.equal.iter().map(|equal| &equal.0);
        let rest = self.contains.is_some()
            || self.origins.iter().chain(equal).any(|origin| {
                matches!(origin, Origin::Attribute(Some(name))
                    if !parts.has((Part::Attribute, *name)))
            });
        let bounds = (counted.min_ts_ms, counted.max_ts_ms);
        let dense = push.counts() && !self.origins.contains(&Origin::Time);
        let time = !dense || self.partial(bounds);
        let wanted = |id: ColumnId| (id.0 != Part::Rest || rest) && self.needs(id, time);
        if !pace.batch(parts.stored(wanted)) {
            return Err(io::Error::other(vela_compute::EXHAUSTED));
        }
        let chosen: BTreeSet<ColumnId> = parts.ids().filter(|&id| wanted(id)).collect();
        let columns = self
            .reader
            .columns(footer, number, |id| chosen.contains(&id))?;
        let block = Block {
            columns,
            rows: parts.rows,
            first_ms: bounds.0,
        };
        for part in [Part::Severity, Part::Definition, Part::Compact] {
            let most = if part == Part::Severity {
                u64::from(u8::MAX)
            } else {
                u64::from(u32::MAX)
            };
            if let Some(Column::Optional(_, all)) = block.column((part, 0))
                && all.iter().any(|&n| n > most)
            {
                return Ok(None);
            }
        }
        if let Some(Column::Optional(_, ids)) = block.column((Part::Definition, 0))
            && ids.iter().any(|id| !self.definitions.contains_key(id))
        {
            return Ok(None);
        }
        let rows = self.matching(&block, bounds)?;
        let dense = dense && self.same_windows(&block, bounds, &rows);
        self.push(&block, dense, &rows, push)?;
        Ok(Some(()))
    }

    /// The rows that match the query.
    fn matching(&self, block: &Block, (first, last): (u64, u64)) -> io::Result<Vec<u32>> {
        let spec = self.spec;
        let mut rows: Vec<u32> = (0..block.rows as u32).collect();
        if spec.from_ms.is_some_and(|from| first < from) || spec.to_ms.is_some_and(|to| last > to) {
            rows.retain(|&row| {
                let ms = block.ms(row as usize);
                spec.from_ms.is_none_or(|from| ms >= from) && spec.to_ms.is_none_or(|to| ms <= to)
            });
        }
        if let Some(min) = spec.min_level {
            rows.retain(|&row| block.level(row as usize) >= min);
        }
        if let Some(want) = &spec.service {
            let known: HashMap<u64, bool> = self
                .definitions
                .iter()
                .map(|(&id, def)| (id, vela_core::service_matches(&def.service, want)))
                .collect();
            let none = vela_core::service_matches(NO_SERVICE, want);
            rows.retain(|&row| {
                let id = block.number(Part::Definition, row as usize);
                id.map_or(none, |id| known[&id])
            });
        }
        if let Some(code) = &spec.code {
            self.retain(
                block,
                &Origin::Event,
                &mut rows,
                |value| matches!(value, Decoded::Text(text) if text == code.as_str()),
            )?;
        }
        for (origin, expected) in &self.equal {
            self.retain(block, origin, &mut rows, |value| match value {
                Decoded::Text(text) => text == *expected,
                Decoded::Other(value) => {
                    let json = value.to_string();
                    json == *expected
                }
            })?;
        }
        if let Some(needle) = &self.contains {
            self.search(block, needle, &mut rows)?;
        }
        Ok(rows)
    }

    /// Keep the rows whose value passes `test`, which those without one fail.
    fn retain(
        &self,
        block: &Block,
        origin: &Origin,
        rows: &mut Vec<u32>,
        mut test: impl FnMut(Decoded<'_>) -> bool,
    ) -> io::Result<()> {
        let cells = match origin {
            Origin::Span => block.cells((Part::Span, 0)),
            Origin::Attribute(Some(name)) => block.attribute(*name),
            Origin::Event => {
                let implied = test(Decoded::Text(SPAN.into()));
                let cells = block.cells((Part::Event, 0));
                let mut result = Ok(());
                rows.retain(|&row| {
                    if block.implied_event(row as usize) {
                        return implied;
                    }
                    let value = cells.as_ref().map(|cells| cells.get(row as usize));
                    match value.transpose() {
                        Ok(value) => value.flatten().is_some_and(&mut test),
                        Err(err) => {
                            result = Err(err);
                            false
                        }
                    }
                });
                return result;
            }
            Origin::Defined(name) => {
                let mut known: HashMap<u64, bool> = HashMap::new();
                rows.retain(|&row| {
                    let Some(id) = block.number(Part::Definition, row as usize) else {
                        return false;
                    };
                    *known.entry(id).or_insert_with(|| {
                        self.defined(id, name).is_some_and(|value| {
                            test(match value {
                                serde_json::Value::String(s) => Decoded::Text(s.into()),
                                other => Decoded::Other(other.clone()),
                            })
                        })
                    })
                });
                return Ok(());
            }
            _ => None,
        };
        if let Some(cells) = cells {
            cells.retain(rows, false, test)
        } else {
            rows.clear();
            Ok(())
        }
    }

    fn defined(&self, id: u64, name: &str) -> Option<&serde_json::Value> {
        self.definitions[&id].fields.get(name)
    }

    /// Keep the rows with the needle in their message, event name or a text
    /// among their fields.
    fn search(&self, block: &Block, needle: &IgnoreCase, rows: &mut Vec<u32>) -> io::Result<()> {
        let mut found = vec![false; block.rows];
        // The id of a record hides an attribute of that name.
        let ids = block.cells((Part::Span, 0));
        let mut search = |cells: Option<Cells<'_>>, id: ColumnId| {
            let name = self.footer.names.get(id.1 as usize);
            let hidden = id.0 == Part::Attribute && name.is_some_and(|n| &*n.text == "span_id");
            let mut hit = rows.clone();
            hit.retain(|&row| {
                let has_id = |ids: &Cells<'_>| ids.places.get(row as usize).is_some();
                let is_hidden = hidden && ids.as_ref().is_some_and(has_id);
                !found[row as usize] && !is_hidden
            });
            cells
                .ok_or_else(damaged)?
                .retain(&mut hit, false, |value| match value {
                    Decoded::Other(_) if id.0 != Part::Body => false,
                    value => needle.is_in(value.message().as_bytes()),
                })?;
            for row in hit {
                found[row as usize] = true;
            }
            io::Result::Ok(())
        };
        for &(id, _) in &block.columns {
            if matches!(
                id.0,
                Part::Body | Part::Event | Part::Span | Part::Attribute
            ) {
                search(block.cells(id), id)?;
            }
        }
        if let Some(Column::Rest(rest)) = block.column((Part::Rest, 0)) {
            for &(name, _) in &rest.names {
                if !self.footer.names[name as usize].span {
                    search(block.attribute(name), (Part::Attribute, name))?;
                }
            }
        }
        let implied = needle.is_in(SPAN.as_bytes());
        let defined: HashMap<u64, bool> = self
            .definitions
            .iter()
            .map(|(&id, definition)| {
                let texts = definition.fields.values();
                let mut texts = texts.filter_map(serde_json::Value::as_str);
                (id, texts.any(|text| needle.is_in(text.as_bytes())))
            })
            .collect();
        rows.retain(|&row| {
            let row = row as usize;
            found[row]
                || implied && block.implied_event(row)
                || block
                    .number(Part::Definition, row)
                    .is_some_and(|id| defined[&id])
        });
        Ok(())
    }

    /// Give `push` these rows, or their combinations of values.
    fn push(
        &self,
        block: &Block,
        dense: bool,
        rows: &[u32],
        push: &mut impl Push,
    ) -> io::Result<()> {
        let fields: Vec<Option<Cells<'_>>> = self
            .origins
            .iter()
            .map(|origin| match origin {
                Origin::Message => block.cells((Part::Body, 0)),
                Origin::Event => block.cells((Part::Event, 0)),
                Origin::Trace => block.cells((Part::Trace, 0)),
                Origin::Span => block.cells((Part::Span, 0)),
                Origin::Attribute(Some(name)) => block.attribute(*name),
                _ => None,
            })
            .collect();
        let mut slots = self.plan.row();
        if !dense {
            for &row in rows {
                let row = row as usize;
                self.project(block, &fields, row, &mut slots)?;
                push.one(block.ms(row), &mut slots);
            }
            return Ok(());
        }
        for (row, count) in self.groups(block, &fields, rows) {
            let row = row as usize;
            self.project(block, &fields, row, &mut slots)?;
            push.many(block.ms(row), &mut slots, count);
        }
        Ok(())
    }

    /// Whether the query or a window of the plan has only some times of a block.
    fn partial(&self, (first, last): (u64, u64)) -> bool {
        let wanted = (
            self.spec.from_ms.unwrap_or(0),
            self.spec.to_ms.unwrap_or(u64::MAX),
        );
        let ranges = self.plan.logical.ranges.values();
        ranges.chain([&wanted]).any(|&(from, to)| {
            let whole = from <= first && last <= to;
            !whole && first <= to && from <= last
        })
    }

    /// Whether the same windows of the plan have all of these rows.
    fn same_windows(&self, block: &Block, (first, last): (u64, u64), rows: &[u32]) -> bool {
        self.plan.logical.ranges.values().all(|&(from, to)| {
            if (from <= first && last <= to) || last < from || first > to {
                return true;
            }
            let mut rows = rows
                .iter()
                .map(|&row| (from..=to).contains(&block.ms(row as usize)));
            let first = rows.next();
            rows.all(|row| Some(row) == first)
        })
    }

    /// One of the rows for each combination of values, and how many rows have
    /// it, in the order of the first ones.
    fn groups(&self, block: &Block, fields: &[Option<Cells<'_>>], rows: &[u32]) -> Vec<(u32, u64)> {
        let mut group = vec![0_u32; rows.len()];
        let mut groups = 1;
        for (origin, cells) in self.origins.iter().zip(fields) {
            let mut codes = match origin {
                Origin::Service | Origin::Defined(_) => rows
                    .iter()
                    .map(|&row| {
                        let id = block.number(Part::Definition, row as usize);
                        id.map_or(0, |id| self.definitions[&id].number + 1)
                    })
                    .collect(),
                Origin::Level => rows
                    .iter()
                    .map(|&row| block.level(row as usize) as u32)
                    .collect(),
                _ => match cells {
                    Some(cells) => cells.codes(rows),
                    None if *origin == Origin::Event => vec![0; rows.len()],
                    None => continue,
                },
            };
            let mut size = codes.iter().max().map_or(0, |most| *most as usize + 1);
            if *origin == Origin::Event {
                for (code, &row) in codes.iter_mut().zip(rows) {
                    if block.implied_event(row as usize) {
                        *code = size as u32;
                    }
                }
                size += 1;
            }
            let mut next = 0;
            let mut number = |known: &mut u32| {
                if *known == u32::MAX {
                    *known = next;
                    next += 1;
                }
                *known
            };
            if groups * size <= SMALL_TABLE {
                let mut known = vec![u32::MAX; groups * size];
                for (group, &code) in group.iter_mut().zip(&codes) {
                    *group = number(&mut known[*group as usize * size + code as usize]);
                }
            } else {
                let mut known = HashMap::with_capacity(rows.len());
                for (group, &code) in group.iter_mut().zip(&codes) {
                    *group = number(known.entry((*group, code)).or_insert(u32::MAX));
                }
            }
            groups = next as usize;
        }
        let mut out: Vec<(u32, u64)> = Vec::with_capacity(groups);
        for (&group, &row) in group.iter().zip(rows) {
            // Groups are numbered in the order of their first rows.
            if group as usize == out.len() {
                out.push((row, 0));
            }
            out[group as usize].1 += 1;
        }
        out
    }

    fn project(
        &self,
        block: &Block,
        fields: &[Option<Cells<'_>>],
        row: usize,
        slots: &mut RowSlots,
    ) -> io::Result<()> {
        for ((slot, origin), cells) in slots.0.iter_mut().zip(&self.origins).zip(fields) {
            let definition = || block.number(Part::Definition, row);
            *slot = match origin {
                Origin::Service => {
                    S::text(definition().map_or(NO_SERVICE, |id| &self.definitions[&id].service))
                }
                Origin::Level => S::text(block.level(row).as_str()),
                Origin::Time => i64::try_from(block.ms(row)).map_or(S::Invalid, S::Int),
                Origin::Defined(name) => definition()
                    .and_then(|id| self.definitions[&id].fields.get(name))
                    .map_or(S::Missing, S::from_json),
                Origin::Event if block.implied_event(row) => S::text(SPAN),
                _ => {
                    let value = cells.as_ref().map(|cells| cells.get(row));
                    match value.transpose()?.flatten() {
                        Some(value) if *origin == Origin::Message => S::text(&value.message()),
                        Some(value) => value.scalar(),
                        None if *origin == Origin::Message => S::text(""),
                        None => S::Missing,
                    }
                }
            };
        }
        Ok(())
    }
}
