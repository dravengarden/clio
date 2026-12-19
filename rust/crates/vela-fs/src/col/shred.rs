//! The lines of one block as columns.
//!
//! A record in the form that writers use is taken apart into the exact pieces
//! of its text, so putting them together again gives the same bytes. Any other
//! line is kept as it is: definitions, epochs, and rare or older records.

use super::damaged;
use super::pack::{Sink, Source, bits, numbers, read_bits, read_numbers, unzigzag, zigzag};
use super::text::{Texts, read_texts, texts};
use std::collections::HashMap;
use std::io;

/// Attributes with a column of their own in one block.
const MAX_COLUMNS: usize = 64;
/// An attribute gets one when at least one in so many records has it.
const RARE: usize = 4;

/// The object whose members are stored as if they were attributes.
pub(crate) const SPAN: &str = "otel.span";

/// What a column holds. The order is that of the chunks in a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Part {
    /// Which lines are kept as they are, and those.
    Other = 0,
    /// Bytes of each line, with its end.
    Lengths,
    /// The effective time of each record.
    Time,
    /// Where it comes from.
    Source,
    Observed,
    Received,
    Compact,
    Rewritten,
    Redaction,
    Severity,
    SeverityText,
    Body,
    Dropped,
    Trace,
    Span,
    Flags,
    Event,
    Definition,
    ServiceId,
    /// Which records have an [`SPAN`] object.
    HasSpan,
    /// Attributes without a column of their own.
    Rest,
    /// Attributes and members of the span object, by the position of their
    /// name.
    Attribute,
}

impl Part {
    pub(crate) fn from_number(number: u8) -> Option<Self> {
        const ALL: [Part; 22] = [
            Part::Other,
            Part::Lengths,
            Part::Time,
            Part::Source,
            Part::Observed,
            Part::Received,
            Part::Compact,
            Part::Rewritten,
            Part::Redaction,
            Part::Severity,
            Part::SeverityText,
            Part::Body,
            Part::Dropped,
            Part::Trace,
            Part::Span,
            Part::Flags,
            Part::Event,
            Part::Definition,
            Part::ServiceId,
            Part::HasSpan,
            Part::Rest,
            Part::Attribute,
        ];
        ALL.get(usize::from(number)).copied()
    }
}

/// A column of a block: what it holds, and the name of an attribute.
pub(crate) type ColumnId = (Part, u32);

/// The name of an attribute, or of a member of the span object.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Name {
    pub(crate) span: bool,
    pub(crate) text: Box<str>,
}

/// The names of a segment.
#[derive(Debug, Default)]
pub(crate) struct Names {
    pub(crate) all: Vec<Name>,
    known: [HashMap<Box<str>, u32>; 2],
}
impl Names {
    pub(crate) fn number(&mut self, span: bool, text: &str) -> u32 {
        let known = &mut self.known[usize::from(span)];
        if let Some(&number) = known.get(text) {
            return number;
        }
        let number = self.all.len() as u32;
        known.insert(text.into(), number);
        self.all.push(Name {
            span,
            text: text.into(),
        });
        number
    }
    pub(crate) fn find(&self, span: bool, text: &str) -> Option<u32> {
        self.known[usize::from(span)].get(text).copied()
    }
}

/// A JSON value in the exact text of its line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Value<'a> {
    /// Text without any escape, and without its quotes.
    Text(&'a [u8]),
    Int(i64),
    Bool(bool),
    /// A number that is no [`Value::Int`].
    Float(&'a [u8]),
    /// Anything else: text with escapes, objects, lists and null.
    Json(&'a [u8]),
}

impl Value<'_> {
    fn kind(self) -> u8 {
        match self {
            Self::Text(_) => 0,
            Self::Int(_) => 1,
            Self::Bool(false) => 2,
            Self::Bool(true) => 3,
            Self::Float(_) => 4,
            Self::Json(_) => 5,
        }
    }
    fn write(self, out: &mut Vec<u8>) {
        match self {
            Self::Text(text) => {
                out.push(b'"');
                out.extend(text);
                out.push(b'"');
            }
            Self::Int(n) => write_int(out, n),
            Self::Bool(b) => out.extend(if b { &b"true"[..] } else { b"false" }),
            Self::Float(text) | Self::Json(text) => out.extend(text),
        }
    }
}

fn write_number(out: &mut Vec<u8>, mut number: u64) {
    let mut digits = [0_u8; 20];
    let mut start = digits.len();
    loop {
        start -= 1;
        digits[start] = b'0' + (number % 10) as u8;
        number /= 10;
        if number == 0 {
            break;
        }
    }
    out.extend(&digits[start..]);
}
fn write_int(out: &mut Vec<u8>, number: i64) {
    if number < 0 {
        out.push(b'-');
    }
    write_number(out, number.unsigned_abs());
}

// Taking a line apart.

struct Scanner<'a> {
    line: &'a [u8],
    at: usize,
}
impl<'a> Scanner<'a> {
    fn literal(&mut self, text: &[u8]) -> bool {
        let found = self.line[self.at..].starts_with(text);
        self.at += if found { text.len() } else { 0 };
        found
    }
    fn peek(&self) -> Option<u8> {
        self.line.get(self.at).copied()
    }
    /// A number as [`write_number`] writes it.
    fn number(&mut self) -> Option<u64> {
        let start = self.at;
        let mut number = 0_u64;
        while let Some(digit @ b'0'..=b'9') = self.peek() {
            number = number
                .checked_mul(10)?
                .checked_add(u64::from(digit - b'0'))?;
            self.at += 1;
        }
        let digits = &self.line[start..self.at];
        (!digits.is_empty() && (digits.len() == 1 || digits[0] != b'0')).then_some(number)
    }
    /// The text of a string, whose first quote was read, and whether it has
    /// escapes.
    fn string(&mut self) -> Option<(&'a [u8], bool)> {
        let start = self.at;
        let mut escapes = false;
        loop {
            let found = memchr::memchr2(b'"', b'\\', &self.line[self.at..])?;
            self.at += found + 1;
            if self.line[self.at - 1] == b'"' {
                return Some((&self.line[start..self.at - 1], escapes));
            }
            escapes = true;
            self.at += 1;
            if self.at > self.line.len() {
                return None;
            }
        }
    }
    fn plain_string(&mut self) -> Option<&'a [u8]> {
        if !self.literal(b"\"") {
            return None;
        }
        self.string()
            .and_then(|(text, escapes)| (!escapes).then_some(text))
    }
    /// A member name with its colon.
    fn name(&mut self) -> Option<&'a str> {
        let name = self.plain_string()?;
        if !self.literal(b":") {
            return None;
        }
        std::str::from_utf8(name).ok()
    }
    fn value(&mut self) -> Option<Value<'a>> {
        let start = self.at;
        match self.peek()? {
            b'"' => {
                self.at += 1;
                let (text, escapes) = self.string()?;
                Some(if escapes {
                    Value::Json(&self.line[start..self.at])
                } else {
                    Value::Text(text)
                })
            }
            b'{' | b'[' => {
                let mut depth = 0;
                loop {
                    let byte = self.peek()?;
                    self.at += 1;
                    match byte {
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => depth -= 1,
                        b'"' => {
                            self.string()?;
                        }
                        _ => {}
                    }
                    if depth == 0 {
                        return Some(Value::Json(&self.line[start..self.at]));
                    }
                }
            }
            _ => {
                let len = self.line[start..]
                    .iter()
                    .position(|b| matches!(b, b',' | b'}' | b']'))?;
                self.at += len;
                let text = &self.line[start..self.at];
                Some(match text {
                    b"true" => Value::Bool(true),
                    b"false" => Value::Bool(false),
                    [b'-' | b'0'..=b'9', ..] => int(text).map_or(Value::Float(text), Value::Int),
                    _ => Value::Json(text),
                })
            }
        }
    }
}

/// The number that [`write_int`] writes as `text`.
fn int(text: &[u8]) -> Option<i64> {
    let digits = text.strip_prefix(b"-").unwrap_or(text);
    if digits.len() > 1 && digits[0] == b'0' || text == b"-0" {
        return None;
    }
    std::str::from_utf8(text).ok()?.parse().ok()
}

/// One record, taken apart.
#[derive(Debug, Default)]
struct Record<'a> {
    redaction: Option<&'a [u8]>,
    time: Option<u64>,
    observed: Option<u64>,
    received: u64,
    compact: Option<(u64, Option<u64>)>,
    severity: Option<u64>,
    severity_text: Option<&'a [u8]>,
    body: Option<Value<'a>>,
    dropped: Option<u64>,
    trace: Option<&'a [u8]>,
    span: Option<&'a [u8]>,
    flags: Option<u64>,
    event: Option<&'a [u8]>,
    definition: Option<u64>,
    service_id: Option<&'a [u8]>,
    has_span: bool,
}

/// Take `line`, without its end, apart. Attributes are added to `fields`.
/// Nothing unless the pieces make up the same line again.
fn record<'a>(line: &'a [u8], fields: &mut Vec<(bool, &'a str, Value<'a>)>) -> Option<Record<'a>> {
    let mut at = Scanner { line, at: 0 };
    let mut out = Record::default();
    let mut first = true;
    let mut member = |at: &mut Scanner<'a>, name: &[u8]| {
        let start = at.at;
        let found = (first || at.literal(b","))
            && at.literal(b"\"")
            && at.literal(name)
            && at.literal(b"\":");
        if found {
            first = false;
        } else {
            at.at = start;
        }
        found
    };
    if !at.literal(b"{") {
        return None;
    }
    if member(&mut at, b"redaction") {
        let Value::Json(text) = at.value()? else {
            return None;
        };
        out.redaction = Some(text);
    }
    if member(&mut at, b"time_unix_nano") {
        out.time = Some(at.number()?);
    }
    if member(&mut at, b"observed_time_unix_nano") {
        out.observed = Some(at.number()?);
    }
    if member(&mut at, b"received_unix_nano") {
        out.received = at.number()?;
    } else if member(&mut at, b"vela_c") && at.literal(b"[") {
        out.received = at.number()?;
        if !at.literal(b",") {
            return None;
        }
        let mask = at.number()?;
        let rewritten = if at.literal(b",") {
            Some(at.number()?)
        } else {
            None
        };
        if !at.literal(b"]") {
            return None;
        }
        out.compact = Some((mask, rewritten));
    } else {
        return None;
    }
    if member(&mut at, b"severity_number") {
        out.severity = Some(at.number()?);
    }
    if member(&mut at, b"severity_text") {
        out.severity_text = Some(at.plain_string()?);
    }
    if member(&mut at, b"body") {
        out.body = Some(at.value()?);
    }
    if member(&mut at, b"attributes") {
        out.has_span = attributes(&mut at, false, fields)?;
    }
    if member(&mut at, b"dropped_attributes_count") {
        out.dropped = Some(at.number()?);
    }
    if member(&mut at, b"trace_id") {
        out.trace = Some(at.plain_string()?);
    }
    if member(&mut at, b"span_id") {
        out.span = Some(at.plain_string()?);
    }
    if member(&mut at, b"flags") {
        out.flags = Some(at.number()?);
    }
    if member(&mut at, b"event_name") {
        out.event = Some(at.plain_string()?);
    }
    if member(&mut at, b"res") {
        out.definition = Some(at.number()?);
    }
    if member(&mut at, b"vela_service_id") {
        out.service_id = Some(at.plain_string()?);
    }
    (at.literal(b"}") && at.at == line.len()).then_some(out)
}

/// The members of an object, whose names have to be in order. Returns whether
/// one was the span object.
fn attributes<'a>(
    at: &mut Scanner<'a>,
    span: bool,
    fields: &mut Vec<(bool, &'a str, Value<'a>)>,
) -> Option<bool> {
    if !at.literal(b"{") {
        return None;
    }
    if at.literal(b"}") {
        // Only a span object is written when it is empty.
        return span.then_some(false);
    }
    let mut last: Option<&str> = None;
    let mut has_span = false;
    loop {
        let name = at.name()?;
        if last.is_some_and(|last| last >= name) {
            return None;
        }
        last = Some(name);
        if !span && name == SPAN {
            // The members of any other value could not be told from its text.
            if at.peek() != Some(b'{') {
                return None;
            }
            attributes(at, true, fields)?;
            has_span = true;
        } else {
            fields.push((span, name, at.value()?));
        }
        if at.literal(b"}") {
            return Some(has_span);
        }
        if !at.literal(b",") {
            return None;
        }
    }
}

/// The effective time, as `LogRecord::effective_unix_nano`. A compact line
/// leaves the observed time out only when it has a time above zero.
fn effective(time: Option<u64>, observed: Option<u64>, received: u64) -> u64 {
    time.filter(|&t| t > 0)
        .or(observed.filter(|&t| t > 0))
        .unwrap_or(received)
}

// Storing the columns of a block.

/// Optional numbers: which rows have one, and those.
fn optional(all: impl Iterator<Item = Option<u64>>, base: Option<&[u64]>) -> Vec<Vec<u8>> {
    let mut out = Sink::default();
    let all: Vec<_> = all.collect();
    let there: Vec<bool> = all.iter().map(Option::is_some).collect();
    bits(&mut out, &there);
    let base: Option<Vec<u64>> = base.map(|base| pick(base, &there));
    let all: Vec<u64> = all.into_iter().flatten().collect();
    numbers(&mut out, &all, base.as_deref());
    out.into_streams()
}
fn pick<T: Copy>(all: &[T], there: &[bool]) -> Vec<T> {
    let pairs = all.iter().zip(there);
    pairs
        .filter(|(_, there)| **there)
        .map(|(&v, _)| v)
        .collect()
}

fn optional_texts<'a>(all: impl Iterator<Item = Option<&'a [u8]>>) -> Vec<Vec<u8>> {
    let mut out = Sink::default();
    let all: Vec<_> = all.collect();
    let there: Vec<bool> = all.iter().map(Option::is_some).collect();
    bits(&mut out, &there);
    let all: Vec<&[u8]> = all.into_iter().flatten().collect();
    texts(&mut out, &all);
    out.into_streams()
}

/// The texts of the values of some kinds.
fn texts_of<'a>(all: &[Value<'a>], kinds: &[u8]) -> Vec<&'a [u8]> {
    let wanted = all.iter().filter(|value| kinds.contains(&value.kind()));
    wanted
        .map(|value| match *value {
            Value::Text(text) | Value::Float(text) | Value::Json(text) => text,
            Value::Int(_) | Value::Bool(_) => &[],
        })
        .collect()
}

/// Values of any kind. With `times`, texts can be numbers near those.
fn values(out: &mut Sink, all: &[Value<'_>], times: Option<&[u64]>) {
    let kinds: Vec<u8> = all.iter().map(|value| value.kind()).collect();
    if let Some(&kind) = kinds.first()
        && kinds.iter().all(|&other| other == kind)
    {
        out.byte(kind);
    } else {
        out.byte(u8::MAX);
        out.blob(kinds.clone());
    }
    if kinds.contains(&0) {
        let plain = texts_of(all, &[0]);
        let near = times
            .filter(|_| plain.len() == all.len())
            .and_then(|times| {
                let parse = |text: &&[u8]| {
                    let mut at = Scanner { line: text, at: 0 };
                    at.number().filter(|_| at.at == text.len())
                };
                Some((times, plain.iter().map(parse).collect::<Option<Vec<_>>>()?))
            });
        if let Some((times, near)) = near {
            out.byte(1);
            numbers(out, &near, Some(times));
        } else {
            out.byte(0);
            texts(out, &plain);
        }
    }
    if kinds.contains(&1) {
        let ints: Vec<u64> = all
            .iter()
            .filter_map(|value| match *value {
                Value::Int(n) => Some(zigzag(n)),
                _ => None,
            })
            .collect();
        numbers(out, &ints, None);
    }
    if kinds.iter().any(|&kind| kind >= 4) {
        texts(out, &texts_of(all, &[4, 5]));
    }
}

/// One column, not compressed yet.
pub(crate) struct Encoded {
    pub(crate) id: ColumnId,
    pub(crate) streams: Vec<Vec<u8>>,
}

/// Whether a member of the span object is stored as a distance in time.
fn near_time(span: bool, name: &str) -> bool {
    span && matches!(name, "end_unix_nano" | "start_unix_nano")
}

/// The columns of `text`, which are whole lines. A column whose records all
/// lack the member is left out.
pub(crate) fn encode(
    text: &[u8],
    names: &mut Names,
    definition: &mut impl FnMut(&[u8]) -> Option<u32>,
) -> Vec<Encoded> {
    let mut lengths = Vec::new();
    let mut is_other = Vec::new();
    let mut others: Vec<&[u8]> = Vec::new();
    let mut references = Vec::new();
    let mut records: Vec<Record<'_>> = Vec::new();
    let mut attributes: HashMap<(bool, &str), Vec<(u32, Value<'_>)>> = HashMap::new();
    let mut fields = Vec::new();
    for line in text.split_inclusive(|&b| b == b'\n') {
        lengths.push(line.len() as u64);
        fields.clear();
        let whole = line.strip_suffix(b"\n").unwrap_or(line);
        let parsed = (whole.len() < line.len())
            .then(|| record(whole, &mut fields))
            .flatten();
        is_other.push(parsed.is_none());
        if let Some(record) = parsed {
            let row = records.len() as u32;
            records.push(record);
            for &(span, name, value) in &fields {
                attributes
                    .entry((span, name))
                    .or_default()
                    .push((row, value));
            }
        } else {
            let known = definition(whole);
            references.push(known.map(u64::from));
            if known.is_none() {
                others.push(line);
            }
        }
    }

    let mut out: Vec<Encoded> = Vec::new();
    let mut add = |part: Part, name: u32, streams| {
        out.push(Encoded {
            id: (part, name),
            streams,
        });
    };
    if !references.is_empty() {
        let mut sink = Sink::default();
        bits(&mut sink, &is_other);
        let known: Vec<bool> = references.iter().map(Option::is_some).collect();
        bits(&mut sink, &known);
        let known: Vec<u64> = references.iter().flatten().copied().collect();
        numbers(&mut sink, &known, None);
        texts(&mut sink, &others);
        add(Part::Other, 0, sink.into_streams());
    }
    let mut sink = Sink::default();
    numbers(&mut sink, &lengths, None);
    add(Part::Lengths, 0, sink.into_streams());
    if records.is_empty() {
        return out;
    }

    let times: Vec<u64> = records
        .iter()
        .map(|r| effective(r.time, r.observed, r.received))
        .collect();
    let mut sink = Sink::default();
    numbers(&mut sink, &times, None);
    add(Part::Time, 0, sink.into_streams());
    // 0: no time, 1: the effective time, 2: a time of zero.
    let source = |r: &Record<'_>| match r.time {
        None => 0,
        Some(0) => 2,
        Some(_) => 1,
    };
    let sources: Vec<u64> = records.iter().map(source).collect();
    if sources.iter().any(|&source| source != 1) {
        let mut sink = Sink::default();
        numbers(&mut sink, &sources, None);
        add(Part::Source, 0, sink.into_streams());
    }
    let mut sink = Sink::default();
    let received: Vec<u64> = records.iter().map(|r| r.received).collect();
    numbers(&mut sink, &received, Some(&times));
    add(Part::Received, 0, sink.into_streams());

    type Number = fn(&Record<'_>) -> Option<u64>;
    let optional_numbers: [(Part, Number); 7] = [
        (Part::Observed, |r| r.observed),
        (Part::Compact, |r| r.compact.map(|c| c.0)),
        (Part::Rewritten, |r| r.compact.and_then(|c| c.1)),
        (Part::Severity, |r| r.severity),
        (Part::Dropped, |r| r.dropped),
        (Part::Flags, |r| r.flags),
        (Part::Definition, |r| r.definition),
    ];
    for (part, get) in optional_numbers {
        if records.iter().any(|r| get(r).is_some()) {
            let base = (part == Part::Observed).then_some(&times[..]);
            add(part, 0, optional(records.iter().map(get), base));
        }
    }
    macro_rules! optional_text {
        ($($part:ident $field:ident),*) => {$(
            if records.iter().any(|r| r.$field.is_some()) {
                add(Part::$part, 0, optional_texts(records.iter().map(|r| r.$field)));
            }
        )*};
    }
    optional_text!(
        Redaction redaction,
        SeverityText severity_text,
        Trace trace,
        Span span,
        Event event,
        ServiceId service_id
    );
    let bodies: Vec<Value<'_>> = records.iter().filter_map(|r| r.body).collect();
    if !bodies.is_empty() {
        let mut sink = Sink::default();
        let there: Vec<bool> = records.iter().map(|r| r.body.is_some()).collect();
        bits(&mut sink, &there);
        values(&mut sink, &bodies, None);
        add(Part::Body, 0, sink.into_streams());
    }
    if records.iter().any(|r| r.has_span) {
        let mut sink = Sink::default();
        let there: Vec<bool> = records.iter().map(|r| r.has_span).collect();
        bits(&mut sink, &there);
        add(Part::HasSpan, 0, sink.into_streams());
    }

    // The most frequent attributes get columns, in an order that does not
    // depend on hashing.
    let mut attributes: Vec<_> = attributes.into_iter().collect();
    attributes.sort_unstable_by_key(|(name, rows)| (std::cmp::Reverse(rows.len()), *name));
    let own = attributes
        .iter()
        .take(MAX_COLUMNS)
        .take_while(|(_, rows)| rows.len() * RARE >= records.len())
        .count();
    let rest = attributes.split_off(own);
    for ((span, name), rows) in attributes {
        let mut there = vec![false; records.len()];
        for &(row, _) in &rows {
            there[row as usize] = true;
        }
        let mut sink = Sink::default();
        bits(&mut sink, &there);
        let all: Vec<Value<'_>> = rows.iter().map(|row| row.1).collect();
        let near = near_time(span, name).then(|| pick(&times, &there));
        values(&mut sink, &all, near.as_deref());
        add(
            Part::Attribute,
            names.number(span, name),
            sink.into_streams(),
        );
    }
    if !rest.is_empty() {
        // Name by name, as the values of one resemble each other.
        let mut sink = Sink::default();
        sink.number(rest.len() as u64);
        let mut all = Vec::new();
        let mut gaps = Vec::new();
        for ((span, name), rows) in &rest {
            sink.number(u64::from(names.number(*span, name)));
            sink.number(rows.len() as u64);
            let mut next = 0;
            for &(row, value) in rows {
                gaps.push(u64::from(row - next));
                next = row + 1;
                all.push(value);
            }
        }
        numbers(&mut sink, &gaps, None);
        values(&mut sink, &all, None);
        add(Part::Rest, 0, sink.into_streams());
    }
    out.sort_by_key(|column| column.id);
    out
}

// Reading columns.

/// Which rows have a value, and where it is among the values.
#[derive(Debug, Clone)]
pub(crate) enum Places {
    All,
    Some(Vec<u32>),
}
const NOWHERE: u32 = u32::MAX;
impl Places {
    /// Values `first` and following belong to these rows of `count`.
    pub(crate) fn of(count: usize, rows: &[u32], first: usize) -> Self {
        let mut places = vec![NOWHERE; count];
        for (&row, place) in rows.iter().zip(first as u32..) {
            places[row as usize] = place;
        }
        Self::Some(places)
    }
    fn read(input: &mut Source<'_>, rows: usize) -> io::Result<(Self, usize)> {
        let there = read_bits(input, rows)?;
        if there.iter().all(|&there| there) {
            return Ok((Self::All, rows));
        }
        input.charge(rows * 4)?;
        let mut next = 0;
        let places = there
            .iter()
            .map(|&there| {
                let place = if there { next } else { NOWHERE };
                next += u32::from(there);
                place
            })
            .collect();
        Ok((Self::Some(places), next as usize))
    }
    pub(crate) fn get(&self, row: usize) -> Option<usize> {
        match self {
            Self::All => Some(row),
            Self::Some(places) => (places[row] != NOWHERE).then(|| places[row] as usize),
        }
    }
    fn pick(&self, all: &[u64]) -> Vec<u64> {
        (0..all.len())
            .filter(|&row| self.get(row).is_some())
            .map(|row| all[row])
            .collect()
    }
}

/// Values that [`values`] stored.
#[derive(Debug)]
pub(crate) struct Values {
    /// The kind of all, or of each with its place among those of that kind.
    kinds: Result<u8, Vec<(u8, u32)>>,
    plain: Option<Texts>,
    /// Texts that are numbers.
    near: Option<Vec<u64>>,
    ints: Vec<u64>,
    other: Option<Texts>,
}

/// A value, or text that is a decimal number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Got<'a> {
    Value(Value<'a>),
    Digits(u64),
}

impl Values {
    fn read(input: &mut Source<'_>, count: usize, times: Option<&[u64]>) -> io::Result<Self> {
        let mut counts = [0_usize; 6];
        let kinds = match input.byte()? {
            u8::MAX => {
                let all = input.blob()?;
                if all.len() != count {
                    return Err(damaged());
                }
                input.charge(count * 8)?;
                let mut places = Vec::with_capacity(count);
                for &kind in all {
                    let seen = counts.get_mut(usize::from(kind)).ok_or_else(damaged)?;
                    places.push((kind, *seen as u32));
                    *seen += 1;
                }
                // Floats share their texts with other values.
                let mut other = 0;
                for (kind, place) in &mut places {
                    if *kind >= 4 {
                        *place = other;
                        other += 1;
                    }
                }
                Err(places)
            }
            kind => {
                *counts.get_mut(usize::from(kind)).ok_or_else(damaged)? = count;
                Ok(kind)
            }
        };
        let (mut plain, mut near) = (None, None);
        if counts[0] > 0 {
            match input.byte()? {
                0 => plain = Some(read_texts(input, counts[0])?),
                1 if counts[0] == count => near = Some(read_numbers(input, count, times)?),
                _ => return Err(damaged()),
            }
        }
        let ints = if counts[1] > 0 {
            read_numbers(input, counts[1], None)?
        } else {
            Vec::new()
        };
        let others = counts[4] + counts[5];
        let other = if others > 0 {
            Some(read_texts(input, others)?)
        } else {
            None
        };
        Ok(Self {
            kinds,
            plain,
            near,
            ints,
            other,
        })
    }
    /// The kind of a value, and where it is among those of its kind.
    fn place(&self, at: usize) -> (u8, usize) {
        match &self.kinds {
            Ok(kind) => (*kind, at),
            Err(places) => (places[at].0, places[at].1 as usize),
        }
    }
    pub(crate) fn get(&self, at: usize) -> Got<'_> {
        let (kind, at) = self.place(at);
        Got::Value(match kind {
            0 => match (&self.near, &self.plain) {
                (Some(near), _) => return Got::Digits(near[at]),
                (None, Some(plain)) => Value::Text(plain.get(at)),
                (None, None) => unreachable!("was read for its kind"),
            },
            1 => Value::Int(unzigzag(self.ints[at])),
            2 | 3 => Value::Bool(kind == 3),
            _ => {
                let text = self.other.as_ref().expect("was read for its kind").get(at);
                if kind == 4 {
                    Value::Float(text)
                } else {
                    Value::Json(text)
                }
            }
        })
    }
    /// A small number for a value, which no other value of the column has, or
    /// an integer that has none.
    pub(crate) fn code(&self, at: usize) -> Result<u32, u64> {
        let (kind, at) = self.place(at);
        let plain = self
            .plain
            .as_ref()
            .map_or(0, |texts| texts.distinct.len() as u32);
        match kind {
            0 => match &self.plain {
                Some(plain) => Ok(2 + plain.code(at)),
                None => Err(self.near.as_ref().map_or(0, |near| near[at])),
            },
            1 => Err(self.ints[at]),
            2 | 3 => Ok(u32::from(kind == 3)),
            _ => Ok(2 + plain + self.other.as_ref().map_or(0, |other| other.code(at))),
        }
    }
    /// Distinct codes of [`Self::code`].
    pub(crate) fn codes(&self) -> u32 {
        let texts = [&self.plain, &self.other].into_iter().flatten();
        2 + texts.map(|texts| texts.distinct.len() as u32).sum::<u32>()
    }
}
impl Got<'_> {
    fn write(self, out: &mut Vec<u8>) {
        match self {
            Self::Value(value) => value.write(out),
            Self::Digits(number) => {
                out.push(b'"');
                write_number(out, number);
                out.push(b'"');
            }
        }
    }
}

/// Attributes without a column of their own.
#[derive(Debug)]
pub(crate) struct Rest {
    /// Name, and its range among `rows` and `values`.
    pub(crate) names: Vec<(u32, std::ops::Range<usize>)>,
    pub(crate) rows: Vec<u32>,
    pub(crate) values: Values,
}

/// Lines kept as they are.
#[derive(Debug)]
pub(crate) struct Others {
    is_other: Vec<bool>,
    /// A definition of the segment, or one of `texts`.
    known: Vec<Result<u32, u32>>,
    texts: Texts,
}

impl Others {
    /// Those that are no definition of the segment, with the number of records
    /// before each in the block.
    pub(crate) fn unknown(&self) -> impl Iterator<Item = (usize, &[u8])> {
        let others = self.is_other.iter().enumerate();
        let others = others.filter(|(_, other)| **other);
        let others = others.zip(&self.known).enumerate();
        others.filter_map(|(before, ((line, _), known))| {
            let text = known.err()?;
            Some((line - before, self.texts.get(text as usize)))
        })
    }
}

/// Something that was read of a block.
#[derive(Debug)]
pub(crate) enum Column {
    Others(Others),
    Numbers(Vec<u64>),
    Optional(Places, Vec<u64>),
    Texts(Places, Texts),
    Values(Places, Values),
    Bits(Vec<bool>),
    Rest(Rest),
}

/// Read one column of a block with `lines` lines and `rows` records in
/// columns. `times` are needed for [`needs_time`].
pub(crate) fn decode(
    id: ColumnId,
    streams: &[Vec<u8>],
    lines: usize,
    rows: usize,
    times: Option<&[u64]>,
    names: usize,
) -> io::Result<Column> {
    let mut input = Source::new(streams)?;
    let input_ref = &mut input;
    let column = match id.0 {
        Part::Other => {
            let is_other = read_bits(input_ref, lines)?;
            let others = is_other.iter().filter(|&&other| other).count();
            if others != lines - rows {
                return Err(damaged());
            }
            let known = read_bits(input_ref, others)?;
            let count = known.iter().filter(|&&known| known).count();
            let references = read_numbers(input_ref, count, None)?;
            let mut references = references.into_iter();
            let mut text = 0;
            let known = known
                .into_iter()
                .map(|known| {
                    if known {
                        let number = references.next().ok_or_else(damaged)?;
                        u32::try_from(number).map(Ok).map_err(|_| damaged())
                    } else {
                        text += 1;
                        Ok(Err(text - 1))
                    }
                })
                .collect::<io::Result<Vec<_>>>()?;
            let texts = read_texts(input_ref, others - count)?;
            Column::Others(Others {
                is_other,
                known,
                texts,
            })
        }
        Part::Lengths => Column::Numbers(read_numbers(input_ref, lines, None)?),
        Part::Time | Part::Source => Column::Numbers(read_numbers(input_ref, rows, None)?),
        Part::Received => Column::Numbers(read_numbers(input_ref, rows, times)?),
        Part::Observed
        | Part::Compact
        | Part::Rewritten
        | Part::Severity
        | Part::Dropped
        | Part::Flags
        | Part::Definition => {
            let (places, count) = Places::read(input_ref, rows)?;
            let base = times.map(|times| places.pick(times));
            Column::Optional(places, read_numbers(input_ref, count, base.as_deref())?)
        }
        Part::Redaction
        | Part::SeverityText
        | Part::Trace
        | Part::Span
        | Part::Event
        | Part::ServiceId => {
            let (places, count) = Places::read(input_ref, rows)?;
            Column::Texts(places, read_texts(input_ref, count)?)
        }
        Part::Body | Part::Attribute => {
            let (places, count) = Places::read(input_ref, rows)?;
            let base = times.map(|times| places.pick(times));
            Column::Values(places, Values::read(input_ref, count, base.as_deref())?)
        }
        Part::HasSpan => Column::Bits(read_bits(input_ref, rows)?),
        Part::Rest => {
            let count = input_ref.number()?;
            let mut ranges = Vec::new();
            let mut total = 0_usize;
            for _ in 0..count {
                let (name, uses) = (input_ref.number()?, input_ref.number()?);
                if name >= names as u64 || uses > rows as u64 {
                    return Err(damaged());
                }
                let start = total;
                total += uses as usize;
                ranges.push((name as u32, start..total));
            }
            let mut all = Vec::with_capacity(total.min(1 << 20));
            let gaps = read_numbers(input_ref, total, None)?;
            for (_, range) in &ranges {
                let mut next = 0_u64;
                for &gap in &gaps[range.clone()] {
                    let row = next.checked_add(gap).filter(|&row| row < rows as u64);
                    let row = row.ok_or_else(damaged)?;
                    all.push(row as u32);
                    next = row + 1;
                }
            }
            Column::Rest(Rest {
                names: ranges,
                rows: all,
                values: Values::read(input_ref, total, None)?,
            })
        }
    };
    input.finish()?;
    Ok(column)
}

/// Whether [`decode`] needs the times of the records for this column.
pub(crate) fn needs_time(id: ColumnId, names: &[Name]) -> bool {
    match id.0 {
        Part::Observed | Part::Received => true,
        Part::Attribute => names
            .get(id.1 as usize)
            .is_some_and(|name| near_time(name.span, &name.text)),
        _ => false,
    }
}

/// All columns of a block.
pub(crate) struct Lines<'a> {
    columns: Vec<(ColumnId, Column)>,
    names: &'a [Name],
    /// Attributes in the order of a line: name, whether of the span object,
    /// and either a column or a range of the rest.
    order: Vec<(u32, Result<usize, std::ops::Range<usize>>)>,
    /// How much of each range of the rest is for earlier rows.
    used: Vec<usize>,
}

impl<'a> Lines<'a> {
    pub(crate) fn new(columns: Vec<(ColumnId, Column)>, names: &'a [Name]) -> io::Result<Self> {
        let mut order = Vec::new();
        for (at, (id, column)) in columns.iter().enumerate() {
            if id.0 == Part::Attribute {
                order.push((id.1, Ok(at)));
            }
            if let Column::Rest(rest) = column {
                let ranges = rest.names.iter();
                order.extend(ranges.map(|(name, range)| (*name, Err(range.clone()))));
            }
        }
        if order.iter().any(|(name, _)| *name as usize >= names.len()) {
            return Err(damaged());
        }
        // Members of the span object are where that is among the attributes.
        order.sort_by_cached_key(|(name, _)| {
            let name = &names[*name as usize];
            if name.span {
                (SPAN, 1, &*name.text)
            } else {
                (&*name.text, 0, "")
            }
        });
        Ok(Self {
            used: vec![0; order.len()],
            columns,
            names,
            order,
        })
    }

    fn column(&self, part: Part) -> Option<&Column> {
        let at = self
            .columns
            .binary_search_by_key(&(part, 0), |(id, _)| *id)
            .ok()?;
        Some(&self.columns[at].1)
    }
    fn number(&self, part: Part, row: usize) -> Option<u64> {
        match self.column(part)? {
            Column::Numbers(all) => Some(all[row]),
            Column::Optional(places, all) => places.get(row).map(|at| all[at]),
            _ => None,
        }
    }
    fn text(&self, part: Part, row: usize) -> Option<&[u8]> {
        match self.column(part)? {
            Column::Texts(places, texts) => places.get(row).map(|at| texts.get(at)),
            _ => None,
        }
    }

    /// Write all `lines` as they were, or without those rows that are not to
    /// be kept. Returns the number of each line that was written then.
    pub(crate) fn write(
        &mut self,
        out: &mut Vec<u8>,
        lines: usize,
        definitions: &[Box<str>],
        keep: Option<&[bool]>,
    ) -> io::Result<Vec<u32>> {
        let mut written = Vec::new();
        let lengths = match self.column(Part::Lengths) {
            Some(Column::Numbers(lengths)) if lengths.len() == lines => lengths.clone(),
            _ => return Err(damaged()),
        };
        let others = self
            .columns
            .iter_mut()
            .find(|(id, _)| id.0 == Part::Other)
            .map(|(_, column)| std::mem::replace(column, Column::Bits(Vec::new())));
        let others = match &others {
            Some(Column::Others(others)) => Some(others),
            _ => None,
        };
        let start = out.len();
        let (mut row, mut other) = (0, 0);
        for (line, len) in lengths.into_iter().enumerate() {
            let before = out.len();
            let kept = match others {
                Some(others) if others.is_other[line] => {
                    match others.known[other] {
                        Ok(number) => {
                            let text = definitions.get(number as usize).ok_or_else(damaged)?;
                            out.extend(text.as_bytes());
                            out.push(b'\n');
                        }
                        Err(text) => out.extend(others.texts.get(text as usize)),
                    }
                    true
                }
                _ => false,
            };
            if kept {
                other += 1;
            } else {
                row += 1;
                if keep.is_some_and(|keep| !keep[row - 1]) {
                    continue;
                }
                self.record(out, row - 1)?;
                out.push(b'\n');
            }
            if keep.is_some() {
                written.push(line as u32);
            }
            if (out.len() - before) as u64 != len || out.len() - start > super::MAX_DECODED {
                return Err(damaged());
            }
        }
        Ok(written)
    }

    fn record(&mut self, out: &mut Vec<u8>, row: usize) -> io::Result<()> {
        let number = |out: &mut Vec<u8>, name: &str, value: Option<u64>| {
            if let Some(value) = value {
                member(out, name);
                write_number(out, value);
                out.push(b',');
            }
        };
        let text = |out: &mut Vec<u8>, name: &str, value: Option<&[u8]>| {
            if let Some(value) = value {
                member(out, name);
                out.push(b'"');
                out.extend(value);
                out.extend(b"\",");
            }
        };
        out.push(b'{');
        if let Some(redaction) = self.text(Part::Redaction, row) {
            member(out, "redaction");
            out.extend(redaction);
            out.push(b',');
        }
        let time = self.number(Part::Time, row).ok_or_else(damaged)?;
        match self.number(Part::Source, row).unwrap_or(1) {
            0 => {}
            1 => number(out, "time_unix_nano", Some(time)),
            _ => number(out, "time_unix_nano", Some(0)),
        }
        number(
            out,
            "observed_time_unix_nano",
            self.number(Part::Observed, row),
        );
        let received = self.number(Part::Received, row).ok_or_else(damaged)?;
        if let Some(mask) = self.number(Part::Compact, row) {
            member(out, "vela_c");
            out.push(b'[');
            write_number(out, received);
            out.push(b',');
            write_number(out, mask);
            if let Some(rewritten) = self.number(Part::Rewritten, row) {
                out.push(b',');
                write_number(out, rewritten);
            }
            out.extend(b"],");
        } else {
            number(out, "received_unix_nano", Some(received));
        }
        number(out, "severity_number", self.number(Part::Severity, row));
        text(out, "severity_text", self.text(Part::SeverityText, row));
        if let Some(Column::Values(places, values)) = self.column(Part::Body)
            && let Some(at) = places.get(row)
        {
            member(out, "body");
            values.get(at).write(out);
            out.push(b',');
        }
        self.attributes(out, row);
        number(
            out,
            "dropped_attributes_count",
            self.number(Part::Dropped, row),
        );
        text(out, "trace_id", self.text(Part::Trace, row));
        text(out, "span_id", self.text(Part::Span, row));
        number(out, "flags", self.number(Part::Flags, row));
        text(out, "event_name", self.text(Part::Event, row));
        number(out, "res", self.number(Part::Definition, row));
        text(out, "vela_service_id", self.text(Part::ServiceId, row));
        close(out);
        Ok(())
    }

    fn attributes(&mut self, out: &mut Vec<u8>, row: usize) {
        let has_span = match self.column(Part::HasSpan) {
            Some(Column::Bits(bits)) => bits[row],
            _ => false,
        };
        let start = out.len();
        member(out, "attributes");
        out.push(b'{');
        let empty = out.len();
        let mut used = std::mem::take(&mut self.used);
        let mut span_open = false;
        let mut span_done = !has_span;
        for ((name, place), used) in self.order.iter().zip(&mut used) {
            let name = &self.names[*name as usize];
            let value = match place {
                Ok(column) => match &self.columns[*column].1 {
                    Column::Values(places, values) => places.get(row).map(|at| values.get(at)),
                    _ => None,
                },
                Err(range) => match self.column(Part::Rest) {
                    Some(Column::Rest(rest)) => {
                        // Rows can be left out.
                        let rows = &rest.rows[range.clone()];
                        *used += rows[*used..]
                            .iter()
                            .take_while(|&&r| (r as usize) < row)
                            .count();
                        (rows.get(*used) == Some(&(row as u32)))
                            .then(|| rest.values.get(range.start + *used))
                    }
                    _ => None,
                },
            };
            if !span_done && !span_open && (name.span || &*name.text > SPAN) {
                string(out, SPAN);
                out.push(b'{');
                span_open = true;
            }
            if span_open && !name.span {
                close(out);
                out.push(b',');
                (span_open, span_done) = (false, true);
            }
            if let Some(value) = value {
                string(out, &name.text);
                value.write(out);
                out.push(b',');
            }
        }
        self.used = used;
        if !span_done && !span_open {
            string(out, SPAN);
            out.push(b'{');
            span_open = true;
        }
        if span_open {
            close(out);
            out.push(b',');
        }
        if out.len() == empty {
            out.truncate(start);
        } else {
            close(out);
            out.push(b',');
        }
    }
}

fn string(out: &mut Vec<u8>, name: &str) {
    out.push(b'"');
    out.extend(name.as_bytes());
    out.extend(b"\":");
}
fn member(out: &mut Vec<u8>, name: &str) {
    string(out, name);
}
/// End an object whose members end with a comma.
fn close(out: &mut Vec<u8>) {
    match out.last_mut() {
        Some(last @ b',') => *last = b'}',
        _ => out.push(b'}'),
    }
}

/// Put the lines of a block together again.
#[cfg(test)]
pub(crate) fn round_trip(text: &[u8]) -> (Vec<Encoded>, usize) {
    let mut names = Names::default();
    let mut definitions: Vec<Box<str>> = Vec::new();
    let encoded = encode(text, &mut names, &mut |line| {
        let line = std::str::from_utf8(line).unwrap();
        line.contains("\"vela_def\":\"res\"").then(|| {
            definitions.push(line.into());
            definitions.len() as u32 - 1
        })
    });
    let lines = text.split_inclusive(|&b| b == b'\n').count();
    let mut others = 0;
    let mut times = None;
    let mut columns = Vec::new();
    if encoded[0].id.0 == Part::Other {
        // The container has this number.
        let mut input = Source::new(&encoded[0].streams).unwrap();
        others = read_bits(&mut input, lines)
            .unwrap()
            .iter()
            .filter(|&&b| b)
            .count();
    }
    for column in &encoded {
        let base = needs_time(column.id, &names.all)
            .then_some(times.as_deref())
            .flatten();
        let got = decode(
            column.id,
            &column.streams,
            lines,
            lines - others,
            base,
            names.all.len(),
        )
        .unwrap_or_else(|_| panic!("{:?}", column.id));
        if let (Part::Time, Column::Numbers(all)) = (column.id.0, &got) {
            times = Some(all.clone());
        }
        columns.push((column.id, got));
    }
    let mut out = Vec::new();
    let mut whole = Lines::new(columns, &names.all).unwrap();
    whole.write(&mut out, lines, &definitions, None).unwrap();
    if out != text {
        let pairs = out.split(|&b| b == b'\n').zip(text.split(|&b| b == b'\n'));
        for (out, text) in pairs {
            assert_eq!(String::from_utf8_lossy(out), String::from_utf8_lossy(text));
        }
        panic!("lines are missing");
    }
    (encoded, others)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_lines_come_back_as_they_were() {
        let lines = [
            r#"{"vela_def":"epoch","epoch":"4ebfb012e771a8a78f32ad571ca25859","start_ordinal":0}"#,
            r#"{"vela_def":"res","id":1,"resource":{"attributes":{"service.name":"a"}}}"#,
            r#"{"time_unix_nano":5,"vela_c":[9,2],"res":1}"#,
            r#"{"time_unix_nano":0,"observed_time_unix_nano":7,"received_unix_nano":9}"#,
            r#"{"observed_time_unix_nano":0,"received_unix_nano":9,"body":null}"#,
            r#"{"received_unix_nano":18446744073709551615,"body":"a\"b\\","attributes":{"a":1,"b":-0,"c":-5,"d":1.50,"e":1e9,"f":[1,{"x":"]}"}],"g":{},"h":"","i":"é\u00e9","j":true,"k":false,"l":null,"m":9223372036854775808}}"#,
            r#"{"received_unix_nano":3,"attributes":{"a":"x","otel.span":{},"z":"y"}}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":{"end_unix_nano":"12","start_unix_nano":"012"}}}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":{"end_unix_nano":"4"},"zz":1},"trace_id":"AB","span_id":"0a"}"#,
            r#"{"received_unix_nano":3,"attributes":{"otel.span":"text"}}"#,
            r#"{"received_unix_nano":3,"attributes":{"b":1,"a":2}}"#,
            r#"{"received_unix_nano":3,"attributes":{}}"#,
            r#"{"received_unix_nano":03}"#,
            r#"{ "received_unix_nano":3}"#,
            r#"{"received_unix_nano":3,"new_member":1}"#,
            r#"{"ts_ms":5,"level":"info","service":"a","msg":"legacy"}"#,
            "",
            "  ",
            "not json at all",
            r#"{"redaction":{"policy_version":1},"time_unix_nano":5,"vela_c":[9,770,1],"severity_number":9,"severity_text":"odd","body":"x 12","attributes":{"otel.span":{"a":1},"p":"q"},"dropped_attributes_count":3,"trace_id":"0123456789abcdef0123456789abcdef","span_id":"0123456789abcdef","flags":1,"event_name":"e","res":1,"vela_service_id":"s"}"#,
        ];
        for text in lines {
            round_trip(format!("{text}\n").as_bytes());
        }
        let all = lines.join("\n") + "\n";
        let (_, others) = round_trip(all.as_bytes());
        // Two definitions, and lines that a writer would not make.
        assert_eq!(others, 12);
        // A last line without an end, which a seal never has.
        round_trip(all.trim_end().as_bytes());
        let many: String = (0..300)
            .map(|n| lines[n * 7 % lines.len()].replace("3", &n.to_string()) + "\n")
            .collect();
        round_trip(many.as_bytes());
    }
}

#[cfg(test)]
mod sizes {
    /// Sizes of the columns of sample files: `VELA_COL_SAMPLES=a:b cargo test
    /// --release col::shred::sizes -- --ignored --nocapture`.
    #[test]
    #[ignore = "needs sample files"]
    fn of_samples() {
        for path in std::env::var("VELA_COL_SAMPLES").unwrap().split(':') {
            let text = std::fs::read(path).unwrap();
            let mut sizes = std::collections::BTreeMap::new();
            let (mut start, mut lines, mut total) = (0, 0, 0);
            let began = std::time::Instant::now();
            while start < text.len() {
                let (mut end, mut rows) = (start, 0);
                while end < text.len()
                    && rows < crate::col::MAX_ROWS
                    && end - start < crate::col::TARGET_RAW_BYTES
                {
                    end += memchr::memchr(b'\n', &text[end..]).unwrap() + 1;
                    rows += 1;
                }
                let (columns, _) = super::round_trip(&text[start..end]);
                for column in columns {
                    let size: usize = column
                        .streams
                        .iter()
                        .map(|s| zstd::bulk::compress(s, 3).unwrap().len().min(s.len()) + 10)
                        .sum();
                    total += size;
                    *sizes.entry((column.id, column.streams.len())).or_insert(0) += size;
                }
                start = end;
                lines += rows;
            }
            println!(
                "{path}: {lines} lines, {:.2} bytes each, {:?}",
                total as f64 / lines as f64,
                began.elapsed()
            );
            let mut sizes: Vec<_> = sizes.into_iter().collect();
            sizes.sort_by_key(|s| std::cmp::Reverse(s.1));
            for (id, size) in sizes.iter().take(12) {
                println!("  {id:?} {:.2}", *size as f64 / lines as f64);
            }
        }
    }
}
