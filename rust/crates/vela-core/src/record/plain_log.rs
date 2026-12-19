//! Log records written to their stored lines without copying them first.
//!
//! Most log records of a request have only scalar attributes. Such a record needs
//! no [`LogRecord`] and no tree of values: [`crate::diagnostics`] applies the same
//! redaction rules to its parts in the request, and the stored line is written
//! from these. Failures, exceptions and nested values take the usual way, through
//! [`crate::diagnostics::project`].

use super::{LogRecord, compact as c, json};
use crate::diagnostics::{Redaction, scrub_plain};
use std::borrow::Cow;

/// The largest line that is written this way.
const MAX_LINE: usize = 64 * 1024;

/// An attribute value that is not nested.
#[derive(Debug, Clone)]
pub enum Scalar<'a> {
    Text(Cow<'a, str>),
    Bool(bool),
    Int(i64),
    /// A finite number.
    Double(f64),
}

/// The parts of a log record, as they are in a request.
#[derive(Debug, Default)]
pub struct PlainLog<'a> {
    pub time_unix_nano: u64,
    pub observed_time_unix_nano: u64,
    pub received_unix_nano: u64,
    /// From 1 to 24.
    pub severity_number: Option<u8>,
    pub severity_text: Cow<'a, str>,
    pub body: Option<Cow<'a, str>>,
    /// None has an empty name.
    pub attributes: Vec<(&'a str, Scalar<'a>)>,
    pub dropped_attributes_count: u32,
    pub flags: u32,
    /// Empty, or of 16 and 8 bytes that are not all zero.
    pub trace_id: &'a [u8],
    pub span_id: &'a [u8],
    pub event_name: Cow<'a, str>,
}

/// The stored line of a record, which is what it would be after redaction.
#[derive(Debug, Clone)]
pub struct LogLine {
    pub line: Vec<u8>,
    pub received_unix_nano: u64,
    /// Where `line` has the digits of `received_unix_nano`.
    pub received_span: std::ops::Range<usize>,
}

impl LogLine {
    /// The record of the line. `None` is not expected.
    #[must_use]
    pub fn record(&self) -> Option<LogRecord> {
        serde_json::from_slice(&self.line).ok()
    }
}

/// A log record of a request.
#[derive(Debug, Clone)]
pub enum LogEntry {
    /// One that needed no copy.
    Line(LogLine),
    Record(LogRecord),
}

impl From<LogRecord> for LogEntry {
    fn from(record: LogRecord) -> Self {
        Self::Record(record)
    }
}

impl PlainLog<'_> {
    /// The line to store after redaction. `None` if it takes the record itself to
    /// tell, if two attributes have the same name, or if the line is long.
    #[must_use]
    pub fn line(mut self) -> Option<LogLine> {
        thread_local! {
            static BUFFER: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        // The collector looks for these.
        if matches!(
            &*self.event_name,
            "span.started" | "span.heartbeat" | "vela.pull.gap" | c::SPAN
        ) {
            return None;
        }
        self.attributes.sort_unstable_by_key(|(name, _)| *name);
        if self
            .attributes
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0)
        {
            return None;
        }
        let mut edits = Redaction::default();
        if !scrub_plain(&mut self, &mut edits) {
            return None;
        }
        let redaction = edits.finish();
        BUFFER.with_borrow_mut(|out| {
            out.clear();
            let received_span = self.write(redaction.as_deref(), out)?;
            Some(LogLine {
                line: out.as_slice().into(),
                received_unix_nano: self.received_unix_nano,
                received_span,
            })
        })
    }

    /// The same as [`LogRecord::write_compact_json_with_received_span`].
    fn write(
        &self,
        redaction: Option<&Redaction>,
        out: &mut Vec<u8>,
    ) -> Option<std::ops::Range<usize>> {
        let positive = |n: u64| (n > 0).then_some(n);
        let some = |text: &str| !text.is_empty();
        let mut mask = 0;
        if self.time_unix_nano > 0 && self.observed_time_unix_nano == self.time_unix_nano {
            mask |= c::OBSERVED;
        }
        if some(&self.severity_text)
            && self.severity_number.and_then(c::short_name) == Some(&*self.severity_text)
        {
            mask |= c::SEVERITY_TEXT;
        }
        out.push(b'{');
        if let Some(redaction) = redaction {
            if *redaction == c::default_redaction(redaction.rewritten_values) {
                mask |= c::REDACTION;
            } else {
                out.extend(b"\"redaction\":");
                json::other(out, redaction);
                out.push(b',');
            }
        }
        json::number(out, "time_unix_nano", positive(self.time_unix_nano));
        if mask & c::OBSERVED == 0 {
            json::number(
                out,
                "observed_time_unix_nano",
                positive(self.observed_time_unix_nano),
            );
        }
        out.extend(if mask == 0 {
            &b"\"received_unix_nano\":"[..]
        } else {
            b"\"vela_c\":["
        });
        let received = out.len();
        json::other(out, &self.received_unix_nano);
        let received = received..out.len();
        if mask != 0 {
            out.push(b',');
            json::other(out, &mask);
            if let Some(redaction) = redaction.filter(|_| mask & c::REDACTION != 0) {
                out.push(b',');
                json::other(out, &redaction.rewritten_values);
            }
            out.push(b']');
        }
        out.push(b',');
        json::number(out, "severity_number", self.severity_number);
        if mask & c::SEVERITY_TEXT == 0 {
            let text = some(&self.severity_text).then_some(&*self.severity_text);
            json::text(out, "severity_text", text);
        }
        json::text(out, "body", self.body.as_deref());
        if !self.attributes.is_empty() {
            out.extend(b"\"attributes\":{");
            for (name, value) in &self.attributes {
                json::string(out, name);
                out.push(b':');
                match value {
                    Scalar::Text(text) => json::string(out, text),
                    Scalar::Bool(value) => json::other(out, value),
                    Scalar::Int(value) => json::other(out, value),
                    Scalar::Double(value) => json::other(out, value),
                }
                out.push(b',');
                if out.len() > MAX_LINE {
                    return None;
                }
            }
            *out.last_mut()? = b'}';
            out.push(b',');
        }
        let nonzero = |n: u32| (n != 0).then_some(n);
        json::number(
            out,
            "dropped_attributes_count",
            nonzero(self.dropped_attributes_count),
        );
        for (name, id) in [("trace_id", self.trace_id), ("span_id", self.span_id)] {
            if !id.is_empty() {
                json::hex(out, name, id);
            }
        }
        json::number(out, "flags", nonzero(self.flags));
        json::text(
            out,
            "event_name",
            some(&self.event_name).then_some(&*self.event_name),
        );
        *out.last_mut()? = b'}';
        (out.len() <= MAX_LINE).then_some(received)
    }
}
