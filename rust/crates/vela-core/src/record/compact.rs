//! Compact record lines (`req-c7m2e4`).
//!
//! A compact line has `"vela_c":[<received_unix_nano>,<mask>]` (with a third
//! element, the rewrite count, when bit 9 is set) where a full line has
//! `received_unix_nano`. Each bit of the mask names a member that the writer
//! left out because the rest of the line implies it. A member that the record
//! does not have is simply absent, and its bit is clear.

use super::LogRecord;
use crate::diagnostics::Redaction;
use serde::de::{Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};

/// The member of a compact line that replaces `received_unix_nano`.
pub const KEY: &str = "vela_c";
/// The attribute that holds a span's own fields.
pub const SPAN: &str = "otel.span";

/// `otel.span.start_unix_nano`, restored from `time_unix_nano`.
pub const START: u32 = 1;
/// `observed_time_unix_nano`, restored from the span end or `time_unix_nano`.
pub const OBSERVED: u32 = 1 << 1;
/// `otel.span.duration_ms`, restored from both ends of the span.
pub const DURATION: u32 = 1 << 2;
/// `event_name: "otel.span"`.
pub const EVENT: u32 = 1 << 3;
/// `otel.span.attrs_truncated: false`.
pub const ATTRS_TRUNCATED: u32 = 1 << 4;
/// `otel.span.stack_truncated: false`.
pub const STACK_TRUNCATED: u32 = 1 << 5;
/// `otel.span.dropped_count: 0`.
pub const DROPPED_COUNT: u32 = 1 << 6;
/// `otel.span.projection: "full"`.
pub const PROJECTION: u32 = 1 << 7;
/// `severity_text`, the short name of `severity_number`.
pub const SEVERITY_TEXT: u32 = 1 << 8;
/// `redaction` with the default provenance and the stored rewrite count.
pub const REDACTION: u32 = 1 << 9;
/// Every bit that has a meaning.
pub const ALL: u32 = (1 << 10) - 1;
/// Bits that need an `otel.span` object.
pub const SPAN_BITS: u32 =
    START | DURATION | EVENT | ATTRS_TRUNCATED | STACK_TRUNCATED | DROPPED_COUNT | PROJECTION;

/// Span members with a fixed default value.
const DEFAULTS: [(u32, &str); 4] = [
    (ATTRS_TRUNCATED, "attrs_truncated"),
    (STACK_TRUNCATED, "stack_truncated"),
    (DROPPED_COUNT, "dropped_count"),
    (PROJECTION, "projection"),
];

fn default_value(bit: u32) -> Value {
    match bit {
        DROPPED_COUNT => Value::from(0),
        PROJECTION => Value::from("full"),
        _ => Value::Bool(false),
    }
}

/// The `OpenTelemetry` short name of a severity number.
#[must_use]
pub fn short_name(number: u8) -> Option<&'static str> {
    const NAMES: [&str; 24] = [
        "TRACE", "TRACE2", "TRACE3", "TRACE4", "DEBUG", "DEBUG2", "DEBUG3", "DEBUG4", "INFO",
        "INFO2", "INFO3", "INFO4", "WARN", "WARN2", "WARN3", "WARN4", "ERROR", "ERROR2", "ERROR3",
        "ERROR4", "FATAL", "FATAL2", "FATAL3", "FATAL4",
    ];
    NAMES.get(usize::from(number).checked_sub(1)?).copied()
}

/// The keys and fixed texts that restoring a bit brings back. A text search
/// can find a compact line through any of them, or through a number when the
/// bit restores one.
#[must_use]
pub fn restored_texts(bit: u32) -> &'static [&'static str] {
    match bit {
        START => &["start_unix_nano"],
        OBSERVED => &["observed_time_unix_nano"],
        DURATION => &["duration_ms"],
        EVENT => &["event_name", "otel.span"],
        ATTRS_TRUNCATED => &["attrs_truncated", "false"],
        STACK_TRUNCATED => &["stack_truncated", "false"],
        DROPPED_COUNT => &["dropped_count"],
        PROJECTION => &["projection", "full"],
        SEVERITY_TEXT => &[
            "severity_text",
            "TRACE",
            "TRACE2",
            "TRACE3",
            "TRACE4",
            "DEBUG",
            "DEBUG2",
            "DEBUG3",
            "DEBUG4",
            "INFO",
            "INFO2",
            "INFO3",
            "INFO4",
            "WARN",
            "WARN2",
            "WARN3",
            "WARN4",
            "ERROR",
            "ERROR2",
            "ERROR3",
            "ERROR4",
            "FATAL",
            "FATAL2",
            "FATAL3",
            "FATAL4",
        ],
        REDACTION => &[
            "redaction",
            "policy_version",
            "removed_keys",
            "removed_keys_overflow",
            "rewritten_values",
        ],
        _ => &[],
    }
}

/// Bits whose restored value is a number.
pub const NUMBER_BITS: u32 = START | OBSERVED | DURATION | DROPPED_COUNT | REDACTION;

/// The value of `"vela_c"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Compact {
    pub received: u64,
    pub mask: u32,
    /// The rewrite count of a restored `redaction`.
    pub rewritten: Option<u64>,
}

impl Compact {
    fn is_valid(self) -> bool {
        self.mask & !ALL == 0 && (self.mask & REDACTION != 0) == self.rewritten.is_some()
    }
}

impl<'de> Deserialize<'de> for Compact {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct CompactVisitor;
        impl<'de> Visitor<'de> for CompactVisitor {
            type Value = Compact;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("[received_unix_nano, mask] or [received_unix_nano, mask, rewritten]")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Compact, A::Error> {
                let missing = || A::Error::custom("short vela_c");
                let received = seq.next_element::<u64>()?.ok_or_else(missing)?;
                let mask = seq.next_element::<u32>()?.ok_or_else(missing)?;
                let rewritten = seq.next_element::<u64>()?;
                if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(A::Error::custom("long vela_c"));
                }
                let compact = Compact {
                    received,
                    mask,
                    rewritten,
                };
                if compact.is_valid() {
                    Ok(compact)
                } else {
                    Err(A::Error::custom("invalid vela_c mask"))
                }
            }
        }
        d.deserialize_seq(CompactVisitor)
    }
}

/// A decimal string of nanoseconds, as `otel.span` keeps its ends.
fn nanos(value: Option<&Value>) -> Option<u64> {
    value?.as_str()?.parse().ok()
}

fn span_duration(start: u64, end: u64) -> Value {
    // The ingest computation of `duration_ms`.
    Value::from(end.saturating_sub(start) as f64 / 1_000_000.0)
}

/// What restoring a compact line adds besides the members of `otel.span`.
#[derive(Debug, Default)]
pub struct Restored {
    pub observed: Option<u64>,
    pub severity_text: Option<&'static str>,
    pub event_name: Option<&'static str>,
    pub redaction: Option<Redaction>,
}

/// Restore the members that `compact` names. `present` has the bits of the
/// top-level members ([`OBSERVED`], [`EVENT`], [`SEVERITY_TEXT`],
/// [`REDACTION`]) that the line has. `span` is the `otel.span` object, if the
/// record has one, and gets its members back here. `Err` means that the line
/// is not a record.
pub fn restore(
    compact: Compact,
    time: Option<u64>,
    severity_number: Option<u8>,
    present: u32,
    span: Option<&mut Map<String, Value>>,
) -> Result<Restored, &'static str> {
    const INVALID: &str = "inconsistent compact record";
    let mask = compact.mask;
    if !compact.is_valid() || mask & present & (OBSERVED | EVENT | SEVERITY_TEXT | REDACTION) != 0 {
        return Err(INVALID);
    }
    let mut restored = Restored::default();
    let mut end = None;
    let is_span = span.is_some();
    if let Some(span) = span {
        if mask & SPAN_BITS & !EVENT != 0 {
            let missing = |span: &Map<String, Value>, key: &str| {
                (!span.contains_key(key)).then_some(()).ok_or(INVALID)
            };
            if mask & START != 0 {
                missing(span, "start_unix_nano")?;
                let time = time.ok_or(INVALID)?;
                span.insert("start_unix_nano".into(), Value::from(time.to_string()));
            }
            if mask & DURATION != 0 {
                missing(span, "duration_ms")?;
                let start = nanos(span.get("start_unix_nano")).ok_or(INVALID)?;
                let end = nanos(span.get("end_unix_nano")).ok_or(INVALID)?;
                span.insert("duration_ms".into(), span_duration(start, end));
            }
            for (bit, key) in DEFAULTS {
                if mask & bit != 0 {
                    missing(span, key)?;
                    span.insert(key.into(), default_value(bit));
                }
            }
        }
        if mask & OBSERVED != 0 {
            end = Some(nanos(span.get("end_unix_nano")).ok_or(INVALID)?);
        }
    } else if mask & SPAN_BITS != 0 {
        return Err(INVALID);
    }
    if mask & EVENT != 0 {
        restored.event_name = Some(SPAN);
    }
    if mask & OBSERVED != 0 {
        // Never for a time of zero, so that the effective time of a record
        // never depends on a restored member.
        let time = time.filter(|&t| t > 0).ok_or(INVALID)?;
        restored.observed = Some(if is_span { end.ok_or(INVALID)? } else { time });
    }
    if mask & SEVERITY_TEXT != 0 {
        restored.severity_text = Some(severity_number.and_then(short_name).ok_or(INVALID)?);
    }
    if mask & REDACTION != 0 {
        restored.redaction = Some(default_redaction(compact.rewritten.ok_or(INVALID)?));
    }
    Ok(restored)
}

/// The bits of the members that are there.
#[must_use]
pub fn present<const N: usize>(members: [(u32, bool); N]) -> u32 {
    members
        .into_iter()
        .filter(|&(_, there)| there)
        .fold(0, |bits, (bit, _)| bits | bit)
}

pub(super) fn default_redaction(rewritten_values: u64) -> Redaction {
    Redaction {
        policy_version: 1,
        removed_keys: Vec::new(),
        removed_keys_overflow: 0,
        rewritten_values,
    }
}

impl LogRecord {
    /// The members that a compact line of `self` can leave out: each equals
    /// what the rest of the record restores it to.
    #[must_use]
    pub fn compact_mask(&self) -> u32 {
        let mut mask = 0;
        let time = self.time_unix_nano;
        let positive = time.filter(|&t| t > 0);
        if let Some(Value::Object(span)) = self.attributes.get(SPAN) {
            let start = span.get("start_unix_nano");
            if let (Some(time), Some(Value::String(start))) = (time, start)
                && *start == time.to_string()
            {
                mask |= START;
            }
            let end = nanos(span.get("end_unix_nano"));
            if let (Some(start), Some(end)) = (nanos(start), end)
                && span.get("duration_ms") == Some(&span_duration(start, end))
            {
                mask |= DURATION;
            }
            if self.event_name.as_deref() == Some(SPAN) {
                mask |= EVENT;
            }
            for (bit, key) in DEFAULTS {
                if span.get(key) == Some(&default_value(bit)) {
                    mask |= bit;
                }
            }
            if positive.is_some() && end.is_some() && self.observed_time_unix_nano == end {
                mask |= OBSERVED;
            }
        } else if positive.is_some() && self.observed_time_unix_nano == positive {
            mask |= OBSERVED;
        }
        if let Some(name) = self.severity_number.and_then(short_name)
            && self.severity_text.as_deref() == Some(name)
        {
            mask |= SEVERITY_TEXT;
        }
        if let Some(redaction) = &self.redaction
            && **redaction == default_redaction(redaction.rewritten_values)
        {
            mask |= REDACTION;
        }
        mask
    }

    /// Give a record read from a compact line the members that it left out.
    pub(super) fn restore(&mut self, compact: Compact) -> Result<(), &'static str> {
        let present = present([
            (OBSERVED, self.observed_time_unix_nano.is_some()),
            (SEVERITY_TEXT, self.severity_text.is_some()),
            (EVENT, self.event_name.is_some()),
            (REDACTION, self.redaction.is_some()),
        ]);
        let span = match self.attributes.get_mut(SPAN) {
            Some(Value::Object(span)) => Some(span),
            _ => None,
        };
        let restored = restore(
            compact,
            self.time_unix_nano,
            self.severity_number,
            present,
            span,
        )?;
        self.received_unix_nano = compact.received;
        if let Some(observed) = restored.observed {
            self.observed_time_unix_nano = Some(observed);
        }
        if let Some(text) = restored.severity_text {
            self.severity_text = Some(text.into());
        }
        if let Some(name) = restored.event_name {
            self.event_name = Some(name.into());
        }
        if let Some(redaction) = restored.redaction {
            self.redaction = Some(Box::new(redaction));
        }
        Ok(())
    }
}
