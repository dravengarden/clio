//! Skip stored lines that cannot match a query before parsing them as JSON.
//!
//! A skipped line is never reported, so every test here is a necessary
//! condition: when in doubt, the line is parsed. Sealing refuses damaged lines and
//! unresolved definitions, so skipping cannot hide either of them in a trusted
//! segment. In an active file, the caller also checks every skipped line.

use memchr::memmem;
use serde::de::{Deserializer as _, IgnoredAny, MapAccess, Visitor};
use std::borrow::Cow;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use vela_core::{QuerySpec, Severity, severity_from_number};

/// Printable ASCII without `"` or `\` appears verbatim inside JSON strings.
fn is_verbatim_in_json(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| (0x20..=0x7e).contains(&b) && b != b'"' && b != b'\\')
}

enum Needle {
    Exact(Box<memmem::Finder<'static>>),
    IgnoreCase(IgnoreCase),
}

impl Needle {
    fn new(text: &str, ignore_case: bool) -> Self {
        if ignore_case && text.bytes().any(|b| b.is_ascii_alphabetic()) {
            Self::IgnoreCase(IgnoreCase::new(text))
        } else {
            Self::Exact(Box::new(memmem::Finder::new(text.as_bytes()).into_owned()))
        }
    }

    fn is_in(&self, hay: &[u8]) -> bool {
        match self {
            Self::Exact(finder) => finder.find(hay).is_some(),
            Self::IgnoreCase(needle) => needle.is_in(hay),
        }
    }
}

/// ASCII case-insensitive search. Looks at many places at a time for the two
/// bytes that are expected to be the rarest in a stored record.
struct IgnoreCase {
    lower: Vec<u8>,
    /// Their places in `lower`.
    rare: [usize; 2],
}

impl IgnoreCase {
    fn new(text: &str) -> Self {
        const RARE_FIRST: &[u8] =
            b"zqxjkwvyhgfbpm#@!%&*+=;<>?~^|$()[]/9876543210dculsnroatie_.-:, ";
        let lower = text.to_ascii_lowercase().into_bytes();
        let rank = |b: u8| RARE_FIRST.iter().position(|&r| r == b).unwrap_or(0);
        let mut places: Vec<_> = (0..lower.len()).collect();
        places.sort_by_key(|&i| rank(lower[i]));
        let first = places.first().copied().unwrap_or(0);
        Self {
            rare: [first, places.get(1).copied().unwrap_or(first)],
            lower,
        }
    }

    fn is_in(&self, hay: &[u8]) -> bool {
        const STEP: usize = 32;
        // Letters differ by this bit only. Other bytes can look equal too, and
        // are told apart later.
        const CASE: u8 = 0x20;
        let Some(last_start) = hay.len().checked_sub(self.lower.len()) else {
            return false;
        };
        let columns = self.rare.map(|at| &hay[at..=last_start + at]);
        let bytes = self.rare.map(|at| self.lower[at] | CASE);
        let rare = |a: u8, b: u8| (a | CASE) ^ bytes[0] | (b | CASE) ^ bytes[1] == 0;
        let matches = |start: usize| {
            rare(columns[0][start], columns[1][start])
                && hay[start..start + self.lower.len()].eq_ignore_ascii_case(&self.lower)
        };
        let (first, tail) = columns[0].as_chunks::<STEP>();
        let (second, _) = columns[1].as_chunks::<STEP>();
        let found = first.iter().zip(second).enumerate().any(|(i, (a, b))| {
            let hits = a
                .iter()
                .zip(b)
                .fold(0, |n, (a, b)| n | u8::from(rare(*a, *b)));
            hits != 0 && (i * STEP..(i + 1) * STEP).any(matches)
        });
        found || (last_start + 1 - tail.len()..=last_start).any(matches)
    }
}

/// A lower bound that rises while threads use it.
#[derive(Debug)]
pub struct Least(AtomicU64);

impl Least {
    #[must_use]
    pub fn new(least: f64) -> Self {
        Self(AtomicU64::new(least.to_bits()))
    }
    pub fn set(&self, least: f64) {
        self.0.store(least.to_bits(), Relaxed);
    }
    #[must_use]
    pub fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Relaxed))
    }
}

/// What every record of interest to a [`crate::visit_dir`] caller has. It only
/// saves work: the caller can still be shown records without it.
#[derive(Debug, Clone, Copy)]
pub enum Need<'a> {
    Nothing,
    /// Text in one of its keys or values.
    Text(&'a str),
    /// A number under this key, at any depth, that is at least as large. The
    /// caller may raise the bound while it sees records.
    AtLeast(&'a str, &'a Least),
}

/// `"key":` in a line and the least number wanted after it.
#[derive(Clone, Copy)]
struct AtLeast<'a> {
    key: &'a memmem::Finder<'static>,
    least: &'a Least,
}

impl AtLeast<'_> {
    fn is_in(self, hay: &[u8]) -> bool {
        let least = self.least.get();
        self.key.find_iter(hay).any(|at| {
            let rest = &hay[at + self.key.needle().len()..];
            let end = rest.iter().position(|b| matches!(b, b',' | b'}' | b']'));
            let number = end.and_then(|end| std::str::from_utf8(&rest[..end]).ok());
            // Anything but a plain number is for the decoder to judge.
            number
                .and_then(|text| text.parse::<f64>().ok())
                .is_none_or(|number| number >= least)
        })
    }
}

/// Conditions that hold for every line of every file.
pub(crate) struct LinePrefilter<'n> {
    /// Every group needs one of its needles.
    groups: Vec<Vec<Needle>>,
    /// `--contains`. A definition line can satisfy it for later records.
    contains: Option<Needle>,
    /// Text the caller needs in a record. A definition line can also supply it.
    required: Option<Needle>,
    /// A key with its least number. A definition line can also supply it.
    at_least: Option<(memmem::Finder<'static>, &'n Least)>,
    number_key: &'n str,
    min_level: Option<Severity>,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    definition: memmem::Finder<'static>,
}

impl<'n> LinePrefilter<'n> {
    pub(crate) fn from_query(spec: &QuerySpec) -> Self {
        let mut groups = Vec::new();
        let mut push = |values: &[String], ignore_case: bool| {
            if !values.is_empty() && values.iter().all(|v| is_verbatim_in_json(v)) {
                groups.push(values.iter().map(|v| Needle::new(v, ignore_case)).collect());
            }
        };
        if let Some(code) = &spec.code {
            push(std::slice::from_ref(code), false);
        }
        let mut min_level = spec.min_level;
        if let Some(filter) = &spec.filter {
            let hints = filter.index_hints();
            for (values, ignore_case) in [
                (&hints.trace_ids, true),
                (&hints.span_ids, true),
                (&hints.codes, false),
                (&hints.event_names, false),
            ] {
                push(values.as_deref().unwrap_or_default(), ignore_case);
            }
            min_level = min_level.max(hints.min_level);
        }
        Self {
            groups,
            contains: spec
                .contains
                .as_deref()
                .filter(|text| is_verbatim_in_json(text))
                .map(|text| Needle::new(text, true)),
            required: None,
            at_least: None,
            number_key: "",
            min_level: min_level.filter(|&level| level > Severity::Trace),
            from_ms: spec.from_ms,
            to_ms: spec.to_ms,
            // The underscore keeps ids that end in "def" out.
            definition: memmem::Finder::new(b"_def\"").into_owned(),
        }
    }

    /// Also skip records that lack what the caller needs.
    pub(crate) fn needing(mut self, need: Need<'n>) -> Self {
        match need {
            Need::Text(text) if is_verbatim_in_json(text) => {
                self.required = Some(Needle::new(text, false));
            }
            Need::AtLeast(key, least) if is_verbatim_in_json(key) => {
                self.number_key = key;
                let key = format!("\"{key}\":");
                self.at_least = Some((memmem::Finder::new(key.as_bytes()).into_owned(), least));
            }
            _ => {}
        }
        self
    }

    pub(crate) fn is_active(&self) -> bool {
        !self.groups.is_empty()
            || self.contains.is_some()
            || self.required.is_some()
            || self.at_least.is_some()
            || self.min_level.is_some()
            || self.from_ms.is_some()
            || self.to_ms.is_some()
    }

    /// Can a record in `block` have the number that the caller needs?
    pub(crate) fn can_match(&self, block: &crate::blocks::Block) -> bool {
        self.at_least
            .as_ref()
            .is_none_or(|(_, least)| block.can_reach(self.number_key, least))
    }

    /// State for one file, whose lines must be offered in order.
    /// `ts_bounds` are the trusted oldest and newest times in the file.
    pub(crate) fn file(&self, ts_bounds: (u64, u64)) -> FilePrefilter<'_> {
        FilePrefilter {
            check_time: self.reaches_beyond(ts_bounds),
            filter: self,
            contains: self.contains.as_ref(),
            required: self.required.as_ref(),
            at_least: self
                .at_least
                .as_ref()
                .map(|(key, least)| AtLeast { key, least }),
        }
    }

    fn reaches_beyond(&self, (oldest, newest): (u64, u64)) -> bool {
        self.from_ms.is_some_and(|from| oldest < from) || self.to_ms.is_some_and(|to| newest > to)
    }

    fn excluded_by_header(&self, line: &str, check_time: bool) -> bool {
        if self.min_level.is_none() && !check_time {
            return false;
        }
        Header::read(line).is_some_and(|header| {
            self.min_level.is_some_and(|min| header.level < min)
                || self.from_ms.is_some_and(|from| header.ts_ms < from)
                || self.to_ms.is_some_and(|to| header.ts_ms > to)
        })
    }
}

pub(crate) struct FilePrefilter<'a> {
    filter: &'a LinePrefilter<'a>,
    /// The file reaches beyond the wanted time range.
    check_time: bool,
    /// Cleared once a definition could supply the text to later records.
    contains: Option<&'a Needle>,
    required: Option<&'a Needle>,
    at_least: Option<AtLeast<'a>>,
}

impl FilePrefilter<'_> {
    /// The next lines are from a part of the file with these times.
    pub(crate) fn enter(&mut self, ts_bounds: (u64, u64)) {
        self.check_time = self.filter.reaches_beyond(ts_bounds);
    }

    /// Whether no line of `text` can match, unless it has an escape. `text` must
    /// follow the lines that were offered so far.
    pub(crate) fn none_might_match(&self, text: &[u8]) -> bool {
        let lacks = |needle: Option<&Needle>| needle.is_some_and(|needle| !needle.is_in(text));
        let mut groups = self.filter.groups.iter();
        (groups.any(|group| !group.iter().any(|needle| needle.is_in(text)))
            || lacks(self.contains)
            || lacks(self.required))
            && self.filter.definition.find(text).is_none()
    }

    pub(crate) fn line_might_match(&mut self, line: &str) -> bool {
        let hay = line.as_bytes();
        // An escape can spell any needle, and any key, in another way.
        let escaped = memchr::memchr(b'\\', hay).is_some();
        if self.filter.definition.find(hay).is_some() {
            for text in [&mut self.contains, &mut self.required] {
                if escaped || text.is_some_and(|needle| needle.is_in(hay)) {
                    *text = None;
                }
            }
            // Later records inherit the number, so their own lines lack it.
            if escaped
                || self
                    .at_least
                    .is_some_and(|number| number.key.find(hay).is_some())
            {
                self.at_least = None;
            }
            return true;
        }
        if escaped {
            return true;
        }
        self.filter
            .groups
            .iter()
            .all(|group| group.iter().any(|needle| needle.is_in(hay)))
            && self.contains.is_none_or(|needle| needle.is_in(hay))
            && self.required.is_none_or(|needle| needle.is_in(hay))
            && self.at_least.is_none_or(|number| number.is_in(hay))
            && !self.filter.excluded_by_header(line, self.check_time)
    }
}

/// Effective time and level of a `record` line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Header {
    ts_ms: u64,
    level: Severity,
}

impl Header {
    /// Read only as far as the writer's leading fields. `None` means that the
    /// full decoder must decide.
    fn read(line: &str) -> Option<Self> {
        #[derive(serde::Deserialize)]
        struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

        struct Fields<'a>(&'a mut Option<Header>);
        impl<'de> Visitor<'de> for Fields<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a stored record")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
                let (mut time, mut received) = (0_u64, false);
                while let Some(Key(key)) = map.next_key()? {
                    match key.as_ref() {
                        "time_unix_nano" => time = map.next_value()?,
                        "received_unix_nano" => {
                            map.next_value::<u64>()?;
                            received = true;
                        }
                        "severity_number" => {
                            let number: u8 = map.next_value()?;
                            // Otherwise the level or the time comes from another field.
                            if received && time > 0 && number > 0 {
                                *self.0 = Some(Header {
                                    ts_ms: time / 1_000_000,
                                    level: severity_from_number(number),
                                });
                            }
                            return Ok(());
                        }
                        // Not the writer's field order.
                        "body" | "attributes" => return Ok(()),
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(())
            }
        }

        let mut header = None;
        // Stopping before the end of the object is an error to `serde_json`.
        let _ = serde_json::Deserializer::from_str(line).deserialize_map(Fields(&mut header));
        header
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vela_core::{Definition, Filter, LineDecoder, LogRecord};

    #[test]
    fn ignore_case_search_agrees_with_lowercase_contains() {
        let hays = [
            "",
            "a",
            "xyz",
            "Connection POOL exhausted",
            "aaab",
            "pool",
            "poo",
            "oolp",
        ];
        let needles = [
            "a",
            "POOL",
            "pool ex",
            "Exhausted",
            "ab",
            "aab",
            "zz",
            "9",
            "connection pool exhausted!",
        ];
        for hay in hays {
            for needle in needles {
                let expected = hay
                    .to_ascii_lowercase()
                    .contains(&needle.to_ascii_lowercase());
                assert_eq!(
                    Needle::new(needle, true).is_in(hay.as_bytes()),
                    expected,
                    "{hay:?} {needle:?}"
                );
            }
        }
        // At every place of a longer text, with bytes that look like it.
        for needle in ["e6-F0", "a", "Pool", "a[b", "@K"] {
            let search = IgnoreCase::new(needle);
            for len in needle.len()..100 {
                let hay = "e6\u{d}f0 A{B `k poo a]b,".repeat(5).into_bytes();
                assert_eq!(search.is_in(&hay), needle == "a");
                let mut hay = vec![b'{'; len];
                assert!(!search.is_in(&hay));
                for at in 0..=len - needle.len() {
                    hay.fill(b'K');
                    hay[at..at + needle.len()].copy_from_slice(needle.as_bytes());
                    hay[at].make_ascii_uppercase();
                    assert!(search.is_in(&hay), "{needle} {at} {len}");
                }
            }
        }
    }

    /// Skipping must never change the result of a full decode.
    #[test]
    fn skipped_lines_never_match() {
        let mut lines = vec![Definition::service("api").to_line(1)];
        let mut tagged = Definition::service("api");
        tagged.resource.as_mut().unwrap()["attributes"]["zone"] = "Pool-West".into();
        let mut number = 0_u64;
        for res in [1, 2] {
            if res == 2 {
                lines.push(tagged.to_line(2));
            }
            for body in [
                serde_json::json!("pool is ready"),
                serde_json::json!("idle"),
                serde_json::json!("quote \" pOOl \u{1f600}"),
                serde_json::json!({"nested": ["pool", 1.5]}),
                serde_json::json!("nothing here, def\" either"),
            ] {
                for severity_number in [None, Some(0), Some(9), Some(17)] {
                    for time_unix_nano in [None, Some(0), Some(5_000_000), Some(9_000_000)] {
                        for (key, value) in
                            [("note", "POOL"), ("severity_number", "17"), ("x", "y")]
                        {
                            number += 1;
                            let record = LogRecord {
                                time_unix_nano,
                                observed_time_unix_nano: number
                                    .is_multiple_of(2)
                                    .then_some(8_000_000),
                                received_unix_nano: 7_000_000,
                                severity_number,
                                severity_text: number.is_multiple_of(3).then(|| "ERROR".into()),
                                body: Some(body.clone()),
                                attributes: [(key.to_owned(), value.into())].into_iter().collect(),
                                trace_id: Some(format!("{:032x}", number % 7)),
                                event_name: number.is_multiple_of(5).then(|| "pool.event".into()),
                                res: Some(res),
                                ..LogRecord::default()
                            };
                            lines.push(serde_json::to_string(&record).unwrap());
                        }
                    }
                }
            }
        }
        lines.push(r#"{"ts_ms":5,"level":"error","service":"old","msg":"pool"}"#.into());
        lines.push(r#"{"ts_ms":5,"level":"info","service":"old","msg":"pool"}"#.into());

        let base = QuerySpec::default();
        let filter = |text: &str| Some(Filter::parse(text).unwrap());
        let specs = [
            QuerySpec {
                contains: Some("pool".into()),
                ..base.clone()
            },
            QuerySpec {
                contains: Some("POOL-west".into()),
                ..base.clone()
            },
            QuerySpec {
                contains: Some("pool \u{e9}".into()),
                ..base.clone()
            },
            QuerySpec {
                contains: Some("\"".into()),
                ..base.clone()
            },
            QuerySpec {
                min_level: Some(Severity::Error),
                ..base.clone()
            },
            QuerySpec {
                from_ms: Some(6),
                ..base.clone()
            },
            QuerySpec {
                to_ms: Some(6),
                ..base.clone()
            },
            QuerySpec {
                code: Some("pool.event".into()),
                ..base.clone()
            },
            QuerySpec {
                filter: filter(
                    "level >= error and trace_id = \"00000000000000000000000000000003\"",
                ),
                ..base.clone()
            },
            QuerySpec {
                filter: filter("level < error or trace_id = \"00000000000000000000000000000003\""),
                ..base.clone()
            },
            QuerySpec {
                contains: Some("pool".into()),
                min_level: Some(Severity::Error),
                from_ms: Some(8),
                ..base
            },
        ];
        for spec in specs {
            let prefilter = LinePrefilter::from_query(&spec);
            let mut file = prefilter.file((0, u64::MAX));
            let mut full = LineDecoder::default();
            let mut filtered = LineDecoder::default();
            let (mut expected, mut actual, mut skipped) = (0, 0, 0);
            for line in &lines {
                expected += usize::from(full.decode(line).is_some_and(|row| spec.matches(&row)));
                if file.line_might_match(line) {
                    actual +=
                        usize::from(filtered.decode(line).is_some_and(|row| spec.matches(&row)));
                } else {
                    skipped += 1;
                }
            }
            assert_eq!(actual, expected, "{spec:?}");
            assert!(
                expected > 0 || spec.contains.is_some(),
                "{spec:?} matches nothing"
            );
            assert_eq!(
                skipped > 0,
                prefilter.is_active(),
                "{spec:?} skipped {skipped}"
            );
        }
    }

    #[test]
    fn needs_only_skip_records_without_them() {
        let least = Least::new(100.0);
        let base = LinePrefilter::from_query(&QuerySpec::default());
        let number = base.needing(Need::AtLeast("took", &least));
        let mut file = number.file((0, u64::MAX));
        assert!(!file.line_might_match(r#"{"a":{"took":99.9},"b":1}"#));
        assert!(!file.line_might_match(r#"{"a":{"took_more":500}}"#));
        assert!(file.line_might_match(r#"{"a":{"took":99.9},"b":{"took":1e2}}"#));
        assert!(file.line_might_match(r#"{"a":{"took":"soon"}}"#));
        least.set(200.0);
        assert!(!file.line_might_match(r#"{"a":{"took":100}}"#));
        assert!(file.line_might_match(r#"{"vela_def":"res","id":1,"took":1}"#));
        assert!(file.line_might_match(r#"{"a":"inherits the number","res":1}"#));

        let base = LinePrefilter::from_query(&QuerySpec::default());
        let text = base.needing(Need::Text("error.group"));
        let mut file = text.file((0, u64::MAX));
        assert!(!file.line_might_match(r#"{"a":1}"#));
        assert!(file.line_might_match(r#"{"vela.error.group":"v1:0"}"#));
    }

    /// One id in 4096 ends in `def`, which is not the end of a definition key.
    #[test]
    fn ids_are_not_definitions() {
        let spec = QuerySpec {
            contains: Some("pool".into()),
            ..QuerySpec::default()
        };
        let prefilter = LinePrefilter::from_query(&spec);
        let mut file = prefilter.file((0, u64::MAX));
        assert!(!file.line_might_match(r#"{"body":"idle","span_id":"0123456789abcdef"}"#));
        assert!(file.line_might_match(r#"{"body":"pool","span_id":"0123456789abcdef"}"#));
        assert!(!file.line_might_match(r#"{"body":"idle"}"#));
    }
}
