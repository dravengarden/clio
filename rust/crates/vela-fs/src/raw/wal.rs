//! Records of a WAL frame as a JSON array. Each record repeats its whole series, so
//! parse a series once and recognize it by its text from then on.
use super::{Record, block, fold::Map, io};
use serde::Deserialize;
#[cfg(test)]
use serde::Serialize;
use serde_json::value::RawValue;
use std::sync::Arc;
use vela_core::raw::{Sample, SampleValue, Series};

#[derive(Deserialize)]
struct StoredRecord<'a> {
    sequence: u64,
    #[serde(borrow)]
    sample: StoredSample<'a>,
}
/// The fields of [`Sample`].
#[derive(Deserialize)]
struct StoredSample<'a> {
    #[serde(borrow)]
    series: &'a RawValue,
    start_ns: u64,
    event_ns: u64,
    received_ns: u64,
    explicit_time: bool,
    flags: u32,
    value: SampleValue,
}

/// A JSON array of records under construction. Admission needs the length of the
/// sample.
#[cfg(test)]
#[derive(Default)]
pub(super) struct Text {
    data: Vec<u8>,
    /// Where the last record and its sample start.
    last: usize,
    sample: usize,
}
#[cfg(test)]
impl Text {
    /// With room for this many bytes.
    #[allow(dead_code)]
    pub fn with_capacity(len: usize) -> Self {
        Self {
            data: Vec::with_capacity(len),
            ..Self::default()
        }
    }
    /// `series` is the text of the series.
    pub fn push(&mut self, sequence: u64, sample: &Sample, series: &[u8]) -> io::Result<()> {
        /// The fields of [`Sample`] after the series.
        #[derive(Serialize)]
        struct Rest<'a> {
            start_ns: u64,
            event_ns: u64,
            received_ns: u64,
            explicit_time: bool,
            flags: u32,
            value: &'a SampleValue,
        }
        let data = &mut self.data;
        self.last = data.len();
        data.push(if data.is_empty() { b'[' } else { b',' });
        data.extend(b"{\"sequence\":");
        serde_json::to_writer(&mut *data, &sequence)?;
        data.extend(b",\"sample\":");
        self.sample = data.len();
        data.extend(b"{\"series\":");
        data.extend(series);
        let rest = data.len();
        serde_json::to_writer(
            &mut *data,
            &Rest {
                start_ns: sample.start_ns,
                event_ns: sample.event_ns,
                received_ns: sample.received_ns,
                explicit_time: sample.explicit_time,
                flags: sample.flags,
                value: &sample.value,
            },
        )?;
        data[rest] = b',';
        data.push(b'}');
        Ok(())
    }
    /// The length of the last sample.
    pub fn sample_len(&self) -> usize {
        // Up to the brace of the record.
        self.data.len() - 1 - self.sample
    }
    /// Take the last record away.
    pub fn pop(&mut self) {
        self.data.truncate(self.last);
    }
    pub fn finish(mut self) -> Vec<u8> {
        self.data.push(b']');
        self.data
    }
}

pub(super) fn parse(data: &[u8]) -> io::Result<Vec<Record>> {
    let stored: Vec<StoredRecord> = serde_json::from_slice(data)?;
    let mut last: Option<(&str, Arc<Series>)> = None;
    stored
        .into_iter()
        .map(|r| {
            let s = r.sample;
            let text = s.series.get();
            let series = match &last {
                Some((known, series)) if *known == text => Arc::clone(series),
                _ => {
                    let series = match block::series(text.as_bytes()) {
                        Ok(series) => series,
                        // The text of another writer can be in another form.
                        Err(_) => serde_json::from_str(text)?,
                    };
                    last = Some((text, Arc::clone(&series)));
                    series
                }
            };
            Ok(Record {
                sequence: r.sequence,
                sample: Sample {
                    series,
                    start_ns: s.start_ns,
                    event_ns: s.event_ns,
                    received_ns: s.received_ns,
                    explicit_time: s.explicit_time,
                    flags: s.flags,
                    value: s.value,
                },
            })
        })
        .collect()
}

/// What [`select`] found in a frame.
pub(super) struct Selection {
    /// Selected records that the range contains.
    pub rows: Vec<Record>,
    /// The series of these records, each once.
    pub series: Vec<Arc<Series>>,
    /// Of all records.
    pub count: u64,
    pub sequences: (u64, u64),
    pub times: (u64, u64),
}
/// Read only the records that a query selects, from the form that [`Text`]
/// writes. `series` gets the text of each series once, with its parts if they are
/// known, and returns it if the query wants it. Returns nothing for any other form, for sequences with gaps
/// and for invalid records. The caller then has to parse the whole frame.
pub(super) fn select(
    data: &[u8],
    (from, to): (u64, u64),
    mut series: impl FnMut(&str, Option<&block::Parts>) -> Option<Option<Arc<Series>>>,
) -> Option<Selection> {
    struct Known<'a> {
        text: &'a [u8],
        series: Option<Arc<Series>>,
        used: bool,
    }
    let text = std::str::from_utf8(data).ok()?;
    let mut at = Scanner(data);
    let mut known: Vec<Known> = vec![];
    let mut places = Map::default();
    // Requests mostly repeat the series of the one before in their order.
    let mut next = 0;
    let mut found = Selection {
        rows: vec![],
        series: vec![],
        count: 0,
        sequences: (0, 0),
        times: (u64::MAX, 0),
    };
    at.literal(b"[")?;
    loop {
        at.literal(b"{\"sequence\":")?;
        let sequence = at.number()?;
        if found.count == 0 {
            found.sequences.0 = sequence;
        } else if found.sequences.1.checked_add(1) != Some(sequence) {
            return None;
        }
        found.sequences.1 = sequence;
        found.count += 1;
        at.literal(b",\"sample\":{\"series\":")?;
        // The text of a whole object is never the beginning of another one.
        let place = if known.get(next).is_some_and(|k| at.0.starts_with(k.text)) {
            next
        } else {
            let rest = &text[text.len() - at.0.len()..];
            let parts = block::parts(rest);
            let text = if let Some((_, len)) = parts {
                &rest[..len]
            } else {
                let mut json = serde_json::Deserializer::from_str(rest);
                <&RawValue>::deserialize(&mut json).ok()?.get()
            };
            let place = *places.entry(text).or_insert(known.len());
            if place == known.len() {
                known.push(Known {
                    text: text.as_bytes(),
                    series: series(text, parts.as_ref().map(|(parts, _)| parts))?,
                    used: false,
                });
            }
            place
        };
        next = place + 1;
        if next == known.len() {
            next = 0;
        }
        let known = &mut known[place];
        at.0 = at.0.get(known.text.len()..)?;
        at.literal(b",\"start_ns\":")?;
        let start_ns = at.number()?;
        at.literal(b",\"event_ns\":")?;
        let event_ns = at.number()?;
        at.literal(b",\"received_ns\":")?;
        let received_ns = at.number()?;
        at.literal(b",\"explicit_time\":")?;
        let explicit_time = at.literal(b"true").is_some();
        if !explicit_time {
            at.literal(b"false")?;
        }
        at.literal(b",\"flags\":")?;
        let flags = u32::try_from(at.number()?).ok()?;
        at.literal(b",\"value\":")?;
        found.times.0 = found.times.0.min(event_ns);
        found.times.1 = found.times.1.max(event_ns);
        if let Some(series) = &known.series
            && (from..=to).contains(&event_ns)
        {
            let sample = Sample {
                series: Arc::clone(series),
                start_ns,
                event_ns,
                received_ns,
                explicit_time,
                flags,
                value: at.value()?,
            };
            if !sample.valid() {
                return None;
            }
            if !known.used {
                known.used = true;
                found.series.push(Arc::clone(series));
            }
            found.rows.push(Record { sequence, sample });
        } else {
            at.skip_value()?;
        }
        at.literal(b"}}")?;
        if at.literal(b",").is_none() {
            break;
        }
    }
    at.literal(b"]")?;
    at.0.is_empty().then_some(found)
}

struct Scanner<'a>(&'a [u8]);
impl Scanner<'_> {
    fn literal(&mut self, text: &[u8]) -> Option<()> {
        self.0 = self.0.strip_prefix(text)?;
        Some(())
    }
    fn number(&mut self) -> Option<u64> {
        let mut n = 0u64;
        let mut len = 0;
        while let Some(digit) = self.0.get(len).map(|b| b.wrapping_sub(b'0'))
            && digit < 10
        {
            n = n.checked_mul(10)?.checked_add(digit.into())?;
            len += 1;
        }
        // JSON has no leading zeros.
        if len == 0 || len > 1 && self.0[0] == b'0' {
            return None;
        }
        self.0 = &self.0[len..];
        Some(n)
    }
    fn value(&mut self) -> Option<SampleValue> {
        let value = if self.literal(b"{\"Int\":").is_some() {
            let negative = self.literal(b"-").is_some();
            let n = i128::from(self.number()?);
            SampleValue::Int(i64::try_from(if negative { -n } else { n }).ok()?)
        } else if self.literal(b"{\"Double\":").is_some() {
            SampleValue::Double(self.number()?)
        } else {
            let mut json = serde_json::Deserializer::from_slice(self.0);
            let text = <&RawValue>::deserialize(&mut json).ok()?.get();
            self.0 = &self.0[text.len()..];
            return serde_json::from_str(text).ok();
        };
        self.literal(b"}")?;
        Some(value)
    }
    fn skip_value(&mut self) -> Option<()> {
        if self.literal(b"{\"Explicit\":{").is_some() {
            // It has numbers and lists of numbers only.
            let end = memchr::memchr3(b'}', b'{', b'\\', self.0)?;
            self.0 = &self.0[end..];
            return self.literal(b"}}");
        }
        self.value().map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_equal_a_plain_parse() {
        let mut rows: Vec<Record> = (0..60u64)
            .map(|i| {
                let mut sample = crate::raw::tests::point(i + 1);
                Arc::make_mut(&mut sample.series)
                    .labels
                    .insert("k \" \u{e9}\u{1F600}".into(), (i % 7).into());
                Record {
                    sequence: i + 1,
                    sample,
                }
            })
            .collect();
        rows[3].sample.value = SampleValue::Double(f64::NAN.to_bits());
        rows[4].sample.value = SampleValue::Stale;
        let data = serde_json::to_vec(&rows).unwrap();
        let mut text = Text::default();
        for r in &rows {
            let series = serde_json::to_vec(&r.sample.series).unwrap();
            text.push(7, &rows[9].sample, &series).unwrap();
            text.pop();
            text.push(r.sequence, &r.sample, &series).unwrap();
            let sample = serde_json::to_vec(&r.sample).unwrap();
            assert_eq!(text.sample_len(), sample.len());
        }
        assert_eq!(text.finish(), data);
        // The same content in another form.
        let spaced = serde_json::to_vec_pretty(&rows).unwrap();
        for data in [data, spaced] {
            let plain: Vec<Record> = serde_json::from_slice(&data).unwrap();
            let parsed = parse(&data).unwrap();
            assert_eq!(parsed.len(), plain.len());
            for (a, b) in parsed.iter().zip(&plain) {
                assert_eq!((a.sequence, &a.sample), (b.sequence, &b.sample));
            }
        }
        assert!(parse(b"[{\"sequence\":1}]").is_err());
    }

    #[test]
    fn a_selection_equals_a_parse_with_a_filter() {
        use crate::raw::tests::point;
        let mut text = Text::default();
        let mut rows = vec![];
        for i in 0..200u64 {
            let mut sample = point(1000 + i * 7 % 50);
            let series = Arc::make_mut(&mut sample.series);
            series.name = format!("m{}", i % 5).into();
            series.labels.insert("k\"{}".into(), (i % 3).into());
            sample.value = match i % 5 {
                0 => SampleValue::Int(i64::MIN + i.cast_signed()),
                1 => SampleValue::Double((i as f64 * -0.1).to_bits()),
                2 => {
                    sample.flags = 1;
                    SampleValue::Stale
                }
                3 => {
                    series.kind =
                        vela_core::raw::Kind::Explicit(vela_core::raw::Temporality::Cumulative);
                    SampleValue::Explicit(Box::new(vela_core::ExplicitHistogram {
                        count: 3,
                        sum: Some(-1.5),
                        min: None,
                        max: Some(1e300),
                        bounds: vec![1., 2.],
                        bucket_counts: vec![1, 2, 0],
                    }))
                }
                _ => SampleValue::Int(-5),
            };
            text.push(i + 9, &sample, &serde_json::to_vec(&sample.series).unwrap())
                .unwrap();
            rows.push(Record {
                sequence: i + 9,
                sample,
            });
        }
        let data = text.finish();
        let pick = |names: &[&str], range| {
            let found = select(&data, range, |text, _| {
                let series = block::series(text.as_bytes()).ok()?;
                Some(names.contains(&&*series.name).then_some(series))
            });
            let found = found.unwrap();
            assert_eq!((found.count, found.sequences), (200, (9, 208)));
            assert_eq!(found.times, (1000, 1049));
            let expected = rows.iter().filter(|r| {
                names.contains(&&*r.sample.series.name)
                    && (range.0..=range.1).contains(&r.sample.event_ns)
            });
            let plain = |r: &Record| (r.sequence, r.sample.clone());
            assert!(found.rows.iter().map(plain).eq(expected.map(plain)));
            let names: std::collections::HashSet<_> = found
                .rows
                .iter()
                .map(|r| Arc::as_ptr(&r.sample.series))
                .collect();
            assert_eq!(names.len(), found.series.len());
            found.rows.len()
        };
        assert_eq!(pick(&["m0", "m1", "m2", "m3", "m4"], (0, 2000)), 200);
        assert_eq!(pick(&["m3"], (0, 2000)), 40);
        assert!((1..80).contains(&pick(&["m1", "m4"], (1010, 1020))));
        assert_eq!(pick(&[], (0, 2000)), 0);
        // Any other content is left to the parser.
        let all = |data: &[u8]| {
            select(data, (0, 2000), |text, _| {
                Some(Some(block::series(text.as_bytes()).ok()?))
            })
            .is_some()
        };
        let data = String::from_utf8(data).unwrap();
        for (old, new) in [
            ("[{\"sequence\":9", "[{\"sequence\":8"),
            ("\"sequence\":10,", "\"sequence\":010,"),
            ("\"start_ns\"", " \"start_ns\""),
            ("{\"Int\":-5}", "{\"Double\":-5}"),
            ("\"flags\":1", "\"flags\":0"),
            ("\"explicit_time\":", "\"explicit_time\":1"),
            ("\"count\":3", "\"count\":4"),
        ] {
            assert!(data.contains(old), "{old}");
            assert!(!all(data.replacen(old, new, 1).as_bytes()), "{old}");
        }
        for end in [0, 1, 50, data.len() - 1] {
            assert!(!all(&data.as_bytes()[..end]));
        }
        assert!(!all(format!("{data} ").as_bytes()));
        assert!(all(data.as_bytes()));
    }
}
