//! Records of a WAL frame as a JSON array. Each record repeats its whole series, so
//! parse a series once and recognize it by its text from then on.
use super::{Record, block, io};
use serde::{Deserialize, Serialize};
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

/// A JSON array of records under construction. Admission needs the text of the
/// series and the length of the sample, so the text is made only once.
#[derive(Default)]
pub(super) struct Text {
    data: Vec<u8>,
    /// Where the last record and its series are.
    last: usize,
    series: std::ops::Range<usize>,
}
impl Text {
    pub fn push(&mut self, sequence: u64, sample: &Sample) -> io::Result<()> {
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
        data.extend(b",\"sample\":{\"series\":");
        let start = data.len();
        serde_json::to_writer(&mut *data, &sample.series)?;
        self.series = start..data.len();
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
        data[self.series.end] = b',';
        data.push(b'}');
        Ok(())
    }
    /// The canonical text of the last series.
    pub fn series(&self) -> &[u8] {
        &self.data[self.series.clone()]
    }
    /// The length of the last sample.
    pub fn sample_len(&self) -> usize {
        // Up to the brace of the record.
        self.data.len() - 1 - (self.series.start - b"{\"series\":".len())
    }
    pub fn len(&self) -> usize {
        self.data.len()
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
            text.push(7, &rows[9].sample).unwrap();
            text.pop();
            text.push(r.sequence, &r.sample).unwrap();
            let series = serde_json::to_vec(&r.sample.series).unwrap();
            assert_eq!(text.series(), series);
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
}
