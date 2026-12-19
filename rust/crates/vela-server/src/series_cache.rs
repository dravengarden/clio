//! Identities of the metric series that producers send with every request.
use std::{
    collections::HashMap,
    hash::{BuildHasher, Hasher},
    num::NonZeroU64,
    sync::{Arc, LazyLock},
};
use vela_core::raw::{Kind, Sample};
use vela_fs::raw::{Identity, Incoming};
use vela_otlp::OtlpMetricPoint;

/// For the whole process.
const MAX_BYTES: usize = 16 << 20;

#[derive(Clone, Default)]
struct FastHashState;
impl BuildHasher for FastHashState {
    type Hasher = FastHasher;
    fn build_hasher(&self) -> FastHasher {
        static SEED: LazyLock<[u64; 3]> = LazyLock::new(|| {
            let r = std::hash::RandomState::new();
            [r.hash_one(0u64), r.hash_one(1u64), r.hash_one(2u64)]
        });
        FastHasher(SEED[0], SEED[1], SEED[2])
    }
}
struct FastHasher(u64, u64, u64);
#[inline]
fn mix(a: u64, b: u64) -> u64 {
    let x = u128::from(a).wrapping_mul(u128::from(b));
    (x as u64) ^ ((x >> 64) as u64)
}
impl Hasher for FastHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for c in chunks {
            self.0 = mix(self.0 ^ u64::from_le_bytes(*c), self.1);
        }
        if !rest.is_empty() {
            let mut last = [0u8; 8];
            last[..rest.len()].copy_from_slice(rest);
            self.0 = mix(self.0 ^ u64::from_le_bytes(last), self.2);
        }
        self.0 ^= bytes.len() as u64;
    }
    fn finish(&self) -> u64 {
        mix(self.0, self.2)
    }
}

/// Texts are named by numbers that are not used again, so nothing here can refer
/// to what is no longer kept.
#[derive(Default)]
pub(crate) struct SeriesCache {
    /// Resources with their scope, and metrics of a stream.
    names: HashMap<Box<[u8]>, u64, FastHashState>,
    /// By the metric and the name of the attributes.
    series: HashMap<(u64, NonZeroU64), Arc<Identity>, FastHashState>,
    last: u64,
    used: usize,
    refused: usize,
}
impl SeriesCache {
    /// Whether there is room for an entry.
    fn admit(&mut self, bytes: usize) -> bool {
        if self.used + bytes > MAX_BYTES {
            // Keep what is there until as many others were wanted, for producers
            // that send too many different series.
            self.refused += 1;
            if self.refused <= self.names.len() + self.series.len() || bytes > MAX_BYTES {
                return false;
            }
            *self = Self {
                last: self.last,
                ..Self::default()
            };
        }
        self.used += bytes;
        true
    }
    fn name(&mut self, text: &[u8]) -> Option<u64> {
        if let Some(name) = self.names.get(text) {
            return Some(*name);
        }
        if !self.admit(96 + text.len()) {
            return None;
        }
        self.last += 1;
        self.names.insert(text.into(), self.last);
        Some(self.last)
    }
}

/// The points of one request in their order.
pub(crate) struct Points<'a> {
    cache: &'a mut SeriesCache,
    /// The names of the stream and of the metric of the point before.
    before: Option<(&'a OtlpMetricPoint, Kind, Option<u64>, Option<u64>)>,
    text: Vec<u8>,
}
impl<'a> Points<'a> {
    pub fn new(cache: &'a mut SeriesCache) -> Self {
        Self {
            cache,
            before: None,
            text: vec![],
        }
    }
    /// The point as a raw sample, if its type is supported.
    pub fn sample(&mut self, point: &'a OtlpMetricPoint) -> Option<Incoming> {
        let Some(attributes) = point.attributes.name() else {
            return point.raw_sample().map(Incoming::from);
        };
        let (kind, value) = point.raw_value()?;
        let Some(metric) = self.metric(point, kind) else {
            return point.raw_sample().map(Incoming::from);
        };
        let key = (metric, attributes);
        let identity = if let Some(known) = self.cache.series.get(&key) {
            Arc::clone(known)
        } else {
            // What cannot be stored fails there.
            let Ok(identity) = Identity::new(Arc::new(point.raw_series(kind))) else {
                return point.raw_sample().map(Incoming::from);
            };
            let identity = Arc::new(identity);
            if self.cache.admit(128 + identity.bytes()) {
                self.cache.series.insert(key, Arc::clone(&identity));
            }
            identity
        };
        Some(Incoming::new(
            Sample {
                series: Arc::clone(identity.series()),
                start_ns: point.start_time_unix_nano,
                event_ns: point.time_unix_nano,
                received_ns: point.received_unix_nano,
                explicit_time: point.has_explicit_time,
                flags: point.flags,
                value,
            },
            identity,
        ))
    }
    fn metric(&mut self, point: &'a OtlpMetricPoint, kind: Kind) -> Option<u64> {
        let mut stream = None;
        if let Some((before, before_kind, known, metric)) = self.before
            && Arc::ptr_eq(&before.service, &point.service)
            && Arc::ptr_eq(&before.stream_identity, &point.stream_identity)
        {
            if before_kind == kind
                && Arc::ptr_eq(&before.name, &point.name)
                && Arc::ptr_eq(&before.unit, &point.unit)
            {
                return metric;
            }
            stream = known;
        }
        if stream.is_none() {
            let id = &point.stream_identity;
            self.text.clear();
            let content = (
                (&point.service, &id.resource_attributes),
                (&id.resource_schema_url, &id.scope_name, &id.scope_version),
                (&id.scope_attributes, &id.scope_schema_url),
            );
            serde_json::to_writer(&mut self.text, &content).ok()?;
            stream = self.cache.name(&self.text);
        }
        let metric = stream.and_then(|stream| {
            self.text.clear();
            let content = (stream, &point.name, &point.unit, kind);
            serde_json::to_writer(&mut self.text, &content).ok()?;
            self.cache.name(&self.text)
        });
        self.before = Some((point, kind, stream, metric));
        metric
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use vela_core::Number;
    use vela_otlp::{AggregationTemporality, MetricStreamIdentity, OtlpMetricData};
    use vela_otlp::{decode_metrics_protobuf, encode_metrics_protobuf};

    fn points(round: u64) -> Vec<OtlpMetricPoint> {
        let mut all = vec![];
        for i in 0..96_u64 {
            let pairs = |key: &str, n: u64| -> BTreeMap<String, Value> {
                [(key.to_owned(), n.into())].into()
            };
            let value = Number::int((i + round).cast_signed());
            all.push(OtlpMetricPoint {
                service: format!("s{}", i % 2).into(),
                stream_fingerprint: "".into(),
                stream_identity: Arc::new(MetricStreamIdentity {
                    resource_attributes: Arc::new(pairs("r", i / 2 % 2)),
                    scope_attributes: pairs("scope", i / 4 % 2),
                    ..MetricStreamIdentity::default()
                }),
                name: format!("m{}", i / 8 % 2).into(),
                unit: format!("u{}", i / 16 % 2).into(),
                start_time_unix_nano: 1,
                time_unix_nano: 10 + round,
                has_explicit_time: true,
                received_unix_nano: 20,
                flags: 0,
                attributes: [("a".to_owned(), Value::from(i / 32))].into(),
                data: if round.is_multiple_of(2) {
                    OtlpMetricData::Gauge(value)
                } else {
                    OtlpMetricData::Sum {
                        value,
                        temporality: AggregationTemporality::Cumulative,
                        is_monotonic: i % 2 == 0,
                    }
                },
            });
        }
        all
    }

    #[test]
    fn known_series_equal_the_series_of_the_points() {
        let mut cache = SeriesCache::default();
        let mut sizes = vec![];
        for round in 0..6 {
            let wire = encode_metrics_protobuf(&points(round));
            let decoded = decode_metrics_protobuf(&wire, 20).unwrap().points;
            assert_eq!(decoded.len(), 96);
            assert!(decoded.iter().any(|p| p.attributes.name().is_some()));
            let mut samples = Points::new(&mut cache);
            for point in &decoded {
                let found = samples.sample(point).unwrap();
                assert_eq!(*found.sample(), point.raw_sample().unwrap());
            }
            sizes.push(cache.series.len());
        }
        assert!(sizes[1] > sizes[0] && sizes[5] == sizes[1], "{sizes:?}");
    }

    #[test]
    fn the_cache_is_bounded_and_names_are_unique() {
        let mut cache = SeriesCache::default();
        let mut names = std::collections::HashSet::new();
        for i in (0..60_000_u64).chain(0..60_000) {
            let known = cache.names.contains_key(&i.to_le_bytes()[..]);
            if let Some(name) = cache.name(&i.to_le_bytes()) {
                assert_eq!(names.insert(name), !known);
            }
            assert!(cache.used <= MAX_BYTES);
        }
        assert!(cache.names.len() > 1000);
    }
}
