//! Series of records to append. Deriving the text and the hash of a series takes
//! longer than storing a value, so callers can keep them.
use super::{Hash, Sample, Series, block, hash, io};
use std::sync::Arc;

/// A series with what its records and the index need.
#[derive(Debug)]
pub struct Identity {
    pub(super) series: Arc<Series>,
    /// Canonical.
    pub(super) text: Box<[u8]>,
    pub(super) id: Hash,
    pub(super) service: Hash,
}
impl Identity {
    pub fn new(series: Arc<Series>) -> io::Result<Self> {
        let text = serde_json::to_vec(&series)?;
        Ok(Self {
            id: hash(&text),
            service: hash(series.service.as_bytes()),
            series: block::known(&text).unwrap_or(series),
            text: text.into(),
        })
    }
    #[must_use]
    pub fn series(&self) -> &Arc<Series> {
        &self.series
    }
    /// Its memory, roughly.
    #[must_use]
    pub fn bytes(&self) -> usize {
        block::parsed_bytes(self.text.len()) + self.text.len()
    }
}

/// A sample to append.
#[derive(Clone)]
pub struct Incoming {
    sample: Sample,
    /// Of the series of the sample.
    identity: Option<Arc<Identity>>,
}
impl Incoming {
    /// `sample` gets the series with this identity.
    #[must_use]
    pub fn new(mut sample: Sample, identity: Arc<Identity>) -> Self {
        if !Arc::ptr_eq(&sample.series, &identity.series) {
            sample.series = Arc::clone(&identity.series);
        }
        Self {
            sample,
            identity: Some(identity),
        }
    }
    #[must_use]
    pub fn sample(&self) -> &Sample {
        &self.sample
    }
    pub(super) fn has_identity(&self) -> bool {
        self.identity.is_some()
    }
    pub(super) fn into_sample(self) -> Sample {
        self.sample
    }
    pub(super) fn identified(self) -> io::Result<(Sample, Arc<Identity>)> {
        let mut sample = self.sample;
        let identity = match self.identity {
            Some(identity) => identity,
            None => Arc::new(Identity::new(Arc::clone(&sample.series))?),
        };
        sample.series = Arc::clone(&identity.series);
        Ok((sample, identity))
    }
}
impl From<Sample> for Incoming {
    fn from(sample: Sample) -> Self {
        Self {
            sample,
            identity: None,
        }
    }
}
