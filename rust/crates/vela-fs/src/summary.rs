//! What a raw generation contains, gathered line by line for its indexes.

use crate::blocks::BlocksBuilder;
use crate::bloom::{
    BloomIndex, HashKeys, MAX_BLOOM_KEYS, SearchBuilder, double_hash, double_hash_ascii_lower,
};
use crate::compute::CatalogBuilder;
use crate::{CURRENT_INDEX_VERSION, SegmentMeta};
use std::borrow::Borrow;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use vela_core::{FieldView, Line, LineDecoder, Row, RowView, Severity};

/// Maximum retained exact service-name bytes per segment index before failing open (R17#17).
const MAX_INDEX_SERVICES_BYTES: usize = 64 * 1024;
const MAX_INDEX_SERVICES_COUNT: usize = 256;

/// The keys of one filter for the whole generation, unless there are too many.
#[derive(Default)]
struct Keys {
    hashes: HashKeys,
    any: bool,
    overflow: bool,
}
impl Keys {
    fn insert(&mut self, hash: (u64, u64)) {
        self.any = true;
        if !self.overflow && self.hashes.insert(hash) && self.hashes.len() > MAX_BLOOM_KEYS {
            self.overflow = true;
            self.hashes.clear();
        }
    }
    fn finish(self) -> Option<BloomIndex> {
        let count = self.hashes.len();
        (!self.overflow)
            .then(|| BloomIndex::from_hashes(self.hashes, count))
            .flatten()
    }
}

/// What all records with one definition have in common.
struct Shared {
    service: Arc<str>,
    service_number: u32,
    fields: Vec<(String, FieldView<'static>)>,
    /// Where the catalog counts `fields`, for each record.
    places: Vec<(usize, usize)>,
    records: u64,
    /// The block that has the text of `fields`.
    block: Option<usize>,
}

/// One record, apart from its fields.
pub(crate) struct Record<'a> {
    pub(crate) ts_ms: u64,
    pub(crate) level: Severity,
    pub(crate) service: &'a str,
    pub(crate) code: Option<&'a str>,
    pub(crate) event: Option<&'a str>,
    pub(crate) trace_id: Option<&'a str>,
    pub(crate) msg: &'a str,
}
impl<'a> Record<'a> {
    pub(crate) fn of(row: &'a Row, event: Option<&'a str>) -> Self {
        Self {
            ts_ms: row.ts_ms,
            level: row.level,
            service: &row.service,
            code: row.code.as_deref(),
            event,
            trace_id: row.trace_id.as_deref(),
            msg: &row.msg,
        }
    }
}
pub(crate) fn fields_of(row: &Row) -> Vec<(&str, FieldView<'_>)> {
    let view = |(name, value)| (String::as_str(name), FieldView::from(value));
    row.fields.iter().map(view).collect()
}

pub(crate) struct SummaryBuilder {
    meta: SegmentMeta,
    search: SearchBuilder,
    services: BTreeSet<String>,
    services_bytes: usize,
    services_overflow: bool,
    level_counts: BTreeMap<Severity, u64>,
    traces: Keys,
    spans: Keys,
    codes: Keys,
    decoder: LineDecoder,
    shared: HashMap<u32, Shared>,
    catalog: CatalogBuilder,
    blocks: BlocksBuilder,
}

impl SummaryBuilder {
    pub(crate) fn new(raw_bytes: u64) -> Self {
        Self {
            meta: SegmentMeta {
                version: CURRENT_INDEX_VERSION,
                file: String::new(),
                min_ts_ms: u64::MAX,
                max_ts_ms: 0,
                record_count: 0,
                raw_bytes,
                compressed_bytes: 0,
                level_counts: BTreeMap::new(),
                services: Vec::new(),
                has_traces: false,
                has_spans: false,
                has_codes: false,
                trace_bloom: None,
                span_bloom: None,
                code_bloom: None,
                search: None,
                payload_tag: None,
                seal: None,
                frames: None,
                blocks: None,
                meta_checksum: None,
                catalog: None,
            },
            search: SearchBuilder::default(),
            services: BTreeSet::new(),
            services_bytes: 0,
            services_overflow: false,
            level_counts: BTreeMap::new(),
            traces: Keys::default(),
            spans: Keys::default(),
            codes: Keys::default(),
            decoder: LineDecoder::default(),
            shared: HashMap::new(),
            catalog: CatalogBuilder::default(),
            blocks: BlocksBuilder::default(),
        }
    }

    /// Account for a stored line, which has `len` bytes with its end.
    pub(crate) fn line(&mut self, line: &str, len: usize) -> Result<(), ()> {
        if !line.trim().is_empty() && !self.plain(line) {
            self.any(line)?;
        }
        self.blocks.end_line(len);
        Ok(())
    }

    /// A record whose row is cheap to find out. `false` did nothing.
    fn plain(&mut self, line: &str) -> bool {
        let Some(view) = RowView::parse(line) else {
            return false;
        };
        // With room for every field, their order has no influence.
        let room = |fields: usize| self.catalog.has_room(view.fields.len() + fields);
        let shared = match self.shared.entry(view.res) {
            Entry::Occupied(entry) if room(0) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let Some(definition) = self.decoder.definition(view.res) else {
                    return false;
                };
                let fields: Vec<_> = definition
                    .row_fields()
                    .map(|(name, value)| (name, FieldView::from(value).into_owned()))
                    .collect();
                if !room(fields.len()) {
                    return false;
                }
                let service = definition.row_service();
                entry.insert(Shared {
                    service: service.into(),
                    service_number: self.blocks.service(service),
                    places: self.catalog.places(&fields),
                    fields,
                    records: 0,
                    block: None,
                })
            }
            Entry::Occupied(_) => return false,
        };
        shared.records += 1;
        let block = self.blocks.current();
        if shared.block.replace(block) != Some(block) {
            self.blocks.fields(&shared.fields, &mut self.search);
        }
        let (service, number) = (Arc::clone(&shared.service), shared.service_number);
        let event = view.event_name.as_deref();
        let record = Record {
            ts_ms: view.ts_ms,
            level: view.level,
            service: &service,
            code: event,
            event,
            trace_id: view.trace_id.as_deref(),
            msg: &view.msg,
        };
        self.record(&record, number, &view.fields);
        true
    }

    fn any(&mut self, line: &str) -> Result<(), ()> {
        let decoded = vela_core::classify(line).ok_or(())?;
        let event = match &decoded {
            Line::Record(record) => record.event_name.clone(),
            Line::Definition(id, _) => {
                self.blocks.definition(*id, line);
                self.forget(*id);
                None
            }
            _ => None,
        };
        let Some(row) = self.decoder.accept(decoded) else {
            return Ok(());
        };
        if self.decoder.unresolved() > 0 {
            return Err(());
        }
        let number = self.blocks.service(&row.service);
        self.record(
            &Record::of(&row, event.as_deref()),
            number,
            &fields_of(&row),
        );
        Ok(())
    }

    /// Settle what the records with a definition shared, before it changes.
    fn forget(&mut self, id: u32) {
        if let Some(shared) = self.shared.remove(&id) {
            self.catalog.repeat(&shared.places, shared.records);
        }
    }

    fn record<K: Borrow<str>>(
        &mut self,
        record: &Record,
        service_number: u32,
        fields: &[(K, FieldView)],
    ) {
        self.catalog.record(record, fields);
        self.meta.min_ts_ms = self.meta.min_ts_ms.min(record.ts_ms);
        self.meta.max_ts_ms = self.meta.max_ts_ms.max(record.ts_ms);
        self.meta.record_count += 1;
        *self.level_counts.entry(record.level).or_insert(0) += 1;
        self.service(record.service);

        let blocks = &mut self.blocks;
        blocks.record(record.ts_ms, service_number, record.level);
        if let Some(id) = record.trace_id {
            let id = double_hash_ascii_lower(id.as_bytes());
            self.traces.insert(id);
            blocks.trace(id);
        }
        if let Some(code) = record.code {
            let hash = double_hash(code.as_bytes());
            self.codes.insert(hash);
            blocks.code(hash);
        }
        let mut code_is_field = false;
        for (name, value) in fields {
            match (name.borrow(), value.as_str()) {
                ("span_id", Some(id)) => {
                    let id = double_hash_ascii_lower(id.as_bytes());
                    self.spans.insert(id);
                    blocks.span(id);
                }
                ("event_name", Some(event)) if record.code == Some(event) => code_is_field = true,
                ("event_name", Some(event)) => {
                    let hash = double_hash(event.as_bytes());
                    self.codes.insert(hash);
                    blocks.code(hash);
                }
                _ => {}
            }
        }
        blocks.text(record.msg, &mut self.search);
        if let Some(code) = record.code
            && !code_is_field
        {
            blocks.text(code, &mut self.search);
        }
        blocks.fields(fields, &mut self.search);
    }

    fn service(&mut self, service: &str) {
        if self.services_overflow || self.services.contains(service) {
            return;
        }
        let next_bytes = self.services_bytes.saturating_add(service.len());
        if self.services.len() >= MAX_INDEX_SERVICES_COUNT || next_bytes > MAX_INDEX_SERVICES_BYTES
        {
            self.services_overflow = true;
            self.services.clear();
            self.services_bytes = 0;
        } else {
            self.services_bytes = next_bytes;
            self.services.insert(service.to_owned());
        }
    }

    pub(crate) fn finish(mut self) -> (SegmentMeta, BlocksBuilder) {
        for id in self.shared.keys().copied().collect::<Vec<_>>() {
            self.forget(id);
        }
        let mut meta = self.meta;
        if meta.record_count == 0 {
            meta.min_ts_ms = 0;
        }
        meta.level_counts = self
            .level_counts
            .into_iter()
            .map(|(level, count)| (level.as_str().to_owned(), count))
            .collect();
        meta.search = self.search.finish(self.blocks.all_fragments());
        meta.catalog = Some(self.catalog.finish());
        meta.services = self.services.into_iter().collect();
        (meta.has_traces, meta.has_spans, meta.has_codes) =
            (self.traces.any, self.spans.any, self.codes.any);
        meta.trace_bloom = self.traces.finish();
        meta.span_bloom = self.spans.finish();
        meta.code_bloom = self.codes.finish();
        (meta, self.blocks)
    }
}
