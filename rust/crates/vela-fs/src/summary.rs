//! What a raw generation contains, gathered line by line for its indexes.

use crate::blocks::BlocksBuilder;
use crate::bloom::{
    BloomIndex, HashKeys, MAX_BLOOM_KEYS, SearchBuilder, double_hash, double_hash_ascii_lower,
};
use crate::col::file::{Target, Writer};
use crate::col::index::Index;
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
    /// Instead of `blocks`, `search` and the filters of the generation.
    columns: Option<Columns>,
}

struct Columns {
    writer: Writer<Target>,
    index: Index,
    /// Why writing failed.
    error: Option<std::io::Error>,
}

/// A columnar segment that was written in full.
pub(crate) struct Written {
    pub(crate) target: Target,
    pub(crate) len: u64,
    pub(crate) footer_sha256: [u8; 32],
}

impl SummaryBuilder {
    /// Write a columnar segment while reading its lines.
    pub(crate) fn with_columns(raw_bytes: u64, writer: Writer<Target>) -> Self {
        let mut builder = Self::new(raw_bytes);
        builder.meta.version = CURRENT_INDEX_VERSION;
        builder.columns = Some(Columns {
            writer,
            index: Index::default(),
            error: None,
        });
        builder
    }

    /// Why [`Self::line`] failed, if that was not because of the line.
    pub(crate) fn take_error(&mut self) -> Option<std::io::Error> {
        self.columns.as_mut()?.error.take()
    }

    pub(crate) fn new(raw_bytes: u64) -> Self {
        Self {
            meta: SegmentMeta {
                version: crate::LINES_INDEX_VERSION,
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
                format: None,
                counts: Vec::new(),
                raw_prefix_sha256: None,
                raw_prefix_len: None,
                footer_sha256: None,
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
            columns: None,
        }
    }

    /// Account for a stored line, which is `raw` with its end.
    pub(crate) fn line(&mut self, line: &str, raw: &[u8]) -> Result<(), ()> {
        if !line.trim().is_empty() && !self.plain(line) {
            self.any(line)?;
        }
        let Some(columns) = &mut self.columns else {
            self.blocks.end_line(raw.len());
            return Ok(());
        };
        columns
            .writer
            .line(raw, &mut columns.index)
            .map(|_| ())
            .map_err(|err| columns.error = Some(err))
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
                    service_number: match &mut self.columns {
                        Some(columns) => columns.index.service(service),
                        None => self.blocks.service(service),
                    },
                    places: self.catalog.places(&fields),
                    fields,
                    records: 0,
                    block: None,
                })
            }
            Entry::Occupied(_) => return false,
        };
        shared.records += 1;
        let block = match &self.columns {
            Some(columns) => columns.writer.current(),
            None => self.blocks.current(),
        };
        if shared.block.replace(block) != Some(block) {
            match &mut self.columns {
                Some(columns) => columns.index.fields(&shared.fields),
                None => self.blocks.fields(&shared.fields, &mut self.search),
            }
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
                match &mut self.columns {
                    Some(columns) => columns.writer.definition(*id, line),
                    None => self.blocks.definition(*id, line),
                }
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
        let number = match &mut self.columns {
            Some(columns) => columns.index.service(&row.service),
            None => self.blocks.service(&row.service),
        };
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

        if let Some(columns) = &mut self.columns {
            let found = index(&mut columns.index, record, service_number, fields);
            for (keys, found) in [&mut self.traces, &mut self.spans, &mut self.codes]
                .into_iter()
                .zip(found)
            {
                keys.any |= found;
            }
            return;
        }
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

    /// End a columnar segment. The index still lacks the payload.
    pub(crate) fn finish_columns(mut self) -> std::io::Result<(SegmentMeta, Written)> {
        let Columns {
            writer, mut index, ..
        } = self
            .columns
            .take()
            .ok_or_else(|| std::io::Error::other("no columns"))?;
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
        (meta.has_traces, meta.has_spans, meta.has_codes) =
            (self.traces.any, self.spans.any, self.codes.any);
        // The same services, by the numbers that the counts have.
        let services = index.services();
        if !self.services_overflow {
            meta.services = services;
        }
        let catalog = serde_json::to_vec(&self.catalog.finish())?;
        let (target, len, footer_sha256, counts) = writer.finish(&mut index, &catalog)?;
        if !self.services_overflow {
            meta.counts = counts.into_iter().map(|((s, l), n)| (s, l, n)).collect();
        }
        meta.format = Some(crate::FORMAT.into());
        let written = Written {
            target,
            len,
            footer_sha256,
        };
        Ok((meta, written))
    }
}

/// Add a record to the index of its block. Returns whether it has a trace id,
/// a span id and a code.
fn index<K: Borrow<str>>(
    index: &mut Index,
    record: &Record,
    service: u32,
    fields: &[(K, FieldView)],
) -> [bool; 3] {
    let mut found = [record.trace_id.is_some(), false, record.code.is_some()];
    index.record(record.ts_ms, service, record.level);
    if let Some(id) = record.trace_id {
        index.trace(id);
    }
    if let Some(code) = record.code {
        index.code(code);
    }
    for (name, value) in fields {
        match (name.borrow(), value.as_str()) {
            ("span_id", Some(id)) => {
                index.span(id);
                found[1] = true;
            }
            ("event_name", Some(event)) => {
                index.code(event);
                found[2] = true;
            }
            _ => {}
        }
    }
    index.text(record.msg);
    if let Some(code) = record.code {
        index.text(code);
    }
    index.fields(fields);
    found
}
