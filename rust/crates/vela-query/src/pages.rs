//! Keyset pagination. Coordinates are captured before any lossy projection.
use super::{
    BTreeMap, BTreeSet, Coverage, Filter, LocalExecTuple, Map, NextHandle, OperationV1,
    OutputEncoding, QueryBudget, QueryContext, QueryV1, Result, ResultV1, Value, bail, json,
    query_hash, resolve_log_dirs, resolve_trace_dirs, sanitize_untrusted_text, to_columnar_rows,
    trace::{Integrity, TraceTimelineEntry, lifecycles},
};
use anyhow::ensure;
use base64::prelude::*;
use serde::{Deserialize, Serialize};
use vela_core::{Definition, LogRecord, protocol::OriginId};
use vela_fs::compute::Position;

// The second component is empty for records and the span ID for traces.
pub(super) type Key = (u64, String, String, String, u64, u64, Option<String>);

/// Longest cursor a client must carry, independent of the stream count.
pub(super) const MAX_CURSOR_BYTES: usize = 2048;

/// Fence of one target: its label, canonical store `node_id` (empty when
/// unverifiable), and newest effective time (ms) retention had removed.
pub(super) type Fence = (String, String, u64);

/// `records_cursor_v1` / `trace_cursor_v1`: a keyset position with an
/// `O(1)`-per-target fence, so it stays bounded whatever the stream count.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorV1 {
    v: u8,
    /// Cursor-excluded `query_hash`: every page of one query shares it.
    h: String,
    /// Last key returned.
    k: Key,
    /// Records received after this instant are never on any later page.
    a: String,
    t: Vec<Fence>,
}

/// A decoded continuation.
pub(super) struct Continuation {
    pub key: Key,
    pub as_of_received_ns: u64,
    pub fences: Vec<Fence>,
}

pub(super) fn decode(q: &QueryV1) -> Result<Option<Continuation>> {
    let Some(cursor) = q.operation.cursor() else {
        return Ok(None);
    };
    ensure!(cursor.len() <= MAX_CURSOR_BYTES, "cursor_too_large");
    let Some(c) = BASE64_URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|v| serde_json::from_slice::<CursorV1>(&v).ok())
        .filter(|c| c.v == 1)
    else {
        bail!("invalid_cursor")
    };
    ensure!(c.h == query_hash(q)?, "invalid_cursor");
    let Ok(as_of_received_ns) = c.a.parse::<u64>() else {
        bail!("invalid_cursor")
    };
    Ok(Some(Continuation {
        key: c.k,
        as_of_received_ns,
        fences: c.t,
    }))
}

fn encode(hash: &str, key: &Value, as_of: &Value, fences: &Value) -> Result<String> {
    let cursor = BASE64_URL_SAFE_NO_PAD.encode(serde_json::to_vec(
        &json!({"v":1,"h":hash,"k":key,"a":as_of,"t":fences}),
    )?);
    ensure!(cursor.len() <= MAX_CURSOR_BYTES, "cursor_too_large");
    Ok(cursor)
}

impl Continuation {
    /// Refuse to continue over a different target set or a store whose
    /// retention has since removed records this cursor has not returned.
    pub(super) fn check(&self, current: &[Fence]) -> Result<()> {
        let labels = |f: &[Fence]| f.iter().map(|t| t.0.clone()).collect::<BTreeSet<_>>();
        ensure!(
            labels(&self.fences) == labels(current),
            "target_membership_changed"
        );
        let position_ms = self.key.0 / 1_000_000;
        for (label, node, pruned) in current {
            let Some((_, was_node, was_pruned)) = self.fences.iter().find(|f| &f.0 == label) else {
                bail!("target_membership_changed")
            };
            ensure!(
                node.is_empty() || was_node.is_empty() || node == was_node,
                "target_membership_changed"
            );
            ensure!(
                *pruned <= *was_pruned || *pruned < position_ms,
                "cursor_expired"
            );
        }
        Ok(())
    }
}

/// Canonical identity and retention watermark of the store a context reads.
pub(super) fn local_fence(ctx: &QueryContext) -> (String, u64) {
    let node = ctx
        .data_dir
        .as_deref()
        .filter(|d| d.is_dir())
        .and_then(|d| vela_fs::node_id::resolve(d).ok())
        .unwrap_or_else(|| ctx.node_id.clone());
    let (mut dirs, _) = resolve_log_dirs(ctx);
    dirs.extend(resolve_trace_dirs(ctx).0);
    let pruned = dirs
        .iter()
        .filter_map(vela_fs::pruned_watermark)
        .max()
        .unwrap_or(0);
    (node, pruned)
}

/// The fence `vela exec --hello` advertises for the store at `data_dir`.
pub(crate) fn store_fence(data_dir: &std::path::Path) -> std::io::Result<(String, u64)> {
    let node = vela_fs::node_id::resolve(data_dir)?;
    let ctx = QueryContext {
        data_dir: Some(data_dir.to_owned()),
        ..QueryContext::default()
    };
    Ok((node, local_fence(&ctx).1))
}

fn now_ns() -> u64 {
    vela_fs::now_epoch_ms().saturating_mul(1_000_000)
}

use vela_core::protocol::tag_integers as tag;
fn path_value(v: &Value, key: &str) -> Option<Value> {
    if let Some(prefix) = key.strip_suffix('*') {
        return Some(Value::Object(
            v.as_object()?
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ));
    }
    v.get(key).cloned().or_else(|| {
        let (a, b) = key.split_once('.')?;
        path_value(v.get(a)?, b)
    })
}
fn project(full: &Value, cols: &[&str]) -> Value {
    let mut out = Map::new();
    for &path in cols {
        let value = if let Some((root, key)) = path.split_once('.') {
            let map = if root == "attributes" {
                &full[root]
            } else {
                &full["definition"][root]
            };
            path_value(&map["attributes"], key).or_else(|| path_value(map, key))
        } else {
            full.get(path).cloned()
        };
        if let Some(v) = value {
            out.insert(path.into(), v);
        }
    }
    Value::Object(out)
}
fn canonical(
    rec: &LogRecord,
    def: Option<&Definition>,
    key: &Key,
    filter: Option<&Filter>,
    cols: &[&str],
    select: bool,
) -> Option<Value> {
    // Legacy streams may predate the ingest scrubber.
    let (mut legacy, mut definition);
    let (rec, def) = if key.6.is_none() {
        legacy = rec.clone();
        definition = def.cloned();
        vela_core::diagnostics::scrub_record(&mut legacy);
        if let Some(changes) = definition
            .as_mut()
            .and_then(vela_core::diagnostics::scrub_definition)
        {
            changes.attach(&mut legacy);
        }
        (&legacy, definition.as_ref())
    } else {
        (rec, def)
    };
    let mut row = rec.to_row(def);
    let mut v = json!(rec);
    let obj = v.as_object_mut()?;
    obj.remove("res");
    obj.remove("observed_time_unix_nano");
    if let Some(epoch) = &key.6 {
        let origin = OriginId {
            node_id: key.2.clone(),
            stream_id: key.3.clone(),
            generation: key.4.to_string(),
            ordinal: key.5.to_string(),
            epoch: epoch.clone(),
        };
        v["origin"] = json!(origin);
    }
    row.fields.retain(|k, _| {
        !matches!(
            k.as_str(),
            "time_unix_nano" | "observed_unix_nano" | "received_unix_nano"
        )
    });
    for (name, n) in [
        ("time_unix_nano", rec.time_unix_nano),
        ("observed_unix_nano", rec.observed_time_unix_nano),
        ("received_unix_nano", Some(rec.received_unix_nano)),
    ] {
        if let Some(n) = n {
            v[name] = n.to_string().into();
            row.fields.insert(name.into(), n.into());
        }
    }
    if let Some(f) = filter {
        row.fields
            .retain(|k, _| !k.starts_with("origin.") && !k.starts_with("body."));
        if let Some(body) = &rec.body {
            row.fields.insert("body".into(), body.clone());
        }
        if let Some(origin) = v["origin"].as_object() {
            for (k, val) in origin {
                row.fields.insert(format!("origin.{k}"), val.clone());
            }
            row.fields.insert("origin.generation".into(), key.4.into());
            row.fields.insert("origin.ordinal".into(), key.5.into());
        }
        row.fields
            .insert("redaction.redacted".into(), rec.redaction.is_some().into());
        if !f.matches(&row) {
            return None;
        }
    }
    v["severity"] = row.level.as_str().into();
    if let Some(def) = def {
        v["definition"] = json!(def);
    }
    tag(&mut v);
    if select {
        return Some(project(&v, cols));
    }
    for name in ["definition", "body"] {
        if !cols.contains(&name) {
            v.as_object_mut()?.remove(name);
        }
    }
    Some(v)
}
fn timeline(rec: &LogRecord, def: Option<&Definition>) -> TraceTimelineEntry {
    let row = rec.to_row(def);
    let meta = row.fields.get("otel.span");
    let parent = meta
        .and_then(|m| m.get("parent_id"))
        .or_else(|| row.fields.get("parent_id"))
        .or_else(|| row.fields.get("span.parent_id"))
        .or_else(|| row.fields.get("parent_span_id"));
    TraceTimelineEntry {
        kind: if meta.is_some() || rec.event_name.as_deref() == Some("otel.span") {
            "span"
        } else {
            "log"
        },
        ts_ms: row.ts_ms,
        service: row.service,
        level: row.level.as_str().into(),
        span_id: rec
            .span_id
            .clone()
            .or_else(|| row.fields.get("span_id")?.as_str().map(str::to_owned)),
        parent_span_id: parent.and_then(Value::as_str).map(str::to_owned),
        duration_ms: meta.and_then(|m| m["duration_ms"].as_f64()),
        code: rec.event_name.clone().or(row.code),
        msg: sanitize_untrusted_text(&row.msg, 512),
        fields: row.fields,
    }
}
/// Where one visited record was committed.
pub(super) struct Place<'a> {
    pub node: &'a str,
    pub stream: &'a str,
    pub generation: u64,
    pub ordinal: u64,
    pub epoch: Option<&'a str>,
}
/// One bounded page of records or spans, filled by any scan of committed data.
pub(super) struct Page<'a> {
    q: &'a QueryV1,
    trace: Option<&'a String>,
    filter: Option<Filter>,
    service: Option<&'a String>,
    cols: Vec<&'a str>,
    after: Option<Key>,
    /// Set while continuing: later receipts are not part of this query.
    as_of_received_ns: Option<u64>,
    /// Newest receipt seen, which page 1 turns into the cursor's cut.
    max_received_ns: u64,
    found: bool,
    rows: BTreeMap<Key, Value>,
    entries: Vec<TraceTimelineEntry>,
    used: usize,
    truncated: bool,
    more: bool,
}
impl<'a> Page<'a> {
    pub(super) fn new(q: &'a QueryV1, cont: Option<&Continuation>) -> Result<Self> {
        let after = cont.map(|c| c.key.clone());
        let (trace, filter, service) = match &q.operation {
            OperationV1::Trace { trace_id, .. } => (Some(trace_id), None, None),
            OperationV1::Records {
                filter, service, ..
            } => (
                None,
                filter.as_deref().map(Filter::parse).transpose()?,
                service.as_ref(),
            ),
            _ => unreachable!(),
        };
        Ok(Self {
            q,
            trace,
            filter,
            service,
            cols: q.operation.record_columns(),
            found: after.is_none(),
            after,
            as_of_received_ns: cont.map(|c| c.as_of_received_ns),
            max_received_ns: 0,
            rows: BTreeMap::new(),
            entries: Vec::new(),
            used: 0,
            truncated: false,
            more: false,
        })
    }
    /// `label` names the answering node in spans; `place` is the exact origin.
    pub(super) fn observe(
        &mut self,
        label: &str,
        place: &Place<'_>,
        rec: &LogRecord,
        def: Option<&Definition>,
    ) {
        let limit = self.q.budget.max_rows as usize;
        let ns = rec.effective_unix_nano();
        if !(self.q.range.from_ms..self.q.range.to_ms).contains(&(ns / 1_000_000))
            || self.trace.is_some_and(|t| rec.trace_id.as_ref() != Some(t))
            || self.service.is_some_and(|s| rec.to_row(def).service != *s)
            || self
                .as_of_received_ns
                .is_some_and(|cut| rec.received_unix_nano > cut)
        {
            return;
        }
        self.max_received_ns = self.max_received_ns.max(rec.received_unix_nano);
        let mut key = (
            ns,
            String::new(),
            place.node.to_owned(),
            place.stream.to_owned(),
            place.generation,
            place.ordinal,
            place.epoch.map(str::to_owned),
        );
        if let Some(trace) = self.trace {
            let e = timeline(rec, def);
            key.1 = e.span_id.clone().unwrap_or_default();
            self.found |= self.after.as_ref() == Some(&key);
            if e.kind == "span" && self.after.as_ref().is_none_or(|a| &key > a) {
                let meta = e.fields.get("otel.span");
                let mut span = json!({"trace_id":trace,"span_id":e.span_id,"parent_span_id":e.parent_span_id,"node":label,"stream_id":place.stream,"service":e.service,"name":e.msg,"start_ns":ns.to_string(),"received_unix_nano":rec.received_unix_nano.to_string(),"start_ms":e.ts_ms,"duration_ms":e.duration_ms.unwrap_or_default() as u64,"status":meta.and_then(|m|m.get("status")).and_then(Value::as_str).unwrap_or("unset"),"peer_service":e.fields.get("peer.service"),"lifecycle":"ended"});
                if let Some(epoch) = &key.6 {
                    span["origin"] = json!(OriginId {
                        node_id: key.2.clone(),
                        stream_id: key.3.clone(),
                        generation: key.4.to_string(),
                        ordinal: key.5.to_string(),
                        epoch: epoch.clone()
                    });
                }
                self.rows.insert(key, span);
                if self.rows.len() > limit {
                    self.rows.pop_last();
                    self.more = true;
                    self.truncated = true;
                }
            }
            if self.entries.len() < 65536 && self.used < 16 << 20 {
                self.used +=
                    e.msg.len() + serde_json::to_vec(&e.fields).map_or(0, |b| b.len()) + 256;
                self.entries.push(e);
            } else {
                self.truncated = true;
            }
            return;
        }
        self.found |= self.after.as_ref() == Some(&key);
        if self.after.as_ref().is_some_and(|a| &key <= a) {
            return;
        }
        let select = matches!(
            self.q.operation,
            OperationV1::Records {
                select: Some(_),
                ..
            }
        );
        if let Some(value) = canonical(rec, def, &key, self.filter.as_ref(), &self.cols, select) {
            self.used += value.to_string().len();
            self.rows.insert(key, value);
            while self.rows.len() > limit
                || (self.used > self.q.budget.max_bytes as usize && self.rows.len() > 1)
            {
                let (_, v) = self.rows.pop_last().unwrap();
                self.used -= v.to_string().len();
                self.more = true;
                self.truncated = true;
            }
        }
    }
    /// Project the page. Also returns whether anything was left out.
    pub(super) fn finish(self, coverage: Coverage, fence: &Fence) -> Result<(Value, bool)> {
        ensure!(self.found, "cursor_expired");
        let as_of = self
            .as_of_received_ns
            .unwrap_or_else(|| now_ns().max(self.max_received_ns));
        let (q, after, entries) = (self.q, self.after, self.entries);
        let limit = q.budget.max_rows as usize;
        let mut truncated = self.truncated;
        let (order, values): (Vec<_>, Vec<_>) = self.rows.into_iter().unzip();
        let mut data = if let Some(tid) = self.trace {
            let mut ids = BTreeSet::new();
            let mut conflicts = Vec::new();
            let mut logs = Vec::new();
            let mut hints = BTreeSet::new();
            for e in &entries {
                if e.kind == "span" {
                    if let Some(id) = &e.span_id
                        && !ids.insert(id.clone())
                    {
                        conflicts.push(format!("span_conflict:{tid}:{id}"));
                    }
                    if let Some(peer) = e.fields.get("peer.service").and_then(Value::as_str) {
                        hints.insert(peer);
                    }
                } else if logs.len() < limit {
                    logs.push(json!({"ts_ms":e.ts_ms,"service":e.service,"level":e.level,"msg":e.msg,"span_id":e.span_id,"event_name":e.code}));
                } else {
                    truncated = true;
                }
            }
            let missing = entries
                .iter()
                .filter_map(|e| e.parent_span_id.clone())
                .filter(|id| !ids.contains(id))
                .collect();
            let complete = coverage == Coverage::Complete && !truncated && after.is_none();
            let integrity = Integrity::assess(
                &entries,
                &missing,
                if complete { "complete" } else { "partial" },
                truncated || after.is_some() || !conflicts.is_empty(),
            );
            let lifecycle = lifecycles(
                &entries,
                vela_fs::now_epoch_ms().min(q.range.to_ms),
                complete,
            );
            json!({"trace_id":tid,"trace_completeness":integrity.trace_completeness,"integrity":integrity,"lifecycle":lifecycle,"spans":values,"logs":logs,"peer_hints":hints,"conflicts":conflicts})
        } else if q.encoding == OutputEncoding::Rows {
            to_columnar_rows(&self.cols, &values)
        } else {
            json!({"records":values})
        };
        data["_more"] = self.more.into();
        data["_order"] = json!(order);
        data["_as_of"] = as_of.to_string().into();
        data["_fences"] = json!([fence]);
        Ok((data, truncated))
    }
}
type Visit<'a> = &'a mut dyn FnMut(&Position, &LogRecord, Option<&Definition>);
type Issues = Result<Vec<String>, vela_fs::FsError>;
enum Seen<'a> {
    Record(&'a Position, &'a LogRecord, Option<&'a Definition>),
    End(Issues),
}

/// Records that a worker read ahead of their turn.
const AHEAD: usize = 64;

/// Read each of `dirs` with `read`, and show what they have in their order.
fn visit_all(
    dirs: &[std::path::PathBuf],
    threads: usize,
    read: &(impl Fn(&std::path::Path, Visit<'_>) -> Issues + Sync),
    wanted: &(impl Fn(&LogRecord) -> bool + Sync),
    mut show: impl FnMut(usize, Seen<'_>),
) {
    use std::sync::{Mutex, mpsc};
    type Batch = Vec<(Position, LogRecord, Option<Definition>)>;
    let threads = threads.min(dirs.len());
    if threads < 2 {
        for (at, dir) in dirs.iter().enumerate() {
            let end = read(dir, &mut |pos, rec, def| {
                show(at, Seen::Record(pos, rec, def));
            });
            show(at, Seen::End(end));
        }
        return;
    }
    let (senders, receivers): (Vec<_>, Vec<_>) = dirs
        .iter()
        .map(|_| mpsc::sync_channel::<Result<Batch, Issues>>(1))
        .unzip();
    // In their order, so that the one whose turn it is never waits for another.
    let next = Mutex::new(dirs.iter().zip(senders));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let taken = next
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .next();
                    let Some((dir, sender)) = taken else { break };
                    let mut batch = Batch::new();
                    let end = read(dir, &mut |pos, rec, def| {
                        if wanted(rec) {
                            batch.push((pos.clone(), rec.clone(), def.cloned()));
                            if batch.len() >= AHEAD {
                                let _ = sender.send(Ok(std::mem::take(&mut batch)));
                            }
                        }
                    });
                    let _ = sender.send(Ok(batch));
                    let _ = sender.send(Err(end));
                }
            });
        }
        for (at, receiver) in receivers.into_iter().enumerate() {
            for message in receiver {
                match message {
                    Ok(batch) => {
                        for (pos, rec, def) in &batch {
                            show(at, Seen::Record(pos, rec, def.as_ref()));
                        }
                    }
                    Err(end) => show(at, Seen::End(end)),
                }
            }
        }
    });
}

pub(super) fn scan(ctx: &QueryContext, q: &QueryV1) -> Result<LocalExecTuple> {
    let (node, pruned) = local_fence(ctx);
    let fence = (ctx.node_id.clone(), node.clone(), pruned);
    let cont = decode(q)?;
    if let Some(c) = &cont {
        c.check(std::slice::from_ref(&fence))?;
    }
    let mut page = Page::new(q, cont.as_ref())?;
    let (mut dirs, mut reasons) = resolve_log_dirs(ctx);
    let (more, issues) = resolve_trace_dirs(ctx);
    dirs.extend(more);
    dirs.sort();
    dirs.dedup();
    reasons.extend(issues);
    let scan_spec = match &q.operation {
        OperationV1::Trace { trace_id, .. } => {
            let (inc_from, inc_to) = q
                .range
                .to_inclusive_ms()
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Some(vela_core::QuerySpec {
                from_ms: Some(inc_from),
                to_ms: Some(inc_to),
                filter: Filter::parse(&format!("trace_id == '{trace_id}'")).ok(),
                ..vela_core::QuerySpec::default()
            })
        }
        OperationV1::Records { service, .. } => {
            let (inc_from, inc_to) = q
                .range
                .to_inclusive_ms()
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Some(vela_core::QuerySpec {
                from_ms: Some(inc_from),
                to_ms: Some(inc_to),
                service: service.clone(),
                ..vela_core::QuerySpec::default()
            })
        }
        _ => None,
    };
    let mut answered = false;
    let streams: Vec<String> = dirs
        .iter()
        .map(|dir| {
            let name = dir.strip_prefix(ctx.data_dir.as_deref().unwrap_or(dir));
            let name = name.ok().filter(|p| !p.as_os_str().is_empty());
            vela_core::batch::digest(name.unwrap_or(dir).as_os_str().as_encoded_bytes())
        })
        .collect();
    visit_all(
        &dirs,
        // The records of a trace are few. Others go to the page at once.
        if matches!(q.operation, OperationV1::Trace { .. }) {
            ctx.pacer().limits.max_threads
        } else {
            1
        },
        &|dir, visit| {
            vela_fs::compute::visit_committed_matching(
                dir,
                q.range.from_ms,
                false,
                scan_spec.as_ref(),
                &ctx.pacer(),
                visit,
            )
        },
        // Batches of other records would only take memory.
        &|rec| match &q.operation {
            OperationV1::Trace { trace_id, .. } => rec.trace_id.as_ref() == Some(trace_id),
            _ => true,
        },
        |at, seen| match seen {
            Seen::Record(pos, rec, def) => {
                let place = Place {
                    node: &node,
                    stream: &streams[at],
                    generation: pos.generation,
                    ordinal: pos.last_ordinal,
                    epoch: pos.epoch.as_deref(),
                };
                page.observe(&ctx.node_id, &place, rec, def);
            }
            Seen::End(Ok(issues)) => {
                answered = true;
                reasons.extend(issues);
            }
            Seen::End(Err(_)) => reasons.push("scan_error".into()),
        },
    );
    let coverage = if !answered {
        Coverage::Unavailable
    } else if reasons.is_empty() {
        Coverage::Complete
    } else {
        Coverage::Partial
    };
    let (data, truncated) = page.finish(coverage, &fence)?;
    Ok((data, coverage, reasons, truncated, None))
}
pub(super) fn finish(mut result: ResultV1<Value>, budget: QueryBudget) -> Result<ResultV1<Value>> {
    let order = std::mem::take(&mut result.data["_order"]);
    let as_of = std::mem::take(&mut result.data["_as_of"]);
    let fences = std::mem::take(&mut result.data["_fences"]);
    for private in ["_order", "_as_of", "_fences"] {
        result.data.as_object_mut().unwrap().remove(private);
    }
    let key = if result.op == "trace" {
        "spans"
    } else if result.data.get("cols").is_some() {
        "rows"
    } else {
        "records"
    };
    if key == "spans" {
        super::redact_projection(&mut result.data);
    }
    let mut more = result
        .data
        .as_object_mut()
        .unwrap()
        .remove("_more")
        .and_then(|v| v.as_bool())
        .unwrap_or(result.truncated);
    loop {
        if key == "spans" {
            let visible: BTreeSet<String> = ["spans", "logs"]
                .iter()
                .flat_map(|key| result.data[*key].as_array().into_iter().flatten())
                .filter_map(|row| row["span_id"].as_str().map(str::to_owned))
                .collect();
            if let Some(map) = result.data["lifecycle"].as_object_mut() {
                map.retain(|id, _| visible.contains(id));
            }
        }
        let n = result.data[key].as_array().map_or(0, Vec::len);
        if more && n > 0 {
            let cursor = encode(&result.query_hash, &order[n - 1], &as_of, &fences)?;
            result.next = Some(NextHandle {
                cursor: Some(cursor),
                ..Default::default()
            });
        }
        if result.truncated && key == "spans" {
            result.data["trace_completeness"] = "partial".into();
            result.data["integrity"]["trace_completeness"] = "partial".into();
            if let Some(map) = result.data["lifecycle"].as_object_mut() {
                for v in map.values_mut() {
                    if *v == "abandoned" {
                        *v = "unknown".into();
                    }
                }
            }
        }
        if serde_json::to_vec(&result)?.len() <= budget.max_bytes as usize {
            return Ok(result);
        }
        result.truncated = true;
        if key == "spans" {
            let mut reduced = false;
            for pointer in [
                "/logs",
                "/peer_hints",
                "/integrity/missing_local_parents",
                "/integrity/remote_parent_boundaries",
                "/conflicts",
            ] {
                if let Some(items) = result
                    .data
                    .pointer_mut(pointer)
                    .and_then(Value::as_array_mut)
                    && items.len() > usize::from(pointer == "/conflicts")
                {
                    items.truncate(items.len() / 2);
                    reduced = true;
                    break;
                }
            }
            if reduced {
                continue;
            }
        }
        if n <= 1 {
            bail!("byte_budget");
        }
        more = true;
        result.data[key].as_array_mut().unwrap().pop();
    }
}

/// Use each leaf's own continuation. Its normalized hash may differ from the
/// coordinator's. Stop as soon as this leaf crosses the global key, and drop
/// every record received after the continuation's cut.
pub(super) fn target(
    target: &super::ResolvedTarget,
    q: &QueryV1,
    cont: Option<&Continuation>,
    ctx: &QueryContext,
    deadline: std::time::Duration,
) -> (String, super::TargetAttempt, Option<ResultV1<Value>>) {
    let started = std::time::Instant::now();
    let after = cont.map(|c| c.key.clone());
    let cut = cont.map(|c| c.as_of_received_ns);
    let mut leaf = q.clone();
    let name = match &mut leaf.operation {
        OperationV1::Records { select, cursor, .. } => {
            *cursor = None;
            if let Some(paths) = select {
                for path in [
                    "origin",
                    "time_unix_nano",
                    "observed_unix_nano",
                    "received_unix_nano",
                ] {
                    if !paths.iter().any(|s| s == path) {
                        paths.push(path.into());
                    }
                }
                if paths.len() > 32 {
                    *select = None;
                }
            }
            leaf.encoding = OutputEncoding::Objects;
            "records"
        }
        OperationV1::Trace { cursor, .. } => {
            *cursor = None;
            leaf.encoding = OutputEncoding::Objects;
            "spans"
        }
        _ => return super::run_single_target(target, &leaf, ctx, deadline),
    };
    let mut found = false;
    let mut offset = 0;
    let mut max_received = 0_u64;
    loop {
        let (id, mut attempt, res) = super::run_single_target(
            target,
            &leaf,
            ctx,
            deadline.saturating_sub(started.elapsed()),
        );
        let Some(mut res) = res else {
            return (id, attempt, None);
        };
        let mut order = vec![];
        let mut kept = vec![];
        if let Some(items) = res.data.get_mut(name).and_then(Value::as_array_mut) {
            for mut v in std::mem::take(items) {
                let n = |n: &Value| {
                    n.as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .or_else(|| n.as_u64())
                };
                let ns = [
                    "start_ns",
                    "time_unix_nano",
                    "observed_unix_nano",
                    "received_unix_nano",
                ]
                .iter()
                .find_map(|k| n(&v[k]).filter(|x| *x > 0))
                .unwrap_or_else(|| {
                    v["start_ms"]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_mul(1_000_000)
                });
                let received = n(&v["received_unix_nano"]).unwrap_or(0);
                if cut.is_some_and(|cut| received > cut) {
                    continue;
                }
                max_received = max_received.max(received);
                let origin = &v["origin"];
                let span = if name == "spans" {
                    v["span_id"].as_str().unwrap_or_default()
                } else {
                    ""
                };
                let stream = origin["stream_id"]
                    .as_str()
                    .or_else(|| v["stream_id"].as_str())
                    .unwrap_or_default();
                let key = (
                    ns,
                    span.into(),
                    id.clone(),
                    stream.into(),
                    n(&origin["generation"]).unwrap_or(0),
                    n(&origin["ordinal"]).unwrap_or(offset),
                    origin["epoch"].as_str().map(str::to_owned),
                );
                offset += 1;
                found |= after.as_ref() == Some(&key);
                if after.as_ref().is_some_and(|a| &key <= a) {
                    continue;
                }
                if matches!(
                    q.operation,
                    OperationV1::Records {
                        select: Some(_),
                        ..
                    }
                ) {
                    let cols = q.operation.record_columns();
                    if matches!(leaf.operation, OperationV1::Records { select: None, .. }) {
                        v = project(&v, &cols);
                    } else if let Some(m) = v.as_object_mut() {
                        m.retain(|k, _| cols.contains(&k.as_str()));
                    }
                }
                order.push(key);
                kept.push(v);
            }
            *items = kept;
        }
        let next = res.next.as_ref().and_then(|n| n.cursor.clone());
        if !order.is_empty() || next.is_none() {
            res.data["_order"] = json!(order);
            res.data["_found"] = found.into();
            res.data["_max_received"] = max_received.into();
            return (id, attempt, Some(res));
        }
        if next.as_deref() == leaf.operation.cursor() || started.elapsed() >= deadline {
            attempt.coverage = Coverage::Unavailable;
            attempt.reason = Some("invalid_cursor".into());
            return (id, attempt, None);
        }
        match &mut leaf.operation {
            OperationV1::Trace { cursor, .. } | OperationV1::Records { cursor, .. } => {
                *cursor = next;
            }
            _ => unreachable!(),
        }
    }
}

pub(super) fn merge(
    q: &QueryV1,
    leaves: &[(String, ResultV1<Value>)],
    coverage: Coverage,
    cont: Option<&Continuation>,
    fences: &[Fence],
) -> Result<(Value, Vec<String>, bool)> {
    let trace = q.operation.op_name() == "trace";
    let name = if trace { "spans" } else { "records" };
    let mut values = BTreeMap::new();
    let mut frontier = None;
    let mut max_received = 0;
    let mut seen = BTreeSet::new();
    let mut conflicts = Vec::new();
    let mut lifecycle = Map::new();
    let mut logs = Vec::new();
    let mut found = q.operation.cursor().is_none();
    for (_, res) in leaves {
        found |= res.data["_found"] == true;
        max_received = res.data["_max_received"]
            .as_u64()
            .unwrap_or(0)
            .max(max_received);
        let keys: Vec<Key> = serde_json::from_value(res.data["_order"].clone())?;
        if res.next.as_ref().is_some_and(|n| n.cursor.is_some())
            && let Some(last) = keys.last()
        {
            frontier = Some(frontier.map_or_else(|| last.clone(), |k: Key| k.min(last.clone())));
        }
        for (k, v) in keys
            .into_iter()
            .zip(res.data[name].as_array().into_iter().flatten())
        {
            if trace && !seen.insert(k.1.clone()) {
                conflicts.push(json!(format!("span_conflict:{}", k.1)));
            }
            values.insert(k, v.clone());
        }
        if let Some(a) = res.data["conflicts"].as_array() {
            conflicts.extend_from_slice(a);
        }
        if let Some(a) = res.data["logs"].as_array() {
            logs.extend_from_slice(a);
        }
        if let Some(m) = res.data["lifecycle"].as_object() {
            for (id, state) in m {
                let entry = lifecycle.entry(id).or_insert(Value::Null);
                if *entry != "ended" && (*entry != "open" || state == "ended") {
                    *entry = state.clone();
                }
            }
        }
    }
    ensure!(found, "cursor_expired");
    let limit = q.budget.max_rows as usize;
    let more = values.len() > limit || frontier.is_some();
    let truncated = more || logs.len() > limit;
    logs.truncate(limit);
    let (order, rows): (Vec<_>, Vec<_>) = values
        .into_iter()
        .take_while(|(k, _)| frontier.as_ref().is_none_or(|end| k <= end))
        .take(limit)
        .unzip();
    let mut data = if trace {
        let partial = truncated
            || coverage != Coverage::Complete
            || q.operation.cursor().is_some()
            || !conflicts.is_empty();
        if partial {
            for v in lifecycle.values_mut() {
                if *v == "abandoned" {
                    *v = "unknown".into();
                }
            }
        }
        let OperationV1::Trace { trace_id, .. } = &q.operation else {
            unreachable!()
        };
        json!({"trace_id":trace_id,"spans":rows,"conflicts":conflicts,"logs":logs,"lifecycle":lifecycle,"trace_completeness":if partial{"partial"}else{"unverified"}})
    } else if q.encoding == OutputEncoding::Rows {
        to_columnar_rows(&q.operation.record_columns(), &rows)
    } else {
        json!({"records":rows})
    };
    let as_of = cont.map_or_else(|| now_ns().max(max_received), |c| c.as_of_received_ns);
    data["_order"] = json!(order);
    data["_more"] = more.into();
    data["_as_of"] = as_of.to_string().into();
    data["_fences"] = json!(fences);
    Ok((data, vec![], truncated))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{execute, targets::TargetsConfig};
    use std::{fs, path::PathBuf, sync::Arc};
    use vela_core::{LocalSink, protocol::TargetSelector};
    use vela_fs::LogFsStore;
    const TRACE: &str = "123456789abcdef0123456789abcdef0";
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Fixture {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("vela-page-{label}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            let dir = p.join("logs/api");
            for i in 0..2_u64 {
                let mut store = LogFsStore::open(&dir, None).unwrap();
                let mut rec = LogRecord {
                    time_unix_nano: Some(9_007_199_254_740_993 + i),
                    received_unix_nano: 9_007_199_254_740_993 + i,
                    trace_id: Some(TRACE.into()),
                    span_id: Some(format!("{:016x}", i + 1)),
                    event_name: Some("otel.span".into()),
                    body: Some(json!({"n":u64::MAX})),
                    ..Default::default()
                };
                rec.attributes.insert("otel.span".into(),if i==0{json!({"projection":"full","parent_provenance":"root"})}else{json!({"projection":"full","parent_provenance":"local","parent_id":"0000000000000001"})});
                rec.attributes
                    .insert("a.b".into(), json!(9_007_199_254_740_993_u64 + i));
                rec.attributes.insert("a".into(), json!({"b":1}));
                store
                    .write(&rec, Some(&Arc::new(Definition::service("api"))))
                    .unwrap();
                store.flush().unwrap();
            }
            Self(p)
        }
        fn context(&self) -> QueryContext {
            QueryContext {
                data_dir: Some(self.0.clone()),
                ..Default::default()
            }
        }
    }
    fn query(op: &Value) -> QueryV1 {
        serde_json::from_value(json!({"v":1,"operation":op,"budget":{"max_rows":1},"range":{"from_ms":9_007_199_254_u64,"to_ms":9_007_199_256_u64}})).unwrap()
    }
    fn advance(q: &mut QueryV1, r: &ResultV1<Value>) {
        let next = r.next.as_ref().unwrap().cursor.clone();
        assert!(next.as_ref().unwrap().len() <= 2048);
        match &mut q.operation {
            OperationV1::Trace { cursor, .. } | OperationV1::Records { cursor, .. } => {
                *cursor = next;
            }
            _ => unreachable!(),
        }
    }
    #[test]
    fn records_exact_projection_reopen_and_expiration() {
        let fixture = Fixture::new("records");
        let ctx = fixture.context();
        let mut q = query(&json!({"op":"records"}));
        let first = execute(&q, &ctx).unwrap();
        assert!(first.truncated);
        let r = &first.data["records"][0];
        assert_eq!(r["time_unix_nano"], "9007199254740993");
        assert_eq!(r["body"]["n"]["@t"], "u64");
        assert_eq!(r["origin"]["ordinal"], "0");
        advance(&mut q, &first);
        let second = execute(&q, &ctx).unwrap();
        assert_eq!(first.query_hash, second.query_hash);
        assert_ne!(
            r["origin"]["epoch"],
            second.data["records"][0]["origin"]["epoch"]
        );
        let mut rows = query(
            &json!({"op":"records","select":["attributes.a.b","attributes.a.*","resource.service.name"],"filter":"attributes.a.b == 9007199254740993 and time_unix_nano > 9007199254740992 and body.n == 18446744073709551615 and origin.ordinal == 0 and redaction.redacted == false"}),
        );
        rows.encoding = OutputEncoding::Rows;
        let result = execute(&rows, &ctx).unwrap();
        assert_eq!(result.data["cols"][3], "redaction");
        assert_eq!(result.data["rows"][0][0]["v"], "9007199254740993");
        assert_eq!(result.data["rows"][0][1]["a.b"]["@t"], "i64");
        assert_eq!(result.data["rows"][0][2], "api");
        assert_eq!(result.data["rows"][0][3], Value::Null);
        let mut invalid = q.clone();
        invalid.range.from_ms -= 1;
        assert_eq!(
            execute(&invalid, &ctx).unwrap_err().to_string(),
            "invalid_cursor"
        );
        fs::remove_dir_all(fixture.0.join("logs")).unwrap();
        assert_eq!(execute(&q, &ctx).unwrap_err().to_string(), "cursor_expired");
    }
    #[test]
    fn trace_parent_pagination_and_exact_leaf_sum() {
        let fixture = Fixture::new("trace");
        let ctx = fixture.context();
        let mut q = query(&json!({"op":"trace","trace_id":TRACE}));
        let first = execute(&q, &ctx).unwrap();
        assert!(first.truncated);
        assert_eq!(first.data["trace_completeness"], "partial");
        assert_eq!(first.data["lifecycle"].as_object().unwrap().len(), 1);
        advance(&mut q, &first);
        let second = execute(&q, &ctx).unwrap();
        assert_eq!(
            second.data["spans"][0]["parent_span_id"],
            "0000000000000001"
        );
        assert_ne!(second.data["trace_completeness"], "complete_local");
        let agg = execute(
            &query(&json!({"op":"aggregate","metric_field":"a.b"})),
            &ctx,
        )
        .unwrap();
        assert_eq!(agg.data["groups"][0]["sum_exact"], "18014398509481987");
        assert!(agg.data["groups"][0]["sum"].is_number());
    }
    #[test]
    fn federated_pages_keep_global_order() {
        let fixture = Fixture::new("federated");
        let mut ctx = fixture.context();
        ctx.targets = Some(
            serde_json::from_value::<TargetsConfig>(
                json!({"targets":{"a":{"via":["local"]},"b":{"via":["local"]}}}),
            )
            .unwrap(),
        );
        for op in [
            json!({"op":"trace","trace_id":TRACE}),
            json!({"op":"records","select":["origin"]}),
        ] {
            let mut q = query(&op);
            q.targets = TargetSelector::Ids {
                ids: vec!["b".into(), "a".into()],
            };
            let name = if q.operation.op_name() == "trace" {
                "spans"
            } else {
                "records"
            };
            let node = vela_fs::node_id::resolve(&fixture.0).unwrap();
            for (i, alias) in ["a", "b", "a", "b"].into_iter().enumerate() {
                let r = execute(&q, &ctx).unwrap();
                assert_eq!(r.data[name][0]["origin"]["node_id"], node, "{r:?}");
                if i < 3 {
                    advance(&mut q, &r);
                    assert_eq!(decode(&q).unwrap().unwrap().key.2, alias);
                }
            }
        }
    }
    #[test]
    fn continuation_cuts_late_receipts_and_refuses_changed_fences() {
        let fixture = Fixture::new("cursor-cut");
        let ctx = fixture.context();
        let mut q = query(&json!({"op":"records"}));
        let first = execute(&q, &ctx).unwrap();
        let cursor = first.next.as_ref().unwrap().cursor.clone().unwrap();
        let wire: Value =
            serde_json::from_slice(&BASE64_URL_SAFE_NO_PAD.decode(&cursor).unwrap()).unwrap();
        assert_eq!(wire["h"], first.query_hash);
        assert_eq!(wire["t"].as_array().unwrap().len(), 1);
        assert_eq!(
            wire["t"][0][1],
            vela_fs::node_id::resolve(&fixture.0).unwrap()
        );
        advance(&mut q, &first);
        // A record received after the cut never appears on a later page, even
        // though it sorts after the cursor position.
        let mut store = LogFsStore::open(fixture.0.join("logs/api"), None).unwrap();
        let late = LogRecord {
            time_unix_nano: Some(9_007_199_255_000_000),
            received_unix_nano: u64::MAX - 1,
            body: Some(json!("late")),
            ..Default::default()
        };
        store
            .write(&late, Some(&Arc::new(Definition::service("api"))))
            .unwrap();
        store.flush().unwrap();
        drop(store);
        let mut seen = vec![];
        loop {
            let page = execute(&q, &ctx).unwrap();
            seen.extend(page.data["records"].as_array().unwrap().clone());
            if page.next.is_none() {
                break;
            }
            advance(&mut q, &page);
        }
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(!seen.iter().any(|r| r["body"] == "late"));
        // Retention that reaches past the position expires the cursor.
        let pruned = q.clone();
        fs::write(
            fixture.0.join("logs/api/pruned.json"),
            json!({"pruned_effective_max_ms": 9_007_199_256_u64}).to_string(),
        )
        .unwrap();
        assert!(vela_fs::pruned_watermark(fixture.0.join("logs/api")).is_some());
        assert_eq!(
            execute(&pruned, &ctx).unwrap_err().to_string(),
            "cursor_expired"
        );
        fs::remove_file(fixture.0.join("logs/api/pruned.json")).unwrap();
        // A cursor names its targets: when a group's membership changes
        // between pages, the same query refuses to continue.
        let catalog = |members: &[&str]| {
            Some(
                serde_json::from_value::<TargetsConfig>(json!({
                    "targets":{"a":{"via":["local"]},"b":{"via":["local"]}},
                    "groups":{"g":members}
                }))
                .unwrap(),
            )
        };
        let mut multi = ctx;
        multi.targets = catalog(&["a"]);
        let mut grouped = query(&json!({"op":"records"}));
        grouped.targets = TargetSelector::Group { name: "g".into() };
        let page = execute(&grouped, &multi).unwrap();
        advance(&mut grouped, &page);
        assert!(execute(&grouped, &multi).is_ok());
        multi.targets = catalog(&["a", "b"]);
        assert_eq!(
            execute(&grouped, &multi).unwrap_err().to_string(),
            "target_membership_changed"
        );
    }
    #[test]
    fn oversized_or_tampered_cursors_are_typed_errors() {
        let mut q = query(&json!({"op":"records"}));
        if let OperationV1::Records { cursor, .. } = &mut q.operation {
            *cursor = Some("A".repeat(MAX_CURSOR_BYTES + 1));
        }
        assert_eq!(decode(&q).err().unwrap().to_string(), "cursor_too_large");
        let hash = query_hash(&q).unwrap();
        let fences = json!(
            (0..64)
                .map(|i| (format!("target-{i:03}"), "f".repeat(64), 0))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            encode(
                &hash,
                &json!([0, "", "", "", 0, 0, null]),
                &json!("0"),
                &fences
            )
            .unwrap_err()
            .to_string(),
            "cursor_too_large"
        );
        let ok = encode(
            &hash,
            &json!([0, "", "", "", 0, 0, null]),
            &json!("0"),
            &json!([["local", "n", 0]]),
        )
        .unwrap();
        if let OperationV1::Records { cursor, .. } = &mut q.operation {
            *cursor = Some(ok);
        }
        assert!(decode(&q).unwrap().is_some());
        q.range.to_ms += 1;
        assert_eq!(decode(&q).err().unwrap().to_string(), "invalid_cursor");
    }
}
