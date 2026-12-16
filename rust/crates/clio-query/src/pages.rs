//! Keyset pagination. Coordinates are captured before any lossy projection.
use super::{
    BTreeMap, BTreeSet, Coverage, Filter, LocalExecTuple, Map, NextHandle, OperationV1,
    OutputEncoding, QueryBudget, QueryContext, QueryV1, Result, ResultV1, Value, bail, json,
    query_hash, resolve_log_dirs, resolve_trace_dirs, sanitize_untrusted_text, to_columnar_rows,
    trace::{Integrity, TraceTimelineEntry, lifecycles},
};
use anyhow::ensure;
use base64::prelude::*;
use clio_core::{Definition, LogRecord, protocol::OriginId};
use clio_fs::compute::Position;

// The second component is empty for records and the span ID for traces.
pub(super) type Key = (u64, String, String, String, u64, u64, Option<String>);
pub(super) fn decode(q: &QueryV1) -> Result<Option<Key>> {
    let Some(cursor) = q.operation.cursor() else {
        return Ok(None);
    };
    ensure!(cursor.len() <= 2048, "invalid_cursor");
    let Some((hash, key)) = BASE64_URL_SAFE_NO_PAD
        .decode(cursor)
        .ok()
        .and_then(|v| serde_json::from_slice::<(String, Key)>(&v).ok())
    else {
        bail!("invalid_cursor")
    };
    ensure!(hash == query_hash(q)?, "invalid_cursor");
    Ok(Some(key))
}
use clio_core::assertion::tag_integers as tag;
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
        clio_core::diagnostics::scrub_record(&mut legacy);
        if let Some(changes) = definition
            .as_mut()
            .and_then(clio_core::diagnostics::scrub_definition)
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
    found: bool,
    rows: BTreeMap<Key, Value>,
    entries: Vec<TraceTimelineEntry>,
    used: usize,
    truncated: bool,
    more: bool,
}
impl<'a> Page<'a> {
    pub(super) fn new(q: &'a QueryV1) -> Result<Self> {
        let after = decode(q)?;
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
        {
            return;
        }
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
                let mut span = json!({"trace_id":trace,"span_id":e.span_id,"parent_span_id":e.parent_span_id,"node":label,"stream_id":place.stream,"service":e.service,"name":e.msg,"start_ns":ns.to_string(),"start_ms":e.ts_ms,"duration_ms":e.duration_ms.unwrap_or_default() as u64,"status":meta.and_then(|m|m.get("status")).and_then(Value::as_str).unwrap_or("unset"),"peer_service":e.fields.get("peer.service"),"lifecycle":"ended"});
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
    pub(super) fn finish(self, coverage: Coverage) -> Result<(Value, bool)> {
        ensure!(self.found, "cursor_expired");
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
                clio_fs::now_epoch_ms().min(q.range.to_ms),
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
        Ok((data, truncated))
    }
}
pub(super) fn scan(ctx: &QueryContext, q: &QueryV1) -> Result<LocalExecTuple> {
    let mut page = Page::new(q)?;
    let (mut dirs, mut reasons) = resolve_log_dirs(ctx);
    let (more, issues) = resolve_trace_dirs(ctx);
    dirs.extend(more);
    dirs.sort();
    dirs.dedup();
    reasons.extend(issues);
    let node = super::snapshots::node_id(ctx)?;
    let mut answered = false;
    for dir in dirs {
        let stream = clio_core::batch::digest(
            dir.strip_prefix(ctx.data_dir.as_deref().unwrap_or(&dir))
                .ok()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(&dir)
                .as_os_str()
                .as_encoded_bytes(),
        );
        let result = super::snapshots::scan(ctx, q, &dir, |pos: &Position, rec, def| {
            let place = Place {
                node: &node,
                stream: &stream,
                generation: pos.generation,
                ordinal: pos.last_ordinal,
                epoch: pos.epoch.as_deref(),
            };
            page.observe(&ctx.node_id, &place, rec, def);
        });
        match result {
            Ok(v) => {
                answered = true;
                reasons.extend(v);
            }
            Err(_) => reasons.push("scan_error".into()),
        }
    }
    let coverage = if !answered {
        Coverage::Unavailable
    } else if reasons.is_empty() {
        Coverage::Complete
    } else {
        Coverage::Partial
    };
    let (data, truncated) = page.finish(coverage)?;
    Ok((data, coverage, reasons, truncated, None))
}
pub(super) fn finish(mut result: ResultV1<Value>, budget: QueryBudget) -> Result<ResultV1<Value>> {
    let order = std::mem::take(&mut result.data["_order"]);
    result.data.as_object_mut().unwrap().remove("_order");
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
            let cursor = BASE64_URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(&(&result.query_hash, &order[n - 1]))?);
            ensure!(cursor.len() <= 2048, "invalid_cursor");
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

/// Use each leaf's own continuation. Its normalized hash and tenant may differ
/// from the coordinator's. Stop as soon as this leaf crosses the global key.
pub(super) fn target(
    target: &super::ResolvedTarget,
    q: &QueryV1,
    ctx: &QueryContext,
    deadline: std::time::Duration,
) -> (String, super::TargetAttempt, Option<ResultV1<Value>>) {
    let started = std::time::Instant::now();
    let after = decode(q).ok().flatten();
    let Some(mut leaf) = super::snapshots::leaf(q, &target.id) else {
        let attempt = super::TargetAttempt {
            target: target.id.clone(),
            via: "snapshot".into(),
            coverage: Coverage::Unavailable,
            resolution: super::Resolution::L0,
            as_of_ms: 0,
            latency_ms: 0,
            reason: Some("target_not_in_snapshot".into()),
        };
        return (target.id.clone(), attempt, None);
    };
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
    let mut frontier = None;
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
        // Later leaf pages must replay the frontier page 1 captured.
        if leaf.captures()
            && let Some(s) = &res.snapshot
        {
            frontier.clone_from(&res.snapshot);
            leaf = leaf.replaying((**s).clone());
        }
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
            if frontier.is_some() {
                res.snapshot = frontier;
            }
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
) -> Result<(Value, Vec<String>, bool)> {
    let trace = q.operation.op_name() == "trace";
    let name = if trace { "spans" } else { "records" };
    let mut values = BTreeMap::new();
    let mut frontier = None;
    let mut seen = BTreeSet::new();
    let mut conflicts = Vec::new();
    let mut lifecycle = Map::new();
    let mut logs = Vec::new();
    let mut found = q.operation.cursor().is_none();
    for (_, res) in leaves {
        found |= res.data["_found"] == true;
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
    data["_order"] = json!(order);
    data["_more"] = more.into();
    Ok((data, vec![], truncated))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{execute, targets::TargetsConfig};
    use clio_core::{LocalSink, protocol::TargetSelector};
    use clio_fs::LogFsStore;
    use std::{fs, path::PathBuf, sync::Arc};
    const TRACE: &str = "123456789abcdef0123456789abcdef0";
    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    impl Fixture {
        fn new(label: &str) -> Self {
            let p = std::env::temp_dir().join(format!("clio-page-{label}-{}", std::process::id()));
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
    fn assertion_lookup_latest_join_and_federation() {
        use clio_core::assertion::Source;
        use clio_fs::assertions::{Limits, Owner};
        let first = Fixture::new("assert-a");
        let second = Fixture::new("assert-b");
        let mut ctx = first.context();
        let mut latest = query(&json!({"op":"assertions","mode":"latest"}));
        latest.budget.max_rows = 10;
        assert_eq!(
            execute(&latest, &ctx).unwrap().coverage,
            Coverage::Unavailable
        );
        let mut a = Owner::open(&first.0, Limits::default()).unwrap();
        let mut b = Owner::open(&second.0, Limits::default()).unwrap();
        let input = |id: &str, rev: &str| json!({"target":{"type":"trace","trace_id":TRACE},"assertion_id":id,"revision":rev,"lineage_id":"one","key":"valid","op":{"type":"set","value":{"type":"bool","value":true}}});
        a.put(
            "default",
            Source::Api,
            vec![input("a", "1"), input("b", "2")],
        )
        .unwrap();
        let mut lookup = query(
            &json!({"op":"assertions","mode":"lookup","recorded_range":{"from_ns":"0","to_ns":u64::MAX.to_string()}}),
        );
        let page = execute(&lookup, &ctx).unwrap();
        let OperationV1::Assertions(args) = &mut lookup.operation else {
            unreachable!()
        };
        args.cursor = page.next.unwrap().cursor;
        a.put("default", Source::Api, vec![input("c", "3")])
            .unwrap();
        let page2 = execute(&lookup, &ctx).unwrap();
        assert_eq!(page.query_hash, page2.query_hash);
        assert_eq!(page2.data["assertions"][0]["assertion_id"], "b");
        assert!(page2.next.is_none());
        let mut join = query(&json!({"op":"assertions","mode":"anti_join","left":"traces"}));
        join.budget.max_rows = 10;
        let result = execute(&join, &ctx).unwrap();
        assert_eq!(result.data["missing"], json!([]));
        assert_eq!(result.data["anti_join_honesty"], "verified", "{result:?}");
        b.put("default", Source::Api, vec![input("d", "3")])
            .unwrap();
        ctx.targets=Some(serde_json::from_value(json!({"targets":{"a":{"via":["local"],"data_dir":first.0},"b":{"via":["local"],"data_dir":second.0}}})).unwrap());
        latest.targets = TargetSelector::Ids {
            ids: vec!["a".into(), "b".into()],
        };
        join.targets = latest.targets.clone();
        let mut multi = query(
            &json!({"op":"assertions","mode":"lookup","recorded_range":{"from_ns":"0","to_ns":u64::MAX.to_string()}}),
        );
        multi.targets = latest.targets.clone();
        for expected in ["a", "b", "c", "d"] {
            let page = execute(&multi, &ctx).unwrap();
            assert_eq!(page.data["assertions"][0]["assertion_id"], expected);
            if let OperationV1::Assertions(a) = &mut multi.operation {
                a.cursor = page.next.and_then(|n| n.cursor);
            }
        }
        let conflict = execute(&latest, &ctx).unwrap();
        assert_eq!(
            conflict.data["assertions"][0]["state"], "conflict",
            "{conflict:?}"
        );
        let mut retract = input("e", "4");
        retract["op"] = json!({"type":"retract"});
        b.put("default", Source::Api, vec![retract]).unwrap();
        assert_eq!(
            execute(&latest, &ctx).unwrap().data["assertions"],
            json!([])
        );
        assert_eq!(
            execute(&join, &ctx).unwrap().data["missing"][0]["trace_id"],
            TRACE
        );
        b.loss("otlp_mapping_queue_loss", 1).unwrap();
        let partial = execute(&latest, &ctx).unwrap();
        assert_eq!(partial.coverage, Coverage::Partial);
        assert_eq!(partial.data["assertions"][0]["state"], "unknown");
        assert_eq!(
            execute(&join, &ctx).unwrap().data["anti_join_honesty"],
            "unverified"
        );
    }
    #[test]
    fn assertion_plan_and_compare_end_to_end() {
        let fixture = Fixture::new("plan-compare");
        let mut ctx = fixture.context();
        let mut plan = query(
            &json!({"op":"plan","plan":{"version":1,"fields":{"n":{"attr":"attributes.a.b","type":"int"}},"reduce":{"total":{"op":"sum","expr":"n"}}}}),
        );
        plan.budget.max_rows = 10;
        let actual = execute(&plan, &ctx).unwrap();
        assert_eq!(
            actual.data["results"][0]["values"]["total"]["sum_exact"], "18014398509481987",
            "{actual:?}"
        );
        let mut invalid = plan.clone();
        if let OperationV1::Plan { plan } = &mut invalid.operation {
            plan["webhook"] = json!({});
        }
        assert!(execute(&invalid, &ctx).is_err());
        let mut window = plan.clone();
        if let OperationV1::Plan { plan } = &mut window.operation {
            plan["evaluation_ms"] = json!(9_007_199_256_u64);
            plan["windows"] = json!({"wide":{"width_ms":100}});
        }
        assert!(
            execute(&window, &ctx)
                .unwrap()
                .reasons
                .iter()
                .any(|r| r == "window_exceeds_query_range")
        );
        let cohort = json!({"time_range":plan.range});
        let mut compare = query(
            &json!({"op":"compare","baseline":cohort,"candidate":cohort,"metric_fields":["a.b"]}),
        );
        compare.budget.max_rows = 10;
        let result = execute(&compare, &ctx).unwrap();
        assert_eq!(
            result.data["baseline"]["metrics"]["a.b"]["sum_exact"], "18014398509481987",
            "{result:?}"
        );
        assert_eq!(result.data["comparable"], true);
        compare.budget.max_rows = 1;
        assert_eq!(execute(&compare, &ctx).unwrap().data["comparable"], false);
        ctx.targets = Some(
            serde_json::from_value(
                json!({"targets":{"a":{"via":["local"]},"b":{"via":["local"]}}}),
            )
            .unwrap(),
        );
        plan.targets = TargetSelector::Ids {
            ids: vec!["a".into(), "b".into()],
        };
        assert_eq!(
            execute(&plan, &ctx).unwrap().data["merge_mode"],
            "per_target"
        );
    }
    #[test]
    fn assertion_legacy_gap_and_comparison_honesty() {
        use clio_core::assertion::Source;
        use clio_fs::assertions::{Limits, Owner};
        let fixture = Fixture::new("legacy-assert");
        let ctx = fixture.context();
        let mut owner = Owner::open(&fixture.0, Limits::default()).unwrap();
        let legacy = fixture.0.join("logs/old");
        fs::create_dir_all(&legacy).unwrap();
        fs::write(
            legacy.join("active-00000000000000000001.jsonl"),
            "{\"received_unix_nano\":9007199254740994}\n",
        )
        .unwrap();
        let mut join = query(&json!({"op":"assertions","mode":"anti_join","left":"records"}));
        join.budget.max_rows = 10;
        let result = execute(&join, &ctx).unwrap();
        assert_eq!(result.data["unaddressable_count"], 1, "{result:?}");
        assert_eq!(result.data["missing"].as_array().unwrap().len(), 2);
        let input = |id: &str| json!({"assertion_id":id,"key":"ok","lineage_id":"one","target":{"type":"trace","trace_id":TRACE},"revision":"1","op":{"type":"set","value":{"type":"bool","value":true}}});
        owner
            .put("default", Source::Api, vec![input("one")])
            .unwrap();
        let cohort = json!({"time_range":join.range});
        let mut comparison = query(
            &json!({"op":"compare","baseline":cohort,"candidate":cohort,"assertion_keys":["ok"]}),
        );
        comparison.budget.max_rows = 10;
        let result = execute(&comparison, &ctx).unwrap();
        assert_eq!(
            result.data["baseline"]["assertions"]["ok"]["one"]["ratio"], 1.0,
            "{result:?}"
        );
        assert_eq!(result.data["assertion_deltas"]["ok"]["one"]["total"], 0);
        owner
            .put("default", Source::Api, vec![input("two")])
            .unwrap();
        let result = execute(&comparison, &ctx).unwrap();
        assert_eq!(result.data["comparable"], false);
        assert!(
            result.data["incomparable_reasons"]
                .as_array()
                .unwrap()
                .contains(&json!("assertion_conflict"))
        );
        let mut lookup = query(
            &json!({"op":"assertions","mode":"lookup","recorded_range":{"from_ns":"0","to_ns":u64::MAX.to_string()}}),
        );
        let page = execute(&lookup, &ctx).unwrap();
        if let OperationV1::Assertions(a) = &mut lookup.operation {
            a.cursor = page.next.unwrap().cursor;
        }
        drop(owner);
        let mut owner = Owner::open(
            &fixture.0,
            Limits {
                max_age_ns: 1,
                ..Limits::default()
            },
        )
        .unwrap();
        owner.compact().unwrap();
        assert_eq!(
            execute(&lookup, &ctx).unwrap_err().to_string(),
            "cursor_expired"
        );
        assert_eq!(
            execute(&join, &ctx).unwrap().data["anti_join_honesty"],
            "unverified"
        );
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
            let node = clio_fs::assertions::node_id(&fixture.0).unwrap();
            for (i, alias) in ["a", "b", "a", "b"].into_iter().enumerate() {
                let r = execute(&q, &ctx).unwrap();
                assert_eq!(r.data[name][0]["origin"]["node_id"], node, "{r:?}");
                if i < 3 {
                    advance(&mut q, &r);
                    assert_eq!(decode(&q).unwrap().unwrap().2, alias);
                }
            }
        }
    }
}
