use super::{
    Definition, Fields, LogRecord, Sha256Digest, Signal, Value, group, scrub_record, text,
};
use serde_json::json;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Projection {
    Summary,
    Diagnostic,
    Full,
}
impl From<bool> for Projection {
    fn from(summary: bool) -> Self {
        if summary { Self::Summary } else { Self::Full }
    }
}

fn size(v: &impl serde::Serialize) -> usize {
    serde_json::to_vec(v).map_or(usize::MAX, |b| b.len())
}

fn priority(k: &str) -> u8 {
    match k {
        "error.type" => 0,
        k if exception(k) => 1,
        "http.request.method" => 2,
        "http.route" => 3,
        "http.response.status_code" => 4,
        "rpc.service" => 5,
        "rpc.method" => 6,
        "db.system.name" => 7,
        "db.system" => 8,
        "db.operation.name" => 9,
        "server.address" => 10,
        "url.template" => 11,
        k if k.starts_with("code.") => 12,
        _ => 13,
    }
}

#[derive(Default)]
struct Drops {
    attrs: bool,
    stack: bool,
    count: u64,
}
impl Drops {
    fn attributes(&mut self, n: usize) {
        self.attrs |= n > 0;
        self.count += n as u64;
    }
    fn stack(&mut self, n: usize) {
        self.stack |= n > 0;
        self.count += n as u64;
    }
    fn mark(&self, m: &mut Fields) {
        m.insert("attrs_truncated".into(), self.attrs.into());
        m.insert("stack_truncated".into(), self.stack.into());
        m.insert("dropped_count".into(), self.count.into());
    }
}

fn select(input: Fields, d: &mut Drops) -> Fields {
    let mut sorted: Vec<_> = input.into_iter().collect();
    sorted.sort_by_key(|(k, _)| priority(k));
    let mut attrs = Fields::new();
    let mut bytes = 2;
    for (k, v) in sorted {
        if attrs.len() < 16 {
            let cost = size(&k) + size(&v) + 1 + usize::from(!attrs.is_empty());
            if bytes + cost <= 2048 {
                attrs.insert(k, v);
                bytes += cost;
                continue;
            }
        }
        d.attributes(1);
    }
    attrs
}

// Truncate on UTF-8 boundaries, measuring escaped JSON bytes, including quotes.
fn clip(v: &mut Value, max: usize) -> bool {
    if size(v) <= max {
        return false;
    }
    if let Value::String(s) = v {
        s.truncate(s.floor_char_boundary(max.saturating_sub(2)));
        let mut lo = 0;
        let mut hi = s.len() + 1;
        while hi - lo > 1 {
            let mid = usize::midpoint(lo, hi);
            if size(&&s[..s.floor_char_boundary(mid)]) <= max {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        s.truncate(s.floor_char_boundary(lo));
    } else {
        *v = Value::Null;
    }
    true
}

fn exception(k: &str) -> bool {
    k.starts_with("exception.")
        || k.starts_with("vela.exception.")
        || k.starts_with("clio.exception.")
}
fn bound_evidence(m: &mut Fields, depth: u8, d: &mut Drops) {
    m.retain(|k, v| {
        match k.as_str() {
            "vela.exception.frames" | "clio.exception.frames" | "exception.frames" | "frames" => {
                let inner = if v.get("frames").is_some() {
                    &mut v["frames"]
                } else {
                    v
                };
                if let Some(a) = inner.as_array_mut() {
                    if a.len() > 32 {
                        d.stack(a.len() - 32);
                        a.drain(24..a.len() - 8);
                    }
                    for f in a {
                        if let Some(obj) = f.as_object_mut() {
                            obj.retain(|key, _| {
                                matches!(
                                    key.as_str(),
                                    "module"
                                        | "path"
                                        | "filename"
                                        | "file"
                                        | "function"
                                        | "in_app"
                                        | "inApp"
                                        | "line"
                                        | "column"
                                        | "lineno"
                                        | "colno"
                                )
                            });
                        }
                    }
                } else {
                    d.stack(1);
                    return false;
                }
            }
            "vela.exception.cause_depth"
            | "clio.exception.cause_depth"
            | "exception.cause_depth" => {
                if v.as_u64().unwrap_or(4) > 3 {
                    d.stack(1);
                    *v = json!(3);
                }
            }
            "cause"
            | "causes"
            | "exception.cause"
            | "exception.causes"
            | "vela.exception.cause"
            | "vela.exception.causes"
            | "clio.exception.cause"
            | "clio.exception.causes" => {
                if depth >= 3 {
                    d.stack(1);
                    return false;
                }
                if let Some(a) = v.as_array_mut() {
                    let n = usize::from(3 - depth);
                    d.stack(a.len().saturating_sub(n));
                    a.truncate(n);
                    for (i, c) in a.iter_mut().enumerate() {
                        if let Some(o) = c.as_object_mut() {
                            bound_evidence(o, depth + 1 + i as u8, d);
                        }
                    }
                } else if let Some(o) = v.as_object_mut() {
                    bound_evidence(o, depth + 1, d);
                }
            }
            _ => {}
        }
        true
    });
}

// Shrink structured stacks from the middle first, keeping the first 3/4
// and last 1/4. Iteration is bounded by the initial frame limit.
fn fit_evidence(m: &mut Fields, max: usize, d: &mut Drops) {
    bound_evidence(m, 0, d);
    for k in [
        "exception.stacktrace",
        "exception.message",
        "exception.type",
    ] {
        if let Some(v) = m.get_mut(k)
            && clip(
                v,
                if k == "exception.stacktrace" {
                    8192
                } else {
                    max.min(2048)
                },
            )
        {
            d.stack(1);
        }
    }
    let mut bytes = size(m);
    for key in [
        "vela.exception.frames",
        "clio.exception.frames",
        "exception.frames",
    ] {
        if let Some(v) = m.get_mut(key) {
            let inner = if v.get("frames").is_some() {
                &mut v["frames"]
            } else {
                v
            };
            if let Some(a) = inner.as_array_mut() {
                while bytes > max && !a.is_empty() {
                    let removed = a.remove((a.len() - 1) * 3 / 4);
                    bytes = bytes.saturating_sub(size(&removed) + usize::from(!a.is_empty()));
                    d.stack(1);
                }
            }
        }
    }
    for k in [
        "exception.stacktrace",
        "exception.message",
        "exception.type",
    ] {
        if bytes > max
            && let Some(v) = m.get_mut(k)
        {
            let old = size(v);
            clip(v, old.saturating_sub(bytes - max));
            bytes = bytes - old + size(v);
            d.stack(1);
        }
    }
    if bytes > max {
        m.retain(|k, v| {
            if bytes <= max || matches!(k.as_str(), "exception.type" | "exception.message") {
                return true;
            }
            bytes = bytes.saturating_sub(size(&k) + size(v) + 2);
            d.stack(1);
            false
        });
    }
}

fn breadcrumbs(v: Value, d: &mut Drops) -> Vec<Value> {
    let Value::Array(mut a) = v else {
        d.count += 1;
        return vec![];
    };
    let mut bytes = 2;
    let mut n = 0;
    for v in a.iter().rev().take(32) {
        bytes += size(v) + usize::from(n > 0);
        if bytes > 3072 {
            break;
        }
        n += 1;
    }
    d.count += (a.len() - n) as u64;
    a.split_off(a.len() - n)
}

const RELEASE: [&str; 5] = [
    "service.version",
    "vcs.ref.head.revision",
    "deployment.environment.name",
    "build.id",
    "debug.id",
];

/// Project after decoding and before writer admission. The service definition
/// and SHA-256 provider are available at the collector boundary.
pub fn project(
    r: &mut LogRecord,
    signal: Signal,
    tier: Projection,
    context: Option<(&Definition, Sha256Digest)>,
    limit: usize,
) {
    let span = matches!(signal, Signal::Span(_));
    let failure = signal.failure(&r.attributes);
    scrub_record(r);
    let mut attrs = std::mem::take(&mut r.attributes);
    let reserved = |k: &str| k.starts_with("vela.error.") || k.starts_with("clio.error.");
    let (mut any_reserved, mut any_exception) = (false, false);
    for k in attrs.keys() {
        any_reserved |= reserved(k);
        any_exception |= exception(k);
    }
    if any_reserved {
        attrs.retain(|k, _| !reserved(k));
    }
    let mut meta = if span && let Some(Value::Object(m)) = attrs.remove("otel.span") {
        m
    } else {
        Fields::new()
    };
    let mut events = match meta.remove("events") {
        Some(Value::Array(a)) => a,
        _ => vec![],
    };
    let event = events.iter().find(|e| e["name"] == "exception");
    let has_exception =
        event.is_some() || any_exception || !text(&attrs, "error.type").trim().is_empty();
    let evidence = failure || has_exception;
    if !span && !evidence {
        r.attributes = attrs;
        return;
    }
    if let Some(m) = event.and_then(|e| e["attributes"].as_object()) {
        for (k, v) in m {
            if exception(k)
                || matches!(
                    k.as_str(),
                    "error.fingerprint"
                        | "vela.episode_key"
                        | "clio.episode_key"
                        | "vela.breadcrumbs"
                        | "clio.breadcrumbs"
                        | "breadcrumbs"
                )
            {
                attrs.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }
    if let Some(frames) = attrs.remove("exception.frames") {
        if tier == Projection::Full {
            attrs.insert("exception.frames".into(), frames.clone());
        }
        attrs.entry("vela.exception.frames").or_insert(frames);
    }
    if attrs.contains_key("vela.exception.frames") {
        attrs.insert("vela.exception.frames_version".into(), 1.into());
    }
    if let Some(depth) = attrs.remove("exception.cause_depth") {
        if tier == Projection::Full {
            attrs.insert("exception.cause_depth".into(), depth.clone());
        }
        attrs.entry("vela.exception.cause_depth").or_insert(depth);
    }
    if !attrs.contains_key("vela.exception.cause_depth") {
        for key in [
            "exception.causes",
            "vela.exception.causes",
            "exception.cause",
            "vela.exception.cause",
        ] {
            if let Some(v) = attrs.get(key) {
                let mut node = Some(v);
                let mut depth = 0;
                while let Some(c) = node {
                    depth += c.as_array().map_or(1, Vec::len);
                    node = c.get("cause").or_else(|| c.get("exception.cause"));
                }
                attrs.insert("vela.exception.cause_depth".into(), depth.into());
                break;
            }
        }
    }
    let mut canonical = Fields::new();
    if evidence {
        canonical.insert("vela.error.is_failure".into(), failure.into());
        if let Some((def, hash)) = context {
            let body = r.body.as_ref().and_then(Value::as_str).unwrap_or_default();
            let (id, confidence) = group(
                def.service_name().unwrap_or_default(),
                &attrs,
                if span { body } else { "" },
                if span {
                    text(&meta, "status_message")
                } else {
                    body
                },
                hash,
            );
            canonical.insert("vela.error.group".into(), id.into());
            canonical.insert("vela.error.group_version".into(), "v1".into());
            canonical.insert("vela.error.group_confidence".into(), confidence.into());
            for k in RELEASE {
                if let Some(v) = def
                    .resource
                    .as_ref()
                    .and_then(|m| m.get("attributes"))
                    .and_then(|v| v.get(k))
                    && v.as_str().is_some_and(|s| s.len() <= 2048)
                {
                    attrs.entry(k).or_insert_with(|| v.clone());
                }
            }
        }
    }
    // Severity alone qualifies logs for grouping, never for trace budgets.
    if !span && !has_exception {
        attrs.extend(canonical);
        r.attributes = attrs;
        return;
    }
    if span {
        meta.insert(
            "projection".into(),
            match tier {
                Projection::Summary => "summary",
                Projection::Diagnostic => "diagnostic",
                Projection::Full => "full",
            }
            .into(),
        );
    }
    if r.redaction.is_some() {
        meta.insert("redacted".into(), true.into());
    }
    let mut d = Drops::default();
    d.attributes(r.dropped_attributes_count as usize);
    for key in ["dropped_events_count", "dropped_links_count"] {
        d.count += meta.get(key).and_then(Value::as_u64).unwrap_or_default();
    }
    if tier == Projection::Full {
        if !events.is_empty() {
            meta.insert("events".into(), events.into());
        }

        d.mark(&mut meta);
        r.attributes = attrs;
    } else if tier == Projection::Summary {
        r.attributes = select(attrs, &mut d);
        d.mark(&mut meta);
    } else {
        let alias = attrs.remove("breadcrumbs");
        let crumbs = attrs
            .remove("vela.breadcrumbs")
            .or(alias)
            .map(|v| breadcrumbs(v, &mut d))
            .unwrap_or_default();
        let mut ex = Fields::new();
        attrs.retain(|k, v| {
            if exception(k) {
                ex.insert(k.clone(), v.take());
                false
            } else {
                true
            }
        });
        let before = events.len();
        events.retain(|v| v["name"] == "exception");
        events.truncate(2);
        d.count += (before - events.len()) as u64;
        // Charge both the raw event copies and the unified fields to one block.
        let mut remaining = 10240;
        for e in &mut events {
            if let Some(m) = e["attributes"].as_object_mut() {
                let before = m.len();
                m.retain(|k, _| exception(k));
                d.attributes(before - m.len());
                fit_evidence(m, remaining.min(1024), &mut d);
            }
            remaining = remaining.saturating_sub(size(e) + 2);
        }
        fit_evidence(&mut ex, remaining.saturating_sub(16), &mut d);
        r.attributes = select(attrs, &mut d);
        // Measure the canonical metadata separately from the exception
        // block. Reserve space for growth in the final drop counter.
        d.mark(&mut meta);
        // The span body holds its operation name. A log body is governed by
        // the writer record limit, independent of the diagnostic payload.
        let log_body = if span { None } else { r.body.take() };
        let mut status = meta.remove("status_message");
        let mut room = 1024usize.saturating_sub(size(&meta) + size(&canonical) + 48);
        let status_budget = room.saturating_sub(r.body.as_ref().map_or(0, |v| size(v).min(128)));
        for (v, budget) in [(status.as_mut(), status_budget), (r.body.as_mut(), room)] {
            let Some(v) = v else {
                continue;
            };
            if clip(v, room.min(budget)) {
                d.count += 1;
            }
            room = room.saturating_sub(size(v));
        }
        if let Some(v) = status {
            meta.insert("status_message".into(), v);
        }
        if !span {
            for s in [&mut r.event_name, &mut r.severity_text]
                .into_iter()
                .flatten()
            {
                let mut v = Value::String(std::mem::take(s));
                if clip(&mut v, 96.min(room)) {
                    d.count += 1;
                }
                room = room.saturating_sub(size(&v));
                v.as_str().unwrap_or_default().clone_into(s);
            }
        }
        if !events.is_empty() {
            meta.insert("events".into(), events.into());
        }
        let mut keys: Vec<_> = r.attributes.keys().cloned().collect();
        keys.sort_by_key(|k| priority(k));
        r.attributes.extend(ex);
        r.attributes.extend(canonical);
        if !crumbs.is_empty() {
            r.attributes
                .insert("vela.breadcrumbs".into(), crumbs.into());
        }
        loop {
            d.mark(&mut meta);
            let key = if span { "otel.span" } else { "vela.diagnostic" };
            r.attributes
                .insert(key.into(), Value::Object(std::mem::take(&mut meta)));
            let total = size(r);
            if total <= limit.min(16384) {
                break;
            }
            let Some(Value::Object(m)) = r.attributes.remove(key) else {
                unreachable!()
            };
            meta = m;
            if let Some(a) = r
                .attributes
                .get_mut("vela.breadcrumbs")
                .and_then(Value::as_array_mut)
                && !a.is_empty()
            {
                a.remove(0);
                d.count += 1;
                continue;
            }
            if let Some(v) = r.attributes.get_mut("vela.exception.frames") {
                let inner = if v.get("frames").is_some() {
                    &mut v["frames"]
                } else {
                    v
                };
                if let Some(a) = inner.as_array_mut()
                    && !a.is_empty()
                {
                    a.remove((a.len() - 1) * 3 / 4);
                    d.stack(1);
                    continue;
                }
            }
            if let Some(Value::String(s)) = r.attributes.get_mut("exception.stacktrace")
                && !s.is_empty()
            {
                let mut stack = Value::String(std::mem::take(s));
                let budget = size(&stack).saturating_sub(total - limit.min(16384));
                clip(&mut stack, budget);
                stack.as_str().unwrap_or_default().clone_into(s);
                d.stack(1);
                continue;
            }
            if let Some(k) = keys.pop() {
                r.attributes.remove(&k);
                d.attributes(1);
                continue;
            }
            if let Some(a) = meta.get_mut("events").and_then(Value::as_array_mut)
                && a.pop().is_some()
            {
                d.stack(1);
                continue;
            }
            if let Some(k) = r.attributes.keys().rev().find(|k| exception(k)).cloned() {
                r.attributes.remove(&k);
                d.stack(1);
                continue;
            }
            d.mark(&mut meta);
            r.attributes.insert(key.into(), meta.into());
            break;
        }
        if !span {
            r.body = log_body;
        }
        return;
    }
    r.attributes.extend(canonical);
    if span {
        r.attributes.insert("otel.span".into(), meta.into());
    }
}
