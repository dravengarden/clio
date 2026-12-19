//! Shared normalization for OTLP logs and projected spans.
mod budget;
mod scan;
use crate::{Definition, LogRecord};
pub use budget::{Projection, project};
use regex::{Captures, Regex};
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::sync::LazyLock;

type Fields = Map<String, Value>;

#[derive(Clone, Copy)]
pub enum Signal {
    Log(u8),
    Span(&'static str),
}
impl Signal {
    #[must_use]
    pub fn failure(self, attrs: &Fields) -> bool {
        match self {
            Self::Log(severity) => severity >= 17,
            Self::Span("error") => true,
            Self::Span("unset") => !text(attrs, "error.type").trim().is_empty(),
            Self::Span(_) => false,
        }
    }
}

fn text<'a>(attrs: &'a Fields, k: &str) -> &'a str {
    attrs.get(k).and_then(Value::as_str).unwrap_or_default()
}

static SENSITIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)(?:^|[. _-])(?:cookies?|set[._-]?cookie|(?:proxy[._-]?)?authorization|",
        r"locals|local[. _-]?(?:vars|variables|dump)|vars|",
        r"(?:request|response)[. _-]?(?:body|payload|data)|ip|password|secret|",
        r"(?:api|access|secret[._-]?access)[._-]?key|(?:access|refresh|id|auth|bearer|session|csrf|api|oauth)[._-]?token)(?:$|[. _-])|(?:^|[. _-])token$"
    ))
    .unwrap()
});
static SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*|",
        r#"(?i)\bbearer\s+[^\s"',;]+|"#,
        r"(?:AKIA|ASIA|AIDA|AROA|ABIA|ACCA|AGPA|AIPA|ANPA|ANVA|ASCA)[A-Z0-9]{12,}|AIza[\w-]{30,}|",
        r"(?:cookie|authorization|locals|local[. _-]?(?:vars|variables|dump)|",
        r#"(?:request|response)[. _-]?(?:body|payload|data))["']?\s*[:=].*|"#,
        r#"(?:[?&;][^\s=&#]*|\b(?:token|secret|password|api_key|signature|sig))=[^\s&#"']*|"#,
        r"\b(?:\d{1,3}\.){3}\d{1,3}\b"
    ))
    .unwrap()
});

/// For a small bounded table of short keys, where chosen collisions cost little.
#[derive(Default)]
struct KeyHasher(u64);
impl std::hash::Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0 ^ self.0 >> 32
    }
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.0 = (self.0.rotate_left(23) ^ u64::from_le_bytes(word))
                .wrapping_mul(0x9e37_79b9_7f4a_7c15);
        }
    }
}

/// What the rules say of an attribute name.
#[derive(Clone, Copy)]
struct Name {
    sensitive: bool,
    /// A rule depends on more than that and the value.
    special: bool,
}
impl Name {
    fn new(k: &str) -> Self {
        Self {
            sensitive: is_sensitive(k),
            special: budget::exception(k)
                || budget::reserved(k)
                || matches!(k, "key" | "name" | "error.type" | "otel.span"),
        }
    }
    fn of(k: &str) -> Self {
        use std::{cell::RefCell, collections::HashMap, hash::BuildHasherDefault};
        // Attribute keys repeat from record to record. Long keys are not worth
        // keeping, and a full table starts again.
        const MAX_KEYS: usize = 512;
        const MAX_KEY_BYTES: usize = 64;
        thread_local! {
            static KNOWN: RefCell<HashMap<Box<str>, Name, BuildHasherDefault<KeyHasher>>> =
                RefCell::default();
        }
        if k.len() > MAX_KEY_BYTES {
            return Self::new(k);
        }
        KNOWN.with_borrow_mut(|known| {
            if let Some(&answer) = known.get(k) {
                return answer;
            }
            if known.len() >= MAX_KEYS {
                known.clear();
            }
            let answer = Self::new(k);
            known.insert(k.into(), answer);
            answer
        })
    }
}
#[must_use]
pub(crate) fn sensitive(k: &str) -> bool {
    Name::of(k).sensitive
}
/// [`project`] for a log record that has not been copied. `false` if it needs
/// the record: for a failure or an exception, and for text that may be JSON.
/// The attributes are sorted by their names.
pub(crate) fn scrub_plain(log: &mut crate::PlainLog<'_>, edits: &mut Redaction) -> bool {
    let plain = |text: &mut Cow<'_, str>, edits: &mut Redaction| {
        if may_be_json(text) {
            return false;
        }
        if let Some(clean) = edits.changed(text) {
            *text = Cow::Owned(clean);
        }
        true
    };
    if log.severity_number.is_some_and(|n| n >= 17) {
        return false;
    }
    let mut possible = true;
    log.attributes.retain_mut(|(name, value)| {
        let rules = Name::of(name);
        possible = possible && !rules.special;
        if !possible {
            return true;
        }
        if rules.sensitive {
            edits.remove(name);
            return false;
        }
        if let crate::Scalar::Text(text) = value {
            possible = plain(text, edits);
        }
        true
    });
    possible
        && log.body.as_mut().is_none_or(|text| plain(text, edits))
        && plain(&mut log.event_name, edits)
        && plain(&mut log.severity_text, edits)
}
fn may_be_json(s: &str) -> bool {
    s.trim_start().starts_with(['{', '['])
}
fn body_holder(k: &str) -> bool {
    k.eq_ignore_ascii_case("request") || k.eq_ignore_ascii_case("response")
}
fn is_sensitive(k: &str) -> bool {
    SENSITIVE.is_match(k) || SECRET.is_match(k) || scrub_text(k) != k
}
#[must_use]
pub fn scrub_text(s: &str) -> String {
    scrubbed(s).into_owned()
}
fn scrubbed(s: &str) -> Cow<'_, str> {
    match scan::suspect(s) {
        scan::Suspect::Nothing => Cow::Borrowed(s),
        scan::Suspect::Ipv4 => scan::scrub_ipv4(s),
        scan::Suspect::Anything => Cow::Owned(scrub_every_rule(s)),
    }
}
/// Apply every rule in order. [`scan::suspect`] decides which text needs it, so
/// a new rule here also needs its necessary condition there.
fn scrub_every_rule(s: &str) -> String {
    // Only consider entire tokens. A parser alone accepts fragments of
    // namespaced identifiers such as the d:: in std::io.
    static IPV6: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)[a-f0-9:]*:[a-f0-9:]*:[a-f0-9:]*(?:\.\d+){0,3}").unwrap()
    });
    let clean = crate::redact_str(s);
    let clean = if clean.contains(':') {
        IPV6.replace_all(&clean, |c: &Captures<'_>| {
            let m = c.get(0).unwrap();
            let token = m.as_str();
            let identifier = |b: &u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b':');
            let bytes = clean.as_bytes();
            let embedded = bytes[..m.start()].last().is_some_and(identifier)
                || bytes.get(m.end()).is_some_and(identifier);
            // A::B, d:: and ::e are ambiguous. Require a digit, a
            // multi-character group, or three or more explicit groups.
            let address_like = token.bytes().any(|b| b.is_ascii_digit())
                || token.split(':').any(|group| group.len() > 1)
                || token.split(':').filter(|g| !g.is_empty()).count() >= 3;
            if !embedded && address_like && token.parse::<std::net::Ipv6Addr>().is_ok() {
                "[REDACTED]".to_owned()
            } else {
                token.to_owned()
            }
        })
    } else {
        Cow::Borrowed(clean.as_str())
    };
    SECRET.replace_all(&clean, "[REDACTED]").into_owned()
}

#[derive(Debug, Default, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Redaction {
    pub policy_version: u32,
    pub removed_keys: Vec<String>,
    pub removed_keys_overflow: u64,
    pub rewritten_values: u64,
}
impl Redaction {
    fn remove(&mut self, k: &str) {
        let name = if SECRET.is_match(k) || scrub_text(k) != k {
            "[redacted_key]"
        } else {
            k
        };
        if self.removed_keys.len() < 16
            && self.removed_keys.iter().map(String::len).sum::<usize>() + name.len() <= 512
        {
            self.removed_keys.push(name.into());
        } else {
            self.removed_keys_overflow += 1;
        }
    }
    fn rewrite(&mut self, s: &mut String) {
        if let Some(clean) = self.changed(s) {
            *s = clean;
        }
    }
    /// What has to replace `s`, which counts as rewritten then.
    fn changed(&mut self, s: &str) -> Option<String> {
        match scrubbed(s) {
            Cow::Owned(clean) if s != clean => {
                self.rewritten_values += 1;
                Some(clean)
            }
            _ => None,
        }
    }
}
pub fn scrub_fields(fields: &mut Fields) {
    clean_fields(fields, &mut Redaction::default());
}
fn clean_fields(fields: &mut Fields, edits: &mut Redaction) {
    if fields
        .get("key")
        .or_else(|| fields.get("name"))
        .and_then(Value::as_str)
        .is_some_and(sensitive)
        && fields.remove("value").is_some()
    {
        edits.remove("value");
    }
    // Most fields lose nothing but text. Removing costs more than all the rest.
    let mut special = None;
    for (k, v) in fields.iter_mut() {
        if sensitive(k) || body_holder(k) {
            special = Some(k.clone());
            break;
        }
        scrub(v, edits);
    }
    let Some(special) = special else {
        return;
    };
    fields.retain(|k, v| {
        if *k < special {
            return true;
        }
        if sensitive(k) {
            edits.remove(k);
            return false;
        }
        if body_holder(k)
            && let Some(m) = v.as_object_mut()
        {
            m.retain(|key, _| {
                if key.eq_ignore_ascii_case("body") {
                    edits.remove(key);
                    false
                } else {
                    true
                }
            });
        }
        scrub(v, edits);
        true
    });
}

pub(crate) fn scrub(v: &mut Value, edits: &mut Redaction) {
    match v {
        Value::Object(m) => clean_fields(m, edits),
        Value::Array(a) => a.iter_mut().for_each(|v| scrub(v, edits)),
        Value::String(s) => {
            if may_be_json(s)
                && let Ok(mut nested) = serde_json::from_str::<Value>(s)
            {
                let before = (
                    edits.rewritten_values,
                    edits.removed_keys.len(),
                    edits.removed_keys_overflow,
                );
                scrub(&mut nested, edits);
                if before
                    != (
                        edits.rewritten_values,
                        edits.removed_keys.len(),
                        edits.removed_keys_overflow,
                    )
                {
                    *s = nested.to_string();
                    edits.rewritten_values += 1;
                }
            } else {
                edits.rewrite(s);
            }
        }
        _ => (),
    }
}
pub fn scrub_definition(d: &mut Definition) -> Option<Box<Redaction>> {
    let mut edits = Redaction::default();
    for m in [&mut d.resource, &mut d.scope].into_iter().flatten() {
        clean_fields(m, &mut edits);
    }
    edits.rewrite(&mut d.resource_schema_url);
    edits.rewrite(&mut d.scope_schema_url);
    edits.finish()
}
impl Redaction {
    pub(crate) fn finish(mut self) -> Option<Box<Self>> {
        if self.rewritten_values == 0
            && self.removed_keys.is_empty()
            && self.removed_keys_overflow == 0
        {
            return None;
        }
        self.policy_version = 1;
        Some(Box::new(self))
    }
    pub fn attach(&self, r: &mut LogRecord) {
        let edits = r.redaction.get_or_insert_with(|| {
            Box::new(Self {
                policy_version: 1,
                ..Default::default()
            })
        });
        edits.rewritten_values = edits.rewritten_values.saturating_add(self.rewritten_values);
        edits.removed_keys_overflow = edits
            .removed_keys_overflow
            .saturating_add(self.removed_keys_overflow);
        for key in &self.removed_keys {
            edits.remove(key);
        }
        if let Some(meta) = r
            .attributes
            .get_mut("otel.span")
            .and_then(Value::as_object_mut)
        {
            meta.insert("redacted".into(), true.into());
        }
    }
}
pub fn scrub_record(r: &mut LogRecord) {
    let mut changes = Redaction::default();
    let edits = &mut changes;
    clean_fields(&mut r.attributes, edits);
    if let Some(v) = &mut r.body {
        scrub(v, edits);
    }
    for s in [&mut r.event_name, &mut r.severity_text]
        .into_iter()
        .flatten()
    {
        edits.rewrite(s);
    }
    if let Some(new) = changes.finish() {
        if r.redaction.is_some() {
            new.attach(r);
        } else {
            r.redaction = Some(new);
        }
    }
}

static TOKENS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
 r#"(?i)\b[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}\b|0x[\da-f]+|\b[\da-f]{8,}\b|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:e[+-]?\d+)?"#
).unwrap()
});
fn template(s: &str) -> String {
    let replaced = TOKENS.replace_all(s, |c: &Captures<'_>| {
        let t = &c[0];
        if t.starts_with(['\'', '"']) {
            "<str>"
        } else if t.len() == 36 && t.as_bytes()[8] == b'-' {
            "<uuid>"
        } else if t.starts_with("0x")
            || t.starts_with("0X")
            || (t.len() >= 8 && t.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            "<hex>"
        } else {
            "<num>"
        }
    });
    let mut out = String::new();
    for word in replaced.split_ascii_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
        if out.len() >= 256 {
            out.truncate(out.floor_char_boundary(256));
            break;
        }
    }
    out.truncate(out.trim_end().len());
    out
}

static FRAME_NOISE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i):\d+(?::\d+)?$|(?:\s*\+?\s*)0x[\da-f]+|[._-][a-f\d]{6,}\b|\?.*$").unwrap()
});
fn frame(f: &Value) -> Option<String> {
    let map = f.as_object()?;
    if !map.get("in_app").or_else(|| map.get("inApp"))?.as_bool()? {
        return None;
    }
    let path = ["module", "path", "filename", "file"]
        .iter()
        .map(|k| text(map, k))
        .find(|v| !v.is_empty())?;
    let path = FRAME_NOISE.replace_all(path, "").trim().to_lowercase();
    let function = FRAME_NOISE.replace_all(text(map, "function"), "");
    let fun = function.trim();
    if path.is_empty()
        || matches!(fun, "" | "?" | "<anonymous>" | "anonymous" | "<unknown>")
        || (path
            .rsplit_once('.')
            .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("js"))
            && fun.len() <= 2)
    {
        return None;
    }
    Some(format!("{path}:{fun}"))
}

pub type Sha256Digest = fn(&[u8]) -> [u8; 32];

/// The embedding collector supplies SHA-256 so the core stays independent of
/// native crypto backends. Empty frame slots are significant.
#[must_use]
pub fn group(
    service: &str,
    attrs: &Fields,
    operation: &str,
    message: &str,
    sha256: Sha256Digest,
) -> (String, &'static str) {
    let ty = ["exception.type", "error.type"]
        .into_iter()
        .map(|k| text(attrs, k))
        .find(|v| !v.is_empty())
        .unwrap_or_default();
    let key = ["error.fingerprint", "vela.episode_key"]
        .into_iter()
        .map(|k| text(attrs, k).trim())
        .find(|v| !v.is_empty() && v.len() <= 256);
    let mut frames = attrs
        .get("vela.exception.frames")
        .or_else(|| attrs.get("exception.frames"))
        .and_then(|v| v.get("frames").unwrap_or(v).as_array())
        .into_iter()
        .flatten()
        .filter_map(frame);
    let (input, confidence) = if let Some(k) = key {
        (["v1", "override", service, k].join("\0"), "override")
    } else if let Some(first) = frames.next() {
        (
            [
                "v1",
                "frames",
                service,
                ty,
                &first,
                &frames.next().unwrap_or_default(),
                &frames.next().unwrap_or_default(),
            ]
            .join("\0"),
            "high",
        )
    } else {
        let op = [
            "http.route",
            "url.template",
            "rpc.method",
            "db.operation.name",
            "operation.name",
            "span.name",
        ]
        .into_iter()
        .map(|k| text(attrs, k))
        .find(|v| !v.is_empty())
        .unwrap_or(operation);
        let msg = attrs
            .get("exception.message")
            .and_then(Value::as_str)
            .unwrap_or(message);
        (
            ["v1", "fallback", service, ty, &template(op), &template(msg)].join("\0"),
            "low",
        )
    };
    let prefix = u64::from_be_bytes(sha256(input.as_bytes())[..8].try_into().unwrap());
    (format!("v1:{prefix:016x}"), confidence)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn scrub_preserves_symbols_and_redacts_addresses_and_jwts() {
        for symbol in [
            "std::io::Error",
            "std::bad_alloc",
            "ActiveRecord::RecordNotFound",
            "core::fmt::write",
            "A::B",
            "d::",
            "::e",
            "e::f",
            "keyJson",
            "surveyJS",
            "eyjhbGciOiJIUzI1NiJ9.payload.sig",
            "eyJnotatoken",
            "keyJhbGciOiJIUzI1NiJ9.payload.sig",
        ] {
            assert_eq!(scrub_text(symbol), symbol);
        }
        for address in [
            "192.0.2.10",
            "2001:db8::1",
            "::1",
            "fe80::1ff:fe23:4567:890a",
            "2001:db8:0:1:2:3:4:5",
            "::ffff:192.0.2.10",
        ] {
            assert_eq!(
                scrub_text(&format!("peer={address}, [{address}]")),
                "peer=[REDACTED], [[REDACTED]]"
            );
        }
        assert_eq!(
            scrub_text("JWT eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig"),
            "JWT [REDACTED]"
        );
        assert_eq!(
            scrub_text("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0."),
            "[REDACTED]"
        );
    }

    #[test]
    fn service_slugs_keep_legacy_redaction_rules() {
        for name in ["surveyjs", "keyjson", "192.0.2.10"] {
            assert_eq!(crate::sanitize_service_slug(name), name);
        }
        assert!(crate::sanitize_service_slug("Bearer example_token").starts_with("_enc-redacted-"));
    }

    #[test]
    fn failure_precedence_and_recursive_scrubbing() {
        let mut attrs = json!({
            "error.type":"Timeout","exception.type":"Fault",
            "http.request.header.proxy-authorization":"leak",
            "nested":[{"response":{"body":"leak"},"locals":{"x":"leak"},"set-cookie":"leak"}],
            "url":"https://example.org/?password=leak",
            "stack":"Bearer leak 192.0.2.10 2001:db8::1 eyJhbGciOiJIUzI1NiJ9.leak.sig AKIA0000000000000000"
        })
        .as_object()
        .unwrap()
        .clone();
        for (signal, expected) in [
            (Signal::Log(17), true),
            (Signal::Log(16), false),
            (Signal::Span("error"), true),
            (Signal::Span("ok"), false),
            (Signal::Span("unset"), true),
        ] {
            assert_eq!(signal.failure(&attrs), expected);
        }
        attrs.remove("error.type");
        assert!(!Signal::Span("unset").failure(&attrs));
        scrub_fields(&mut attrs);
        let out = serde_json::to_string(&attrs).unwrap();
        for secret in ["leak", "192.0", "2001:", "AKIA", "eyJ"] {
            assert!(!out.contains(secret), "{out}");
        }
    }
    #[test]
    fn exception_log_limits_and_truncation_order() {
        let frames = (0..40).map(|i| json!({"function":i})).collect::<Vec<_>>();
        let attributes = json!({
            "exception.type":"Fault",
            "exception.frames":frames,"exception.causes":[1,2,3,4],
            "vela.breadcrumbs":(0..50).collect::<Vec<_>>(),"http.route":"test"
        })
        .as_object()
        .unwrap()
        .clone();
        let mut r = LogRecord {
            severity_number: Some(16),
            attributes,
            ..Default::default()
        };
        project(&mut r, Signal::Log(16), Projection::Diagnostic, None, 16384);
        let a = &r.attributes;
        assert_eq!(a["vela.error.is_failure"], false);
        assert_eq!(a["vela.exception.frames"][23]["function"], 23);
        assert_eq!(a["vela.exception.frames"][24]["function"], 32);
        assert_eq!(a["exception.causes"], json!([1, 2, 3]));
        assert_eq!(a["vela.breadcrumbs"][0], 18);
        assert_eq!(a["vela.diagnostic"]["stack_truncated"], true);
        r.attributes
            .insert("exception.stacktrace".into(), "é\n".repeat(9000).into());
        project(&mut r, Signal::Log(17), Projection::Diagnostic, None, 2048);
        assert!(serde_json::to_vec(&r).unwrap().len() <= 2048);
        assert_eq!(r.attributes["vela.breadcrumbs"], json!([]));
        assert_eq!(r.attributes["http.route"], "test");
    }
}

#[test]
fn gen_ai_openinference_golden() {
    let raw = r#"{ "z":1, "a":"const vars = 42" }"#;
    let mut rec = LogRecord {
        body: Some(Value::from(raw)),
        ..Default::default()
    };
    for k in [
        "gen_ai.token.type",
        "gen_ai.usage.input_tokens",
        "llm.token_count.total",
        "usage.tokens",
    ] {
        rec.attributes.insert(k.into(), 1.into());
    }
    scrub_record(&mut rec);
    assert_eq!(rec.body, Some(raw.into()));
    assert_eq!(rec.attributes.len(), 4);
    assert!(rec.redaction.is_none());
    for i in 0..22 {
        rec.attributes
            .insert(format!("Bearer private{i}"), 1.into());
    }
    rec.attributes.insert("access_token".into(), 1.into());
    scrub_record(&mut rec);
    let edits = rec.redaction.unwrap();
    assert_eq!(edits.removed_keys.len(), 16);
    assert_eq!(edits.removed_keys_overflow, 7);
    assert!(!format!("{edits:?}").contains("private"));
}

#[test]
fn retired_clio_episode_key_is_a_plain_attribute() {
    let sha = |bytes: &[u8]| -> [u8; 32] {
        use sha2::{Digest, Sha256};
        Sha256::digest(bytes).into()
    };
    let mut vela_attrs = Fields::new();
    vela_attrs.insert("vela.episode_key".into(), Value::from("ep-1"));
    let mut clio_attrs = Fields::new();
    clio_attrs.insert("clio.episode_key".into(), Value::from("ep-1"));
    assert_ne!(
        group("svc", &vela_attrs, "", "", sha),
        group("svc", &clio_attrs, "", "", sha)
    );
}
