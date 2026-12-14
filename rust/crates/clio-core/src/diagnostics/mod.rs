//! Shared normalization for OTLP logs and projected spans.
mod budget;
use crate::{Definition, LogRecord};
pub use budget::{Projection, project};
use regex::{Captures, Regex};
use serde_json::{Map, Value};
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
        r"(?:api|access|secret[._-]?access)[._-]?key|(?:access[._-]?)?token)(?:$|[. _-])"
    ))
    .unwrap()
});
static SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*|",
        r#"(?i)\bbearer\s+[^\s"',;]+|"#,
        r"(?:AKIA|ASIA|AIDA|AROA|ABIA|ACCA|AGPA|AIPA|ANPA|ANVA|ASCA)[A-Z0-9]{12,}|AIza[\w-]{30,}|",
        r"(?:cookie|authorization|locals|local[. _-]?(?:vars|variables|dump)|vars|",
        r#"(?:request|response)[. _-]?(?:body|payload|data))["']?\s*[:=].*|"#,
        r#"(?:[?&;][^\s=&#]*|\b(?:token|secret|password|api_key|signature|sig))=[^\s&#"']*|"#,
        r"\b(?:\d{1,3}\.){3}\d{1,3}\b"
    ))
    .unwrap()
});

#[must_use]
pub fn scrub_text(s: &str) -> String {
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
        std::borrow::Cow::Borrowed(clean.as_str())
    };
    SECRET.replace_all(&clean, "[REDACTED]").into_owned()
}

pub fn scrub_fields(fields: &mut Fields) {
    if fields
        .get("key")
        .or_else(|| fields.get("name"))
        .and_then(Value::as_str)
        .is_some_and(|k| SENSITIVE.is_match(k))
    {
        fields.remove("value");
    }
    fields.retain(|k, v| {
        if SENSITIVE.is_match(k) || SECRET.is_match(k) || (k.contains(':') && scrub_text(k) != *k) {
            return false;
        }
        if (k.eq_ignore_ascii_case("request") || k.eq_ignore_ascii_case("response"))
            && let Some(m) = v.as_object_mut()
        {
            m.retain(|key, _| !key.eq_ignore_ascii_case("body"));
        }
        scrub(v);
        true
    });
}

fn scrub(v: &mut Value) {
    match v {
        Value::Object(m) => scrub_fields(m),
        Value::Array(a) => a.iter_mut().for_each(scrub),
        Value::String(s) => {
            if s.trim_start().starts_with(['{', '['])
                && let Ok(mut nested) = serde_json::from_str::<Value>(s)
            {
                scrub(&mut nested);
                *s = nested.to_string();
            } else {
                *s = scrub_text(s);
            }
        }
        _ => (),
    }
}
pub fn scrub_definition(d: &mut Definition) {
    for m in [&mut d.resource, &mut d.scope].into_iter().flatten() {
        scrub_fields(m);
    }
    d.resource_schema_url = scrub_text(&d.resource_schema_url);
    d.scope_schema_url = scrub_text(&d.scope_schema_url);
}

fn scrub_record(r: &mut LogRecord) {
    scrub_fields(&mut r.attributes);
    if let Some(v) = &mut r.body {
        scrub(v);
    }
    for s in [&mut r.event_name, &mut r.severity_text]
        .into_iter()
        .flatten()
    {
        *s = scrub_text(s);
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
    let key = ["error.fingerprint", "clio.episode_key"]
        .into_iter()
        .map(|k| text(attrs, k).trim())
        .find(|v| !v.is_empty() && v.len() <= 256);
    let mut frames = attrs
        .get("clio.exception.frames")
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
            "clio.breadcrumbs":(0..50).collect::<Vec<_>>(),"http.route":"test"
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
        assert_eq!(a["clio.error.is_failure"], false);
        assert_eq!(a["clio.exception.frames"][23]["function"], 23);
        assert_eq!(a["clio.exception.frames"][24]["function"], 32);
        assert_eq!(a["exception.causes"], json!([1, 2, 3]));
        assert_eq!(a["clio.breadcrumbs"][0], 18);
        assert_eq!(a["clio.diagnostic"]["stack_truncated"], true);
        r.attributes
            .insert("exception.stacktrace".into(), "é\n".repeat(9000).into());
        project(&mut r, Signal::Log(17), Projection::Diagnostic, None, 2048);
        assert!(serde_json::to_vec(&r).unwrap().len() <= 2048);
        assert_eq!(r.attributes["clio.breadcrumbs"], json!([]));
        assert_eq!(r.attributes["http.route"], "test");
    }
}
