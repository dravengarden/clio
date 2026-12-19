//! Read-only NDJSON file source (`vela query --file`, sources kind `ndjson_file`).
//!
//! Each line may be a Vela line (legacy row, `record`, or a `vela_def`
//! definition, so store files read correctly), an OTLP/JSON logs request (as
//! written by the Collector file exporter), or any JSON object whose time,
//! level, message, service, and code fields are found through a [`FieldMap`]
//! (with common defaults such as `ts`, `timestamp`, `level`, `message`).
//! `.zst` files are decompressed on the fly, and `.col` segments are read as their
//! lines. Lines over 16 MiB are skipped and
//! reported. Nothing is written.

use crate::SourceError;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use vela_core::{LineDecoder, QuerySpec, Row, Severity, classify, parse_rfc3339_ms};

const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Next line without its newline: `Ok(None)` at end of input,
/// `Ok(Some(None))` for a line over [`MAX_LINE_BYTES`] (skipped without being
/// buffered whole).
#[allow(clippy::option_option)]
fn read_bounded_line(reader: &mut impl BufRead) -> std::io::Result<Option<Option<Vec<u8>>>> {
    let mut line = Vec::new();
    let limit = MAX_LINE_BYTES as u64 + 1;
    if reader.by_ref().take(limit).read_until(b'\n', &mut line)? == 0 {
        return Ok(None);
    }
    if line.len() as u64 >= limit && line.last() != Some(&b'\n') {
        loop {
            let (done, used) = {
                let buf = reader.fill_buf()?;
                if buf.is_empty() {
                    break;
                }
                match buf.iter().position(|&b| b == b'\n') {
                    Some(i) => (true, i + 1),
                    None => (false, buf.len()),
                }
            };
            reader.consume(used);
            if done {
                break;
            }
        }
        return Ok(Some(None));
    }
    Ok(Some(Some(line)))
}

/// Which JSON keys hold the record's core fields. Unset entries use defaults.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldMap {
    #[serde(default)]
    pub time: Option<String>,
    #[serde(default)]
    pub level: Option<String>,
    #[serde(default)]
    pub msg: Option<String>,
    #[serde(default)]
    pub service: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
}

impl FieldMap {
    /// Parse `time=ts,level=lvl,msg=message,service=app,code=err`.
    pub fn parse(spec: &str) -> Result<Self, SourceError> {
        let mut map = Self::default();
        for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (k, v) = part
                .split_once('=')
                .ok_or_else(|| SourceError::Unavailable(format!("invalid --map entry `{part}`")))?;
            let slot = match k.trim() {
                "time" | "ts" => &mut map.time,
                "level" | "severity" => &mut map.level,
                "msg" | "message" | "body" => &mut map.msg,
                "service" => &mut map.service,
                "code" => &mut map.code,
                other => {
                    return Err(SourceError::Unavailable(format!(
                        "unknown --map field `{other}`"
                    )));
                }
            };
            *slot = Some(v.trim().to_owned());
        }
        Ok(map)
    }
}

const TIME_KEYS: &[&str] = &[
    "ts_ms",
    "time_unix_nano",
    "observed_time_unix_nano",
    "ts",
    "time",
    "timestamp",
    "@timestamp",
    "t",
];
const LEVEL_KEYS: &[&str] = &[
    "level",
    "severity_number",
    "severity",
    "lvl",
    "severity_text",
];
const MSG_KEYS: &[&str] = &["msg", "message", "body", "MESSAGE"];
const SERVICE_KEYS: &[&str] = &["service", "service.name", "app", "logger", "_SYSTEMD_UNIT"];
const CODE_KEYS: &[&str] = &["code", "error_code", "event_name"];

pub struct NdjsonFileSource {
    name: String,
    paths: Vec<PathBuf>,
    map: FieldMap,
}

impl NdjsonFileSource {
    #[must_use]
    pub fn new(name: impl Into<String>, paths: Vec<PathBuf>, map: FieldMap) -> Self {
        Self {
            name: name.into(),
            paths,
            map,
        }
    }

    pub(crate) fn is_accessible(&self) -> bool {
        self.paths.iter().any(|p| std::fs::metadata(p).is_ok())
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Records, truncation, and whether some lines could not be parsed.
    pub fn query_ex(&self, spec: &QuerySpec) -> Result<(Vec<Row>, bool, bool), SourceError> {
        self.query_ex_with_discard(spec)
            .map(|(rows, trunc, inc, _)| (rows, trunc, inc))
    }

    /// Records, truncation, incompleteness, and max timestamp of any discarded matching row (R10#27).
    pub fn query_ex_with_discard(
        &self,
        spec: &QuerySpec,
    ) -> Result<(Vec<Row>, bool, bool, Option<u64>), SourceError> {
        let limit = if spec.limit == 0 { 200 } else { spec.limit };
        let max_bytes = if spec.max_bytes == 0 {
            256 * 1024
        } else {
            spec.max_bytes
        };
        let mut out: Vec<Row> = Vec::new();
        let mut truncated = false;
        let mut discarded_max_ts: Option<u64> = None;
        let mut bad_lines = 0_usize;
        let mut failed_paths: Vec<String> = Vec::new();
        let mut decoders_unresolved = 0_usize;
        for path in &self.paths {
            let opened = File::open(path).and_then(|file| -> std::io::Result<Box<dyn Read>> {
                if path.extension().is_some_and(|e| e == "col") {
                    vela_fs::read_columnar_segment(path)
                } else if path.extension().is_some_and(|e| e == "zst") {
                    Ok(Box::new(zstd::stream::read::Decoder::new(file)?))
                } else {
                    Ok(Box::new(file))
                }
            });
            let reader = match opened {
                Ok(reader) => reader,
                Err(e) => {
                    failed_paths.push(format!("{}: {e}", path.display()));
                    continue;
                }
            };
            let mut reader = BufReader::new(reader);
            let mut decoder = LineDecoder::default();
            let mut read_any = false;
            loop {
                let line = match read_bounded_line(&mut reader) {
                    Ok(None) => break,
                    Ok(Some(Some(line))) => line,
                    Ok(Some(None)) => {
                        bad_lines += 1;
                        continue;
                    }
                    Err(e) => {
                        if read_any {
                            bad_lines += 1;
                        } else {
                            failed_paths.push(format!("{}: {e}", path.display()));
                        }
                        break;
                    }
                };
                read_any = true;
                let Ok(line) = std::str::from_utf8(&line) else {
                    bad_lines += 1;
                    continue;
                };
                let line = line.trim_end_matches(['\r', '\n']);
                if line.trim().is_empty() {
                    continue;
                }
                let Some(recs) = self.parse_line(line, &mut decoder, &mut bad_lines) else {
                    bad_lines += 1;
                    continue;
                };
                out.extend(recs.into_iter().filter(|r| spec.matches(r)));
                if out.len() >= limit.saturating_mul(2).max(1024) {
                    out.sort_by_key(|r| r.ts_ms);
                    let cut = out.len() - limit;
                    if let Some(last_dropped) = out[..cut].last() {
                        discarded_max_ts = Some(
                            discarded_max_ts
                                .map_or(last_dropped.ts_ms, |c| c.max(last_dropped.ts_ms)),
                        );
                    }
                    out.drain(..cut);
                    truncated = true;
                }
            }
            decoders_unresolved += decoder.unresolved();
        }
        out.sort_by_key(|r| r.ts_ms);
        let mut used = 0_usize;
        let mut keep_from = out.len();
        while keep_from > 0 {
            let est = serde_json::to_vec(&out[keep_from - 1]).map_or(0, |b| b.len()) + 2;
            if out.len() - keep_from >= limit || used.saturating_add(est) > max_bytes {
                truncated = true;
                break;
            }
            used += est;
            keep_from -= 1;
        }
        if keep_from > 0
            && let Some(last_dropped) = out[..keep_from].last()
        {
            discarded_max_ts =
                Some(discarded_max_ts.map_or(last_dropped.ts_ms, |c| c.max(last_dropped.ts_ms)));
        }
        if failed_paths.len() == self.paths.len() && !self.paths.is_empty() {
            return Err(SourceError::Unavailable(format!(
                "cannot open {}",
                failed_paths.join("; ")
            )));
        }
        let incomplete = bad_lines > 0 || !failed_paths.is_empty() || decoders_unresolved > 0;
        Ok((
            out.split_off(keep_from),
            truncated,
            incomplete,
            discarded_max_ts,
        ))
    }

    /// Records of one line: Vela lines (legacy rows, `record`, definitions) through
    /// the file's decoder, an OTLP/JSON logs request, or a foreign JSON object
    /// through the field map. `None` marks a bad line; definitions yield none.
    fn parse_line(
        &self,
        line: &str,
        decoder: &mut LineDecoder,
        rejected: &mut usize,
    ) -> Option<Vec<Row>> {
        let line = line.trim_start();
        if line.contains("\"resourceLogs\"") || line.contains("\"resource_logs\"") {
            match vela_otlp::decode_request(line, 0) {
                Ok(request) => {
                    // Records the decoder rejected make the read incomplete.
                    *rejected += usize::try_from(request.rejected).unwrap_or(usize::MAX);
                    return Some(
                        request
                            .records
                            .iter()
                            .map(|(def, rec)| rec.to_row(Some(def)))
                            .collect(),
                    );
                }
                // No top-level `resourceLogs`: an ordinary row mentioning it.
                Err(vela_otlp::DecodeError::NotLogs) => {}
                Err(_) => return None,
            }
        }
        if let Some(kind) = classify(line)
            && !matches!(kind, vela_core::Line::UnknownKind)
        {
            return Some(decoder.accept(kind).into_iter().collect());
        }
        self.parse_foreign(line).map(|r| vec![r])
    }

    fn parse_foreign(&self, line: &str) -> Option<Row> {
        let Value::Object(mut obj) = serde_json::from_str::<Value>(line).ok()? else {
            return None;
        };
        // Explicitly mapped keys are claimed first, so a default lookup for one
        // field never consumes a key the user assigned to another.
        let m = &self.map;
        let mut time = take_explicit(&mut obj, m.time.as_deref());
        let mut level = take_explicit(&mut obj, m.level.as_deref());
        let mut msg = take_explicit(&mut obj, m.msg.as_deref());
        let mut service = take_explicit(&mut obj, m.service.as_deref());
        let mut code = take_explicit(&mut obj, m.code.as_deref());
        if m.time.is_none() {
            time = take_default(&mut obj, TIME_KEYS);
        }
        if m.level.is_none() {
            level = take_default(&mut obj, LEVEL_KEYS);
        }
        if m.msg.is_none() {
            msg = take_default(&mut obj, MSG_KEYS);
        }
        if m.service.is_none() {
            service = take_default(&mut obj, SERVICE_KEYS);
        }
        if m.code.is_none() {
            code = take_default(&mut obj, CODE_KEYS);
        }
        let ts_ms = time.and_then(|(k, v)| time_ms(&k, &v)).unwrap_or(0);
        let level = level
            .and_then(|(_, v)| level_of(&v))
            .unwrap_or(Severity::Info);
        let msg = msg.map(|(_, v)| text(&v)).unwrap_or_default();
        let service = service.map_or_else(|| "-".to_owned(), |(_, v)| text(&v));
        let code = code.map(|(_, v)| text(&v));
        let trace_id = obj
            .remove("trace_id")
            .and_then(|v| v.as_str().map(ToOwned::to_owned));
        // `record` lines keep their attributes in a nested object.
        let mut fields: BTreeMap<String, Value> = BTreeMap::new();
        if let Some(Value::Object(attrs)) = obj.remove("attributes") {
            fields.extend(attrs);
        }
        fields.extend(obj);
        Some(Row {
            ts_ms,
            id: None,
            level,
            service,
            code,
            trace_id,
            msg,
            vela_service_id: None,
            fields,
        })
    }
}

fn take_explicit(obj: &mut Map<String, Value>, key: Option<&str>) -> Option<(String, Value)> {
    let key = key?;
    obj.remove(key).map(|v| (key.to_owned(), v))
}

fn take_default(obj: &mut Map<String, Value>, defaults: &[&str]) -> Option<(String, Value)> {
    defaults
        .iter()
        .find_map(|k| obj.remove(*k).map(|v| ((*k).to_owned(), v)))
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Epoch seconds, milliseconds, microseconds, or nanoseconds (by magnitude or
/// key name), or an RFC 3339 string → milliseconds.
fn time_ms(key: &str, v: &Value) -> Option<u64> {
    let n = match v {
        Value::Number(n) => n.as_f64()?,
        Value::String(s) => match s.parse::<f64>() {
            Ok(n) => n,
            Err(_) => return parse_rfc3339_ms(s),
        },
        _ => return None,
    };
    if !n.is_finite() || n < 0.0 {
        return None;
    }
    let ms = if key.ends_with("unix_nano") || n >= 1e17 {
        n / 1e6
    } else if n >= 1e14 {
        n / 1e3
    } else if n >= 1e11 {
        n
    } else {
        n * 1e3
    };
    Some(ms as u64)
}

fn level_of(v: &Value) -> Option<Severity> {
    match v {
        // OTel severity numbers: 1-4 trace, 5-8 debug, 9-12 info, 13-16 warn,
        // 17-20 error, 21-24 fatal.
        Value::Number(n) => Some(match n.as_u64()? {
            0..=4 => Severity::Trace,
            5..=8 => Severity::Debug,
            9..=12 => Severity::Info,
            13..=16 => Severity::Warning,
            17..=20 => Severity::Error,
            _ => Severity::Critical,
        }),
        Value::String(s) => Severity::parse(&s.to_ascii_lowercase()).or_else(|| {
            match s.to_ascii_lowercase().as_str() {
                "warn" => Some(Severity::Warning),
                "err" => Some(Severity::Error),
                "fatal" | "crit" | "panic" => Some(Severity::Critical),
                _ => None,
            }
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn reads_legacy_record_and_mapped_lines_and_counts_bad_ones() {
        let dir = std::env::temp_dir().join(format!("vela-file-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("app.jsonl");
        let mut f = File::create(&path).expect("create");
        writeln!(
            f,
            r#"{{"ts_ms":1000,"level":"error","service":"api","msg":"legacy boom"}}"#
        )
        .expect("w");
        writeln!(
            f,
            r#"{{"time_unix_nano":2000000000,"severity_number":13,"body":"record warn","attributes":{{"http.route":"/x"}}}}"#
        )
        .expect("w");
        writeln!(
            f,
            r#"{{"vela_def":"foreign","timestamp":"1970-01-01T00:00:03Z","lvl":"INFO","message":"plain","app":"web"}}"#
        )
        .expect("w");
        writeln!(f, "not json").expect("w");
        drop(f);
        let src = NdjsonFileSource::new("f", vec![path.clone()], FieldMap::default());
        let (recs, truncated, incomplete) = src.query_ex(&QuerySpec::default()).expect("q");
        assert_eq!(recs.len(), 3);
        assert!(!truncated);
        assert!(incomplete);
        assert_eq!(recs[1].ts_ms, 2000);
        assert_eq!(recs[1].level, Severity::Warning);
        assert_eq!(recs[1].fields["http.route"], "/x");
        assert_eq!(recs[2].ts_ms, 3000);
        assert_eq!(recs[2].service, "web");
        let spec = QuerySpec {
            filter: Some(vela_core::Filter::parse("level >= warning").expect("f")),
            ..QuerySpec::default()
        };
        assert_eq!(src.query_ex(&spec).expect("q").0.len(), 2);
        let mapped =
            NdjsonFileSource::new("f", vec![path], FieldMap::parse("msg=lvl").expect("map"));
        assert_eq!(
            mapped.query_ex(&QuerySpec::default()).expect("q").0[2].msg,
            "INFO"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
