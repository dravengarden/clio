//! `clio ingest`: become the owner of a stream directory and append records
//! read from files or stdin (best effort).

use anyhow::{Context, Result};
use clio_core::{Definition, Line, LocalSink, classify};
use clio_fs::{LogFsStore, now_epoch_ms};
use serde_json::json;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, sync_channel};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, clap::ValueEnum)]
pub enum IngestFormat {
    /// `ExportLogsServiceRequest` documents, one per line.
    OtlpJson,
    /// Clio lines: v1 or `record-v2` records, definition lines, and optional
    /// `{"batch":<seq>,"lines":<n>}` headers (answered on stdout).
    Ndjson,
}

const FLUSH_EVERY: Duration = Duration::from_secs(1);
const MAINTAIN_EVERY: Duration = Duration::from_mins(1);

enum Input {
    Line(Vec<u8>),
    TooLong,
    Error(String),
}

#[derive(Default)]
struct Counts {
    rejected: u64,
    unknown_fields: u64,
    oversized_lines: u64,
    input_errors: u64,
}

struct Batch {
    seq: u64,
    remaining: u64,
}

pub fn run(stream: &PathBuf, format: IngestFormat, files: Vec<PathBuf>) -> Result<()> {
    let mut store = LogFsStore::open(stream, None)
        .with_context(|| format!("open stream {}", stream.display()))?;
    let rx = spawn_reader(files);
    let mut counts = Counts::default();
    let mut defs: HashMap<u32, Arc<Definition>> = HashMap::new();
    let mut batch: Option<Batch> = None;
    let mut last_flush = Instant::now();
    let mut last_maintain = Instant::now();
    let stdout = std::io::stdout();
    loop {
        let wait = FLUSH_EVERY.saturating_sub(last_flush.elapsed());
        let input = match rx.recv_timeout(wait) {
            Ok(input) => Some(input),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => break,
        };
        match input {
            None => {}
            Some(Input::TooLong) => counts.oversized_lines += 1,
            Some(Input::Error(err)) => {
                counts.input_errors += 1;
                eprintln!("clio ingest: {err}");
            }
            Some(Input::Line(line)) => {
                let Ok(text) = std::str::from_utf8(&line) else {
                    counts.rejected += 1;
                    continue;
                };
                let text = text.trim_end_matches(['\r', '\n']);
                match format {
                    IngestFormat::OtlpJson => ingest_otlp(&mut store, text, &mut counts),
                    IngestFormat::Ndjson => {
                        if let Some(header) = batch_header(text) {
                            // A new batch: its definition ids are batch-local.
                            defs.clear();
                            batch = Some(header);
                        } else {
                            ingest_ndjson(&mut store, text, &mut defs, &mut counts);
                            if let Some(b) = batch.as_mut() {
                                b.remaining = b.remaining.saturating_sub(1);
                            }
                        }
                        if let Some(b) = batch.as_ref().filter(|b| b.remaining == 0) {
                            let reply = match store.flush() {
                                Ok(()) => json!({"batch": b.seq, "ok": true}),
                                Err(err) => {
                                    json!({"batch": b.seq, "ok": false, "error": err.to_string()})
                                }
                            };
                            last_flush = Instant::now();
                            let mut out = stdout.lock();
                            let _ = writeln!(out, "{reply}");
                            let _ = out.flush();
                            batch = None;
                        }
                    }
                }
            }
        }
        if last_flush.elapsed() >= FLUSH_EVERY {
            if let Err(err) = store.flush() {
                eprintln!("clio ingest: flush failed: {err}");
            }
            last_flush = Instant::now();
        }
        if last_maintain.elapsed() >= MAINTAIN_EVERY {
            if let Err(err) = store.maintain_report(now_epoch_ms(), false) {
                eprintln!("clio ingest: maintain failed: {err}");
            }
            last_maintain = Instant::now();
        }
    }
    if let Some(b) = batch {
        eprintln!(
            "clio ingest: batch {} ended early (missing {} lines)",
            b.seq, b.remaining
        );
    }
    let flushed = store.flush();
    if let Err(err) = store.maintain_report(now_epoch_ms(), false) {
        eprintln!("clio ingest: maintain failed: {err}");
    }
    let (written, failed) = store.counters();
    let summary = json!({
        "committed": written.saturating_sub(failed),
        "failed": failed,
        "rejected": counts.rejected,
        "unknown_fields": counts.unknown_fields,
        "oversized_lines": counts.oversized_lines,
        "input_errors": counts.input_errors,
    });
    eprintln!("{summary}");
    flushed.context("final flush")?;
    Ok(())
}

fn ingest_otlp(store: &mut LogFsStore, text: &str, counts: &mut Counts) {
    if text.trim().is_empty() {
        return;
    }
    let received = now_epoch_ms().saturating_mul(1_000_000);
    match clio_otlp::decode_request(text, received) {
        Ok(decoded) => {
            counts.rejected += decoded.rejected;
            counts.unknown_fields += decoded.unknown_fields;
            for (def, rec) in decoded.records {
                // Store errors are counted by the store and reported at the end.
                let _ = store.write_v2(&rec, Some(def));
            }
        }
        Err(err) => {
            counts.rejected += 1;
            eprintln!("clio ingest: skipped line: {err}");
        }
    }
}

fn batch_header(text: &str) -> Option<Batch> {
    if !text.starts_with("{\"batch\"") {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    Some(Batch {
        seq: v.get("batch")?.as_u64()?,
        remaining: v.get("lines")?.as_u64()?,
    })
}

fn ingest_ndjson(
    store: &mut LogFsStore,
    text: &str,
    defs: &mut HashMap<u32, Arc<Definition>>,
    counts: &mut Counts,
) {
    if text.trim().is_empty() {
        return;
    }
    match classify(text) {
        Some(Line::Definition(id, def)) => {
            defs.insert(id, Arc::new(def));
        }
        Some(Line::V2(mut rec)) => {
            if rec.received_unix_nano == 0 {
                rec.received_unix_nano = now_epoch_ms().saturating_mul(1_000_000);
            }
            let def = rec.res.and_then(|id| defs.get(&id)).cloned();
            let _ = store.write_v2(&rec, def);
        }
        Some(Line::V1(rec)) => {
            let _ = store.write_record(&rec);
        }
        None => counts.rejected += 1,
    }
}

/// Consume input up to and including the next newline without buffering it.
fn skip_line(reader: &mut impl BufRead) {
    loop {
        let (done, used) = match reader.fill_buf() {
            Ok([]) | Err(_) => return,
            Ok(buf) => match buf.iter().position(|&b| b == b'\n') {
                Some(i) => (true, i + 1),
                None => (false, buf.len()),
            },
        };
        reader.consume(used);
        if done {
            return;
        }
    }
}

/// Read lines on a thread so the owner can flush on time while input stalls.
/// Lines longer than [`clio_otlp::MAX_LINE_BYTES`] are skipped without being
/// buffered whole.
fn spawn_reader(files: Vec<PathBuf>) -> Receiver<Input> {
    let (tx, rx) = sync_channel(1024);
    std::thread::spawn(move || {
        let sources: Vec<Option<PathBuf>> = if files.is_empty() {
            vec![None]
        } else {
            files.into_iter().map(Some).collect()
        };
        for source in sources {
            let reader: Box<dyn Read> = match &source {
                None => Box::new(std::io::stdin()),
                Some(path) => match std::fs::File::open(path) {
                    Ok(f) => Box::new(f),
                    Err(err) => {
                        let _ = tx.send(Input::Error(format!("{}: {err}", path.display())));
                        continue;
                    }
                },
            };
            let mut reader = BufReader::with_capacity(256 * 1024, reader);
            loop {
                let mut line = Vec::new();
                let limit = clio_otlp::MAX_LINE_BYTES as u64 + 1;
                match reader.by_ref().take(limit).read_until(b'\n', &mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        let msg = if line.len() as u64 >= limit && line.last() != Some(&b'\n') {
                            // Discard the rest of the oversized line.
                            skip_line(&mut reader);
                            Input::TooLong
                        } else {
                            Input::Line(line)
                        };
                        if tx.send(msg).is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Input::Error(err.to_string()));
                        break;
                    }
                }
            }
        }
    });
    rx
}
