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
    /// Clio lines: legacy rows or `record` lines, definition lines, and optional
    /// `{"batch":<seq>,"lines":<n>}` headers (answered on stdout).
    Ndjson,
}

const FLUSH_EVERY: Duration = Duration::from_secs(1);
const MAINTAIN_EVERY: Duration = Duration::from_mins(1);

enum Input {
    /// A new input file (or stdin) starts; NDJSON definitions are file-local.
    FileStart,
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
    /// Store drop counter when the batch started; any increase fails it.
    dropped_at_start: u64,
    rejected: u64,
}

/// Most live NDJSON definitions per file or batch.
const MAX_DEFS: usize = 4096;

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
        // A framed line that cannot be used still counts toward its batch.
        let mut line_rejected = false;
        let mut framed_line = false;
        match input {
            None => {}
            Some(Input::FileStart) => {
                // Batches and definitions never span input files.
                if let Some(b) = batch.take() {
                    reply(&stdout, b.seq, Some("batch ended early".into()), b.rejected);
                }
                defs.clear();
            }
            Some(Input::TooLong) => {
                counts.oversized_lines += 1;
                line_rejected = true;
                framed_line = true;
            }
            Some(Input::Error(err)) => {
                counts.input_errors += 1;
                eprintln!("clio ingest: {err}");
            }
            Some(Input::Line(line)) => {
                framed_line = true;
                match std::str::from_utf8(&line) {
                    Err(_) => {
                        counts.rejected += 1;
                        line_rejected = true;
                    }
                    Ok(text) => {
                        let text = text.trim_end_matches(['\r', '\n']);
                        match format {
                            IngestFormat::OtlpJson => ingest_otlp(&mut store, text, &mut counts),
                            IngestFormat::Ndjson => {
                                if let Some((seq, lines)) = batch_header(text) {
                                    if let Some(b) = batch.take() {
                                        reply(
                                            &stdout,
                                            b.seq,
                                            Some("batch ended early".into()),
                                            b.rejected,
                                        );
                                    }
                                    // A new batch: its definition ids are batch-local.
                                    defs.clear();
                                    let (_, dropped) = store.counters();
                                    batch = Some(Batch {
                                        seq,
                                        remaining: lines,
                                        dropped_at_start: dropped,
                                        rejected: 0,
                                    });
                                    framed_line = false;
                                } else {
                                    line_rejected =
                                        !ingest_ndjson(&mut store, text, &mut defs, &mut counts);
                                }
                            }
                        }
                    }
                }
            }
        }
        if framed_line && let Some(b) = batch.as_mut() {
            b.remaining = b.remaining.saturating_sub(1);
            b.rejected += u64::from(line_rejected);
        }
        if let Some(b) = batch.take_if(|b| b.remaining == 0) {
            let flushed = store.flush();
            last_flush = Instant::now();
            let (_, dropped) = store.counters();
            let error = match flushed {
                Err(err) => Some(err.to_string()),
                Ok(()) if dropped > b.dropped_at_start => Some(format!(
                    "{} records failed to append",
                    dropped - b.dropped_at_start
                )),
                Ok(()) if b.rejected > 0 => Some(format!("{} lines rejected", b.rejected)),
                Ok(()) => None,
            };
            // Batch-local definitions end with the batch.
            defs.clear();
            reply(&stdout, b.seq, error, b.rejected);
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
        reply(&stdout, b.seq, Some("batch ended early".into()), b.rejected);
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
            for (mut def, mut rec) in decoded.records {
                rec.redaction = clio_core::diagnostics::scrub_definition(Arc::make_mut(&mut def));
                clio_core::diagnostics::scrub_record(&mut rec);
                if let Err(clio_fs::FsError::Io(ref err)) = store.write(&rec, Some(&def))
                    && err.kind() == std::io::ErrorKind::InvalidInput
                {
                    counts.rejected += 1;
                }
            }
        }
        Err(err) => {
            counts.rejected += 1;
            eprintln!("clio ingest: skipped line: {err}");
        }
    }
}

/// `(seq, lines)` of a batch header.
fn batch_header(text: &str) -> Option<(u64, u64)> {
    if !text.contains("\"batch\"") {
        return None;
    }
    let v: serde_json::Map<String, serde_json::Value> = serde_json::from_str(text).ok()?;
    if v.len() != 2 {
        return None;
    }
    Some((v.get("batch")?.as_u64()?, v.get("lines")?.as_u64()?))
}

fn reply(stdout: &std::io::Stdout, seq: u64, error: Option<String>, rejected: u64) {
    let msg = match error {
        None => json!({"batch": seq, "ok": true, "rejected": rejected}),
        Some(err) => json!({"batch": seq, "ok": false, "error": err, "rejected": rejected}),
    };
    let mut out = stdout.lock();
    let _ = writeln!(out, "{msg}");
    let _ = out.flush();
}

/// Returns `false` when the line was rejected.
fn ingest_ndjson(
    store: &mut LogFsStore,
    text: &str,
    defs: &mut HashMap<u32, Arc<Definition>>,
    counts: &mut Counts,
) -> bool {
    if text.trim().is_empty() {
        return true;
    }
    let accepted = match classify(text) {
        Some(Line::Definition(id, def)) => {
            if defs.len() < MAX_DEFS || defs.contains_key(&id) {
                defs.insert(id, Arc::new(def));
                true
            } else {
                false
            }
        }
        Some(Line::Record(mut rec)) => {
            if rec.received_unix_nano == 0 {
                rec.received_unix_nano = now_epoch_ms().saturating_mul(1_000_000);
            }
            match rec.res {
                // A reference to an unknown definition would lose the resource.
                Some(id) if !defs.contains_key(&id) => false,
                res => {
                    let mut def = res.and_then(|id| defs.get(&id)).cloned();
                    rec.redaction = def
                        .as_mut()
                        .and_then(|d| clio_core::diagnostics::scrub_definition(Arc::make_mut(d)));
                    clio_core::diagnostics::scrub_record(&mut rec);
                    !matches!(
                        store.write(&rec, def.as_ref()),
                        Err(clio_fs::FsError::Io(ref err))
                            if err.kind() == std::io::ErrorKind::InvalidInput
                    )
                }
            }
        }
        Some(Line::Legacy(rec)) => !matches!(
            store.write_legacy_row(&rec),
            Err(clio_fs::FsError::Io(ref err)) if err.kind() == std::io::ErrorKind::InvalidInput
        ),
        Some(Line::UnknownKind | Line::Epoch(..)) | None => false,
    };
    if !accepted {
        counts.rejected += 1;
    }
    accepted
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
    // Few lines in flight: each may be up to 16 MiB.
    let (tx, rx) = sync_channel(4);
    std::thread::spawn(move || {
        let sources: Vec<Option<PathBuf>> = if files.is_empty() {
            vec![None]
        } else {
            files.into_iter().map(Some).collect()
        };
        for source in sources {
            if tx.send(Input::FileStart).is_err() {
                return;
            }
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
