use super::{Config, Position};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, BufReader},
    process::Command,
};

const ENTRY: u64 = 128 * 1024;
const BATCH: usize = 1024 * 1024;
const RECORDS: usize = 64;
const FIELDS: &str = "--output-fields=MESSAGE,_BOOT_ID,_SYSTEMD_UNIT";
const METADATA_FIELDS: &str = "--output-fields=_BOOT_ID,_SYSTEMD_UNIT";
const OMITTED: &str = "[journal message omitted: entry exceeds the pull size limit]";

pub(super) enum Group {
    Gap(&'static str),
    Idle,
    Batch {
        records: Vec<Value>,
        last: Position,
        /// The read reached the end of the journal.
        end: bool,
    },
}

fn field<'a>(row: &'a Value, key: &str) -> Result<&'a str> {
    row[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .with_context(|| format!("invalid journal {key}"))
}

fn command(cfg: &Config, fields: &str, cursor: Option<&str>) -> Command {
    let mut cmd = Command::new(
        cfg.journalctl
            .as_deref()
            .unwrap_or_else(|| std::path::Path::new("journalctl")),
    );
    // --lines would select a suffix, possibly skipping the intervening prefix.
    cmd.args([
        "--no-pager",
        "--quiet",
        "--no-tail",
        "--all",
        "--output=json",
        fields,
    ]);
    if let Some(cursor) = cursor {
        cmd.arg(format!("--cursor={cursor}"));
    }
    cmd.process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

/// Discards the rest of a line in constant memory.
async fn drain_line(input: &mut (impl AsyncBufRead + Unpin)) -> Result<()> {
    loop {
        let buf = input.fill_buf().await?;
        ensure!(!buf.is_empty(), "oversized or truncated journal entry");
        let newline = buf.iter().position(|b| *b == b'\n');
        let used = newline.map_or(buf.len(), |i| i + 1);
        input.consume(used);
        if newline.is_some() {
            return Ok(());
        }
    }
}

/// Rereads one entry without its client-controlled MESSAGE. With `after`, returns
/// the entry following that cursor, otherwise the first one from `cursor`.
async fn metadata(cfg: &Config, cursor: Option<&str>, after: bool) -> Result<Value> {
    let mut child = command(cfg, METADATA_FIELDS, cursor)
        .stderr(Stdio::null())
        .spawn()
        .context("start journalctl")?;
    let mut stdout = BufReader::new(child.stdout.take().context("journal stdout")?);
    let mut next = async || -> Result<Value> {
        let mut line = Vec::new();
        (&mut stdout)
            .take(ENTRY + 1)
            .read_until(b'\n', &mut line)
            .await?;
        ensure!(
            line.len() as u64 <= ENTRY && line.last() == Some(&b'\n'),
            "oversized or truncated journal metadata"
        );
        Ok(serde_json::from_slice(&line)?)
    };
    if after {
        let row = next().await?;
        ensure!(
            Some(field(&row, "__CURSOR")?) == cursor,
            "journal changed while reading oversized entry"
        );
    }
    let row = next().await?;
    child.kill().await?;
    Ok(row)
}

fn record(cfg: &Config, row: &Value, pos: &Position, oversized: bool) -> Result<Option<Value>> {
    let mut attrs = vec![
        json!({"key":"journal.cursor","value":{"stringValue":pos.cursor}}),
        json!({"key":"journal.boot_id","value":{"stringValue":pos.boot_id}}),
        json!({"key":"journal.source","value":{"stringValue":cfg.source}}),
    ];
    if row.get("_SYSTEMD_UNIT").is_some() {
        let unit = field(row, "_SYSTEMD_UNIT")?;
        if Some(unit) == cfg.pull_unit.as_deref() || Some(unit) == cfg.serve_unit.as_deref() {
            return Ok(None);
        }
        attrs.push(json!({"key":"systemd.unit","value":{"stringValue":unit}}));
    }
    let ns = field(row, "__REALTIME_TIMESTAMP")?
        .parse::<u64>()?
        .checked_mul(1000)
        .context("journal time overflow")?;
    ensure!(ns > 0, "zero journal time");
    ensure!(
        row.get("MESSAGE").is_none_or(|v| v.is_string()
            || v.as_array()
                .is_some_and(|a| a.iter().all(|b| b.as_u64().is_some_and(|n| n <= 255)))),
        "invalid or truncated journal MESSAGE"
    );
    let body = if oversized {
        attrs.push(json!({"key":"journal.message_omitted","value":{"stringValue":"oversized"}}));
        OMITTED.into()
    } else {
        vela_sources::journald_message(row)
    };
    Ok(Some(
        json!({"timeUnixNano":ns.to_string(),"attributes":attrs,
        "body":{"stringValue":body}}),
    ))
}

pub(super) async fn read(cfg: &Config, saved: Option<&Position>) -> Result<Group> {
    let mut child = command(cfg, FIELDS, saved.map(|p| p.cursor.as_str()))
        .spawn()
        .context("start journalctl")?;
    let mut stdout = BufReader::new(child.stdout.take().context("journal stdout")?);
    let mut stderr = child.stderr.take().context("journal stderr")?.take(8193);
    let errors = tokio::spawn(async move {
        let mut buf = Vec::new();
        stderr.read_to_end(&mut buf).await
    });
    let deadline = Duration::from_millis(cfg.child_timeout_ms.unwrap_or(5000));
    let result = tokio::time::timeout(deadline, async {
        let mut records = vec![];
        let mut last = None;
        let mut bytes = 512; // envelope and separators
        let mut anchor = saved;
        let mut input = 0;
        let mut end = false;
        for _ in 0..(RECORDS + usize::from(saved.is_some())) {
            let mut line = Vec::new();
            let n = (&mut stdout)
                .take(ENTRY + 1)
                .read_until(b'\n', &mut line)
                .await?;
            if n == 0 {
                let status = child.wait().await?;
                ensure!(status.success(), "journalctl exited {status}");
                if anchor.is_some() {
                    return Ok(Group::Gap("saved journal entry missing"));
                }
                end = true;
                break;
            }
            let oversized = n as u64 > ENTRY;
            if oversized {
                if line.last() != Some(&b'\n') {
                    drain_line(&mut stdout).await?;
                }
            } else {
                ensure!(
                    line.last() == Some(&b'\n'),
                    "oversized or truncated journal entry"
                );
            }
            input += n;
            if input > 2 * BATCH {
                break;
            }
            let row: Value = if oversized {
                let previous = last.as_ref().or(saved).map(|p| p.cursor.as_str());
                // An oversized anchor is the saved entry itself, not its successor.
                metadata(cfg, previous, previous.is_some() && anchor.is_none()).await?
            } else {
                serde_json::from_slice(&line)?
            };
            let cursor = field(&row, "__CURSOR")?;
            let boot = field(&row, "_BOOT_ID")?;
            ensure!(
                cursor.len() <= 2048
                    && cursor.bytes().all(|c| c.is_ascii_graphic())
                    && boot.len() <= 128
                    && boot.bytes().all(|c| c.is_ascii_graphic()),
                "invalid journal identity"
            );
            let pos = Position {
                cursor: cursor.into(),
                boot_id: boot.into(),
            };
            if let Some(expected) = anchor.take() {
                if expected != &pos {
                    return Ok(Group::Gap("saved journal cursor or boot mismatch"));
                }
                continue;
            }
            ensure!(
                saved.is_none_or(|s| s.cursor != cursor)
                    && last.as_ref().is_none_or(|s: &Position| s.cursor != cursor),
                "repeated journal cursor"
            );
            if let Some(rec) = record(cfg, &row, &pos, oversized)? {
                bytes += serde_json::to_vec(&rec)?.len();
                if bytes > BATCH {
                    ensure!(last.is_some(), "journal batch byte cap");
                    break;
                }
                records.push(rec);
            }
            last = Some(pos);
            if oversized {
                // One metadata reread per group keeps progress within the deadline.
                break;
            }
        }
        Ok::<_, anyhow::Error>(last.map_or(Group::Idle, |last| Group::Batch { records, last, end }))
    })
    .await;
    // Reap on every path, including malformed input, a partial line or a full batch.
    drop(stdout);
    if child.try_wait()?.is_none() {
        // The leader is still unreaped, so its PID cannot be reused.
        // Also close pipes inherited by helpers of a configured executable.
        if let Some(pid) = child.id().and_then(|id| i32::try_from(id).ok()) {
            // SAFETY: process_group(0) created this private group at spawn.
            unsafe {
                libc::killpg(pid, libc::SIGKILL);
            }
        }
        child.kill().await?;
    }
    let mut errors = errors;
    let size = tokio::time::timeout(Duration::from_millis(250), &mut errors).await;
    errors.abort();
    let joined = size.context("journal stderr stalled")?;
    let size = joined.context("journal stderr reader failed")??;
    ensure!(size <= 8192, "journal stderr cap");
    let group = result.context("journalctl timed out")??;
    ensure!(
        size == 0,
        "journalctl emitted diagnostics, refusing to skip entries"
    );
    Ok(group)
}
