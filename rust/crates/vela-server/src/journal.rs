//! Replay recorded decisions, independent of subsequent retention. Never
//! journal raw attributes or invoke actions from the reader.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    path::Path,
};
use vela_compute::{ComputeConfig, Decisions, Pacer, Signal};
use vela_fs::{DiskBudgetHook, fs_security};

const NAME: &str = "compute.decisions";
const MAX: u64 = 8 << 20;
const FRAME: usize = 1 << 20;

#[must_use]
pub fn epoch(config: &ComputeConfig) -> String {
    format!("{:x}", Sha256::digest(serde_json::to_vec(config).unwrap()))
}

type Input = (Signal, u64, u64, u64, String);
#[derive(serde::Serialize)]
struct Frame<'a> {
    epoch: &'a str,
    session: u64,
    seq: u64,
    from: u64,
    tick: u64,
    inputs: &'a [Input],
    loss: bool,
    output: &'a Decisions,
}
pub(crate) struct Writer {
    epoch: String,
    previous: u64,
    sequence: u64,
    session: u64,
    order: Vec<Input>,
    max_inputs: usize,
    lost: bool,
}
impl Writer {
    pub fn new(cfg: &ComputeConfig, start: u64) -> Self {
        Self {
            epoch: epoch(cfg),
            previous: start,
            sequence: 0,
            session: start,
            order: vec![],
            max_inputs: (cfg
                .max_memory_bytes
                .min(cfg.limits.resolve().unwrap().max_memory_bytes)
                / 4096)
                .min(4096),
            lost: false,
        }
    }
    pub fn input(
        &mut self,
        signal: Signal,
        row: &vela_core::Row,
        received: u64,
        evaluated: u64,
        event: Option<&str>,
    ) {
        if self.order.len() >= self.max_inputs {
            self.lost = true;
            return;
        }
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &(row, event)).unwrap();
        self.order.push((
            signal,
            row.ts_ms,
            received,
            evaluated,
            format!("{:x}", hash.finalize()),
        ));
    }
    pub fn tick(
        &mut self,
        root: &Path,
        budget: &dyn DiskBudgetHook,
        now: u64,
        out: &Decisions,
        loss: bool,
    ) {
        self.sequence += 1;
        let mut frame = serde_json::to_vec(&Frame {
            epoch: &self.epoch,
            session: self.session,
            seq: self.sequence,
            from: self.previous,
            tick: now,
            inputs: &self.order,
            loss: loss || self.lost,
            output: out,
        })
        .unwrap();
        self.order.clear();
        self.previous = now;
        frame.extend(Sha256::digest(&frame));
        self.lost = append(&root.join(NAME), budget, &frame).is_err();
        if self.lost {
            eprintln!("compute decision journal gap");
        }
    }
}
fn append(path: &Path, budget: &dyn DiskBudgetHook, frame: &[u8]) -> std::io::Result<()> {
    if frame.len() > FRAME {
        return Err(std::io::Error::other("decision frame too large"));
    }
    let size = 4 + frame.len() as u64;
    let guard = budget
        .try_reserve(size)
        .ok_or_else(|| std::io::Error::other("disk budget"))?;
    let old = path.symlink_metadata().map_or(0, |m| m.len());
    let prefix = (frame.len() as u32).to_le_bytes();
    if old == 0 || old + size > MAX {
        fs_security::atomic_write_private(path, &[prefix.as_slice(), frame].concat())?;
        guard.settle(size, old);
    } else {
        let mut f = fs_security::open_private_file_append(path, false)?;
        f.write_all(&prefix)?;
        f.write_all(frame)?;
        f.sync_data()?;
        guard.settle(size, 0);
    }
    Ok(())
}

#[derive(Default)]
pub struct Replay {
    pub reasons: BTreeSet<String>,
    pub transitions: Vec<Value>,
    pub intervals: Vec<Value>,
    pub ticks: usize,
    pub incomplete_clock: bool,
    /// Evaluation clock discontinuities, independent of recorded decisions.
    pub restarts: Vec<(u64, u64)>,
}
fn frame(reader: &mut impl Read, pace: &Pacer) -> Option<(usize, Value)> {
    let mut prefix = [0; 4];
    reader.read_exact(&mut prefix).ok()?;
    let len = u32::from_le_bytes(prefix) as usize;
    if !(32..=FRAME.min(pace.limits.max_memory_bytes / 4)).contains(&len) {
        return None;
    }
    let mut data = vec![0; len];
    for block in data.chunks_mut(65536) {
        reader.read_exact(block).ok()?;
        if !pace.batch(block.len() + 4) {
            return None;
        }
    }
    let (body, seal) = data.split_at(len - 32);
    if Sha256::digest(body)[..] != *seal {
        return None;
    }
    Some((len + 4, serde_json::from_slice(body).ok()?))
}
#[must_use]
pub fn read(
    root: &Path,
    epoch: &str,
    rule: &vela_compute::RuleV1,
    start: u64,
    end: u64,
    pace: &Pacer,
) -> Replay {
    scan(root, epoch, Some(rule), start, end, pace)
}

/// Recover evaluation-clock boundaries only. Recompute must never consume
/// a recorded result, or use its delivery state to seed a new decision.
#[must_use]
pub fn clock(root: &Path, epoch: &str, start: u64, end: u64, pace: &Pacer) -> Replay {
    scan(root, epoch, None, start, end, pace)
}
fn scan(
    root: &Path,
    epoch: &str,
    rule: Option<&vela_compute::RuleV1>,
    start: u64,
    end: u64,
    pace: &Pacer,
) -> Replay {
    let mut result = Replay::default();
    let Ok(mut f) = fs_security::open_private_file_read(&root.join(NAME)) else {
        result
            .reasons
            .insert("decision journal absent or inaccessible".into());
        result.incomplete_clock = true;
        return result;
    };
    let mut remaining = f.metadata().map_or(0, |m| m.len().min(MAX)) as usize;
    let mut through = start;
    let mut previous = None;
    let mut space = pace.limits.max_memory_bytes / 4;
    'frames: while remaining > 0 {
        let Some((n, v)) = frame(&mut f, pace) else {
            result
                .reasons
                .insert("decision journal damaged, truncated or over budget".into());
            result.incomplete_clock = true;
            break;
        };
        remaining = remaining.saturating_sub(n);
        let from = v["from"].as_u64().unwrap_or(0);
        let tick = v["tick"].as_u64().unwrap_or(0);
        if tick <= start || from >= end {
            continue;
        }
        if v["epoch"] != epoch {
            result.incomplete_clock = true;
            result
                .reasons
                .insert("decision journal configuration epoch mismatch".into());
            continue;
        }
        let session = v["session"].as_u64().unwrap_or(0);
        let seq = v["seq"].as_u64().unwrap_or(0);
        let discontinuity =
            from > through || tick < from || previous.is_some_and(|p| p != (session, seq, from));
        if previous.is_some_and(|(prior, _, _)| prior != session)
            || session > start && previous.is_none()
        {
            result.restarts.push((through, session));
        } else if discontinuity {
            result.incomplete_clock = true;
        }
        if discontinuity {
            result
                .reasons
                .insert("decision journal discontinuity or restart".into());
        }
        previous = Some((session, seq.saturating_add(1), tick));
        through = through.max(tick);
        if v["loss"] != false {
            result
                .reasons
                .insert("decision journal evidence loss".into());
        }
        result.ticks += 1;
        let Some(rule) = rule else { continue };
        for (kind, time, dst) in [
            ("transitions", "evaluation_time", &mut result.transitions),
            ("intervals", "end_ms", &mut result.intervals),
        ] {
            for item in v["output"][kind].as_array().into_iter().flatten() {
                if item["rule"] == rule.id
                    && item[time].as_u64().is_some_and(|t| {
                        // Transition timestamps already include lateness.
                        let evaluated = if kind == "intervals" {
                            t.saturating_add(rule.lateness_ms)
                        } else {
                            t
                        };
                        evaluated > start && evaluated <= end
                    })
                {
                    let Some(left) =
                        space.checked_sub(512 + serde_json::to_vec(item).unwrap().len() * 4)
                    else {
                        result
                            .reasons
                            .insert("decision output budget exceeded".into());
                        break 'frames;
                    };
                    space = left;
                    dst.push(item.clone());
                }
            }
        }
    }
    if through < end {
        result.incomplete_clock = true;
        result
            .reasons
            .insert("decision journal does not cover requested range".into());
    }
    result
}
