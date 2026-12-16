//! The ingest path only reserves bytes and tries to send accepted records.
//! No store mutex, sink delivery or disk I/O crosses this queue.
use crate::{IngestObserver, VelaConfig, parse_duration_ms};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};
use vela_compute::{EvalContext, Live, Signal};
use vela_core::{Definition, LogRecord};
use vela_fs::{fs_security, now_epoch_ms};

struct Job {
    signal: Signal,
    def: Arc<Definition>,
    record: Arc<LogRecord>,
    bytes: u64,
}
#[derive(Default)]
struct Counters {
    metric_closed: AtomicU64,
    metric_gap: AtomicBool,
    lost: [AtomicU64; 3],
    bytes: AtomicU64,
    stop: AtomicBool,
}
pub(crate) struct Worker {
    tx: mpsc::SyncSender<Job>,
    counters: Arc<Counters>,
    limit: u64,
    active: [bool; 3],
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}
impl Worker {
    pub fn start(
        cfg: &VelaConfig,
        observer: Option<Arc<dyn IngestObserver>>,
        budget: Arc<dyn vela_fs::DiskBudgetHook>,
    ) -> Result<Option<Self>, String> {
        if cfg.compute.rules.is_empty() {
            return Ok(None);
        }
        let config = cfg.compute.clone();
        let limits = config.limits.resolve()?;
        let mut active = [false; 3];
        for r in &config.rules {
            active[r.input as usize] = true;
        }
        let start = now_epoch_ms();
        let (mut engine, queries) =
            crate::metric_rules::compile(&config, start).map_err(|d| d.suggestion)?;
        let root = cfg.storage.data_dir.clone();
        let path = root.join("compute.checkpoint");
        let retain = parse_duration_ms(&cfg.signals.metrics.max_age)?;
        let limit = (config.max_memory_bytes.min(limits.max_memory_bytes) / 8).min(2 << 20) as u64;
        let metric_lag = config
            .rules
            .iter()
            .filter(|r| r.input == Signal::Metric && !r.raw_metric())
            .map(|r| r.lateness_ms)
            .min();
        let (tx, rx) = mpsc::sync_channel::<Job>((limit as usize / 512).min(1024));
        let counters = Arc::new(Counters::default());
        let state = counters.clone();
        let handle = thread::Builder::new()
            .name("vela-compute".into())
            .spawn(move || {
                let mut journal = config
                    .decision_journal
                    .then(|| crate::journal::Writer::new(&config, start));

                let mut gap_detected = false;
                if path.exists()
                    && !fs_security::read_private_file_bounded(
                        &path,
                        config.max_memory_bytes.min(limits.max_memory_bytes),
                    )
                    .is_ok_and(|data| engine.restore(&data, start))
                {
                    gap_detected = true;
                    eprintln!("compute checkpoint incompatible or unreadable, warming");
                    for signal in [Signal::Log, Signal::Span, Signal::Metric] {
                        engine.gap(signal, start);
                    }
                }
                let mut last_save = start;
                let mut minute = start.saturating_sub(metric_lag.unwrap_or(0)) / 60000;
                loop {
                    // A live worker has no terminal deadline. Apply the wall
                    // ceiling to each dispatch batch and expose overruns as gaps.
                    let pace = vela_compute::Pacer::new(limits.clone(), true);
                    let mut drained = false;
                    for i in 0..1024 {
                        let job = if i == 0 {
                            rx.recv_timeout(Duration::from_millis(25)).ok()
                        } else {
                            rx.try_recv().ok()
                        };
                        let Some(job) = job else {
                            drained = true;
                            break;
                        };
                        state.bytes.fetch_sub(job.bytes, Ordering::Relaxed);
                        let row = job.record.to_row(Some(&job.def));
                        let now = now_epoch_ms();
                        if let Some(j) = &mut journal {
                            j.input(
                                job.signal,
                                &row,
                                job.record.received_unix_nano / 1_000_000,
                                now,
                                job.record.event_name.as_deref(),
                            );
                        }
                        engine.push(
                            job.signal,
                            EvalContext {
                                event_time: row.ts_ms,
                                receive_time: job.record.received_unix_nano / 1_000_000,
                                evaluation_time: now,
                            },
                            &row,
                            job.record.event_name.as_deref(),
                            None,
                        );
                    }
                    let now = now_epoch_ms();
                    if let Some(lag) = metric_lag
                        && minute < now.saturating_sub(lag) / 60000
                    {
                        if now.saturating_sub(lag) / 60000 - minute > 1 {
                            gap_detected = true;
                            engine.interval_gap(now);
                        }
                        minute = now.saturating_sub(lag) / 60000;
                        let end = minute * 60000;
                        state.metric_closed.store(end, Ordering::Release);
                        if !vela_fs::metric_minute_paced(
                            &root,
                            end,
                            Some(&pace),
                            |row, name, kind| {
                                if let Some(j) = &mut journal {
                                    j.input(Signal::Metric, &row, end - 1, now, Some(&name));
                                }
                                engine.push(
                                    Signal::Metric,
                                    EvalContext {
                                        event_time: row.ts_ms,
                                        receive_time: end - 1,
                                        evaluation_time: now,
                                    },
                                    &row,
                                    Some(&name),
                                    Some(kind),
                                );
                            },
                        )
                        .unwrap_or(false)
                        {
                            gap_detected = true;
                            engine.interval_gap(now);
                        }
                    }
                    if state.metric_gap.swap(false, Ordering::AcqRel) {
                        gap_detected = true;
                        engine.interval_gap(now);
                    }
                    let mut lost = 0;
                    for signal in [Signal::Log, Signal::Span] {
                        let count = state.lost[signal as usize].swap(0, Ordering::AcqRel);
                        if count > 0 || !drained {
                            engine.gap(signal, now);
                        }
                        lost += count;
                    }
                    if lost > 0 {
                        eprintln!("compute evidence gap: {lost} dropped records");
                    }
                    if !pace.batch(0) {
                        for signal in [Signal::Log, Signal::Span, Signal::Metric] {
                            engine.gap(signal, now);
                        }
                        gap_detected = true;
                    }
                    let mut output = engine.advance(now);
                    for query in &queries {
                        let evidence = query.advance(&root, &mut engine, now, &pace, &mut output);
                        gap_detected |= evidence.coverage != vela_core::Coverage::Complete;
                    }
                    if let Some(j) = &mut journal {
                        j.tick(
                            &root,
                            budget.as_ref(),
                            now,
                            &output,
                            gap_detected
                                || lost > 0
                                || !drained
                                || config.rules.iter().any(|r| {
                                    engine.health(&r.id).is_none_or(|h| {
                                        if r.raw_metric() {
                                            h.warming
                                        } else {
                                            !h.complete()
                                        }
                                    })
                                }),
                        );
                        gap_detected = false;
                    }
                    let stop = state.stop.load(Ordering::Acquire) && drained;
                    if stop
                        || lost > 0
                        || !output.transitions.is_empty()
                        || now.saturating_sub(last_save) >= 5000
                    {
                        if let Err(e) = save(&engine, &path, budget.as_ref()) {
                            gap_detected = true;
                            eprintln!("compute checkpoint failed: {e}");
                        }
                        last_save = now;
                    }
                    for interval in output.intervals {
                        let rule = config.rules.iter().find(|r| r.id == interval.rule).unwrap();
                        if let Err(e) = vela_fs::publish_rule(
                            &root,
                            rule,
                            &interval,
                            retain,
                            Some(budget.as_ref()),
                        ) {
                            eprintln!("compute interval write failed: {e}");
                        }
                    }
                    if let Some(obs) = &observer {
                        for transition in output.transitions.iter().filter(|t| t.deliver) {
                            let rule = config
                                .rules
                                .iter()
                                .find(|r| r.id == transition.rule)
                                .unwrap();
                            obs.on_transition(rule, transition, &root);
                        }
                    }
                    if stop {
                        break;
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        Ok(Some(Self {
            tx,
            counters,
            limit,
            active,
            handle: Mutex::new(Some(handle)),
        }))
    }
    pub fn send(&self, signal: Signal, def: Arc<Definition>, record: Arc<LogRecord>) {
        if !self.active[signal as usize] {
            return;
        }
        let bytes = crate::remote::compute_bytes(&def, &record);
        let state = &self.counters;
        if state.stop.load(Ordering::Acquire)
            || state
                .bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    n.checked_add(bytes).filter(|v| *v <= self.limit)
                })
                .is_err()
        {
            state.lost[signal as usize].fetch_add(1, Ordering::Release);
            return;
        }
        if self
            .tx
            .try_send(Job {
                signal,
                def,
                record,
                bytes,
            })
            .is_err()
        {
            state.bytes.fetch_sub(bytes, Ordering::Relaxed);
            state.lost[signal as usize].fetch_add(1, Ordering::Release);
        }
    }
    pub fn metric_committed(&self, end: u64) {
        if end <= self.counters.metric_closed.load(Ordering::Acquire) {
            self.counters.metric_gap.store(true, Ordering::Release);
        }
    }
    pub fn close(&self) {
        self.counters.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.close();
    }
}
fn save(
    engine: &Live,
    path: &std::path::Path,
    budget: &dyn vela_fs::DiskBudgetHook,
) -> Result<(), String> {
    let bytes = engine.checkpoint()?;
    let size = bytes.len() as u64;
    let guard = budget
        .try_reserve(size)
        .ok_or("compute disk budget exhausted")?;
    let old = path.symlink_metadata().map_or(0, |m| m.len());
    fs_security::atomic_write_private(path, &bytes).map_err(|e| e.to_string())?;
    guard.settle(size, old);
    Ok(())
}
