//! Reads every sealed segment once a day, so that a query may skip blocks
//! without hiding damage for long.

use crate::StreamManager;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use vela_fs::Verification;

/// Look for segments that are due this often.
const PASS: Duration = Duration::from_mins(10);

pub(crate) struct Verifier {
    manager: Arc<StreamManager>,
    streams: VecDeque<(&'static str, PathBuf)>,
    current: Option<(&'static str, Verification)>,
    /// Since when the next segment waits for its turn.
    waiting: Option<Instant>,
}

impl Verifier {
    pub(crate) fn new(manager: Arc<StreamManager>) -> Self {
        Self {
            manager,
            streams: VecDeque::new(),
            current: None,
            waiting: None,
        }
    }

    /// Read at most one segment, and return how long to wait.
    pub(crate) fn step(&mut self) -> Duration {
        if let Some((kind, verification)) = &mut self.current {
            if verification.must_save() && !self.manager.save_verification(kind, verification) {
                // Another process owns the stream, or the disk is full. The
                // next pass tries again.
                self.current = None;
                return Duration::from_secs(5);
            }
            let limits = &self.manager.limits;
            let waited = self.waiting.get_or_insert_with(Instant::now).elapsed();
            let Some(_turn) = limits.start_background_read(waited) else {
                return Duration::from_millis(500);
            };
            self.waiting = None;
            let cpu = vela_compute::cpu_time(true);
            if let Some(bytes) = verification.step() {
                let cpu = vela_compute::cpu_time(true).saturating_sub(cpu);
                return limits.rest(bytes, cpu);
            }
            let damaged = verification.report().damaged.len();
            if damaged > 0 {
                eprintln!(
                    "vela serve: {} has {damaged} damaged segments",
                    verification.dir().display()
                );
            }
            self.current = None;
            return Duration::ZERO;
        }
        if let Some((kind, dir)) = self.streams.pop_front() {
            // A stream without permission is reported by every query of it.
            if let Ok(verification) = Verification::start(&dir, false) {
                self.current = Some((kind, verification));
            }
            return Duration::ZERO;
        }
        self.streams = self.manager.verifiable_streams().into();
        PASS
    }
}
