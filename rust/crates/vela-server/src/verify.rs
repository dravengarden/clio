//! Reads every sealed segment once a day, so that a query may skip blocks
//! without hiding damage for long.

use crate::StreamManager;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use vela_fs::{Verification, WriterOptions};

/// Look for segments that are due this often.
const PASS: Duration = Duration::from_mins(10);

pub(crate) struct Verifier {
    manager: Arc<StreamManager>,
    streams: VecDeque<(&'static str, PathBuf)>,
    current: Option<(&'static str, Verification)>,
    bytes_per_sec: u64,
}

impl Verifier {
    pub(crate) fn new(manager: Arc<StreamManager>) -> Self {
        Self {
            manager,
            streams: VecDeque::new(),
            current: None,
            bytes_per_sec: WriterOptions::default().compress_bytes_per_sec,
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
            if let Some(bytes) = verification.step() {
                return Duration::from_secs_f64(bytes as f64 / self.bytes_per_sec as f64);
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
