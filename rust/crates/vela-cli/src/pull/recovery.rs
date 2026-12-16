//! Journal failure classes, retry pacing and the private acquisition status.
use super::Config;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{cell::RefCell, time::Duration};
use vela_fs::{fs_security, now_epoch_ms};

const FILE: &str = "journal.status";
const MAX_BACKOFF: Duration = Duration::from_mins(5);
const MAX_UNCERTAIN: u32 = 10;
/// Refreshes unchanged status well within the promised 30 seconds.
pub(super) const HEARTBEAT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Class {
    /// The collector certainly did not accept the group.
    Undelivered,
    /// The group may be stored, so a retry may duplicate it.
    Uncertain,
    /// The collector refused the group or accepted only part of it.
    Refused,
    /// The saved journal position is gone; only a rebase can continue.
    Gap,
}

#[derive(Debug)]
pub(super) struct Failure {
    pub class: Class,
    pub error: anyhow::Error,
    /// Minimum pause requested by the collector.
    pub retry_after: Duration,
}

impl Failure {
    pub fn new(class: Class, error: impl Into<anyhow::Error>) -> Self {
        Self {
            class,
            error: error.into(),
            retry_after: Duration::ZERO,
        }
    }
    pub fn undelivered(error: anyhow::Error) -> Self {
        Self::new(Class::Undelivered, error)
    }
    pub fn uncertain(error: anyhow::Error) -> Self {
        Self::new(Class::Uncertain, error)
    }
    pub fn context(mut self, context: &'static str) -> Self {
        self.error = self.error.context(context);
        self
    }
}

/// Retry pacing for one checkpoint.
pub(super) struct Pace {
    base: Duration,
    failures: u32,
    uncertain: u32,
}

impl Pace {
    pub fn new() -> Self {
        // Test hook: tests cannot wait for the real pauses between ten retries.
        let base = std::env::var("VELA_PULL_TEST_BACKOFF_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map_or(1000, |ms| ms.clamp(10, 1000));
        Self {
            base: Duration::from_millis(base),
            failures: 0,
            uncertain: 0,
        }
    }
    pub fn reset(&mut self) {
        self.failures = 0;
        self.uncertain = 0;
    }
    /// The pause before the next attempt, or `None` when the worker must stop.
    pub fn next(&mut self, failure: &Failure) -> Option<Duration> {
        match failure.class {
            Class::Refused | Class::Gap => return None,
            Class::Uncertain if self.uncertain == MAX_UNCERTAIN => return None,
            Class::Uncertain => self.uncertain += 1,
            Class::Undelivered => {}
        }
        let backoff = self.base.saturating_mul(1 << self.failures.min(20));
        self.failures = self.failures.saturating_add(1);
        Some(backoff.max(failure.retry_after).min(MAX_BACKOFF))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Running,
    Retrying,
    Stopped,
    Gap,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Status {
    source: String,
    state: Phase,
    last_failure: Option<Class>,
    consecutive_failures: u32,
    /// When tracking began, used until the worker first catches up.
    tracked_since_ms: u64,
    caught_up_ms: Option<u64>,
    updated_ms: u64,
}

impl Status {
    fn load(cfg: &Config) -> Result<Self> {
        let bytes = fs_security::read_private_file_bounded(&cfg.state_dir.join(FILE), 4096)
            .context("status is missing or unreadable")?;
        let status: Self = serde_json::from_slice(&bytes).context("status is damaged")?;
        ensure!(
            Some(&status.source) == cfg.source.as_ref(),
            "status belongs to another source"
        );
        Ok(status)
    }
}

/// Publishes worker progress. Write failures never interrupt acquisition.
pub(super) struct Reporter<'a> {
    cfg: &'a Config,
    status: RefCell<Status>,
}

impl<'a> Reporter<'a> {
    /// Keeps the last caught-up time across restarts so they cannot hide lag.
    pub fn start(cfg: &'a Config) -> Self {
        let now = now_epoch_ms();
        let mut status = Status::load(cfg).unwrap_or_else(|_| Status {
            source: cfg.source.clone().unwrap_or_default(),
            state: Phase::Running,
            last_failure: None,
            consecutive_failures: 0,
            tracked_since_ms: now,
            caught_up_ms: None,
            updated_ms: now,
        });
        status.state = Phase::Running;
        status.consecutive_failures = 0;
        status.tracked_since_ms = status.tracked_since_ms.min(now);
        status.caught_up_ms = status.caught_up_ms.filter(|t| *t <= now);
        let reporter = Self {
            cfg,
            status: RefCell::new(status),
        };
        reporter.write();
        reporter
    }
    pub fn write(&self) {
        let mut status = self.status.borrow_mut();
        status.updated_ms = now_epoch_ms();
        if let Ok(bytes) = serde_json::to_vec(&*status) {
            let _ = fs_security::atomic_write_private(&self.cfg.state_dir.join(FILE), &bytes);
        }
    }
    /// `caught_up_ms` is the start of a read that reached the end of the journal.
    pub fn progress(&self, caught_up_ms: Option<u64>) {
        let changed = {
            let mut status = self.status.borrow_mut();
            let first = status.caught_up_ms.is_none() && caught_up_ms.is_some();
            status.caught_up_ms = caught_up_ms.or(status.caught_up_ms);
            status.consecutive_failures = 0;
            std::mem::replace(&mut status.state, Phase::Running) != Phase::Running || first
        };
        if changed {
            self.write();
        }
    }
    pub fn failed(&self, class: Class, retrying: bool) {
        {
            let mut status = self.status.borrow_mut();
            status.state = match class {
                Class::Gap => Phase::Gap,
                _ if retrying => Phase::Retrying,
                _ => Phase::Stopped,
            };
            status.last_failure = Some(class);
            status.consecutive_failures = status.consecutive_failures.saturating_add(1);
        }
        self.write();
    }
}

/// Prints the acquisition status and reports whether it is healthy.
pub(super) fn report(cfg: &Config, max_behind_ms: u64, as_json: bool) -> bool {
    let loaded = Status::load(cfg);
    let now = now_epoch_ms();
    let (problem, behind, status) = match loaded {
        Err(error) => (Some(error.to_string()), None, None),
        Ok(status) => {
            let since = status.caught_up_ms.unwrap_or(status.tracked_since_ms);
            let behind = now.checked_sub(since);
            let problem = if behind.is_none() || status.updated_ms > now {
                Some("status is dated in the future".to_owned())
            } else if status.state == Phase::Gap {
                Some("journal gap requires an explicit rebase".to_owned())
            } else if status.state == Phase::Stopped {
                Some("journal worker stopped".to_owned())
            } else if behind.is_some_and(|b| b > max_behind_ms) {
                Some("journal acquisition is behind".to_owned())
            } else {
                None
            };
            (problem, behind, Some(status))
        }
    };
    if as_json {
        println!(
            "{}",
            json!({
                "healthy": problem.is_none(),
                "problem": problem,
                "behind_ms": behind,
                "max_behind_ms": max_behind_ms,
                "status": status,
            })
        );
    } else {
        let behind = behind.map_or("unknown".into(), |ms| format!("{}s", ms / 1000));
        println!(
            "{}: behind {behind}",
            problem.as_deref().unwrap_or("healthy")
        );
        if let Some(status) = &status
            && let Some(class) = status.last_failure
        {
            println!(
                "last failure: {class:?}, consecutive failures: {}",
                status.consecutive_failures
            );
        }
    }
    problem.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_to_a_ceiling_and_only_uncertain_retries_are_limited() {
        let fail = |class| Failure::new(class, anyhow::anyhow!("x"));
        let mut pace = Pace {
            base: Duration::from_secs(1),
            failures: 0,
            uncertain: 0,
        };
        let secs: Vec<_> = (0..40)
            .map(|_| pace.next(&fail(Class::Undelivered)).unwrap().as_secs())
            .collect();
        assert_eq!(secs[..10], [1, 2, 4, 8, 16, 32, 64, 128, 256, 300]);
        assert_eq!(secs[39], 300);
        // Undelivered failures in between do not extend the uncertain budget.
        for _ in 0..MAX_UNCERTAIN {
            assert!(pace.next(&fail(Class::Uncertain)).is_some());
            assert!(pace.next(&fail(Class::Undelivered)).is_some());
        }
        assert!(pace.next(&fail(Class::Uncertain)).is_none());
        pace.reset();
        let mut asked = fail(Class::Undelivered);
        asked.retry_after = Duration::from_secs(90);
        assert_eq!(pace.next(&asked), Some(Duration::from_secs(90)));
        assert!(pace.next(&fail(Class::Refused)).is_none());
        assert!(pace.next(&fail(Class::Gap)).is_none());
    }
}
