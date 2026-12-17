//! Budgets are sampled at I/O or batch boundaries only.
use serde::{Deserialize, Serialize};
use std::{
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};
pub const EXHAUSTED: &str = "compute_budget_exceeded";
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub profile: Option<String>,
    pub max_threads: Option<usize>,
    pub max_cpu_ratio: Option<f64>,
    pub max_read_bytes_per_sec: Option<Size>,
    pub max_memory_bytes: Option<Size>,
    pub max_wall_ms: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Size {
    Bytes(u64),
    Text(String),
}
impl Size {
    fn parse(&self) -> Result<u64, String> {
        if let Self::Text(s) = self {
            if s == "unlimited" {
                return Ok(0);
            }
            for (unit, m) in [
                ("GiB", 1 << 30),
                ("MiB", 1 << 20),
                ("KiB", 1024),
                ("B", 1),
                ("", 1),
            ] {
                if let Some(v) = s.strip_suffix(unit)
                    && let Some(n) = v.trim().parse::<u64>().ok().and_then(|v| v.checked_mul(m))
                {
                    return Ok(n);
                }
            }
            Err("expected bytes or an integer with KiB, MiB, GiB".into())
        } else if let Self::Bytes(v) = self {
            Ok(*v)
        } else {
            unreachable!()
        }
    }
}
#[derive(Debug, Clone, Serialize)]
pub struct Budget {
    pub profile: String,
    pub max_threads: usize,
    pub max_cpu_ratio: f64,
    pub max_read_bytes_per_sec: u64,
    pub max_memory_bytes: usize,
    pub max_wall_ms: Option<u64>,
}
impl Limits {
    pub fn resolve(&self) -> Result<Budget, String> {
        let profile = self.profile.as_deref().unwrap_or("constrained");
        let (threads, cpu, rate, mem) = match profile {
            "constrained" => (1, 0.25, 32 << 20, 32 << 20),
            "standard" => (2, 0.5, 128 << 20, 64 << 20),
            "performance" => (
                std::thread::available_parallelism()
                    .map_or(1, usize::from)
                    .min(64),
                1.,
                0,
                256 << 20,
            ),
            // For someone who is waiting for the answer.
            "interactive" => (
                std::thread::available_parallelism()
                    .map_or(1, usize::from)
                    .min(4),
                1.,
                0,
                256 << 20,
            ),
            _ => {
                return Err("choose constrained, standard, interactive or performance".into());
            }
        };
        let b = Budget {
            profile: profile.into(),
            max_threads: self.max_threads.unwrap_or(threads),
            max_cpu_ratio: self.max_cpu_ratio.unwrap_or(cpu),
            max_wall_ms: self.max_wall_ms,
            max_read_bytes_per_sec: self
                .max_read_bytes_per_sec
                .as_ref()
                .map(Size::parse)
                .transpose()?
                .unwrap_or(rate),
            max_memory_bytes: usize::try_from(
                self.max_memory_bytes
                    .as_ref()
                    .map(Size::parse)
                    .transpose()?
                    .unwrap_or(mem),
            )
            .map_err(|_| "memory too large")?,
        };
        if !((1..=64).contains(&b.max_threads)
            && 0. < b.max_cpu_ratio
            && b.max_cpu_ratio <= 1.
            && (65536..=1 << 30).contains(&b.max_memory_bytes))
        {
            return Err("use 1..64 threads, CPU ratio (0,1], memory 64 KiB..1 GiB".into());
        }
        Ok(b)
    }
}
/// CPU time of this thread or of the process.
#[must_use]
#[cfg(unix)]
pub fn cpu_time(thread: bool) -> Duration {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes one initialized, aligned timespec.
    unsafe {
        libc::clock_gettime(
            if thread {
                libc::CLOCK_THREAD_CPUTIME_ID
            } else {
                libc::CLOCK_PROCESS_CPUTIME_ID
            },
            &raw mut t,
        );
    }
    Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
}
#[must_use]
#[cfg(not(unix))]
pub fn cpu_time(_: bool) -> Duration {
    Duration::ZERO
}

pub struct Pacer {
    pub limits: Budget,
    start: Instant,
    initial: Duration,
    bytes: AtomicU64,
    slept: AtomicU64,
    thread: bool,
}
impl Pacer {
    #[must_use]
    pub fn new(limits: Budget, thread: bool) -> Self {
        Self {
            initial: if limits.max_cpu_ratio < 1. {
                cpu_time(thread)
            } else {
                Duration::ZERO
            },
            limits,
            start: Instant::now(),
            bytes: AtomicU64::new(0),
            slept: AtomicU64::new(0),
            thread,
        }
    }
    #[must_use]
    pub fn throttled_ms(&self) -> u64 {
        self.slept.load(Relaxed) / 1000
    }
    #[must_use]
    pub fn remaining(&self, cap: Duration) -> Duration {
        self.limits.max_wall_ms.map_or(cap, |ms| {
            Duration::from_millis(ms)
                .saturating_sub(self.start.elapsed())
                .min(cap)
        })
    }
    #[must_use]
    pub fn expired(&self) -> bool {
        self.limits
            .max_wall_ms
            .is_some_and(|ms| self.start.elapsed() >= Duration::from_millis(ms))
    }
    #[inline]
    pub fn batch(&self, bytes: usize) -> bool {
        let b = &self.limits;
        if b.max_cpu_ratio >= 1. && b.max_read_bytes_per_sec == 0 {
            return !self.expired();
        }
        let mut due = 0.0_f64;
        if b.max_read_bytes_per_sec > 0 {
            let n = self.bytes.fetch_add(bytes as u64, Relaxed) + bytes as u64;
            due = n as f64 / b.max_read_bytes_per_sec as f64;
        }
        if b.max_cpu_ratio < 1. {
            let work = cpu_time(self.thread)
                .saturating_sub(self.initial)
                .as_secs_f64();
            due = due.max(
                work / (b.max_cpu_ratio
                    * if self.thread {
                        1.
                    } else {
                        b.max_threads as f64
                    }),
            );
        }
        let elapsed = self.start.elapsed().as_secs_f64();
        if let Some(ms) = b.max_wall_ms {
            due = due.min(ms as f64 / 1000.);
        }
        if due > elapsed {
            let then = Instant::now();
            std::thread::sleep(Duration::from_secs_f64((due - elapsed).min(1e9)));
            self.slept
                .fetch_add(then.elapsed().as_micros() as u64, Relaxed);
        }
        !self.expired()
    }
    pub fn report(&self, reasons: &mut Vec<String>) {
        if !self.batch(0) && !reasons.iter().any(|s| s == EXHAUSTED) {
            reasons.push(EXHAUSTED.into());
        }
    }
}
