//! One worker per target (at most 16). Only membership and compact gap
//! evidence survive a crash. Never spool or replay a possibly accepted batch.
use super::{
    Config,
    exposition::{self, Points, Series},
    transport,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    io::Read,
    net::SocketAddr,
    path::Path,
    time::{Duration, Instant},
};
use vela_fs::{fs_security, now_epoch_ms};

const STATE_BYTES: usize = 16 << 20;
const BATCH_BYTES: usize = 1 << 20;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub id: String,
    url: String,
    #[serde(default)]
    allow_non_loopback: bool,
    interval_ms: u64,
    timeout_ms: u64,
    #[serde(default = "wire")]
    max_wire_bytes: usize,
    #[serde(default = "expanded")]
    max_expanded_bytes: usize,
    #[serde(default = "rows")]
    pub max_samples: usize,
    #[serde(default = "rows")]
    pub max_series: usize,
    #[serde(default = "labels")]
    pub max_labels: usize,
    #[serde(default = "length")]
    pub max_label_bytes: usize,
}
fn wire() -> usize {
    1 << 20
}
fn expanded() -> usize {
    4 << 20
}
fn rows() -> usize {
    10_000
}
fn labels() -> usize {
    32
}
fn length() -> usize {
    1024
}

pub(super) fn valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
pub(super) fn validate(targets: &[Target]) -> Result<()> {
    ensure!(targets.len() <= 16, "target cap");
    let mut ids = BTreeSet::new();
    for t in targets {
        ensure!(
            valid_id(&t.id) && ids.insert(&t.id),
            "invalid or duplicate target ID"
        );
        ensure!(
            0 < t.timeout_ms && t.timeout_ms < t.interval_ms && t.interval_ms <= 86_400_000,
            "invalid scrape timing"
        );
        ensure!(
            (1..=8 << 20).contains(&t.max_wire_bytes)
                && (1..=8 << 20).contains(&t.max_expanded_bytes)
                && (1..=50_000).contains(&t.max_samples)
                && (1..=50_000).contains(&t.max_series)
                && (1..=64).contains(&t.max_labels)
                && (1..=4096).contains(&t.max_label_bytes),
            "invalid scrape caps"
        );
        t.endpoint()?;
    }
    Ok(())
}

// Keep a fixed number of counters across an arbitrarily long collector outage.
// Report them at the next scrape time so lateness rejection cannot block recovery.
#[derive(Default, Serialize, Deserialize)]
struct Failures {
    last_ms: Option<u64>,
    bodies: u64,
    samples: u64,
    other: u64,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    next_ms: u64,
    members: BTreeSet<Series>,
    active: bool,
    // Increment before acquisition, clear only after terminal sync.
    gaps: u64,
    missed: u64,
    first_gap_ms: Option<u64>,
    failures: Failures,
}

impl State {
    fn load(path: &Path, id: &str) -> Result<Self> {
        let bytes = fs_security::read_private_file_bounded(path, STATE_BYTES)?;
        let (digest, data) = bytes.split_at_checked(32).context("short target state")?;
        ensure!(digest == &Sha256::digest(data)[..], "target state checksum");
        let (saved, state): (String, Self) = serde_json::from_slice(data)?;
        ensure!(saved == id, "wrong target state");
        Ok(state)
    }
    fn save(&self, path: &Path, id: &str) -> Result<()> {
        let data = serde_json::to_vec(&(id, self))?;
        ensure!(data.len() + 32 <= STATE_BYTES, "membership byte cap");
        let mut bytes = Sha256::digest(&data).to_vec();
        bytes.extend(data);
        fs_security::atomic_write_private(path, &bytes)?;
        Ok(())
    }
}

#[derive(Debug)]
struct BodyCap;
impl std::fmt::Display for BodyCap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scrape body byte cap")
    }
}
impl std::error::Error for BodyCap {}

impl Target {
    // Canonicalize before connecting. No DNS, proxy, credentials or redirects.
    fn endpoint(&self) -> Result<SocketAddr> {
        let host = self
            .url
            .strip_prefix("http://")
            .and_then(|s| s.strip_suffix("/metrics"))
            .context("expected http://IP:port/metrics")?;
        let addr = if let Some(port) = host.strip_prefix("localhost:") {
            SocketAddr::from(([127, 0, 0, 1], port.parse::<u16>()?))
        } else {
            host.parse::<SocketAddr>()?
        };
        ensure!(
            addr.port() != 0
                && (addr.ip().is_loopback()
                    || self.allow_non_loopback
                        && !addr.ip().is_unspecified()
                        && !addr.ip().is_multicast()),
            "unsafe target address"
        );
        Ok(addr)
    }

    fn scrape(&self, samples: &mut usize) -> Result<Points> {
        let limit = Duration::from_millis(self.timeout_ms);
        let start = Instant::now();
        let agent = ureq::Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .timeout_global(Some(limit))
            .build()
            .new_agent();
        let mut response = agent
            .get(format!("http://{}/metrics", self.endpoint()?))
            .header(
                "Accept",
                "application/openmetrics-text; version=1.0.0, text/plain; version=0.0.4",
            )
            .header("Accept-Encoding", "gzip")
            .call()
            .context("target HTTP error")?;
        ensure!(response.status() == 200, "target status");
        let headers = response.headers();
        let mime = headers
            .get("content-type")
            .map(|h| h.to_str())
            .transpose()?
            .unwrap_or("text/plain")
            .split(';')
            .next()
            .unwrap_or_default()
            .trim();
        let open = mime.eq_ignore_ascii_case("application/openmetrics-text");
        ensure!(
            open || mime.eq_ignore_ascii_case("text/plain"),
            "unsupported exposition"
        );
        let encoding = headers
            .get("content-encoding")
            .map(|h| h.to_str())
            .transpose()?
            .unwrap_or("identity")
            .to_ascii_lowercase();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .take(self.max_wire_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .context("target body error")?;
        ensure!(bytes.len() <= self.max_wire_bytes, BodyCap);
        if encoding == "gzip" {
            let mut out = Vec::new();
            flate2::read::MultiGzDecoder::new(bytes.as_slice())
                .take(self.max_expanded_bytes as u64 + 1)
                .read_to_end(&mut out)
                .context("invalid gzip")?;
            bytes = out;
        } else {
            ensure!(encoding == "identity", "unsupported encoding");
        }
        ensure!(bytes.len() <= self.max_expanded_bytes, BodyCap);
        ensure!(start.elapsed() < limit, "body timeout");
        let points = exposition::parse(self, std::str::from_utf8(&bytes)?, open, samples)?;
        // Reserve space for the fixed schedule and counters before claiming success.
        let mut size = 1024;
        for series in points.keys() {
            size += serde_json::to_vec(series)?.len() + 1;
            ensure!(size <= STATE_BYTES, "membership byte cap");
        }
        Ok(points)
    }

    pub fn run(&self, cfg: &Config) -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let path = cfg.state_dir.join(format!("prometheus-{}", self.id));
        let mut state = State::load(&path, &self.id).unwrap_or_else(|_| {
            // Missing membership (including first acquisition) is unknown.
            let hash = Sha256::digest(self.id.as_bytes());
            let phase = u64::from_be_bytes(hash[..8].try_into().unwrap()) % self.interval_ms;
            let now = now_epoch_ms();
            State {
                next_ms: now
                    + (phase + self.interval_ms - now % self.interval_ms) % self.interval_ms,
                gaps: 1,
                first_gap_ms: Some(now),
                ..State::default()
            }
        });
        loop {
            let now = now_epoch_ms();
            if now < state.next_ms {
                std::thread::sleep(Duration::from_millis(
                    (state.next_ms - now).min(self.interval_ms),
                ));
                continue;
            }
            let skipped = (now - state.next_ms) / self.interval_ms;
            state.first_gap_ms.get_or_insert(state.next_ms);
            state.missed = state.missed.saturating_add(skipped);
            state.gaps = state.gaps.saturating_add(skipped + 1);
            state.next_ms += (skipped + 1) * self.interval_ms;
            state.save(&path, &self.id)?;
            let start = Instant::now();
            let mut samples = 0;
            let result = self.scrape(&mut samples);
            let duration = start.elapsed().as_secs_f64();
            if let Err(error) = &result {
                eprintln!("prometheus {} scrape failed: {error}", self.id);
                state.failures.last_ms = Some(now);
                let counter = if samples > self.max_samples {
                    &mut state.failures.samples
                } else if error.is::<BodyCap>() {
                    &mut state.failures.bodies
                } else {
                    &mut state.failures.other
                };
                *counter = counter.saturating_add(1);
                state.save(&path, &self.id)?;
            }
            let success = result.is_ok();
            let points = result.unwrap_or_default();
            let run = Run {
                ms: now,
                duration,
                samples,
                success,
                points,
            };
            if let Err(error) = runtime.block_on(self.publish(cfg, &state, &run)) {
                eprintln!("prometheus {} delivery gap: {error}", self.id);
            } else {
                if success {
                    state.members = run.points.into_keys().collect();
                }
                state.active = success;
                state.gaps = 0;
                state.first_gap_ms = None;
                state.failures = Failures::default();
                state.missed = 0;
                state.save(&path, &self.id)?;
            }
            // Skip every tick that elapsed while busy, including delivery.
            let end = now_epoch_ms();
            if end >= state.next_ms {
                let missed = (end - state.next_ms) / self.interval_ms + 1;
                state.first_gap_ms.get_or_insert(state.next_ms);
                state.missed = state.missed.saturating_add(missed);
                state.gaps = state.gaps.saturating_add(missed);
                state.next_ms += missed * self.interval_ms;
                state.save(&path, &self.id)?;
            }
        }
    }

    async fn publish(&self, cfg: &Config, state: &State, run: &Run) -> Result<()> {
        let ns = run.ms * 1_000_000;
        let gauge = |name: &str, value: u64| {
            Series::synthetic(name).metric(&self.id, ns, json!({"asInt":value.to_string()}))
        };
        let added = run
            .points
            .keys()
            .filter(|key| !state.members.contains(key))
            .count();
        let mut evidence = vec![
            gauge("scrape_interval_ms", self.interval_ms),
            gauge("scrape_expected_ms", state.next_ms - self.interval_ms),
            gauge("up", u64::from(run.success)),
            Series::synthetic("scrape_duration_seconds").metric(
                &self.id,
                ns,
                json!({"asDouble":run.duration}),
            ),
            gauge("scrape_samples_scraped", run.samples as u64),
            gauge("scrape_series_added", added as u64),
            gauge("scrape_missed", state.missed),
            gauge("scrape_gaps", state.gaps - 1),
        ];
        if state.gaps > 1 {
            evidence.push(gauge(
                "scrape_gap_start_ms",
                state.first_gap_ms.unwrap_or(run.ms),
            ));
        }
        if let Some(ms) = state.failures.last_ms {
            evidence.extend([
                gauge("scrape_last_failure_ms", ms),
                gauge("scrape_body_rejections", state.failures.bodies),
                gauge("scrape_sample_rejections", state.failures.samples),
                gauge("scrape_target_errors", state.failures.other),
            ]);
        }
        let mut delivery = transport::Metrics::default();
        send(cfg, &mut delivery, evidence.into_iter()).await?;
        let data = run.points.iter().flat_map(|(key, points)| {
            points
                .iter()
                .map(move |p| key.metric(&self.id, ns, p.clone()))
        });
        let markers = state
            .members
            .iter()
            .filter(|k| state.active && !run.points.contains_key(k))
            .map(|key| {
                key.metric(
                    &self.id,
                    ns,
                    json!({"flags":vela_core::raw::FLAG_NO_RECORDED_VALUE}),
                )
            });
        send(cfg, &mut delivery, data.chain(markers)).await?;
        send(
            cfg,
            &mut delivery,
            std::iter::once(gauge("scrape_complete", u64::from(run.success))),
        )
        .await
    }
}

struct Run {
    ms: u64,
    duration: f64,
    samples: usize,
    success: bool,
    points: Points,
}

async fn send(
    cfg: &Config,
    delivery: &mut transport::Metrics,
    metrics: impl Iterator<Item = Value>,
) -> Result<()> {
    const PREFIX:&[u8]=br#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"prometheus"}}]},"scopeMetrics":[{"scope":{"name":"vela.pull"},"metrics":["#;
    const END: &[u8] = b"]}]}]}";
    let mut body = PREFIX.to_vec();
    let mut count = 0;
    for metric in metrics {
        let bytes = serde_json::to_vec(&metric)?;
        ensure!(
            PREFIX.len() + bytes.len() + END.len() <= BATCH_BYTES,
            "oversize metric"
        );
        // Serve bounds the decoded JSON tree by twice the wire length
        // with a 256 KiB floor. Small, label-heavy points expand far more
        // than 2x. Keep normal batches inside that floor.
        if count == vela_otlp::MAX_ITEMS_PER_REQUEST
            || count > 0 && body.len() + 1 + bytes.len() + END.len() > 24 * 1024
        {
            body.extend(END);
            delivery.submit(cfg, &body).await?;
            body = PREFIX.to_vec();
            count = 0;
        }
        if count > 0 {
            body.push(b',');
        }
        body.extend(bytes);
        count += 1;
    }
    if count > 0 {
        body.extend(END);
        delivery.submit(cfg, &body).await?;
    }
    Ok(())
}
