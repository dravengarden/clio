//! Independent journal and Prometheus adapters sharing a private state directory.
mod exposition;
mod journal;
mod probe;
mod prometheus;
mod recovery;
mod transport;

use anyhow::{Context, Result, bail, ensure};
use recovery::{Class, Failure};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{io::Read, path::PathBuf, time::Duration};
use vela_fs::fs_security;

#[derive(clap::Args)]
#[command(after_long_help = r#"Prometheus-only pull.toml example

socket = "/run/vela/pull.sock"
state_dir = "/var/lib/vela-pull"

[[prometheus]]
id = "node"
url = "http://127.0.0.1:9100/metrics"
interval_ms = 15000
timeout_ms = 5000

Append up to 16 target tables after any journal settings. Each target has one
worker. Use a literal IP or localhost and an explicit port. Non-loopback IPs
require allow_non_loopback = true. Redirects and proxies are disabled.

Per-target defaults are max_wire_bytes = 1048576, max_expanded_bytes = 4194304,
max_samples = 10000, max_series = 10000, max_labels = 32 and max_label_bytes = 1024.
The target_id label and the up and scrape_* metrics are reserved. Run under a
separate account with private state and delegated socket access. Journal access
is needed only with source, pull_unit and serve_unit configured."#)]
pub struct Args {
    #[arg(long)]
    meta: bool,
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    action: Option<Action>,
}

#[derive(clap::Subcommand)]
enum Action {
    /// Validate independent pull configuration without connecting or writing.
    Check,
    /// Report how far journal acquisition is behind. Exits 1 when unhealthy.
    Status {
        /// Longest accepted time since the end of the journal was last reached.
        #[arg(long, default_value = "15m", value_parser = vela_server::parse_duration_ms)]
        max_behind: u64,
        #[arg(long)]
        json: bool,
    },
    /// Acknowledge a durable gap and restart from the oldest available entry.
    Rebase {
        #[arg(long)]
        source: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    #[serde(default)]
    probe: Vec<probe::Probe>,
    #[serde(default)]
    job: Vec<vela_query::jobs::Profile>,
    source: Option<String>,
    #[serde(default)]
    prometheus: Vec<prometheus::Target>,
    socket: PathBuf,
    state_dir: PathBuf,
    journalctl: Option<PathBuf>,
    pull_unit: Option<String>,
    serve_unit: Option<String>,
    child_timeout_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Position {
    cursor: String,
    boot_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum State {
    Start,
    After(Position),
    GapPending(String),
    Gap(String),
}

impl Config {
    fn save(&self, state: &State) -> Result<()> {
        let payload = serde_json::to_vec(&(&self.source, state))?;
        let mut bytes = Sha256::digest(&payload).to_vec();
        bytes.extend(payload);
        fs_security::atomic_write_private(&self.state_dir.join("checkpoint"), &bytes)?;
        Ok(())
    }

    fn load(&self, initialized: bool) -> State {
        let parse = || -> Result<State> {
            let bytes = match fs_security::read_private_file_bounded(
                &self.state_dir.join("checkpoint"),
                16384,
            ) {
                Ok(b) => b,
                Err(e) if !initialized && e.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(State::Start);
                }
                Err(e) => return Err(e.into()),
            };
            let (digest, data) = bytes.split_at_checked(32).context("short checkpoint")?;
            ensure!(digest == &Sha256::digest(data)[..], "checkpoint checksum");
            let (source, state): (String, State) = serde_json::from_slice(data)?;
            ensure!(Some(source) == self.source, "checkpoint source mismatch");
            Ok(state)
        };
        parse().unwrap_or_else(|_| {
            State::GapPending("missing, damaged or mismatched checkpoint".into())
        })
    }

    async fn record_gap(&self, reason: &str) -> Result<(), Failure> {
        self.save(&State::GapPending(reason.into()))
            .map_err(Failure::uncertain)?;
        transport::submit(
            self,
            vec![json!({
                "eventName":"vela.pull.gap", "severityNumber":17,
                "timeUnixNano":(vela_fs::now_epoch_ms()*1_000_000).to_string(),
                "body":{"stringValue":reason},
                "attributes":[{"key":"journal.source","value":{"stringValue":self.source}}]
            })],
        )
        .await
        .map_err(|f| f.context("journal gap pending durable evidence"))?;
        self.save(&State::Gap(reason.into()))
            .map_err(Failure::uncertain)
    }

    async fn acquire(&self, rebase: bool) -> Result<()> {
        fs_security::ensure_private_dir(&self.state_dir)?;
        let lock = fs_security::open_private_file_rw(&self.state_dir.join("pull.lock"), true)?;
        lock.try_lock().context("pull checkpoint already locked")?;
        let initialized = lock.metadata()?.len() != 0;
        let state = self.load(initialized);
        if !initialized {
            self.save(&state)?;
            lock.set_len(1)?;
            lock.sync_all()?;
        }
        if rebase {
            let (State::GapPending(reason) | State::Gap(reason)) = &state else {
                bail!("no recorded journal gap to rebase");
            };
            if matches!(state, State::GapPending(_)) {
                self.record_gap(reason).await.map_err(|f| f.error)?;
            }
            return self.save(&State::Start);
        }
        let reporter = recovery::Reporter::start(self);
        let mut work = std::pin::pin!(self.work(state, &reporter));
        loop {
            if let Ok(error) = tokio::time::timeout(recovery::HEARTBEAT, work.as_mut()).await {
                return Err(error);
            }
            reporter.write();
        }
    }

    /// Acquires until a failure that must not be retried.
    async fn work(&self, mut state: State, reporter: &recovery::Reporter<'_>) -> anyhow::Error {
        let mut pace = recovery::Pace::new();
        loop {
            let started = vela_fs::now_epoch_ms();
            let failure = match self.step(&mut state).await {
                Ok(step) => {
                    pace.reset();
                    reporter.progress((step != Step::More).then_some(started));
                    if step == Step::Idle {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    continue;
                }
                Err(failure) => failure,
            };
            let pause = pace.next(&failure);
            reporter.failed(failure.class, pause.is_some());
            let Some(pause) = pause else {
                return failure.error;
            };
            eprintln!(
                "journal {:?}: {}. Retrying in {} ms",
                failure.class,
                failure.error,
                pause.as_millis()
            );
            tokio::time::sleep(pause).await;
        }
    }

    /// Forwards one group from the saved position. `state` changes only after
    /// the matching checkpoint is durable, so a retry rereads the same entries.
    async fn step(&self, state: &mut State) -> Result<Step, Failure> {
        let gap = |reason: &str| {
            Failure::new(
                Class::Gap,
                anyhow::anyhow!("journal gap: {reason}. Explicit pull rebase required"),
            )
        };
        let previous = match state {
            State::Gap(reason) => return Err(gap(reason)),
            State::GapPending(reason) => {
                self.record_gap(reason).await?;
                return Err(gap(reason));
            }
            State::Start => None,
            State::After(position) => Some(&*position),
        };
        match journal::read(self, previous)
            .await
            .map_err(Failure::undelivered)?
        {
            journal::Group::Gap(reason) => {
                // A retry must deliver this evidence instead of reading again.
                *state = State::GapPending(reason.into());
                self.record_gap(reason).await?;
                Err(gap(reason))
            }
            journal::Group::Batch { records, last, end } => {
                let count = records.len();
                if count > 0 {
                    transport::submit(self, records).await?;
                }
                let next = State::After(last);
                self.save(&next).map_err(Failure::uncertain)?;
                if count > 0 {
                    vela_meta::emit(vela_meta::Event::Ingest(count as u64));
                }
                *state = next;
                Ok(if end { Step::CaughtUp } else { Step::More })
            }
            journal::Group::Idle => Ok(Step::Idle),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    More,
    CaughtUp,
    Idle,
}

pub fn run(args: Args) -> Result<()> {
    let mut data = String::new();
    std::fs::File::open(args.config.context("--config required")?)?
        .take(65537)
        .read_to_string(&mut data)?;
    ensure!(data.len() <= 65536, "pull config too large");
    let cfg: Config = toml::from_str(&data)
        .map_err(|_| anyhow::anyhow!("invalid pull TOML or unexpected field"))?;
    ensure!(
        cfg.socket.is_absolute()
            && cfg.state_dir.is_absolute()
            && cfg.journalctl.as_ref().is_none_or(|p| p.is_absolute()),
        "absolute paths required"
    );
    prometheus::validate(&cfg.prometheus)?;
    probe::validate(&cfg.probe)?;
    vela_query::jobs::validate(&cfg.job)?;
    if let Some(source) = &cfg.source {
        ensure!(prometheus::valid_id(source), "invalid source");
        let pull = cfg.pull_unit.as_ref().context("missing pull_unit")?;
        let serve = cfg.serve_unit.as_ref().context("missing serve_unit")?;
        for unit in [pull, serve] {
            ensure!(
                unit.len() <= 255
                    && unit.len() > 8
                    && unit.ends_with(".service")
                    && !unit.contains(['/', ' ', '\n']),
                "invalid unit"
            );
        }
        ensure!(
            cfg.pull_unit != cfg.serve_unit
                && (1..=30000).contains(&cfg.child_timeout_ms.unwrap_or(5000)),
            "invalid units or child timeout"
        );
    } else {
        ensure!(
            !cfg.probe.is_empty() || !cfg.prometheus.is_empty(),
            "no pull adapters"
        );
        ensure!(
            cfg.journalctl.is_none()
                && cfg.pull_unit.is_none()
                && cfg.serve_unit.is_none()
                && cfg.child_timeout_ms.is_none(),
            "journal fields require source"
        );
    }
    match &args.action {
        Some(Action::Check) => return Ok(()),
        Some(Action::Status { max_behind, json }) => {
            ensure!(cfg.source.is_some(), "status requires a journal source");
            if !recovery::report(&cfg, *max_behind, *json) {
                std::process::exit(1);
            }
            return Ok(());
        }
        Some(Action::Rebase { source }) => {
            ensure!(Some(source) == cfg.source.as_ref(), "unknown source");
        }
        None => {}
    }
    if args.meta && args.action.is_none() {
        fs_security::ensure_private_dir(&cfg.state_dir)?;
        vela_meta::start(&cfg.state_dir, vela_meta::Role::Pull, &[])?;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    if (cfg.probe.is_empty() && cfg.prometheus.is_empty()) || args.action.is_some() {
        return runtime.block_on(cfg.acquire(args.action.is_some()));
    }
    fs_security::ensure_private_dir(&cfg.state_dir)?;
    let lock = fs_security::open_private_file_rw(&cfg.state_dir.join("prometheus.lock"), true)?;
    lock.try_lock().context("prometheus state already locked")?;
    // Dedicated workers isolate synchronous HTTP, decompression and checkpoint sync.
    let cfg = std::sync::Arc::new(cfg);
    std::thread::scope(|scope| {
        if !cfg.probe.is_empty() {
            scope.spawn(|| probe::run(&cfg));
        }
        for target in &cfg.prometheus {
            scope.spawn(|| {
                if let Err(error) = target.run(&cfg) {
                    eprintln!("prometheus {} stopped: {error}", target.id);
                }
            });
        }
        if cfg.source.is_some()
            && let Err(error) = runtime.block_on(cfg.acquire(false))
        {
            eprintln!("journal stopped: {error}");
            return Err(error);
        }
        bail!("all pull adapters stopped")
    })
}
