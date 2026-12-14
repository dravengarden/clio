//! One local journal per private state directory. No collector configuration.
mod journal;
mod transport;

use anyhow::{Context, Result, bail, ensure};
use clio_fs::fs_security;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{io::Read, path::PathBuf, time::Duration};

#[derive(clap::Args)]
pub struct Args {
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    action: Option<Action>,
}

#[derive(clap::Subcommand)]
enum Action {
    /// Validate independent pull configuration without connecting or writing.
    Check,
    /// Acknowledge a durable gap and restart from the oldest available entry.
    Rebase {
        #[arg(long)]
        source: String,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    source: String,
    socket: PathBuf,
    state_dir: PathBuf,
    journalctl: Option<PathBuf>,
    pull_unit: String,
    serve_unit: String,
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
            ensure!(source == self.source, "checkpoint source mismatch");
            Ok(state)
        };
        parse().unwrap_or_else(|_| {
            State::GapPending("missing, damaged or mismatched checkpoint".into())
        })
    }

    async fn record_gap(&self, reason: &str) -> Result<()> {
        self.save(&State::GapPending(reason.into()))?;
        transport::submit(
            self,
            vec![json!({
                "eventName":"clio.pull.gap", "severityNumber":17,
                "timeUnixNano":(clio_fs::now_epoch_ms()*1_000_000).to_string(),
                "body":{"stringValue":reason},
                "attributes":[{"key":"journal.source","value":{"stringValue":self.source}}]
            })],
        )
        .await
        .context("journal gap pending durable evidence")?;
        self.save(&State::Gap(reason.into()))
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
        let mut previous = match state {
            State::GapPending(ref reason) | State::Gap(ref reason) => {
                if matches!(state, State::GapPending(_)) {
                    self.record_gap(reason).await?;
                }
                ensure!(
                    rebase,
                    "journal gap: {reason}. Explicit pull rebase required"
                );
                self.save(&State::Start)?;
                return Ok(());
            }
            State::Start => None,
            State::After(p) => Some(p),
        };
        ensure!(!rebase, "no recorded journal gap to rebase");
        loop {
            match journal::read(self, previous.as_ref()).await? {
                journal::Group::Gap(reason) => {
                    self.record_gap(reason).await?;
                    bail!("journal gap: {reason}. Explicit pull rebase required")
                }
                journal::Group::Batch(records, last) => {
                    if !records.is_empty() {
                        transport::submit(self, records).await?;
                    }
                    self.save(&State::After(last.clone()))?;
                    previous = Some(last);
                }
                journal::Group::Idle => tokio::time::sleep(Duration::from_secs(1)).await,
            }
        }
    }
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
    ensure!(
        !cfg.source.is_empty()
            && cfg.source.len() <= 128
            && cfg
                .source
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
        "invalid source"
    );
    for unit in [&cfg.pull_unit, &cfg.serve_unit] {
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
    match &args.action {
        Some(Action::Check) => return Ok(()),
        Some(Action::Rebase { source }) => ensure!(*source == cfg.source, "unknown source"),
        None => {}
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(cfg.acquire(args.action.is_some()))
}
