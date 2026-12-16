//! Offline snapshots, and retention pins through the stream owner's locks or a
//! running daemon's `[pins_api]`.
use anyhow::{Context, Result, anyhow, ensure};
use clap::{Args, Subcommand};
use clio_core::{
    assertion::TargetRef,
    protocol::TimeRange,
    snapshot::{MAX_SNAPSHOT_PINS, SNAPSHOT_TOO_LARGE, SnapshotFrontierV1, TargetFrontierV1},
};
use clio_fs::{
    artifacts,
    pins::{self, Limits, Request},
};
use clio_query::{QueryContext, capture_frontier, verify_frontier};
use clio_server::pins::Client;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    io::{self, Read},
    path::PathBuf,
};

#[derive(Args)]
pub struct Place {
    #[arg(long, required_unless_present = "api_url")]
    data_dir: Option<PathBuf>,
    /// `clio.toml` whose storage limits govern offline pins.
    #[arg(long, conflicts_with = "api_url")]
    config: Option<PathBuf>,
    /// Origin of a running `[pins_api]`; HTTPS outside loopback.
    #[arg(long, requires = "token_file")]
    api_url: Option<String>,
    #[arg(long, requires = "api_url")]
    token_file: Option<PathBuf>,
}
#[derive(Args)]
pub struct Stream {
    #[arg(long, value_parser = ["logs", "traces"])]
    kind: String,
    #[arg(long)]
    stream: String,
}
#[derive(Subcommand)]
pub enum Snapshot {
    /// Print the current frontier; `--pin` also protects what it names.
    Capture {
        #[command(flatten)]
        place: Place,
        #[arg(long, default_value = "1h")]
        from: String,
        #[arg(long)]
        to: Option<String>,
        /// Hold every captured generation until the TTL expires.
        #[arg(long, requires = "ttl")]
        pin: bool,
        #[arg(long, requires = "pin")]
        ttl: Option<String>,
        #[arg(long, requires = "pin")]
        reason: Option<String>,
        /// Include these artifacts; `--pin` also keeps them until the TTL expires.
        #[arg(long, value_delimiter = ',')]
        artifact_id: Vec<String>,
        /// Also keep one assertion chain: `{"target":…,"key":…,"lineage_id":…}`.
        #[arg(long, requires = "pin")]
        pin_assertion: Vec<String>,
    },
    /// Exit 0 when reproducible, 3 when expired, 1 on error.
    Verify {
        #[arg(long)]
        data_dir: PathBuf,
        /// A captured document, a query result, or a bare frontier; `-` is stdin.
        #[arg(default_value = "-")]
        file: PathBuf,
        /// Start of the captured range, when the document does not carry one.
        #[arg(long)]
        from: Option<String>,
    },
}
#[derive(Subcommand)]
pub enum Pin {
    /// Protect existing generations from retention.
    Create {
        #[command(flatten)]
        place: Place,
        #[command(flatten)]
        stream: Stream,
        #[arg(long)]
        min_generation: u64,
        #[arg(long)]
        max_generation: u64,
        #[arg(long)]
        ttl: String,
        #[arg(long)]
        pin_id: Option<String>,
        #[arg(long)]
        reason: Option<String>,
        #[arg(long)]
        snapshot_id: Option<String>,
    },
    List {
        #[command(flatten)]
        place: Place,
        #[arg(long, value_parser = ["logs", "traces"])]
        kind: Option<String>,
        #[arg(long)]
        stream: Option<String>,
    },
    Release {
        #[command(flatten)]
        place: Place,
        #[command(flatten)]
        stream: Stream,
        pin_id: String,
    },
}

/// Pins belong to the stream owner: this process, or the daemon behind the API.
enum Owner {
    Offline(PathBuf, Limits),
    Live(Client),
}
impl Owner {
    fn open(place: &Place) -> Result<Self> {
        if let (Some(url), Some(token)) = (&place.api_url, &place.token_file) {
            return Ok(Self::Live(Client::new(url, token)?));
        }
        let limits = match &place.config {
            Some(path) => {
                clio_server::pins::limits(&toml::from_str(&std::fs::read_to_string(path)?)?)?
            }
            None => Limits::new(2 << 30),
        };
        Ok(Self::Offline(data_dir(place)?, limits))
    }
    fn create(&self, kind: &str, stream: &str, request: Request) -> Result<pins::ListedPin> {
        Ok(match self {
            Self::Offline(root, limits) => pins::ListedPin {
                pin: pins::create_offline(root, kind, stream, request, *limits)?,
                kind: kind.into(),
                stream: stream.into(),
            },
            Self::Live(api) => api.create(kind, stream, &request)?,
        })
    }
    fn release(&self, kind: &str, stream: &str, pin_id: &str) -> Result<()> {
        match self {
            Self::Offline(root, _) => Ok(pins::release_offline(root, kind, stream, pin_id)?),
            Self::Live(api) => api.release(kind, stream, pin_id),
        }
    }
}
fn data_dir(place: &Place) -> Result<PathBuf> {
    place.data_dir.clone().context("--data-dir required")
}

pub fn pin(action: Pin) -> Result<()> {
    let out = match action {
        Pin::Create {
            place,
            stream,
            min_generation,
            max_generation,
            ttl,
            pin_id,
            reason,
            snapshot_id,
        } => json!(Owner::open(&place)?.create(
            &stream.kind,
            &stream.stream,
            Request {
                min_generation,
                max_generation,
                ttl_ms: crate::parse_duration_ms(&ttl)?,
                pin_id,
                reason,
                snapshot_id,
            },
        )?),
        Pin::List {
            place,
            kind,
            stream,
        } => {
            let (kind, stream) = (kind.as_deref(), stream.as_deref());
            let pins = match Owner::open(&place)? {
                Owner::Offline(root, _) => pins::list(&root, kind, stream)?,
                Owner::Live(api) => api.list(kind, stream)?,
            };
            json!({ "pins": pins })
        }
        Pin::Release {
            place,
            stream,
            pin_id,
        } => {
            Owner::open(&place)?.release(&stream.kind, &stream.stream, &pin_id)?;
            json!({"released": pin_id})
        }
    };
    println!("{out}");
    Ok(())
}

/// What `capture` prints and `verify` reads back.
#[derive(Serialize, Deserialize)]
struct Document {
    range: TimeRange,
    snapshot: SnapshotFrontierV1,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Chain {
    target: TargetRef,
    key: String,
    lineage_id: String,
}

pub fn snapshot(action: Snapshot, now: u64) -> Result<()> {
    match action {
        Snapshot::Capture {
            place,
            from,
            to,
            pin,
            ttl,
            reason,
            artifact_id,
            pin_assertion,
        } => {
            let range = TimeRange {
                from_ms: crate::parse_ts_bound(Some(&from), now)?.unwrap_or(0),
                to_ms: crate::parse_ts_bound(to.as_deref(), now)?.unwrap_or(now),
            };
            let root = data_dir(&place).context("a snapshot reads a local store")?;
            let ctx = QueryContext {
                data_dir: Some(root.clone()),
                ..Default::default()
            };
            let snapshot = if pin {
                let hold = Hold {
                    ctx: &ctx,
                    range,
                    ttl_ms: crate::parse_duration_ms(ttl.as_deref().unwrap_or_default())?,
                    reason,
                    artifacts: &artifact_id,
                    chains: pin_assertion
                        .iter()
                        .map(|c| serde_json::from_str(c).context("invalid --pin-assertion"))
                        .collect::<Result<_>>()?,
                };
                hold.capture(&Owner::open(&place)?, &root)?
            } else {
                capture_frontier(&ctx, range, &artifact_id)?
            };
            println!("{}", json!(Document { range, snapshot }));
        }
        Snapshot::Verify {
            data_dir,
            file,
            from,
        } => {
            let mut raw = vec![];
            let input: Box<dyn Read> = if file.as_os_str() == "-" {
                Box::new(io::stdin().lock())
            } else {
                Box::new(std::fs::File::open(&file)?)
            };
            input.take(1 << 20).read_to_end(&mut raw)?;
            let doc: serde_json::Value = serde_json::from_slice(&raw)?;
            let frontier: SnapshotFrontierV1 =
                serde_json::from_value(doc.get("snapshot").unwrap_or(&doc).clone())?;
            let from_ms = match from {
                Some(from) => crate::parse_ts_bound(Some(&from), now)?,
                None => doc["range"]["from_ms"].as_u64(),
            }
            .context("the document has no range; pass --from")?;
            let ctx = QueryContext {
                data_dir: Some(data_dir),
                ..Default::default()
            };
            let reasons = verify_frontier(&ctx, &frontier, from_ms)?;
            let ok = reasons.is_empty();
            println!(
                "{}",
                json!({"snapshot_id":frontier.snapshot_id,
                    "snapshot_status":if ok {"reproducible"} else {"snapshot_expired"},
                    "snapshot_reasons":reasons})
            );
            if !ok {
                crate::exit_with_meta(3);
            }
        }
    }
    Ok(())
}

struct Hold<'a> {
    ctx: &'a QueryContext,
    range: TimeRange,
    ttl_ms: u64,
    reason: Option<String>,
    artifacts: &'a [String],
    chains: Vec<Chain>,
}
/// Everything newly held, so a failure releases exactly that.
#[derive(Default)]
struct Held {
    streams: Vec<pins::ListedPin>,
    assertions: Vec<String>,
    refs: Vec<String>,
}
impl Hold<'_> {
    /// Pin first, capture second, then verify under the pins. Data that rotates
    /// or expires between the steps only costs another attempt.
    fn capture(&self, owner: &Owner, root: &std::path::Path) -> Result<SnapshotFrontierV1> {
        let mut last = anyhow!("snapshot unstable");
        for _ in 0..3 {
            let mut held = Held::default();
            match self.attempt(owner, root, &mut held) {
                Ok(snapshot) => return Ok(snapshot),
                Err(e) => {
                    let retry = matches!(
                        e.to_string().as_str(),
                        pins::GENERATION_NOT_FOUND | "snapshot unstable"
                    );
                    release(&held, owner, root);
                    if !retry {
                        return Err(e);
                    }
                    last = e;
                }
            }
        }
        Err(last)
    }
    fn attempt(
        &self,
        owner: &Owner,
        root: &std::path::Path,
        held: &mut Held,
    ) -> Result<SnapshotFrontierV1> {
        let draft = capture_frontier(self.ctx, self.range, self.artifacts)?;
        let wanted = || {
            draft.targets.iter().flat_map(|t| &t.streams).flat_map(|s| {
                s.generation_ranges
                    .iter()
                    .map(move |r| (s.stream_id.as_str(), *r))
            })
        };
        ensure!(wanted().count() <= MAX_SNAPSHOT_PINS, SNAPSHOT_TOO_LARGE);
        for (id, (min_generation, max_generation)) in wanted() {
            let (kind, stream) = id.split_once('/').context("invalid stream")?;
            held.streams.push(owner.create(
                kind,
                stream,
                Request {
                    min_generation,
                    max_generation,
                    ttl_ms: self.ttl_ms,
                    reason: self.reason.clone(),
                    ..Default::default()
                },
            )?);
        }
        // Names are unique to this attempt, so a rollback frees nothing else.
        let unique = format!("{}-{}", draft.snapshot_id, std::process::id());
        if !self.chains.is_empty() {
            let mut store =
                clio_fs::assertions::Owner::open(root, clio_fs::assertions::Limits::default())?;
            for (i, c) in self.chains.iter().enumerate() {
                let id = format!("{unique}-{i}");
                store.pin(
                    "default",
                    &id,
                    Some((c.target.clone(), c.key.clone(), c.lineage_id.clone())),
                )?;
                held.assertions.push(id);
            }
        }
        if !self.artifacts.is_empty() {
            let mut store = artifacts::Store::open(root, artifacts::Limits::default())?;
            for (i, id) in self.artifacts.iter().enumerate() {
                let ref_id = format!("{unique}-{i}");
                store.bind(
                    "default",
                    artifacts::Binding {
                        ref_id: ref_id.clone(),
                        artifact_id: id.clone(),
                        expires_ms: clio_fs::now_epoch_ms().saturating_add(self.ttl_ms),
                    },
                )?;
                held.refs.push(ref_id);
            }
        }
        let mut snapshot = capture_frontier(self.ctx, self.range, self.artifacts)?;
        snapshot.pin_ids = held.streams.iter().map(|p| p.pin.pin_id.clone()).collect();
        snapshot.pin_ids.sort();
        ensure!(
            covered(&snapshot.targets, &held.streams)
                && verify_frontier(self.ctx, &snapshot, self.range.from_ms)?.is_empty(),
            "snapshot unstable"
        );
        Ok(snapshot)
    }
}
/// Is every captured generation inside one of the pins?
fn covered(targets: &[TargetFrontierV1], held: &[pins::ListedPin]) -> bool {
    targets.iter().flat_map(|t| &t.streams).all(|s| {
        s.generation_ranges.iter().all(|(a, b)| {
            held.iter().any(|p| {
                s.stream_id.split_once('/') == Some((p.kind.as_str(), p.stream.as_str()))
                    && p.pin.min_generation <= *a
                    && *b <= p.pin.max_generation
            })
        })
    })
}
/// Undo a partial hold. Whatever cannot be released still expires by itself,
/// except assertion pins, so every failure is reported.
fn release(held: &Held, owner: &Owner, root: &std::path::Path) {
    let warn = |id: &str, r: Result<()>| {
        if let Err(e) = r {
            eprintln!("clio: could not release {id}: {e}");
        }
    };
    for p in &held.streams {
        warn(
            &p.pin.pin_id,
            owner.release(&p.kind, &p.stream, &p.pin.pin_id),
        );
    }
    for id in &held.assertions {
        warn(
            id,
            clio_fs::assertions::Owner::open(root, clio_fs::assertions::Limits::default())
                .and_then(|mut s| s.pin("default", id, None))
                .map_err(Into::into),
        );
    }
    for id in &held.refs {
        warn(
            id,
            artifacts::Store::open(root, artifacts::Limits::default())
                .and_then(|mut s| s.unbind("default", id))
                .map_err(Into::into),
        );
    }
}
