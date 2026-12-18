use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::PathBuf;
use vela_core::{Filter, QuerySpec, Row, Severity, WebhookEvent};
use vela_fs::{
    AggregateSpec, MetricJob, MetricsQuery, Policy, aggregate_dir_paced, maintain_dir,
    now_epoch_ms, read_metrics_paced, stats_dir, stats_dir_paced, tail_dir,
};
use vela_server::{
    DeliveryOutcome, RemotePipeline, check_config_file, load_and_check_config_file,
    send_test_webhook, start_server,
};
use vela_sources::{
    AnySource, ChainMode, FieldMap, JournaldSource, LogFsSource, NdjsonFileSource, SourceChain,
    SourcesConfig,
};

mod artifact;
mod compute;
mod errors;
mod ingest;
mod metric;
mod pins;
mod protocol;
#[cfg(target_os = "linux")]
mod pull;
mod trace;

#[derive(Parser)]
#[command(
    name = "vela",
    version,
    about = "Fast, low-footprint CLI for segmented local logs, multi-source queries, streaming aggregation, and tiered events"
)]
struct Cli {
    #[arg(long, global = true)]
    meta_report: bool,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, ValueEnum)]
enum ModeArg {
    Fallback,
    Fanout,
}

#[derive(Clone, Copy, ValueEnum)]
enum ValidateKind {
    /// An outbound signed webhook event (`spec/openapi.yaml`).
    WebhookEvent,
    /// A legacy (0.1) row.
    LegacyRow,
    Sources,
}

#[derive(Subcommand)]
enum WebhookCommand {
    /// Send a signed synthetic `kind: "test"` event to a configured `[[remote.webhook]]` sink.
    Test {
        /// Path to `vela.toml` (defaults to `VELA_CONFIG`, falling back to `CLIO_CONFIG`).
        #[arg(long, env = "VELA_CONFIG")]
        config: Option<PathBuf>,
        /// Name of the `[[remote.webhook]]` sink to test.
        #[arg(long, alias = "name")]
        sink: String,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Validate a candidate `vela.toml` file before starting or replacing `vela serve`.
    Check {
        /// Path to the candidate TOML configuration file (defaults to `VELA_CONFIG`, falling back to `CLIO_CONFIG`).
        #[arg(long, alias = "config", env = "VELA_CONFIG")]
        file: Option<PathBuf>,
        /// Emit structured JSON diagnostics.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum Commands {
    /// Manage opaque, unsanitized payloads offline.
    Artifact(artifact::Args),
    /// Capture or verify a reproducible read frontier.
    #[command(subcommand)]
    Snapshot(pins::Snapshot),
    /// Manage durable retention pins on log and trace streams.
    #[command(subcommand)]
    Pin(pins::Pin),
    #[command(flatten)]
    Protocol(protocol::Command),
    /// Send local journal entries and Prometheus scrapes over a restricted Vela Unix socket.
    #[cfg(target_os = "linux")]
    Pull(pull::Args),
    /// Discover local or configured source log fields without sampling attribute values.
    Schema {
        #[command(flatten)]
        offline: compute::Offline,
        #[command(flatten)]
        scan: compute::Scan,
        #[arg(long)]
        json: bool,
    },
    /// Report the bounded offline execution profile.
    Capabilities {
        #[command(flatten)]
        offline: compute::Offline,
        #[arg(long)]
        json: bool,
    },
    /// Validate and admit configured live rules.
    Rule {
        #[command(subcommand)]
        action: compute::RuleAction,
    },
    /// Recompute logical transitions from retained evidence without dispatch.
    Replay(compute::Replay),
    /// Check, explain or execute a `PlanV1` document.
    Plan {
        #[command(subcommand)]
        action: compute::Action,
    },
    /// Query segmented local logs, NDJSON files, or multi-source backends.
    Query {
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Discover all service streams under a vela serve data directory.
        #[arg(long, conflicts_with_all=["dir","sources","files"])]
        data_dir: Option<PathBuf>,
        /// Query NDJSON files directly (read-only; `.zst` supported). Repeatable.
        #[arg(long = "file")]
        files: Vec<PathBuf>,
        /// Field mapping for --file, e.g. `time=ts,level=lvl,msg=message,service=app`.
        #[arg(long)]
        map: Option<String>,
        /// Boolean filter, e.g. `level >= warning and attributes.http.route =~ '^/v1'`.
        #[arg(long)]
        filter: Option<String>,
        /// Source configuration (defaults to `VELA_SOURCES` unless --data-dir is explicit).
        #[arg(long)]
        sources: Option<PathBuf>,
        #[arg(long)]
        journald_fallback: bool,
        #[arg(long, value_enum, default_value = "fallback")]
        mode: ModeArg,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        to: Option<String>,
        #[arg(long)]
        level: Option<String>,
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        code: Option<String>,
        #[arg(long)]
        contains: Option<String>,
        #[arg(long = "where")]
        field_filters: Vec<String>,
        #[arg(long, default_value_t = 200)]
        limit: usize,
        #[arg(long, default_value_t = 262_144)]
        max_bytes: usize,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
    },
    /// Stream-aggregate logs by fields/buckets and optionally emit metric intervals.
    Agg {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value = "service,level")]
        group_by: String,
        #[arg(long)]
        bucket: Option<String>,
        #[arg(long)]
        metric_field: Option<String>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        to: Option<String>,
        #[arg(long)]
        level: Option<String>,
        #[arg(long)]
        service: Option<String>,
        /// Boolean filter applied before grouping.
        #[arg(long)]
        filter: Option<String>,
        #[arg(long, default_value_t = 50)]
        top: usize,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
        /// Write metric interval files instead of printing groups.
        #[arg(long, requires_all = ["out", "emitter"])]
        emit_metrics: bool,
        /// Metrics directory (owned while emitting; never a log stream).
        #[arg(long)]
        out: Option<PathBuf>,
        /// Emitter id; a changed job needs a new id.
        #[arg(long)]
        emitter: Option<String>,
        /// Interval width for --emit-metrics (≥ 10s).
        #[arg(long, default_value = "60s")]
        interval: String,
        /// Metric name prefix for --emit-metrics.
        #[arg(long, default_value = "vela.logs")]
        metric_prefix: String,
        /// Series per metric and interval, including the overflow series.
        #[arg(long, default_value_t = 2000)]
        max_points: usize,
    },
    /// Query raw samples, inspect scrape coverage, or report interval totals.
    #[command(subcommand_negates_reqs = true)]
    Metrics {
        #[command(subcommand)]
        action: Option<metric::Action>,
        /// Vela data directory or `metrics/` directory written by `vela serve` / `vela agg --emit-metrics`.
        #[arg(long, alias = "data-dir")]
        dir: Option<PathBuf>,
        #[arg(long)]
        emitter: Option<String>,
        /// Metric names to keep (repeatable).
        #[arg(long)]
        name: Vec<String>,
        #[arg(long, default_value = "1h")]
        from: String,
        #[arg(long)]
        to: Option<String>,
        /// Add series of different emitters together.
        #[arg(long)]
        combine_emitters: bool,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
    },
    /// Inspect storage usage, segment counts, and retention stats for a stream directory.
    Stats {
        #[arg(long)]
        dir: PathBuf,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
    },
    /// Print the newest records from a local stream directory.
    Tail {
        #[arg(long)]
        dir: PathBuf,
        #[arg(short = 'n', long, default_value_t = 50)]
        lines: usize,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
    },
    /// Run one-shot rotation, compression, and retention maintenance on a stream directory.
    Maintain {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        retain: Option<String>,
        #[arg(long)]
        rotate: Option<String>,
        #[arg(long)]
        segment_bytes: Option<u64>,
        #[arg(long)]
        max_bytes: Option<u64>,
        #[arg(long)]
        force_rotate: bool,
        /// Instead of maintenance, read every sealed segment in full and report
        /// which are damaged. It changes nothing, takes no lock, and runs while
        /// `vela serve` owns the stream.
        #[arg(long, conflicts_with_all = ["retain", "rotate", "segment_bytes", "max_bytes", "force_rotate"])]
        verify: bool,
        #[arg(long)]
        json: bool,
    },
    /// Run the local OTLP/HTTP receiver (`POST /v1/logs`, `/v1/metrics`, `/v1/traces`),
    /// local storage manager, `/healthz`, `/stats`, and configured remote sinks.
    Serve {
        #[arg(long)]
        meta_state_dir: Option<PathBuf>,
        /// Path to `vela.toml` (defaults to `VELA_CONFIG`, falling back to `CLIO_CONFIG`).
        #[arg(long, env = "VELA_CONFIG")]
        config: Option<PathBuf>,
    },
    /// Group and compare retained error evidence offline.
    Errors {
        #[command(subcommand)]
        command: errors::Command,
    },
    /// Correlate spans and logs for a single `trace_id` into one chronological timeline.
    Trace {
        /// 32-hex OpenTelemetry trace ID.
        trace_id: String,
        /// Vela data directory containing `logs/` and `traces/` streams.
        #[arg(long, default_value = "/var/lib/vela")]
        data_dir: PathBuf,
        /// Additional stream directories to scan. Repeatable.
        #[arg(long = "dir")]
        dirs: Vec<PathBuf>,
        /// Optional `sources.json` file to include alongside local stream directories.
        #[arg(long)]
        sources: Option<PathBuf>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        to: Option<String>,
        #[arg(long, default_value_t = 500)]
        limit: usize,
        #[command(flatten)]
        limits: compute::Options,
        #[arg(long)]
        json: bool,
    },
    /// Test outbound signed webhook sinks.
    Webhook {
        #[command(subcommand)]
        command: WebhookCommand,
    },
    /// Validate and inspect `vela.toml` configuration files.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Own a stream directory and append records read from files or stdin
    /// (best effort; prints a JSON summary on stderr).
    Ingest {
        /// Stream directory to own.
        #[arg(long, alias = "dir")]
        stream: PathBuf,
        #[arg(long, value_enum, default_value = "ndjson")]
        format: ingest::IngestFormat,
        /// Input files (stdin when none).
        files: Vec<PathBuf>,
    },
    /// Validate a JSON document against Vela contracts (webhook event, legacy row, or sources).
    Validate {
        #[arg(long, value_enum)]
        kind: ValidateKind,
        #[arg(long, default_value = "-")]
        file: String,
    },
}

fn parse_duration_ms(raw: &str) -> Result<u64> {
    let s = raw.trim();
    if let Ok(ms) = s.parse::<u64>() {
        return Ok(ms);
    }
    let (num, mult) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1_u64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1000_u64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000_u64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600_000_u64)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400_000_u64)
    } else {
        bail!("invalid duration `{raw}`");
    };
    Ok(num.parse::<u64>()?.saturating_mul(mult))
}

fn parse_ts_bound(raw: Option<&str>, now_ms: u64) -> Result<Option<u64>> {
    let Some(s) = raw else {
        return Ok(None);
    };
    let trimmed = s.trim();
    if let Ok(epoch) = trimmed.parse::<u64>() {
        return Ok(Some(epoch));
    }
    if let Some(epoch_ms) = vela_core::parse_rfc3339_ms(trimmed) {
        return Ok(Some(epoch_ms));
    }
    Ok(Some(now_ms.saturating_sub(parse_duration_ms(trimmed)?)))
}

fn diagnostic_window(from: Option<&str>, to: Option<&str>, now: u64) -> (Option<u64>, Option<u64>) {
    match (parse_ts_bound(from, now), parse_ts_bound(to, now)) {
        (Ok(start), Ok(end)) if start.zip(end).is_none_or(|(a, b)| a <= b) => (start, end),
        _ => {
            eprintln!("invalid diagnostic time window");
            crate::exit_with_meta(2)
        }
    }
}

fn resolve_config_arg(opt: Option<PathBuf>, flag: &str) -> PathBuf {
    use clap::CommandFactory;
    if let Some(path) = opt {
        return path;
    }
    if let Some(legacy) = std::env::var_os("CLIO_CONFIG")
        && !legacy.is_empty()
    {
        return PathBuf::from(legacy);
    }
    Cli::command()
        .error(
            clap::error::ErrorKind::MissingRequiredArgument,
            format!("the following required arguments were not provided:\n  {flag}"),
        )
        .exit()
}

fn discover_default_sources() -> Option<PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        for rel in ["vela/sources.json", "clio/sources.json"] {
            let p = PathBuf::from(&xdg).join(rel);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        for rel in [".config/vela/sources.json", ".config/clio/sources.json"] {
            let p = PathBuf::from(&home).join(rel);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    for sys in ["/etc/vela/sources.json", "/etc/clio/sources.json"] {
        let p = PathBuf::from(sys);
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

fn parse_field_filters(items: &[String]) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for item in items {
        let Some((k, v)) = item.split_once('=') else {
            bail!("--where expects key=value, got `{item}`");
        };
        map.insert(k.to_owned(), v.to_owned());
    }
    Ok(map)
}

fn read_input(file: Option<&PathBuf>) -> Result<String> {
    match file {
        Some(p) if p.as_os_str() != "-" => Ok(std::fs::read_to_string(p)?),
        _ => {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            Ok(buf)
        }
    }
}

/// `agg`, `stats` and `tail` read one stream. Its parent would look empty.
fn one_stream(dir: &std::path::Path) -> anyhow::Result<()> {
    if let Ok(Some(stream)) = vela_fs::stream_inside(dir) {
        bail!(
            "{} holds several streams; name one, such as {}",
            dir.display(),
            stream.display()
        );
    }
    Ok(())
}

static REPORT: std::sync::OnceLock<(std::time::Instant, bool)> = std::sync::OnceLock::new();
fn report(code: i32) {
    if let Some((start, enabled)) = REPORT.get()
        && (*enabled || code != 0)
    {
        let elapsed = start.elapsed().as_micros();
        let registry = vela_meta::enable();
        vela_meta::emit(vela_meta::Event::QueryMicros(elapsed as u64));
        eprintln!(
            "vela meta exit={code} elapsed_us={elapsed} {}",
            registry.summary()
        );
    }
}
fn exit_with_meta(code: i32) -> ! {
    report(code);
    std::process::exit(code)
}
fn main() -> Result<()> {
    let cli = Cli::parse();
    let _ = REPORT.set((std::time::Instant::now(), cli.meta_report));
    if cli.meta_report {
        vela_meta::enable();
    }
    let result = run(cli);
    report(i32::from(result.is_err()));
    result
}
fn run(cli: Cli) -> Result<()> {
    let now_ms = now_epoch_ms();
    match cli.command {
        Commands::Protocol(cmd) => protocol::run(cmd, now_ms)?,
        Commands::Artifact(args) => artifact::run(args)?,
        Commands::Snapshot(action) => pins::snapshot(action, now_ms)?,
        Commands::Pin(action) => pins::pin(action)?,
        #[cfg(target_os = "linux")]
        Commands::Pull(args) => pull::run(args)?,

        Commands::Schema { scan, offline, .. } => compute::schema(&scan, &offline)?,
        Commands::Capabilities { offline, .. } => compute::capabilities(&offline),
        Commands::Rule { action } => compute::rule(action),
        Commands::Replay(args) => compute::replay(&args)?,
        Commands::Plan { action } => compute::plan(action)?,
        Commands::Query {
            dir,
            data_dir,
            files,
            map,
            filter,
            sources,
            journald_fallback,
            mode,
            from,
            to,
            level,
            service,
            code,
            contains,
            field_filters,
            limit,
            max_bytes,
            limits,
            json,
        } => {
            let min_level = level
                .as_deref()
                .map(|l| Severity::parse(l).with_context(|| format!("unknown severity `{l}`")))
                .transpose()?;
            let spec = QuerySpec {
                from_ms: parse_ts_bound(from.as_deref(), now_ms)?,
                to_ms: parse_ts_bound(to.as_deref(), now_ms)?,
                min_level,
                service: service.clone(),
                code,
                contains,
                field_equals: parse_field_filters(&field_filters)?,
                filter: filter.as_deref().map(Filter::parse).transpose()?,
                limit,
                max_bytes,
            };
            let sources = if data_dir.is_none() {
                sources.or_else(|| {
                    std::env::var_os("VELA_SOURCES")
                        .or_else(|| std::env::var_os("CLIO_SOURCES"))
                        .map(PathBuf::from)
                })
            } else {
                None
            };
            let chain = if !files.is_empty() {
                let mut c = SourceChain::new();
                let field_map = map.as_deref().map(FieldMap::parse).transpose()?;
                c.push(AnySource::NdjsonFile(NdjsonFileSource::new(
                    "file",
                    files,
                    field_map.unwrap_or_default(),
                )));
                c
            } else if let Some(cfg) = sources {
                SourcesConfig::load(&cfg)?.build_chain()?
            } else if let Some(d) = data_dir.or(dir) {
                let mut c = SourceChain::new();
                c.push(AnySource::LogFs(LogFsSource::new("local-fs", d)));
                if journald_fallback {
                    c.push(AnySource::Journald(JournaldSource::new(
                        "journald", service,
                    )));
                }
                c
            } else if let Some(default_cfg) = discover_default_sources() {
                SourcesConfig::load(&default_cfg)?.build_chain()?
            } else {
                let mut c = SourceChain::new();
                c.push(AnySource::Journald(JournaldSource::new(
                    "journald", service,
                )));
                c
            };
            let result = chain.query_limited(
                &spec,
                &limits.interactive(),
                match mode {
                    ModeArg::Fallback => ChainMode::Fallback,
                    ModeArg::Fanout => ChainMode::FanOut,
                },
            );
            if json {
                println!("{}", serde_json::to_string_pretty(&result)?);
            } else {
                for rec in &result.records {
                    println!(
                        "{} {:8} {} {} {}",
                        rec.ts_ms,
                        rec.level.as_str(),
                        rec.service,
                        rec.code.as_deref().unwrap_or("-"),
                        rec.msg
                    );
                }
                eprintln!(
                    "# coverage={} records={} truncated={}",
                    serde_json::to_value(result.coverage)?
                        .as_str()
                        .unwrap_or_default(),
                    result.records.len(),
                    result.truncated
                );
                for reason in &result.reasons {
                    eprintln!("# {reason}");
                }
            }
            // 0 complete, 3 partial or unverified, 1 no source answered.
            let code = result.coverage.exit_code();
            if code != 0 {
                crate::exit_with_meta(code);
            }
        }
        Commands::Agg {
            dir,
            group_by,
            bucket,
            metric_field,
            from,
            to,
            level,
            service,
            filter,
            top,
            limits,
            json,
            emit_metrics,
            out,
            emitter,
            interval,
            metric_prefix,
            max_points,
        } => {
            let min_level = level
                .as_deref()
                .map(|l| Severity::parse(l).with_context(|| format!("unknown severity `{l}`")))
                .transpose()?;
            let bucket_ms = bucket.as_deref().map(parse_duration_ms).transpose()?;
            let dims: Vec<String> = group_by
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            let spec = QuerySpec {
                from_ms: parse_ts_bound(from.as_deref(), now_ms)?,
                to_ms: parse_ts_bound(to.as_deref(), now_ms)?,
                min_level,
                service,
                filter: filter.as_deref().map(Filter::parse).transpose()?,
                ..QuerySpec::default()
            };
            one_stream(&dir)?;
            if emit_metrics {
                let (Some(out), Some(emitter)) = (out, emitter) else {
                    bail!("--emit-metrics needs --out and --emitter");
                };
                let mut job = MetricJob::new(&emitter, parse_duration_ms(&interval)?);
                job.name_prefix = metric_prefix;
                job.group_by = dims;
                job.metric_field = metric_field;
                job.max_points_per_metric = max_points;
                job.filter = spec.clone();
                let report = vela_fs::emit_metrics_paced(
                    &[dir],
                    &out,
                    &job,
                    now_ms,
                    (spec.from_ms, spec.to_ms),
                    &limits.interactive(),
                )?;
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Ok(());
            }
            let res = aggregate_dir_paced(
                &dir,
                &AggregateSpec {
                    filter: spec,
                    group_by: dims,
                    bucket_ms,
                    metric_field,
                    top,
                },
                &limits.interactive(),
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&res)?);
            } else {
                println!(
                    "scanned={} matched={} segments_scanned={} segments_pruned={}",
                    res.scanned_records,
                    res.matched_records,
                    res.segments_scanned,
                    res.segments_pruned
                );
                for g in &res.groups {
                    let key_str = g
                        .key
                        .iter()
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    let metric_str = g.metric.as_ref().map_or_else(String::new, |m| {
                        format!(
                            " avg={:.2} p50={:.2} p95={:.2} p99={:.2}",
                            m.avg, m.p50, m.p95, m.p99
                        )
                    });
                    println!(
                        "{key_str} count={} errors={}{metric_str}",
                        g.count, g.error_count
                    );
                }
            }
            if res.coverage != vela_core::Coverage::Complete {
                eprintln!("# partial: {}", res.reasons.join("; "));
                crate::exit_with_meta(res.coverage.exit_code());
            }
        }
        Commands::Stats { dir, limits, json } => {
            one_stream(&dir)?;
            let st = stats_dir_paced(&dir, &limits.interactive())?;
            if json {
                println!("{}", serde_json::to_string_pretty(&st)?);
            } else {
                println!(
                    "dir={} segments={} hot_bytes={} cold_bytes={} compression={:.2}x retention_s={}",
                    st.dir,
                    st.health.segment_count,
                    st.health.hot_bytes,
                    st.health.cold_bytes,
                    st.compression_ratio,
                    st.health.actual_retention_seconds
                );
            }
            if !st.reasons.is_empty() {
                eprintln!("# partial: {}", st.reasons.join("; "));
                crate::exit_with_meta(vela_core::Coverage::Partial.exit_code());
            }
        }
        Commands::Tail {
            dir,
            lines,
            limits,
            json,
        } => {
            one_stream(&dir)?;
            let report = tail_dir(&dir, lines, &limits.interactive())?;
            let recs = &report.records;
            if json {
                println!("{}", serde_json::to_string_pretty(&recs)?);
            } else {
                for rec in recs {
                    println!(
                        "{} {:8} {} {}",
                        rec.ts_ms,
                        rec.level.as_str(),
                        rec.service,
                        rec.msg
                    );
                }
            }
            if report.out_of_time {
                eprintln!("# partial: {}", report.reasons().join("; "));
                crate::exit_with_meta(vela_core::Coverage::Partial.exit_code());
            }
        }
        Commands::Maintain {
            dir,
            retain,
            rotate,
            segment_bytes,
            max_bytes,
            force_rotate,
            verify,
            json,
        } => {
            if verify {
                // It reads at the pace of background work.
                let pace = vela_compute::Pacer::new(
                    vela_compute::Limits::default()
                        .resolve()
                        .map_err(anyhow::Error::msg)?,
                    false,
                );
                let verified = vela_fs::verify_dir(&dir, &pace)?;
                if json {
                    let report = serde_json::json!({ "verified": verified });
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!(
                        "verified={} damaged={:?} orphans={:?}",
                        verified.segments, verified.damaged, verified.orphans
                    );
                }
                if !verified.damaged.is_empty() || !verified.orphans.is_empty() {
                    bail!(
                        "{} damaged segments, {} orphaned segment files",
                        verified.damaged.len(),
                        verified.orphans.len()
                    );
                }
                return Ok(());
            }
            let override_policy = if retain.is_some()
                || rotate.is_some()
                || segment_bytes.is_some()
                || max_bytes.is_some()
            {
                let mut p = stats_dir(&dir).map_or_else(|_| Policy::default(), |s| s.policy);
                if let Some(r) = retain {
                    p.retain_seconds = parse_duration_ms(&r)? / 1000;
                }
                if let Some(r) = rotate {
                    p.rotate_seconds = parse_duration_ms(&r)? / 1000;
                }
                if let Some(b) = segment_bytes {
                    p.segment_bytes = b;
                }
                if let Some(b) = max_bytes {
                    p.max_bytes = b;
                }
                Some(p)
            } else {
                None
            };
            let report = maintain_dir(&dir, override_policy, now_ms, force_rotate)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "rotated={} pruned_age={} pruned_bytes={} segments={}",
                    report.rotated,
                    report.pruned_by_age,
                    report.pruned_by_bytes,
                    report.health.segment_count
                );
            }
        }
        Commands::Serve {
            config,
            meta_state_dir,
        } => {
            let config = resolve_config_arg(config, "--config <CONFIG>");
            let (loaded, report) = match load_and_check_config_file(&config) {
                Ok(pair) => pair,
                Err(report) => {
                    for diag in &report.diagnostics {
                        eprintln!(
                            "[{:?}] {} ({}): {}",
                            diag.severity, diag.field, diag.code, diag.message
                        );
                        if let Some(hint) = &diag.hint {
                            eprintln!("  hint: {hint}");
                        }
                    }
                    bail!("configuration check failed for {}", config.display());
                }
            };
            for diag in &report.diagnostics {
                eprintln!(
                    "vela serve [{:?}] {} ({}): {}",
                    diag.severity, diag.field, diag.code, diag.message
                );
            }
            if let Some(root) = meta_state_dir {
                vela_meta::start(
                    &root,
                    vela_meta::Role::Serve,
                    &[&loaded.config.storage.data_dir],
                )?;
            }
            let mut runtime = tokio::runtime::Builder::new_multi_thread();
            if let Some(most) = loaded.config.limits.max_threads {
                let cores = std::thread::available_parallelism().map_or(1, usize::from);
                runtime.worker_threads(most.min(cores));
            }
            let rt = runtime
                .enable_all()
                .build()
                .context("build tokio runtime")?;
            let pipeline = std::sync::Arc::new(
                RemotePipeline::from_loaded_config(&loaded).map_err(anyhow::Error::msg)?,
            );
            let observer: Option<std::sync::Arc<dyn vela_server::IngestObserver>> =
                (!pipeline.is_empty()).then(|| std::sync::Arc::clone(&pipeline) as _);
            let serve_res = rt.block_on(async move {
                let server = start_server(&loaded.config, observer)
                    .await
                    .map_err(anyhow::Error::msg)?;
                if let Some(addr) = server.http_addr {
                    eprintln!("vela serve listening on http://{addr}");
                }
                if let Some(sock) = &server.unix_socket {
                    eprintln!("vela serve listening on unix://{}", sock.display());
                }
                wait_for_shutdown_signal().await;
                eprintln!("vela serve shutting down...");
                let server_report = server.shutdown().await;
                if !server_report.drained_cleanly {
                    eprintln!(
                        "vela serve warning: shutdown did not drain cleanly (active_requests={}, active_connections={}, flush_timed_out={})",
                        server_report.remaining_requests,
                        server_report.remaining_connections,
                        server_report.flush_timed_out
                    );
                }
                let mut remote_clean = true;
                if !pipeline.is_empty() {
                    let p = std::sync::Arc::clone(&pipeline);
                    let remote_report = tokio::task::spawn_blocking(move || {
                        p.shutdown(std::time::Duration::from_secs(12))
                    })
                    .await
                    .context("join remote pipeline shutdown")?;
                    if !remote_report.drained_cleanly {
                        remote_clean = false;
                        eprintln!(
                            "vela serve warning: remote shutdown abandoned {} queued/in-flight job(s)",
                            remote_report.abandoned_jobs
                        );
                    }
                }
                if !server_report.drained_cleanly || !remote_clean {
                    anyhow::bail!("vela serve shutdown did not drain cleanly before deadline");
                }
                Ok::<(), anyhow::Error>(())
            });
            // Bound runtime teardown so any detached stalled blocking task cannot hang process exit (#18).
            rt.shutdown_timeout(std::time::Duration::from_secs(2));
            serve_res?;
        }
        Commands::Errors { command } => errors::run(&command, now_ms)?,
        Commands::Trace {
            trace_id,
            data_dir,
            dirs,
            sources,
            from,
            to,
            limit,
            limits,
            json,
        } => {
            let (from_ms, to_ms) = diagnostic_window(from.as_deref(), to.as_deref(), now_ms);
            let report = trace::run_trace(
                &trace_id,
                &data_dir,
                &dirs,
                sources.as_deref(),
                from_ms,
                to_ms,
                limit,
                &limits.interactive(),
            );
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "trace_id={} coverage={} spans={} logs={} trace_completeness={}",
                    report.trace_id,
                    report.coverage,
                    report.spans,
                    report.logs,
                    report.integrity.trace_completeness
                );
                for entry in &report.entries {
                    let dur = entry
                        .duration_ms
                        .map_or_else(String::new, |d| format!(" duration_ms={d:.2}"));
                    println!(
                        "{} [{}] {} {} {}{}",
                        entry.ts_ms,
                        entry.kind.to_ascii_uppercase(),
                        entry.service,
                        entry.level,
                        entry.msg,
                        dur
                    );
                }
                if !report.missing_parent_span_ids.is_empty() {
                    println!(
                        "missing_parents={}",
                        report.missing_parent_span_ids.join(",")
                    );
                }
                if !report.remote_peers.is_empty() {
                    println!("remote_peers={}", report.remote_peers.join(","));
                }
                if !report.linked_trace_ids.is_empty() {
                    println!("linked_traces={}", report.linked_trace_ids.join(","));
                }
            }
            match report.coverage {
                "complete" => {}
                "unavailable" => crate::exit_with_meta(1),
                _ => crate::exit_with_meta(3),
            }
        }
        Commands::Webhook { command } => match command {
            WebhookCommand::Test { config, sink } => {
                let config = resolve_config_arg(config, "--config <CONFIG>");
                let (loaded, _report) = match load_and_check_config_file(&config) {
                    Ok(pair) => pair,
                    Err(report) => {
                        for diag in &report.diagnostics {
                            eprintln!(
                                "[{:?}] {} ({}): {}",
                                diag.severity, diag.field, diag.code, diag.message
                            );
                        }
                        bail!("configuration check failed for {}", config.display());
                    }
                };
                let started = std::time::Instant::now();
                let outcome = send_test_webhook(&loaded, &sink).map_err(anyhow::Error::msg)?;
                let elapsed_ms = started.elapsed().as_millis();
                match outcome {
                    DeliveryOutcome::Delivered => {
                        println!("webhook `{sink}` delivered in {elapsed_ms}ms");
                    }
                    DeliveryOutcome::Partial { rejected, reason } => {
                        println!(
                            "webhook `{sink}` partially accepted in {elapsed_ms}ms ({rejected} rejected: {reason})"
                        );
                    }
                    DeliveryOutcome::Retryable { reason, .. } => {
                        bail!("webhook `{sink}` retryable failure ({elapsed_ms}ms): {reason}");
                    }
                    DeliveryOutcome::Indeterminate { reason } => {
                        bail!(
                            "webhook `{sink}` indeterminate 2xx response ({elapsed_ms}ms): {reason}"
                        );
                    }
                    DeliveryOutcome::Permanent { reason } => {
                        bail!("webhook `{sink}` permanent rejection ({elapsed_ms}ms): {reason}");
                    }
                }
            }
        },
        Commands::Config { command } => match command {
            ConfigCommand::Check { file, json } => {
                let file = resolve_config_arg(file, "--file <FILE>");
                let report = check_config_file(&file);
                if json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else if report.ok && report.diagnostics.is_empty() {
                    println!("config OK: {}", report.path);
                } else {
                    for diag in &report.diagnostics {
                        let level = match diag.severity {
                            vela_server::CheckSeverity::Error => "error",
                            vela_server::CheckSeverity::Warning => "warning",
                        };
                        eprintln!("[{level}] {} ({}): {}", diag.field, diag.code, diag.message);
                        if let Some(hint) = &diag.hint {
                            eprintln!("  hint: {hint}");
                        }
                    }
                    if report.ok {
                        println!("config OK (with warnings): {}", report.path);
                    }
                }
                if !report.ok {
                    crate::exit_with_meta(1);
                }
            }
        },
        Commands::Metrics {
            action: Some(action),
            ..
        } => metric::execute(&action),
        Commands::Metrics {
            action: None,
            dir,
            emitter,
            name,
            from,
            to,
            combine_emitters,
            limits,
            json,
        } => {
            let report = read_metrics_paced(
                &dir.context("metrics requires --dir")?,
                &MetricsQuery {
                    emitter,
                    names: name,
                    from_ms: parse_ts_bound(Some(&from), now_ms)?.unwrap_or(0),
                    to_ms: parse_ts_bound(to.as_deref(), now_ms)?.unwrap_or(now_ms),
                    combine_emitters,
                },
                &limits.interactive(),
            )?;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "coverage={} complete_intervals={} incomplete_intervals={}",
                    report.coverage,
                    report.intervals_complete,
                    report.intervals_incomplete.len()
                );
                for s in &report.series {
                    let attrs = s
                        .attributes
                        .iter()
                        .map(|(k, v)| match v {
                            serde_json::Value::String(v) => format!("{k}={v}"),
                            v => format!("{k}={v}"),
                        })
                        .collect::<Vec<_>>()
                        .join(" ");
                    let emitter = s.emitter.as_deref().unwrap_or("*");
                    match (&s.value, &s.histogram) {
                        (Some(v), _) => println!("{emitter} {} {attrs} {}={v}", s.name, s.kind),
                        (None, Some(h)) => {
                            let fmt_opt = |v: Option<f64>| {
                                v.map_or_else(|| "n/a".to_owned(), |x| format!("{x:.3}"))
                            };
                            let zt = h
                                .zero_threshold
                                .map_or_else(|| "n/a".to_owned(), |x| format!("{x}"));
                            println!(
                                "{emitter} {} {attrs} count={} min={} p50={} p95={} p99={} max={} zero_threshold={zt}",
                                s.name,
                                h.count,
                                fmt_opt(h.min),
                                fmt_opt(h.p50),
                                fmt_opt(h.p95),
                                fmt_opt(h.p99),
                                fmt_opt(h.max)
                            );
                        }
                        (None, None) => {}
                    }
                }
            }
            if report.coverage != "complete" {
                crate::exit_with_meta(3);
            }
        }
        Commands::Ingest {
            stream,
            format,
            files,
        } => {
            ingest::run(&stream, format, files)?;
        }
        Commands::Validate { kind, file } => {
            let p = if file == "-" {
                None
            } else {
                Some(PathBuf::from(file))
            };
            let raw = read_input(p.as_ref())?;
            match kind {
                ValidateKind::WebhookEvent => {
                    serde_json::from_str::<WebhookEvent>(&raw)?.validate()?;
                }
                ValidateKind::LegacyRow => serde_json::from_str::<Row>(&raw)?.validate()?,
                ValidateKind::Sources => {
                    SourcesConfig::parse(raw.as_bytes())?;
                }
            }
            println!("valid");
        }
    }
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            let ctrl_c = tokio::signal::ctrl_c();
            let mut ctrl_c = std::pin::pin!(ctrl_c);
            std::future::poll_fn(|cx| {
                if std::future::Future::poll(ctrl_c.as_mut(), cx).is_ready()
                    || sigterm.poll_recv(cx).is_ready()
                {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ts_bound_accepts_epoch_rfc3339_and_relative() {
        let now = 1_795_872_600_000_u64;
        assert_eq!(
            parse_ts_bound(Some("1795872500000"), now).unwrap(),
            Some(1_795_872_500_000)
        );
        assert_eq!(
            parse_ts_bound(Some("2026-11-28T13:29:42.905Z"), now).unwrap(),
            Some(1_795_872_582_905)
        );
        assert_eq!(
            parse_ts_bound(Some("10m"), now).unwrap(),
            Some(now - 600_000)
        );
        assert_eq!(parse_ts_bound(None, now).unwrap(), None);
    }
}
