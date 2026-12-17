//! Offline `QueryV1` clients and read-only stdio transports.
use anyhow::{Result, ensure};
use clap::{Args, Subcommand};
use std::{io, path::PathBuf};
use vela_core::{
    Coverage,
    protocol::{OperationV1, OutputEncoding, PROTOCOL_VERSION, QueryV1, TargetSelector, TimeRange},
};
use vela_query::{
    QueryContext,
    exec::{ExecPolicy, serve_exec_once},
    targets::TargetsConfig,
};

#[derive(Subcommand)]
pub enum Command {
    /// Execute a JSON operation object with the selected catalog and range.
    Inspect {
        #[arg(long)]
        operation: String,
        #[command(flatten)]
        options: Options,
    },
    /// Offline assertion maintenance. Read JSON input on stdin.
    Assert {
        #[arg(value_enum)]
        action: Action,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        pin_id: Option<String>,
    },
    /// Read canonical stored records.
    Records {
        #[arg(long)]
        service: Option<String>,
        #[arg(long)]
        filter: Option<String>,
        #[arg(long, value_delimiter = ',')]
        select: Option<Vec<String>>,
        #[arg(long)]
        include_body: Option<bool>,
        #[arg(long)]
        include_definition: Option<bool>,
        #[arg(long)]
        cursor: Option<String>,
        #[arg(long,visible_alias="limit",value_parser=clap::value_parser!(u32).range(1..))]
        max_rows: Option<u32>,
        #[arg(long,value_parser=clap::value_parser!(u32).range(256..=262144))]
        max_bytes: Option<u32>,
        #[command(flatten)]
        options: Options,
    },
    /// Read one `QueryV1` from stdin, or advertise capabilities.
    Exec {
        #[arg(long)]
        hello: bool,
        #[arg(long)]
        policy: Option<PathBuf>,
        #[arg(long)]
        node: Option<String>,
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
    /// Serve the five read-only MCP tools on stdio.
    Mcp {
        #[arg(long)]
        allow_artifact_evidence: bool,
        #[arg(long, default_value = "default")]
        tenant_id: String,
        #[arg(long)]
        stdio: bool,
        #[command(flatten)]
        store: Store,
        #[arg(long, default_value = "local")]
        node: String,
        #[arg(long,default_value_t=65536,value_parser=clap::value_parser!(u32).range(512..=65536))]
        max_bytes: u32,
    },
    /// Inspect application and measurement health.
    Status {
        #[arg(long)]
        service: Option<String>,
        #[command(flatten)]
        options: Options,
    },
    /// Inspect retained slow spans.
    Slow {
        #[command(subcommand)]
        action: Slow,
    },
    /// Compare release latency and error counts.
    Compare {
        #[arg(long)]
        service: String,
        #[arg(long)]
        release: String,
        #[arg(long)]
        against: String,
        #[arg(long,default_value_t=20,value_parser=clap::value_parser!(u64).range(1..))]
        min_samples: u64,
        #[command(flatten)]
        options: Options,
    },
}

#[derive(Clone, clap::ValueEnum)]
pub enum Action {
    Put,
    Retract,
    Compact,
    Pin,
    Unpin,
}
#[derive(Subcommand)]
pub enum Slow {
    Top {
        #[arg(long)]
        service: Option<String>,
        #[arg(long, default_value_t = 1000)]
        threshold_ms: u64,
        #[arg(long,default_value_t=20,value_parser=clap::value_parser!(u32).range(1..))]
        limit: u32,
        #[command(flatten)]
        options: Options,
    },
    Show {
        trace_id: String,
        #[command(flatten)]
        options: Options,
    },
}

#[derive(Args)]
pub struct Store {
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    sources: Option<PathBuf>,
    #[arg(long)]
    targets: Option<PathBuf>,
    /// TOML with [[job]] freshness profiles.
    #[arg(long)]
    jobs: Option<PathBuf>,
}
impl Store {
    fn context(self) -> Result<QueryContext> {
        let user_base = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")));
        let targets = self.targets.or_else(|| {
            user_base
                .iter()
                .flat_map(|d| [d.join("vela/targets.toml"), d.join("clio/targets.toml")])
                .chain([
                    PathBuf::from("/etc/vela/targets.toml"),
                    PathBuf::from("/etc/clio/targets.toml"),
                ])
                .find(|p| p.is_file())
        });
        Ok(QueryContext {
            data_dir: self.data_dir,
            sources: self.sources,
            jobs: self
                .jobs
                .as_deref()
                .map(vela_query::jobs::load)
                .transpose()?
                .unwrap_or_default(),
            targets: targets
                .as_deref()
                .map(TargetsConfig::load_file)
                .transpose()?,
            ..Default::default()
        })
    }
}
#[derive(Args)]
pub struct Options {
    #[command(flatten)]
    store: Store,
    #[command(flatten)]
    limits: crate::compute::Options,
    #[arg(long, visible_alias = "at", value_delimiter = ',')]
    target: Vec<String>,
    #[arg(long)]
    from: Option<String>,
    #[arg(long)]
    to: Option<String>,
    #[arg(long,default_value="objects",value_parser=["objects","rows"])]
    encoding: String,
    #[arg(long)]
    json: bool,
}

pub fn run(cmd: Command, now: u64) -> Result<()> {
    let mut budget = vela_core::protocol::QueryBudget::default();
    let (operation, options, span) = match cmd {
        Command::Inspect { operation, options } => {
            (serde_json::from_str(&operation)?, options, "1h")
        }
        Command::Assert {
            action,
            data_dir,
            pin_id,
        } => {
            use serde_json::{Value, json};
            use std::io::Read;
            use vela_core::assertion::Source;
            let mut owner = vela_fs::assertions::Owner::open(
                &data_dir,
                vela_fs::assertions::Limits::default(),
            )?;
            let input = || serde_json::from_reader::<_, Value>(io::stdin().lock().take(1 << 20));
            match action {
                Action::Put | Action::Retract => {
                    let mut v = input()?;
                    if matches!(action, Action::Retract) {
                        v["op"] = json!({"type":"retract","reason":v["reason"]});
                        if let Some(m) = v.as_object_mut() {
                            m.remove("reason");
                        }
                    }
                    let items = owner.put("default", Source::Cli, vec![v])?;
                    println!("{}", json!(items));
                    ensure!(
                        matches!(
                            items[0]["status"].as_str(),
                            Some("created" | "deduplicated")
                        ),
                        "assertion rejected"
                    );
                }
                Action::Compact => owner.compact()?,
                Action::Pin | Action::Unpin => {
                    let id = pin_id.ok_or_else(|| anyhow::anyhow!("missing --pin-id"))?;
                    let chain = if matches!(action, Action::Pin) {
                        let v = input()?;
                        Some((
                            serde_json::from_value(v["target"].clone())?,
                            serde_json::from_value(v["key"].clone())?,
                            serde_json::from_value(v["lineage_id"].clone())?,
                        ))
                    } else {
                        None
                    };
                    owner.pin("default", &id, chain)?;
                }
            }
            return Ok(());
        }
        Command::Records {
            service,
            filter,
            select,
            include_body,
            include_definition,
            cursor,
            max_rows,
            max_bytes,
            options,
        } => {
            if let Some(rows) = max_rows {
                budget.max_rows = rows;
            }
            if let Some(bytes) = max_bytes {
                budget.max_bytes = bytes;
            }
            (
                OperationV1::Records {
                    service,
                    filter,
                    select,
                    include_body,
                    include_definition,
                    cursor,
                },
                options,
                "1h",
            )
        }
        Command::Exec {
            hello,
            policy,
            node,
            data_dir,
        } => {
            let mut policy = if let Some(path) = policy {
                ExecPolicy::load_file(&path)?
            } else {
                let mut p = ExecPolicy::default();
                if let Some(node) = node {
                    p.node = node;
                }
                p
            };
            ensure!(
                !policy.node.is_empty() && policy.node.len() <= 128,
                "invalid node"
            );
            policy.data_dir = policy.data_dir.or(data_dir);
            if hello {
                println!(
                    "{}",
                    serde_json::to_string(&policy.hello(env!("CARGO_PKG_VERSION")))?
                );
                return Ok(());
            }
            let result = serve_exec_once(io::stdin().lock(), io::stdout().lock(), &policy, None)?;
            finish(result.coverage, result.truncated);
            return Ok(());
        }
        Command::Mcp {
            allow_artifact_evidence,
            tenant_id,
            store,
            node,
            max_bytes,
            ..
        } => {
            let mut ctx = store.context()?;
            ctx.node_id = node;
            ctx.limits = Some(crate::compute::Options::default().interactive_limits());
            if allow_artifact_evidence {
                let policy = ExecPolicy {
                    allow_artifact_evidence: true,
                    data_dir: ctx.data_dir.clone(),
                    ..Default::default()
                };
                ctx.auth = vela_query::AuthContext::bind(
                    Some(tenant_id),
                    None,
                    policy,
                    None,
                    TargetsConfig::default(),
                )
                .auth;
            }
            return vela_mcp::McpServer::new(ctx, env!("CARGO_PKG_VERSION"))
                .with_max_bytes(max_bytes)
                .serve_stdio(io::stdin().lock(), io::stdout().lock());
        }
        Command::Status { service, options } => (OperationV1::Status { service }, options, "15m"),
        Command::Slow {
            action:
                Slow::Top {
                    service,
                    threshold_ms,
                    limit,
                    options,
                },
        } => (
            OperationV1::SlowTop {
                service,
                threshold_ms,
                limit,
            },
            options,
            "1h",
        ),
        Command::Slow {
            action: Slow::Show { trace_id, options },
        } => (OperationV1::SlowShow { trace_id }, options, "1h"),
        Command::Compare {
            service,
            release,
            against,
            min_samples,
            options,
        } => (
            OperationV1::PerfCompare {
                service,
                release,
                against,
                min_samples,
            },
            options,
            "24h",
        ),
    };
    let mut ctx = options.store.context()?;
    ctx.limits = Some(options.limits.interactive_limits());
    let query = QueryV1 {
        v: PROTOCOL_VERSION,
        operation,
        range: TimeRange {
            from_ms: super::parse_ts_bound(Some(options.from.as_deref().unwrap_or(span)), now)?
                .unwrap_or(0),
            to_ms: super::parse_ts_bound(options.to.as_deref(), now)?.unwrap_or(now),
        },
        targets: if options.target.is_empty() {
            TargetSelector::Local
        } else {
            TargetSelector::Ids {
                ids: options.target,
            }
        },
        encoding: if options.json && options.encoding == "rows" {
            OutputEncoding::Rows
        } else {
            OutputEncoding::Objects
        },
        depth: vela_core::protocol::QueryDepth::default(),
        budget,
        tenant_id: None,
        capture_snapshot: None,
        snapshot: None,
    };
    let result = vela_query::execute(&query, &ctx)?;
    if options.json {
        println!("{}", serde_json::to_string(&result)?);
    } else if let Some(rows) = result.data["services"].as_array() {
        println!("node\tservice\tstate\tmeasurement_health\tcoverage\tfreshness_ms");
        for row in rows {
            let field = |key: &str| {
                row[key]
                    .as_str()
                    .unwrap_or("unknown")
                    .escape_default()
                    .to_string()
            };
            let state = field("state");
            println!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                field("node"),
                field("service"),
                if state == "unhealthy" {
                    "failing"
                } else {
                    &state
                },
                field("measurement_health"),
                field("coverage"),
                row["freshness_ms"]
            );
        }
        println!(
            "coverage={} truncated={} missing={}",
            serde_json::to_string(&result.coverage)?,
            result.truncated,
            serde_json::to_string(&result.scope.missing)?
        );
    } else {
        println!("{}", serde_json::to_string_pretty(&result)?);
    }
    finish(result.coverage, result.truncated);
    Ok(())
}

fn finish(coverage: Coverage, truncated: bool) {
    if truncated || coverage != Coverage::Complete {
        crate::exit_with_meta(3)
    }
}
