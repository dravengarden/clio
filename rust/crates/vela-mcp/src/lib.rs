//! Strictly read-only 5-tool Vela MCP server (`vela mcp --stdio`).
//!
//! Exposes exactly five composable read-only tools:
//! 1. `vela_describe` — progressive discovery (`<= 1 KiB` root, `<= 1.5 KiB` TS stubs)
//! 2. `vela_status`   — bounded entry-point service health overview (`<= 4 KiB` default)
//! 3. `vela_query`    — canonical read-only `QueryV1` execution
//! 4. `vela_evidence` — deterministic bounded incident packet (`<= 16 KiB` default, `<= 64 KiB` hard cap)
//! 5. `vela_job`      — asynchronous / partial-continuation job status and caller-owned cancel

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use vela_core::protocol::{
    DEFAULT_MAX_BYTES, OperationV1, OutputEncoding, PROTOCOL_VERSION, QueryBudget, QueryDepth,
    QueryV1, TargetSelector, TimeRange,
};
use vela_core::{EvidenceRef, Severity, parse_rfc3339_ms};
use vela_query::{
    DEFAULT_EVIDENCE_MAX_BYTES, EvidenceSelector, EvidenceView, HARD_EVIDENCE_MAX_BYTES,
    QueryContext, assemble_evidence_packet, execute,
};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
pub const MAX_DISCOVERY_ROOT_BYTES: usize = 1_024;
pub const MAX_DISCOVERY_TOPIC_BYTES: usize = 1_536;
pub const DEFAULT_STATUS_MAX_BYTES: u32 = 4_096;
pub const HARD_MCP_MAX_BYTES: u32 = 65_536;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: String,
    pub state: String,
    pub created_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
}

pub struct McpServer {
    ctx: QueryContext,
    max_bytes: u32,
    jobs: BTreeMap<String, JobRecord>,
    version: String,
}

impl McpServer {
    #[must_use]
    pub fn new(ctx: QueryContext, version: impl Into<String>) -> Self {
        Self {
            ctx,
            max_bytes: HARD_MCP_MAX_BYTES,
            jobs: BTreeMap::new(),
            version: version.into(),
        }
    }

    #[must_use]
    pub fn with_max_bytes(mut self, cap: u32) -> Self {
        self.max_bytes = cap.clamp(512, HARD_MCP_MAX_BYTES);
        self
    }
    pub fn insert_job(&mut self, job: JobRecord) {
        self.jobs.insert(job.id.clone(), job);
    }

    /// Run line-delimited JSON-RPC 2.0 MCP loop over `reader` / `writer`.
    pub fn serve_stdio<R: BufRead, W: Write>(&mut self, reader: R, mut writer: W) -> Result<()> {
        use std::io::Read;
        let mut reader = reader;
        loop {
            let mut line = String::new();
            if reader
                .by_ref()
                .take(65537)
                .read_line(&mut line)
                .context("read MCP stdio line")?
                == 0
            {
                break;
            }
            anyhow::ensure!(line.len() <= 65536, "oversized MCP request");
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(resp) = self.handle_raw_line(trimmed) {
                let encoded = serde_json::to_string(&resp)?;
                writer.write_all(encoded.as_bytes())?;
                writer.write_all(b"\n")?;
                writer.flush()?;
            }
        }
        Ok(())
    }

    /// Process a single JSON-RPC 2.0 message. Returns `None` for notifications.
    pub fn handle_raw_line(&mut self, line: &str) -> Option<Value> {
        let req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                return Some(json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                }));
            }
        };
        self.handle_message(&req)
    }

    pub fn handle_message(&mut self, req: &Value) -> Option<Value> {
        let id = req.get("id").cloned();
        let method = req
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        // Notifications have no `id` and expect no response.
        if id.is_none() || method.starts_with("notifications/") {
            return None;
        }
        let id = id.unwrap_or(Value::Null);

        if method == "tools/call"
            && params["name"] == "vela_evidence"
            && params["arguments"].get("artifact_id").is_some()
        {
            return Some(self.preview(&id, &params["arguments"]));
        }
        let result = match method {
            "initialize" => Ok(json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "vela-mcp", "version": self.version }
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": tool_definitions() })),
            "tools/call" => self.handle_tool_call(&params),
            other => Err((-32601, format!("method not found: {other}"))),
        };

        Some(match result {
            Ok(val) => json!({ "jsonrpc": "2.0", "id": id, "result": val }),
            Err((code, message)) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": code, "message": message }
            }),
        })
    }

    fn handle_tool_call(&mut self, params: &Value) -> std::result::Result<Value, (i32, String)> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| (-32602, "missing tool name".to_owned()))?;
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        let outcome = match name {
            "vela_describe" => self.tool_describe(&args),
            "vela_status" => self.tool_status(&args),
            "vela_query" => self.tool_query(&args),
            "vela_evidence" => self.tool_evidence(&args),
            "vela_job" => self.tool_job(&args),
            other => {
                return Err((
                    -32602,
                    format!("unknown read-only tool `{other}`; call `vela_describe`"),
                ));
            }
        };

        match outcome {
            Ok(mut payload) => {
                let cap = if name == "vela_describe" {
                    if payload.get("tools").is_some() {
                        MAX_DISCOVERY_ROOT_BYTES
                    } else {
                        MAX_DISCOVERY_TOPIC_BYTES
                    }
                } else {
                    self.max_bytes as usize
                };
                if serde_json::to_vec(&payload).unwrap_or_default().len() > cap {
                    if name == "vela_describe" {
                        payload["targets"] =
                            if self.ctx.auth.as_ref().is_some_and(|a| !a.allows("local")) {
                                json!([])
                            } else {
                                json!(["local"])
                            };
                        if payload.get("groups").is_some() {
                            payload["groups"] = json!({});
                        }
                        payload["truncated"] = json!(true);
                    } else {
                        payload = json!({"truncated":true,"telemetry_untrusted":true,"coverage":"partial","reasons":["byte_budget"]});
                    }
                }
                // Single compact JSON text block (never duplicate structuredContent + JSON text).
                let compact = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".into());
                Ok(json!({
                    "content": [{ "type": "text", "text": compact }],
                    "isError": false
                }))
            }
            Err(mut err_payload) => {
                if serde_json::to_vec(&err_payload).unwrap_or_default().len()
                    > self.max_bytes as usize
                {
                    err_payload = json!({"error":"request or result exceeds budget","stub":"vela_describe({topic: op})"});
                }
                let compact = serde_json::to_string(&err_payload).unwrap_or_else(|_| "{}".into());
                Ok(json!({
                    "content": [{ "type": "text", "text": compact }],
                    "isError": true
                }))
            }
        }
    }

    fn tool_describe(&self, args: &Value) -> std::result::Result<Value, Value> {
        let topic = args
            .get("topic")
            .or_else(|| args.get("op"))
            .and_then(Value::as_str)
            .unwrap_or("root");

        if topic == "root" {
            let mut target_names: Vec<String> = vec!["local".into()];
            if self.ctx.auth.as_ref().is_some_and(|a| !a.allows("local")) {
                target_names.clear();
            }
            if let Some(t) = &self.ctx.targets {
                for id in t.targets.keys().take(12) {
                    target_names.push(id.clone());
                }
                for g in t.groups.keys().take(8) {
                    target_names.push(format!("@{g}"));
                }
            }
            let payload = json!({
                "tools": ["vela_describe", "vela_status", "vela_query", "vela_evidence", "vela_job"],
                "ops": vela_query::exec::ALL_SUPPORTED_OPS.iter().filter(|op|self.ctx.auth.as_ref().is_none_or(|a|a.permits(op))).collect::<Vec<_>>(),
                "targets": target_names,
                "defaults": { "window": "15m", "rows": 50, "bytes": DEFAULT_MAX_BYTES, "encoding": "objects" },
                "hint": "Call vela_describe({topic:<op|targets|capabilities>}) for compact TS stub."
            });
            return Ok(payload);
        }

        if topic == "targets" {
            let mut entries = vec![json!({ "id": "local", "via": ["local"] })];
            if self.ctx.auth.as_ref().is_some_and(|a| !a.allows("local")) {
                entries.clear();
            }
            if let Some(t) = &self.ctx.targets {
                for (id, e) in &t.targets {
                    entries.push(json!({ "id": id, "via": e.via, "services": e.services }));
                }
            }
            let groups = self
                .ctx
                .targets
                .as_ref()
                .map_or_else(|| json!({}), |t| json!(t.groups));
            return Ok(json!({
                "topic": "targets",
                "targets": entries,
                "groups": groups,
                "max_fanout_concurrency": vela_query::targets::MAX_FANOUT_CONCURRENCY
            }));
        }

        if topic == "capabilities" {
            let permits = |op: &str| self.ctx.auth.as_ref().is_none_or(|a| a.permits(op));
            let mut features: Vec<_> = ["assertions", "plan", "compare"]
                .into_iter()
                .filter(|op| permits(op))
                .map(|op| format!("{op}_v1"))
                .collect();
            if permits("assertions") {
                features.push("assertion_joins_v1".into());
            }
            if vela_query::exec::SNAPSHOT_OPS.iter().any(|op| permits(op)) {
                features.push("snapshot_v1".into());
            }
            return Ok(json!({
                "topic": "capabilities","features":features,
                "proto": [PROTOCOL_VERSION],
                "read_only": true,
                "encodings": ["objects", "rows"],
                "limits": {
                    "status_default_bytes": DEFAULT_STATUS_MAX_BYTES,
                    "query_default_bytes": DEFAULT_MAX_BYTES,
                    "evidence_default_bytes": DEFAULT_EVIDENCE_MAX_BYTES,
                    "hard_max_bytes": self.max_bytes
                }
            }));
        }

        let Some(stub) = operation_ts_stub(topic) else {
            return Err(json!({
                "error": format!("unknown describe topic `{topic}`"),
                "valid_topics": [
                    "root", "targets", "capabilities", "status", "logs", "snapshot", "assertions","compare","plan","records","aggregate",
                    "metrics", "trace", "errors.top", "errors.show", "errors.compare",
                    "slow.top", "slow.show", "perf.compare", "episodes", "evidence", "job"
                ]
            }));
        };

        Ok(json!({
            "topic": topic,
            "stub": stub,
            "limits": { "default_bytes": DEFAULT_MAX_BYTES, "hard_max_bytes": self.max_bytes }
        }))
    }

    fn tool_status(&self, args: &Value) -> std::result::Result<Value, Value> {
        let range = parse_time_range(args, 900_000).map_err(
            |msg| json!({ "error": msg, "stub": operation_ts_stub("status").unwrap_or_default() }),
        )?;
        let targets = parse_target_selector(args)?;
        let encoding = parse_encoding(args).map_err(|msg| json!({ "error": msg }))?;
        let max_bytes = args
            .get("max_bytes")
            .and_then(Value::as_u64)
            .map_or(DEFAULT_STATUS_MAX_BYTES, |b| {
                (b as u32).clamp(512, HARD_MCP_MAX_BYTES)
            });

        let query = QueryV1 {
            v: PROTOCOL_VERSION,
            operation: OperationV1::Status {
                service: args
                    .get("service")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            },
            targets,
            range,
            depth: QueryDepth::Summary,
            budget: QueryBudget {
                max_bytes: max_bytes.min(self.max_bytes),
                ..QueryBudget::default()
            },
            encoding,
            tenant_id: self.ctx.tenant(),
            capture_snapshot: None,
            snapshot: None,
        };
        self.execute_query(query)
    }

    fn execute_query(&self, mut query: QueryV1) -> std::result::Result<Value, Value> {
        let stub = operation_ts_stub(query.operation.op_name());
        if let TargetSelector::Ids { ids } = &query.targets
            && ids.iter().any(|id| id.contains("://"))
        {
            return Err(json!({"error":"use configured target names","stub":stub}));
        }
        query.tenant_id = self.ctx.tenant();
        query.budget.max_bytes = query.budget.max_bytes.min(self.max_bytes);
        let res =
            execute(&query, &self.ctx).map_err(|e| json!({"error":e.to_string(),"stub":stub}))?;
        serde_json::to_value(res).map_err(|e| json!({"error":e.to_string(),"stub":stub}))
    }

    fn tool_query(&self, args: &Value) -> std::result::Result<Value, Value> {
        if args.get("operation").is_some() {
            let q=serde_json::from_value(args.clone()).map_err(|e|json!({"error":e.to_string(),"stub":"QueryV1 { v:1, operation:{op:string}, range:{from_ms:number,to_ms:number} }"}))?;
            return self.execute_query(q);
        }
        let op_name = args.get("op").and_then(Value::as_str).ok_or_else(|| {
            json!({
                "error": "missing required field `op`",
                "stub": operation_ts_stub("logs").unwrap_or_default(),
                "hint": "Call vela_describe() to list valid ops."
            })
        })?;
        let range = parse_time_range(args, 900_000).map_err(|msg| {
            json!({
                "error": msg,
                "stub": operation_ts_stub(op_name).unwrap_or_default()
            })
        })?;
        let targets = if op_name == "assertions" && args["target"].is_object() {
            TargetSelector::Local
        } else {
            parse_target_selector(args)?
        };
        let encoding = parse_encoding(args).map_err(|msg| json!({ "error": msg }))?;
        let op_args = args.get("args").unwrap_or(args);
        let operation = parse_operation(op_name, args, op_args).map_err(|msg| {
            json!({
                "error": msg,
                "stub": operation_ts_stub(op_name).unwrap_or_default()
            })
        })?;

        let snapshot = args
            .get("snapshot")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()
            .map_err(|e| {
                json!({
                    "error": format!("invalid snapshot: {e}"),
                    "stub": operation_ts_stub("snapshot").unwrap_or_default()
                })
            })?;
        let max_rows = args
            .get("limit")
            .and_then(Value::as_u64)
            .map_or(50, |v| (v as u32).clamp(1, 500));
        let max_bytes = args
            .get("max_bytes")
            .and_then(Value::as_u64)
            .map_or(DEFAULT_MAX_BYTES, |b| {
                (b as u32).clamp(512, HARD_MCP_MAX_BYTES)
            });

        let query = QueryV1 {
            v: PROTOCOL_VERSION,
            operation,
            targets,
            range,
            depth: QueryDepth::Summary,
            budget: QueryBudget {
                max_rows,
                max_bytes: max_bytes.min(self.max_bytes),
                ..QueryBudget::default()
            },
            encoding,
            tenant_id: self.ctx.tenant(),
            capture_snapshot: args.get("capture_snapshot").and_then(Value::as_bool),
            snapshot,
        };
        self.execute_query(query)
    }

    fn tool_evidence(&self, args: &Value) -> std::result::Result<Value, Value> {
        let range = parse_time_range(args, 3_600_000).map_err(|msg| {
            json!({ "error": msg, "stub": operation_ts_stub("evidence").unwrap_or_default() })
        })?;
        let view = match args
            .get("view")
            .and_then(Value::as_str)
            .unwrap_or("summary")
        {
            "summary" => EvidenceView::Summary,
            "diagnostic" => EvidenceView::Diagnostic,
            other => {
                return Err(json!({
                    "error": format!("unsupported view `{other}` (expected `summary` or `diagnostic`)"),
                    "stub": operation_ts_stub("evidence").unwrap_or_default()
                }));
            }
        };
        let max_bytes = args
            .get("max_bytes")
            .and_then(Value::as_u64)
            .map_or(DEFAULT_EVIDENCE_MAX_BYTES, |b| {
                (b as usize).clamp(512, HARD_EVIDENCE_MAX_BYTES)
            });

        let selector = if let Some(ev_val) = args.get("evidence_ref") {
            let evidence_ref: EvidenceRef =
                serde_json::from_value(ev_val.clone()).map_err(|e| {
                    json!({
                        "error": format!("invalid evidence_ref: {e}"),
                        "stub": operation_ts_stub("evidence").unwrap_or_default()
                    })
                })?;
            EvidenceSelector::EvidenceRef { evidence_ref }
        } else if let Some(group) = args
            .get("error_group")
            .or_else(|| args.get("group"))
            .and_then(Value::as_str)
        {
            EvidenceSelector::ErrorGroup {
                group: group.to_owned(),
                service: args
                    .get("service")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            }
        } else if let Some(tid) = args.get("trace_id").and_then(Value::as_str) {
            EvidenceSelector::TraceId {
                trace_id: tid.to_owned(),
            }
        } else if let Some(ep) = args.get("episode_key").and_then(Value::as_str) {
            EvidenceSelector::EpisodeKey {
                episode_key: ep.to_owned(),
                service: args
                    .get("service")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            }
        } else {
            return Err(json!({
                "error": "vela_evidence requires one of `error_group`, `trace_id`, `episode_key`, or `evidence_ref`",
                "stub": operation_ts_stub("evidence").unwrap_or_default()
            }));
        };

        assemble_evidence_packet(
            &selector,
            range,
            view,
            max_bytes.min(self.max_bytes as usize),
            &self.ctx,
        )
        .map_err(|e| json!({ "error": e.to_string() }))
    }

    fn tool_job(&mut self, args: &Value) -> std::result::Result<Value, Value> {
        if self
            .ctx
            .auth
            .as_ref()
            .is_some_and(|a| !a.permits("job") || !a.allows("local"))
        {
            return Err(json!({"error":"job denied"}));
        }
        let id = args
            .get("id")
            .or_else(|| args.get("ref"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                json!({
                    "error": "vela_job requires `id`",
                    "stub": operation_ts_stub("job").unwrap_or_default()
                })
            })?;
        let action = args.get("action").and_then(Value::as_str).unwrap_or("get");
        match action {
            "get" => {
                if let Some(job) = self.jobs.get(id) {
                    Ok(serde_json::to_value(job).unwrap_or(Value::Null))
                } else if let Some(profile) = self.ctx.jobs.iter().find(|j| j.id == id) {
                    self.tool_query(&json!({"op":"job","id":id,"since":format!("{}s",profile.max_stale_ms.div_ceil(1000).saturating_mul(2))}))
                } else {
                    Err(json!({ "error": format!("job `{id}` not found"), "state": "not_found" }))
                }
            }
            "cancel" => {
                if let Some(job) = self.jobs.get_mut(id) {
                    job.state = "cancelled".into();
                    Ok(serde_json::to_value(job).unwrap_or(Value::Null))
                } else {
                    Err(json!({ "error": format!("job `{id}` not found"), "state": "not_found" }))
                }
            }
            other => Err(json!({
                "error": format!("unsupported vela_job action `{other}` (expected `get` or `cancel`)"),
                "stub": operation_ts_stub("job").unwrap_or_default()
            })),
        }
    }
}

fn parse_encoding(args: &Value) -> std::result::Result<OutputEncoding, String> {
    match args
        .get("encoding")
        .and_then(Value::as_str)
        .unwrap_or("objects")
    {
        "objects" => Ok(OutputEncoding::Objects),
        "rows" => Ok(OutputEncoding::Rows),
        other => Err(format!(
            "unsupported encoding `{other}` (expected `objects` or `rows`)"
        )),
    }
}

fn parse_target_selector(args: &Value) -> std::result::Result<TargetSelector, Value> {
    match args.get("target") {
        None => Ok(TargetSelector::Local),
        Some(Value::String(s)) if s == "local" => Ok(TargetSelector::Local),
        Some(Value::String(s)) if s.starts_with('@') => Ok(TargetSelector::Group {
            name: s[1..].to_owned(),
        }),
        Some(Value::String(s)) => Ok(TargetSelector::Ids {
            ids: vec![s.clone()],
        }),
        Some(Value::Array(items)) if !items.is_empty() && items.iter().all(Value::is_string) => {
            Ok(TargetSelector::Ids {
                ids: items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            })
        }
        _ => Err(json!({"error":"invalid target","stub":"target?: string | string[]"})),
    }
}

fn parse_time_range(args: &Value, default_span_ms: u64) -> std::result::Result<TimeRange, String> {
    let now = vela_fs::now_epoch_ms();
    let to_ms = if let Some(v) = args.get("to_ms").and_then(Value::as_u64) {
        v
    } else if let Some(s) = args.get("to").and_then(Value::as_str) {
        parse_rfc3339_ms(s).ok_or_else(|| format!("invalid `to` timestamp `{s}`"))?
    } else {
        now
    };

    let from_ms = if let Some(v) = args.get("from_ms").and_then(Value::as_u64) {
        v
    } else if let Some(s) = args.get("from").and_then(Value::as_str) {
        parse_rfc3339_ms(s)
            .or_else(|| parse_relative_duration_ms(s).map(|d| to_ms.saturating_sub(d)))
            .ok_or_else(|| format!("invalid `from` timestamp or duration `{s}`"))?
    } else if let Some(s) = args.get("since").and_then(Value::as_str) {
        let dur = parse_relative_duration_ms(s)
            .ok_or_else(|| format!("invalid `since` duration `{s}` (e.g. `15m`, `1h`, `24h`)"))?;
        to_ms.saturating_sub(dur)
    } else {
        to_ms.saturating_sub(default_span_ms)
    };

    let range = TimeRange { from_ms, to_ms };
    range.validate().map_err(|e| e.to_string())?;
    Ok(range)
}

fn parse_relative_duration_ms(raw: &str) -> Option<u64> {
    let s = raw.trim().strip_prefix('-').unwrap_or(raw.trim());
    if let Some(n) = s.strip_suffix("ms") {
        return n.parse::<u64>().ok();
    }
    if let Some(n) = s.strip_suffix('s') {
        return n.parse::<u64>().ok().map(|v| v.saturating_mul(1_000));
    }
    if let Some(n) = s.strip_suffix('m') {
        return n.parse::<u64>().ok().map(|v| v.saturating_mul(60_000));
    }
    if let Some(n) = s.strip_suffix('h') {
        return n.parse::<u64>().ok().map(|v| v.saturating_mul(3_600_000));
    }
    if let Some(n) = s.strip_suffix('d') {
        return n.parse::<u64>().ok().map(|v| v.saturating_mul(86_400_000));
    }
    None
}

fn parse_operation(
    op_name: &str,
    top: &Value,
    args: &Value,
) -> std::result::Result<OperationV1, String> {
    let svc = args
        .get("service")
        .or_else(|| top.get("service"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let str_opt = |k: &str| {
        args.get(k)
            .or_else(|| top.get(k))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let str_req = |k: &str| str_opt(k).ok_or_else(|| format!("missing required field `{k}`"));

    match op_name {
        "status" => Ok(OperationV1::Status { service: svc }),
        "logs" => {
            let level = match str_opt("level") {
                Some(raw) => Some(
                    Severity::parse(&raw)
                        .ok_or_else(|| format!("invalid severity level `{raw}`"))?,
                ),
                None => None,
            };
            Ok(OperationV1::Logs {
                service: svc,
                level,
                contains: str_opt("contains"),
                filter: str_opt("filter"),
            })
        }
        "aggregate" => Ok(OperationV1::Aggregate {
            service: svc,
            group_by: str_opt("group_by"),
            bucket_ms: args.get("bucket_ms").and_then(Value::as_u64),
            metric_field: str_opt("metric_field"),
            filter: str_opt("filter"),
        }),
        "metrics" => Ok(OperationV1::Metrics {
            query: str_opt("query"),
            metric: str_opt("metric"),
            service: svc,
            step_ms: args.get("step_ms").and_then(Value::as_u64),
        }),
        "records" | "assertions" | "plan" | "compare" => {
            let mut value = args.clone();
            value["op"] = op_name.into();
            if op_name == "assertions" && !value["target"].is_object() {
                value.as_object_mut().unwrap().remove("target");
            }
            serde_json::from_value(value).map_err(|e| e.to_string())
        }
        "trace" => Ok(OperationV1::Trace {
            cursor: str_opt("cursor"),
            trace_id: str_req("trace_id")?,
        }),
        "errors.top" => Ok(OperationV1::ErrorsTop {
            service: svc,
            release: str_opt("release"),
            limit: args
                .get("limit")
                .or_else(|| top.get("limit"))
                .and_then(Value::as_u64)
                .map_or(10, |v| (v as u32).clamp(1, 100)),
            include_handled: args
                .get("include_handled")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        "errors.show" => Ok(OperationV1::ErrorsShow {
            group: str_req("group")?,
            service: svc,
        }),
        "errors.compare" => Ok(OperationV1::ErrorsCompare {
            service: svc,
            release: str_req("release")?,
            against: str_req("against")?,
            limit: args
                .get("limit")
                .or_else(|| top.get("limit"))
                .and_then(Value::as_u64)
                .map_or(10, |v| (v as u32).clamp(1, 100)),
        }),
        "slow.top" => Ok(OperationV1::SlowTop {
            service: svc,
            threshold_ms: args
                .get("threshold_ms")
                .and_then(Value::as_u64)
                .unwrap_or(1_000),
            limit: args
                .get("limit")
                .or_else(|| top.get("limit"))
                .and_then(Value::as_u64)
                .map_or(10, |v| (v as u32).clamp(1, 100)),
        }),
        "slow.show" => Ok(OperationV1::SlowShow {
            trace_id: str_req("trace_id")?,
        }),
        "perf.compare" => Ok(OperationV1::PerfCompare {
            service: str_req("service")?,
            release: str_req("release")?,
            against: str_req("against")?,
            min_samples: args
                .get("min_samples")
                .and_then(Value::as_u64)
                .unwrap_or(30),
        }),
        "job" => Ok(OperationV1::Job { id: str_req("id")? }),
        "episodes" => Ok(OperationV1::Episodes {
            service: svc,
            open_only: args
                .get("open_only")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        other => Err(format!("unknown operation `{other}`")),
    }
}

/// Progressive TypeScript stub catalog (every stub strictly <= 1.5 KiB).
#[must_use]
pub fn operation_ts_stub(topic: &str) -> Option<&'static str> {
    Some(match topic {
        "assertions" => {
            r#"type AssertionsArgs={op:"assertions",mode:"lookup"|"latest"|"anti_join"|"semi_join"|"left_join",left?:"records"|"traces",key?:string,lineage_id?:string,value_filter?:{eq?:{type:"bool"|"int"|"float"|"string"|"json",value:unknown},state?:"active"|"retracted"|"conflict"},as_of_recorded_ns?:string,cursor?:string,targets?:object[]}
// value_filter: joins only. semi_join -> {matched,ambiguous,unaddressable_count,join_honesty}; left_join -> {rows:{target,assertions,unmatched}[],unaddressable_count,join_honesty}
// join_honesty "unverified": never read a missing match as absence"#
        }
        "snapshot" => {
            r#"type SnapshotArgs={capture_snapshot?:true,snapshot?:SnapshotFrontierV1}
// Add to records|trace|logs|aggregate|assertions|plan|compare. Capture returns result.snapshot
// (<=32 KiB, else snapshot_too_large). Replay: same op, targets and absolute from_ms/to_ms plus
// snapshot; pass next.cursor for page 2. Budget and encoding may change.
// Result: snapshot_status "reproducible"|"snapshot_expired", snapshot_reasons?, semantic_hash.
// Expired data is partial evidence. Pins are created by operators, never by these tools."#
        }
        "plan" => r#"type PlanArgs={op:"plan",plan:object}"#,
        "compare" => {
            r#"type CompareArgs={op:"compare",baseline:object,candidate:object,metric_fields?:string[],assertion_keys?:string[],min_samples?:number}"#
        }
        "status" => {
            "type StatusArgs={target?:string|string[];service?:string;since?:string;encoding?:\"objects\"|\"rows\";max_bytes?:number};"
        }
        "records" => {
            "type RecordsArgs={op:\"records\";select?:string[];include_body?:boolean;include_definition?:boolean;filter?:string;cursor?:string;encoding?:\"objects\"|\"rows\"};"
        }
        "logs" => {
            "type LogsArgs={op:\"logs\";target?:string|string[];service?:string;level?:\"trace\"|\"debug\"|\"info\"|\"warning\"|\"error\"|\"critical\";contains?:string;filter?:string;since?:string;limit?:number;encoding?:\"objects\"|\"rows\"};"
        }
        "aggregate" => {
            "type AggArgs={op:\"aggregate\";target?:string|string[];service?:string;group_by?:string;bucket_ms?:number;metric_field?:string;filter?:string;since?:string};"
        }
        "metrics" => {
            "type MetricsArgs={op:\"metrics\";target?:string|string[];metric?:string;service?:string;query?:string;since?:string;encoding?:\"objects\"|\"rows\"};"
        }
        "trace" => {
            "type TraceArgs={op:\"trace\";trace_id:string;cursor?:string;target?:string|string[];since?:string};"
        }
        "errors.top" => {
            "type ErrorsTopArgs={op:\"errors.top\";target?:string|string[];service?:string;release?:string;limit?:number;include_handled?:boolean;since?:string;encoding?:\"objects\"|\"rows\"};"
        }
        "errors.show" => {
            "type ErrorsShowArgs={op:\"errors.show\";group:string;service?:string;target?:string|string[];since?:string};"
        }
        "errors.compare" => {
            "type ErrorsCompareArgs={op:\"errors.compare\";release:string;against:string;service?:string;limit?:number;since?:string};"
        }
        "slow.top" => {
            "type SlowTopArgs={op:\"slow.top\";target?:string|string[];service?:string;threshold_ms?:number;limit?:number;since?:string;encoding?:\"objects\"|\"rows\"};"
        }
        "slow.show" => {
            "type SlowShowArgs={op:\"slow.show\";trace_id:string;target?:string|string[];since?:string};"
        }
        "perf.compare" => {
            "type PerfCompareArgs={op:\"perf.compare\";service:string;release:string;against:string;min_samples?:number;since?:string};"
        }
        "episodes" => {
            "type EpisodesArgs={op:\"episodes\";service?:string;open_only?:boolean;target?:string|string[];since?:string};"
        }
        "evidence" => {
            "type EvidenceArgs={artifact_id?:string;offset?:number;error_group?:string;trace_id?:string;episode_key?:string;evidence_ref?:EvidenceRef;service?:string;view?:\"summary\"|\"diagnostic\";max_bytes?:number;since?:string};"
        }
        "job" => "type JobArgs={id:string;action?:\"get\"|\"cancel\"};",
        _ => return None,
    })
}

/// Exactly 5 strictly read-only MCP tool schemas.
#[must_use]
pub fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "vela_describe",
            "description": "Progressive read-only discovery: returns <=1 KiB root catalog or <=1.5 KiB TypeScript stub for an operation/targets/capabilities.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topic": { "type": "string", "description": "root | targets | capabilities | snapshot | <op name> | evidence | job" }
                }
            }
        }),
        json!({
            "name": "vela_status",
            "description": "Read-only entry-point service health overview (unknown != healthy, measurement health separated, <=4 KiB default).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "target": { "type": "string" },
                    "service": { "type": "string" },
                    "since": { "type": "string" },
                    "encoding": { "type": "string", "enum": ["objects", "rows"] },
                    "max_bytes": { "type": "integer" }
                }
            }
        }),
        json!({
            "name": "vela_query",
            "description": "Canonical read-only QueryV1 execution across local or authorized remote targets with honest coverage and opt-in columnar rows.",
            "inputSchema": {
                "type": "object",
                "oneOf":[{"required":["op"]},{"required":["v","operation","range"]}],
                "properties": {
                    "op": { "type": "string" },
                    "target": { "type": "string" },
                    "service": { "type": "string" },
                    "since": { "type": "string" },
                    "from": { "type": "string" },
                    "to": { "type": "string" },
                    "args": { "type": "object" },
                    "limit": { "type": "integer" },
                    "encoding": { "type": "string", "enum": ["objects", "rows"] },
                    "max_bytes": { "type": "integer" },
                    "capture_snapshot": { "type": "boolean" },
                    "snapshot": { "type": "object" }
                }
            }
        }),
        json!({
            "name": "vela_evidence",
            "description": "Read-only bounded incident packet assembly from error_group, trace_id, episode_key, or EvidenceRef (<=16 KiB default, telemetry_untrusted:true).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "error_group": { "type": "string" },
                    "trace_id": { "type": "string" },
                    "episode_key": { "type": "string" },
                    "evidence_ref": { "type": "object" },
                    "artifact_id":{"type":"string"},"offset":{"type":"integer","minimum":0},
                    "service": { "type": "string" },
                    "view": { "type": "string", "enum": ["summary", "diagnostic"] },
                    "since": { "type": "string" },
                    "max_bytes": { "type": "integer" }
                }
            }
        }),
        json!({
            "name": "vela_job",
            "description": "Inspect or cancel caller-owned asynchronous diagnostic job handles.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "action": { "type": "string", "enum": ["get", "cancel"] }
                }
            }
        }),
    ]
}

impl McpServer {
    fn preview(&self, rpc: &Value, args: &Value) -> Value {
        use base64::prelude::*;
        use std::io::Read;
        let cap = args
            .get("max_bytes")
            .map_or(DEFAULT_EVIDENCE_MAX_BYTES as u64, |v| {
                v.as_u64().unwrap_or(0)
            })
            .min(u64::from(self.max_bytes))
            .min(
                self.ctx
                    .auth
                    .as_ref()
                    .map_or(65536, |a| u64::from(a.artifact_cap())),
            ) as usize;
        let wrap = |v: Value, error: bool| json!({"jsonrpc":"2.0","id":rpc,"result":{"content":[{"type":"text","text":v.to_string()}],"isError":error}});
        let run = || -> Option<Value> {
            let auth = self.ctx.auth.as_ref()?;
            let id = args["artifact_id"].as_str()?;
            let offset = args.get("offset").map_or(Some(0), Value::as_u64)?;
            let mut d = match auth.artifact(id) {
                Ok(d) => d,
                Err(e) if e.to_string() == "gone" => {
                    return Some(wrap(
                        json!({"redacted":true,"telemetry_untrusted":true,"truncated":false,"next_offset":null,"byte_len":null,"media_type":null}),
                        false,
                    ));
                }
                Err(_) => return None,
            };
            let len = d.descriptor.byte_len;
            if offset > len {
                return None;
            }
            let packet = |data: &[u8]| {
                let next = offset + data.len() as u64;
                wrap(
                    json!({"data_base64":BASE64_STANDARD.encode(data),"byte_len":len,"media_type":d.descriptor.media_type,"offset":offset,"next_offset":next,"truncated":next<len,"redacted":false,"telemetry_untrusted":true}),
                    false,
                )
            };
            let overhead = packet(&[]).to_string().len() + 21;
            let size = ((cap.checked_sub(overhead)? / 4) * 3).min((len - offset) as usize);
            if size == 0 && offset < len {
                return None;
            }
            d.body.skip(offset).ok()?;
            let mut b = vec![0; size];
            d.body.read_exact(&mut b).ok()?;
            Some(packet(&b))
        };
        let v = run().unwrap_or_else(|| wrap(json!({"error":"artifact unavailable"}), true));
        if v.to_string().len() <= cap {
            v
        } else {
            json!({"jsonrpc":"2.0","id":null,"error":{"code":-32602,"message":"byte budget"}})
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use vela_core::Row;
    use vela_fs::{LogFsStore, Policy};

    fn temp_store(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "vela-mcp-test-{label}-{}-{}",
            std::process::id(),
            vela_fs::now_epoch_ms()
        ));
        std::fs::create_dir_all(dir.join("logs/api")).unwrap();
        let mut w = LogFsStore::open(dir.join("logs/api"), Some(Policy::default())).unwrap();
        w.write_legacy_row(&Row {
            ts_ms: vela_fs::now_epoch_ms().saturating_sub(1_000),
            id: None,
            level: Severity::Error,
            service: "api".into(),
            code: Some("E500".into()),
            trace_id: Some("abcdef0123456789abcdef0123456789".into()),
            msg: "boom\x07bearer secret-tok-99".into(),
            vela_service_id: None,
            fields: BTreeMap::from([
                ("vela.error.group".into(), json!("v1:1234567890abcdef")),
                ("vela.error.is_failure".into(), json!(true)),
            ]),
        })
        .unwrap();
        dir
    }

    #[test]
    fn mcp_exposes_five_readonly_tools_and_enforces_discovery_size_caps() {
        let mut srv = McpServer::new(QueryContext::default(), "0.3.0");
        let list = srv
            .handle_message(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
            .unwrap();
        let tools = list["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 5);
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(
            names,
            vec![
                "vela_describe",
                "vela_status",
                "vela_query",
                "vela_evidence",
                "vela_job"
            ]
        );

        let root_call = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "vela_describe", "arguments": {} }
            }))
            .unwrap();
        let root_text = root_call["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            root_text.len() <= MAX_DISCOVERY_ROOT_BYTES,
            "root discovery {} > {}",
            root_text.len(),
            MAX_DISCOVERY_ROOT_BYTES
        );
        // Must NOT duplicate structuredContent alongside JSON text.
        assert!(root_call["result"].get("structuredContent").is_none());

        for topic in [
            "status",
            "logs",
            "aggregate",
            "metrics",
            "trace",
            "errors.top",
            "errors.show",
            "errors.compare",
            "slow.top",
            "slow.show",
            "perf.compare",
            "episodes",
            "evidence",
            "job",
            "assertions",
            "snapshot",
        ] {
            let stub_call = srv
                .handle_message(&json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": { "name": "vela_describe", "arguments": { "topic": topic } }
                }))
                .unwrap();
            let text = stub_call["result"]["content"][0]["text"].as_str().unwrap();
            assert!(
                text.len() <= MAX_DISCOVERY_TOPIC_BYTES,
                "topic {topic} stub {} > {}",
                text.len(),
                MAX_DISCOVERY_TOPIC_BYTES
            );
        }
    }

    #[test]
    fn mcp_query_evidence_and_columnar_rows_scrub_and_bound_outputs() {
        let dir = temp_store("e2e");
        let ctx = QueryContext {
            node_id: "box-1".into(),
            data_dir: Some(dir.clone()),
            ..QueryContext::default()
        };
        let mut srv = McpServer::new(ctx, "0.3.0");

        let page = srv
            .tool_query(&json!({"op":"records","since":"1h","select":["origin"]}))
            .unwrap();
        assert!(page["data"]["records"][0]["origin"]["generation"].is_string());
        assert!(operation_ts_stub("records").unwrap().contains("select"));
        // A captured frontier survives the tool boundary and replays unchanged.
        let call = |srv: &mut McpServer, args: Value| -> Value {
            let r = srv
                .handle_message(&json!({"jsonrpc":"2.0","id":9,"method":"tools/call",
                    "params":{"name":"vela_query","arguments":args}}))
                .unwrap();
            serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
        };
        let to_ms = vela_fs::now_epoch_ms();
        let mut args = json!({"op":"records","from_ms":to_ms-3_600_000,"to_ms":to_ms,"max_bytes":32768,"capture_snapshot":true});
        let first = call(&mut srv, args.clone());
        assert_eq!(first["snapshot_status"], "reproducible", "{first}");
        args.as_object_mut().unwrap().remove("capture_snapshot");
        args["snapshot"] = first["snapshot"].clone();
        let again = call(&mut srv, args);
        assert_eq!(again["snapshot_status"], "reproducible", "{again}");
        assert_eq!(again["data"], first["data"]);
        let features =
            srv.tool_describe(&json!({"topic":"capabilities"})).unwrap()["features"].clone();
        for f in ["snapshot_v1", "assertion_joins_v1"] {
            assert!(features.as_array().unwrap().contains(&json!(f)));
        }
        for topic in ["assertions", "plan", "compare", "snapshot"] {
            assert!(operation_ts_stub(topic).unwrap().contains(topic));
        }
        assert_eq!(tool_definitions().len(), 5);
        // Columnar rows opt-in on vela_query
        let q = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "vela_query",
                    "arguments": { "op": "logs", "since": "1h", "encoding": "rows" }
                }
            }))
            .unwrap();
        let text = q["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            !text.contains("secret-tok-99"),
            "must scrub secrets: {text}"
        );
        assert!(!text.contains('\x07'), "must strip control chars");
        let parsed: Value = serde_json::from_str(text).unwrap();
        assert_eq!(parsed["telemetry_untrusted"], true);
        assert!(parsed["data"]["cols"].is_array());
        assert!(parsed["data"]["rows"].is_array());

        // Self-correcting error stub on invalid op
        let bad = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": { "name": "vela_query", "arguments": { "op": "trace" } }
            }))
            .unwrap();
        assert_eq!(bad["result"]["isError"], true);
        let bad_text = bad["result"]["content"][0]["text"].as_str().unwrap();
        assert!(bad_text.contains("TraceArgs"), "{bad_text}");

        // Evidence packet
        let ev = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "vela_evidence",
                    "arguments": { "error_group": "v1:1234567890abcdef", "since": "1h" }
                }
            }))
            .unwrap();
        let ev_text = ev["result"]["content"][0]["text"].as_str().unwrap();
        assert!(ev_text.len() <= DEFAULT_EVIDENCE_MAX_BYTES);
        let ev_json: Value = serde_json::from_str(ev_text).unwrap();
        assert_eq!(ev_json["telemetry_untrusted"], true);
        assert_eq!(ev_json["evidence"]["count"], 1);

        // Job get & cancel
        srv.insert_job(JobRecord {
            id: "job-1".into(),
            state: "pending".into(),
            created_ms: 1,
            result: None,
        });
        let cancel = srv
            .handle_message(&json!({
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": { "name": "vela_job", "arguments": { "id": "job-1", "action": "cancel" } }
            }))
            .unwrap();
        let cancel_json: Value =
            serde_json::from_str(cancel["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(cancel_json["state"], "cancelled");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
