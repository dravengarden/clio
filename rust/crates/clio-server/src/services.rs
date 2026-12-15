//! Each opt-in role has its own listener, admission budgets and authenticated callers.
use crate::{ClioConfig, hub_relay::Store};
use anyhow::{Result, ensure};
use bytes::Bytes;
use clio_core::batch::safe_id;
use clio_mcp::{MCP_PROTOCOL_VERSION, McpServer};
use clio_query::{
    AuthContext,
    exec::ExecPolicy,
    targets::{TargetsConfig, token},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, Response, body::Incoming, service::service_fn};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::Semaphore};

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Token {
    #[serde(default)]
    pub allow_artifact_evidence: bool,
    pub token_file: PathBuf,
    pub tenant_id: String,
    pub allowed_targets: Option<Vec<String>>,
    pub authorized_node_ids: Option<Vec<String>>,
    pub role: Option<String>,
    pub max_window_ms: Option<u64>,
    pub max_bytes: Option<u32>,
    pub max_rows: Option<u32>,
    pub max_groups: Option<u32>,
    pub allowed_ops: Option<Vec<String>>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    #[serde(alias = "http_listen")]
    pub listen: String,
    pub allow_non_loopback: bool,
    pub enable_mcp: bool,
    pub bearer_token_file: Option<PathBuf>,
    pub tokens: Vec<Token>,
    pub targets_file: Option<PathBuf>,
    pub data_dir: Option<PathBuf>,
    pub max_connections: usize,
    pub concurrency: usize,
    pub max_body_bytes: usize,
    pub deadline_ms: u64,
    pub max_bytes: u64,
    pub max_age: String,
    pub lease_ttl_ms: u64,
    pub tenant_max_bytes: u64,
    pub tenant_max_batches: u64,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            listen: String::new(),
            allow_non_loopback: false,
            enable_mcp: false,
            bearer_token_file: None,
            tokens: vec![],
            targets_file: None,
            data_dir: None,
            max_connections: 32,
            concurrency: 4,
            max_body_bytes: 8 << 20,
            deadline_ms: 10000,
            max_bytes: 4 << 30,
            max_age: "24h".into(),
            lease_ttl_ms: 60000,
            tenant_max_bytes: 1 << 30,
            tenant_max_batches: 10000,
        }
    }
}
fn roles(c: &ClioConfig) -> impl Iterator<Item = (&'static str, &Config)> {
    [
        ("query_api", &c.query_api),
        ("assertions_api", &c.assertions_api),
        ("hub", &c.hub),
        ("relay", &c.relay),
    ]
    .into_iter()
    .filter_map(|(k, v)| v.as_ref().map(|v| (k, v)))
}
#[must_use]
pub fn secrets(c: &ClioConfig) -> Vec<(String, PathBuf)> {
    let mut out = vec![];
    if let Some(api) = &c.artifacts_api {
        for t in &api.tokens {
            out.push(("artifacts_api.token_file".into(), t.token_file.clone()));
        }
    }
    for (name, cfg) in roles(c) {
        if let Some(p) = &cfg.bearer_token_file {
            out.push((format!("{name}.bearer_token_file"), p.clone()));
        }
        for (i, t) in cfg.tokens.iter().enumerate() {
            out.push((
                format!("{name}.tokens[{i}].token_file"),
                t.token_file.clone(),
            ));
        }
        if let Some(p) = &cfg.targets_file
            && let Ok(catalog) = TargetsConfig::load_file(p)
        {
            for (id, t) in catalog.targets {
                if let Some(p) = t.bearer_token_file {
                    out.push((format!("{name}.targets.{id}.bearer_token_file"), p));
                }
            }
        }
    }
    out
}
struct Caller {
    secret: Option<String>,
    scope: Token,
    policy: ExecPolicy,
    catalog: TargetsConfig,
    hub: Option<PathBuf>,
    mcp: Mutex<McpServer>,
}
impl Caller {
    fn context(&self) -> clio_query::QueryContext {
        AuthContext::bind(
            (!self.scope.tenant_id.is_empty()).then(|| self.scope.tenant_id.clone()),
            self.scope.allowed_targets.clone(),
            self.policy.clone(),
            self.hub.clone(),
            self.catalog.clone(),
        )
    }
    fn build(c: &ClioConfig, name: &str, cfg: &Config) -> Result<Vec<Self>> {
        let addr: SocketAddr = cfg.listen.parse()?;
        let query = name == "query_api";
        let assertions = name == "assertions_api";
        if assertions {
            ensure!(
                !cfg.enable_mcp
                    && cfg.targets_file.is_none()
                    && cfg.data_dir.is_none()
                    && (addr.ip().is_loopback() || !cfg.tokens.is_empty()),
                "invalid assertion listener"
            );
        }
        ensure!(
            addr.ip().is_loopback() || cfg.allow_non_loopback,
            "{name} non-loopback requires explicit opt-in"
        );
        ensure!(
            (1..=1024).contains(&cfg.max_connections)
                && (1..=64).contains(&cfg.concurrency)
                && (1..=32 << 20).contains(&cfg.max_body_bytes)
                && (1..=120_000).contains(&cfg.deadline_ms),
            "invalid {name} limits"
        );
        ensure!(
            cfg.bearer_token_file.is_none() || cfg.tokens.is_empty(),
            "ambiguous authentication"
        );
        if let Some(p) = &cfg.bearer_token_file {
            ensure!(!p.as_os_str().is_empty(), "empty credential path");
        }
        if !query && !assertions {
            ensure!(
                !cfg.enable_mcp && cfg.targets_file.is_none(),
                "read options on batch listener"
            );
            ensure!(
                !cfg.tokens.is_empty()
                    && cfg
                        .data_dir
                        .as_ref()
                        .is_some_and(|p| !p.as_os_str().is_empty() && *p != c.storage.data_dir)
                    && cfg.tenant_max_bytes > 0
                    && cfg.max_bytes > 0
                    && cfg.tenant_max_batches > 0
                    && cfg.lease_ttl_ms > 0
                    && crate::parse_duration_ms(&cfg.max_age).is_ok_and(|v| v > 0),
                "invalid {name} storage or tokens"
            );
        }
        let catalog = cfg
            .targets_file
            .as_deref()
            .map(TargetsConfig::load_file)
            .transpose()?
            .unwrap_or_default();
        for e in catalog.targets.values() {
            if let Some(p) = &e.bearer_token_file {
                token(p)?;
            }
        }
        let mut scopes = cfg.tokens.clone();
        if scopes.is_empty() {
            ensure!(
                addr.ip().is_loopback() || cfg.bearer_token_file.is_some(),
                "missing bearer authentication"
            );
            scopes.push(Token {
                token_file: cfg.bearer_token_file.clone().unwrap_or_default(),
                ..Default::default()
            });
        }
        let mut callers: Vec<Self> = vec![];
        for mut scope in scopes {
            if assertions {
                if cfg.tokens.is_empty() {
                    scope.role = Some("assertion_admin".into());
                }
                ensure!(
                    matches!(
                        scope.role.as_deref(),
                        Some("assertion_admin" | "assertion_writer")
                    ),
                    "invalid assertion role"
                );
            }
            if !cfg.tokens.is_empty() {
                ensure!(
                    safe_id(&scope.tenant_id) && !scope.token_file.as_os_str().is_empty(),
                    "invalid tenant or token"
                );
            }
            if !query && !assertions {
                ensure!(
                    scope
                        .authorized_node_ids
                        .as_ref()
                        .is_some_and(|ids| !ids.is_empty() && ids.iter().all(|v| safe_id(v))),
                    "missing node authorization"
                );
                ensure!(
                    matches!(
                        (name, scope.role.as_deref()),
                        ("hub", None | Some("producer")) | ("relay", Some("producer" | "drainer"))
                    ),
                    "invalid role"
                );
            }
            let secret = if scope.token_file.as_os_str().is_empty() {
                None
            } else {
                Some(format!("Bearer {}", token(&scope.token_file)?))
            };
            ensure!(
                !callers.iter().any(|a| a.secret == secret),
                "duplicate bearer"
            );
            let mut policy = ExecPolicy::default();
            policy.node.clone_from(&c.machine);
            let mut dir = cfg
                .data_dir
                .clone()
                .unwrap_or_else(|| c.storage.data_dir.clone());
            if !scope.tenant_id.is_empty() {
                dir.push(&scope.tenant_id);
            }
            policy.data_dir = Some(dir);
            policy.allow_artifact_evidence = query && scope.allow_artifact_evidence;
            policy.artifact_root = policy
                .allow_artifact_evidence
                .then(|| c.storage.data_dir.clone());
            policy.max_bytes = scope.max_bytes.unwrap_or(policy.max_bytes);
            policy.max_rows = scope.max_rows.unwrap_or(policy.max_rows);
            policy.max_groups = scope.max_groups.unwrap_or(policy.max_groups);
            policy.max_window_ms = scope.max_window_ms.unwrap_or(policy.max_window_ms);
            policy.allowed_ops.clone_from(&scope.allowed_ops);
            ExecPolicy::parse_toml(&toml::to_string(&policy)?)?;
            let hub = c.hub.as_ref().and_then(|h| h.data_dir.clone());
            let ctx = AuthContext::bind(
                (!scope.tenant_id.is_empty()).then(|| scope.tenant_id.clone()),
                scope.allowed_targets.clone(),
                policy.clone(),
                hub.clone(),
                catalog.clone(),
            );
            let mcp = Mutex::new(
                McpServer::new(ctx, env!("CARGO_PKG_VERSION")).with_max_bytes(policy.max_bytes),
            );
            callers.push(Self {
                secret,
                scope,
                policy,
                catalog: catalog.clone(),
                hub,
                mcp,
            });
        }
        Ok(callers)
    }
}
pub fn validate(c: &ClioConfig) -> Result<()> {
    crate::assertions::limits(c)?;
    let mut addrs = vec![];
    crate::artifacts::validate(c)?;
    if let Some(a) = c.server.effective_http_listen() {
        addrs.push(a.parse::<SocketAddr>()?);
    }
    if let Some(api) = &c.artifacts_api {
        let a = api.listen.parse::<SocketAddr>()?;
        ensure!(a.port() == 0 || !addrs.contains(&a), "duplicate listener");
        addrs.push(a);
    }
    for (name, cfg) in roles(c) {
        Caller::build(c, name, cfg)?;
        let a: SocketAddr = cfg.listen.parse()?;
        ensure!(a.port() == 0 || !addrs.contains(&a), "duplicate listener");
        addrs.push(a);
    }
    if let (Some(h), Some(r)) = (&c.hub, &c.relay) {
        ensure!(
            h.data_dir != r.data_dir,
            "hub and relay need separate directories"
        );
    }
    Ok(())
}
pub(crate) struct Listener {
    tcp: TcpListener,
    service: Arc<Service>,
}
struct Service {
    assertions: Option<crate::assertions::Shared>,
    cfg: Config,
    callers: Vec<Caller>,
    store: Option<Mutex<Store>>,
    work: Arc<Semaphore>,
    body: Arc<Semaphore>,
    addr: SocketAddr,
}
pub(crate) async fn bind(
    c: &ClioConfig,
    owner: Option<&crate::assertions::Shared>,
) -> Result<Vec<Listener>> {
    validate(c)?;
    let mut listeners = vec![];
    for (name, cfg) in roles(c) {
        let tcp = TcpListener::bind(&cfg.listen).await?;
        let addr = tcp.local_addr()?;
        let store = if matches!(name, "query_api" | "assertions_api") {
            None
        } else {
            Some(Mutex::new(Store::open(cfg, name == "relay")?))
        };
        let service = Service {
            assertions: owner.filter(|_| name == "assertions_api").cloned(),
            cfg: cfg.clone(),
            callers: Caller::build(c, name, cfg)?,
            store,
            addr,
            work: Arc::new(Semaphore::new(cfg.concurrency)),
            body: Arc::new(Semaphore::new(
                cfg.max_body_bytes.div_ceil(1024) * cfg.concurrency,
            )),
        };
        listeners.push(Listener {
            tcp,
            service: Arc::new(service),
        });
    }
    Ok(listeners)
}
type Reply = Response<Full<Bytes>>;
fn reply(status: u16, value: &Value) -> Reply {
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(Full::new(if status == 202 {
            Bytes::new()
        } else {
            Bytes::from(value.to_string())
        }))
        .unwrap()
}
impl Listener {
    pub async fn run(self) {
        let slots = Arc::new(Semaphore::new(self.service.cfg.max_connections));
        while let Ok((stream, _)) = self.tcp.accept().await {
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let service = self.service.clone();
            tokio::spawn(async move {
                let _slot = slot;
                let limit = Duration::from_millis(service.cfg.deadline_ms);
                let handler = service_fn(move |req| {
                    let s = service.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            s.handle(req)
                                .await
                                .unwrap_or_else(|code| reply(code, &Value::Null)),
                        )
                    }
                });
                let mut http = hyper::server::conn::http1::Builder::new();
                http.keep_alive(false);
                let _ = tokio::time::timeout(
                    limit,
                    http.serve_connection(hyper_util::rt::TokioIo::new(stream), handler),
                )
                .await;
            });
        }
    }
}
impl Service {
    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply, u16> {
        let headers = req.headers();
        if headers.get_all("authorization").iter().count() > 1
            || headers.get_all("mcp-protocol-version").iter().count() > 1
        {
            return Err(400);
        }
        let auth = headers
            .get("authorization")
            .map(|h| h.to_str().map_err(|_| 401u16))
            .transpose()?;
        let caller = self
            .callers
            .iter()
            .position(|c| c.secret.as_deref() == auth)
            .ok_or(401u16)?;
        let path = req.uri().path().to_owned();
        let mcp = path == "/v1/mcp" && self.store.is_none();
        if mcp && !self.cfg.enable_mcp {
            return Err(404);
        }
        if req.method()
            != if self.assertions.is_some() && path.starts_with("/v1/assertions/pins/") {
                "DELETE"
            } else if path == "/v1/capabilities" {
                "GET"
            } else {
                "POST"
            }
        {
            return Err(405);
        }
        if mcp
            && self.addr.ip().is_loopback()
            && headers.get("host").is_none_or(|host| {
                host != self.addr.to_string().as_str()
                    && host != format!("localhost:{}", self.addr.port()).as_str()
            })
        {
            return Err(403);
        }
        if headers.get_all("origin").iter().count() > 1
            || headers
                .get("origin")
                .is_some_and(|o| o != format!("http://{}", self.addr).as_str())
        {
            return Err(403);
        }
        if mcp
            && headers
                .get("mcp-protocol-version")
                .is_some_and(|v| v != MCP_PROTOCOL_VERSION)
        {
            return Err(400);
        }
        let work = self.work.clone().try_acquire_owned().map_err(|_| 429u16)?;
        let limit = if self.assertions.is_some() {
            self.cfg.max_body_bytes.min(1 << 20)
        } else if self.store.is_some() {
            self.cfg.max_body_bytes
        } else {
            self.cfg.max_body_bytes.min(65536)
        };
        let permit = self
            .body
            .clone()
            .try_acquire_many_owned(limit.div_ceil(1024) as u32)
            .map_err(|_| 429u16)?;
        let bytes = Limited::new(req.into_body(), limit)
            .collect()
            .await
            .map_err(|_| 413u16)?
            .to_bytes();
        tokio::task::spawn_blocking(move || {
            let _guards = (work, permit);
            let c = &self.callers[caller];
            if let Some(owner) = &self.assertions {
                return crate::assertions::request(owner, &path, &c.scope, &bytes)
                    .map(|v| reply(200, &v));
            }
            if let Some(store) = &self.store {
                return store
                    .lock()
                    .map_err(|_| 500u16)?
                    .request(&path, &c.scope, &bytes)
                    .map(|(code, v)| reply(code, &v))
                    .map_err(|_| 500u16);
            }
            let v = match path.as_str() {
                "/v1/capabilities" => json!(c.policy.hello(env!("CARGO_PKG_VERSION"))),
                "/v1/query" => {
                    let q = serde_json::from_slice(&bytes).map_err(|_| 400u16)?;
                    let start = clio_meta::enabled().then(std::time::Instant::now);
                    let result = clio_query::execute(&q, &c.context());
                    if let Some(start) = start {
                        clio_meta::emit(clio_meta::Event::QueryMicros(
                            start.elapsed().as_micros() as u64
                        ));
                    }
                    match result {
                        Ok(v) => json!(v),
                        Err(e) => {
                            let msg = e.to_string();
                            let code = match msg.as_str() {
                                "invalid_cursor" | "cursor_expired" => msg.as_str(),
                                _ if msg.contains("invalid_argument") => "invalid_argument",
                                _ => return Err(403),
                            };
                            return Ok(reply(400, &json!({"error":code})));
                        }
                    }
                }
                "/v1/mcp" => {
                    let req: Value = serde_json::from_slice(&bytes).map_err(|_| 400u16)?;
                    if req["jsonrpc"] != "2.0" || !req["method"].is_string() {
                        return Err(400);
                    }
                    let Some(value) = c.mcp.lock().map_err(|_| 500u16)?.handle_message(&req) else {
                        return Ok(reply(202, &Value::Null));
                    };
                    value
                }
                _ => return Err(404),
            };
            Ok(reply(200, &v))
        })
        .await
        .map_err(|_| 500u16)?
    }
}

#[test]
fn assertion_listener_auth_pins_and_mapping() {
    use std::fs;
    let root = std::env::temp_dir().join(format!("assert-api-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let token = root.join("auth");
    fs::write(&token, "test-token").unwrap();
    let mut cfg:ClioConfig=serde_json::from_value(json!({"machine":"test","storage":{"data_dir":root},"assertions_api":{"listen":"0.0.0.0:0","allow_non_loopback":true}})).unwrap();
    assert!(validate(&cfg).is_err());
    cfg.assertions_api=Some(serde_json::from_value(json!({"listen":"127.0.0.1:0","tokens":[{"tenant_id":"blue","token_file":token,"role":"assertion_admin"}]})).unwrap());
    let mut rule = json!({"tenant_id":"blue","allowed_lineages":[],"event_name":"update"});
    cfg.signals.assertions = Some(serde_json::from_value(json!({"otlp_mappings":[rule]})).unwrap());
    assert!(validate(&cfg).is_err());
    rule["allowed_lineages"] = json!(["one"]);
    cfg.signals.assertions = Some(serde_json::from_value(json!({"otlp_mappings":[rule]})).unwrap());
    let owner = crate::assertions::open(&cfg).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = rt
        .block_on(bind(&cfg, owner.as_ref()))
        .unwrap()
        .pop()
        .unwrap();
    let url = format!(
        "http://{}/v1/assertions",
        listener.tcp.local_addr().unwrap()
    );
    let handle = rt.spawn(listener.run());
    let target = json!({"type":"entity","kind":"item","id":"x"});
    let v = json!({"assertion_id":"one","tenant_id":"red","lineage_id":"one","target":target,"revision":"1","key":"label","op":{"type":"retract"}});
    assert!(ureq::post(&url).send_json(&v).is_err());
    let auth = "Bearer test-token";
    let mut conflict = v.clone();
    conflict["revision"] = json!("2");
    let result: Value = ureq::post(&url)
        .header("Authorization", auth)
        .send_json(json!([v, v, conflict]))
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap();
    assert_eq!(result["items"][1]["status"], "deduplicated");
    assert_eq!(result["items"][2]["status"], "conflict");
    ureq::post(format!("{url}/pins"))
        .header("Authorization", auth)
        .send_json(json!({"pin_id":"one","target":target,"key":"label","lineage_id":"one"}))
        .unwrap();
    ureq::delete(format!("{url}/pins/one"))
        .header("Authorization", auth)
        .call()
        .unwrap();
    let queue = crate::assertions::Queue::start(&cfg, owner.clone()).unwrap();
    let def = clio_core::Definition::service("api");
    let mut row = clio_core::LogRecord {
        event_name: Some("update".into()),
        attributes: v.as_object().unwrap().clone(),
        ..Default::default()
    };
    row.attributes.insert("assertion_id".into(), json!("two"));
    row.attributes.insert("op".into(), json!("retract"));
    row.attributes.insert("lineage_id".into(), json!("blocked"));
    queue.send(&def, &row);
    row.attributes.insert("lineage_id".into(), json!("one"));
    let guard = owner.as_ref().unwrap().lock().unwrap();
    for _ in 0..270 {
        queue.send(&def, &row);
    }
    drop(guard);
    for _ in 0..200 {
        if let Ok(s) = clio_fs::assertions::Snapshot::open(&root)
            && !s.reasons(0).is_empty()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let snapshot = clio_fs::assertions::Snapshot::open(&root).unwrap();
    assert_eq!(snapshot.reasons(0), ["otlp_mapping_queue_loss"]);
    let rows = snapshot.lookup("blue", None, None, None).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(json!(rows[1])["source"], "otlp_mapping");
    assert!(snapshot.lookup("red", None, None, None).unwrap().is_empty());
    handle.abort();
    drop(rt);
    drop(queue);
    drop(owner);
    fs::remove_dir_all(root).unwrap();
}
