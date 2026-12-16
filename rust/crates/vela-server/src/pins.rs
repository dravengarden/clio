//! Host-operator retention pins over the opt-in `[pins_api]` listener.
use crate::{StreamManager, VelaConfig, services::Token};
use anyhow::{Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{io, path::PathBuf};
use vela_fs::pins::{self, Limits, Request, StreamPin};

const BASE: &str = "/v1/pins/streams";

/// Validated pin ceilings from `[storage]`.
pub fn limits(c: &VelaConfig) -> Result<Limits> {
    let size = |s: &str| crate::parse_byte_size(s).map_err(anyhow::Error::msg);
    let mut l = Limits::new(size(&c.storage.global_max_bytes)?);
    l.max_ttl_ms = crate::parse_duration_ms(&c.storage.max_pin_ttl).map_err(anyhow::Error::msg)?;
    ensure!(
        (1..=pins::HARD_MAX_PIN_TTL_MS).contains(&l.max_ttl_ms),
        "storage.max_pin_ttl must be positive and at most 365d"
    );
    if let Some(cap) = &c.storage.max_pinned_bytes {
        l.max_pinned_bytes = size(cap)?;
    }
    Ok(l)
}

/// Log streams belong to the host, so a tenant's credential never reaches them.
pub(crate) fn valid_scope(t: &Token) -> bool {
    matches!(t.role.as_deref(), Some("pin_admin" | "pin_reader"))
        && matches!(t.tenant_id.as_str(), "" | "host")
        && !t.token_file.as_os_str().is_empty()
        && t.allowed_streams.as_ref().is_none_or(|streams| {
            !streams.is_empty()
                && streams.iter().all(|s| {
                    s.split_once('/')
                        .is_some_and(|(k, v)| pins::stream_dir("".as_ref(), k, v).is_ok())
                })
        })
}

/// Live mutations run on the stream's own writer; idle streams are locked here.
pub(crate) struct Owner {
    root: PathBuf,
    limits: Limits,
    manager: std::sync::Weak<StreamManager>,
}
impl Owner {
    pub(crate) fn new(c: &VelaConfig, manager: &std::sync::Arc<StreamManager>) -> Result<Self> {
        Ok(Self {
            root: c.storage.data_dir.clone(),
            limits: limits(c)?,
            manager: std::sync::Arc::downgrade(manager),
        })
    }
    fn create(&self, kind: &str, stream: &str, request: Request) -> io::Result<StreamPin> {
        let manager = self.manager.upgrade().ok_or_else(closed)?;
        match manager.writer(kind, stream) {
            Some(writer) => {
                let lock = pins::lock_store(&self.root)?;
                writer.with_pins(|dir, access| {
                    pins::create(&self.root, dir, request, self.limits, access, &lock)
                })
            }
            None => pins::create_offline(&self.root, kind, stream, request, self.limits),
        }
    }
    fn release(&self, kind: &str, stream: &str, pin_id: &str) -> io::Result<()> {
        let manager = self.manager.upgrade().ok_or_else(closed)?;
        match manager.writer(kind, stream) {
            Some(writer) => {
                let lock = pins::lock_store(&self.root)?;
                writer.with_pins(|dir, access| pins::release(dir, pin_id, access, &lock))
            }
            None => pins::release_offline(&self.root, kind, stream, pin_id),
        }
    }

    pub(crate) fn request(
        &self,
        method: &str,
        path: &str,
        query: Option<&str>,
        scope: &Token,
        body: &[u8],
    ) -> std::result::Result<(u16, Value), u16> {
        let visible = |kind: &str, stream: &str| {
            scope
                .allowed_streams
                .as_ref()
                .is_none_or(|all| all.iter().any(|s| *s == format!("{kind}/{stream}")))
        };
        let admin = scope.role.as_deref() == Some("pin_admin");
        if path == BASE && method == "GET" {
            let (mut kind, mut stream) = (None, None);
            for pair in query.into_iter().flat_map(|q| q.split('&')) {
                // Both values are plain identifiers, so escapes are never needed.
                match pair.split_once('=') {
                    Some(("kind", v)) if kind.is_none() => kind = Some(v),
                    Some(("stream", v)) if stream.is_none() => stream = Some(v),
                    _ => return Err(400),
                }
            }
            return Ok(match pins::list(&self.root, kind, stream) {
                Ok(mut all) => {
                    all.retain(|p| visible(&p.kind, &p.stream));
                    (200, json!({ "pins": all }))
                }
                Err(e) => failure(&e),
            });
        }
        if query.is_some() {
            return Err(400);
        }
        if path == BASE {
            #[derive(Deserialize)]
            struct Body {
                kind: String,
                stream: String,
                #[serde(flatten)]
                pin: serde_json::Map<String, Value>,
            }
            if method != "POST" {
                return Err(405);
            }
            if !admin {
                return Err(403);
            }
            let b: Body = serde_json::from_slice(body).map_err(|_| 400u16)?;
            let pin = serde_json::from_value(Value::Object(b.pin)).map_err(|_| 400u16)?;
            if !visible(&b.kind, &b.stream) {
                return Err(403);
            }
            return Ok(match self.create(&b.kind, &b.stream, pin) {
                Ok(pin) => (
                    200,
                    json!(pins::ListedPin {
                        kind: b.kind,
                        stream: b.stream,
                        pin
                    }),
                ),
                Err(e) => failure(&e),
            });
        }
        let parts: Vec<_> = path
            .strip_prefix(BASE)
            .and_then(|p| p.strip_prefix('/'))
            .ok_or(404u16)?
            .split('/')
            .collect();
        let [kind, stream, id] = parts[..] else {
            return Err(404);
        };
        if method != "DELETE" {
            return Err(405);
        }
        if !admin || !visible(kind, stream) {
            return Err(403);
        }
        Ok(match self.release(kind, stream, id) {
            Ok(()) => (200, json!({"released": id})),
            Err(e) => failure(&e),
        })
    }
}

/// A bounded caller of a running daemon's `[pins_api]`.
pub struct Client {
    agent: ureq::Agent,
    origin: String,
    bearer: String,
}
impl Client {
    /// Bearer tokens need verified HTTPS unless the origin is loopback.
    pub fn new(origin: &str, token_file: &std::path::Path) -> Result<Self> {
        vela_query::targets::validate_origin(origin, true)?;
        Ok(Self {
            agent: ureq::Agent::config_builder()
                .proxy(None)
                .max_redirects(0)
                .http_status_as_error(false)
                .timeout_global(Some(std::time::Duration::from_secs(30)))
                .build()
                .new_agent(),
            origin: origin.trim_end_matches('/').into(),
            bearer: format!("Bearer {}", vela_query::targets::token(token_file)?),
        })
    }
    fn call(&self, method: &str, path: &str, body: &str) -> Result<Value> {
        let request = ureq::http::Request::builder()
            .method(method)
            .uri(format!("{}{BASE}{path}", self.origin))
            .header("Authorization", &self.bearer)
            .header("Content-Type", "application/json")
            .body(body)?;
        let mut response = self.agent.run(request)?;
        let status = response.status().as_u16();
        let value: Value = response
            .body_mut()
            .with_config()
            .limit(64 << 20)
            .read_json()
            .unwrap_or_default();
        ensure!(
            status == 200,
            "{}",
            value["error"]
                .as_str()
                .map_or_else(|| format!("pins API returned HTTP {status}"), str::to_owned)
        );
        Ok(value)
    }
    pub fn create(&self, kind: &str, stream: &str, request: &Request) -> Result<pins::ListedPin> {
        let mut body = json!(request);
        body["kind"] = json!(kind);
        body["stream"] = json!(stream);
        Ok(serde_json::from_value(self.call(
            "POST",
            "",
            &body.to_string(),
        )?)?)
    }
    pub fn release(&self, kind: &str, stream: &str, pin_id: &str) -> Result<()> {
        pins::stream_dir("".as_ref(), kind, stream)?;
        ensure!(vela_core::batch::safe_id(pin_id), pins::INVALID);
        self.call("DELETE", &format!("/{kind}/{stream}/{pin_id}"), "")?;
        Ok(())
    }
    pub fn list(&self, kind: Option<&str>, stream: Option<&str>) -> Result<Vec<pins::ListedPin>> {
        pins::stream_dir("".as_ref(), kind.unwrap_or("logs"), stream.unwrap_or("any"))?;
        let query: Vec<_> = [("kind", kind), ("stream", stream)]
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| format!("{k}={v}")))
            .collect();
        let path = if query.is_empty() {
            String::new()
        } else {
            format!("?{}", query.join("&"))
        };
        let mut v = self.call("GET", &path, "")?;
        Ok(serde_json::from_value(v["pins"].take())?)
    }
}

fn closed() -> io::Error {
    io::Error::other(pins::BUSY)
}
/// Known refusals keep their stable code; anything else stays opaque.
fn failure(e: &io::Error) -> (u16, Value) {
    let code = e.to_string();
    let status = match code.as_str() {
        pins::INVALID => 400,
        pins::NOT_FOUND | pins::GENERATION_NOT_FOUND => 404,
        pins::EXISTS => 409,
        pins::BUDGET | pins::LIMIT => 422,
        pins::BUSY | "stream_busy" => 503,
        _ => return (500, json!({"error":"pin_store_unavailable"})),
    };
    (status, json!({ "error": code }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::Path, sync::Arc, time::Duration};
    use vela_core::{Definition, LocalSink, LogRecord};

    fn stream(root: &Path, kind: &str, name: &str) {
        let mut s = vela_fs::LogFsStore::open(root.join(kind).join(name), None).unwrap();
        s.write(
            &LogRecord {
                received_unix_nano: vela_fs::now_epoch_ms() * 1_000_000,
                ..Default::default()
            },
            Some(&Arc::new(Definition::service(name))),
        )
        .unwrap();
        s.flush().unwrap();
    }
    fn call(url: &str, method: &str, token: Option<&str>, body: Option<&Value>) -> (u16, Value) {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(10)))
            .build()
            .into();
        let mut req = ureq::http::Request::builder().method(method).uri(url);
        if let Some(t) = token {
            req = req.header("Authorization", format!("Bearer {t}"));
        }
        let mut res = agent
            .run(
                req.body(body.map(Value::to_string).unwrap_or_default())
                    .unwrap(),
            )
            .unwrap();
        let status = res.status().as_u16();
        (status, res.body_mut().read_json().unwrap_or(Value::Null))
    }

    #[test]
    fn storage_limits_have_documented_defaults_and_ceilings() {
        let cfg = |storage: Value| -> VelaConfig {
            serde_json::from_value(json!({"machine":"m","storage":storage})).unwrap()
        };
        let l = limits(&cfg(json!({"global_max_bytes":"4 MiB"}))).unwrap();
        assert_eq!(
            (l.max_ttl_ms, l.max_pinned_bytes),
            (pins::DEFAULT_MAX_PIN_TTL_MS, 1 << 20)
        );
        assert_eq!(
            limits(&cfg(json!({"max_pinned_bytes":"0"})))
                .unwrap()
                .max_pinned_bytes,
            0
        );
        assert!(limits(&cfg(json!({"max_pin_ttl":"365d"}))).is_ok());
        for bad in ["366d", "0s", "forever"] {
            assert!(limits(&cfg(json!({ "max_pin_ttl": bad }))).is_err());
        }
    }

    #[test]
    fn listener_is_off_by_default_and_host_scoped() {
        let root = std::env::temp_dir().join(format!("vela-pins-cfg-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let token = root.join("token");
        fs::write(&token, "secret").unwrap();
        let check = |api: Value| {
            let cfg: VelaConfig = serde_json::from_value(
                json!({"machine":"m","storage":{"data_dir":root},"pins_api":api}),
            )
            .unwrap();
            crate::services::validate(&cfg).is_ok()
        };
        let with = |extra: Value| {
            let mut t = json!({"token_file":token,"role":"pin_admin"});
            t.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            check(json!({"listen":"127.0.0.1:0","tokens":[t]}))
        };
        assert!(check(Value::Null));
        assert!(with(json!({})));
        assert!(with(json!({"tenant_id":"host","role":"pin_reader"})));
        assert!(with(json!({"allowed_streams":["logs/api"]})));
        for bad in [
            json!({"tenant_id":"blue"}),
            json!({"role":null}),
            json!({"role":"assertion_admin"}),
            json!({"allowed_streams":[]}),
            json!({"allowed_streams":["*"]}),
            json!({"allowed_streams":["logs/../x"]}),
        ] {
            assert!(!with(bad.clone()), "{bad}");
        }
        assert!(
            !check(json!({"listen":"127.0.0.1:0"})),
            "tokens are required"
        );
        assert!(!check(
            json!({"listen":"0.0.0.0:0","tokens":[{"token_file":token,"role":"pin_admin"}]})
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn live_api_pins_open_and_idle_streams_durably() {
        let root = std::env::temp_dir().join(format!("vela-pins-api-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let data = root.join("data");
        stream(&data, "logs", "idle");
        for t in ["admin", "reader", "scoped"] {
            fs::write(root.join(t), t).unwrap();
        }
        // A free port, so the test can reach the listener it configured.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let cfg: VelaConfig = serde_json::from_value(json!({
            "machine":"m",
            "server":{"http_listen":"127.0.0.1:0"},
            "storage":{"data_dir":data,"max_pinned_bytes":"64 MiB"},
            "pins_api":{"listen":format!("127.0.0.1:{port}"),"tokens":[
                {"token_file":root.join("admin"),"role":"pin_admin"},
                {"token_file":root.join("reader"),"role":"pin_reader","tenant_id":"host"},
                {"token_file":root.join("scoped"),"role":"pin_admin","allowed_streams":["logs/api"]}
            ]}
        }))
        .unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let server = rt.block_on(crate::start_server(&cfg, None)).unwrap();
        let otlp = format!("http://{}/v1/logs", server.http_addr.unwrap());
        let logs = json!({"resourceLogs":[{"resource":{"attributes":[
            {"key":"service.name","value":{"stringValue":"api"}}]},
            "scopeLogs":[{"logRecords":[{"timeUnixNano":"1000000","body":{"stringValue":"x"}}]}]}]});
        ureq::post(&otlp).send_json(&logs).unwrap();
        let url = format!("http://127.0.0.1:{port}{BASE}");
        let pin = |stream: &str, id: &str| {
            json!({"kind":"logs","stream":stream,"min_generation":1,"max_generation":1,
                "ttl_ms":60000,"pin_id":id,"reason":"incident"})
        };
        assert_eq!(call(&url, "GET", None, None).0, 401);
        // Open stream: the running writer owns it, so an offline pin is refused.
        let (status, made) = call(&url, "POST", Some("admin"), Some(&pin("api", "a")));
        assert_eq!((status, &made["pin_id"]), (200, &json!("a")), "{made}");
        assert_eq!(pins::read(&data.join("logs/api")).unwrap().pins.len(), 1);
        assert_eq!(
            pins::release_offline(&data, "logs", "api", "a")
                .unwrap_err()
                .to_string(),
            "stream_busy"
        );
        assert_eq!(
            call(&url, "POST", Some("admin"), Some(&pin("idle", "i"))).0,
            200
        );
        let mut missing = pin("api", "b");
        missing["max_generation"] = json!(9);
        for (body, status, code) in [
            (pin("api", "a"), 409, "pin_exists"),
            (missing, 404, "pin_generation_not_found"),
        ] {
            let (s, v) = call(&url, "POST", Some("admin"), Some(&body));
            assert_eq!((s, v["error"].as_str().unwrap()), (status, code));
        }
        assert_eq!(
            call(&url, "POST", Some("reader"), Some(&pin("api", "r"))).0,
            403
        );
        assert_eq!(
            call(&url, "POST", Some("scoped"), Some(&pin("idle", "s"))).0,
            403
        );
        let count = |q: &str, t: &str| {
            call(&format!("{url}{q}"), "GET", Some(t), None).1["pins"]
                .as_array()
                .map(Vec::len)
        };
        assert_eq!(count("", "reader"), Some(2));
        assert_eq!(count("?kind=logs&stream=idle", "reader"), Some(1));
        assert_eq!(count("", "scoped"), Some(1));
        assert_eq!(
            call(&format!("{url}?x=1"), "GET", Some("admin"), None).0,
            400
        );
        assert_eq!(
            call(&format!("{url}/logs/api/a"), "DELETE", Some("reader"), None).0,
            403
        );
        for (path, status) in [
            ("logs/api/a", 200),
            ("logs/api/a", 404),
            ("logs/idle/i", 200),
        ] {
            assert_eq!(
                call(&format!("{url}/{path}"), "DELETE", Some("admin"), None).0,
                status
            );
        }
        assert_eq!(count("", "admin"), Some(0));
        rt.block_on(server.shutdown());
        fs::remove_dir_all(root).unwrap();
    }
}
