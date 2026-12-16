//! Dedicated authenticated opaque transfers, isolated from OTLP and query budgets.
use crate::VelaConfig;
use anyhow::{Result, bail, ensure};
use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use hyper::{
    Request, Response,
    body::{Body, Frame, Incoming},
    service::service_fn,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::spawn_blocking,
};
use vela_fs::artifacts::{Download, Limits, Store};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub profile: Option<String>,
    pub max_bytes: Option<String>,
    pub max_pack_bytes: Option<String>,
    pub max_wal_bytes: Option<String>,
    pub max_objects: Option<usize>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub tenant_id: String,
    pub security_domain: Option<String>,
    pub token_file: PathBuf,
    pub role: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Api {
    pub listen: String,
    pub tokens: Vec<Token>,
    pub max_connections: Option<usize>,
    pub concurrency: Option<usize>,
    pub deadline_ms: Option<u64>,
    pub max_blob_bytes: Option<u64>,
}
type Callers = BTreeMap<String, (String, String)>;
fn settings(c: &VelaConfig) -> Result<(Limits, Callers)> {
    let mut l = Limits::default();
    let mut callers = Callers::new();
    if let Some(s) = &c.artifacts {
        l.max_bytes = match s.profile.as_deref().unwrap_or("standard") {
            "tiny" => 256 << 20,
            "standard" => 4 << 30,
            "generous" => 32 << 30,
            _ => bail!("invalid artifact profile"),
        };
        for (value, target) in [
            (&s.max_bytes, &mut l.max_bytes),
            (&s.max_pack_bytes, &mut l.max_pack_bytes),
            (&s.max_wal_bytes, &mut l.max_wal_bytes),
        ] {
            if let Some(v) = value {
                *target = crate::parse_byte_size(v).map_err(anyhow::Error::msg)?;
            }
        }
        l.max_objects = s.max_objects.unwrap_or(l.max_objects);
    }
    if let Some(api) = &c.artifacts_api {
        ensure!(
            !api.tokens.is_empty()
                && (1..=1024).contains(&api.max_connections.unwrap_or(32))
                && (1..=64).contains(&api.concurrency.unwrap_or(4))
                && (1..=600_000).contains(&api.deadline_ms.unwrap_or(60000)),
            "invalid artifacts_api"
        );
        l.max_blob_bytes = api.max_blob_bytes.unwrap_or(l.max_blob_bytes);
        for t in &api.tokens {
            let domain = t.security_domain.as_ref().unwrap_or(&t.tenant_id);
            ensure!(
                vela_core::batch::safe_id(domain)
                    && vela_core::batch::safe_id(&t.tenant_id)
                    && matches!(
                        t.role.as_str(),
                        "artifact_writer" | "artifact_reader" | "artifact_admin"
                    ),
                "invalid artifact token"
            );
            let token = vela_query::targets::token(&t.token_file)?;
            ensure!(
                callers
                    .insert(format!("Bearer {token}"), (domain.clone(), t.role.clone()))
                    .is_none(),
                "duplicate artifact token"
            );
        }
    }
    l.validate()?;
    Ok((l, callers))
}
pub fn validate(c: &VelaConfig) -> Result<()> {
    settings(c).map(|_| ())
}
pub(crate) struct Listener {
    tcp: TcpListener,
    api: Api,
    state: Arc<State>,
}
struct State {
    callers: Callers,
    store: Mutex<Store>,
    work: Arc<Semaphore>,
    max: u64,
}
pub(crate) async fn bind(c: &VelaConfig) -> Result<Option<Listener>> {
    let Some(api) = &c.artifacts_api else {
        return Ok(None);
    };
    let (limits, callers) = settings(c)?;
    let tcp = TcpListener::bind(&api.listen).await?;
    let state = Arc::new(State {
        callers,
        max: limits.max_blob_bytes,
        work: Arc::new(Semaphore::new(api.concurrency.unwrap_or(4))),
        store: Mutex::new(Store::open(&c.storage.data_dir, limits)?),
    });
    Ok(Some(Listener {
        tcp,
        api: api.clone(),
        state,
    }))
}
struct Stream(
    mpsc::Receiver<io::Result<Bytes>>,
    Option<OwnedSemaphorePermit>,
);
impl Body for Stream {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        self.0.poll_recv(cx).map(|v| v.map(|b| b.map(Frame::data)))
    }
}
type Reply = Response<Stream>;
fn reply(code: u16, v: &Value) -> Reply {
    let (tx, rx) = mpsc::channel(1);
    let _ = tx.try_send(Ok(Bytes::from(v.to_string())));
    Response::builder()
        .status(code)
        .header("content-type", "application/json")
        .body(Stream(rx, None))
        .unwrap()
}
fn failure(e: &anyhow::Error) -> Reply {
    let msg = e.to_string();
    let status = match msg.as_str() {
        "not_found" => 404,
        "gone" => 410,
        "artifact_quota" => 507,
        "artifact_redacted_denylisted" => 409,
        "artifact_key_mismatch" | "refused_unknown_gc_feature" => 503,
        "range" => 416,
        "busy" => 429,
        "too large" => 413,
        _ => 400,
    };
    reply(
        status,
        &json!({"error":if status==400{"invalid request"}else{&msg}}),
    )
}
impl Listener {
    pub async fn run(self) {
        let slots = Arc::new(Semaphore::new(self.api.max_connections.unwrap_or(32)));
        while let Ok((tcp, _)) = self.tcp.accept().await {
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let state = self.state.clone();
            let timeout = Duration::from_millis(self.api.deadline_ms.unwrap_or(60000));
            tokio::spawn(async move {
                let _slot = slot;
                let handler = service_fn(move |req| {
                    let s = state.clone();
                    async move {
                        Ok::<_, std::convert::Infallible>(
                            s.handle(req).await.unwrap_or_else(|e| failure(&e)),
                        )
                    }
                });
                let _ = tokio::time::timeout(
                    timeout,
                    hyper::server::conn::http1::Builder::new()
                        .keep_alive(false)
                        .serve_connection(hyper_util::rt::TokioIo::new(tcp), handler),
                )
                .await;
            });
        }
    }
}
fn stream(d: Download, range: Option<&str>) -> Result<Reply> {
    let size = d.descriptor.byte_len;
    let mut response = Response::builder()
        .header("content-type", d.descriptor.media_type)
        .header("accept-ranges", "bytes")
        .header("cache-control", "no-store")
        .header("x-content-type-options", "nosniff");
    let (start, len) = if let Some(range) = range {
        let (a, b) = range
            .strip_prefix("bytes=")
            .and_then(|v| v.split_once('-'))
            .and_then(|(a, b)| Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?)))
            .ok_or_else(|| anyhow::anyhow!("range"))?;
        ensure!(a <= b && b < size, "range");
        response = response
            .status(206)
            .header("content-range", format!("bytes {a}-{b}/{size}"));
        (a, b - a + 1)
    } else {
        (0, size)
    };
    let (tx, rx) = mpsc::channel(2);
    spawn_blocking(move || {
        let mut body = d.body;
        let result = (|| -> io::Result<()> {
            body.skip(start)?;
            let mut body = body.take(len);
            while body.limit() > 0 {
                let mut b = vec![0; 65536];
                let n = body.read(&mut b)?;
                if n == 0 {
                    return Err(io::Error::other("short object"));
                }
                b.truncate(n);
                if tx.blocking_send(Ok(Bytes::from(b))).is_err() {
                    break;
                }
            }
            Ok(())
        })();
        if let Err(e) = result {
            let _ = tx.blocking_send(Err(e));
        }
    });
    Ok(response
        .header("content-length", len)
        .body(Stream(rx, None))?)
}
impl State {
    async fn handle(self: Arc<Self>, req: Request<Incoming>) -> Result<Reply> {
        let (parts, mut body) = req.into_parts();
        let header = |key: &str| -> Result<Option<&str>> {
            ensure!(parts.headers.get_all(key).iter().count() <= 1, "duplicate");
            Ok(parts
                .headers
                .get(key)
                .map(http::HeaderValue::to_str)
                .transpose()?)
        };
        let (domain, role) = self
            .callers
            .get(header("authorization")?.unwrap_or(""))
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("not_found"))?;
        let permit = self
            .work
            .clone()
            .try_acquire_owned()
            .map_err(|_| anyhow::anyhow!("busy"))?;
        let path = parts
            .uri
            .path()
            .strip_prefix("/v1/artifacts/")
            .ok_or_else(|| anyhow::anyhow!("not_found"))?
            .to_owned();
        let method = parts.method;
        let admin = role == "artifact_admin";
        let get = method == "GET";
        ensure!(
            admin
                || if get {
                    role == "artifact_reader"
                } else {
                    role == "artifact_writer"
                },
            "not_found"
        );
        let compat_header = |primary: &str, legacy: &str| -> Result<Option<&str>> {
            match (header(primary)?, header(legacy)?) {
                (Some(p), Some(l)) if p != l => anyhow::bail!("conflicting {primary}/{legacy}"),
                (Some(p), _) => Ok(Some(p)),
                (None, Some(l)) => Ok(Some(l)),
                (None, None) => Ok(None),
            }
        };
        let ttl = compat_header("x-vela-lease-ttl-ms", "x-clio-lease-ttl-ms")?
            .unwrap_or("300000")
            .parse()?;
        let range = header("range")?.map(str::to_owned);
        let mut upload = None;
        let mut value = Value::Null;
        if method == "POST" && path == "blobs" {
            let len = header("content-length")?.unwrap_or("").parse::<u64>()?;
            ensure!(len > 0 && len <= self.max, "too large");
            let media = header("content-type")?.unwrap_or("").to_owned();
            let digest = compat_header("x-vela-content-sha256", "x-clio-content-sha256")?
                .unwrap_or("")
                .to_owned();
            ensure!(
                !media.is_empty()
                    && digest.len() == 64
                    && digest
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                "invalid headers"
            );
            let s = self.clone();
            let mut file = spawn_blocking(move || s.store.lock().unwrap().upload()).await??;
            let mut total = 0;
            while let Some(frame) = body.frame().await {
                if let Ok(b) = frame?.into_data() {
                    total += b.len() as u64;
                    ensure!(total <= len, "length");
                    file = spawn_blocking(move || {
                        file.write_all(&b)?;
                        Ok::<_, io::Error>(file)
                    })
                    .await??;
                }
            }
            ensure!(total == len, "length");
            upload = Some((file, media, digest));
        } else if method == "POST" && matches!(path.as_str(), "manifests" | "refs") {
            let bytes = Limited::new(body, 512 << 10)
                .collect()
                .await
                .map_err(|_| anyhow::anyhow!("too large"))?
                .to_bytes();
            value = serde_json::from_slice(&bytes)?;
        }
        spawn_blocking(move || {
            let mut store = self.store.lock().unwrap();
            let n = &domain;
            let v = match (method.as_str(), path.as_str()) {
                ("POST", "blobs") => {
                    let (f, m, h) = upload.unwrap();
                    json!(store.put(n, f, &m, &h, ttl)?)
                }
                ("POST", "manifests") => {
                    let auto = value
                        .as_object_mut()
                        .and_then(|o| o.remove("append_rollup"))
                        .map(serde_json::from_value)
                        .transpose()?
                        .unwrap_or(false);
                    json!(store.manifest(n, serde_json::from_value(value)?, auto, ttl)?)
                }
                ("POST", "refs") => {
                    store.bind(n, serde_json::from_value(value)?)?;
                    json!({"bound":true})
                }
                ("DELETE", p) if p.starts_with("refs/") => {
                    store.unbind(n, &p[5..])?;
                    json!({"bound":false})
                }
                ("POST", "gc") if admin => store.gc(n)?,
                ("POST", p) if admin && p.ends_with("/redact") => {
                    store.redact(n, &p[..p.len() - 7])?
                }
                ("GET", id) => {
                    let mut resp = stream(store.get(n, id)?, range.as_deref())?;
                    resp.body_mut().1 = Some(permit);
                    return Ok(resp);
                }
                _ => bail!("not_found"),
            };
            Ok(reply(200, &v))
        })
        .await?
    }
}

#[test]
fn artifact_stream_auth_range_refs_and_redaction() {
    use sha2::{Digest, Sha256};
    use std::fs;
    let root = std::env::temp_dir().join(format!("artifact-http-{}", std::process::id()));
    fs::create_dir_all(&root).unwrap();
    let token = root.join("token");
    let other = root.join("other");
    fs::write(&token, "test-token").unwrap();
    fs::write(&other, "other").unwrap();
    let mut c: VelaConfig =
        serde_json::from_value(json!({"machine":"test","storage":{"data_dir":root}})).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    assert!(rt.block_on(bind(&c)).unwrap().is_none());
    assert!(!root.join("artifacts-v1").exists());
    c.artifacts_api=Some(serde_json::from_value(json!({"listen":"127.0.0.1:0","tokens":[{"tenant_id":"a","token_file":token,"role":"artifact_admin"},{"tenant_id":"b","token_file":other,"role":"artifact_reader"}]})).unwrap());
    let l = rt.block_on(bind(&c)).unwrap().unwrap();
    let url = format!("http://{}/v1/artifacts", l.tcp.local_addr().unwrap());
    let task = rt.spawn(l.run());
    let auth = "Bearer test-token";
    let mut bytes = vec![0; 1_048_580];
    bytes[1_048_576..].copy_from_slice(b"test");
    let put = |digest: &str| {
        ureq::post(format!("{url}/blobs"))
            .header("Authorization", auth)
            .header("Content-Type", "text/plain")
            .header("X-Vela-Content-Sha256", digest)
            .send(&bytes[..])
    };
    assert!(put(&"0".repeat(64)).is_err());
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let r: Value = put(&digest).unwrap().body_mut().read_json().unwrap();
    let id = r["artifact_id"].as_str().unwrap();
    let path = format!("{url}/{id}");
    for token in ["Bearer other", "Bearer invalid"] {
        assert!(matches!(
            ureq::get(&path).header("Authorization", token).call(),
            Err(ureq::Error::StatusCode(404))
        ));
    }
    let mut res = ureq::get(&path)
        .header("Authorization", auth)
        .header("Range", "bytes=1048576-1048579")
        .call()
        .unwrap();
    assert_eq!(res.status(), 206);
    assert_eq!(res.body_mut().read_to_string().unwrap(), "test");
    let post = |p: &str, v: Value| -> Value {
        ureq::post(format!("{url}/{p}"))
            .header("Authorization", auth)
            .send_json(v)
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap()
    };
    assert_eq!(
        post(
            "manifests",
            json!({"v":1,"kind":"manifest","entries":[{"kind":"blob_ref","artifact_id":id}],"append_rollup":true})
        )["resolved_entries"],
        1
    );
    post(
        "refs",
        json!({"ref_id":"ref","artifact_id":id,"expires_ms":vela_fs::now_epoch_ms()+60000}),
    );
    post("gc", json!({}));
    assert_eq!(
        post(&format!("{id}/redact"), json!({}))["physical_purge"],
        "completed"
    );
    assert!(matches!(put(&digest), Err(ureq::Error::StatusCode(409))));
    assert!(matches!(
        ureq::get(&path).header("Authorization", auth).call(),
        Err(ureq::Error::StatusCode(410))
    ));
    task.abort();
    drop(rt);
    fs::remove_dir_all(root).unwrap();
}
