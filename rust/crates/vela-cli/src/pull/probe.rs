//! Probe workers have no store access. A timed-out blocking operation retains
//! its permit until it exits, so even a stalled resolver cannot grow the pool.
use super::{Config, prometheus::valid_id, transport};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeSet,
    io::Read,
    net::{IpAddr, TcpStream, ToSocketAddrs},
    path::PathBuf,
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, time::timeout};

#[derive(Clone, Copy, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Http,
    Tcp,
    TlsCert,
    Dns,
    SystemdUnit,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Probe {
    id: String,
    kind: Kind,
    target: String,
    service: Option<String>,
    interval_ms: u64,
    timeout_ms: u64,
    method: Option<String>,
    expected_status: Option<u16>,
    max_body_bytes: Option<u64>,
    systemctl: Option<PathBuf>,
}

fn hostname(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && (host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok()
            || host.split('.').all(|l| {
                !l.is_empty()
                    && l.len() <= 63
                    && !l.starts_with('-')
                    && !l.ends_with('-')
                    && l.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
            }))
}

pub(super) fn validate(probes: &[Probe]) -> Result<()> {
    ensure!(probes.len() <= 64, "probe count cap");
    let mut ids = BTreeSet::new();
    for p in probes {
        ensure!(
            valid_id(&p.id) && ids.insert(&p.id) && p.service.as_deref().is_none_or(valid_id),
            "invalid probe id or service"
        );
        ensure!(
            (100..=30000).contains(&p.timeout_ms)
                && (1000..=86_400_000).contains(&p.interval_ms)
                && p.timeout_ms < p.interval_ms,
            "probe timeout/interval"
        );
        let t = p.target.as_str();
        ensure!(
            !t.is_empty()
                && !t.starts_with('-')
                && t.len() <= 2048
                && t.bytes().all(|c| c.is_ascii_graphic()),
            "invalid probe target"
        );
        ensure!(
            p.kind == Kind::Http
                || (p.method.is_none()
                    && p.expected_status.is_none()
                    && p.max_body_bytes.is_none()),
            "HTTP fields require http"
        );
        ensure!(
            p.systemctl
                .as_ref()
                .is_none_or(|s| p.kind == Kind::SystemdUnit && s.is_absolute()),
            "systemctl must be absolute and only for unit probes"
        );
        match p.kind {
            Kind::Http => {
                let uri = t.parse::<ureq::http::Uri>()?;
                ensure!(
                    matches!(uri.scheme_str(), Some("http" | "https"))
                        && uri.host().is_some_and(hostname)
                        && !t.contains(['@', '#', '\\'])
                        && uri.port_u16() != Some(0),
                    "invalid HTTP probe URL"
                );
                ensure!(
                    matches!(p.method.as_deref(), None | Some("GET" | "HEAD"))
                        && (100..=599).contains(&p.expected_status.unwrap_or(200))
                        && (1..=65536).contains(&p.max_body_bytes.unwrap_or(65536)),
                    "invalid HTTP probe settings"
                );
            }
            Kind::Tcp | Kind::TlsCert => {
                let (host, port) = t.rsplit_once(':').context("expected host:port")?;
                ensure!(
                    hostname(host)
                        && port.parse::<u16>()? > 0
                        && (!host.contains(':') || t.parse::<std::net::SocketAddr>().is_ok()),
                    "invalid endpoint"
                );
            }
            Kind::Dns => ensure!(
                hostname(t) && t.parse::<IpAddr>().is_err(),
                "invalid hostname"
            ),
            Kind::SystemdUnit => ensure!(
                t.len() <= 255
                    && t.contains('.')
                    && t.bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b".@_:-".contains(&c)),
                "invalid unit"
            ),
        }
    }
    Ok(())
}

impl Probe {
    fn check(&self, limit: Duration) -> Result<Option<u64>> {
        let start = Instant::now();
        let remaining = || limit.checked_sub(start.elapsed()).context("probe deadline");
        match self.kind {
            Kind::Http => {
                let agent = ureq::Agent::config_builder()
                    .proxy(None)
                    .max_redirects(0)
                    .http_status_as_error(false)
                    .timeout_global(Some(limit))
                    .build()
                    .new_agent();
                let mut response = if self.method.as_deref() == Some("HEAD") {
                    agent.head(&self.target).call()?
                } else {
                    agent.get(&self.target).call()?
                };
                ensure!(
                    response.status().as_u16() == self.expected_status.unwrap_or(200),
                    "unexpected HTTP status"
                );
                let cap = self.max_body_bytes.unwrap_or(65536);
                ensure!(
                    std::io::copy(
                        &mut response.body_mut().as_reader().take(cap + 1),
                        &mut std::io::sink()
                    )? <= cap,
                    "oversized response"
                );
            }
            Kind::Dns => {
                (self.target.as_str(), 0)
                    .to_socket_addrs()?
                    .next()
                    .context("no address")?;
            }
            Kind::Tcp | Kind::TlsCert => {
                let mut stream = None;
                for addr in self.target.to_socket_addrs()?.take(8) {
                    if let Ok(s) = TcpStream::connect_timeout(&addr, remaining()?) {
                        stream = Some(s);
                        break;
                    }
                }
                let mut stream = stream.context("connection failed")?;
                if self.kind == Kind::TlsCert {
                    let roots = webpki_roots::TLS_SERVER_ROOTS
                        .iter()
                        .cloned()
                        .collect::<rustls::RootCertStore>();
                    let config = rustls::ClientConfig::builder()
                        .with_root_certificates(roots)
                        .with_no_client_auth();
                    let host = self
                        .target
                        .rsplit_once(':')
                        .unwrap()
                        .0
                        .trim_matches(['[', ']']);
                    let mut tls = rustls::ClientConnection::new(
                        Arc::new(config),
                        host.to_owned().try_into()?,
                    )?;
                    while tls.is_handshaking() {
                        stream.set_read_timeout(Some(remaining()?))?;
                        stream.set_write_timeout(Some(remaining()?))?;
                        tls.complete_io(&mut stream)?;
                    }
                    let cert = tls
                        .peer_certificates()
                        .and_then(|c| c.first())
                        .context("no certificate")?;
                    let expiry = expiry_ms(cert).context("invalid validity")?;
                    return Ok(Some(expiry.saturating_sub(vela_fs::now_epoch_ms()) / 1000));
                }
            }
            Kind::SystemdUnit => unreachable!(),
        }
        Ok(None)
    }

    async fn measure(&self, slots: Arc<Semaphore>) -> Result<Option<u64>> {
        let permit = slots.acquire_owned().await?;
        let limit = Duration::from_millis(self.timeout_ms);
        if self.kind == Kind::SystemdUnit {
            let mut command = tokio::process::Command::new(
                self.systemctl
                    .as_deref()
                    .unwrap_or_else(|| std::path::Path::new("/usr/bin/systemctl")),
            );
            command
                .args(["is-active", "--quiet", &self.target])
                .kill_on_drop(true)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            ensure!(
                timeout(limit, command.status()).await??.success(),
                "inactive"
            );
            Ok(None)
        } else {
            let p = self.clone();
            timeout(
                limit,
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    p.check(limit)
                }),
            )
            .await??
        }
    }

    async fn poll(&self, cfg: &Config, slots: Arc<Semaphore>) {
        let mut delivery = transport::Metrics::default();
        loop {
            let start = Instant::now();
            let result = self.measure(slots.clone()).await;
            let duration = start.elapsed().as_secs_f64();
            let ts = (vela_fs::now_epoch_ms() * 1_000_000).to_string();
            let mut attrs = vec![
                json!({"key":"probe.id","value":{"stringValue":self.id}}),
                json!({"key":"probe.kind","value":{"stringValue":self.kind}}),
            ];
            if let Some(s) = &self.service {
                attrs.push(json!({"key":"service.name","value":{"stringValue":s}}));
            }
            let gauge = |name: &str, value: f64| json!({"name":name,"gauge":{"dataPoints":[{"timeUnixNano":ts,"attributes":attrs,"asDouble":value}]}});
            let mut metrics = vec![
                gauge("vela_probe_success", f64::from(result.is_ok())),
                gauge("vela_probe_duration_seconds", duration),
            ];
            if let Ok(Some(seconds)) = result {
                metrics.push(gauge("vela_probe_cert_expiry_seconds", seconds as f64));
            }
            let body=serde_json::to_vec(&json!({"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":self.service.as_deref().unwrap_or("vela-probe")}}]},"scopeMetrics":[{"scope":{"name":"vela.pull"},"metrics":metrics}]}]})).unwrap();
            if delivery.submit(cfg, &body).await.is_err() {
                eprintln!("probe {} delivery failed", self.id);
            }
            tokio::time::sleep(
                Duration::from_millis(self.interval_ms).saturating_sub(start.elapsed()),
            )
            .await;
        }
    }
}

pub(super) fn run(cfg: &Arc<Config>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(8)
        .build()
        .expect("probe runtime");
    runtime.block_on(async {
        let slots = Arc::new(Semaphore::new(8));
        let mut tasks = tokio::task::JoinSet::new();
        for i in 0..cfg.probe.len() {
            let cfg = cfg.clone();
            let slots = slots.clone();
            tasks.spawn(async move { cfg.probe[i].poll(&cfg, slots).await });
        }
        while tasks.join_next().await.is_some() {}
    });
}

// Walk only the DER fields through TBSCertificate.validity after rustls
// verified the chain and hostname. No recursive decoding or length allocation.
fn field<'a>(input: &mut &'a [u8], tag: u8) -> Option<&'a [u8]> {
    let [kind, len, rest @ ..] = *input else {
        return None;
    };
    if *kind != tag {
        return None;
    }
    let (size, data) = match len {
        0..=127 => (usize::from(*len), rest),
        129..=131 => {
            let (n, rest) = rest.split_at_checked(usize::from(*len - 128))?;
            (
                n.iter().fold(0usize, |a, b| a * 256 + usize::from(*b)),
                rest,
            )
        }
        _ => return None,
    };
    let (body, tail) = data.split_at_checked(size)?;
    *input = tail;
    Some(body)
}
fn expiry_ms(mut cert: &[u8]) -> Option<u64> {
    let mut outer = field(&mut cert, 48)?;
    let mut tbs = field(&mut outer, 48)?;
    if tbs.first() == Some(&160) {
        field(&mut tbs, 160)?;
    }
    for tag in [2, 48, 48] {
        field(&mut tbs, tag)?;
    }
    let mut validity = field(&mut tbs, 48)?;
    let tag = *validity.first()?;
    field(&mut validity, tag)?;
    let tag = *validity.first()?;
    let date = field(&mut validity, tag)?;
    let s = std::str::from_utf8(date.strip_suffix(b"Z")?).ok()?;
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let s = match (tag, s.len()) {
        (23, 12) => format!("{}{s}", if &s[..2] < "50" { "20" } else { "19" }),
        (24, 14) => s.to_owned(),
        _ => return None,
    };
    vela_core::parse_rfc3339_ms(&format!(
        "{}-{}-{}T{}:{}:{}Z",
        &s[..4],
        &s[4..6],
        &s[6..8],
        &s[8..10],
        &s[10..12],
        &s[12..]
    ))
}

#[test]
fn certificate_expiry_reads_utc_and_generalized_time() {
    fn sequence(tag: u8, body: &[u8]) -> Vec<u8> {
        [&[tag, body.len() as u8], body].concat()
    }
    for (tag, date) in [(23, &b"300101000000Z"[..]), (24, &b"20300101000000Z"[..])] {
        let validity = sequence(
            48,
            &[sequence(23, b"250101000000Z"), sequence(tag, date)].concat(),
        );
        let tbs = sequence(
            48,
            &[&[160, 0, 2, 1, 1, 48, 0, 48, 0], validity.as_slice()].concat(),
        );
        let cert = sequence(48, &tbs);
        assert_eq!(expiry_ms(&cert), Some(1_893_456_000_000));
        for i in 0..cert.len() {
            assert!(expiry_ms(&cert[..i]).is_none());
        }
    }
}
