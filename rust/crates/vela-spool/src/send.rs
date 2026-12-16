use super::{
    Batch, BatchEnvelopeV1, BatchTier, Duration, Instant, Limits, Path, Result, ShipConfig, State,
    Value, durable, ensure, fs, now_epoch_ms, safe_id, thread, token,
};
use std::time::SystemTime;
use vela_core::batch::{BatchImportResponse, RelayAckRequest, RelayLeaseItem};

pub(super) struct Pacer {
    rate: f64,
    tokens: f64,
    last: Instant,
}
impl Pacer {
    pub fn new(rate: u64) -> Self {
        Self {
            rate: rate as f64,
            tokens: 0.,
            last: Instant::now(),
        }
    }
    fn take(&mut self, bytes: u64) {
        self.tokens = (self.tokens + self.last.elapsed().as_secs_f64() * self.rate).min(self.rate);
        self.tokens -= bytes as f64;
        if self.tokens < 0. {
            thread::sleep(Duration::from_secs_f64(-self.tokens / self.rate));
            self.tokens = 0.;
        }
        self.last = Instant::now();
    }
}
impl Pacer {
    /// Time until this pool may send again, without blocking other tiers.
    fn wait(&mut self) -> Option<Duration> {
        self.tokens = (self.tokens + self.last.elapsed().as_secs_f64() * self.rate).min(self.rate);
        self.last = Instant::now();
        (self.tokens < 0.).then(|| Duration::from_secs_f64(-self.tokens / self.rate))
    }
    fn spend(&mut self, bytes: u64) {
        self.tokens -= bytes as f64;
    }
}
enum Outcome {
    Ack,
    Reject,
    Retry(u64),
}
struct Reply {
    code: u16,
    body: Value,
    after: u64,
}
fn post(
    url: &str,
    path: &str,
    secret: Option<&Path>,
    body: &[u8],
    cap: u64,
    raw: Option<&BatchEnvelopeV1>,
) -> Result<Reply> {
    let agent = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .new_agent();
    let mut req = agent.post(format!("{}{path}", url.trim_end_matches('/')));
    req = if let Some(e) = raw {
        let mime = match e.payload_encoding {
            vela_core::batch::PayloadEncoding::Json => "application/octet-stream",
            vela_core::batch::PayloadEncoding::ZstdJson => "application/zstd",
        };
        req.header("Content-Type", mime)
            .header("Content-Length", e.encoded_bytes.to_string())
            .header("X-Vela-Batch-Envelope", serde_json::to_string(e)?)
    } else {
        req.header("Content-Type", "application/json")
    };
    if let Some(p) = secret {
        req = req.header("Authorization", format!("Bearer {}", token(p)?));
    }
    let mut r = req.send(body)?;
    let after = r
        .headers()
        .get("retry-after")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| {
            s.parse::<u64>().ok().or_else(|| {
                httpdate::parse_http_date(s)
                    .ok()?
                    .duration_since(SystemTime::now())
                    .ok()
                    .map(|d| d.as_secs() + 1)
            })
        })
        .unwrap_or_default();
    let code = r.status().as_u16();
    let body = r
        .body_mut()
        .with_config()
        .limit(cap)
        .read_to_vec()
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or(Value::Null);
    Ok(Reply { code, body, after })
}
fn outcome(r: Reply, e: &BatchEnvelopeV1) -> Outcome {
    if r.code == 207
        || r.body["accepted"] == false
        || [
            "partial",
            "permanent",
            "rejected",
            "partial_success",
            "partialSuccess",
            "rejected_items",
        ]
        .iter()
        .any(|k| {
            r.body
                .get(k)
                .is_some_and(|v| !v.is_null() && v != false && v != 0)
        })
        || ((400..500).contains(&r.code) && !matches!(r.code, 408 | 425 | 429))
    {
        return Outcome::Reject;
    }
    if r.code == 200
        && serde_json::from_value::<BatchImportResponse>(r.body).is_ok_and(|v| {
            v.accepted
                && v.batch_id == e.batch_id
                && v.node_id == e.node_id
                && v.payload_sha256 == e.payload_sha256
                && safe_id(&v.tenant_id)
        })
    {
        Outcome::Ack
    } else {
        Outcome::Retry(r.after)
    }
}
fn defer(state: &mut State, key: String, after: u64) {
    let (n, next) = state.retries.entry(key).or_default();
    *n = (*n + 1).min(10);
    let jitter = u64::from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos()
            % 1000,
    );
    *next = now_epoch_ms()
        .saturating_add(after.max(1 << *n).saturating_mul(1000))
        .saturating_add(jitter);
}
impl ShipConfig {
    fn features(&self) -> Result<Vec<String>> {
        let agent = ureq::Agent::config_builder()
            .proxy(None)
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(3)))
            .build()
            .new_agent();
        let mut req = agent.get(format!(
            "{}/v1/capabilities",
            self.destination().trim_end_matches('/')
        ));
        if let Some(p) = &self.bearer_token_file {
            req = req.header("Authorization", format!("Bearer {}", token(p)?));
        }
        let mut v: Value = serde_json::from_slice(
            &req.call()?
                .body_mut()
                .with_config()
                .limit(65536)
                .read_to_vec()?,
        )?;
        Ok(serde_json::from_value(v["features"].take()).unwrap_or_default())
    }
    /// Raw batches keep their exact provenance and go only where the operator
    /// allowed them and the destination declares it can take them.
    fn admits_raw(&self, e: &BatchEnvelopeV1) -> Result<bool> {
        let listed = self.allow_raw_relay
            && e.source_range.as_ref().is_some_and(|r| {
                r.epoch.is_some()
                    && self
                        .raw_relay_streams
                        .iter()
                        .any(|s| vela_core::batch::digest(s.as_bytes()) == r.stream_id)
            });
        if !listed {
            return Ok(false);
        }
        let features = self.features()?;
        let has = |name: &str| features.iter().any(|f| f == name);
        Ok(has("source_range_v1") && (self.hub_url.is_none() || has("raw_l0_import_v1")))
    }
    fn upload(&self, bytes: &[u8], l: Limits) -> Result<Outcome> {
        let mut b = serde_json::from_slice::<super::LocalBatch>(bytes)?.batch;
        if b.envelope.tier == BatchTier::RawRelay {
            // Refuse once and keep the evidence; never retry into a 403.
            if !self.admits_raw(&b.envelope)? {
                return Ok(Outcome::Reject);
            }
        } else if b.envelope.source_range.is_some()
            && !self
                .features()
                .is_ok_and(|f| f.iter().any(|f| f == "source_range_v1"))
        {
            b.envelope.source_range = None;
        }
        let bytes = &serde_json::to_vec(&b)?;
        let payload = b
            .verified_bytes(l.max_batch_bytes, 64 << 20)
            .map_err(anyhow::Error::msg)?;
        let route = if self.hub_url.is_some() {
            "/v1/import/batch"
        } else {
            "/v1/relay/push"
        };
        let raw = (self.stream_push && self.hub_url.is_none()).then_some(&b.envelope);
        Ok(outcome(
            post(
                self.destination(),
                route,
                self.bearer_token_file.as_deref(),
                if raw.is_some() { &payload } else { bytes },
                65536,
                raw,
            )?,
            &b.envelope,
        ))
    }
    pub(super) fn deliver(
        &self,
        state: &mut State,
        l: Limits,
        pace: &mut Pacer,
        mut raw_pace: Option<&mut Pacer>,
    ) -> Result<bool> {
        let (_, mut files) = self.scan()?;
        // A raw backlog never delays summaries, episodes or alerts.
        files.sort_by_key(|e| e.tier == BatchTier::RawRelay);
        let held = raw_pace.as_mut().and_then(|p| p.wait());
        if held.is_some() {
            files.retain(|e| e.tier != BatchTier::RawRelay || !e.is("ready"));
        }
        let due = |key: &str| {
            state
                .retries
                .get(key)
                .is_none_or(|(_, t)| *t <= now_epoch_ms())
        };
        let selected: Vec<_> = files
            .iter()
            .filter(|e| e.is("inflight") && due(&e.key()))
            .take(1)
            .chain(files.iter().filter(|e| e.is("ready")).take(l.concurrency))
            .collect();
        let pull = due("relay-pull");
        let exclude_raw = !due("relay-pull-raw");
        let mut progress = false;
        let replies = thread::scope(|scope| -> Result<Vec<_>> {
            let mut handles = vec![];
            for e in selected {
                let path = e.path.with_extension("inflight");
                if e.is("ready") {
                    ensure!(!path.try_exists()?, "conflicting inflight file");
                    durable::rename(&e.path, &path)?;
                }
                let bytes = fs::read(&path)?;
                pace.take(e.bytes);
                if let Some(raw) = raw_pace.as_mut().filter(|_| e.tier == BatchTier::RawRelay) {
                    raw.spend(e.bytes);
                }
                handles.push((e.key(), path, scope.spawn(move || self.upload(&bytes, l))));
            }
            Ok(handles
                .into_iter()
                .map(|(k, p, h)| {
                    (
                        k,
                        p,
                        h.join()
                            .ok()
                            .and_then(Result::ok)
                            .unwrap_or(Outcome::Retry(0)),
                    )
                })
                .collect())
        })?;
        for (key, path, reply) in replies {
            match reply {
                Outcome::Ack => durable::remove(&path)?,
                Outcome::Reject => durable::rename(&path, &path.with_extension("rejected"))?,
                Outcome::Retry(after) => {
                    defer(state, key, after);
                    continue;
                }
            }
            state.retries.remove(&key);
            progress = true;
        }
        if let Some(url) = &self.relay_pull_url
            && pull
        {
            match self.pull(url, l, pace, exclude_raw) {
                Ok((Outcome::Ack, is_raw)) => {
                    state.retries.remove("relay-pull");
                    if is_raw {
                        state.retries.remove("relay-pull-raw");
                    }
                    progress = true;
                }
                Ok((Outcome::Retry(n), true)) => {
                    // Isolate raw L0 backoff so L1/L2/L3 continue draining without stalling.
                    defer(state, "relay-pull-raw".into(), n);
                    if !exclude_raw {
                        match self.pull(url, l, pace, true) {
                            Ok((Outcome::Ack, _)) => {
                                state.retries.remove("relay-pull");
                                progress = true;
                            }
                            Ok((Outcome::Retry(m), _)) => defer(state, "relay-pull".into(), m),
                            Ok((Outcome::Reject, _)) => (),
                            Err(e) => {
                                defer(state, "relay-pull".into(), 0);
                                self.save(state)?;
                                eprintln!("relay drain: {e}");
                            }
                        }
                    }
                }
                Ok((Outcome::Retry(n), false)) => defer(state, "relay-pull".into(), n),
                Ok((Outcome::Reject, _)) => (),
                Err(e) => {
                    defer(state, "relay-pull".into(), 0);
                    self.save(state)?;
                    eprintln!("relay drain: {e}");
                }
            }
        }
        self.save(state)?;
        if let Some(wait) = held.filter(|_| !progress) {
            // Only the raw rate stands between us and more work.
            thread::sleep(wait.min(Duration::from_secs(1)));
            return Ok(true);
        }
        Ok(progress)
    }
    fn pull(
        &self,
        url: &str,
        l: Limits,
        pace: &mut Pacer,
        exclude_raw: bool,
    ) -> Result<(Outcome, bool)> {
        let auth = self.relay_token_file.as_deref();
        let req_body: &[u8] = if exclude_raw {
            br#"{"exclude_raw":true}"#
        } else {
            b"{}"
        };
        let r = post(
            url,
            "/v1/relay/lease",
            auth,
            req_body,
            l.max_batch_bytes * 2 + 4096,
            None,
        )?;
        if r.code != 200 {
            return Ok((Outcome::Retry(r.after), false));
        }
        if r.body.is_null() {
            return Ok((Outcome::Reject, false));
        }
        let mut body = r.body;
        let wire_id = body["lease_id"].clone();
        if let Some(id) = wire_id.as_str() {
            body["lease_id"] = id.parse::<u64>()?.into();
        }
        let item: RelayLeaseItem = serde_json::from_value(body)?;
        ensure!(
            item.batch_id == item.envelope.batch_id
                && item.node_id == item.envelope.node_id
                && item.payload_sha256 == item.envelope.payload_sha256,
            "lease identity mismatch"
        );
        let is_raw = item.envelope.tier == BatchTier::RawRelay;
        let ack = RelayAckRequest {
            batch_id: item.batch_id,
            node_id: item.node_id,
            lease_id: item.lease_id,
            payload_sha256: item.payload_sha256,
        };
        let quarantine = self.spool_dir.join(format!(
            "pull-{}.rejected",
            vela_core::batch::digest(&serde_json::to_vec(&(
                &ack.node_id,
                &ack.batch_id,
                &ack.payload_sha256
            ))?)
        ));
        if quarantine.try_exists()? {
            return Ok((Outcome::Reject, is_raw));
        }
        let bytes = serde_json::to_vec(&Batch {
            envelope: item.envelope,
            payload_b64: item.payload_b64,
        })?;
        pace.take(bytes.len() as u64);
        let result = self.upload(&bytes, l)?;
        if matches!(result, Outcome::Reject) {
            durable::save(&quarantine, &bytes)?;
        }
        if matches!(result, Outcome::Ack) {
            let mut ack = serde_json::to_value(ack)?;
            ack["lease_id"] = wire_id;
            let r = post(
                url,
                "/v1/relay/ack",
                auth,
                &serde_json::to_vec(&ack)?,
                65536,
                None,
            )?;
            if r.code != 200 {
                return Ok((Outcome::Retry(r.after), is_raw));
            }
        }
        Ok((result, is_raw))
    }
}
#[test]
fn pacing_and_permanent_rejections() {
    let start = Instant::now();
    Pacer::new(1000).take(50);
    assert!(start.elapsed() >= Duration::from_millis(45));
    let schema: Value =
        serde_json::from_str(include_str!("../../../../contracts/batch-envelope-v1.json")).unwrap();
    let e: BatchEnvelopeV1 = serde_json::from_value(schema["examples"][0].clone()).unwrap();
    for code in [200, 409, 503] {
        assert!(matches!(
            outcome(
                Reply {
                    code,
                    body: serde_json::json!({"permanent":true}),
                    after: 0
                },
                &e
            ),
            Outcome::Reject
        ));
    }
    assert!(matches!(
        outcome(
            Reply {
                code: 429,
                body: Value::Null,
                after: 27
            },
            &e
        ),
        Outcome::Retry(27)
    ));
}

#[test]
fn stream_push_wire() {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let cfg: ShipConfig = toml::from_str(&format!(
        "spool_dir='.'\nrelay_url='http://{}'\nstream_push=true",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let server = thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(&mut sock);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert!(reader.read_line(&mut headers).unwrap() > 0);
        }
        assert!(headers.starts_with("POST /v1/relay/push "));
        let header = |name: &str| {
            headers
                .lines()
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .unwrap()
                .1
                .trim()
        };
        assert_eq!(header("content-type"), "application/octet-stream");
        let envelope: BatchEnvelopeV1 =
            serde_json::from_str(header("x-vela-batch-envelope")).unwrap();
        assert_eq!(header("content-length"), envelope.encoded_bytes.to_string());
        let mut payload = vec![0; envelope.encoded_bytes as usize];
        reader.read_exact(&mut payload).unwrap();
        assert_eq!(vela_core::batch::digest(&payload), envelope.payload_sha256);
        sock.write_all(b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
    });
    let schema: Value =
        serde_json::from_str(include_str!("../../../../contracts/batch-envelope-v1.json")).unwrap();
    let batch = Batch::seal(
        serde_json::from_value(schema["examples"][0].clone()).unwrap(),
        b"{}",
    );
    cfg.upload(&serde_json::to_vec(&batch).unwrap(), cfg.limits())
        .unwrap();
    server.join().unwrap();
}
