use super::{
    Batch, BatchEnvelopeV1, BatchTier, Duration, Instant, Limits, Path, Result, ShipConfig, State,
    Value, durable, ensure, fs, now_epoch_ms, safe_id, thread, token,
};
use clio_core::batch::{BatchImportResponse, RelayAckRequest, RelayLeaseItem};
use std::time::SystemTime;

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
fn post(url: &str, path: &str, secret: Option<&Path>, body: &[u8], cap: u64) -> Result<Reply> {
    let agent = ureq::Agent::config_builder()
        .proxy(None)
        .max_redirects(0)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(30)))
        .build()
        .new_agent();
    let mut req = agent
        .post(format!("{}{path}", url.trim_end_matches('/')))
        .header("Content-Type", "application/json");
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
    fn upload(&self, bytes: &[u8], l: Limits) -> Result<Outcome> {
        let b: Batch = serde_json::from_slice(bytes)?;
        b.verified_bytes(l.max_batch_bytes, 64 << 20)
            .map_err(anyhow::Error::msg)?;
        ensure!(
            b.envelope.tier != BatchTier::RawRelay || self.allow_raw_relay,
            "raw relay disabled"
        );
        let route = if self.hub_url.is_some() {
            "/v1/import/batch"
        } else {
            "/v1/relay/push"
        };
        Ok(outcome(
            post(
                self.destination(),
                route,
                self.bearer_token_file.as_deref(),
                bytes,
                65536,
            )?,
            &b.envelope,
        ))
    }
    pub(super) fn deliver(&self, state: &mut State, l: Limits, pace: &mut Pacer) -> Result<bool> {
        let (_, files) = self.scan()?;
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
            match self.pull(url, l, pace) {
                Ok(Outcome::Ack) => {
                    state.retries.remove("relay-pull");
                    progress = true;
                }
                Ok(Outcome::Retry(n)) => defer(state, "relay-pull".into(), n),
                Ok(Outcome::Reject) => (),
                Err(e) => {
                    defer(state, "relay-pull".into(), 0);
                    self.save(state)?;
                    eprintln!("relay drain: {e}");
                }
            }
        }
        self.save(state)?;
        Ok(progress)
    }
    fn pull(&self, url: &str, l: Limits, pace: &mut Pacer) -> Result<Outcome> {
        let auth = self.relay_token_file.as_deref();
        let r = post(
            url,
            "/v1/relay/lease",
            auth,
            b"{}",
            l.max_batch_bytes * 2 + 4096,
        )?;
        if r.code != 200 {
            return Ok(Outcome::Retry(r.after));
        }
        if r.body.is_null() {
            return Ok(Outcome::Reject);
        }
        let item: RelayLeaseItem = serde_json::from_value(r.body)?;
        ensure!(
            item.batch_id == item.envelope.batch_id
                && item.node_id == item.envelope.node_id
                && item.payload_sha256 == item.envelope.payload_sha256,
            "lease identity mismatch"
        );
        let ack = RelayAckRequest {
            batch_id: item.batch_id,
            node_id: item.node_id,
            lease_id: item.lease_id,
            payload_sha256: item.payload_sha256,
        };
        let quarantine = self.spool_dir.join(format!(
            "pull-{}.rejected",
            clio_core::batch::digest(&serde_json::to_vec(&(
                &ack.node_id,
                &ack.batch_id,
                &ack.payload_sha256
            ))?)
        ));
        if quarantine.try_exists()? {
            return Ok(Outcome::Reject);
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
            let r = post(
                url,
                "/v1/relay/ack",
                auth,
                &serde_json::to_vec(&ack)?,
                65536,
            )?;
            if r.code != 200 {
                return Ok(Outcome::Retry(r.after));
            }
        }
        Ok(result)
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
