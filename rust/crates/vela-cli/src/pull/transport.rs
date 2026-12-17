use super::{
    Config,
    recovery::{Class, Failure},
};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::{sleep, timeout},
};
use vela_server::{HEADER_LOG_POSITION, StreamSyncPosition};

use vela_fs::raw::Position;

enum Receipt {
    Log(StreamSyncPosition),
    Metric(Position),
}

/// The collector answered that it did not store the whole batch.
#[derive(Debug)]
struct Refused(String);
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Refused {}

enum Response {
    Retry(Duration),
    Accepted(Receipt),
    Stats(Storage),
}

#[derive(Deserialize)]
struct Stats {
    storage: Storage,
}
#[derive(Deserialize)]
struct Storage {
    raw_synced_through: Option<Position>,
    #[serde(default)]
    synced_through: Vec<StreamSyncPosition>,
}

fn parse(raw: &[u8], post: bool, metrics: bool) -> Result<Response> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut resp = httparse::Response::new(&mut headers);
    let httparse::Status::Complete(offset) = resp.parse(raw)? else {
        bail!("incomplete HTTP headers")
    };
    let header = |key: &str| -> Result<Option<&str>> {
        let mut values = resp
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(key));
        let first = values.next();
        ensure!(values.next().is_none(), "duplicate {key}");
        Ok(first.map(|h| std::str::from_utf8(h.value)).transpose()?)
    };
    let body = &raw[offset..];
    ensure!(
        header("transfer-encoding")?.is_none()
            && header("content-length")?
                .context("missing response length")?
                .parse::<usize>()?
                == body.len(),
        "ambiguous HTTP response length"
    );
    let log = header(HEADER_LOG_POSITION)?;
    let metric = header("Vela-Metric-Position")?;
    ensure!(
        if metrics {
            log.is_none()
        } else {
            metric.is_none()
        },
        "wrong receipt type"
    );
    let receipt = if metrics { metric } else { log };
    match resp.code.context("missing HTTP status")? {
        429 | 502 | 503 | 504 if receipt.is_none() => {
            let delay = match header("retry-after")? {
                None => Duration::ZERO,
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => Duration::from_secs(n),
                    Err(_) => httpdate::parse_http_date(v)?
                        .duration_since(SystemTime::now())
                        .unwrap_or_default(),
                },
            };
            Ok(Response::Retry(delay))
        }
        200 if post => {
            ensure!(
                body == b"{}",
                Refused("partial or ambiguous OTLP acceptance".into())
            );
            if metrics {
                return Ok(Response::Accepted(Receipt::Metric(
                    receipt.context("missing metric receipt")?.parse()?,
                )));
            }
            let pos =
                StreamSyncPosition::parse_header_value(receipt.context("missing log receipt")?)
                    .map_err(anyhow::Error::msg)?;
            ensure!(pos.stream == "journald", "unexpected receipt stream");
            Ok(Response::Accepted(Receipt::Log(pos)))
        }
        200 => Ok(Response::Stats(
            serde_json::from_slice::<Stats>(body)?.storage,
        )),
        code @ 400..=499 if post => {
            bail!(Refused(format!("collector rejected request (HTTP {code})")))
        }
        code => bail!("collector rejected request (HTTP {code})"),
    }
}

async fn request(
    cfg: &Config,
    payload: Option<&[u8]>,
    metrics: bool,
    class: &mut Class,
) -> Result<Response> {
    let mut socket = UnixStream::connect(&cfg.socket)
        .await
        .context("pull Unix socket")?;
    let path = if payload.is_some() {
        if metrics {
            "POST /v1/metrics"
        } else {
            "POST /v1/logs"
        }
    } else {
        "GET /stats"
    };
    let body = payload.unwrap_or_default();
    let head = format!(
        "{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    // An older collector answers 503 without reading the body, then closes, which
    // resets this socket. `parse` requires an exact Content-Length, so a complete
    // response still counts and its Retry-After is honored.
    let sent = async {
        socket.write_all(head.as_bytes()).await?;
        socket.write_all(body).await
    }
    .await;
    // The collector cannot accept a body it never fully received.
    if payload.is_some() && sent.is_ok() {
        *class = Class::Uncertain;
    }
    let mut raw = vec![];
    let received = socket.take(4_194_305).read_to_end(&mut raw).await;
    ensure!(raw.len() <= 4_194_304, "oversized collector response");
    if let Err(error) = sent.and(received.map(drop)) {
        return parse(&raw, payload.is_some(), metrics).map_err(|_| error.into());
    }
    parse(&raw, payload.is_some(), metrics)
}

pub(super) async fn submit(cfg: &Config, records: Vec<Value>) -> Result<(), Failure> {
    let body = serde_json::to_vec(&json!({"resourceLogs":[{
        "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"journald"}}]},
        "scopeLogs":[{"scope":{"name":"vela.pull"},"logRecords":records}]
    }]}))
    .map_err(|e| Failure::undelivered(e.into()))?;
    deliver(cfg, &body, None).await
}

#[derive(Default)]
pub(super) struct Metrics(Option<Position>);

impl Metrics {
    pub async fn submit(&mut self, cfg: &Config, body: &[u8]) -> Result<()> {
        deliver(cfg, body, Some(self)).await.map_err(|f| f.error)
    }
}

async fn deliver(cfg: &Config, body: &[u8], metrics: Option<&mut Metrics>) -> Result<(), Failure> {
    let mut class = Class::Undelivered;
    let mut retry_after = Duration::ZERO;
    let result = timeout(Duration::from_secs(15), async {
        ensure!(body.len() <= 1_048_576, "OTLP batch byte cap");
        let mut receipt = None;
        let mut delay = Duration::from_millis(50);
        for _ in 0..24 {
            let payload = receipt.is_none().then_some(body);
            let response = request(cfg, payload, metrics.is_some(), &mut class).await?;
            let wait = match response {
                Response::Retry(after) => {
                    if receipt.is_none() {
                        class = Class::Undelivered;
                    }
                    retry_after = after;
                    delay.max(after)
                }
                Response::Accepted(pos) => {
                    receipt = Some(pos);
                    delay = Duration::from_millis(50);
                    continue;
                }
                Response::Stats(positions) => {
                    match receipt.as_ref().context("missing receipt")? {
                        Receipt::Metric(pos) => {
                            if positions.raw_synced_through.is_some_and(|w| w.covers(pos)) {
                                let batch = metrics.context("missing metric session")?;
                                ensure!(
                                    batch
                                        .0
                                        .as_ref()
                                        .is_none_or(|p| pos.covers(p) && pos.sequence > p.sequence),
                                    "collector epoch changed or receipt regressed"
                                );
                                batch.0 = Some(pos.clone());
                                return Ok(());
                            }
                        }
                        Receipt::Log(pos) => {
                            let mut stream = positions
                                .synced_through
                                .iter()
                                .filter(|p| p.stream == pos.stream);
                            if let Some(watermark) = stream.next() {
                                ensure!(stream.next().is_none(), "ambiguous stream watermark");
                                if watermark.covers(pos) {
                                    return Ok(());
                                }
                            }
                        }
                    }
                    delay
                }
            };
            ensure!(
                wait <= Duration::from_secs(15),
                "Retry-After exceeds delivery deadline"
            );
            sleep(wait).await;
            delay = (delay * 2).min(Duration::from_secs(1));
        }
        bail!("delivery retry limit")
    })
    .await
    .context("pull delivery or sync deadline expired")
    .flatten();
    result.map_err(|error| Failure {
        class: if error.is::<Refused>() {
            Class::Refused
        } else {
            class
        },
        error,
        retry_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ambiguous_http_responses_never_confirm_acceptance() {
        let receipt = "Vela-Log-Position: stream=journald; epoch=abcdabcdabcdabcd; generation=1; end_byte=1\r\n";
        for (headers, body) in [
            (
                receipt.to_owned(),
                r#"{"partialSuccess":{"rejectedLogRecords":"1"}}"#,
            ),
            (receipt.repeat(2), "{}"),
            (receipt.replace("journald", "other"), "{}"),
            (receipt.replace("generation=1", "generation=0"), "{}"),
            (format!("{receipt}Content-Length: 2\r\n"), "{}"),
            (format!("{receipt}Transfer-Encoding: chunked\r\n"), "{}"),
        ] {
            let raw = format!(
                "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            assert!(parse(raw.as_bytes(), true, false).is_err());
        }
    }
}
