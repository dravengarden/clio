//! Vendor-neutral `event-v1` outbound transports (HTTP webhook and Unix domain socket).

use clio_core::{Event, EventTransport, ValidationError};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("invalid event: {0}")]
    Invalid(#[from] ValidationError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("http error: {0}")]
    Http(String),
    #[error("rejected by receiver: {0}")]
    Rejected(String),
}

pub struct HttpEventTransport {
    endpoint: String,
    bearer_token: Option<String>,
    timeout: Duration,
}

impl HttpEventTransport {
    #[must_use]
    pub fn new(endpoint: impl Into<String>, bearer_token: Option<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            bearer_token,
            timeout: Duration::from_secs(5),
        }
    }
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

impl EventTransport for HttpEventTransport {
    type Error = TransportError;
    fn send_event(&self, event: &Event) -> Result<(), Self::Error> {
        let clean = event.sanitized(4096);
        clean.validate()?;
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(self.timeout))
            .build()
            .new_agent();
        let mut req = agent
            .post(&self.endpoint)
            .header("content-type", "application/json")
            .header("idempotency-key", &clean.id);
        if let Some(tok) = &self.bearer_token {
            req = req.header("authorization", &format!("Bearer {tok}"));
        }
        let body = serde_json::to_vec(&clean)?;
        let resp = req
            .send(&body[..])
            .map_err(|e| TransportError::Http(e.to_string()))?;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(TransportError::Rejected(format!("HTTP {status}")));
        }
        Ok(())
    }
}

#[cfg(unix)]
pub struct UnixSocketEventTransport {
    socket_path: PathBuf,
    timeout: Duration,
}

#[cfg(unix)]
impl UnixSocketEventTransport {
    #[must_use]
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            timeout: Duration::from_secs(5),
        }
    }
}

#[cfg(unix)]
impl EventTransport for UnixSocketEventTransport {
    type Error = TransportError;
    fn send_event(&self, event: &Event) -> Result<(), Self::Error> {
        use std::os::unix::net::UnixStream;
        let clean = event.sanitized(4096);
        clean.validate()?;
        let mut stream = UnixStream::connect(&self.socket_path)?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        let mut payload = serde_json::to_vec(&clean)?;
        payload.push(b'\n');
        stream.write_all(&payload)?;
        stream.flush()?;
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line)?;
        let ack: serde_json::Value = serde_json::from_str(&line)?;
        if ack.get("accepted").and_then(serde_json::Value::as_bool) != Some(true) {
            return Err(TransportError::Rejected(line.trim().to_owned()));
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn unix_socket_transport_sends_and_checks_ack() {
        let sock = std::env::temp_dir().join(format!("clio-tx-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&sock);
        let listener = UnixListener::bind(&sock).expect("bind");
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut line = String::new();
            BufReader::new(stream.try_clone().expect("clone"))
                .read_line(&mut line)
                .expect("read");
            let ev: Event = serde_json::from_str(&line).expect("event");
            ev.validate().expect("valid");
            stream
                .write_all(b"{\"accepted\":true}\n")
                .expect("write ack");
        });
        let ev: Event = serde_json::from_str(include_str!(
            "../../../../contracts/fixtures/valid-event-critical.json"
        ))
        .expect("fixture");
        UnixSocketEventTransport::new(&sock)
            .send_event(&ev)
            .expect("send");
        handle.join().expect("server");
        let _ = std::fs::remove_file(&sock);
    }
}
