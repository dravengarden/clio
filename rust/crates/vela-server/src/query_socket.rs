//! Resident local Unix query socket (`[server].query_socket`) serving
//! persistent multi-request line-framed `HELLO_REQUEST` + `QueryV1` -> `ResultV1`
//! with peer credential authorization and isolated bounded query concurrency.

#[cfg(unix)]
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
#[cfg(unix)]
use tokio::sync::{Notify, Semaphore, watch};
#[cfg(unix)]
use vela_query::exec::{
    ExecPolicy, HELLO_REQUEST, MAX_EXEC_REQUEST_BYTES, build_leaf_context, execute_exec_query_line,
};

#[cfg(unix)]
const QUERY_IDLE_TIMEOUT: Duration = Duration::from_mins(5);

#[cfg(unix)]
pub(crate) struct QuerySocketState {
    pub policy: Arc<ExecPolicy>,
    pub leaf_ctx: Arc<vela_query::QueryContext>,
    pub allowed_group_gid: Option<u32>,
    pub query_slots: Arc<Semaphore>,
    pub accepting: Arc<AtomicBool>,
    pub active_requests: Arc<AtomicUsize>,
    pub requests_drained: Arc<Notify>,
}

#[cfg(unix)]
struct RequestGuard {
    counter: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

#[cfg(unix)]
impl RequestGuard {
    fn enter(counter: &Arc<AtomicUsize>, drained: &Arc<Notify>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self {
            counter: Arc::clone(counter),
            drained: Arc::clone(drained),
        }
    }
}

#[cfg(unix)]
impl Drop for RequestGuard {
    fn drop(&mut self) {
        if self.counter.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.notify_waiters();
        }
    }
}

#[cfg(unix)]
pub(crate) fn build_state(
    policy: ExecPolicy,
    allowed_group_gid: Option<u32>,
    max_concurrent: usize,
    limits: vela_compute::Limits,
    accepting: Arc<AtomicBool>,
    active_requests: Arc<AtomicUsize>,
    requests_drained: Arc<Notify>,
) -> Result<Arc<QuerySocketState>, String> {
    let leaf_ctx = build_leaf_context(&policy, policy.data_dir.clone(), Some(limits))
        .map_err(|e| format!("initialize query socket context: {e}"))?;
    Ok(Arc::new(QuerySocketState {
        policy: Arc::new(policy),
        leaf_ctx: Arc::new(leaf_ctx),
        allowed_group_gid,
        query_slots: Arc::new(Semaphore::new(max_concurrent.max(1))),
        accepting,
        active_requests,
        requests_drained,
    }))
}

/// Verify Unix domain socket peer credentials BEFORE reading any request bytes.
///
/// Uses `SO_PEERCRED` on Linux and `getpeereid` on macOS/BSD via Tokio's
/// `UnixStream::peer_cred()`. Same-UID peers are always authorized; when
/// `allowed_group_gid` is configured, peers with matching primary or
/// supplementary GID are authorized. Unverifiable or unauthorized peers fail closed.
#[cfg(unix)]
pub(crate) fn authorize_peer(
    stream: &tokio::net::UnixStream,
    allowed_group_gid: Option<u32>,
) -> Result<(), String> {
    let cred = stream
        .peer_cred()
        .map_err(|e| format!("verify peer credentials: {e}"))?;
    // SAFETY: `geteuid` has no preconditions.
    let server_euid = unsafe { libc::geteuid() };
    authorize_peer_ids(
        cred.uid(),
        cred.gid(),
        cred.pid(),
        server_euid,
        allowed_group_gid,
    )
}

#[cfg(unix)]
pub(crate) fn authorize_peer_ids(
    uid: u32,
    gid: u32,
    pid: Option<i32>,
    server_euid: u32,
    allowed_group_gid: Option<u32>,
) -> Result<(), String> {
    if uid == server_euid {
        return Ok(());
    }
    if let Some(target_gid) = allowed_group_gid {
        if gid == target_gid {
            return Ok(());
        }
        if peer_in_supplementary_group(uid, pid, target_gid) {
            return Ok(());
        }
    }
    Err(format!(
        "unauthorized query_socket peer uid={uid} gid={gid}"
    ))
}

#[cfg(unix)]
fn peer_in_supplementary_group(uid: u32, pid: Option<i32>, target_gid: u32) -> bool {
    #[cfg(target_os = "linux")]
    if let Some(proc_id) = pid.filter(|&p| p > 0)
        && let Some(matched) = proc_status_has_group(proc_id, uid, target_gid)
    {
        return matched;
    }
    #[cfg(not(target_os = "linux"))]
    let _ = pid;

    passwd_user_has_group(uid, target_gid)
}

#[cfg(target_os = "linux")]
fn proc_status_has_group(pid: i32, expected_uid: u32, target_gid: u32) -> Option<bool> {
    use std::io::Read;
    let file = std::fs::File::open(format!("/proc/{pid}/status")).ok()?;
    let mut text = String::new();
    file.take(16 * 1024).read_to_string(&mut text).ok()?;
    parse_proc_status_groups(&text, expected_uid, target_gid)
}

#[cfg(target_os = "linux")]
fn parse_proc_status_groups(text: &str, expected_uid: u32, target_gid: u32) -> Option<bool> {
    let mut uid_matched = false;
    let mut groups_line = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            let mut parts = rest.split_whitespace();
            let real = parts.next().and_then(|s| s.parse::<u32>().ok());
            let eff = parts.next().and_then(|s| s.parse::<u32>().ok());
            if eff == Some(expected_uid) || real == Some(expected_uid) {
                uid_matched = true;
            }
        } else if let Some(rest) = line.strip_prefix("Groups:") {
            groups_line = Some(rest);
        }
    }
    if !uid_matched {
        return None;
    }
    let rest = groups_line?;
    Some(
        rest.split_whitespace()
            .any(|g| g.parse::<u32>().ok() == Some(target_gid)),
    )
}

#[cfg(unix)]
fn passwd_user_has_group(peer_uid: u32, target_gid: u32) -> bool {
    #[cfg(target_os = "macos")]
    type GroupListElem = libc::c_int;
    #[cfg(not(target_os = "macos"))]
    type GroupListElem = libc::gid_t;

    let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let mut buf = vec![0_u8; 4096];
    let rc = unsafe {
        libc::getpwuid_r(
            peer_uid as libc::uid_t,
            &raw mut pwd,
            buf.as_mut_ptr().cast::<libc::c_char>(),
            buf.len(),
            &raw mut result,
        )
    };
    if rc != 0 || result.is_null() || pwd.pw_name.is_null() {
        return false;
    }
    if pwd.pw_gid == target_gid {
        return true;
    }
    let mut ngroups: libc::c_int = 64;
    let mut groups: Vec<GroupListElem> = vec![0 as GroupListElem; ngroups as usize];
    let first = unsafe {
        libc::getgrouplist(
            pwd.pw_name,
            pwd.pw_gid as GroupListElem,
            groups.as_mut_ptr(),
            &raw mut ngroups,
        )
    };
    if first < 0 {
        if ngroups <= 0 || ngroups > 4096 {
            return false;
        }
        groups.resize(ngroups as usize, 0 as GroupListElem);
        let second = unsafe {
            libc::getgrouplist(
                pwd.pw_name,
                pwd.pw_gid as GroupListElem,
                groups.as_mut_ptr(),
                &raw mut ngroups,
            )
        };
        if second < 0 {
            return false;
        }
    }
    let count = usize::try_from(ngroups).unwrap_or(0).min(groups.len());
    groups[..count].iter().any(|&g| {
        #[allow(clippy::useless_conversion)]
        {
            u32::try_from(g).ok() == Some(target_gid)
        }
    })
}

#[cfg(unix)]
async fn read_bounded_line_async<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok((!buf.is_empty()).then_some(buf));
        }
        let newline = available.iter().position(|&b| b == b'\n');
        let take = newline.map_or(available.len(), |pos| pos + 1);
        if buf.len().saturating_add(take) > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("QueryV1 request exceeds max {max_bytes} bytes"),
            ));
        }
        buf.extend_from_slice(&available[..take]);
        reader.consume(take);
        if newline.is_some() {
            return Ok(Some(buf));
        }
    }
}

#[cfg(unix)]
async fn race_with_shutdown<F, T>(fut: F, shutdown_rx: &mut watch::Receiver<bool>) -> Option<T>
where
    F: std::future::Future<Output = T>,
{
    use std::future::Future;
    use std::pin::pin;
    use std::task::Poll;

    if *shutdown_rx.borrow() {
        return None;
    }
    let mut fut = pin!(fut);
    let mut shutdown = pin!(shutdown_rx.changed());
    std::future::poll_fn(|cx| {
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(val));
        }
        if shutdown.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// Handle one accepted `query_socket` Unix stream connection.
#[cfg(unix)]
pub(crate) async fn serve_query_connection(
    stream: tokio::net::UnixStream,
    state: Arc<QuerySocketState>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    // Reject unauthorized or unverifiable peers immediately BEFORE reading any bytes.
    if authorize_peer(&stream, state.allowed_group_gid).is_err() {
        return;
    }

    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    while state.accepting.load(Ordering::Acquire) && !*shutdown_rx.borrow() {
        let Some(timed) = race_with_shutdown(
            tokio::time::timeout(
                QUERY_IDLE_TIMEOUT,
                read_bounded_line_async(&mut reader, MAX_EXEC_REQUEST_BYTES),
            ),
            &mut shutdown_rx,
        )
        .await
        else {
            break;
        };
        let Ok(Ok(Some(raw))) = timed else {
            break;
        };
        let Ok(text) = std::str::from_utf8(&raw) else {
            break;
        };
        let trimmed = text.trim();
        if trimmed.is_empty() {
            let err = serde_json::json!({"error": "empty QueryV1 request"}).to_string();
            if write_line(&mut writer, &err).await.is_err() {
                break;
            }
            continue;
        }
        if trimmed == HELLO_REQUEST {
            let policy = Arc::clone(&state.policy);
            let hello_line = tokio::task::spawn_blocking(move || {
                serde_json::to_string(&policy.hello(env!("CARGO_PKG_VERSION")))
            })
            .await;
            let Ok(Ok(line)) = hello_line else {
                break;
            };
            if write_line(&mut writer, &line).await.is_err() {
                break;
            }
            continue;
        }

        // Bound concurrent in-process query executions independently of OTLP ingest.
        let Some(Ok(permit)) = race_with_shutdown(
            Arc::clone(&state.query_slots).acquire_owned(),
            &mut shutdown_rx,
        )
        .await
        else {
            break;
        };
        if !state.accepting.load(Ordering::Acquire) || *shutdown_rx.borrow() {
            drop(permit);
            break;
        }
        let req_guard = RequestGuard::enter(&state.active_requests, &state.requests_drained);
        let ctx = Arc::clone(&state.leaf_ctx);
        let req_line = trimmed.to_owned();
        let outcome = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _req_guard = req_guard;
            match execute_exec_query_line(&req_line, &ctx) {
                Ok(result) => serde_json::to_string(&result)
                    .unwrap_or_else(|e| serde_json::json!({"error": e.to_string()}).to_string()),
                Err(err) => serde_json::json!({"error": err.to_string()}).to_string(),
            }
        })
        .await;
        let Ok(response_line) = outcome else {
            break;
        };
        if write_line(&mut writer, &response_line).await.is_err() {
            break;
        }
    }
}

#[cfg(unix)]
async fn write_line<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    line: &str,
) -> std::io::Result<()> {
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn peer_cred_authorization_enforces_uid_and_optional_group() {
        // Same UID is always authorized, even without a configured group.
        assert!(authorize_peer_ids(1000, 1000, None, 1000, None).is_ok());
        assert!(authorize_peer_ids(1000, 2000, None, 1000, Some(3000)).is_ok());

        // Different UID without query_socket_group is always rejected.
        assert!(authorize_peer_ids(2000, 1000, None, 1000, None).is_err());

        // Different UID with matching primary GID is authorized when group is configured.
        assert!(authorize_peer_ids(2000, 3000, None, 1000, Some(3000)).is_ok());

        // Different UID with non-matching primary and no supplementary membership is rejected.
        assert!(authorize_peer_ids(65534, 65534, None, 1000, Some(3000)).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn proc_status_parser_checks_uid_and_supplementary_groups() {
        let sample = "Name:\tclient\nUid:\t2000\t2000\t2000\t2000\nGid:\t2000\t2000\t2000\t2000\nGroups:\t100 3000 4000 \n";
        assert_eq!(parse_proc_status_groups(sample, 2000, 3000), Some(true));
        assert_eq!(parse_proc_status_groups(sample, 2000, 9999), Some(false));
        // UID mismatch (e.g. PID reuse) fails closed as None.
        assert_eq!(parse_proc_status_groups(sample, 1234, 3000), None);
    }
}
