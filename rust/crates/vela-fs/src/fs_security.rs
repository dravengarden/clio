//! Descriptor-based filesystem privacy, ownership, and atomic-write helpers.
//!
//! Shared across `vela-fs` (`StreamCore`, retention, metrics) and `vela-server`
//! (`StoreManager`, `config check` preflight) so runtime and preflight enforce
//! the exact same symlink, ownership, and permission invariants.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn temp_nonce() -> u64 {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = u64::from(std::process::id());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    let mut x = seq
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .xor_fold(pid.wrapping_mul(0xbf58_476d_1ce4_e5b9))
        .xor_fold(nanos);
    // SplitMix64 finalizer for unpredictable non-colliding suffixes.
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

trait XorFold {
    fn xor_fold(self, other: Self) -> Self;
}

impl XorFold for u64 {
    fn xor_fold(self, other: Self) -> Self {
        self ^ other.rotate_left(17)
    }
}

/// Access policy for evidence directories and files.
///
/// Defaults to [`EvidenceAccess::Private`] (`0700` directories, `0600` files).
/// When [`EvidenceAccess::ReaderGroup`] is enabled, evidence directories use `0750`
/// and evidence files (active, segments, sidecars, policy, pruned watermarks, metrics)
/// use `0640` with the configured reader GID while writer-only state (`owner.lock`,
/// credentials, internal compute checkpoints) remains strictly private (`0600`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvidenceAccess {
    #[default]
    Private,
    ReaderGroup(u32),
}

impl EvidenceAccess {
    #[must_use]
    pub const fn dir_mode(self) -> u32 {
        match self {
            Self::Private => 0o700,
            Self::ReaderGroup(_) => 0o750,
        }
    }

    #[must_use]
    pub const fn file_mode(self) -> u32 {
        match self {
            Self::Private => 0o600,
            Self::ReaderGroup(_) => 0o640,
        }
    }

    #[must_use]
    pub const fn group_gid(self) -> Option<u32> {
        match self {
            Self::Private => None,
            Self::ReaderGroup(gid) => Some(gid),
        }
    }
}

/// Decoded POSIX.1e ACL from Linux `system.posix_acl_access` / `system.posix_acl_default` xattrs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PosixAcl {
    pub user_obj: u8,
    pub group_obj: u8,
    pub other: u8,
    pub mask: Option<u8>,
    pub named_users: Vec<(u32, u8)>,
    pub named_groups: Vec<(u32, u8)>,
}

impl PosixAcl {
    /// Returns `true` if this ACL contains a mask or any named user/group entry beyond
    /// the 3 base POSIX permission entries (`USER_OBJ`, `GROUP_OBJ`, `OTHER`).
    #[must_use]
    pub fn is_extended(&self) -> bool {
        self.mask.is_some() || !self.named_users.is_empty() || !self.named_groups.is_empty()
    }
}

const POSIX_ACL_XATTR_VERSION: u32 = 0x0002;
const ACL_USER_OBJ: u16 = 0x01;
const ACL_USER: u16 = 0x02;
const ACL_GROUP_OBJ: u16 = 0x04;
const ACL_GROUP: u16 = 0x08;
const ACL_MASK: u16 = 0x10;
const ACL_OTHER: u16 = 0x20;
const ACL_UNDEFINED_ID: u32 = u32::MAX;
const MAX_ACL_XATTR_BYTES: usize = 16 * 1024;

/// Strictly parse a Linux binary `posix_acl_xattr` blob (`version = 2`).
/// Fails closed on unknown tags, out-of-range permission bits, missing required entries,
/// duplicate entries, or named entries lacking an `ACL_MASK`.
pub fn parse_linux_posix_acl(raw: &[u8]) -> io::Result<PosixAcl> {
    if raw.len() < 4 || raw.len() > MAX_ACL_XATTR_BYTES || !(raw.len() - 4).is_multiple_of(8) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed POSIX ACL xattr length",
        ));
    }
    let version = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if version != POSIX_ACL_XATTR_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsupported POSIX ACL xattr version {version}"),
        ));
    }
    let mut user_obj: Option<u8> = None;
    let mut group_obj: Option<u8> = None;
    let mut other: Option<u8> = None;
    let mut mask: Option<u8> = None;
    let mut named_users: Vec<(u32, u8)> = Vec::new();
    let mut named_groups: Vec<(u32, u8)> = Vec::new();
    let mut seen_users = std::collections::HashSet::new();
    let mut seen_groups = std::collections::HashSet::new();

    for chunk in raw[4..].chunks_exact(8) {
        let tag = u16::from_le_bytes([chunk[0], chunk[1]]);
        let perm_raw = u16::from_le_bytes([chunk[2], chunk[3]]);
        let id = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        if perm_raw > 0o7 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid POSIX ACL permission bits {perm_raw:#x}"),
            ));
        }
        let perm = perm_raw as u8;
        match tag {
            ACL_USER_OBJ => {
                if user_obj.replace(perm).is_some() || id != ACL_UNDEFINED_ID {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or malformed ACL_USER_OBJ entry",
                    ));
                }
            }
            ACL_GROUP_OBJ => {
                if group_obj.replace(perm).is_some() || id != ACL_UNDEFINED_ID {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or malformed ACL_GROUP_OBJ entry",
                    ));
                }
            }
            ACL_OTHER => {
                if other.replace(perm).is_some() || id != ACL_UNDEFINED_ID {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or malformed ACL_OTHER entry",
                    ));
                }
            }
            ACL_MASK => {
                if mask.replace(perm).is_some() || id != ACL_UNDEFINED_ID {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or malformed ACL_MASK entry",
                    ));
                }
            }
            ACL_USER => {
                if id == ACL_UNDEFINED_ID || !seen_users.insert(id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or undefined ACL_USER entry",
                    ));
                }
                named_users.push((id, perm));
            }
            ACL_GROUP => {
                if id == ACL_UNDEFINED_ID || !seen_groups.insert(id) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "duplicate or undefined ACL_GROUP entry",
                    ));
                }
                named_groups.push((id, perm));
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown POSIX ACL tag {tag:#x}"),
                ));
            }
        }
    }

    let (Some(user_obj), Some(group_obj), Some(other)) = (user_obj, group_obj, other) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "POSIX ACL missing required base entries",
        ));
    };
    if (!named_users.is_empty() || !named_groups.is_empty()) && mask.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "POSIX ACL contains named entries without ACL_MASK",
        ));
    }

    Ok(PosixAcl {
        user_obj,
        group_obj,
        other,
        mask,
        named_users,
        named_groups,
    })
}

/// Encode a [`PosixAcl`] in Linux `posix_acl_xattr` canonical order.
#[cfg(any(test, target_os = "linux"))]
#[must_use]
pub fn encode_linux_posix_acl(acl: &PosixAcl) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&POSIX_ACL_XATTR_VERSION.to_le_bytes());
    let mut push = |tag: u16, perm: u8, id: u32| {
        out.extend_from_slice(&tag.to_le_bytes());
        out.extend_from_slice(&u16::from(perm).to_le_bytes());
        out.extend_from_slice(&id.to_le_bytes());
    };
    push(ACL_USER_OBJ, acl.user_obj, ACL_UNDEFINED_ID);
    let mut users = acl.named_users.clone();
    users.sort_unstable_by_key(|(uid, _)| *uid);
    for (uid, perm) in users {
        push(ACL_USER, perm, uid);
    }
    push(ACL_GROUP_OBJ, acl.group_obj, ACL_UNDEFINED_ID);
    let mut groups = acl.named_groups.clone();
    groups.sort_unstable_by_key(|(gid, _)| *gid);
    for (gid, perm) in groups {
        push(ACL_GROUP, perm, gid);
    }
    if let Some(m) = acl.mask {
        push(ACL_MASK, m, ACL_UNDEFINED_ID);
    }
    push(ACL_OTHER, acl.other, ACL_UNDEFINED_ID);
    out
}

/// Evaluate an extended access ACL against `access` policy without ever widening its mask.
pub fn validate_access_acl(
    acl: &PosixAcl,
    is_dir: bool,
    euid: u32,
    st_gid: u32,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
) -> Result<(), String> {
    let expected_owner = if is_dir { 0o7 } else { 0o6 };
    if acl.user_obj != expected_owner {
        return Err(format!(
            "ACL owner entry {:o} does not match expected {:o}",
            acl.user_obj, expected_owner
        ));
    }
    if acl.other != 0 {
        return Err(format!("ACL grants world access (other={:o})", acl.other));
    }
    let mask = acl
        .mask
        .ok_or_else(|| "extended ACL missing ACL_MASK".to_owned())?;
    for &(uid, perm) in &acl.named_users {
        if uid == euid {
            continue;
        }
        let eff = perm & mask;
        if (eff & 0o2) != 0 {
            return Err(format!(
                "ACL grants unexpected write access to named user uid {uid} (effective {eff:o})"
            ));
        }
        if access == EvidenceAccess::Private && eff != 0 {
            return Err(format!(
                "private path ACL grants access to named user uid {uid} (effective {eff:o})"
            ));
        }
    }
    for &(gid, perm) in &acl.named_groups {
        let eff = perm & mask;
        if (eff & 0o2) != 0 {
            return Err(format!(
                "ACL grants unexpected write access to named group gid {gid} (effective {eff:o})"
            ));
        }
        if access == EvidenceAccess::Private && eff != 0 {
            return Err(format!(
                "private path ACL grants access to named group gid {gid} (effective {eff:o})"
            ));
        }
    }
    let eff_group = acl.group_obj & mask;
    if (eff_group & 0o2) != 0 {
        return Err(format!(
            "ACL grants unexpected write access to owning group gid {st_gid} (effective {eff_group:o})"
        ));
    }
    match access {
        EvidenceAccess::Private => {
            if eff_group != 0 {
                return Err(format!(
                    "private path ACL grants access to owning group gid {st_gid} (effective {eff_group:o})"
                ));
            }
        }
        EvidenceAccess::ReaderGroup(target_gid) => {
            if st_gid != target_gid {
                return Err(format!(
                    "ACL-bearing path is owned by group gid {st_gid}, expected {target_gid}"
                ));
            }
            let ok = if is_dir {
                eff_group == 0o5 || (allow_traverse_only_group && eff_group == 0o1)
            } else {
                eff_group == 0o4
            };
            if !ok {
                return Err(format!(
                    "ACL effective owning group permissions ({eff_group:o}) do not match required {} without widening ACL mask ({mask:o})",
                    if is_dir { "r-x" } else { "r--" }
                ));
            }
        }
    }
    Ok(())
}

/// Evaluate a directory's default ACL (`system.posix_acl_default`) for inheritance compatibility.
pub fn validate_default_acl(
    acl: &PosixAcl,
    euid: u32,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
) -> Result<(), String> {
    if acl.user_obj != 0o7 {
        return Err(format!(
            "default ACL owner entry {:o} must grant rwx (7)",
            acl.user_obj
        ));
    }
    if acl.other != 0 {
        return Err(format!(
            "default ACL inherits world access (other={:o})",
            acl.other
        ));
    }
    let mask = acl.mask.unwrap_or(0o7);
    for &(uid, perm) in &acl.named_users {
        if uid == euid {
            continue;
        }
        let eff = perm & mask;
        if (eff & 0o2) != 0 {
            return Err(format!(
                "default ACL inherits unexpected write access to named user uid {uid} (effective {eff:o})"
            ));
        }
        if access == EvidenceAccess::Private && eff != 0 {
            return Err(format!(
                "default ACL conflicts with private storage mode (named user uid {uid} effective {eff:o})"
            ));
        }
    }
    for &(gid, perm) in &acl.named_groups {
        let eff = perm & mask;
        if (eff & 0o2) != 0 {
            return Err(format!(
                "default ACL inherits unexpected write access to named group gid {gid} (effective {eff:o})"
            ));
        }
        if access == EvidenceAccess::Private && eff != 0 {
            return Err(format!(
                "default ACL conflicts with private storage mode (named group gid {gid} effective {eff:o})"
            ));
        }
    }
    let eff_group = acl.group_obj & mask;
    if (eff_group & 0o2) != 0 {
        return Err(format!(
            "default ACL inherits unexpected group write access (effective {eff_group:o})"
        ));
    }
    match access {
        EvidenceAccess::Private => {
            if eff_group != 0 {
                return Err(format!(
                    "default ACL conflicts with private storage mode (owning group effective {eff_group:o})"
                ));
            }
        }
        EvidenceAccess::ReaderGroup(_) => {
            let ok = eff_group == 0o5 || (allow_traverse_only_group && eff_group == 0o1);
            if !ok {
                return Err(format!(
                    "default ACL conflicts with group inheritance (effective owning group {eff_group:o}, expected 5)"
                ));
            }
        }
    }
    Ok(())
}

/// Controls how a directory's `system.posix_acl_default` is validated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirDefaultAclMode {
    /// Storage/evidence directory: children must inherit read-only `EvidenceAccess`.
    Evidence,
    /// Unix socket parent directory: newly bound sockets inherit connect (`rw`) access for the
    /// delegated ingress group only (or owner-only when private), never activating masked writers.
    UnixSocketParent,
}

/// Evaluate a Unix socket parent directory's extended access ACL, disallowing any unintended
/// named user/group traversal or access (`req-b20027`, item #4).
pub fn validate_socket_parent_access_acl(
    acl: &PosixAcl,
    euid: u32,
    st_gid: u32,
    socket_group_gid: Option<u32>,
) -> Result<(), String> {
    if acl.user_obj != 0o7 {
        return Err(format!(
            "socket parent ACL owner entry {:o} must grant rwx (7)",
            acl.user_obj
        ));
    }
    if acl.other != 0 {
        return Err(format!(
            "socket parent ACL grants world access (other={:o})",
            acl.other
        ));
    }
    let mask = acl
        .mask
        .ok_or_else(|| "extended socket parent ACL missing ACL_MASK".to_owned())?;
    for &(uid, perm) in &acl.named_users {
        if uid == euid {
            continue;
        }
        let eff = perm & mask;
        if eff != 0 {
            return Err(format!(
                "socket parent ACL grants unintended traversal/access to named user uid {uid} (effective {eff:o})"
            ));
        }
    }
    for &(gid, perm) in &acl.named_groups {
        let eff = perm & mask;
        if socket_group_gid != Some(gid) && eff != 0 {
            return Err(format!(
                "socket parent ACL grants unintended traversal/access to named group gid {gid} (effective {eff:o})"
            ));
        }
        if (eff & 0o2) != 0 {
            return Err(format!(
                "socket parent ACL grants unexpected write access to named group gid {gid} (effective {eff:o})"
            ));
        }
    }
    let eff_group = acl.group_obj & mask;
    if (eff_group & 0o2) != 0 {
        return Err(format!(
            "socket parent ACL grants unexpected write access to owning group gid {st_gid} (effective {eff_group:o})"
        ));
    }
    match socket_group_gid {
        None => {
            if eff_group != 0 {
                return Err(format!(
                    "private socket parent ACL grants access to owning group gid {st_gid} (effective {eff_group:o})"
                ));
            }
        }
        Some(target_gid) => {
            if st_gid != target_gid {
                return Err(format!(
                    "ACL-bearing socket parent is owned by gid {st_gid}, expected {target_gid}"
                ));
            }
            if eff_group != 0o5 && eff_group != 0o1 {
                return Err(format!(
                    "socket parent ACL effective owning group permissions ({eff_group:o}) must be r-x or --x"
                ));
            }
        }
    }
    Ok(())
}

/// Evaluate a Unix socket parent directory's default ACL (`system.posix_acl_default`) before
/// binding a socket so incompatible inheritance fails closed before socket creation.
pub fn validate_socket_default_acl(
    acl: &PosixAcl,
    euid: u32,
    socket_group_gid: Option<u32>,
) -> Result<(), String> {
    if (acl.user_obj & 0o6) != 0o6 {
        return Err(format!(
            "socket parent default ACL owner entry {:o} must grant rw",
            acl.user_obj
        ));
    }
    if acl.other != 0 {
        return Err(format!(
            "socket parent default ACL inherits world access (other={:o})",
            acl.other
        ));
    }
    let mask = acl.mask.unwrap_or(0o7);
    for &(uid, perm) in &acl.named_users {
        if uid == euid {
            continue;
        }
        let eff = perm & mask;
        if eff != 0 {
            return Err(format!(
                "socket parent default ACL inherits access for named user uid {uid} (effective {eff:o})"
            ));
        }
    }
    for &(gid, perm) in &acl.named_groups {
        let eff = perm & mask;
        if socket_group_gid != Some(gid) && eff != 0 {
            return Err(format!(
                "socket parent default ACL inherits access for named group gid {gid} (effective {eff:o})"
            ));
        }
    }
    let eff_group = acl.group_obj & mask;
    match socket_group_gid {
        None => {
            if eff_group != 0 {
                return Err(format!(
                    "socket parent default ACL conflicts with private socket mode (effective owning group {eff_group:o})"
                ));
            }
        }
        Some(_) => {
            if (eff_group & 0o6) != 0o6 {
                return Err(format!(
                    "socket parent default ACL leaves owning group effective perms {eff_group:o} (missing rw for ingress group without widening ACL mask)"
                ));
            }
        }
    }
    Ok(())
}

/// Evaluate a bound Unix socket's extended access ACL (`system.posix_acl_access`) before accepting
/// connections, without ever widening its ACL mask.
pub fn validate_socket_access_acl(
    acl: &PosixAcl,
    euid: u32,
    st_gid: u32,
    socket_group_gid: Option<u32>,
) -> Result<(), String> {
    if (acl.user_obj & 0o6) != 0o6 {
        return Err(format!(
            "socket ACL owner entry {:o} must grant rw",
            acl.user_obj
        ));
    }
    if acl.other != 0 {
        return Err(format!(
            "socket ACL grants world access (other={:o})",
            acl.other
        ));
    }
    let mask = acl
        .mask
        .ok_or_else(|| "extended socket ACL missing ACL_MASK".to_owned())?;
    for &(uid, perm) in &acl.named_users {
        if uid == euid {
            continue;
        }
        let eff = perm & mask;
        if eff != 0 {
            return Err(format!(
                "socket ACL grants unexpected access to named user uid {uid} (effective {eff:o})"
            ));
        }
    }
    for &(gid, perm) in &acl.named_groups {
        let eff = perm & mask;
        if socket_group_gid != Some(gid) && eff != 0 {
            return Err(format!(
                "socket ACL grants unexpected access to named group gid {gid} (effective {eff:o})"
            ));
        }
    }
    let eff_group = acl.group_obj & mask;
    match socket_group_gid {
        None => {
            if eff_group != 0 {
                return Err(format!(
                    "private socket ACL grants access to owning group gid {st_gid} (effective {eff_group:o})"
                ));
            }
        }
        Some(target_gid) => {
            if st_gid != target_gid {
                return Err(format!(
                    "ACL-bearing socket is owned by gid {st_gid}, expected {target_gid}"
                ));
            }
            if (eff_group & 0o6) != 0o6 {
                return Err(format!(
                    "socket ACL effective owning group permissions ({eff_group:o}) do not grant rw for ingress group gid {target_gid}"
                ));
            }
        }
    }
    Ok(())
}

/// Returns `true` iff native POSIX ACL xattr verification is implemented on this platform.
#[must_use]
pub const fn supports_native_posix_acl_verification() -> bool {
    cfg!(target_os = "linux")
}

/// Fail closed when delegated group access is requested on a platform where native POSIX ACL
/// verification is unimplemented.
pub fn enforce_acl_verification_support(
    native_supported: bool,
    access: EvidenceAccess,
) -> io::Result<()> {
    if !native_supported && access != EvidenceAccess::Private {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "delegated group access requires native POSIX ACL verification, which is only implemented on Linux",
        ));
    }
    Ok(())
}

/// Fail closed if the current platform cannot verify POSIX ACLs natively.
pub fn require_native_posix_acl_verification() -> io::Result<()> {
    if !supports_native_posix_acl_verification() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "delegated group access requires native POSIX ACL verification, which is only implemented on Linux",
        ));
    }
    Ok(())
}
/// Resolve a local Unix group name to its numeric GID via `getgrnam_r`.
pub fn resolve_local_group(name: &str) -> io::Result<u32> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed != name || name.len() > 128 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "group name must be 1..=128 non-whitespace characters without leading/trailing spaces",
        ));
    }
    #[cfg(unix)]
    {
        use std::ffi::CString;
        let cname = CString::new(name.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in group name"))?;
        let mut buf_len = 1024_usize;
        loop {
            let mut buf = vec![0u8; buf_len];
            let mut grp: libc::group = unsafe { std::mem::zeroed() };
            let mut result: *mut libc::group = std::ptr::null_mut();
            let rc = unsafe {
                libc::getgrnam_r(
                    cname.as_ptr(),
                    &raw mut grp,
                    buf.as_mut_ptr().cast::<libc::c_char>(),
                    buf.len(),
                    &raw mut result,
                )
            };
            if rc == 0 {
                if result.is_null() {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("local group `{name}` does not exist"),
                    ));
                }
                return Ok(grp.gr_gid);
            }
            if rc == libc::ERANGE && buf_len < 1024 * 1024 {
                buf_len *= 2;
                continue;
            }
            return Err(io::Error::from_raw_os_error(rc));
        }
    }
    #[cfg(not(unix))]
    {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "local Unix group delegation is only supported on Unix platforms",
        ))
    }
}

/// Return `true` if the current process can assign `gid` via `fchown` (root, effective GID,
/// or a member of the process supplementary group list).
pub fn can_assign_group(gid: u32) -> io::Result<bool> {
    #[cfg(unix)]
    {
        let effective_uid = unsafe { libc::geteuid() };
        if effective_uid == 0 {
            return Ok(true);
        }
        let primary_gid = unsafe { libc::getegid() };
        if gid == primary_gid {
            return Ok(true);
        }
        let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
        if count < 0 {
            return Err(io::Error::last_os_error());
        }
        if count == 0 {
            return Ok(false);
        }
        let mut groups = vec![0 as libc::gid_t; count as usize];
        let actual = unsafe { libc::getgroups(count, groups.as_mut_ptr()) };
        if actual < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(groups[..actual as usize].contains(&gid))
    }
    #[cfg(not(unix))]
    {
        let _ = gid;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "local Unix group delegation is only supported on Unix platforms",
        ))
    }
}

/// Resolve a local group name and verify that native POSIX ACL verification is available
/// and the current process is allowed to assign the group.
pub fn resolve_assignable_group(name: &str) -> io::Result<u32> {
    require_native_posix_acl_verification()?;
    let gid = resolve_local_group(name)?;
    if !can_assign_group(gid)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "current process cannot assign group `{name}` (gid {gid}); add the service user to `{name}`"
            ),
        ));
    }
    Ok(gid)
}

/// Assign `gid` to an already-opened descriptor via `fchown(fd, -1, gid)`.
pub fn fchown_group_fd(file: &File, gid: u32) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        if unsafe { libc::fchown(file.as_raw_fd(), libc::uid_t::MAX, gid as libc::gid_t) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (file, gid);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "fchown is only supported on Unix platforms",
        ))
    }
}

#[cfg(target_os = "linux")]
fn read_fd_acl_xattr(
    fd: std::os::unix::io::RawFd,
    xattr_name: &std::ffi::CStr,
) -> io::Result<Option<PosixAcl>> {
    let mut buf = vec![0u8; 1024];
    loop {
        let rc = unsafe {
            libc::fgetxattr(
                fd,
                xattr_name.as_ptr(),
                buf.as_mut_ptr().cast::<libc::c_void>(),
                buf.len(),
            )
        };
        if rc >= 0 {
            let n = usize::try_from(rc)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative xattr length"))?;
            return parse_linux_posix_acl(&buf[..n]).map(Some);
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error() {
            Some(libc::ENODATA | libc::EOPNOTSUPP) => return Ok(None),
            Some(libc::ERANGE) => {
                let needed =
                    unsafe { libc::fgetxattr(fd, xattr_name.as_ptr(), std::ptr::null_mut(), 0) };
                if needed < 0 {
                    let e2 = io::Error::last_os_error();
                    return match e2.raw_os_error() {
                        Some(libc::ENODATA | libc::EOPNOTSUPP) => Ok(None),
                        _ => Err(e2),
                    };
                }
                let needed = usize::try_from(needed).unwrap_or(usize::MAX);
                if needed > MAX_ACL_XATTR_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "POSIX ACL xattr exceeds safety bound; failing closed",
                    ));
                }
                buf.resize(needed.max(1), 0);
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("unable to verify POSIX ACL xattr: {err}"),
                ));
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn read_fd_posix_acls(
    fd: std::os::unix::io::RawFd,
    is_dir: bool,
) -> io::Result<(Option<PosixAcl>, Option<PosixAcl>)> {
    let access = read_fd_acl_xattr(fd, c"system.posix_acl_access")?.filter(PosixAcl::is_extended);
    let default = if is_dir {
        read_fd_acl_xattr(fd, c"system.posix_acl_default")?
    } else {
        None
    };
    Ok((access, default))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn read_fd_posix_acls(
    _fd: std::os::unix::io::RawFd,
    _is_dir: bool,
) -> io::Result<(Option<PosixAcl>, Option<PosixAcl>)> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "native POSIX ACL verification is not implemented on this platform",
    ))
}

#[cfg(unix)]
fn read_fd_posix_acls_checked(
    fd: std::os::unix::io::RawFd,
    is_dir: bool,
    access: EvidenceAccess,
) -> io::Result<(Option<PosixAcl>, Option<PosixAcl>)> {
    enforce_acl_verification_support(supports_native_posix_acl_verification(), access)?;
    match read_fd_posix_acls(fd, is_dir) {
        Ok(acls) => Ok(acls),
        Err(err)
            if err.kind() == io::ErrorKind::Unsupported
                && !supports_native_posix_acl_verification()
                && access == EvidenceAccess::Private =>
        {
            Ok((None, None))
        }
        Err(err) => Err(err),
    }
}

/// Read an extended POSIX access ACL from an `O_PATH` descriptor (used for Unix domain sockets
/// which cannot be opened `O_RDONLY` on Linux).
#[cfg(unix)]
pub fn read_path_fd_posix_acl_access(
    path_fd: std::os::unix::io::RawFd,
    access: EvidenceAccess,
) -> io::Result<Option<PosixAcl>> {
    enforce_acl_verification_support(supports_native_posix_acl_verification(), access)?;
    #[cfg(target_os = "linux")]
    {
        use std::ffi::CString;
        let proc_path = CString::new(format!("/proc/self/fd/{path_fd}")).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "NUL in /proc/self/fd path")
        })?;
        let mut buf = vec![0u8; 256];
        loop {
            let rc = unsafe {
                libc::getxattr(
                    proc_path.as_ptr(),
                    c"system.posix_acl_access".as_ptr(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if rc >= 0 {
                let len = usize::try_from(rc).unwrap_or(0);
                let acl = parse_linux_posix_acl(&buf[..len])?;
                return Ok(acl.is_extended().then_some(acl));
            }
            let err = io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::ENODATA | libc::EOPNOTSUPP) => return Ok(None),
                Some(libc::ERANGE) => {
                    let needed_rc = unsafe {
                        libc::getxattr(
                            proc_path.as_ptr(),
                            c"system.posix_acl_access".as_ptr(),
                            std::ptr::null_mut(),
                            0,
                        )
                    };
                    if needed_rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    let needed = usize::try_from(needed_rc).unwrap_or(0);
                    if needed > 64 * 1024 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("POSIX ACL xattr too large ({needed} bytes)"),
                        ));
                    }
                    buf.resize(needed.max(1), 0);
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("unable to verify socket POSIX ACL xattr: {err}"),
                    ));
                }
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path_fd;
        if access == EvidenceAccess::Private {
            Ok(None)
        } else {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "native POSIX ACL verification is not implemented on this platform",
            ))
        }
    }
}

#[cfg(target_os = "linux")]
fn set_fd_posix_acl_access(fd: std::os::unix::io::RawFd, acl: &PosixAcl) -> io::Result<()> {
    let encoded = encode_linux_posix_acl(acl);
    if unsafe {
        libc::fsetxattr(
            fd,
            c"system.posix_acl_access".as_ptr(),
            encoded.as_ptr().cast::<libc::c_void>(),
            encoded.len(),
            0,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Offline replay only needs read access, including through a service ACL.
/// Daemon preflight must still use `validate_dir_read_only` for ownership.
#[must_use]
pub fn readable_replay_dir(path: &Path) -> bool {
    // A trailing slash would otherwise cause lstat to follow the final symlink.
    let path = path.components().as_path();
    fs::symlink_metadata(path).is_ok_and(|m| !m.file_type().is_symlink() && m.is_dir())
        && fs::read_dir(path).is_ok()
}

#[cfg(all(test, unix))]
#[test]
fn replay_accepts_readable_foreign_directory() {
    use std::os::unix::fs::MetadataExt;
    let root = Path::new("/");
    if root.metadata().unwrap().uid() != unsafe { libc::geteuid() } {
        assert!(readable_replay_dir(root));
        assert!(validate_dir_read_only(root).is_err());
    }
}

/// Read-only validator shared between `vela config check` and runtime startup.
///
/// Returns `Ok(true)` if `path` exists as a real (non-symlink) directory owned
/// by the current effective UID, `Ok(false)` if `path` does not exist yet, and
/// `Err(...)` if `path` is a symlink (including dangling), not a directory, or
/// owned by a different UID.
pub fn validate_dir_read_only(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing to use symlinked directory `{}`", path.display()),
                ));
            }
            if !meta.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("path `{}` exists and is not a directory", path.display()),
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let euid = unsafe { libc::geteuid() };
                if meta.uid() != euid {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "directory `{}` is owned by uid {}, expected {euid}",
                            path.display(),
                            meta.uid()
                        ),
                    ));
                }
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Verify an intermediate ancestor directory fd is owned by `euid` or `root` and is not writable
/// by other unprivileged users (permitting root-owned sticky directories such as `/tmp`) (R17#10).
#[cfg(unix)]
fn verify_ancestor_dir_fd(fd: &fs::File, path: &Path, euid: u32) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::AsRawFd;
    let meta = fd.metadata()?;
    if !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("ancestor of `{}` is not a directory", path.display()),
        ));
    }
    let uid = meta.uid();
    let mode = meta.mode();
    if uid != euid && uid != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "ancestor of `{}` is owned by untrusted uid {uid} (expected {euid} or 0)",
                path.display()
            ),
        ));
    }
    let is_root_sticky = uid == 0 && (mode & 0o1000) != 0;
    if !is_root_sticky && (mode & 0o022) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "ancestor of `{}` has unsafe group/world-writable mode {:o}",
                path.display(),
                mode & 0o7777
            ),
        ));
    }
    if !is_root_sticky {
        let (access_acl, _) =
            read_fd_posix_acls_checked(fd.as_raw_fd(), false, EvidenceAccess::Private)?;
        if let Some(acl) = access_acl {
            let mask = acl.mask.unwrap_or(0o7);
            if ((acl.group_obj & mask) & 0o2) != 0 || (acl.other & 0o2) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "ancestor of `{}` has ACL granting group/world write access",
                        path.display()
                    ),
                ));
            }
            for &(u, perm) in &acl.named_users {
                if u != euid && u != 0 && ((perm & mask) & 0o2) != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "ancestor of `{}` has ACL granting write access to uid {u}",
                            path.display()
                        ),
                    ));
                }
            }
            for &(g, perm) in &acl.named_groups {
                if ((perm & mask) & 0o2) != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "ancestor of `{}` has ACL granting write access to gid {g}",
                            path.display()
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn validate_dir_access_acl_for_mode(
    acl: &PosixAcl,
    euid: u32,
    st_gid: u32,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
    mode: DirDefaultAclMode,
) -> Result<(), String> {
    match mode {
        DirDefaultAclMode::Evidence => {
            validate_access_acl(acl, true, euid, st_gid, access, allow_traverse_only_group)
        }
        DirDefaultAclMode::UnixSocketParent => {
            validate_socket_parent_access_acl(acl, euid, st_gid, access.group_gid())
        }
    }
}

#[cfg(unix)]
fn validate_dir_default_acl_for_mode(
    def: &PosixAcl,
    euid: u32,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
    mode: DirDefaultAclMode,
) -> Result<(), String> {
    match mode {
        DirDefaultAclMode::Evidence => {
            validate_default_acl(def, euid, access, allow_traverse_only_group)
        }
        DirDefaultAclMode::UnixSocketParent => {
            validate_socket_default_acl(def, euid, access.group_gid())
        }
    }
}

#[cfg(unix)]
fn verify_dir_fd_read_only(
    fd: &fs::File,
    path: &Path,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
    default_acl_mode: DirDefaultAclMode,
) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::AsRawFd;

    let euid = unsafe { libc::geteuid() };
    let meta = fd.metadata()?;
    if !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` is not a directory", path.display()),
        ));
    }
    if meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` is owned by uid {}, expected {euid}",
                path.display(),
                meta.uid()
            ),
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o5000) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has unsafe special mode bits {:04o}",
                path.display(),
                mode
            ),
        ));
    }
    if (mode & 0o2000) != 0 && access.group_gid() != Some(meta.gid()) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has conflicting setgid bit for gid {}",
                path.display(),
                meta.gid()
            ),
        ));
    }
    let (access_acl, default_acl) = read_fd_posix_acls_checked(fd.as_raw_fd(), true, access)?;
    if let Some(def) = default_acl.as_ref() {
        validate_dir_default_acl_for_mode(
            def,
            euid,
            access,
            allow_traverse_only_group,
            default_acl_mode,
        )
        .map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("directory `{}`: {msg}", path.display()),
            )
        })?;
    }
    if let Some(acl) = access_acl.as_ref() {
        validate_dir_access_acl_for_mode(
            acl,
            euid,
            meta.gid(),
            access,
            allow_traverse_only_group,
            default_acl_mode,
        )
        .map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("directory `{}`: {msg}", path.display()),
            )
        })?;
        return Ok(());
    }
    if (mode & 0o022) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has unsafe group/world-writable mode {:04o}",
                path.display(),
                mode
            ),
        ));
    }
    if let EvidenceAccess::ReaderGroup(target_gid) = access {
        if (mode & 0o007) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "directory `{}` has unsafe world-accessible mode {:04o} with group delegation enabled",
                    path.display(),
                    mode
                ),
            ));
        }
        let perm = mode & 0o777;
        let perm_ok = perm == 0o750 || (allow_traverse_only_group && perm == 0o710);
        if meta.gid() != target_gid || !perm_ok {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "existing directory `{}` (gid {}, mode {:04o}) must already grant compatible {} access to gid {target_gid} before enabling group delegation",
                    path.display(),
                    meta.gid(),
                    perm,
                    if allow_traverse_only_group {
                        "0750/0710"
                    } else {
                        "0750"
                    }
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn apply_and_verify_dir_fd(
    fd: &fs::File,
    path: &Path,
    access: EvidenceAccess,
    created_here: bool,
    allow_traverse_only_group: bool,
    default_acl_mode: DirDefaultAclMode,
) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::os::unix::io::AsRawFd;

    let euid = unsafe { libc::geteuid() };
    let meta = fd.metadata()?;
    if !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` is not a directory", path.display()),
        ));
    }
    if meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` is owned by uid {}, expected {euid}",
                path.display(),
                meta.uid()
            ),
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o5000) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has unsafe special mode bits {:04o}",
                path.display(),
                mode
            ),
        ));
    }
    if !created_here && (mode & 0o2000) != 0 && access.group_gid() != Some(meta.gid()) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has conflicting setgid bit for gid {}",
                path.display(),
                meta.gid()
            ),
        ));
    }
    let (access_acl, default_acl) = read_fd_posix_acls_checked(fd.as_raw_fd(), true, access)?;
    if let Some(def) = default_acl.as_ref() {
        validate_dir_default_acl_for_mode(
            def,
            euid,
            access,
            allow_traverse_only_group,
            default_acl_mode,
        )
        .map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("directory `{}`: {msg}", path.display()),
            )
        })?;
    }
    if let Some(acl) = access_acl.as_ref() {
        // Never run unconditional chmod on ACL-bearing paths. If we own the directory and
        // reader_group is requested, only fchown when safe (never expanding write access)
        // and verify the ACL as-is without widening any mask.
        if let EvidenceAccess::ReaderGroup(target_gid) = access {
            let mask = acl.mask.unwrap_or(0o7);
            if ((acl.group_obj & mask) & 0o2) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "directory `{}` ACL grants unexpected group write access",
                        path.display()
                    ),
                ));
            }
            if meta.gid() != target_gid {
                if !created_here {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "ACL-bearing directory `{}` is owned by gid {}, expected {target_gid}",
                            path.display(),
                            meta.gid()
                        ),
                    ));
                }
                fchown_group_fd(fd, target_gid)?;
            }
        }
        let post = fd.metadata()?;
        let (post_acl, post_def) = read_fd_posix_acls_checked(fd.as_raw_fd(), true, access)?;
        if let Some(def) = post_def.as_ref() {
            validate_dir_default_acl_for_mode(
                def,
                euid,
                access,
                allow_traverse_only_group,
                default_acl_mode,
            )
            .map_err(|msg| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("directory `{}`: {msg}", path.display()),
                )
            })?;
        }
        let Some(post_acl) = post_acl else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "directory `{}` ACL disappeared during verification",
                    path.display()
                ),
            ));
        };
        validate_dir_access_acl_for_mode(
            &post_acl,
            euid,
            post.gid(),
            access,
            allow_traverse_only_group,
            default_acl_mode,
        )
        .map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("directory `{}`: {msg}", path.display()),
            )
        })?;
        return Ok(());
    }

    // No extended access ACL present: enforce classic POSIX mode bits safely.
    if !created_here && (mode & 0o022) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "directory `{}` has unsafe group/world-writable mode {:04o}",
                path.display(),
                mode
            ),
        ));
    }
    match access {
        EvidenceAccess::Private => {
            if (mode & 0o777) != 0o700 {
                fd.set_permissions(fs::Permissions::from_mode(0o700))?;
            }
        }
        EvidenceAccess::ReaderGroup(target_gid) => {
            if created_here {
                if meta.gid() != target_gid {
                    fchown_group_fd(fd, target_gid)?;
                }
                let desired = 0o750;
                if (mode & 0o7777) != desired {
                    fd.set_permissions(fs::Permissions::from_mode(desired))?;
                }
            } else {
                if (mode & 0o007) != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "directory `{}` has unsafe world-accessible mode {:04o}",
                            path.display(),
                            mode
                        ),
                    ));
                }
                let perm = mode & 0o777;
                let perm_ok = perm == 0o750 || (allow_traverse_only_group && perm == 0o710);
                if meta.gid() != target_gid || !perm_ok {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "existing directory `{}` (gid {}, mode {:04o}) must already be provisioned for gid {target_gid} ({}) before enabling group delegation",
                            path.display(),
                            meta.gid(),
                            perm,
                            if allow_traverse_only_group {
                                "0750/0710"
                            } else {
                                "0750"
                            }
                        ),
                    ));
                }
            }
            let post = fd.metadata()?;
            let post_perm = post.mode() & 0o777;
            let perm_ok = post_perm == 0o750 || (allow_traverse_only_group && post_perm == 0o710);
            if post.uid() != euid || post.gid() != target_gid || !perm_ok {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "directory `{}` failed post-setup ownership/mode verification (uid={}, gid={}, mode={:04o})",
                        path.display(),
                        post.uid(),
                        post.gid(),
                        post.mode() & 0o7777
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Non-mutating descriptor walk verifying `path` and every existing ancestor component with
/// `O_NOFOLLOW` + trusted ownership/permission checks. Returns `(nearest_existing_ancestor, exists)`
/// so `config check` applies the exact same ancestor, symlink, and permission checks as runtime (R17#10, R17#42).
/// On macOS, `/var`, `/tmp`, and `/etc` are immutable root-owned OS symlinks to `/private/...`.
/// Normalize those three exact prefixes before `openat(O_NOFOLLOW)` directory walks so macOS
/// temp/system paths work while still rejecting every other symlink component.
#[cfg(target_os = "macos")]
pub(crate) fn normalize_macos_os_prefix(path: &Path) -> std::borrow::Cow<'_, Path> {
    for (alias, target) in [
        ("/var", "/private/var"),
        ("/tmp", "/private/tmp"),
        ("/etc", "/private/etc"),
    ] {
        if let Ok(rest) = path.strip_prefix(alias) {
            let mut out = PathBuf::from(target);
            out.push(rest);
            return std::borrow::Cow::Owned(out);
        }
    }
    std::borrow::Cow::Borrowed(path)
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn normalize_macos_os_prefix(path: &Path) -> std::borrow::Cow<'_, Path> {
    std::borrow::Cow::Borrowed(path)
}

pub fn validate_ancestor_chain_read_only(
    path: &Path,
    require_private_leaf: bool,
) -> io::Result<(PathBuf, bool)> {
    validate_ancestor_chain_with_access_read_only(
        path,
        require_private_leaf.then_some(EvidenceAccess::Private),
        false,
    )
}

/// Non-mutating descriptor walk verifying `path`, every existing ancestor, and (if `leaf_access`
/// is `Some`) the existing leaf directory against `EvidenceAccess` including POSIX ACL checks.
pub fn validate_ancestor_chain_with_access_read_only(
    path: &Path,
    leaf_access: Option<EvidenceAccess>,
    allow_traverse_only_group: bool,
) -> io::Result<(PathBuf, bool)> {
    validate_ancestor_chain_with_mode_read_only(
        path,
        leaf_access,
        allow_traverse_only_group,
        DirDefaultAclMode::Evidence,
    )
}

/// Non-mutating descriptor walk for a Unix socket parent directory, validating its default ACL
/// against socket inheritance rules (`validate_socket_default_acl`).
pub fn validate_socket_parent_chain_read_only(
    path: &Path,
    socket_group_gid: Option<u32>,
) -> io::Result<(PathBuf, bool)> {
    let leaf_access = socket_group_gid.map_or(EvidenceAccess::Private, EvidenceAccess::ReaderGroup);
    validate_ancestor_chain_with_mode_read_only(
        path,
        Some(leaf_access),
        socket_group_gid.is_some(),
        DirDefaultAclMode::UnixSocketParent,
    )
}

fn validate_ancestor_chain_with_mode_read_only(
    path: &Path,
    leaf_access: Option<EvidenceAccess>,
    allow_traverse_only_group: bool,
    default_acl_mode: DirDefaultAclMode,
) -> io::Result<(PathBuf, bool)> {
    let path = normalize_macos_os_prefix(path);
    let path = path.as_ref();
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::io::{AsRawFd, FromRawFd};
        use std::path::Component;

        let euid = unsafe { libc::geteuid() };
        let open_dir_root = |root: &str| -> io::Result<fs::File> {
            let c = CString::new(root)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in path"))?;
            let fd = unsafe {
                libc::open(
                    c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(unsafe { fs::File::from_raw_fd(fd) })
            }
        };

        let mut cur_fd = if path.is_absolute() {
            open_dir_root("/")?
        } else {
            open_dir_root(".")?
        };
        let mut cur_path = if path.is_absolute() {
            PathBuf::from("/")
        } else {
            PathBuf::from(".")
        };
        verify_ancestor_dir_fd(&cur_fd, path, euid)?;

        let components: Vec<Component<'_>> = path.components().collect();
        for (idx, comp) in components.iter().enumerate() {
            let is_last = idx + 1 == components.len();
            match comp {
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
                Component::ParentDir => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("refusing `..` traversal in `{}`", path.display()),
                    ));
                }
                Component::Normal(name) => {
                    let cname = CString::new(name.as_bytes()).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "NUL in path component")
                    })?;
                    let next_raw = unsafe {
                        libc::openat(
                            cur_fd.as_raw_fd(),
                            cname.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if next_raw < 0 {
                        let err = io::Error::last_os_error();
                        match err.raw_os_error() {
                            Some(libc::ENOENT) => {
                                // When the target does not exist yet, verify the nearest existing
                                // parent's default ACL won't conflict with `leaf_access` inheritance.
                                if let Some(access) = leaf_access {
                                    let (_, def_acl) = read_fd_posix_acls_checked(
                                        cur_fd.as_raw_fd(),
                                        true,
                                        access,
                                    )?;
                                    if let Some(def) = def_acl.as_ref() {
                                        validate_dir_default_acl_for_mode(
                                            def,
                                            euid,
                                            access,
                                            allow_traverse_only_group,
                                            default_acl_mode,
                                        )
                                        .map_err(
                                            |msg| {
                                                io::Error::new(
                                                    io::ErrorKind::PermissionDenied,
                                                    format!(
                                                        "parent directory `{}`: {msg}",
                                                        cur_path.display()
                                                    ),
                                                )
                                            },
                                        )?;
                                    }
                                }
                                return Ok((cur_path, false));
                            }
                            Some(libc::ELOOP) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::PermissionDenied,
                                    format!("refusing symlink component in `{}`", path.display()),
                                ));
                            }
                            Some(libc::ENOTDIR) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    format!(
                                        "component `{}` in `{}` exists and is not a directory",
                                        Path::new(name).display(),
                                        path.display()
                                    ),
                                ));
                            }
                            _ => return Err(err),
                        }
                    }
                    let next_fd = unsafe { fs::File::from_raw_fd(next_raw) };
                    cur_path.push(name);
                    if is_last && let Some(access) = leaf_access {
                        verify_dir_fd_read_only(
                            &next_fd,
                            path,
                            access,
                            allow_traverse_only_group,
                            default_acl_mode,
                        )?;
                    } else {
                        verify_ancestor_dir_fd(&next_fd, path, euid)?;
                    }
                    cur_fd = next_fd;
                }
            }
        }
        Ok((cur_path, true))
    }
    #[cfg(not(unix))]
    {
        let _ = (leaf_access, allow_traverse_only_group, default_acl_mode);
        if path.exists() {
            Ok((path.to_path_buf(), true))
        } else {
            Ok((
                path.parent()
                    .unwrap_or_else(|| Path::new("."))
                    .to_path_buf(),
                false,
            ))
        }
    }
}

/// Normalize a path lexically (resolving `.` and `..`) without touching the filesystem.
fn lexical_normalize(path: &Path) -> PathBuf {
    use std::path::Component;
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
    };
    let mut out = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Resolve `path` following kernel component-by-component symlink semantics BEFORE applying
/// `..` so symlinks like `/config/link/../secret` (`link -> /data/sub`) resolve to `/data/secret`
/// rather than lexically collapsing `link/..` away. Fails closed on symlink loops, permission
/// errors, or `..` following a non-existent path component.
fn resolve_real_path_checked(path: &Path) -> io::Result<PathBuf> {
    use std::path::Component;

    fn resolve_inner(path: &Path, depth: usize) -> io::Result<PathBuf> {
        if depth > 40 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "symlink depth limit exceeded resolving `{}`",
                    path.display()
                ),
            ));
        }
        let mut cur = if path.is_absolute() {
            PathBuf::from("/")
        } else {
            fs::canonicalize(".")?
        };
        let mut in_missing_tail = false;

        for comp in path.components() {
            match comp {
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
                Component::ParentDir => {
                    if in_missing_tail {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "refusing unverified `..` after non-existent component in `{}`",
                                path.display()
                            ),
                        ));
                    }
                    let _ = cur.pop();
                }
                Component::Normal(name) => {
                    let next = cur.join(name);
                    if in_missing_tail {
                        cur = next;
                        continue;
                    }
                    match fs::symlink_metadata(&next) {
                        Ok(meta) => {
                            if meta.file_type().is_symlink() {
                                if let Ok(canon) = fs::canonicalize(&next) {
                                    cur = canon;
                                } else {
                                    // Dangling symlink: read its target and resolve relative to
                                    // the symlink's real parent directory `cur`.
                                    let target = fs::read_link(&next)?;
                                    let combined = if target.is_absolute() {
                                        target
                                    } else {
                                        cur.join(target)
                                    };
                                    cur = resolve_inner(&combined, depth + 1)?;
                                    in_missing_tail = fs::symlink_metadata(&cur).is_err();
                                }
                            } else {
                                cur = next;
                            }
                        }
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {
                            cur = next;
                            in_missing_tail = true;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }
        Ok(cur)
    }

    resolve_inner(path, 0)
}

/// Return `Ok(true)` iff `candidate` is located inside (or equal to) `tree_root` either lexically
/// or after resolving real symlinks BEFORE applying `..`. Returns `Err` (fail closed) whenever
/// the true location of either path cannot be established.
pub fn path_overlaps_tree(candidate: &Path, tree_root: &Path) -> io::Result<bool> {
    let lex_cand = lexical_normalize(candidate);
    let lex_root = lexical_normalize(tree_root);
    if lex_cand.starts_with(&lex_root) {
        return Ok(true);
    }
    let real_cand = resolve_real_path_checked(candidate)?;
    let real_root = resolve_real_path_checked(tree_root)?;
    Ok(real_cand.starts_with(&real_root))
}

/// Detect the effective [`EvidenceAccess`] already provisioned on an existing stream directory
/// without mutating permissions or taking locks. Returns [`EvidenceAccess::Private`] if the
/// directory does not exist yet or is private. When the directory grants `reader_group` access
/// (`0750` or compatible group ACL), verifies that ALL existing evidence files in the directory
/// consistently grant `reader_group` access and fails closed on mixed private/delegated evidence.
pub fn detect_existing_dir_evidence_access(dir: &Path) -> io::Result<EvidenceAccess> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::io::{AsRawFd, FromRawFd};

        let norm = normalize_macos_os_prefix(dir);
        let cpath = CString::new(norm.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in directory path"))?;
        let raw = unsafe {
            libc::open(
                cpath.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if raw < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::NotFound {
                return Ok(EvidenceAccess::Private);
            }
            return Err(err);
        }
        let fd = unsafe { File::from_raw_fd(raw) };
        let meta = fd.metadata()?;
        let mode = meta.mode() & 0o777;
        let (access_acl, _) =
            read_fd_posix_acls_checked(fd.as_raw_fd(), true, EvidenceAccess::Private)?;
        let candidate = if let Some(acl) = access_acl {
            let mask = acl.mask.unwrap_or(0o7);
            let eff_group = acl.group_obj & mask;
            if eff_group == 0o5 {
                EvidenceAccess::ReaderGroup(meta.gid())
            } else {
                EvidenceAccess::Private
            }
        } else if mode == 0o750 {
            EvidenceAccess::ReaderGroup(meta.gid())
        } else {
            EvidenceAccess::Private
        };

        if let EvidenceAccess::ReaderGroup(target_gid) = candidate {
            // Verify the directory itself AND every existing regular file inside it so a `0750`
            // directory containing private `0600` evidence files fails closed instead of silently
            // publishing their contents as `0640` during maintenance (#1 / #7).
            verify_dir_fd_read_only(&fd, dir, candidate, false, DirDefaultAclMode::Evidence)?;
            let euid = unsafe { libc::geteuid() };
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let name = entry.file_name();
                let child_path = dir.join(&name);
                let cname = CString::new(name.as_bytes()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "NUL in directory entry")
                })?;
                let mut st: libc::stat = unsafe { std::mem::zeroed() };
                if unsafe {
                    libc::fstatat(
                        fd.as_raw_fd(),
                        cname.as_ptr(),
                        &raw mut st,
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::NotFound {
                        continue;
                    }
                    return Err(err);
                }
                let ftype = st.st_mode & libc::S_IFMT;
                if ftype == libc::S_IFLNK {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing symlink `{}` in stream directory",
                            child_path.display()
                        ),
                    ));
                }
                if ftype != libc::S_IFREG {
                    continue;
                }
                let fraw = unsafe {
                    libc::openat(
                        fd.as_raw_fd(),
                        cname.as_ptr(),
                        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
                    )
                };
                if fraw < 0 {
                    return Err(io::Error::last_os_error());
                }
                let file = unsafe { File::from_raw_fd(fraw) };
                let fmeta = file.metadata()?;
                if fmeta.uid() != euid {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "file `{}` is owned by uid {}, expected {euid}",
                            child_path.display(),
                            fmeta.uid()
                        ),
                    ));
                }
                let name_str = name.to_string_lossy();
                let expected = if is_private_state_or_tmp_filename(&name_str) {
                    EvidenceAccess::Private
                } else {
                    EvidenceAccess::ReaderGroup(target_gid)
                };
                verify_file_fd_read_only(&file, &child_path, expected).map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing mixed private/delegated evidence in `{}` (gid {target_gid}): {err}",
                            dir.display()
                        ),
                    )
                })?;
            }
        }
        Ok(candidate)
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(EvidenceAccess::Private)
    }
}

/// Read-only audit of an existing storage root (`data_dir`) and its immediate subdirectories
/// and evidence files against `access`, failing closed on symlinks, foreign owners, unexpected
/// write access, world access, or incompatible ACLs.
pub fn audit_existing_tree_read_only(root: &Path, access: EvidenceAccess) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::io::{AsRawFd, FromRawFd};

        fn audit_dir_fd(
            dir_fd: &fs::File,
            dir_path: &Path,
            access: EvidenceAccess,
            depth: usize,
        ) -> io::Result<()> {
            verify_dir_fd_read_only(dir_fd, dir_path, access, false, DirDefaultAclMode::Evidence)?;
            if depth == 0 {
                return Ok(());
            }
            let euid = unsafe { libc::geteuid() };
            for entry in fs::read_dir(dir_path)? {
                let entry = entry?;
                let name = entry.file_name();
                let child_path = dir_path.join(&name);
                let cname = CString::new(name.as_bytes()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "NUL in directory entry")
                })?;
                let mut st: libc::stat = unsafe { std::mem::zeroed() };
                if unsafe {
                    libc::fstatat(
                        dir_fd.as_raw_fd(),
                        cname.as_ptr(),
                        &raw mut st,
                        libc::AT_SYMLINK_NOFOLLOW,
                    )
                } != 0
                {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::NotFound {
                        continue;
                    }
                    return Err(err);
                }
                let ftype = st.st_mode & libc::S_IFMT;
                if ftype == libc::S_IFLNK {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing symlink `{}` in storage tree",
                            child_path.display()
                        ),
                    ));
                }
                if ftype == libc::S_IFDIR {
                    let raw = unsafe {
                        libc::openat(
                            dir_fd.as_raw_fd(),
                            cname.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if raw < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    let sub_fd = unsafe { fs::File::from_raw_fd(raw) };
                    audit_dir_fd(&sub_fd, &child_path, access, depth - 1)?;
                } else if ftype == libc::S_IFREG {
                    let raw = unsafe {
                        libc::openat(
                            dir_fd.as_raw_fd(),
                            cname.as_ptr(),
                            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
                        )
                    };
                    if raw < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    let file = unsafe { fs::File::from_raw_fd(raw) };
                    let meta = file.metadata()?;
                    if meta.uid() != euid {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "file `{}` is owned by uid {}, expected {euid}",
                                child_path.display(),
                                meta.uid()
                            ),
                        ));
                    }
                    let name_str = name.to_string_lossy();
                    let file_access = if is_private_state_or_tmp_filename(&name_str) {
                        EvidenceAccess::Private
                    } else {
                        access
                    };
                    verify_file_fd_read_only(&file, &child_path, file_access)?;
                }
            }
            Ok(())
        }

        let root = normalize_macos_os_prefix(root);
        let root_c = CString::new(root.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in root path"))?;
        let raw = unsafe {
            libc::open(
                root_c.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if raw < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::NotFound {
                return Ok(());
            }
            return Err(err);
        }
        let root_fd = unsafe { fs::File::from_raw_fd(raw) };
        audit_dir_fd(&root_fd, root.as_ref(), access, 8)
    }
    #[cfg(not(unix))]
    {
        let _ = (root, access);
        Ok(())
    }
}

/// Ensure `path` exists as a private `0700` directory owned by the current effective UID.
/// Walks every component with `openat(O_NOFOLLOW)` + `mkdirat`, validates trusted ownership and
/// non-group/world-writable permissions on the entire ancestor chain (R17#10), and propagates
/// every ancestor directory sync barrier on creation and retries (R16#11, R16#22, R17#5).
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    ensure_dir_with_access(path, EvidenceAccess::Private)
}

/// Ensure `path` exists with `access` (`0700` for [`EvidenceAccess::Private`], `0750` + group
/// for [`EvidenceAccess::ReaderGroup`]), preserving compatible POSIX ACLs without ever calling
/// unconditional `chmod` on ACL-bearing paths.
pub fn ensure_dir_with_access(path: &Path, access: EvidenceAccess) -> io::Result<()> {
    let _ = ensure_dir_with_access_fd(path, access, false)?;
    Ok(())
}

/// Same as [`ensure_dir_with_access`], returning the pinned directory descriptor (used by
/// socket parent setup where traverse-only `0710` or `0750` group permissions are allowed).
pub fn ensure_dir_with_access_fd(
    path: &Path,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
) -> io::Result<File> {
    ensure_dir_with_mode_fd(
        path,
        access,
        allow_traverse_only_group,
        DirDefaultAclMode::Evidence,
    )
}

/// Ensure a Unix socket parent directory exists with pinned descriptor, validating any default
/// ACL against socket inheritance rules (`validate_socket_default_acl`) before binding.
pub fn ensure_socket_parent_dir_fd(path: &Path, socket_group_gid: Option<u32>) -> io::Result<File> {
    let access = socket_group_gid.map_or(EvidenceAccess::Private, EvidenceAccess::ReaderGroup);
    ensure_dir_with_mode_fd(
        path,
        access,
        socket_group_gid.is_some(),
        DirDefaultAclMode::UnixSocketParent,
    )
}

/// Verify an already-pinned socket parent directory descriptor's `system.posix_acl_default`
/// against socket inheritance rules without mutating the directory.
#[cfg(unix)]
pub fn verify_socket_parent_default_acl_fd(
    parent_fd: &File,
    parent_dir: &Path,
    socket_group_gid: Option<u32>,
) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let euid = unsafe { libc::geteuid() };
    let access = socket_group_gid.map_or(EvidenceAccess::Private, EvidenceAccess::ReaderGroup);
    let (_, default_acl) = read_fd_posix_acls_checked(parent_fd.as_raw_fd(), true, access)?;
    if let Some(def) = default_acl.as_ref() {
        validate_socket_default_acl(def, euid, socket_group_gid).map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("socket parent directory `{}`: {msg}", parent_dir.display()),
            )
        })?;
    }
    Ok(())
}

/// Verify that a temporary socket staging subdirectory is strictly owner-private (`0700` or
/// ACL mask `---`) while allowing a compatible inherited socket default ACL so the socket can
/// be bound, chowned, and verified privately before atomic `renameat` exposure (#4 / #1).
#[cfg(unix)]
pub fn verify_socket_staging_dir_fd(
    stage_fd: &File,
    stage_path: &Path,
    socket_group_gid: Option<u32>,
) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::AsRawFd;

    let euid = unsafe { libc::geteuid() };
    let meta = stage_fd.metadata()?;
    if !meta.is_dir() || meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "socket staging directory `{}` failed owner/type check",
                stage_path.display()
            ),
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o5000) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "socket staging directory `{}` has unsafe special mode {:04o}",
                stage_path.display(),
                mode
            ),
        ));
    }
    let access = socket_group_gid.map_or(EvidenceAccess::Private, EvidenceAccess::ReaderGroup);
    let (access_acl, default_acl) = read_fd_posix_acls_checked(stage_fd.as_raw_fd(), true, access)?;
    if let Some(def) = default_acl.as_ref() {
        validate_socket_default_acl(def, euid, socket_group_gid).map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("socket staging directory `{}`: {msg}", stage_path.display()),
            )
        })?;
    }
    if let Some(acl) = access_acl.as_ref() {
        validate_socket_parent_access_acl(acl, euid, meta.gid(), None).map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("socket staging directory `{}`: {msg}", stage_path.display()),
            )
        })?;
    } else if (mode & 0o077) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "socket staging directory `{}` is not strictly private (mode {:04o})",
                stage_path.display(),
                mode
            ),
        ));
    }
    Ok(())
}

fn ensure_dir_with_mode_fd(
    path: &Path,
    access: EvidenceAccess,
    allow_traverse_only_group: bool,
    default_acl_mode: DirDefaultAclMode,
) -> io::Result<File> {
    let path = normalize_macos_os_prefix(path);
    let path = path.as_ref();
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::MetadataExt;
        use std::os::unix::io::{AsRawFd, FromRawFd};
        use std::path::Component;

        let euid = unsafe { libc::geteuid() };
        let dir_mode = access.dir_mode() as libc::mode_t;
        let open_dir_root = |root: &str| -> io::Result<fs::File> {
            let c = CString::new(root)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in path"))?;
            let fd = unsafe {
                libc::open(
                    c.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(unsafe { fs::File::from_raw_fd(fd) })
            }
        };

        let mut cur_fd = if path.is_absolute() {
            open_dir_root("/")?
        } else {
            open_dir_root(".")?
        };
        let mut cur_path = if path.is_absolute() {
            PathBuf::from("/")
        } else {
            PathBuf::from(".")
        };
        verify_ancestor_dir_fd(&cur_fd, path, euid)?;

        let mut owned_ancestors: Vec<fs::File> = Vec::new();
        let mut parent_for_final_sync: Option<fs::File> = None;
        let mut created_any = false;
        let mut saw_component = false;

        let components: Vec<Component<'_>> = path.components().collect();
        for (idx, comp) in components.iter().enumerate() {
            let is_last = idx + 1 == components.len();
            match comp {
                Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
                Component::ParentDir => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("refusing `..` traversal in directory `{}`", path.display()),
                    ));
                }
                Component::Normal(name) => {
                    saw_component = true;
                    let mut created_here = false;
                    let cname = CString::new(name.as_bytes()).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "NUL in path component")
                    })?;
                    let mut next_raw = unsafe {
                        libc::openat(
                            cur_fd.as_raw_fd(),
                            cname.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if next_raw < 0 {
                        let open_err = io::Error::last_os_error();
                        match open_err.raw_os_error() {
                            Some(libc::ENOENT) => {
                                let mk = unsafe {
                                    libc::mkdirat(cur_fd.as_raw_fd(), cname.as_ptr(), dir_mode)
                                };
                                if mk < 0 {
                                    let mk_err = io::Error::last_os_error();
                                    if mk_err.raw_os_error() != Some(libc::EEXIST) {
                                        return Err(mk_err);
                                    }
                                } else {
                                    created_any = true;
                                    created_here = true;
                                }
                                // Propagate parent sync on BOTH creation and AlreadyExists (R16#11, R17#5).
                                cur_fd.sync_all()?;
                                next_raw = unsafe {
                                    libc::openat(
                                        cur_fd.as_raw_fd(),
                                        cname.as_ptr(),
                                        libc::O_RDONLY
                                            | libc::O_DIRECTORY
                                            | libc::O_NOFOLLOW
                                            | libc::O_CLOEXEC,
                                    )
                                };
                                if next_raw < 0 {
                                    return Err(io::Error::last_os_error());
                                }
                            }
                            Some(libc::ELOOP) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::PermissionDenied,
                                    format!(
                                        "refusing symlink component in directory `{}`",
                                        path.display()
                                    ),
                                ));
                            }
                            Some(libc::ENOTDIR) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    format!(
                                        "component `{}` in `{}` exists and is not a directory",
                                        Path::new(name).display(),
                                        path.display()
                                    ),
                                ));
                            }
                            _ => return Err(open_err),
                        }
                    }
                    let next_fd = unsafe { fs::File::from_raw_fd(next_raw) };
                    cur_path.push(name);
                    if !is_last {
                        if created_here {
                            if let Err(err) = apply_and_verify_dir_fd(
                                &next_fd,
                                &cur_path,
                                access,
                                true,
                                allow_traverse_only_group,
                                DirDefaultAclMode::Evidence,
                            ) {
                                drop(next_fd);
                                let _ = unsafe {
                                    libc::unlinkat(
                                        cur_fd.as_raw_fd(),
                                        cname.as_ptr(),
                                        libc::AT_REMOVEDIR,
                                    )
                                };
                                return Err(err);
                            }
                        } else {
                            verify_ancestor_dir_fd(&next_fd, path, euid)?;
                        }
                    } else if let Err(err) = apply_and_verify_dir_fd(
                        &next_fd,
                        path,
                        access,
                        created_here,
                        allow_traverse_only_group,
                        default_acl_mode,
                    ) {
                        drop(next_fd);
                        if created_here {
                            let _ = unsafe {
                                libc::unlinkat(
                                    cur_fd.as_raw_fd(),
                                    cname.as_ptr(),
                                    libc::AT_REMOVEDIR,
                                )
                            };
                        }
                        return Err(err);
                    }
                    let prev_owned = cur_fd.metadata().is_ok_and(|m| m.uid() == euid);
                    if let Some(prev_parent) = parent_for_final_sync.take()
                        && prev_parent.metadata().is_ok_and(|m| m.uid() == euid)
                    {
                        owned_ancestors.push(prev_parent);
                    }
                    if prev_owned || is_last {
                        parent_for_final_sync = Some(cur_fd);
                    }
                    cur_fd = next_fd;
                }
            }
        }
        if !saw_component {
            apply_and_verify_dir_fd(
                &cur_fd,
                path,
                access,
                false,
                allow_traverse_only_group,
                default_acl_mode,
            )?;
        }
        for anc in &owned_ancestors {
            anc.sync_all()?;
        }
        if saw_component
            && !created_any
            && let Some(parent_fd) = parent_for_final_sync.as_ref()
        {
            let parent_owned = parent_fd.metadata().is_ok_and(|m| m.uid() == euid);
            match parent_fd.sync_all() {
                Ok(()) => {}
                Err(_) if !parent_owned => {}
                Err(err) => return Err(err),
            }
        }
        Ok(cur_fd)
    }
    #[cfg(not(unix))]
    {
        let _ = (access, allow_traverse_only_group);
        fs::create_dir_all(path)?;
        File::open(path)
    }
}

#[cfg(unix)]
fn verify_file_fd_read_only(file: &File, path: &Path, access: EvidenceAccess) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::AsRawFd;

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` is not a regular file", path.display()),
        ));
    }
    let euid = unsafe { libc::geteuid() };
    if meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "file `{}` is owned by uid {}, expected {euid}",
                path.display(),
                meta.uid()
            ),
        ));
    }
    let mode = meta.mode() & 0o7777;
    if (mode & 0o7000) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "file `{}` has unsafe special mode bits {:04o}",
                path.display(),
                mode
            ),
        ));
    }
    let (access_acl, _) = read_fd_posix_acls_checked(file.as_raw_fd(), false, access)?;
    if let Some(acl) = access_acl.as_ref() {
        validate_access_acl(acl, false, euid, meta.gid(), access, false).map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("file `{}`: {msg}", path.display()),
            )
        })?;
        return Ok(());
    }
    match access {
        EvidenceAccess::Private => {
            if (mode & 0o077) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "file `{}` has overly permissive mode {:04o}",
                        path.display(),
                        mode
                    ),
                ));
            }
        }
        EvidenceAccess::ReaderGroup(target_gid) => {
            let perm = mode & 0o777;
            if (mode & 0o027) != 0 || (mode & 0o111) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "evidence file `{}` has unsafe mode {:04o}",
                        path.display(),
                        mode
                    ),
                ));
            }
            if meta.gid() != target_gid || perm != 0o640 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "existing evidence file `{}` (gid {}, mode {:04o}) must already grant 0640 read access to gid {target_gid} before enabling reader_group",
                        path.display(),
                        meta.gid(),
                        perm
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Verify an already-opened file descriptor against `access`, applying group ownership and
/// non-ACL POSIX mode (`0600` or `0640`) while never calling unconditional `chmod` on
/// ACL-bearing files.
pub fn verify_evidence_file_fd(
    file: &File,
    path: &Path,
    access: EvidenceAccess,
    enforce_mode: bool,
    created_here: bool,
) -> io::Result<()> {
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` is not a regular file", path.display()),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use std::os::unix::io::AsRawFd;

        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "file `{}` is owned by uid {}, expected {euid}",
                    path.display(),
                    meta.uid()
                ),
            ));
        }
        let mode = meta.mode() & 0o7777;
        if (mode & 0o7000) != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "file `{}` has unsafe special mode bits {:04o}",
                    path.display(),
                    mode
                ),
            ));
        }
        let (access_acl, _) = read_fd_posix_acls_checked(file.as_raw_fd(), false, access)?;
        if let Some(acl) = access_acl.as_ref() {
            // Never call fchmod on ACL-bearing files.
            if let EvidenceAccess::ReaderGroup(target_gid) = access {
                let mask = acl.mask.unwrap_or(0o7);
                if ((acl.group_obj & mask) & 0o2) != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "file `{}` ACL grants unexpected group write access",
                            path.display()
                        ),
                    ));
                }
                if meta.gid() != target_gid {
                    if !created_here {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "ACL-bearing file `{}` is owned by gid {}, expected {target_gid}",
                                path.display(),
                                meta.gid()
                            ),
                        ));
                    }
                    fchown_group_fd(file, target_gid)?;
                }
            }
            let post = file.metadata()?;
            let (post_acl, _) = read_fd_posix_acls_checked(file.as_raw_fd(), false, access)?;
            let Some(post_acl) = post_acl else {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "file `{}` ACL disappeared during verification",
                        path.display()
                    ),
                ));
            };
            validate_access_acl(&post_acl, false, euid, post.gid(), access, false).map_err(
                |msg| {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("file `{}`: {msg}", path.display()),
                    )
                },
            )?;
            return Ok(());
        }

        match access {
            EvidenceAccess::Private => {
                if (mode & 0o077) != 0 {
                    if enforce_mode {
                        file.set_permissions(fs::Permissions::from_mode(0o600))?;
                    } else {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "file `{}` has overly permissive mode {:04o}",
                                path.display(),
                                mode
                            ),
                        ));
                    }
                }
            }
            EvidenceAccess::ReaderGroup(target_gid) => {
                if created_here {
                    if meta.gid() != target_gid {
                        fchown_group_fd(file, target_gid)?;
                    }
                    if (mode & 0o777) != 0o640 {
                        file.set_permissions(fs::Permissions::from_mode(0o640))?;
                    }
                } else {
                    let perm = mode & 0o777;
                    if (mode & 0o027) != 0 || (mode & 0o111) != 0 {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "evidence file `{}` has unsafe mode {:04o}",
                                path.display(),
                                mode
                            ),
                        ));
                    }
                    if meta.gid() != target_gid || perm != 0o640 {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "existing evidence file `{}` (gid {}, mode {:04o}) must already grant 0640 read access to gid {target_gid}",
                                path.display(),
                                meta.gid(),
                                perm
                            ),
                        ));
                    }
                }
                let post = file.metadata()?;
                if post.uid() != euid || post.gid() != target_gid || (post.mode() & 0o777) != 0o640
                {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "evidence file `{}` failed post-setup ownership/mode verification (uid={}, gid={}, mode={:04o})",
                            path.display(),
                            post.uid(),
                            post.gid(),
                            post.mode() & 0o7777
                        ),
                    ));
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = (access, enforce_mode, created_here);
    Ok(())
}

/// Verify an already-opened file descriptor is a regular file owned by the
/// current effective UID and tighten permissions to `0600` if wider on Unix
/// (without calling `chmod` on ACL-bearing files).
pub fn verify_private_file_fd(file: &File, path: &Path, enforce_mode: bool) -> io::Result<()> {
    verify_evidence_file_fd(file, path, EvidenceAccess::Private, enforce_mode, false)
}

/// Open a directory by a path that must not contain symlinks with one system call,
/// if the kernel supports this.
#[cfg(target_os = "linux")]
fn open_dir_no_symlinks(dir: &Path) -> Option<File> {
    use std::os::unix::{ffi::OsStrExt, io::FromRawFd};
    use std::path::Component;

    if dir.components().any(|c| matches!(c, Component::ParentDir)) {
        return None;
    }
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut how: libc::open_how = unsafe { std::mem::zeroed() };
    how.flags = (libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC) as u64;
    how.resolve = libc::RESOLVE_NO_SYMLINKS;
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            libc::AT_FDCWD,
            path.as_ptr(),
            &raw const how,
            size_of::<libc::open_how>(),
        )
    };
    let fd = i32::try_from(fd).ok().filter(|fd| *fd >= 0)?;
    Some(unsafe { File::from_raw_fd(fd) })
}

#[cfg(unix)]
fn open_dir_nofollow_walk(dir: &Path) -> io::Result<File> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};
    use std::path::Component;

    // Whatever the reason for a failure, the walk finds and describes it.
    #[cfg(target_os = "linux")]
    if let Some(file) = open_dir_no_symlinks(dir) {
        return Ok(file);
    }
    let norm = normalize_macos_os_prefix(dir);
    let open_root = |root: &str| -> io::Result<File> {
        let c = CString::new(root)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in root path"))?;
        let fd = unsafe {
            libc::open(
                c.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { File::from_raw_fd(fd) })
        }
    };

    let mut cur_fd = if norm.is_absolute() {
        open_root("/")?
    } else {
        open_root(".")?
    };

    for comp in norm.components() {
        match comp {
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
            Component::ParentDir => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing `..` traversal in `{}`", dir.display()),
                ));
            }
            Component::Normal(part) => {
                let cname = CString::new(part.as_bytes()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "NUL in path component")
                })?;
                let next_raw = unsafe {
                    libc::openat(
                        cur_fd.as_raw_fd(),
                        cname.as_ptr(),
                        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    )
                };
                if next_raw < 0 {
                    let err = io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::ELOOP) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!("refusing symlink component in `{}`", dir.display()),
                        ));
                    }
                    return Err(err);
                }
                cur_fd = unsafe { File::from_raw_fd(next_raw) };
            }
        }
    }
    Ok(cur_fd)
}

#[cfg(unix)]
fn open_pinned_parent_and_name(path: &Path) -> io::Result<(File, std::ffi::CString)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Component;

    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("refusing `..` traversal in `{}`", path.display()),
        ));
    }
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` has no filename", path.display()),
        )
    })?;
    let name_c = CString::new(name.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in filename"))?;
    let parent_fd = open_dir_nofollow_walk(parent)?;
    Ok((parent_fd, name_c))
}

/// Open (or create) an evidence read/write file descriptor-relatively without following symlinks.
pub fn open_evidence_file_rw(
    path: &Path,
    create: bool,
    access: EvidenceAccess,
) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::io::{AsRawFd, FromRawFd};
        let (parent_fd, name_c) = open_pinned_parent_and_name(path)?;
        let mut created_here = false;
        let raw = if create {
            let excl = unsafe {
                libc::openat(
                    parent_fd.as_raw_fd(),
                    name_c.as_ptr(),
                    libc::O_RDWR
                        | libc::O_CREAT
                        | libc::O_EXCL
                        | libc::O_NOFOLLOW
                        | libc::O_CLOEXEC,
                    access.file_mode() as libc::c_uint,
                )
            };
            if excl >= 0 {
                created_here = true;
                excl
            } else {
                let err = io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::EEXIST) {
                    return Err(err);
                }
                unsafe {
                    libc::openat(
                        parent_fd.as_raw_fd(),
                        name_c.as_ptr(),
                        libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    )
                }
            }
        } else {
            unsafe {
                libc::openat(
                    parent_fd.as_raw_fd(),
                    name_c.as_ptr(),
                    libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            }
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_fd(raw) };
        if let Err(err) = verify_evidence_file_fd(&file, path, access, true, created_here) {
            drop(file);
            if created_here {
                let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name_c.as_ptr(), 0) };
            }
            return Err(err);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        let _ = access;
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(create).truncate(false);
        let file = opts.open(path)?;
        verify_evidence_file_fd(&file, path, access, true, false)?;
        Ok(file)
    }
}

/// Open (or create) a private `0600` read/write file without following symlinks.
pub fn open_private_file_rw(path: &Path, create: bool) -> io::Result<File> {
    open_evidence_file_rw(path, create, EvidenceAccess::Private)
}

/// Exclusively create a new evidence read/write file without overwriting or truncating
/// any existing file (R17#22).
pub fn open_evidence_file_rw_excl(path: &Path, access: EvidenceAccess) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::io::{AsRawFd, FromRawFd};
        let (parent_fd, name_c) = open_pinned_parent_and_name(path)?;
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                name_c.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                access.file_mode() as libc::c_uint,
            )
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_fd(raw) };
        if let Err(err) = verify_evidence_file_fd(&file, path, access, true, true) {
            drop(file);
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name_c.as_ptr(), 0) };
            return Err(err);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        let file = opts.open(path)?;
        verify_evidence_file_fd(&file, path, access, true, true)?;
        Ok(file)
    }
}

/// Exclusively create a new private `0600` read/write file without overwriting or truncating
/// any existing file (R17#22).
pub fn open_private_file_rw_excl(path: &Path) -> io::Result<File> {
    open_evidence_file_rw_excl(path, EvidenceAccess::Private)
}

/// Open (or exclusively create) an evidence append-only file descriptor-relatively without
/// following symlinks.
pub fn open_evidence_file_append(
    path: &Path,
    create_new: bool,
    access: EvidenceAccess,
) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::io::{AsRawFd, FromRawFd};
        let (parent_fd, name_c) = open_pinned_parent_and_name(path)?;
        let flags = if create_new {
            libc::O_WRONLY
                | libc::O_APPEND
                | libc::O_CREAT
                | libc::O_EXCL
                | libc::O_NOFOLLOW
                | libc::O_CLOEXEC
        } else {
            libc::O_WRONLY | libc::O_APPEND | libc::O_NOFOLLOW | libc::O_CLOEXEC
        };
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                name_c.as_ptr(),
                flags,
                access.file_mode() as libc::c_uint,
            )
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_fd(raw) };
        if let Err(err) = verify_evidence_file_fd(&file, path, access, true, create_new) {
            drop(file);
            if create_new {
                let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name_c.as_ptr(), 0) };
            }
            return Err(err);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        let mut opts = OpenOptions::new();
        opts.append(true);
        if create_new {
            opts.create_new(true);
        }
        let file = opts.open(path)?;
        verify_evidence_file_fd(&file, path, access, true, create_new)?;
        Ok(file)
    }
}

/// Open (or exclusively create) a private `0600` append-only file without following symlinks.
pub fn open_private_file_append(path: &Path, create_new: bool) -> io::Result<File> {
    open_evidence_file_append(path, create_new, EvidenceAccess::Private)
}

/// Open an existing regular file for reading with `O_NOFOLLOW | O_NONBLOCK` on Unix
/// so symlinks are rejected and FIFOs/named pipes can never block before `fstat` (#13).
pub fn open_regular_file_read(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` is not a regular file", path.display()),
        ));
    }
    Ok(file)
}

/// Read an existing regular file into memory using `open_regular_file_read` (#13).
/// Read a regular non-symlink file with a hard upper byte bound before allocating (R15#23).
pub fn read_regular_file_bounded(path: &Path, max_bytes: usize) -> io::Result<Vec<u8>> {
    use std::io::Read as _;
    let f = open_regular_file_read(path)?;
    let mut out = Vec::new();
    f.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut out)?;
    if out.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("file `{}` exceeds {} byte limit", path.display(), max_bytes),
        ));
    }
    Ok(out)
}

/// Read an owner-private non-symlink file with a hard upper byte bound before allocating (R15#23).
pub fn read_private_file_bounded(path: &Path, max_bytes: usize) -> io::Result<Vec<u8>> {
    use std::io::Read as _;
    let f = open_private_file_read(path)?;
    let mut out = Vec::new();
    f.take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut out)?;
    if out.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("file `{}` exceeds {} byte limit", path.display(), max_bytes),
        ));
    }
    Ok(out)
}

pub fn read_regular_file(path: &Path) -> io::Result<Vec<u8>> {
    use std::io::Read;
    let mut file = open_regular_file_read(path)?;
    let mut out = Vec::new();
    file.read_to_end(&mut out)?;
    Ok(out)
}

/// Open an existing private file for reading with `O_NOFOLLOW | O_NONBLOCK` and UID check (#13).
pub fn open_private_file_read(path: &Path) -> io::Result<File> {
    let file = open_regular_file_read(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        let euid = unsafe { libc::geteuid() };
        if meta.uid() != euid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "file `{}` is owned by uid {}, expected {euid}",
                    path.display(),
                    meta.uid()
                ),
            ));
        }
    }
    Ok(file)
}

/// Read an existing daemon-owned private file safely without following symlinks or blocking on FIFOs (#13).
pub fn read_private_file(path: &Path) -> io::Result<Vec<u8>> {
    use std::io::Read;
    let mut file = open_private_file_read(path)?;
    let mut out = Vec::new();
    file.read_to_end(&mut out)?;
    Ok(out)
}

/// Exclusively create a new evidence file (`O_CREAT | O_EXCL | O_NOFOLLOW`) descriptor-relatively.
pub fn create_evidence_file_excl(path: &Path, access: EvidenceAccess) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::io::{AsRawFd, FromRawFd};
        let (parent_fd, name_c) = open_pinned_parent_and_name(path)?;
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                name_c.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                access.file_mode() as libc::c_uint,
            )
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { File::from_raw_fd(raw) };
        if let Err(err) = verify_evidence_file_fd(&file, path, access, true, true) {
            drop(file);
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), name_c.as_ptr(), 0) };
            return Err(err);
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        let file = opts.open(path)?;
        verify_evidence_file_fd(&file, path, access, true, true)?;
        Ok(file)
    }
}

/// Exclusively create a new private `0600` file (`O_CREAT | O_EXCL | O_NOFOLLOW`).
pub fn create_private_file_excl(path: &Path) -> io::Result<File> {
    create_evidence_file_excl(path, EvidenceAccess::Private)
}

/// Create an unpredictable, exclusive temporary evidence file inside `dir` with `access`.
pub fn create_evidence_temp_file(
    dir: &Path,
    prefix: &str,
    access: EvidenceAccess,
) -> io::Result<(PathBuf, File)> {
    for _ in 0..32 {
        let candidate = dir.join(format!(".{prefix}.{:016x}.tmp", temp_nonce()));
        match create_evidence_file_excl(&candidate, access) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("failed to allocate unique temp file in `{}`", dir.display()),
    ))
}

/// Create an unpredictable, exclusive `0600` temporary file inside `dir`.
pub fn create_private_temp_file(dir: &Path, prefix: &str) -> io::Result<(PathBuf, File)> {
    create_evidence_temp_file(dir, prefix, EvidenceAccess::Private)
}

/// Durably `fsync` a directory descriptor without following symlinks.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
    }
    let file = opts.open(dir)?;
    file.sync_all()
}

/// Outcome of [`atomic_write_private_checked`], distinguishing a pre-rename error
/// (where `path` was untouched) from a post-rename directory sync error (where the
/// replacement is already visible to readers) (#19).
#[derive(Debug)]
pub enum AtomicWriteOutcome {
    Synced,
    PublishedUnsynced(io::Error),
}

#[cfg(unix)]
struct ExistingTargetSnapshot {
    dev: u64,
    ino: u64,
    gid: u32,
    access_acl: Option<PosixAcl>,
}

/// Inspect an existing publication target through a no-follow descriptor on `parent_fd`,
/// verifying it is a regular file owned by `euid` and reading/validating any existing POSIX ACL.
#[cfg(unix)]
fn inspect_existing_publish_target(
    parent_fd: std::os::unix::io::RawFd,
    target_c: &std::ffi::CStr,
    target_path: &Path,
    access: EvidenceAccess,
) -> io::Result<Option<ExistingTargetSnapshot>> {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};

    let euid = unsafe { libc::geteuid() };
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe {
        libc::fstatat(
            parent_fd,
            target_c.as_ptr(),
            &raw mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::NotFound {
            return Ok(None);
        }
        return Err(err);
    }
    let ftype = st.st_mode & libc::S_IFMT;
    if ftype == libc::S_IFLNK {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to publish over symlink `{}`",
                target_path.display()
            ),
        ));
    }
    if ftype != libc::S_IFREG {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing to publish over non-regular file `{}`",
                target_path.display()
            ),
        ));
    }
    if st.st_uid != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to publish over file `{}` owned by uid {}, expected {euid}",
                target_path.display(),
                st.st_uid
            ),
        ));
    }
    let raw = unsafe {
        libc::openat(
            parent_fd,
            target_c.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if raw < 0 {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::NotFound {
            return Ok(None);
        }
        return Err(err);
    }
    let file = unsafe { File::from_raw_fd(raw) };
    let meta = file.metadata()?;
    if !meta.is_file() || meta.uid() != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "existing target `{}` changed ownership or type during inspection",
                target_path.display()
            ),
        ));
    }
    let (access_acl, _) = read_fd_posix_acls_checked(file.as_raw_fd(), false, access)?;
    if let Some(acl) = access_acl.as_ref() {
        validate_access_acl(acl, false, euid, meta.gid(), access, false).map_err(|msg| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("existing target `{}`: {msg}", target_path.display()),
            )
        })?;
    }
    Ok(Some(ExistingTargetSnapshot {
        dev: meta.dev(),
        ino: meta.ino(),
        gid: meta.gid(),
        access_acl,
    }))
}

#[cfg(unix)]
fn check_publish_target_nofollow(
    parent_fd: std::os::unix::io::RawFd,
    target_c: &std::ffi::CStr,
    target_path: &Path,
    expected_existing: Option<(u64, u64)>,
) -> io::Result<()> {
    let euid = unsafe { libc::geteuid() };
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe {
        libc::fstatat(
            parent_fd,
            target_c.as_ptr(),
            &raw mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::NotFound {
            return Ok(());
        }
        return Err(err);
    }
    let ftype = st.st_mode & libc::S_IFMT;
    if ftype == libc::S_IFLNK {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to publish over symlink `{}`",
                target_path.display()
            ),
        ));
    }
    if ftype != libc::S_IFREG {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "refusing to publish over non-regular file `{}`",
                target_path.display()
            ),
        ));
    }
    if st.st_uid != euid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "refusing to publish over file `{}` owned by uid {}, expected {euid}",
                target_path.display(),
                st.st_uid
            ),
        ));
    }
    #[allow(clippy::unnecessary_cast)]
    if let Some((dev, ino)) = expected_existing
        && ((st.st_dev as u64) != dev || (st.st_ino as u64) != ino)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "publication target `{}` changed inode concurrently; refusing replace",
                target_path.display()
            ),
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn verify_temp_inode_before_publish(
    parent_fd: std::os::unix::io::RawFd,
    tmp_c: &std::ffi::CStr,
    tmp_path: &Path,
    expected_dev: u64,
    expected_ino: u64,
) -> io::Result<()> {
    let euid = unsafe { libc::geteuid() };
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe {
        libc::fstatat(
            parent_fd,
            tmp_c.as_ptr(),
            &raw mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    #[allow(clippy::unnecessary_cast)]
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG
        || st.st_uid != euid
        || (st.st_dev as u64) != expected_dev
        || (st.st_ino as u64) != expected_ino
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "temporary file `{}` changed identity or type before publication",
                tmp_path.display()
            ),
        ));
    }
    Ok(())
}

/// Apply/reconcile ACL inheritance on a newly created replacement temporary file descriptor so:
/// 1. Compatible per-file ACLs on an existing target are preserved (including exact mask) even
///    when the parent lacks an equivalent default ACL.
/// 2. Conflicting or broadening inherited ACLs on replacement fail closed.
#[cfg(unix)]
fn reconcile_replacement_temp_acl(
    tmp_file: &File,
    tmp_path: &Path,
    existing: Option<&ExistingTargetSnapshot>,
    access: EvidenceAccess,
) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;

    let euid = unsafe { libc::geteuid() };
    let (tmp_acl, _) = read_fd_posix_acls_checked(tmp_file.as_raw_fd(), false, access)?;
    if let Some(ex) = existing {
        match (&ex.access_acl, &tmp_acl) {
            (Some(ex_acl), Some(inh_acl)) => {
                if ex_acl != inh_acl {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "replacement temp file `{}` inherited ACL conflicting with existing target ACL",
                            tmp_path.display()
                        ),
                    ));
                }
                if let EvidenceAccess::ReaderGroup(target_gid) = access {
                    fchown_group_fd(tmp_file, target_gid)?;
                }
            }
            (Some(ex_acl), None) => {
                #[cfg(target_os = "linux")]
                {
                    if let EvidenceAccess::ReaderGroup(target_gid) = access {
                        fchown_group_fd(tmp_file, target_gid)?;
                    } else if ex.gid != unsafe { libc::getegid() } {
                        let _ = fchown_group_fd(tmp_file, ex.gid);
                    }
                    set_fd_posix_acl_access(tmp_file.as_raw_fd(), ex_acl)?;
                    let (recheck, _) =
                        read_fd_posix_acls_checked(tmp_file.as_raw_fd(), false, access)?;
                    if recheck.as_ref() != Some(ex_acl) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!(
                                "failed to preserve existing target ACL on `{}`",
                                tmp_path.display()
                            ),
                        ));
                    }
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let _ = (ex_acl, ex.gid);
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "cannot preserve existing target ACL on this platform",
                    ));
                }
            }
            (None, Some(inh_acl)) => {
                // Existing target had no extended ACL; reject if parent default ACL would
                // silently broaden grants (e.g. adding effective named user/group entries).
                let mask = inh_acl.mask.unwrap_or(0o7);
                let extra_named_user = inh_acl
                    .named_users
                    .iter()
                    .any(|&(uid, perm)| uid != euid && (perm & mask) != 0);
                let extra_named_group = inh_acl
                    .named_groups
                    .iter()
                    .any(|&(_, perm)| (perm & mask) != 0);
                if extra_named_user || extra_named_group {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "replacement temp file `{}` inherited broadening named ACL entries absent from existing target",
                            tmp_path.display()
                        ),
                    ));
                }
            }
            (None, None) => {}
        }
    }
    verify_evidence_file_fd(tmp_file, tmp_path, access, true, true)
}

#[cfg(unix)]
fn create_temp_in_pinned_parent(
    parent_fd: &File,
    parent_dir: &Path,
    prefix: &str,
    access: EvidenceAccess,
) -> io::Result<(std::ffi::CString, PathBuf, File, u64, u64)> {
    use std::ffi::CString;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::io::{AsRawFd, FromRawFd};

    for _ in 0..32 {
        let name = format!(".{prefix}.{:016x}.tmp", temp_nonce());
        let name_c = CString::new(name.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in temp filename"))?;
        let raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                name_c.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                access.file_mode() as libc::c_uint,
            )
        };
        if raw >= 0 {
            let file = unsafe { File::from_raw_fd(raw) };
            let meta = file.metadata()?;
            return Ok((name_c, parent_dir.join(name), file, meta.dev(), meta.ino()));
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::AlreadyExists {
            return Err(err);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!(
            "failed to allocate unique temp file in `{}`",
            parent_dir.display()
        ),
    ))
}

/// Temporary file pinned to its validated parent directory descriptor and inode identity
/// (`st_dev`, `st_ino`) for race-free descriptor-relative publication.
pub struct PinnedTempFile {
    #[cfg(unix)]
    parent_fd: File,
    #[cfg(unix)]
    tmp_name: std::ffi::CString,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    existing_ident: Option<(u64, u64)>,
    pub path: PathBuf,
    pub file: Option<File>,
    access: EvidenceAccess,
    published: bool,
}

impl PinnedTempFile {
    /// Borrow the writable temporary file handle before syncing/publishing.
    pub fn file_mut(&mut self) -> io::Result<&mut File> {
        self.file
            .as_mut()
            .ok_or_else(|| io::Error::other("temporary file handle already closed"))
    }

    /// Sync and atomically publish this temporary file to `target_path` inside the SAME pinned
    /// parent directory, verifying both temporary inode identity and target no-follow safety.
    pub fn sync_and_publish(mut self, target_path: &Path) -> io::Result<AtomicWriteOutcome> {
        if let Some(f) = self.file.take() {
            #[cfg(test)]
            crate::raw::boundary("temp_sync")?;
            f.sync_all()?;
            #[cfg(test)]
            crate::raw::boundary("temp_synced")?;
        }
        #[cfg(unix)]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;
            use std::os::unix::io::{AsRawFd, FromRawFd};

            let target_name = target_path.file_name().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("target path `{}` has no filename", target_path.display()),
                )
            })?;
            let target_c = CString::new(target_name.as_bytes()).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "NUL in target filename")
            })?;
            verify_temp_inode_before_publish(
                self.parent_fd.as_raw_fd(),
                &self.tmp_name,
                &self.path,
                self.dev,
                self.ino,
            )?;
            let existing = inspect_existing_publish_target(
                self.parent_fd.as_raw_fd(),
                &target_c,
                target_path,
                self.access,
            )?;
            if let Some(ex) = existing.as_ref() {
                use std::os::unix::fs::MetadataExt;
                let tmp_rd = unsafe {
                    libc::openat(
                        self.parent_fd.as_raw_fd(),
                        self.tmp_name.as_ptr(),
                        libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                    )
                };
                if tmp_rd < 0 {
                    return Err(io::Error::last_os_error());
                }
                let tmp_f = unsafe { File::from_raw_fd(tmp_rd) };
                let tmp_meta = tmp_f.metadata()?;
                if tmp_meta.dev() != self.dev || tmp_meta.ino() != self.ino {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "temporary file `{}` changed inode during ACL reconciliation",
                            self.path.display()
                        ),
                    ));
                }
                reconcile_replacement_temp_acl(&tmp_f, &self.path, Some(ex), self.access)?;
                tmp_f.sync_all()?;
            }
            let expected_existing = self
                .existing_ident
                .or_else(|| existing.as_ref().map(|e| (e.dev, e.ino)));
            check_publish_target_nofollow(
                self.parent_fd.as_raw_fd(),
                &target_c,
                target_path,
                expected_existing,
            )?;
            #[cfg(test)]
            crate::raw::boundary("temp_rename")?;
            if unsafe {
                libc::renameat(
                    self.parent_fd.as_raw_fd(),
                    self.tmp_name.as_ptr(),
                    self.parent_fd.as_raw_fd(),
                    target_c.as_ptr(),
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            self.published = true;
            #[cfg(test)]
            crate::raw::boundary("temp_renamed")?;
            match self.parent_fd.sync_all() {
                Ok(()) => Ok(AtomicWriteOutcome::Synced),
                Err(err) => Ok(AtomicWriteOutcome::PublishedUnsynced(err)),
            }
        }
        #[cfg(not(unix))]
        {
            let parent = target_path.parent().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("path `{}` has no parent directory", target_path.display()),
                )
            })?;
            fs::rename(&self.path, target_path)?;
            self.published = true;
            match sync_dir(parent) {
                Ok(()) => Ok(AtomicWriteOutcome::Synced),
                Err(err) => Ok(AtomicWriteOutcome::PublishedUnsynced(err)),
            }
        }
    }
}

impl Drop for PinnedTempFile {
    fn drop(&mut self) {
        self.file = None;
        if !self.published {
            #[cfg(unix)]
            {
                use std::os::unix::io::AsRawFd;
                let _ = unsafe {
                    libc::unlinkat(self.parent_fd.as_raw_fd(), self.tmp_name.as_ptr(), 0)
                };
            }
            #[cfg(not(unix))]
            {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

/// Create a temporary evidence file pinned to `target_path`'s validated `O_NOFOLLOW` parent
/// directory descriptor, reconciling the existing target & temp ACL BEFORE any payload bytes
/// are written so broadening or conflicting inheritance fails closed with zero bytes exposed (#2/#6).
pub fn create_pinned_evidence_temp_file(
    target_path: &Path,
    access: EvidenceAccess,
) -> io::Result<PinnedTempFile> {
    let parent = match target_path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let stem = target_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("vela");
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        let (parent_fd, target_c) = open_pinned_parent_and_name(target_path)?;
        let existing =
            inspect_existing_publish_target(parent_fd.as_raw_fd(), &target_c, target_path, access)?;
        let (tmp_name, path, file, dev, ino) =
            create_temp_in_pinned_parent(&parent_fd, parent, stem, access)?;
        if let Err(err) = reconcile_replacement_temp_acl(&file, &path, existing.as_ref(), access) {
            drop(file);
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_name.as_ptr(), 0) };
            return Err(err);
        }
        Ok(PinnedTempFile {
            parent_fd,
            tmp_name,
            dev,
            ino,
            existing_ident: existing.as_ref().map(|e| (e.dev, e.ino)),
            path,
            file: Some(file),
            access,
            published: false,
        })
    }
    #[cfg(not(unix))]
    {
        let (path, file) = create_evidence_temp_file(parent, stem, access)?;
        Ok(PinnedTempFile {
            path,
            file: Some(file),
            access,
            published: false,
        })
    }
}

/// Atomically write `bytes` to `path` with `access` via a single retained `O_NOFOLLOW` parent
/// directory descriptor, preserving compatible per-file ACLs on replacement, verifying temp
/// inode identity and target no-follow safety, syncing file + renameat + syncing parent dir.
pub fn atomic_write_evidence_checked(
    path: &Path,
    bytes: &[u8],
    access: EvidenceAccess,
) -> io::Result<AtomicWriteOutcome> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("vela");
        let (parent_fd, target_c) = open_pinned_parent_and_name(path)?;
        let existing =
            inspect_existing_publish_target(parent_fd.as_raw_fd(), &target_c, path, access)?;
        let (tmp_c, tmp_path, mut tmp_file, tmp_dev, tmp_ino) =
            create_temp_in_pinned_parent(&parent_fd, parent, stem, access)?;
        let prep_and_write = (|| -> io::Result<()> {
            reconcile_replacement_temp_acl(&tmp_file, &tmp_path, existing.as_ref(), access)?;
            #[cfg(test)]
            crate::raw::boundary("atomic_write")?;
            tmp_file.write_all(bytes)?;
            #[cfg(test)]
            crate::raw::boundary("atomic_written")?;

            tmp_file.sync_all()?;
            #[cfg(test)]
            crate::raw::boundary("atomic_synced")?;

            Ok(())
        })();
        drop(tmp_file);
        if let Err(err) = prep_and_write {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        if let Err(err) = verify_temp_inode_before_publish(
            parent_fd.as_raw_fd(),
            &tmp_c,
            &tmp_path,
            tmp_dev,
            tmp_ino,
        ) {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        if let Err(err) = check_publish_target_nofollow(
            parent_fd.as_raw_fd(),
            &target_c,
            path,
            existing.as_ref().map(|e| (e.dev, e.ino)),
        ) {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        #[cfg(test)]
        crate::raw::boundary("atomic_rename")?;
        if unsafe {
            libc::renameat(
                parent_fd.as_raw_fd(),
                tmp_c.as_ptr(),
                parent_fd.as_raw_fd(),
                target_c.as_ptr(),
            )
        } != 0
        {
            let err = io::Error::last_os_error();
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        #[cfg(test)]
        if stem == "CURRENT"
            && let Err(e) = crate::raw::boundary("current_dir_sync")
        {
            return Ok(AtomicWriteOutcome::PublishedUnsynced(e));
        }
        #[cfg(test)]
        crate::raw::boundary("atomic_renamed")?;
        match parent_fd.sync_all() {
            Ok(()) => {
                #[cfg(test)]
                crate::raw::boundary("atomic_dir_synced")?;
                Ok(AtomicWriteOutcome::Synced)
            }
            Err(err) => Ok(AtomicWriteOutcome::PublishedUnsynced(err)),
        }
    }
    #[cfg(not(unix))]
    {
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("path `{}` has no parent directory", path.display()),
            )
        })?;
        let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("vela");
        let (tmp_path, mut file) = create_evidence_temp_file(parent, stem, access)?;
        let write_res = (|| -> io::Result<()> {
            file.write_all(bytes)?;
            file.sync_all()?;
            Ok(())
        })();
        drop(file);
        if let Err(err) = write_res {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }
        if let Err(err) = fs::rename(&tmp_path, path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }
        match sync_dir(parent) {
            Ok(()) => Ok(AtomicWriteOutcome::Synced),
            Err(err) => Ok(AtomicWriteOutcome::PublishedUnsynced(err)),
        }
    }
}

/// Atomically write `bytes` to `path` with `access`, returning `Err` if any step including
/// directory sync fails.
pub fn atomic_write_evidence(path: &Path, bytes: &[u8], access: EvidenceAccess) -> io::Result<()> {
    match atomic_write_evidence_checked(path, bytes, access)? {
        AtomicWriteOutcome::Synced => Ok(()),
        AtomicWriteOutcome::PublishedUnsynced(err) => Err(err),
    }
}

/// Atomically write `bytes` to `path` via an unpredictable `0600` temporary file,
/// `fsync` of the file, `renameat`, and `fsync` of the parent directory.
pub fn atomic_write_private_checked(path: &Path, bytes: &[u8]) -> io::Result<AtomicWriteOutcome> {
    atomic_write_evidence_checked(path, bytes, EvidenceAccess::Private)
}

/// Atomically write `bytes` to `path`, returning `Err` if any step including `sync_dir` fails.
pub fn atomic_write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    atomic_write_evidence(path, bytes, EvidenceAccess::Private)
}

/// Atomically publish a complete evidence file at `path` WITHOUT replacing an existing file:
/// writes and fsyncs a temp file with `access`, installs it via descriptor-relative no-replace
/// `linkat` (`EEXIST` if `path` exists), unlinks the temp name, and fsyncs the parent (#18).
pub fn write_new_evidence_excl_checked(
    path: &Path,
    bytes: &[u8],
    access: EvidenceAccess,
) -> io::Result<AtomicWriteOutcome> {
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("vela");
        let (parent_fd, target_c) = open_pinned_parent_and_name(path)?;
        let (tmp_c, tmp_path, mut tmp_file, tmp_dev, tmp_ino) =
            create_temp_in_pinned_parent(&parent_fd, parent, stem, access)?;
        let write_res = (|| -> io::Result<()> {
            verify_evidence_file_fd(&tmp_file, &tmp_path, access, true, true)?;
            tmp_file.write_all(bytes)?;
            tmp_file.sync_all()?;
            Ok(())
        })();
        drop(tmp_file);
        if let Err(err) = write_res {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        if let Err(err) = verify_temp_inode_before_publish(
            parent_fd.as_raw_fd(),
            &tmp_c,
            &tmp_path,
            tmp_dev,
            tmp_ino,
        ) {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return Err(err);
        }
        let link_rc = unsafe {
            libc::linkat(
                parent_fd.as_raw_fd(),
                tmp_c.as_ptr(),
                parent_fd.as_raw_fd(),
                target_c.as_ptr(),
                0,
            )
        };
        if link_rc == 0 {
            let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
            return match parent_fd.sync_all() {
                Ok(()) => Ok(AtomicWriteOutcome::Synced),
                Err(sync_err) => Ok(AtomicWriteOutcome::PublishedUnsynced(sync_err)),
            };
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Unsupported {
            #[cfg(target_os = "linux")]
            {
                let rc = unsafe {
                    libc::syscall(
                        libc::SYS_renameat2,
                        parent_fd.as_raw_fd(),
                        tmp_c.as_ptr(),
                        parent_fd.as_raw_fd(),
                        target_c.as_ptr(),
                        libc::RENAME_NOREPLACE,
                    )
                };
                if rc == 0 {
                    return match parent_fd.sync_all() {
                        Ok(()) => Ok(AtomicWriteOutcome::Synced),
                        Err(sync_err) => Ok(AtomicWriteOutcome::PublishedUnsynced(sync_err)),
                    };
                }
                let ren_err = io::Error::last_os_error();
                let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
                return Err(ren_err);
            }
        }
        let _ = unsafe { libc::unlinkat(parent_fd.as_raw_fd(), tmp_c.as_ptr(), 0) };
        Err(err)
    }
    #[cfg(not(unix))]
    {
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("path `{}` has no parent directory", path.display()),
            )
        })?;
        let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("vela");
        let (tmp_path, mut file) = create_evidence_temp_file(parent, stem, access)?;
        let write_res = (|| -> io::Result<()> {
            file.write_all(bytes)?;
            file.sync_all()?;
            Ok(())
        })();
        drop(file);
        if let Err(err) = write_res {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }
        match fs::hard_link(&tmp_path, path) {
            Ok(()) => {
                let _ = fs::remove_file(&tmp_path);
                match sync_dir(parent) {
                    Ok(()) => Ok(AtomicWriteOutcome::Synced),
                    Err(sync_err) => Ok(AtomicWriteOutcome::PublishedUnsynced(sync_err)),
                }
            }
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                Err(err)
            }
        }
    }
}

pub fn write_new_evidence_excl(
    path: &Path,
    bytes: &[u8],
    access: EvidenceAccess,
) -> io::Result<()> {
    match write_new_evidence_excl_checked(path, bytes, access)? {
        AtomicWriteOutcome::Synced => Ok(()),
        AtomicWriteOutcome::PublishedUnsynced(err) => Err(err),
    }
}

/// Atomically publish a complete private file at `path` WITHOUT replacing an existing
/// file: writes and fsyncs a private temp file first, installs it via atomic no-replace
/// `linkat` (`EEXIST` if `path` exists), unlinks the temp name, and fsyncs the parent (#18).
pub fn write_new_private_excl_checked(path: &Path, bytes: &[u8]) -> io::Result<AtomicWriteOutcome> {
    write_new_evidence_excl_checked(path, bytes, EvidenceAccess::Private)
}

pub fn write_new_private_excl(path: &Path, bytes: &[u8]) -> io::Result<()> {
    write_new_evidence_excl(path, bytes, EvidenceAccess::Private)
}

/// Return `true` ONLY for Vela's own private temporary/probe crash remnants that are always
/// written at `0600` even when `storage.reader_group` is enabled (#3 / #9):
/// `.vela-preflight-probe-<pid>-<seq>.tmp`, `.compute.checkpoint.<16-hex>.tmp`, and
/// `.compute.decisions.<16-hex>.tmp`.
#[must_use]
pub fn is_vela_private_tmp_filename(name: &str) -> bool {
    if let Some(rest) = name
        .strip_prefix(".vela-preflight-probe-")
        .and_then(|s| s.strip_suffix(".tmp"))
    {
        return rest.split_once('-').is_some_and(|(a, b)| {
            !a.is_empty()
                && !b.is_empty()
                && a.bytes().all(|c| c.is_ascii_digit())
                && b.bytes().all(|c| c.is_ascii_digit())
        });
    }
    let Some(inner) = name.strip_prefix('.').and_then(|s| s.strip_suffix(".tmp")) else {
        return false;
    };
    let Some((stem, nonce)) = inner.rsplit_once('.') else {
        return false;
    };
    nonce.len() == 16
        && nonce.bytes().all(|b| b.is_ascii_hexdigit())
        && matches!(stem, "compute.checkpoint" | "compute.decisions")
}

#[cfg(unix)]
fn is_private_state_or_tmp_filename(name: &str) -> bool {
    name == "owner.lock"
        || Path::new(name)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("lock"))
        || name == "compute.checkpoint"
        || name == "compute.decisions"
        || is_vela_private_tmp_filename(name)
}

/// Return `true` ONLY for exact temporary filenames created by Vela's own atomic writers
/// (`.<vela-target>.<16-hex-nonce>.tmp`, `.vela-preflight-probe-<pid>-<seq>.tmp`, or legacy
/// `seg-<digits>.jsonl.zst.tmp`), never arbitrary third-party `*.tmp` files (R16#26, R17#23).
#[must_use]
pub fn is_vela_crash_tmp_filename(name: &str) -> bool {
    if is_vela_private_tmp_filename(name) {
        return true;
    }
    if let Some(rest) = name.strip_prefix("seg-").and_then(|s| {
        s.strip_suffix(".jsonl.zst.tmp")
            .or_else(|| s.strip_suffix(".col.tmp"))
    }) {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    let Some(inner) = name.strip_prefix('.').and_then(|s| s.strip_suffix(".tmp")) else {
        return false;
    };
    let Some((stem, nonce)) = inner.rsplit_once('.') else {
        return false;
    };
    if nonce.len() != 16 || !nonce.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    is_vela_atomic_target_stem(stem)
}

fn is_vela_atomic_target_stem(stem: &str) -> bool {
    if matches!(
        stem,
        "policy.json"
            | "pruned.json"
            | "pins.json"
            | "pull.gap"
            | "checks.json"
            | "pruned_metrics.json"
            | "job.json"
            | "metrics_loss.json"
            | "stream.halted"
            | "compute.checkpoint"
            | "compute.decisions"
    ) {
        return true;
    }
    if let Some(rest) = stem.strip_prefix("seg-").and_then(|s| {
        s.strip_suffix(".jsonl.zst")
            .or_else(|| s.strip_suffix(".col"))
            .or_else(|| s.strip_suffix(".idx.json"))
            .or_else(|| s.strip_suffix(".blocks"))
    }) {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(rest) = stem.strip_prefix("active-").and_then(|s| {
        s.strip_suffix(".jsonl.len")
            .or_else(|| s.strip_suffix(".jsonl"))
    }) {
        return !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(k_str) = stem.strip_suffix(".json") {
        return k_str.len() == 20 && k_str.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

#[cfg(test)]
mod acl_and_access_tests {
    use super::*;

    #[test]
    fn posix_acl_parser_rejects_malformed_and_missing_mask() {
        assert!(parse_linux_posix_acl(&[]).is_err());
        assert!(parse_linux_posix_acl(&[1, 0, 0, 0]).is_err()); // bad version
        assert!(parse_linux_posix_acl(&[2, 0, 0, 0, 1, 2, 3]).is_err()); // bad trailing len

        let valid_ext = PosixAcl {
            user_obj: 0o7,
            group_obj: 0o5,
            other: 0o0,
            mask: Some(0o5),
            named_users: vec![(65534, 0o6)],
            named_groups: vec![(100, 0o4)],
        };
        let encoded = encode_linux_posix_acl(&valid_ext);
        assert_eq!(parse_linux_posix_acl(&encoded).unwrap(), valid_ext);
        assert!(valid_ext.is_extended());

        // Named entry without ACL_MASK must fail closed.
        let no_mask = PosixAcl {
            mask: None,
            ..valid_ext.clone()
        };
        assert!(parse_linux_posix_acl(&encode_linux_posix_acl(&no_mask)).is_err());

        // Out-of-range permission bits must fail closed.
        let mut bad_perm = encoded.clone();
        bad_perm[6] = 0o10;
        assert!(parse_linux_posix_acl(&bad_perm).is_err());

        // Unknown tag must fail closed.
        let mut bad_tag = encoded;
        bad_tag[4] = 0x77;
        assert!(parse_linux_posix_acl(&bad_tag).is_err());
    }

    #[test]
    fn posix_acl_policy_preserves_masked_named_writers_and_fails_closed() {
        let euid = 1000;
        let reader_gid = 200;

        // Compatible file ACL with masked named writer (`user:65534:rw-`, `mask::r--`).
        let file_masked_writer = PosixAcl {
            user_obj: 0o6,
            group_obj: 0o5,
            other: 0o0,
            mask: Some(0o4),
            named_users: vec![(65534, 0o6)],
            named_groups: vec![],
        };
        assert!(
            validate_access_acl(
                &file_masked_writer,
                false,
                euid,
                reader_gid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_ok()
        );

        // Unmasked named writer (`mask::rw-`) must fail closed.
        let file_unmasked_writer = PosixAcl {
            mask: Some(0o6),
            ..file_masked_writer.clone()
        };
        assert!(
            validate_access_acl(
                &file_unmasked_writer,
                false,
                euid,
                reader_gid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_err()
        );

        // Narrow mask on directory (`mask::r--` blocks `r-x`) must fail closed without widening.
        let dir_narrow_mask = PosixAcl {
            user_obj: 0o7,
            group_obj: 0o5,
            other: 0o0,
            mask: Some(0o4),
            named_users: vec![(65534, 0o6)],
            named_groups: vec![],
        };
        assert!(
            validate_access_acl(
                &dir_narrow_mask,
                true,
                euid,
                reader_gid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_err()
        );

        // Compatible directory ACL with masked named writer (`user:65534:rwx`, `mask::r-x`).
        let dir_compatible = PosixAcl {
            mask: Some(0o5),
            ..dir_narrow_mask.clone()
        };
        assert!(
            validate_access_acl(
                &dir_compatible,
                true,
                euid,
                reader_gid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_ok()
        );

        // World access (`other != 0`) must fail closed.
        let world_readable = PosixAcl {
            other: 0o4,
            ..dir_compatible.clone()
        };
        assert!(
            validate_access_acl(
                &world_readable,
                true,
                euid,
                reader_gid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_err()
        );

        // Private mode rejects non-zero non-owner effective access, accepts `mask::---`.
        assert!(
            validate_access_acl(
                &dir_compatible,
                true,
                euid,
                reader_gid,
                EvidenceAccess::Private,
                false,
            )
            .is_err()
        );
        let private_masked_zero = PosixAcl {
            mask: Some(0o0),
            ..dir_compatible.clone()
        };
        assert!(
            validate_access_acl(
                &private_masked_zero,
                true,
                euid,
                reader_gid,
                EvidenceAccess::Private,
                false,
            )
            .is_ok()
        );

        // Default ACL compatibility & conflicting inheritance checks.
        assert!(
            validate_default_acl(
                &dir_compatible,
                euid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_ok()
        );
        assert!(
            validate_default_acl(&dir_compatible, euid, EvidenceAccess::Private, false).is_err()
        );
        let def_group_write = PosixAcl {
            user_obj: 0o7,
            group_obj: 0o7,
            other: 0o0,
            mask: Some(0o7),
            named_users: vec![],
            named_groups: vec![],
        };
        assert!(
            validate_default_acl(
                &def_group_write,
                euid,
                EvidenceAccess::ReaderGroup(reader_gid),
                false,
            )
            .is_err()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn evidence_access_enforces_modes_symlinks_and_live_acls() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        use std::os::unix::io::AsRawFd;

        let gid = unsafe { libc::getegid() };
        let base = std::env::temp_dir().join(format!(
            "vela-fs-acl-test-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        let access = EvidenceAccess::ReaderGroup(gid);
        let store_dir = base.join("store");
        ensure_dir_with_access(&store_dir, access).unwrap();
        let dmeta = fs::symlink_metadata(&store_dir).unwrap();
        assert_eq!(dmeta.mode() & 0o777, 0o750);
        assert_eq!(dmeta.gid(), gid);

        let ev_file = store_dir.join("policy.json");
        atomic_write_evidence(&ev_file, b"{}\n", access).unwrap();
        let fmeta = fs::symlink_metadata(&ev_file).unwrap();
        assert_eq!(fmeta.mode() & 0o777, 0o640);
        assert_eq!(fmeta.gid(), gid);

        // Descriptor-relative publication refuses to replace a symlink target.
        let decoy = base.join("decoy.txt");
        fs::write(&decoy, b"keep").unwrap();
        let sym = store_dir.join("sym.json");
        std::os::unix::fs::symlink(&decoy, &sym).unwrap();
        assert!(atomic_write_evidence(&sym, b"overwrite", access).is_err());
        assert_eq!(fs::read(&decoy).unwrap(), b"keep");

        // Unsafe existing directories fail closed under ReaderGroup.
        let bad_world = base.join("bad-world");
        fs::create_dir(&bad_world).unwrap();
        fs::set_permissions(&bad_world, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(ensure_dir_with_access(&bad_world, access).is_err());

        let bad_gwrite = base.join("bad-gwrite");
        fs::create_dir(&bad_gwrite).unwrap();
        fs::set_permissions(&bad_gwrite, fs::Permissions::from_mode(0o770)).unwrap();
        assert!(ensure_dir_with_access(&bad_gwrite, access).is_err());

        // Live Linux POSIX ACL xattr verification (preserving masks & failing closed).
        #[cfg(target_os = "linux")]
        {
            let acl_dir = base.join("acl-compat");
            fs::create_dir(&acl_dir).unwrap();
            fs::set_permissions(&acl_dir, fs::Permissions::from_mode(0o750)).unwrap();
            let dir_fd = OpenOptions::new().read(true).open(&acl_dir).unwrap();
            let compat_acl = PosixAcl {
                user_obj: 0o7,
                group_obj: 0o5,
                other: 0o0,
                mask: Some(0o5),
                named_users: vec![(65534, 0o6)],
                named_groups: vec![],
            };
            let raw_compat = encode_linux_posix_acl(&compat_acl);
            let set_rc = unsafe {
                libc::fsetxattr(
                    dir_fd.as_raw_fd(),
                    c"system.posix_acl_access".as_ptr(),
                    raw_compat.as_ptr().cast::<libc::c_void>(),
                    raw_compat.len(),
                    0,
                )
            };
            if set_rc == 0 {
                // Also set compatible default ACL and ensure inherited files & private lock work.
                let def_rc = unsafe {
                    libc::fsetxattr(
                        dir_fd.as_raw_fd(),
                        c"system.posix_acl_default".as_ptr(),
                        raw_compat.as_ptr().cast::<libc::c_void>(),
                        raw_compat.len(),
                        0,
                    )
                };
                assert_eq!(def_rc, 0, "set compatible default ACL");
                ensure_dir_with_access(&acl_dir, access).expect("compatible ACL preserved");
                let (after_acl, _) = read_fd_posix_acls(dir_fd.as_raw_fd(), true).unwrap();
                assert_eq!(after_acl.unwrap().mask, Some(0o5));

                // Child evidence file inherits masked named writer without widening mask.
                let child_ev = acl_dir.join("active-00000000000000000001.jsonl");
                let _f = open_evidence_file_append(&child_ev, true, access).unwrap();
                let child_fd = OpenOptions::new().read(true).open(&child_ev).unwrap();
                let (child_acl, _) = read_fd_posix_acls(child_fd.as_raw_fd(), false).unwrap();
                assert_eq!(child_acl.unwrap().mask, Some(0o4));

                // Private owner.lock inside ACL-inheriting dir stays masked to effective `---`.
                let lock_path = acl_dir.join("owner.lock");
                let lock = open_private_file_rw(&lock_path, true).expect("private lock under ACL");
                let (lock_acl, _) = read_fd_posix_acls(lock.as_raw_fd(), false).unwrap();
                if let Some(la) = lock_acl {
                    assert_eq!(la.mask, Some(0o0));
                }

                // Narrow mask (`r--`) on dir must fail closed and NEVER widen the mask to `r-x`.
                let narrow_dir = base.join("acl-narrow");
                fs::create_dir(&narrow_dir).unwrap();
                let nfd = OpenOptions::new().read(true).open(&narrow_dir).unwrap();
                let narrow_acl = PosixAcl {
                    mask: Some(0o4),
                    ..compat_acl.clone()
                };
                let raw_narrow = encode_linux_posix_acl(&narrow_acl);
                assert_eq!(
                    unsafe {
                        libc::fsetxattr(
                            nfd.as_raw_fd(),
                            c"system.posix_acl_access".as_ptr(),
                            raw_narrow.as_ptr().cast::<libc::c_void>(),
                            raw_narrow.len(),
                            0,
                        )
                    },
                    0
                );
                assert!(ensure_dir_with_access(&narrow_dir, access).is_err());
                let (still_narrow, _) = read_fd_posix_acls(nfd.as_raw_fd(), true).unwrap();
                assert_eq!(
                    still_narrow.unwrap().mask,
                    Some(0o4),
                    "mask must NEVER be widened on failure"
                );
            }
        }

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn atomic_replace_preserves_compatible_per_file_acl_and_rejects_broadening() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;

        let gid = unsafe { libc::getegid() };
        let access = EvidenceAccess::ReaderGroup(gid);
        let base = std::env::temp_dir().join(format!(
            "vela-fs-acl-replace-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        // 1. Directory with NO default ACL; target has a compatible per-file ACL with masked
        //    named writer (`u:65534:rw-`, `m::r--`). Atomic replacement MUST preserve that exact
        //    ACL and mask instead of stripping or widening it (#6).
        let dir_no_def = base.join("no-default");
        ensure_dir_with_access(&dir_no_def, access).unwrap();
        let target = dir_no_def.join("policy.json");
        atomic_write_evidence(&target, b"{\"v\":1}\n", access).unwrap();
        let file_acl = PosixAcl {
            user_obj: 0o6,
            group_obj: 0o4,
            other: 0o0,
            mask: Some(0o4),
            named_users: vec![(65534, 0o6)],
            named_groups: vec![],
        };
        let tfd = OpenOptions::new().read(true).open(&target).unwrap();
        let raw_acl = encode_linux_posix_acl(&file_acl);
        let rc = unsafe {
            libc::fsetxattr(
                tfd.as_raw_fd(),
                c"system.posix_acl_access".as_ptr(),
                raw_acl.as_ptr().cast::<libc::c_void>(),
                raw_acl.len(),
                0,
            )
        };
        drop(tfd);
        if rc == 0 {
            atomic_write_evidence(&target, b"{\"v\":2}\n", access)
                .expect("atomic replacement preserves compatible per-file ACL");
            assert_eq!(fs::read(&target).unwrap(), b"{\"v\":2}\n");
            let post_fd = OpenOptions::new().read(true).open(&target).unwrap();
            let (post_acl, _) = read_fd_posix_acls(post_fd.as_raw_fd(), false).unwrap();
            assert_eq!(
                post_acl.as_ref(),
                Some(&file_acl),
                "per-file ACL and mask must be preserved identically across atomic replacement"
            );

            // 2. Existing non-ACL file inside a directory that gains a broadening default ACL
            //    (effective named reader `u:65534:r--`) must fail closed on replacement (#6).
            let dir_broad = base.join("broad-default");
            ensure_dir_with_access(&dir_broad, access).unwrap();
            let plain_target = dir_broad.join("pruned.json");
            atomic_write_evidence(&plain_target, b"{\"ts\":1}\n", access).unwrap();
            let dfd = OpenOptions::new().read(true).open(&dir_broad).unwrap();
            let broad_def = PosixAcl {
                user_obj: 0o7,
                group_obj: 0o5,
                other: 0o0,
                mask: Some(0o5),
                named_users: vec![(65534, 0o4)],
                named_groups: vec![],
            };
            let raw_broad = encode_linux_posix_acl(&broad_def);
            assert_eq!(
                unsafe {
                    libc::fsetxattr(
                        dfd.as_raw_fd(),
                        c"system.posix_acl_default".as_ptr(),
                        raw_broad.as_ptr().cast::<libc::c_void>(),
                        raw_broad.len(),
                        0,
                    )
                },
                0
            );
            assert!(
                atomic_write_evidence(&plain_target, b"{\"ts\":2}\n", access).is_err(),
                "replacement must reject broadening default ACL inheritance"
            );
            assert_eq!(fs::read(&plain_target).unwrap(), b"{\"ts\":1}\n");

            // 3. Existing ACL-bearing file inside a directory with a DIFFERENT default ACL
            //    must also fail closed on conflicting inheritance (#6).
            let conflict_target = dir_broad.join("conflict.json");
            let cfd = create_evidence_file_excl(&conflict_target, access).unwrap();
            let diff_acl = PosixAcl {
                user_obj: 0o6,
                group_obj: 0o4,
                other: 0o0,
                mask: Some(0o4),
                named_users: vec![(65533, 0o6)],
                named_groups: vec![],
            };
            let raw_diff = encode_linux_posix_acl(&diff_acl);
            assert_eq!(
                unsafe {
                    libc::fsetxattr(
                        cfd.as_raw_fd(),
                        c"system.posix_acl_access".as_ptr(),
                        raw_diff.as_ptr().cast::<libc::c_void>(),
                        raw_diff.len(),
                        0,
                    )
                },
                0
            );
            drop(cfd);
            assert!(
                atomic_write_evidence(&conflict_target, b"new\n", access).is_err(),
                "replacement must reject conflicting inherited ACL"
            );
        }

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reader_group_audit_and_open_reject_existing_private_0700_0600_trees() {
        use std::os::unix::fs::PermissionsExt;

        let gid = unsafe { libc::getegid() };
        let access = EvidenceAccess::ReaderGroup(gid);
        let base = std::env::temp_dir().join(format!(
            "vela-fs-private-tree-reject-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        // Pre-existing private 0700 data_dir + 0600 dormant stream evidence file.
        let data_dir = base.join("data");
        let stream_dir = data_dir.join("logs/dormant");
        ensure_private_dir(&stream_dir).unwrap();
        let active = stream_dir.join("active-00000000000000000001.jsonl");
        atomic_write_private(&active, b"{\"msg\":\"old\"}\n").unwrap();

        // Audit, ensure_dir, and open_evidence_file_rw must all fail closed on 0700/0600 (#9).
        assert!(audit_existing_tree_read_only(&data_dir, access).is_err());
        assert!(ensure_dir_with_access(&data_dir, access).is_err());
        assert!(open_evidence_file_rw(&active, false, access).is_err());

        // Provisioning dirs to 0750 while leaving the dormant evidence file at 0600 still fails.
        for d in [&data_dir, &data_dir.join("logs"), &stream_dir] {
            fs::set_permissions(d, fs::Permissions::from_mode(0o750)).unwrap();
        }
        assert!(
            audit_existing_tree_read_only(&data_dir, access).is_err(),
            "dormant 0600 evidence file must fail reader_group audit"
        );

        // Once offline provisioning sets the dormant evidence file to 0640, audit passes.
        fs::set_permissions(&active, fs::Permissions::from_mode(0o640)).unwrap();
        audit_existing_tree_read_only(&data_dir, access)
            .expect("provisioned 0750/0640 tree passes reader_group audit");

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn delegated_access_fails_closed_when_native_acl_verification_unavailable() {
        // Simulates non-Linux Unix platforms where native ACL verification is unimplemented (#10).
        let err = enforce_acl_verification_support(false, EvidenceAccess::ReaderGroup(1000))
            .expect_err("delegated access must fail closed without native ACL verification");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        enforce_acl_verification_support(false, EvidenceAccess::Private)
            .expect("private mode remains allowed");
        enforce_acl_verification_support(true, EvidenceAccess::ReaderGroup(1000))
            .expect("delegated access allowed when native ACL verification is supported");
    }

    #[cfg(unix)]
    #[test]
    fn pinned_publish_rejects_intermediate_symlink_and_swapped_temp_inode() {
        use std::os::unix::fs::PermissionsExt;

        let base = std::env::temp_dir().join(format!(
            "vela-fs-pinned-publish-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        let real_dir = base.join("real");
        ensure_private_dir(&real_dir).unwrap();
        let sym_parent = base.join("sym-parent");
        std::os::unix::fs::symlink(&real_dir, &sym_parent).unwrap();

        // 1. Intermediate symlink in parent component must be rejected by component-by-component
        //    O_NOFOLLOW walk (#11).
        let via_sym = sym_parent.join("policy.json");
        assert!(atomic_write_private(&via_sym, b"bad").is_err());
        assert!(write_new_evidence_excl(&via_sym, b"bad", EvidenceAccess::Private).is_err());
        assert!(!real_dir.join("policy.json").exists());

        // 2. Swapping the temp file inode before publication must be detected via (dev, ino)
        //    and rejected without replacing target (#11).
        let target = real_dir.join("seg-00000000000000000001.jsonl.zst");
        atomic_write_private(&target, b"original").unwrap();
        let mut pinned =
            create_pinned_evidence_temp_file(&target, EvidenceAccess::Private).unwrap();
        pinned.file_mut().unwrap().write_all(b"legit").unwrap();
        let tmp_path = pinned.path.clone();
        // Replace the temp filename with a different inode at the same path.
        fs::remove_file(&tmp_path).unwrap();
        fs::write(&tmp_path, b"rogue-swap").unwrap();
        assert!(
            pinned.sync_and_publish(&target).is_err(),
            "swapped temp inode must fail closed before renameat"
        );
        assert_eq!(fs::read(&target).unwrap(), b"original");

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn path_overlaps_tree_resolves_symlinks_before_parent_dir_and_fails_closed() {
        use std::os::unix::fs::PermissionsExt;

        let base = std::env::temp_dir().join(format!(
            "vela-fs-overlap-symlink-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        let data_dir = base.join("data");
        let data_sub = data_dir.join("sub");
        let cfg_dir = base.join("config");
        fs::create_dir_all(&data_sub).unwrap();
        fs::create_dir_all(&cfg_dir).unwrap();
        let secret_real = data_dir.join("secret");
        fs::write(&secret_real, b"k\n").unwrap();
        let link = cfg_dir.join("link");
        std::os::unix::fs::symlink(&data_sub, &link).unwrap();

        // `/base/config/link/../secret` truly resolves to `/base/data/secret` (INSIDE data_dir),
        // even though lexical normalization would collapse `link/..` to `/base/config/secret` (#2/#8).
        let tricky = link.join("..").join("secret");
        assert!(
            path_overlaps_tree(&tricky, &data_dir).unwrap(),
            "symlink followed by `..` into data_dir must be detected as overlapping"
        );

        // Truly outside path returns Ok(false).
        let outside = cfg_dir.join("real.secret");
        fs::write(&outside, b"k\n").unwrap();
        assert!(!path_overlaps_tree(&outside, &data_dir).unwrap());

        // `..` after a non-existent component cannot be verified and must fail closed (`Err`) (#2/#8).
        let unverifiable = cfg_dir.join("missing").join("..").join("secret");
        assert!(
            path_overlaps_tree(&unverifiable, &data_dir).is_err(),
            "unverifiable `..` after non-existent component must fail closed"
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pinned_temp_file_sync_and_publish_rejects_broadening_acl_on_plain_target() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::io::AsRawFd;

        let gid = unsafe { libc::getegid() };
        let access = EvidenceAccess::ReaderGroup(gid);
        let base = std::env::temp_dir().join(format!(
            "vela-fs-pinned-broad-acl-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();

        let dir = base.join("stream");
        ensure_dir_with_access(&dir, access).unwrap();
        let target = dir.join("seg-00000000000000000001.jsonl.zst");
        atomic_write_evidence(&target, b"original-plain", access).unwrap();

        // Later add a broadening default ACL (`u:65534:r--`) on `dir`, then publish via
        // `PinnedTempFile`: `sync_and_publish` MUST run `reconcile_replacement_temp_acl` even
        // when existing `target` had no extended ACL, and reject the broadening replacement (#5/#6).
        let dfd = OpenOptions::new().read(true).open(&dir).unwrap();
        let broad_def = PosixAcl {
            user_obj: 0o7,
            group_obj: 0o5,
            other: 0o0,
            mask: Some(0o5),
            named_users: vec![(65534, 0o4)],
            named_groups: vec![],
        };
        let raw_broad = encode_linux_posix_acl(&broad_def);
        let rc = unsafe {
            libc::fsetxattr(
                dfd.as_raw_fd(),
                c"system.posix_acl_default".as_ptr(),
                raw_broad.as_ptr().cast::<libc::c_void>(),
                raw_broad.len(),
                0,
            )
        };
        drop(dfd);
        if rc == 0 {
            // Creating `PinnedTempFile` for `target` MUST reconcile ACLs and fail closed BEFORE
            // any payload bytes can be written to an exposed temp inode (#2 / #6).
            assert!(
                create_pinned_evidence_temp_file(&target, access).is_err(),
                "create_pinned_evidence_temp_file must reject broadening ACL before any bytes are written"
            );
            let leftover_tmps: Vec<_> = fs::read_dir(&dir)
                .unwrap()
                .filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
                .collect();
            assert!(
                leftover_tmps.is_empty(),
                "rejected temp inode must be unlinked immediately with zero bytes written"
            );
            assert_eq!(fs::read(&target).unwrap(), b"original-plain");
        }

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn non_linux_unix_refuses_delegated_reader_group_with_unsupported() {
        let base = std::env::temp_dir().join(format!(
            "vela-fs-nonlinux-refuse-{}-{}",
            std::process::id(),
            temp_nonce()
        ));
        let _ = fs::remove_dir_all(&base);
        // Private mode continues working on all Unix targets.
        ensure_private_dir(&base.join("priv")).expect("private dir works on non-Linux Unix");
        // Delegated group access must fail closed with Unsupported (#8/#10).
        let gid = unsafe { libc::getegid() };
        let err = ensure_dir_with_access(&base.join("delegated"), EvidenceAccess::ReaderGroup(gid))
            .expect_err("non-Linux Unix must reject delegated ReaderGroup");
        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
        let _ = fs::remove_dir_all(&base);
    }
}
