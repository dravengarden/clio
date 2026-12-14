//! Descriptor-based filesystem privacy, ownership, and atomic-write helpers.
//!
//! Shared across `clio-fs` (`StreamCore`, retention, metrics) and `clio-server`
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

/// Read-only validator shared between `clio config check` and runtime startup.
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
                            Some(libc::ENOENT) => return Ok((cur_path, false)),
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
                    if is_last && require_private_leaf {
                        let meta = next_fd.metadata()?;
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
                        if (meta.mode() & 0o022) != 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::PermissionDenied,
                                format!(
                                    "directory `{}` has unsafe group/world-writable mode {:o}",
                                    path.display(),
                                    meta.mode() & 0o777
                                ),
                            ));
                        }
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
        let _ = require_private_leaf;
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

/// Ensure `path` exists as a private `0700` directory owned by the current effective UID.
/// Walks every component with `openat(O_NOFOLLOW)` + `mkdirat`, validates trusted ownership and
/// non-group/world-writable permissions on the entire ancestor chain (R17#10), and propagates
/// every ancestor directory sync barrier on creation and retries (R16#11, R16#22, R17#5).
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    let path = normalize_macos_os_prefix(path);
    let path = path.as_ref();
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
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
                        format!(
                            "refusing `..` traversal in private directory `{}`",
                            path.display()
                        ),
                    ));
                }
                Component::Normal(name) => {
                    saw_component = true;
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
                                    libc::mkdirat(cur_fd.as_raw_fd(), cname.as_ptr(), 0o700)
                                };
                                if mk < 0 {
                                    let mk_err = io::Error::last_os_error();
                                    if mk_err.raw_os_error() != Some(libc::EEXIST) {
                                        return Err(mk_err);
                                    }
                                } else {
                                    created_any = true;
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
                                        "refusing symlink component in private directory `{}`",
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
                    if !is_last {
                        verify_ancestor_dir_fd(&next_fd, path, euid)?;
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
        let meta = cur_fd.metadata()?;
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
        if (meta.mode() & 0o777) != 0o700 {
            cur_fd.set_permissions(fs::Permissions::from_mode(0o700))?;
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
        Ok(())
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(path)
    }
}

/// Verify an already-opened file descriptor is a regular file owned by the
/// current effective UID and tighten permissions to `0600` if wider on Unix.
pub fn verify_private_file_fd(file: &File, path: &Path, enforce_mode: bool) -> io::Result<()> {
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
        if (meta.mode() & 0o077) != 0 {
            if enforce_mode {
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "file `{}` has overly permissive mode {:o}",
                        path.display(),
                        meta.mode() & 0o777
                    ),
                ));
            }
        }
    }
    #[cfg(not(unix))]
    let _ = enforce_mode;
    Ok(())
}

/// Open (or create) a private `0600` read/write file without following symlinks.
pub fn open_private_file_rw(path: &Path, create: bool) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(create).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    verify_private_file_fd(&file, path, true)?;
    Ok(file)
}

/// Exclusively create a new private `0600` read/write file without overwriting or truncating
/// any existing file (R17#22).
pub fn open_private_file_rw_excl(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    verify_private_file_fd(&file, path, true)?;
    Ok(file)
}

/// Open (or exclusively create) a private `0600` append-only file without following symlinks.
pub fn open_private_file_append(path: &Path, create_new: bool) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.append(true);
    if create_new {
        opts.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    verify_private_file_fd(&file, path, true)?;
    Ok(file)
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

/// Exclusively create a new private `0600` file (`O_CREAT | O_EXCL | O_NOFOLLOW`).
pub fn create_private_file_excl(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path)?;
    verify_private_file_fd(&file, path, true)?;
    Ok(file)
}

/// Create an unpredictable, exclusive `0600` temporary file inside `dir`.
pub fn create_private_temp_file(dir: &Path, prefix: &str) -> io::Result<(PathBuf, File)> {
    for _ in 0..32 {
        let candidate = dir.join(format!(".{prefix}.{:016x}.tmp", temp_nonce()));
        match create_private_file_excl(&candidate) {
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

/// Atomically write `bytes` to `path` via an unpredictable `0600` temporary file,
/// `fsync` of the file, `rename`, and `fsync` of the parent directory.
pub fn atomic_write_private_checked(path: &Path, bytes: &[u8]) -> io::Result<AtomicWriteOutcome> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` has no parent directory", path.display()),
        )
    })?;
    let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("clio");
    let (tmp_path, mut file) = create_private_temp_file(parent, stem)?;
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

/// Atomically write `bytes` to `path`, returning `Err` if any step including `sync_dir` fails.
pub fn atomic_write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    match atomic_write_private_checked(path, bytes)? {
        AtomicWriteOutcome::Synced => Ok(()),
        AtomicWriteOutcome::PublishedUnsynced(err) => Err(err),
    }
}

/// Atomically publish a complete private file at `path` WITHOUT replacing an existing
/// file: writes and fsyncs a private temp file first, installs it via atomic no-replace
/// `hard_link` (`EEXIST` if `path` exists), unlinks the temp name, and fsyncs the parent (#18).
pub fn write_new_private_excl_checked(path: &Path, bytes: &[u8]) -> io::Result<AtomicWriteOutcome> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path `{}` has no parent directory", path.display()),
        )
    })?;
    let stem = path.file_name().and_then(|n| n.to_str()).unwrap_or("clio");
    let (tmp_path, mut file) = create_private_temp_file(parent, stem)?;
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
        Err(err) if err.kind() == io::ErrorKind::Unsupported => {
            #[cfg(target_os = "linux")]
            {
                use std::ffi::CString;
                use std::os::unix::ffi::OsStrExt;
                let tmp_c = CString::new(tmp_path.as_os_str().as_bytes())
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in temp path"))?;
                let dst_c = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "NUL in target path")
                })?;
                let rc = unsafe {
                    libc::syscall(
                        libc::SYS_renameat2,
                        libc::AT_FDCWD,
                        tmp_c.as_ptr(),
                        libc::AT_FDCWD,
                        dst_c.as_ptr(),
                        libc::RENAME_NOREPLACE,
                    )
                };
                if rc == 0 {
                    return match sync_dir(parent) {
                        Ok(()) => Ok(AtomicWriteOutcome::Synced),
                        Err(sync_err) => Ok(AtomicWriteOutcome::PublishedUnsynced(sync_err)),
                    };
                }
                let ren_err = io::Error::last_os_error();
                let _ = fs::remove_file(&tmp_path);
                Err(ren_err)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = fs::remove_file(&tmp_path);
                Err(err)
            }
        }
        Err(err) => {
            let _ = fs::remove_file(&tmp_path);
            Err(err)
        }
    }
}

pub fn write_new_private_excl(path: &Path, bytes: &[u8]) -> io::Result<()> {
    match write_new_private_excl_checked(path, bytes)? {
        AtomicWriteOutcome::Synced => Ok(()),
        AtomicWriteOutcome::PublishedUnsynced(err) => Err(err),
    }
}

/// Return `true` ONLY for exact temporary filenames created by Clio's own atomic writers
/// (`.<clio-target>.<16-hex-nonce>.tmp`, `.clio-preflight-probe-<pid>-<seq>.tmp`, or legacy
/// `seg-<digits>.jsonl.zst.tmp`), never arbitrary third-party `*.tmp` files (R16#26, R17#23).
#[must_use]
pub fn is_clio_crash_tmp_filename(name: &str) -> bool {
    if let Some(rest) = name
        .strip_prefix(".clio-preflight-probe-")
        .and_then(|s| s.strip_suffix(".tmp"))
    {
        return rest.split_once('-').is_some_and(|(a, b)| {
            !a.is_empty()
                && !b.is_empty()
                && a.bytes().all(|c| c.is_ascii_digit())
                && b.bytes().all(|c| c.is_ascii_digit())
        });
    }
    if let Some(rest) = name
        .strip_prefix("seg-")
        .and_then(|s| s.strip_suffix(".jsonl.zst.tmp"))
    {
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
    is_clio_atomic_target_stem(stem)
}

fn is_clio_atomic_target_stem(stem: &str) -> bool {
    if matches!(
        stem,
        "policy.json"
            | "pruned.json"
            | "pruned_metrics.json"
            | "job.json"
            | "metrics_loss.json"
            | "stream.halted"
    ) {
        return true;
    }
    if let Some(rest) = stem.strip_prefix("seg-").and_then(|s| {
        s.strip_suffix(".jsonl.zst")
            .or_else(|| s.strip_suffix(".idx.json"))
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
