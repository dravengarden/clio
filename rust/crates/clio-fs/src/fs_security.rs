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

/// Ensure `path` exists as a real (non-symlink) directory owned by the current
/// effective UID with mode `0700` on Unix, using descriptor-based `O_NOFOLLOW`
/// + `O_DIRECTORY` checks to prevent symlink races.
pub fn ensure_private_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // Check existing target without following symlinks first.
        // Walk component-by-component from a pinned root (`/` or `.`) using `openat` + `mkdirat`
        // with `O_NOFOLLOW | O_DIRECTORY | O_CLOEXEC`, syncing the parent fd on creation (including
        // the first component of a relative path like `"state"` via `.`) and tightening permissions
        // directly on the resulting descriptor so intermediate symlinks/renames cannot redirect
        // directory creation or chmod outside the target tree (R15#7, R16#11, R16#22).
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
        let mut parent_for_final_sync: Option<fs::File> = None;
        let mut created_any = false;
        let mut saw_component = false;

        for comp in path.components() {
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
                    let name_c = CString::new(name.as_bytes()).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in path component")
                    })?;
                    let mut next_raw = unsafe {
                        libc::openat(
                            cur_fd.as_raw_fd(),
                            name_c.as_ptr(),
                            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                        )
                    };
                    if next_raw < 0 {
                        let open_err = io::Error::last_os_error();
                        match open_err.raw_os_error() {
                            Some(libc::ENOENT) => {
                                let mk_rc = unsafe {
                                    libc::mkdirat(cur_fd.as_raw_fd(), name_c.as_ptr(), 0o700)
                                };
                                if mk_rc != 0 {
                                    let mk_err = io::Error::last_os_error();
                                    if mk_err.raw_os_error() != Some(libc::EEXIST) {
                                        return Err(mk_err);
                                    }
                                }
                                // Sync parent fd on BOTH fresh creation and AlreadyExists retry (R16#11).
                                cur_fd.sync_all()?;
                                created_any = true;
                                next_raw = unsafe {
                                    libc::openat(
                                        cur_fd.as_raw_fd(),
                                        name_c.as_ptr(),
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
                                        "refusing symlinked path component `{}` in `{}`",
                                        Path::new(name).display(),
                                        path.display()
                                    ),
                                ));
                            }
                            Some(libc::ENOTDIR) => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    format!(
                                        "path component `{}` in `{}` exists and is not a directory",
                                        Path::new(name).display(),
                                        path.display()
                                    ),
                                ));
                            }
                            _ => return Err(open_err),
                        }
                    }
                    let next_fd = unsafe { fs::File::from_raw_fd(next_raw) };
                    parent_for_final_sync = Some(cur_fd);
                    cur_fd = next_fd;
                }
            }
        }
        // Descriptor-based verification & permission tightening strictly on the walked `cur_fd` (R16#22).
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
        if saw_component
            && !created_any
            && let Some(parent_fd) = parent_for_final_sync.as_ref()
        {
            // Complete parent barrier on first initialization / AlreadyExists retry (R16#11).
            let _ = parent_fd.sync_all();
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
            if fs::symlink_metadata(path).is_ok() {
                let _ = fs::remove_file(&tmp_path);
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("file `{}` already exists", path.display()),
                ));
            }
            if let Err(ren_err) = fs::rename(&tmp_path, path) {
                let _ = fs::remove_file(&tmp_path);
                return Err(ren_err);
            }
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

pub fn write_new_private_excl(path: &Path, bytes: &[u8]) -> io::Result<()> {
    match write_new_private_excl_checked(path, bytes)? {
        AtomicWriteOutcome::Synced => Ok(()),
        AtomicWriteOutcome::PublishedUnsynced(err) => Err(err),
    }
}
