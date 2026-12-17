//! Read-only discovery for standalone streams and service collections.
use crate::{FsError, fs_security};
use std::{io, path::Path};
use vela_compute::Pacer;

pub fn check_log_root(root: &Path) -> io::Result<()> {
    let mut prefix = std::path::PathBuf::new();
    for component in fs_security::normalize_macos_os_prefix(root).components() {
        prefix.push(component);
        if !prefix.symlink_metadata()?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("not a directory or symlink refused: {}", prefix.display()),
            ));
        }
    }
    root.read_dir().map(drop)
}

fn stream_marker(dir: &Path, pace: Option<&Pacer>) -> io::Result<bool> {
    for entry in dir.read_dir()? {
        if pace.is_some_and(Pacer::expired) {
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if (name == "policy.json"
            || name.starts_with("active") && name.ends_with(".jsonl")
            || name.starts_with("seg-") && name.ends_with(".jsonl.zst"))
            && !entry.file_type()?.is_dir()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The first stream inside `dir`, when `dir` is not a stream itself. A command
/// for one stream would report an empty one there.
pub fn stream_inside(dir: &Path) -> io::Result<Option<std::path::PathBuf>> {
    if stream_marker(dir, None)? {
        return Ok(None);
    }
    let mut streams = Vec::new();
    for parent in [dir.to_path_buf(), dir.join("logs")] {
        let Ok(entries) = parent.read_dir() else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir())
                && stream_marker(&path, None).unwrap_or(false)
            {
                streams.push(path);
            }
        }
    }
    Ok(streams.into_iter().min())
}

/// Visit streams in directory-name order. A failure opening the input itself
/// is fatal. Once a collection is open, preserve evidence from healthy peers.
pub fn visit_log_streams(
    root: &Path,
    pace: Option<&Pacer>,
    mut visit: impl FnMut(&Path) -> Result<Vec<String>, FsError>,
) -> Result<Vec<String>, FsError> {
    check_log_root(root)?;
    if stream_marker(root, pace)? {
        return visit(root);
    }
    let logs = root.join("logs");
    // A service can itself be named "logs".
    let nested = match logs.symlink_metadata() {
        Ok(meta) if meta.is_dir() => {
            root.file_name().is_none_or(|n| n != "logs")
                || matches!(stream_marker(&logs, pace), Ok(false))
        }
        Ok(_) => false,
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    let base = if nested { logs.as_path() } else { root };
    let collection = nested || base.file_name().is_some_and(|n| n == "logs");
    let mut paths = Vec::new();
    let mut skipped = 0;
    let mut bytes = 0usize;
    let mut issues = vec![];
    for entry in base.read_dir()? {
        if pace.is_some_and(Pacer::expired) {
            break;
        }
        let Ok(entry) = entry else {
            skipped += 1;
            continue;
        };
        match entry.file_type() {
            Ok(ft) if ft.is_dir() => {
                let path = entry.path();
                if !collection {
                    match stream_marker(&path, pace) {
                        Ok(false) => continue,
                        Err(_) => {
                            skipped += 1;
                            continue;
                        }
                        Ok(true) => {}
                    }
                }
                bytes = bytes.saturating_add(path.as_os_str().len() + 128);
                if pace.is_some_and(|p| bytes > p.limits.max_memory_bytes / 8) {
                    issues.push("stream discovery memory limit reached".into());
                    break;
                }
                paths.push(path);
            }
            Ok(ft) if !ft.is_symlink() => {}
            _ => skipped += 1,
        }
    }
    if skipped > 0 {
        issues.push(format!(
            "{skipped} unreadable or symlinked log entries skipped"
        ));
    }
    if !collection && paths.is_empty() && issues.is_empty() {
        // Preserve legacy layouts and diagnostics for orphaned files.
        return visit(root);
    }
    paths.sort_unstable();
    for path in paths {
        if pace.is_some_and(|p| !p.batch(0)) {
            break;
        }
        if !fs_security::readable_replay_dir(&path) {
            issues.push(format!("{}: unreadable stream or symlink", path.display()));
            continue;
        }
        match visit(&path) {
            Ok(gaps) => issues.extend(gaps.into_iter().map(|g| format!("{}: {g}", path.display()))),
            Err(e) => issues.push(format!("{}: {e}", path.display())),
        }
    }
    Ok(issues)
}
