//! Canonical store identity: `<data_dir>/node-id`.
//!
//! Every origin, partition and continuation cursor names the store by this
//! identity, so it must not change across restarts, target aliases, or
//! compaction. Owners (`vela serve`, `vela maintain`) persist it on open;
//! readers resolve it lock-free and never write.
use crate::fs_security::{
    EvidenceAccess, create_evidence_temp_file, read_regular_file_bounded, sync_dir,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Error, Result, Write},
    path::Path,
    time::UNIX_EPOCH,
};

/// File name of the persisted identity inside a data directory.
pub const NODE_ID_FILE: &str = "node-id";
const MAX_NODE_ID_BYTES: usize = 512;

/// The identity of the store at `data_dir`, without writing anything.
///
/// An uninitialized store stays readable on read-only mounts: its identity is
/// derived from the canonical path and creation time, exactly as the first
/// owner later persists it, so references taken before the owner ran remain
/// valid afterwards.
pub fn resolve(data_dir: &Path) -> Result<String> {
    let path = data_dir.join(NODE_ID_FILE);
    if !path.try_exists()? {
        return derive(data_dir);
    }
    let id = String::from_utf8(read_regular_file_bounded(&path, MAX_NODE_ID_BYTES)?)
        .map_err(Error::other)?;
    let id = id.trim();
    if id.is_empty() {
        return Err(Error::other("empty node id"));
    }
    Ok(id.into())
}

/// Persist the identity of the store at `data_dir` if it is not yet persisted,
/// applying `access` atomically on creation, and return it. Only a store owner
/// calls this.
pub fn initialize(data_dir: &Path, access: EvidenceAccess) -> Result<String> {
    let path = data_dir.join(NODE_ID_FILE);
    if path.try_exists()? {
        return resolve(data_dir);
    }
    let id = derive(data_dir)?;
    let (tmp, mut file) = create_evidence_temp_file(data_dir, "node", access)?;
    file.write_all(id.as_bytes())?;
    file.sync_all()?;
    // A concurrent owner may win the link; both wrote the same derivation.
    let linked = fs::hard_link(&tmp, &path);
    fs::remove_file(tmp)?;
    if !path.exists() {
        linked?;
    }
    sync_dir(data_dir)?;
    resolve(data_dir)
}

fn derive(data_dir: &Path) -> Result<String> {
    let canonical = data_dir.canonicalize()?;
    let created = data_dir.metadata()?.created().unwrap_or(UNIX_EPOCH);
    let bytes = serde_json::to_vec(&(canonical.as_os_str().as_encoded_bytes(), created))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_is_stable_across_initialization_aliases_and_reopen() {
        let root = std::env::temp_dir().join(format!("vela-node-id-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("data")).unwrap();
        let dir = root.join("data");
        let derived = resolve(&dir).unwrap();
        assert!(!dir.join(NODE_ID_FILE).exists(), "readers never write");
        assert_eq!(initialize(&dir, EvidenceAccess::Private).unwrap(), derived);
        assert_eq!(initialize(&dir, EvidenceAccess::Private).unwrap(), derived);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.join(NODE_ID_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
            let alias = root.join("alias");
            std::os::unix::fs::symlink(&dir, &alias).unwrap();
            assert_eq!(resolve(&alias).unwrap(), derived);
        }
        fs::write(dir.join(NODE_ID_FILE), "  \n").unwrap();
        assert!(resolve(&dir).is_err());
        let _ = fs::remove_dir_all(&root);
    }

    #[cfg(unix)]
    #[test]
    fn initialize_applies_reader_group_access_atomically() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let egid = unsafe { libc::getegid() };
        let root = std::env::temp_dir().join(format!("vela-node-id-group-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let access = EvidenceAccess::ReaderGroup(egid);
        let id = initialize(&root, access).unwrap();
        assert!(!id.is_empty());
        let meta = fs::metadata(root.join(NODE_ID_FILE)).unwrap();
        assert_eq!(meta.gid(), egid);
        assert_eq!(meta.permissions().mode() & 0o777, 0o640);
        let _ = fs::remove_dir_all(&root);
    }
}
