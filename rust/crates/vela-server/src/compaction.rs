//! Compaction of the metric store of a configuration whose server does not run.
use crate::{VelaConfig, parse_byte_size, store_manager};
use std::{fs, path::Path};
use vela_fs::{EvidenceAccess, fs_security, now_epoch_ms, raw};

/// Merge all sealed metric blocks of the store that `cfg` describes. `target`
/// is its data directory, or the directory of the metrics within.
pub fn force_compact(cfg: &VelaConfig, target: &Path) -> Result<raw::Compaction, String> {
    let data_dir = &cfg.storage.data_dir;
    let root = data_dir.join(raw::ROOT);
    let real = |path: &Path| {
        fs::canonicalize(path).map_err(|e| format!("resolve `{}`: {e}", path.display()))
    };
    let target_is = real(target)?;
    if target_is != real(data_dir)? && target_is != real(&root)? {
        return Err(format!(
            "`{}` is not the store `{}` of this configuration",
            target.display(),
            data_dir.display()
        ));
    }
    let is_store = fs::symlink_metadata(&root).is_ok_and(|m| m.is_dir())
        && fs::symlink_metadata(root.join("CURRENT")).is_ok_and(|m| m.is_file());
    if !is_store {
        return Err(format!(
            "`{}` has no metrics to compact",
            data_dir.display()
        ));
    }
    let access = cfg.resolve_evidence_access()?;
    if matches!(access, EvidenceAccess::ReaderGroup(_)) {
        fs_security::audit_existing_tree_read_only(data_dir, access)
            .map_err(|e| format!("audit existing storage tree `{}`: {e}", data_dir.display()))?;
    }
    // A server holds both locks. The writer takes the second one.
    let metrics = data_dir.join("metrics");
    let _owner = if fs::symlink_metadata(&metrics).is_ok() {
        let path = metrics.join("owner.lock");
        let lock = fs_security::open_private_file_rw(&path, true)
            .map_err(|e| format!("open metrics lock `{}`: {e}", path.display()))?;
        lock.try_lock().map_err(|e| {
            format!(
                "metrics store `{}` is owned by another vela process: {e}",
                metrics.display()
            )
        })?;
        Some(lock)
    } else {
        None
    };
    let global =
        store_manager::write_admission_cap(parse_byte_size(&cfg.storage.global_max_bytes)?);
    let metric = parse_byte_size(&cfg.signals.metrics.max_bytes)?;
    let size = |path: &Path| {
        store_manager::dir_bytes_or_absent(path)
            .map_err(|e| format!("measure `{}`: {e}", path.display()))
    };
    let other = size(data_dir)?.saturating_sub(size(&root)?);
    let cap = metric
        .saturating_sub(size(&metrics)?)
        .min(global.saturating_sub(other));
    let now_ns = now_epoch_ms().saturating_mul(1_000_000);
    let mut writer = raw::Writer::open_with_budget(
        data_dir,
        access,
        cfg.signals.metrics.raw.clone(),
        now_ns,
        Some(cap),
    )
    .map_err(|e| format!("open raw metrics: {e}"))?;
    writer
        .force_compact(raw::Budget {
            peak: cap,
            cap,
            max_services: cfg.storage.max_streams,
            now_ns,
            cutoff_ns: 0,
        })
        .map_err(|e| format!("compact raw metrics: {e}"))
}
