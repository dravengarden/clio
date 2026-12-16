//! Closed, process-local self-observability. Persistence is never on the ingest thread.
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

#[derive(Clone, Copy, Debug)]
pub enum Event {
    Ingest(u64),
    Drop(u64),
    QueryMicros(u64),
    Spool(u64),
    Relay(u64),
    Stored(u64),
    Pruned(u64),
    Health,
    Budget,
    Unknown(u32),
}
pub trait MetaSink: Sync + Send {
    fn observe(&self, event: Event);
}
#[derive(Default)]
pub struct Registry {
    counters: [AtomicU64; 10],
    latency: [AtomicU64; 17],
}
const _: () = assert!(size_of::<Registry>() <= 256 * 1024);
impl MetaSink for Registry {
    fn observe(&self, event: Event) {
        let (i, v) = match event {
            Event::Ingest(n) => (0, n),
            Event::Drop(n) => (1, n),
            Event::QueryMicros(us) => {
                self.latency[us.checked_ilog2().unwrap_or(0).min(16) as usize]
                    .fetch_add(1, Relaxed);
                (2, 1)
            }
            Event::Spool(n) => (3, n),
            Event::Relay(n) => (4, n),
            Event::Stored(n) => (5, n),
            Event::Pruned(n) => (6, n),
            Event::Health => (7, 1),
            Event::Budget => (8, 1),
            Event::Unknown(_) => (9, 1),
        };
        self.counters[i].fetch_add(v, Relaxed);
    }
}
impl Registry {
    #[must_use]
    pub fn summary(&self) -> String {
        let [
            ingest,
            dropped,
            queries,
            spooled,
            relay,
            stored,
            pruned,
            health,
            budget,
            unknown,
        ] = self.counters.each_ref().map(|c| c.load(Relaxed));
        let buckets = self.latency.each_ref().map(|c| c.load(Relaxed));
        format!(
            "ingest={ingest} dropped={dropped} queries={queries} spooled={spooled} relay={relay} stored={stored} pruned={pruned} health={health} budget={budget} unknown={unknown} latency_us_log2={buckets:?}"
        )
    }
}
static SINK: OnceLock<&'static dyn MetaSink> = OnceLock::new();
/// Register a process sink before enabling built-in telemetry.
#[must_use]
pub fn install(sink: &'static dyn MetaSink) -> bool {
    SINK.set(sink).is_ok()
}
#[must_use]
pub fn enabled() -> bool {
    SINK.get().is_some()
}
pub fn emit(event: Event) {
    if let Some(reg) = SINK.get() {
        reg.observe(event);
    }
}
pub fn enable() -> &'static Registry {
    static DEFAULT: OnceLock<Registry> = OnceLock::new();
    let registry = DEFAULT.get_or_init(Registry::default);
    let _ = install(registry);
    registry
}
#[derive(Debug, Clone, Copy)]
pub enum Role {
    Serve,
    Pull,
    Ship,
}
impl Role {
    fn directory(self, root: &Path) -> PathBuf {
        root.join(match self {
            Self::Serve => "serve-meta",
            Self::Pull => "pull-meta",
            Self::Ship => "ship-meta",
        })
    }
}
pub const CAP: u64 = 64 * 1024;
struct Snapshot {
    dir: PathBuf,
    cap: u64,
    _lock: fs::File,
}
impl Snapshot {
    fn open(root: &Path, role: Role, cap: u64) -> io::Result<Self> {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
        let dir = role.directory(root);
        if !dir.try_exists()? {
            fs::DirBuilder::new().mode(0o700).create(&dir)?;
        }
        let m = dir.symlink_metadata()?;
        if !m.is_dir() || m.mode() & 0o077 != 0 {
            return Err(io::Error::other("private meta directory required"));
        }
        let lock = fs::File::open(&dir)?;
        lock.try_lock()?;
        let probe = dir.join("snapshot.tmp");
        if probe.try_exists()? {
            fs::remove_file(&probe)?;
        }
        let f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&probe)?;
        fs::remove_file(probe)?;
        if f.metadata()?.uid() != m.uid() {
            return Err(io::Error::other("foreign meta directory"));
        }
        Ok(Self {
            dir,
            cap,
            _lock: lock,
        })
    }
    fn write(&self, reg: &Registry) -> io::Result<()> {
        use std::os::unix::fs::OpenOptionsExt;
        let data = reg.summary();
        let mut used = data.len() as u64;
        for file in fs::read_dir(&self.dir)? {
            let file = file?;
            if !file.file_type()?.is_file() {
                return Err(io::Error::other("invalid meta directory"));
            }
            used = used.saturating_add(file.metadata()?.len());
        }
        if used > self.cap {
            return Err(io::Error::other("meta budget exhausted"));
        }
        let path = self.dir.join("snapshot.tmp");
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        file.write_all(data.as_bytes())?;
        file.sync_data()?;
        fs::rename(path, self.dir.join("snapshot"))
    }
}
/// Each role has an independent locked directory under its private state root.
pub fn start(root: &Path, role: Role, excluded: &[&Path]) -> io::Result<()> {
    let root = root.canonicalize()?;
    let dir = role.directory(&root);
    for path in excluded {
        let path = if path.exists() {
            path.canonicalize()?
        } else {
            std::path::absolute(path)?
        };
        if dir.starts_with(&path) || path.starts_with(&dir) {
            return Err(io::Error::other("meta overlaps telemetry"));
        }
    }
    let snapshot = Snapshot::open(&root, role, CAP)?;
    let reg = enable();
    reg.observe(Event::Health);
    snapshot.write(reg)?;
    std::thread::Builder::new()
        .name("vela-meta".into())
        .spawn(move || {
            loop {
                std::thread::sleep(Duration::from_secs(30));
                if snapshot.write(reg).is_err() {
                    reg.observe(Event::Budget);
                }
            }
        })?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_private_snapshots() {
        let root = std::env::temp_dir().join(format!("meta-{}", std::process::id()));
        fs::create_dir_all(&root).unwrap();
        let reg = Registry::default();
        for i in 0..1000 {
            reg.observe(Event::Unknown(i));
            reg.observe(Event::QueryMicros(u64::MAX));
        }
        assert!(reg.summary().contains("unknown=1000"));
        for role in [Role::Pull, Role::Serve, Role::Ship] {
            let snap = Snapshot::open(&root, role, 1024).unwrap();
            snap.write(&reg).unwrap();
            fs::write(snap.dir.join("other"), [0; 800]).unwrap();
            assert!(snap.write(&reg).is_err());
        }
        assert!(start(&root, Role::Ship, &[&root]).is_err());
        let dir = Role::Serve.directory(&root);
        assert!(start(&root, Role::Serve, &[&dir]).is_err());
        assert!(start(&root, Role::Serve, &[&dir.join("streams")]).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
