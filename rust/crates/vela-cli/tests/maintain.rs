//! `vela maintain --force-compact` on the store of a configuration.
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use vela_core::raw::{Kind, Labels, Sample, SampleValue, Series};
use vela_fs::{EvidenceAccess, raw};

struct Temp(PathBuf);
impl Temp {
    fn new(tag: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("vela-maintain-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        vela_fs::fs_security::ensure_private_dir(&dir).unwrap();
        Self(dir)
    }
    fn data(&self) -> PathBuf {
        self.0.join("data")
    }
    fn config(&self, name: &str, data: &Path, max_bytes: &str) -> PathBuf {
        let file = self.0.join(name);
        let text = format!(
            "machine = 'node'\n[server]\nhttp_listen = '127.0.0.1:0'\n[storage]\ndata_dir = '{}'\n\
             [signals.metrics]\nenabled = true\nmax_bytes = '{max_bytes}'\n",
            data.display()
        );
        fs::write(&file, text).unwrap();
        file
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn vela(args: &[&str]) -> Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_vela"))
        .env_remove("VELA_CONFIG")
        .arg("maintain")
        .args(args)
        .output()
        .unwrap()
}
fn text(path: &Path) -> &str {
    path.to_str().unwrap()
}
fn budget(now_ns: u64) -> raw::Budget {
    raw::Budget {
        peak: 1 << 30,
        cap: 1 << 30,
        max_services: 16,
        now_ns,
        cutoff_ns: 0,
    }
}
fn open(data: &Path, now_ns: u64) -> std::io::Result<raw::Writer> {
    raw::Writer::open(
        data,
        EvidenceAccess::Private,
        raw::Limits::default(),
        now_ns,
    )
}
/// Some sealed blocks of one hour, and a tail that is not sealed.
fn store(data: &Path, now_ns: u64) {
    vela_fs::fs_security::ensure_private_dir(data).unwrap();
    let mut writer = open(data, now_ns).unwrap();
    for part in 0..4_u64 {
        let samples = (0..500_u64).map(|i| {
            let event_ns = now_ns - (3000 - part * 500 - i) * 1_000_000;
            Ok::<_, raw::Loss>(Sample {
                event_ns,
                start_ns: 1,
                received_ns: now_ns,
                explicit_time: true,
                flags: 0,
                value: SampleValue::Double((i as f64 / 7.).to_bits()),
                series: Arc::new(Series {
                    service: "api".into(),
                    name: format!("gauge_{}", i % 10).into(),
                    unit: "1".into(),
                    resource: Arc::default(),
                    resource_schema: "".into(),
                    scope: String::new(),
                    scope_version: String::new(),
                    scope_schema: String::new(),
                    scope_labels: Labels::new(),
                    labels: Labels::new(),
                    kind: Kind::Gauge,
                }),
            })
        });
        writer.append(samples, [], budget(now_ns)).unwrap();
        if part < 3 {
            writer.compact(budget(now_ns)).unwrap();
        }
    }
}
fn records(data: &Path) -> Vec<(u64, String)> {
    let all = raw::read_raw(data, 0, u64::MAX).records;
    let mut all: Vec<_> = all
        .iter()
        .map(|r| (r.sequence, format!("{:?}", r.sample)))
        .collect();
    all.sort();
    all
}

#[test]
fn force_compact_merges_the_store_of_a_configuration() {
    let dir = Temp::new("merge");
    let data = dir.data();
    let now_ns = vela_fs::now_epoch_ms() * 1_000_000;
    store(&data, now_ns);
    let before = records(&data);
    assert_eq!(before.len(), 2000);
    let config = dir.config("vela.toml", &data, "1 GiB");
    let root = data.join(raw::ROOT);

    let owner = open(&data, now_ns).unwrap();
    let arguments = ["--force-compact", "--json", "--config", text(&config)];
    let run = |target: &[&str]| vela(&[&arguments, target].concat());
    let busy = run(&["--data-dir", text(&data)]);
    assert!(!busy.status.success());
    drop(owner);
    assert_eq!(records(&data), before);

    // No space: it says so, fails, and keeps all.
    let small = dir.config("small.toml", &data, "1 KiB");
    let refused = vela(&[
        "--force-compact",
        "--config",
        text(&small),
        "--dir",
        text(&data),
    ]);
    assert!(!refused.status.success(), "{refused:?}");
    assert_eq!(records(&data), before);

    let done = run(&["--data-dir", text(&data)]);
    let report: Value = serde_json::from_slice(&done.stdout).unwrap();
    assert!(done.status.success(), "{report}");
    assert_eq!(report["compacted"]["waiting"], 0);
    assert!(report["compacted"]["merged"].as_u64() > Some(0), "{report}");
    assert_eq!(records(&data), before);
    // The directory of the metrics names the same store.
    let again = run(&["--dir", text(&root)]);
    let report: Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(report["compacted"]["merged"], 0, "{report}");
}

#[test]
fn force_compact_refuses_other_and_missing_stores() {
    let dir = Temp::new("refuse");
    let data = dir.data();
    let now_ns = vela_fs::now_epoch_ms() * 1_000_000;
    store(&data, now_ns);
    let other = dir.0.join("other");
    vela_fs::fs_security::ensure_private_dir(&other).unwrap();
    let config = dir.config("vela.toml", &data, "1 GiB");
    let empty = dir.config("other.toml", &other, "1 GiB");
    let list = |dir: &Path| {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = (list(&data.join(raw::ROOT)), list(&other));
    for (config, target) in [(&config, &other), (&empty, &data), (&empty, &other)] {
        let out = vela(&[
            "--force-compact",
            "--config",
            text(config),
            "--dir",
            text(target),
        ]);
        assert_eq!(out.status.code(), Some(1), "{out:?}");
    }
    let data = text(&data);
    for arguments in [
        &["--force-compact", "--dir", data][..],
        &[
            "--force-compact",
            "--verify",
            "--config",
            text(&config),
            "--dir",
            data,
        ],
        &[
            "--force-compact",
            "--force-rotate",
            "--config",
            text(&config),
            "--dir",
            data,
        ],
        &["--data-dir", data],
        &["--force-compact", "--config", text(&config)],
    ] {
        assert_eq!(vela(arguments).status.code(), Some(2), "{arguments:?}");
    }
    assert_eq!((list(&dir.data().join(raw::ROOT)), list(&other)), before);
}
