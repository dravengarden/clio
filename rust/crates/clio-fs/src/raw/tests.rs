use super::*;
use clio_core::raw::{Kind, SampleValue as V, Series, Temporality};
use std::fmt::Write as _;
use std::io::Write;
use std::sync::Arc;
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "clio-raw-{}-{}",
            std::process::id(),
            ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        secure::ensure_private_dir(&path).unwrap();
        Self(path)
    }
    fn writer(&self) -> Writer {
        Writer::open(&self.0, EvidenceAccess::Private, Limits::default(), 10).unwrap()
    }
    fn read(&self) -> Snapshot {
        read_raw(&self.0, 10, u64::MAX)
    }
    fn manifest(&self) -> Manifest {
        Manifest::load(&self.0.join(ROOT)).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
const B: Budget = Budget {
    now_ns: 100_000_000,
    cutoff_ns: 10,
    peak: 64 << 20,
    max_services: 512,
};
fn sample(t: u64, value: V) -> Sample {
    Sample {
        event_ns: t,
        start_ns: 1,
        received_ns: B.now_ns,
        explicit_time: true,
        flags: u32::from(matches!(value, V::Stale)),
        value,
        series: Arc::new(Series {
            service: "example".into(),
            name: "requests".into(),
            unit: "1".into(),
            resource: Arc::default(),
            resource_schema: "".into(),
            scope: String::new(),
            scope_version: String::new(),
            scope_schema: String::new(),
            scope_labels: BTreeMap::new(),
            labels: BTreeMap::new(),
            kind: Kind::Gauge,
        }),
    }
}
fn point(t: u64) -> Sample {
    sample(t, V::Int(1))
}
fn append(w: &mut Writer, rows: Vec<Sample>) -> Outcome {
    w.append(rows.into_iter().map(Ok), [], B).unwrap()
}

#[test]
fn native_values_ties_schema_and_staleness_survive_restart() {
    let d = Temp::new();
    let mut w = d.writer();
    assert!(Writer::open(&d.0, EvidenceAccess::Private, Limits::default(), 20).is_err());
    let mut samples: Vec<_> = [i64::MIN, i64::MAX, 1 << 53, (1 << 53) + 1]
        .into_iter()
        .map(|i| sample(10, V::Int(i)))
        .collect();
    for value in [
        0.1,
        0.2,
        0.3,
        -0.0,
        f64::NAN,
        f64::from_bits(1),
        f64::INFINITY,
    ] {
        samples.push(sample(11, V::Double(value.to_bits())));
    }
    samples.push(sample(12, V::Stale));
    samples.extend([point(13), point(14)]);
    for bound in [1., 2.] {
        let mut s = sample(
            15,
            V::Explicit(clio_core::ExplicitHistogram {
                bounds: vec![bound],
                bucket_counts: vec![u64::MAX, 0],
                sum: None,
                min: Some(0.),
                max: None,
                count: u64::MAX,
            }),
        );
        Arc::make_mut(&mut s.series).kind = Kind::Explicit(Temporality::Cumulative);
        samples.push(s);
    }
    for (scale, zero_threshold) in [(1, 0.), (2, 0.), (2, 0.1)] {
        let mut s = sample(
            16,
            V::Exponential(clio_core::ExpHistogram {
                count: 4,
                scale,
                zero_threshold,
                zero_count: 1,
                min: f64::NAN,
                max: f64::NAN,
                sum: f64::NAN,
                negative: clio_core::Buckets {
                    offset: -3,
                    bucket_counts: vec![2],
                },
                positive: clio_core::Buckets {
                    offset: 4,
                    bucket_counts: vec![1],
                },
            }),
        );
        Arc::make_mut(&mut s.series).kind = Kind::Exponential(Temporality::Delta);
        samples.push(s);
    }
    let expected = serde_json::to_vec(&samples).unwrap();
    let pos = append(&mut w, samples).position.unwrap();
    assert_eq!(d.read().coverage, Coverage::Complete);
    w.compact(B).unwrap();
    drop(w);
    let w = d.writer();
    assert_eq!(w.position(), Some(pos));
    let snap = d.read();
    assert_eq!(snap.coverage, Coverage::Complete);
    assert_eq!(
        serde_json::to_vec(&snap.records.iter().map(|r| &r.sample).collect::<Vec<_>>()).unwrap(),
        expected
    );
    assert_eq!(read_raw(&d.0, 0, 15).coverage, Coverage::Partial);
}

#[test]
fn bounded_admission_and_recovery_do_not_fold_identities() {
    let d = Temp::new();
    let limits = Limits {
        max_series: 1,
        overlap_chunks: 1,
        late_window_ms: 1,
        ..Limits::default()
    };
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits.clone(), 10).unwrap();
    let mut other = point(20);
    Arc::make_mut(&mut other.series).scope = "different".into();
    let r = append(
        &mut w,
        vec![
            point(2_000_000),
            point(1_999_999),
            point(1_999_998),
            point(20),
            point(9),
            point(B.now_ns + 300_000_000_001),
            other.clone(),
        ],
    );
    assert_eq!(r.accepted, [0, 1]);
    assert_eq!(r.rejected, 5);
    drop(w);
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 10).unwrap();
    assert_eq!(append(&mut w, vec![other, point(1_999_997)]).rejected, 2);
    let view = d.read();
    assert_eq!(view.coverage, Coverage::Partial);
    assert_eq!(view.losses.iter().map(|l| l.count).sum::<u64>(), 6);
    assert_eq!(view.records.len(), 2);
    assert!(
        view.records
            .iter()
            .all(|r| r.sample.series.scope.is_empty())
    );
    assert_eq!(
        append(&mut w, vec![point(2_000_000)])
            .position
            .unwrap()
            .sequence,
        3
    );
}

#[test]
fn fanout_labels_resident_and_overlap_bytes_are_independent() {
    let d = Temp::new();
    let mut w = d.writer();
    let rows = (0..129)
        .map(|i| {
            let mut s = point(10);
            Arc::make_mut(&mut s.series).service = format!("worker-{i}").into();
            s
        })
        .collect();
    let outcome = append(&mut w, rows);
    assert_eq!(outcome.accepted.len(), 128);
    assert_eq!(outcome.reason.as_deref(), Some("metric partition fanout"));
    let d = Temp::new();
    let limits = Limits {
        max_series: 5,
        max_labels: 3,
        resident_bytes: 8192,
        overlap_bytes: 1,
        overlap_chunks: 1,
        ..Limits::default()
    };
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 10).unwrap();
    let mut next = point(100);
    Arc::make_mut(&mut next.series)
        .labels
        .insert("id".into(), 1.into());
    assert_eq!(
        append(&mut w, vec![next.clone()]).reason.as_deref(),
        Some("raw label limit")
    );
    Arc::make_mut(&mut next.series).scope = "x".repeat(9000);
    assert_eq!(
        append(&mut w, vec![next]).reason.as_deref(),
        Some("raw resident byte limit")
    );
    assert_eq!(
        append(&mut w, vec![point(20), point(19)]).reason.as_deref(),
        Some("raw overlap limit")
    );
}

#[test]
fn interrupted_wal_manifest_seal_and_reclamation_preserve_prefix() {
    for stage in [
        "wal",
        "short_wal",
        "wal_written",
        "wal_synced",
        "manifest",
        "manifest_synced",
        "current_dir_sync",
        "current_synced",
        "reclaim",
        "block",
        "block_synced",
        "compacted",
    ] {
        let d = Temp::new();
        let mut w = d.writer();
        append(&mut w, vec![point(10)]);
        writer::FAIL.set(stage);
        let failed = if stage.starts_with("block") || stage == "compacted" {
            w.compact(B).is_err()
        } else {
            w.append([Ok(point(11))], [], B).is_err()
        };
        writer::FAIL.set("");
        assert!(failed, "{stage}");
        assert!(w.position().is_none());
        drop(w);
        let count = if matches!(stage, "current_dir_sync" | "current_synced" | "reclaim") {
            2
        } else {
            1
        };
        assert_eq!(d.read().records.len(), count, "{stage}");
        let mut w = d.writer();
        assert_eq!(
            append(&mut w, vec![point(12)]).position.unwrap().sequence,
            count as u64 + 1
        );
        let snap = d.read();
        assert_eq!(snap.records.len(), count + 1);
        assert_eq!(snap.coverage, Coverage::Partial);
    }
}

#[test]
fn damage_tails_and_unpublished_files_are_not_commit_proof() {
    for target in ["wal", "block", "manifest", "CURRENT"] {
        let d = Temp::new();
        let mut w = d.writer();
        append(&mut w, vec![point(12)]);
        if target == "block" {
            w.compact(B).unwrap();
        }
        drop(w);
        let m = d.manifest();
        let root = d.0.join(ROOT);
        let file = root.join(match target {
            "manifest" => m.name(),
            "CURRENT" => target.into(),
            _ => m.frames[0].name(),
        });
        if target == "wal" {
            fs::OpenOptions::new()
                .append(true)
                .open(&file)
                .unwrap()
                .write_all(b"torn")
                .unwrap();
            fs::write(root.join("block-999-1"), b"orphan").unwrap();
            assert_eq!(d.read().coverage, Coverage::Complete);
            drop(d.writer());
            assert_eq!(file.metadata().unwrap().len(), m.frames[0].len);
            assert!(!root.join("block-999-1").exists());
        }
        File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_len(1)
            .unwrap();
        let view = d.read();
        assert_eq!(
            view.coverage,
            if matches!(target, "wal" | "block") {
                Coverage::Partial
            } else {
                Coverage::Unavailable
            }
        );
        assert!(!view.reasons.is_empty());
        assert!(Writer::open(&d.0, EvidenceAccess::Private, Limits::default(), 12).is_err());
    }
}

#[test]
fn pruning_publishes_gaps_and_never_reuses_sequences() {
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(20), point(19)]);
    w.compact(B).unwrap();
    append(&mut w, vec![point(18)]);
    w.compact(B).unwrap();
    assert_eq!(d.manifest().frames.len(), 1);
    assert_eq!(
        d.read()
            .records
            .iter()
            .map(|r| r.sequence)
            .collect::<Vec<_>>(),
        [3, 2, 1]
    );
    w.maintain(Budget { cutoff_ns: 21, ..B }).unwrap();
    assert!(d.read().records.is_empty());
    assert_eq!(d.read().coverage, Coverage::Partial);
    drop(w);
    let mut w = d.writer();
    assert_eq!(
        append(&mut w, vec![point(22)]).position.unwrap().sequence,
        4
    );
}

#[test]
fn concurrent_readers_only_observe_committed_prefixes() {
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(10)]);
    std::thread::scope(|scope| {
        let t = scope.spawn(move || {
            for i in 11..35 {
                append(&mut w, vec![point(i)]);
                if i % 3 == 0 {
                    w.compact(B).unwrap();
                }
            }
        });
        while !t.is_finished() {
            let snap = d.read();
            if snap.coverage == Coverage::Complete {
                assert_eq!(
                    snap.records.len() as u64,
                    snap.synced_through.unwrap().sequence
                );
            } else {
                assert!(!snap.reasons.is_empty());
            }
            assert!(
                snap.records
                    .windows(2)
                    .all(|r| r[0].sequence < r[1].sequence)
            );
        }
    });
    assert_eq!(d.read().records.len(), 25);
}

#[test]
fn identical_overlap_conflict_and_missing_ranges() {
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(20)]);
    let root = d.0.join(ROOT);
    let mut manifest = d.manifest();
    let wal = manifest.frames[0].clone();
    let mut block = wal.clone();
    block.block = true;
    block.generation += 1;
    for value in [1, 2] {
        let rows = vec![Record {
            sequence: 1,
            sample: sample(20, V::Int(value)),
        }];
        let data = codec::block(&rows).unwrap();
        let mut bad_index = data.clone();
        bad_index[8] ^= 1;
        assert!(codec::unpack(&bad_index).is_err());
        let bytes = zstd::bulk::compress(&data, 1).unwrap();
        block.len = bytes.len() as u64;
        block.decoded = data.len();
        block.digest = hash(&bytes);
        secure::atomic_write_private(&root.join(block.name()), &bytes).unwrap();
        manifest.frames = vec![wal.clone(), block.clone()];
        let data = serde_json::to_vec(&manifest).unwrap();
        secure::atomic_write_private(&root.join(manifest.name()), &data).unwrap();
        secure::atomic_write_private(
            &root.join("CURRENT"),
            &serde_json::to_vec(&(manifest.generation, hash(&data))).unwrap(),
        )
        .unwrap();
        let view = d.read();
        assert_eq!(view.records.len(), 1);
        assert_eq!(
            view.coverage,
            if value == 1 {
                Coverage::Complete
            } else {
                Coverage::Partial
            }
        );
    }
    fs::remove_file(root.join(block.name())).unwrap();
    assert_eq!(d.read().coverage, Coverage::Partial);
}

#[test]
fn byte_eviction_preserves_proof_and_records_gap() {
    let d = Temp::new();
    let mut w = d.writer();
    let mut s = point(10);
    let mut label = String::new();
    for i in 0..500 {
        write!(label, "{:x}", Sha256::digest(i.to_string())).unwrap();
    }
    Arc::make_mut(&mut s.series)
        .labels
        .insert("label".into(), label.into());
    let receipt = append(&mut w, vec![s]).position.unwrap();
    w.compact(B).unwrap();
    let peak = w.bytes().unwrap() + 2048;
    w.maintain(Budget { peak, ..B }).unwrap();
    assert!(w.bytes().unwrap() <= peak);
    assert!(d.read().records.is_empty());
    assert_eq!(d.read().coverage, Coverage::Partial);
    assert!(w.position().unwrap().covers(&receipt));
}

#[test]
fn raw_receipt_contract() {
    let v: serde_json::Value =
        serde_json::from_str(include_str!("../../../../../spec/vectors/raw-metrics.json")).unwrap();
    let receipt = v["receipt"].as_str().unwrap().parse::<Position>().unwrap();
    let wm: Position = serde_json::from_value(v["raw_synced_through"].clone()).unwrap();
    assert!(wm.covers(&receipt));
    assert!(!receipt.covers(&wm));
    assert!(!wm.covers(&Position {
        epoch: "f".repeat(32),
        sequence: 1
    }));
    for bad in v["invalid_receipts"].as_array().unwrap() {
        assert!(bad.as_str().unwrap().parse::<Position>().is_err());
    }
}

#[test]
fn full_disk_and_bounded_loss_ledger_are_visible_offline() {
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(21)]);
    let losses = (0..400).map(|i| Loss {
        source: format!("svc-{i}"),
        cause: "decode".into(),
        from_ns: i + 10,
        through_ns: i + 10,
        count: 1,
    });
    w.append([], losses, B).unwrap();
    let view = d.read();
    assert!(view.losses.len() <= 256);
    assert_eq!(view.losses.iter().map(|l| l.count).sum::<u64>(), 400);
    let full = Budget {
        peak: w.bytes().unwrap(),
        ..B
    };
    assert!(w.append([Ok(point(22))], [], full).is_err());
    assert!(w.position().is_none());
    assert!(w.append([Ok(point(22))], [], B).is_err());
    drop(w);
    let mut w = d.writer();
    assert_eq!(
        append(&mut w, vec![point(23)]).position.unwrap().sequence,
        2
    );
    assert!(d.read().reasons.iter().any(|s| s.contains("uncertain")));
}
