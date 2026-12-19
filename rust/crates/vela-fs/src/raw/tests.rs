use super::*;
use std::fmt::Write as _;
use std::io::Write;
use std::sync::Arc;
use vela_core::raw::{Kind, SampleValue as V, Series, Temporality};
pub(super) struct Temp(pub(super) PathBuf);
impl Temp {
    pub(super) fn new() -> Self {
        static ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "vela-raw-{}-{}",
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
    cap: 64 << 20,
    max_services: 512,
};
fn seed_legacy_v1_wal(root: &Path, generation: u64, file: u64, rows: &[Record]) -> Frame {
    let mut text = wal::Text::with_capacity(256);
    for r in rows {
        let series = serde_json::to_vec(&r.sample.series).unwrap();
        text.push(r.sequence, &r.sample, &series).unwrap();
    }
    let decoded = text.finish();
    let compressed = zstd::bulk::compress(&decoded, 1).unwrap();
    let frame = Frame {
        block: false,
        format: 1,
        level: None,
        generation,
        file,
        offset: 0,
        len: compressed.len() as u64,
        decoded: decoded.len(),
        digest: hash(&compressed),
        first: rows.iter().map(|r| r.sequence).min().unwrap(),
        last: rows.iter().map(|r| r.sequence).max().unwrap(),
        count: rows.len() as u64,
        min_ns: rows.iter().map(|r| r.sample.event_ns).min().unwrap(),
        max_ns: rows.iter().map(|r| r.sample.event_ns).max().unwrap(),
    };
    secure::atomic_write_private(&root.join(frame.name()), &compressed).unwrap();
    frame
}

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
pub(super) fn point(t: u64) -> Sample {
    sample(t, V::Int(1))
}
fn append(w: &mut Writer, rows: Vec<Sample>) -> Outcome {
    let outcome = w.append(rows.into_iter().map(Ok), [], B).unwrap();
    assert_eq!(w.used().unwrap(), w.bytes().unwrap());
    outcome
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
            V::Explicit(Box::new(vela_core::ExplicitHistogram {
                bounds: vec![bound],
                bucket_counts: vec![u64::MAX, 0],
                sum: None,
                min: Some(0.),
                max: None,
                count: u64::MAX,
            })),
        );
        Arc::make_mut(&mut s.series).kind = Kind::Explicit(Temporality::Cumulative);
        samples.push(s);
    }
    for (scale, zero_threshold) in [(1, 0.), (2, 0.), (2, 0.1)] {
        let mut s = sample(
            16,
            V::Exponential(Box::new(vela_core::ExpHistogram {
                count: 4,
                scale,
                zero_threshold,
                zero_count: 1,
                min: f64::NAN,
                max: f64::NAN,
                sum: f64::NAN,
                negative: vela_core::Buckets {
                    offset: -3,
                    bucket_counts: vec![2],
                },
                positive: vela_core::Buckets {
                    offset: 4,
                    bucket_counts: vec![1],
                },
            })),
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
    // Fresh raw-only store (no legacy `metrics/` interval history) has cutover_ns == 0.
    assert_eq!(read_raw(&d.0, 0, 15).coverage, Coverage::Complete);
}

#[test]
fn bounded_admission_and_recovery_do_not_fold_identities() {
    let d = Temp::new();
    let limits = Limits {
        max_series: 1,
        overlap_chunks: Some(1),
        late_window_ms: 1,
        ..Limits::default()
    };
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits.clone(), 10).unwrap();
    let mut other = point(20);
    Arc::make_mut(&mut other.series).scope = "different".into();
    // Late samples within the WAL are sorted when it is sealed; only those
    // before a sealed head overlap blocks.
    let r = append(&mut w, vec![point(2_000_000), point(1_999_990)]);
    assert_eq!(r.accepted, [0, 1]);
    w.compact(B).unwrap();
    let r = append(
        &mut w,
        vec![
            point(1_999_999),
            point(1_999_998),
            point(20),
            point(9),
            point(B.now_ns + 300_000_000_001),
            other.clone(),
        ],
    );
    assert_eq!(r.accepted, [0]);
    assert_eq!(r.rejected, 5);
    drop(w);
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 10).unwrap();
    assert_eq!(append(&mut w, vec![other, point(1_999_997)]).rejected, 2);
    let view = d.read();
    assert_eq!(view.coverage, Coverage::Partial);
    assert_eq!(view.losses.iter().map(|l| l.count).sum::<u64>(), 6);
    assert_eq!(view.records.len(), 3);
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
        4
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
        overlap_bytes: Some(1),
        overlap_chunks: Some(1),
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
    assert_eq!(append(&mut w, vec![point(20), point(19)]).rejected, 0);
    w.compact(B).unwrap();
    assert_eq!(
        append(&mut w, vec![point(18)]).reason.as_deref(),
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
        let is_wal_stage = matches!(stage, "wal" | "short_wal" | "wal_written" | "wal_synced");
        // Drop the writer without running in-process error recovery.
        writer::CRASH.set(stage);
        let interrupted = std::panic::catch_unwind(move || {
            if is_wal_stage {
                w.append([Ok(point(11))], [], B).unwrap();
            } else {
                w.compact(B).unwrap();
            }
        });
        writer::CRASH.set("");
        assert!(interrupted.is_err(), "{stage}");
        if !is_wal_stage {
            assert!(d.0.join(ROOT).join("UNCERTAIN").exists(), "{stage}");
        }
        let count = if matches!(stage, "wal_written" | "wal_synced") {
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
        assert_eq!(snap.records.len(), count + 1, "{stage}");
        if stage == "short_wal" {
            assert_eq!(snap.coverage, Coverage::Partial, "{stage}");
            assert!(
                snap.reasons.iter().any(|r| r == "power_loss_gap"),
                "{stage}: {:?}",
                snap.reasons
            );
        } else if !is_wal_stage {
            assert_eq!(snap.coverage, Coverage::Partial, "{stage}");
            assert!(
                snap.reasons.iter().any(|r| r.contains("uncertain")),
                "{stage}: {:?}",
                snap.reasons
            );
        } else {
            assert_eq!(snap.coverage, Coverage::Complete, "{stage}");
        }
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
            "wal" => m.active_wal.as_ref().unwrap().name(),
            _ => m.frames[0].name(),
        });
        if target == "wal" {
            // Append torn non-zero bytes right after the valid WAL2 frame.
            let scanned = wal2::scan(
                &File::open(&file).unwrap(),
                m.active_wal.as_ref().unwrap().file,
                &m.epoch,
                m.active_wal.as_ref().unwrap().base_sequence,
                None,
                None,
                None,
                None,
            )
            .unwrap();
            let mut f = fs::OpenOptions::new().write(true).open(&file).unwrap();
            std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(scanned.valid_end)).unwrap();
            f.write_all(b"torn").unwrap();
            fs::write(root.join("block-999-1"), b"orphan").unwrap();
            // Lock-free reader must report Partial (power_loss_gap) on torn WAL2 tail.
            let torn_view = d.read();
            assert_eq!(torn_view.coverage, Coverage::Partial);
            assert_eq!(torn_view.records.len(), 1);
            assert!(torn_view.reasons.iter().any(|r| r == "power_loss_gap"));
            // Reopen seals valid prefix, reclaims orphan, rotates epoch.
            drop(d.writer());
            assert!(!root.join("block-999-1").exists());
            assert!(d.manifest().active_wal.is_none());
            // Re-seed an active WAL2 so the truncation check below targets a live WAL2.
            let mut w = d.writer();
            append(&mut w, vec![point(12)]);
            drop(w);
        }
        let m = d.manifest();
        let file = root.join(match target {
            "manifest" => m.name(),
            "CURRENT" => target.into(),
            "wal" => m.active_wal.as_ref().unwrap().name(),
            _ => m.frames[0].name(),
        });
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
        let reopened = Writer::open(&d.0, EvidenceAccess::Private, Limits::default(), 12);
        if matches!(target, "wal" | "block") {
            let mut w = reopened.unwrap();
            assert_eq!(d.read().coverage, Coverage::Partial);
            let next = append(&mut w, vec![point(13)]).position.unwrap().sequence;
            assert_eq!(next, 2);
            if target == "block" {
                assert_eq!(read_raw(&d.0, 13, 13).coverage, Coverage::Complete);
            } else {
                // WAL2 power_loss_gap conservatively covers the retained window through recovery.
                assert_eq!(read_raw(&d.0, 13, 13).coverage, Coverage::Partial);
            }
        } else {
            assert!(reopened.is_err());
        }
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
    assert_eq!(d.manifest().frames.len(), 2);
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
                let n = snap.records.len() as u64;
                assert!(
                    snap.records
                        .iter()
                        .enumerate()
                        .all(|(i, r)| r.sequence == i as u64 + 1)
                );
                assert!(snap.synced_through.map_or(0, |p| p.sequence) <= n);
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
    drop(w);
    let root = d.0.join(ROOT);
    let mut manifest = d.manifest();
    manifest.active_wal = None;
    manifest.high = 1;
    let wal = seed_legacy_v1_wal(
        &root,
        manifest.generation,
        1,
        &[Record {
            sequence: 1,
            sample: sample(20, V::Int(1)),
        }],
    );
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
        assert_eq!(view.records.len(), usize::from(value == 1));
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
    w.maintain(Budget {
        peak,
        cap: peak,
        ..B
    })
    .unwrap();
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
    w.append::<Sample>([], losses, B).unwrap();
    let view = d.read();
    assert!(view.losses.len() <= 256);
    assert_eq!(view.losses.iter().map(|l| l.count).sum::<u64>(), 400);
    let full = Budget {
        peak: w.bytes().unwrap(),
        ..B
    };
    assert!(matches!(
        w.append([Ok(point(22))], [], full),
        Err(WriteError::Retryable(_))
    ));
    assert_eq!(w.position().unwrap().sequence, 1);
    assert!(!d.0.join(ROOT).join("UNCERTAIN").exists());
    assert_eq!(
        append(&mut w, vec![point(23)]).position.unwrap().sequence,
        2
    );
    assert!(!d.read().reasons.iter().any(|s| s.contains("uncertain")));
}

#[test]
fn write_failures_recover_in_process_and_classify_visibility() {
    // 1. WAL2 live append stages: pre-write `wal` is Retryable; post-write
    // `short_wal`/`wal_written`/`wal_synced` are Visible (ADR-0003).
    for stage in ["wal", "short_wal", "wal_written", "wal_synced"] {
        let d = Temp::new();
        let mut w = d.writer();
        append(&mut w, vec![point(19)]);
        writer::FAIL.set(stage);
        let failure = w.append([Ok(point(20))], [], B);
        writer::FAIL.set("");
        if stage == "wal" {
            assert!(matches!(failure, Err(WriteError::Retryable(_))), "{stage}");
            assert_eq!(d.read().records.len(), 1, "{stage}");
        } else {
            assert!(matches!(failure, Err(WriteError::Visible(_))), "{stage}");
            let expected = if stage == "short_wal" { 1 } else { 2 };
            assert_eq!(d.read().records.len(), expected, "{stage}");
        }
        let next = append(&mut w, vec![point(21)]).position.unwrap().sequence;
        let expected_after = if matches!(stage, "wal_written" | "wal_synced") {
            3
        } else {
            2
        };
        assert_eq!(next, expected_after, "{stage}");
        writer::FAIL.set("block_synced");
        assert!(w.compact(B).is_err());
        writer::FAIL.set("");
        w.compact(B).unwrap();
        assert_eq!(d.read().records.len() as u64, expected_after, "{stage}");
    }
    // 2. Manifest publication stages during `ensure_wal2`: pre-CURRENT is Retryable;
    // post-CURRENT (`current_dir_sync`, `current_synced`, `reclaim`) is Visible.
    for stage in [
        "manifest",
        "manifest_synced",
        "current_dir_sync",
        "current_synced",
        "reclaim",
    ] {
        let d = Temp::new();
        let mut w = d.writer();
        writer::FAIL.set(stage);
        let failure = w.append([Ok(point(20))], [], B);
        writer::FAIL.set("");
        if matches!(stage, "current_dir_sync" | "current_synced" | "reclaim") {
            assert!(matches!(failure, Err(WriteError::Visible(_))), "{stage}");
        } else {
            assert!(matches!(failure, Err(WriteError::Retryable(_))), "{stage}");
        }
        assert_eq!(
            append(&mut w, vec![point(21)]).position.unwrap().sequence,
            1,
            "{stage}"
        );
        w.compact(B).unwrap();
        assert_eq!(d.read().records.len(), 1, "{stage}");
    }
}

#[test]
fn transient_headroom_does_not_evict_history() {
    let d = Temp::new();
    let mut w = d.writer();
    let mut s = point(20);
    let mut label = String::new();
    for i in 0..4000 {
        write!(label, "{:x}", Sha256::digest(i.to_string())).unwrap();
    }
    Arc::make_mut(&mut s.series)
        .labels
        .insert("id".into(), label.into());
    append(&mut w, vec![s]);
    w.compact(B).unwrap();
    let old = d.manifest().frames[0].name();
    for t in 21..26 {
        let tight = Budget {
            peak: w.bytes().unwrap() + 65536,
            ..B
        };
        w.maintain(tight).unwrap();
        w.append([Ok(point(t))], [], tight).unwrap();
        w.compact(tight).unwrap();
        assert_eq!(d.manifest().pruned, 0);
        assert!(d.0.join(ROOT).join(&old).exists());
    }
    assert_eq!(d.read().records.len(), 6);
}

#[test]
fn recovery_uncertainty_is_published_bounded_and_expires() {
    let d = Temp::new();
    append(&mut d.writer(), vec![point(20)]);
    secure::atomic_write_private(&d.0.join(ROOT).join("UNCERTAIN"), b"1").unwrap();
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, Limits::default(), 100).unwrap();
    let end = 300_000_000_100;
    let m = d.manifest();
    assert_eq!(m.losses.len(), 1);
    assert_eq!((m.losses[0].from_ns, m.losses[0].through_ns), (20, end));
    assert_eq!(read_raw(&d.0, 10, 19).coverage, Coverage::Complete);
    assert_eq!(read_raw(&d.0, 20, end).coverage, Coverage::Partial);
    assert_eq!(
        read_raw(&d.0, end + 1, end + 2).coverage,
        Coverage::Complete
    );
    w.maintain(Budget {
        now_ns: end + 10,
        cutoff_ns: end + 1,
        ..B
    })
    .unwrap();
    assert!(d.manifest().losses.is_empty());
}

#[test]
fn inflight_marker_keeps_committed_snapshot_complete() {
    let d = Temp::new();
    let mut w = d.writer();
    let proof = append(&mut w, vec![point(10)]).position;
    // Simulate an in-flight UNCERTAIN marker alongside a live writer;
    // lock-free readers must still observe the committed snapshot as Complete.
    secure::atomic_write_private(&d.0.join(ROOT).join("UNCERTAIN"), b"1").unwrap();
    let input = std::iter::once_with(|| {
        assert!(d.0.join(ROOT).join("UNCERTAIN").exists());
        let snap = d.read();
        assert_eq!(snap.coverage, Coverage::Complete);
        assert_eq!(snap.synced_through, proof);
        assert_eq!(snap.records.len(), 1);
        Ok(point(11))
    });
    w.append(input, [], B).unwrap();
    let _ = fs::remove_file(d.0.join(ROOT).join("UNCERTAIN"));
    assert_eq!(d.read().records.len(), 2);
}

#[test]
fn narrow_reads_require_authenticated_indexes_and_committed_wal() {
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(10)]);
    w.compact(B).unwrap();
    append(&mut w, vec![point(20)]);
    let wal_path =
        d.0.join(ROOT)
            .join(d.manifest().active_wal.as_ref().unwrap().name());
    let after_second = wal2::scan(
        &File::open(&wal_path).unwrap(),
        d.manifest().active_wal.as_ref().unwrap().file,
        &d.manifest().epoch,
        d.manifest().active_wal.as_ref().unwrap().base_sequence,
        None,
        None,
        None,
        None,
    )
    .unwrap()
    .valid_end;
    append(&mut w, vec![point(30)]);
    let m = d.manifest();
    let root = d.0.join(ROOT);
    // The excluded group's payload is not touched. Its authenticated
    // directory and the committed WAL prefix still establish membership.
    let path = root.join(m.frames[0].name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[8] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(read_raw(&d.0, 20, 20).coverage, Coverage::Complete);
    assert_eq!(d.read().coverage, Coverage::Partial);
    bytes[0] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(read_raw(&d.0, 20, 20).coverage, Coverage::Partial);
    bytes[0] ^= 1;
    fs::write(&path, &bytes).unwrap();
    // Corrupt the third batch's frame header/body inside active WAL2 (leaving batch 2 valid).
    let mut wal_bytes = fs::read(&wal_path).unwrap();
    wal_bytes[after_second as usize + 5] ^= 0xFF;
    fs::write(&wal_path, &wal_bytes).unwrap();
    let view = read_raw(&d.0, 20, 20);
    assert_eq!(view.coverage, Coverage::Partial);
    assert_eq!(view.records.len(), 1);
    assert_eq!(view.records[0].sequence, 2);
    assert_eq!(d.read().coverage, Coverage::Partial);
}

#[test]
fn lowered_limits_preserve_history_and_reject_new_series() {
    let d = Temp::new();
    let named = |i| {
        let mut s = point(10);
        Arc::make_mut(&mut s.series).name = format!("metric-{i}").into();
        s
    };
    append(&mut d.writer(), (0..40).map(named).collect());
    let limits = Limits {
        resident_bytes: 4096,
        max_series: 4,
        max_labels: 4,
        overlap_bytes: Some(512),
        ..Limits::default()
    };
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 30).unwrap();
    let result = append(&mut w, vec![named(0), named(42)]);
    assert_eq!(result.accepted, [0]);
    assert_eq!(result.rejected, 1);
    assert_eq!(d.read().records.len(), 41);
    assert_eq!(d.read().losses[0].count, 1);
}

#[test]
fn scoped_otlp_reads_match_service_slug_across_cutover() {
    let d = Temp::new();
    let mut w = d.writer();
    let mut other = point(65_000_000_000);
    Arc::make_mut(&mut other.series).service = "Mixed Case".into();
    append(&mut w, vec![point(65_000_000_000), other]);
    let legacy = d.0.join("metrics/otlp-example");
    secure::ensure_private_dir(&legacy).unwrap();
    crate::ensure_otlp_job_record(&legacy, "otlp-example", 60_000).unwrap();
    for svc in ["example", "Mixed Case"] {
        let view = crate::read_metrics(
            &d.0,
            &crate::MetricsQuery {
                from_ms: 60_000,
                to_ms: 120_000,
                emitter: Some(format!("otlp-{}", vela_core::sanitize_service_slug(svc))),
                names: vec![],
                combine_emitters: false,
            },
        )
        .unwrap();
        assert!(view.intervals_incomplete.is_empty(), "{view:?}");
        assert_eq!(view.coverage, "complete");
        let rows = view.raw.unwrap().records;
        assert_eq!(rows.len(), 1);
        assert_eq!(&*rows[0].sample.series.service, svc);
    }
}

#[test]
fn stale_ends_minute_group_without_gap() {
    let d = Temp::new();
    secure::ensure_private_dir(&d.0.join("metrics")).unwrap();
    let mut w = d.writer();
    append(&mut w, vec![point(20), sample(21, V::Stale)]);
    assert!(crate::metric_minute(&d.0, 60_000, |_, _, _| panic!("stale series emitted")).unwrap());
    append(&mut w, vec![sample(22, V::Int(7))]);
    let mut values = vec![];
    assert!(
        crate::metric_minute(&d.0, 60_000, |r, _, _| values
            .push(r.fields["metric.value"].clone()))
        .unwrap()
    );
    assert_eq!(values, [serde_json::json!(7)]);
}

#[test]
fn past_partitions_wait_for_more_records_before_they_merge() {
    const HOUR: u64 = 3_600_000_000_000;
    const SECOND: u64 = 1_000_000_000;
    let d = Temp::new();
    let mut w = d.writer();
    w.quiet_ns = 30 * SECOND;
    let mut b = Budget {
        now_ns: 5 * HOUR,
        ..B
    };
    let seals = |d: &Temp| {
        let m = d.manifest();
        let level = |l| m.frames.iter().filter(|f| f.level == l).count();
        (m.active_wal.is_some(), level(Some(0)), level(Some(1)))
    };
    for i in 1..=10 {
        b.now_ns += 10 * SECOND;
        w.append([Ok(point(HOUR + i))], [], b).unwrap();
        w.maintain(b).unwrap();
    }
    assert_eq!(seals(&d), (true, 0, 0));
    b.now_ns += 29 * SECOND;
    w.maintain(b).unwrap();
    assert_eq!(seals(&d), (true, 0, 0));
    b.now_ns += SECOND;
    w.maintain(b).unwrap();
    assert_eq!(seals(&d), (false, 1, 0));
    while w.pending_promotion(b.now_ns) {
        w.maintain(b).unwrap();
    }
    assert_eq!(seals(&d), (false, 0, 1));
    assert_eq!(d.read().records.len(), 10);
    // A new owner does not know when the last record came.
    b.now_ns += SECOND;
    w.append([Ok(point(HOUR + 20))], [], b).unwrap();
    drop(w);
    d.writer().maintain(b).unwrap();
    assert_eq!(seals(&d), (false, 1, 1));
}

#[test]
fn metric_admission_precedes_decode_while_owner_is_live() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(100), point(200)]);
    w.compact(B).unwrap();
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), false);
    let mut plan:MetricPlanV1=serde_json::from_str(r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    let grid = Grid {
        from_ms: 1,
        to_ms: 1,
        step_ms: 1,
    };
    let checked = plan.clone().check().unwrap();
    let (snap, cost) = metric_snapshot(&d.0, &checked, grid, &pace, true).unwrap();
    assert_eq!(cost.unwrap().bounds.samples, 2);
    assert!(snap.records.is_empty());
    assert_eq!(
        metric_snapshot(&d.0, &checked, grid, &pace, false)
            .unwrap()
            .0
            .records
            .len(),
        2
    );
    fs::remove_file(d.0.join(ROOT).join(d.manifest().frames[0].name())).unwrap();
    plan.limits.max_scanned_samples = 1;
    assert_eq!(
        metric_snapshot(&d.0, &plan.check().unwrap(), grid, &pace, false)
            .unwrap_err()
            .code,
        "max_scanned_samples"
    );
    let (damaged, _) = metric_snapshot(&d.0, &checked, grid, &pace, false).unwrap();
    assert!(
        damaged
            .losses
            .iter()
            .any(|g| g.from_ns == 100 && g.through_ns == 200)
    );
}

#[test]
fn records_of_a_wal_frame_are_not_each_a_series() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, (1..=200).map(|i| point(i * 1_000_000)).collect());
    assert!(d.manifest().frames.iter().all(|f| !f.block));
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), false);
    let mut plan: MetricPlanV1 = serde_json::from_str(r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    // One series over 200 steps, not 200 series.
    plan.limits.max_output_samples = 1000;
    let grid = Grid {
        from_ms: 1,
        to_ms: 200,
        step_ms: 1,
    };
    let (snap, cost) = metric_snapshot(&d.0, &plan.check().unwrap(), grid, &pace, false).unwrap();
    assert_eq!(snap.records.len(), 200);
    assert_eq!(cost.unwrap().bounds.series, 1);
}

/// A host has thousands of series. A query of one of them fits in the memory of
/// the `constrained` profile, before and after the records become a block.
#[test]
fn a_query_pays_for_the_series_that_it_selects() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let d = Temp::new();
    let mut w = d.writer();
    let others = (0..20_000).map(|i| {
        let mut s = point(i % 100 * 1_000_000 + 20);
        Arc::make_mut(&mut s.series).name = format!("other_{}", i % 2000).into();
        s
    });
    for chunk in others.collect::<Vec<_>>().chunks(5000) {
        append(&mut w, chunk.to_vec());
    }
    append(&mut w, (1..=100).map(|i| point(i * 1_000_000)).collect());
    let mut limits = ComputeLimits::default().resolve().unwrap();
    limits.max_memory_bytes = 32 << 20;
    limits.max_threads = 1;
    let pace = Pacer::new(limits, false);
    let mut plan: MetricPlanV1 = serde_json::from_str(r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    plan.limits.max_decoded_bytes = 64 << 10;
    let plan = plan.check().unwrap();
    let grid = Grid {
        from_ms: 1,
        to_ms: 100,
        step_ms: 1,
    };
    let ask = |explain| {
        let (view, series, cost) = metric_series(&d.0, &plan, grid, &pace, explain).unwrap();
        assert!(view.reasons.is_empty(), "{:?}", view.reasons);
        (series, cost.unwrap())
    };
    for sealed in [false, true] {
        if sealed {
            w.compact(B).unwrap();
        }
        assert_eq!(
            d.manifest().active_wal.is_none() && d.manifest().frames.iter().all(|f| f.block),
            sealed
        );
        let (series, cost) = ask(false);
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].len(), 100);
        assert_eq!(cost.bounds.series, 1);
        assert!(sealed || cost.bounds.samples == 100);
        let (none, explained) = ask(true);
        assert!(none.is_empty());
        assert_eq!(explained.intermediate_bytes, cost.intermediate_bytes);
    }
}

/// Stores with late, repeated and stale samples, restarts and changing bounds,
/// partly in blocks and partly in the log. What a query reads by series is what
/// the records of the whole store say.
#[test]
fn series_of_a_query_are_those_of_all_records() {
    use vela_compute::{
        Limits as ComputeLimits,
        metric::{MetricPlanV1, Reading, SeriesData},
    };
    let mut state = 7u64;
    let mut random = move |n: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % n
    };
    let mut kinds = [0; 3];
    for round in 0..40 {
        let d = Temp::new();
        let mut w = d.writer();
        for batch in 0..6 {
            let mut rows = vec![];
            for _ in 0..=random(300) {
                let which = random(9);
                let most = if random(5) == 0 { 60 } else { 3 };
                let late = random(most);
                let at = (100 + batch * 60 - late.min(90)) * 1_000_000;
                let marker = random(40) == 0;
                let histogram = |random: &mut dyn FnMut(u64) -> u64, odd: bool| {
                    let bounds = if odd { vec![1.] } else { vec![1., 2.5] };
                    let counts: Vec<_> = (0..=bounds.len()).map(|_| random(300)).collect();
                    V::Explicit(Box::new(vela_core::ExplicitHistogram {
                        count: counts.iter().sum(),
                        sum: (random(5) > 0).then(|| random(99) as f64 * 0.1),
                        min: (random(2) > 0).then_some(0.5),
                        max: None,
                        bounds,
                        bucket_counts: counts,
                    }))
                };
                let value = match which {
                    _ if marker => V::Stale,
                    0..3 => V::Int(random(1000).cast_signed() - 300),
                    3 => V::Double((random(1000) as f64 * 0.01).to_bits()),
                    4 => V::Double((random(1000) as f64).sqrt().to_bits()),
                    5 => V::Int(5),
                    // Only some stores have a series whose bounds change.
                    6 => histogram(&mut random, round % 3 == 0 && batch == 3),
                    _ => histogram(&mut random, false),
                };
                let mut s = sample(at, value);
                s.start_ns = if random(30) == 0 { at - 1 } else { 1 };
                let series = Arc::make_mut(&mut s.series);
                series.name = format!("m{}", which % 2).into();
                series
                    .labels
                    .insert("which".into(), which.to_string().into());
                if which >= 6 {
                    series.kind = Kind::Explicit(Temporality::Cumulative);
                }
                rows.push(s);
            }
            append(&mut w, rows);
            if batch < 5 && random(2) == 0 {
                w.compact(B).unwrap();
            }
        }
        for name in ["m0", "m1", "m.*"] {
            let op = if name == "m.*" { "=~" } else { "=" };
            let plan: MetricPlanV1 =
                serde_json::from_value(serde_json::json!({"version": 1, "nodes": [{
                    "op": "select",
                    "matchers": [{"key": "__name__", "op": op, "value": name}],
                }]}))
                .unwrap();
            let plan = plan.check().unwrap();
            let grid = Grid {
                from_ms: 450 + random(60),
                to_ms: 520 + random(60),
                step_ms: 1,
            };
            let from = (grid.from_ms.saturating_sub(plan.lookbehind())) * 1_000_000;
            let within = from..=grid.to_ms * 1_000_000;
            let mut limits = ComputeLimits::default().resolve().unwrap();
            limits.max_threads = 1 + random(4) as usize;
            let pace = Pacer::new(limits, false);
            let (_, found, _) = metric_series(&d.0, &plan, grid, &pace, false).unwrap();
            let mut expected = BTreeMap::<_, Vec<_>>::new();
            for Record { sample: s, .. } in d.read().records {
                if within.contains(&s.event_ns) && (op == "=~" || *s.series.name == *name) {
                    let key = serde_json::to_string(&s.series).unwrap();
                    let value = match s.value {
                        V::Explicit(mut h) => {
                            (h.min, h.max) = (None, None);
                            V::Explicit(h)
                        }
                        other => other,
                    };
                    let all = expected.entry(key).or_default();
                    all.push((s.event_ns, s.start_ns, value));
                }
            }
            let parts = |s: &Sample| (s.event_ns, s.start_ns, s.value.clone());
            let found: Vec<_> = found
                .iter()
                .map(|data| match data {
                    SeriesData::Samples(all) => {
                        kinds[0] += 1;
                        let without = |s: &Sample| {
                            let mut s = s.clone();
                            if let V::Explicit(h) = &mut s.value {
                                (h.min, h.max) = (None, None);
                            }
                            parts(&s)
                        };
                        (&all[0].series, all.iter().map(without).collect::<Vec<_>>())
                    }
                    SeriesData::Numbers(n) => {
                        kinds[1] += 1;
                        let value = |x| match x {
                            Reading::Stale => V::Stale,
                            Reading::Int(x) => V::Int(x),
                            Reading::Double(x) => V::Double(x),
                        };
                        let at = |i| (n.at_ns[i], n.start_ns.at(i), value(n.values[i]));
                        (&n.series, (0..n.len()).map(at).collect())
                    }
                    SeriesData::Distributions(all) => {
                        kinds[2] += 1;
                        (&all.series, all.samples().map(|s| parts(&s)).collect())
                    }
                })
                .map(|(s, all)| (serde_json::to_string(s).unwrap(), all))
                .collect();
            assert_eq!(found, expected.into_iter().collect::<Vec<_>>());
        }
    }
    assert!(kinds.iter().all(|n| *n > 10), "{kinds:?}");
}

#[test]
fn compaction_faults_preserve_late_sequence_ledger() {
    for stage in [
        "block",
        "block_synced",
        "compacted",
        "manifest",
        "manifest_synced",
        "current_dir_sync",
        "current_synced",
        "reclaim",
        "reclaimed",
    ] {
        let dir = Temp::new();
        let mut writer = dir.writer();
        append(&mut writer, vec![point(20), point(40)]);
        writer.compact(B).unwrap();
        append(&mut writer, vec![point(30), point(40)]);
        writer::CRASH.set(stage);
        let crash = std::panic::catch_unwind(move || writer.compact(B).unwrap());
        writer::CRASH.set("");
        assert!(crash.is_err(), "{stage}");
        let mut reopened = dir.writer();
        reopened.compact(B).unwrap();
        drop(reopened);
        let view = dir.read();
        assert_eq!(
            view.records.iter().map(Record::key).collect::<Vec<_>>(),
            [(20, 1), (30, 3), (40, 2), (40, 4)],
            "{stage}"
        );
        assert_eq!(view.synced_through.unwrap().sequence, 4);
    }
}

#[test]
fn in_order_seals_keep_disjoint_blocks_immutable() {
    let dir = Temp::new();
    let mut writer = dir.writer();
    append(&mut writer, vec![point(100)]);
    writer.compact(B).unwrap();
    let sealed = dir.manifest().frames[0].name();
    append(&mut writer, vec![point(200)]);
    writer.compact(B).unwrap();
    assert_eq!(dir.manifest().frames[0].name(), sealed);
    append(&mut writer, vec![point(150)]);
    writer.compact(B).unwrap();
    assert_eq!(dir.manifest().frames.len(), 3);
    assert_eq!(dir.manifest().frames[0].name(), sealed);
    assert_eq!(
        dir.read()
            .records
            .iter()
            .map(Record::key)
            .collect::<Vec<_>>(),
        [(100, 1), (150, 3), (200, 2)]
    );
}

const HOUR: u64 = 3_600_000_000_000;
const DAY: u64 = 24 * HOUR;
#[test]
fn threshold_spill_daily_reopen_and_prune() {
    let dir = Temp::new();
    let mut w = dir.writer();
    for i in 0..8 {
        let mut s = point(10 + i);
        Arc::make_mut(&mut s.series).scope = "x".repeat(4096);
        append(&mut w, vec![s]);
        w.compact(B).unwrap();
    }
    assert_eq!(dir.manifest().frames.len(), 8);
    let old = dir.manifest().generation;
    let tight = Budget {
        peak: w.bytes().unwrap() + serde_json::to_vec(&dir.manifest()).unwrap().len() as u64 + 260,
        ..B
    };
    assert!(
        w.maintain(Budget {
            peak: tight.peak + (2 << 20),
            ..tight
        })
        .is_err()
    );
    assert_eq!(dir.manifest().generation, old);
    w.maintain(B).unwrap();
    let m = dir.manifest();
    assert_eq!(m.frames.len(), 1);
    assert_eq!(m.frames[0].level, Some(1));
    let closed = Budget {
        now_ns: DAY + HOUR,
        ..B
    };
    w.maintain(Budget {
        now_ns: closed.now_ns - 1,
        ..B
    })
    .unwrap();
    assert_eq!(dir.manifest().generation, m.generation);
    w.maintain(closed).unwrap();
    assert_eq!(dir.manifest().frames[0].level, Some(2));
    w.append([Ok(point(16))], [], closed).unwrap();
    for _ in 0..3 {
        w.maintain(closed).unwrap();
    }
    let m = dir.manifest();
    assert_eq!(m.frames.len(), 1);
    assert_eq!(m.frames[0].level, Some(2));
    assert_eq!(dir.read().records.len(), 9);
    w.maintain(Budget {
        cutoff_ns: 18,
        ..closed
    })
    .unwrap();
    let m = dir.manifest();
    assert_eq!((m.pruned, m.pruned_through, m.high), (9, Some(17), 9));
}

#[test]
fn forced_compaction_merges_open_windows_and_removes_nothing() {
    const HOUR: u64 = 3_600_000_000_000;
    let dir = Temp::new();
    let mut w = dir.writer();
    w.quiet_ns = u64::MAX;
    // Every record but the last ones is older than the retention allows.
    let b = Budget {
        now_ns: 50 * HOUR,
        cutoff_ns: 0,
        ..B
    };
    for i in 0..9 {
        // Some reach into the next window.
        let hours = [
            1, 1, 2, 3, 3, 30, 48, 49, 49, 49, 49, 49, 49, 50, 50, 50, 50, 50,
        ];
        let rows = [2 * i, 2 * i + 1].map(|n| point(hours[n as usize] * HOUR + n));
        w.append(rows.map(Ok), [], b).unwrap();
        if i < 8 {
            w.compact(b).unwrap();
        }
    }
    let records = || {
        let all = dir.read().records;
        let mut all: Vec<_> = all.into_iter().map(|r| r.fingerprint().unwrap()).collect();
        all.sort_unstable();
        all
    };
    let before = records();
    assert_eq!(before.len(), 18);
    let levels = || {
        let frames = dir.manifest().frames;
        frames.iter().map(|f| f.level).collect::<Vec<_>>()
    };
    assert!(levels().iter().all(|l| *l == Some(0)) && levels().len() >= 8);

    // Without space it ends early, says so, and keeps all.
    let used = w.bytes().unwrap();
    for peak in [0, used, used + 1500] {
        let cutoff_ns = 49 * HOUR;
        let done = w.force_compact(Budget {
            peak,
            cutoff_ns,
            ..b
        });
        let done = done.unwrap();
        assert!(done.deferred.is_some(), "{peak}");
        assert_eq!(records(), before);
    }
    let cap = used / 2;
    let done = w
        .force_compact(Budget {
            peak: cap,
            cap,
            ..b
        })
        .unwrap();
    assert!(done.deferred.is_some());
    assert_eq!(records(), before);

    let cutoff_ns = 49 * HOUR;
    let done = w.force_compact(Budget { cutoff_ns, ..b }).unwrap();
    assert_eq!((done.waiting, done.deferred), (0, None));
    assert!(done.merged >= 5 && done.bytes_after < done.bytes_before);
    assert_eq!(records(), before);
    assert!(levels().iter().all(|l| l.unwrap() >= 1));
    let again = w.force_compact(b).unwrap();
    assert_eq!((again.merged, again.waiting), (0, 0));
    // The owner goes on as before.
    w.append([Ok(point(50 * HOUR + 99))], [], b).unwrap();
    drop(w);
    let mut w = dir.writer();
    assert_eq!(w.force_compact(b).unwrap().deferred, None);
    assert_eq!(records().len(), 19);
}

#[test]
fn force_straddling_partition_then_split_at_midnight() {
    let dir = Temp::new();
    let limits = Limits {
        block_width_ms: 5_000_000,
        late_window_ms: 1,
        ..Limits::default()
    };
    let mut w = Writer::open(&dir.0, EvidenceAccess::Private, limits, 10).unwrap();
    let b = Budget {
        now_ns: DAY + 1_000_000,
        ..B
    };
    w.append([Ok(point(DAY - 1)), Ok(point(DAY))], [], b)
        .unwrap();
    w.maintain(b).unwrap();
    w.maintain(b).unwrap();
    assert_eq!(dir.manifest().frames[0].level, Some(1));
    w.maintain(b).unwrap();
    let m = dir.manifest();
    assert_eq!(m.frames.len(), 2);
    assert_eq!((m.frames[0].level, m.frames[0].max_ns), (Some(2), DAY - 1));
    assert_eq!((m.frames[1].level, m.frames[1].min_ns), (Some(1), DAY));
    assert_eq!(dir.read().records.len(), 2);
}

#[test]
fn restart_at_each_publication_operation() {
    for level in 0..=2 {
        for stop in 1..100 {
            let d = Temp::new();
            let mut w = d.writer();
            append(
                &mut w,
                vec![
                    point(11),
                    point(10),
                    point(11),
                    point(B.now_ns + 300_000_000_001),
                ],
            );
            let b = Budget {
                now_ns: DAY + HOUR,
                ..B
            };
            for _ in 0..level {
                w.compact(b).unwrap();
            }
            let generation = d.manifest().generation;
            writer::STOP.set(stop);
            let crash = std::panic::catch_unwind(move || w.compact(b));
            writer::STOP.set(0);
            if let Ok(result) = crash {
                result.unwrap();
                assert!(stop > 25);
                break;
            }
            assert!(stop < 99);
            let m = d.manifest();
            assert!(m.generation == generation || m.generation == generation + 1);
            let mut recovered = d.writer();
            let view = d.read();
            assert_eq!(
                view.records.iter().map(Record::key).collect::<Vec<_>>(),
                [(10, 2), (11, 1), (11, 3)]
            );
            assert_eq!(view.losses.iter().map(|l| l.count).sum::<u64>(), 1);
            assert_eq!(
                append(&mut recovered, vec![point(12)])
                    .position
                    .unwrap()
                    .sequence,
                4
            );
        }
    }
}

fn publish_fixture(root: &Path, m: &Manifest) {
    let mut json = serde_json::to_value(m).unwrap();
    json["frames"][0].as_object_mut().unwrap().remove("format");
    let data = serde_json::to_vec(&json).unwrap();
    secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
    secure::atomic_write_private(
        &root.join("CURRENT"),
        &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
    )
    .unwrap();
}

#[test]
fn golden_mixed_store_and_pinned_reclamation() {
    let d = Temp::new();
    let root = d.0.join(ROOT);
    let mut w = d.writer();
    for t in 10..=12 {
        append(&mut w, vec![point(t)]);
        w.compact(B).unwrap();
    }
    drop(w);
    let mut m = d.manifest();
    let epoch = m.epoch.clone();
    // Seed a legacy format-1 WAL frame as the 4th frame (seq 4, t=13) to verify
    // mixed legacy v1 block + CLB3 block + legacy v1 WAL reading & pinned reclamation.
    m.active_wal = None;
    m.high = 4;
    let legacy_wal = seed_legacy_v1_wal(
        &root,
        m.generation,
        1,
        &[Record {
            sequence: 4,
            sample: point(13),
        }],
    );
    m.frames.push(legacy_wal);
    let mut golden = Sha256::new();
    for (i, f) in m.frames.iter_mut().enumerate() {
        let path = root.join(f.name());
        if i < 2 {
            let rows = f
                .rows(&root)
                .unwrap()
                .collect::<io::Result<Vec<_>>>()
                .unwrap();
            let data = codec::block(&rows).unwrap();
            let bytes = zstd::bulk::compress(&data, 1).unwrap();
            f.format = 1;
            f.level = None;
            f.digest = hash(&bytes);
            f.len = bytes.len() as u64;
            f.decoded = data.len();
            secure::atomic_write_private(&path, &bytes).unwrap();
        }
        golden.update(fs::read(path).unwrap());
    }
    publish_fixture(&root, &m);
    assert_eq!(d.read().coverage, Coverage::Complete);
    let mut w = d.writer();
    let b = Budget {
        now_ns: DAY + HOUR,
        ..B
    };
    let mut pinned = m
        .frames
        .iter()
        .map(|f| f.rows(&root).unwrap())
        .collect::<Vec<_>>();
    std::thread::scope(|s| {
        s.spawn(move || {
            for _ in 0..3 {
                w.maintain(b).unwrap();
            }
        });
    });
    let old = pinned
        .iter_mut()
        .flatten()
        .map(|r| r.unwrap().sequence)
        .collect::<Vec<_>>();
    assert_eq!(old, [1, 2, 3, 4]);
    let retired = root.join(m.frames[2].name());
    assert!(retired.exists());
    drop(pinned);
    drop(d.writer());
    assert!(!retired.exists());
    assert_eq!(d.manifest().frames.len(), 1);
    assert_eq!(d.manifest().epoch, epoch);
    assert_eq!(
        d.read()
            .records
            .iter()
            .map(|r| r.sequence)
            .collect::<Vec<_>>(),
        old
    );
    assert_eq!(
        format!("{:x}", golden.finalize()),
        "e167ff27fa5b097994ff9a93f2e108b53f247e16b373cabf6305e0fbd0d7750a"
    );
}

#[test]
fn corrupt_group_trailer_header_and_reauthenticated_footer() {
    let dir = Temp::new();
    let mut w = dir.writer();
    append(&mut w, vec![point(10), point(11)]);
    w.compact(B).unwrap();
    drop(w);
    let root = dir.0.join(ROOT);
    let f = dir.manifest().frames.remove(0);
    let path = root.join(f.name());
    let original = fs::read(&path).unwrap();
    let trailer = original.len() - 24;
    let offset = u64::from_le_bytes(original[trailer..trailer + 8].try_into().unwrap()) as usize;
    let damaged = |name: &str| {
        let snap = scoped(&dir.0, 10, 11, &[name.into()], None);
        assert_eq!(snap.coverage, Coverage::Partial);
        assert!(snap.records.is_empty());
        assert!(
            snap.reasons
                .iter()
                .any(|r| r == "missing or damaged raw frame")
        );
        assert_eq!(snap.sources_tried, [ROOT]);
    };
    for end in [0, 7, offset, trailer, original.len() - 1] {
        fs::write(&path, &original[..end]).unwrap();
        damaged("excluded");
    }
    for i in [
        0,
        4,
        6,
        8,
        offset - 1,
        offset,
        trailer,
        trailer + 8,
        trailer + 16,
    ] {
        let mut bad = original.clone();
        bad[i] ^= 1;
        fs::write(&path, bad).unwrap();
        damaged("requests");
        let view = dir.read();
        assert_eq!(view.coverage, Coverage::Partial);
        assert!(view.records.is_empty());
    }
    let data = zstd::bulk::decompress(&original[offset..trailer], MAX_FRAME).unwrap();
    let mut r = data.as_slice();
    for _ in 0..6 {
        codec::get(&mut r).unwrap();
    }
    let series_len = codec::get(&mut r).unwrap() as usize;
    let first_hash = data.len() - r.len() + series_len + 1;
    // Two 32-byte hashes, each with a one-element posting. Skip
    // directory count and group offset to reach its compressed length.
    let group_len = first_hash + 2 * 34 + 2;
    for i in [
        4,
        first_hash,
        first_hash + 33,
        group_len,
        group_len + 1,
        data.len() - 1,
    ] {
        let mut footer = data.clone();
        footer[i] ^= 1;
        let mut bytes = original[..offset].to_vec();
        let z = zstd::bulk::compress(&footer, 1).unwrap();
        bytes.extend(&z);
        for x in [offset, z.len(), footer.len()] {
            bytes.extend((x as u64).to_le_bytes());
        }
        let mut forged = f.clone();
        forged.len = bytes.len() as u64;
        forged.digest = Sha256::new()
            .chain_update(&bytes[..8])
            .chain_update(&bytes[offset..])
            .finalize()
            .into();
        fs::write(&path, bytes).unwrap();
        let mut manifest = dir.manifest();
        manifest.frames[0] = forged.clone();
        install_manifest(&root, &manifest);
        damaged("excluded");
        assert!(
            forged
                .rows(&root)
                .and_then(|mut rows| rows.try_for_each(|row| row.map(drop)))
                .is_err()
        );
    }
}

#[test]
fn exact_columns_flags_predictors_and_decimal() {
    for (values, tag) in [
        (vec![V::Int(i64::MIN), V::Int(i64::MAX), V::Int(0)], 1),
        (
            vec![
                V::Double(0.01f64.to_bits()),
                V::Double(0.02f64.to_bits()),
                V::Double(0.03f64.to_bits()),
            ],
            2,
        ),
        (
            vec![
                V::Double(0x7ff8_0000_0000_0042),
                V::Double(1 << 63),
                V::Double(0),
            ],
            3,
        ),
        (vec![V::Stale; 3], 0),
    ] {
        let rows = values
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                let mut s = sample([0, 1, u64::MAX][i], v);
                s.flags |= 0xffff_fffe;
                s.explicit_time = i == 1;
                s.received_ns = [u64::MAX, 0, 1][i];
                s.start_ns = s.received_ns;
                Record {
                    sequence: [u64::MAX, 1, 2][i],
                    sample: s,
                }
            })
            .collect::<Vec<_>>();
        let data = codec::binary::chunk(0, &rows);
        let mut bytes = data.as_slice();
        for _ in 0..14 {
            codec::get(&mut bytes).unwrap();
        }
        assert_eq!(bytes[14], tag);
        let mut b = &data[1..];
        let decoded = codec::binary::decode_chunk(&mut b, &rows[0].sample.series, 3).unwrap();
        assert!(b.is_empty());
        assert_eq!(
            serde_json::to_vec(&rows).unwrap(),
            serde_json::to_vec(&decoded).unwrap()
        );
    }
    assert!(codec::get(&mut &[128, 0][..]).is_err());
}

#[test]
fn sparse_sequence_spill_and_multiple_groups() {
    let dir = Temp::new();
    let w = dir.writer();
    let root = dir.0.join(ROOT);
    let rows = (1u64..=40000).map(|i| {
        Ok(Record {
            sequence: i * 4096,
            sample: sample(i, V::Double(i.wrapping_mul(0x9e37_79b9_7f4a_7c15))),
        })
    });
    let frame = block::write(&root, EvidenceAccess::Private, 1, 1, 2, B.peak, rows)
        .unwrap()
        .unwrap();
    assert!(frame.decoded > 256 << 10);
    let mut it = frame.rows(&root).unwrap();
    for i in 1..=40000 {
        assert_eq!(it.next().unwrap().unwrap().sequence, i * 4096);
    }
    assert!(it.next().is_none());
    drop(w);
}

#[test]
fn overlapping_copies_pruned_once() {
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    let mut w = dir.writer();
    append(&mut w, vec![point(10), point(11)]);
    w.compact(B).unwrap();
    drop(w);
    let mut m = dir.manifest();
    let mut f = m.frames[0].clone();
    let bytes = fs::read(root.join(f.name())).unwrap();
    f.file += 1;
    secure::atomic_write_private(&root.join(f.name()), &bytes).unwrap();
    m.frames.push(f);
    let data = serde_json::to_vec(&m).unwrap();
    secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
    secure::atomic_write_private(
        &root.join("CURRENT"),
        &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
    )
    .unwrap();
    let mut w = dir.writer();
    assert_eq!(dir.read().records.len(), 2);
    w.maintain(Budget { cutoff_ns: 12, ..B }).unwrap();
    assert_eq!(dir.manifest().pruned, 2);
    assert_eq!(
        append(&mut w, vec![point(12)]).position.unwrap().sequence,
        3
    );
}

#[test]
fn legacy_crossing_windows_are_published_together() {
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    let mut w = dir.writer();
    let b = Budget {
        now_ns: 2 * HOUR + 10,
        ..B
    };
    w.append([Ok(point(10)), Ok(point(HOUR)), Ok(point(2 * HOUR))], [], b)
        .unwrap();
    drop(w);
    let mut m = dir.manifest();
    m.active_wal = None;
    m.high = 3;
    let rows = vec![
        Record {
            sequence: 1,
            sample: point(10),
        },
        Record {
            sequence: 2,
            sample: point(HOUR),
        },
        Record {
            sequence: 3,
            sample: point(2 * HOUR),
        },
    ];
    let bytes = codec::block(&rows).unwrap();
    let compressed = zstd::bulk::compress(&bytes, 1).unwrap();
    let f = Frame {
        block: true,
        format: 1,
        level: None,
        generation: m.generation,
        file: 1,
        offset: 0,
        len: compressed.len() as u64,
        decoded: bytes.len(),
        digest: hash(&compressed),
        first: 1,
        last: 3,
        count: 3,
        min_ns: 10,
        max_ns: 2 * HOUR,
    };
    secure::atomic_write_private(&root.join(f.name()), &compressed).unwrap();
    m.frames = vec![f];
    publish_fixture(&root, &m);
    let mut w = dir.writer();
    w.maintain(b).unwrap();
    let after = dir.manifest();
    assert_eq!(after.generation, m.generation + 1);
    assert_eq!(
        after
            .frames
            .iter()
            .map(|f| (f.level, f.count))
            .collect::<Vec<_>>(),
        [(Some(1), 1), (Some(0), 1), (Some(0), 1)]
    );
    assert_eq!(dir.read().records.len(), 3);
}

#[test]
fn a_seal_never_takes_the_file_name_of_a_promotion() {
    const RUNS: u64 = 1 << 63;
    let d = Temp::new();
    let root = d.0.join(ROOT);
    let mut w = d.writer();
    append(&mut w, vec![point(11)]);
    // A promotion that began in this generation wrote one run, and goes on.
    let next = d.manifest().generation + 1;
    let run = |n: u64| root.join(format!("block-{next}-{}", RUNS + n));
    secure::atomic_write_private(&run(1), b"run").unwrap();
    w.compact(B).unwrap();
    let m = d.manifest();
    assert_eq!((m.generation, m.frames.len()), (next, 1));
    assert!(m.frames[0].file < RUNS, "{:?}", m.frames[0]);
    secure::atomic_write_private(&run(2), b"run").unwrap();
    drop(w);
    drop(d.writer());
    assert_eq!(d.manifest().damaged, 0);
    assert_eq!(d.read().records.len(), 1);
}

#[test]
fn promotion_yields_across_wal_commits_and_restart() {
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    let mut w = dir.writer();
    append(&mut w, vec![point(11)]);
    drop(w);
    let mut m = dir.manifest();
    m.active_wal = None;
    m.frames.clear();
    for i in 0..8 {
        let p = point(11);
        let rows = (1..=10000).map(|j| {
            Ok(Record {
                sequence: i * 10000 + j,
                sample: p.clone(),
            })
        });
        m.frames.push(
            block::write(
                &root,
                EvidenceAccess::Private,
                m.generation,
                i + 1,
                0,
                B.peak,
                rows,
            )
            .unwrap()
            .unwrap(),
        );
    }
    m.high = 80000;
    let data = serde_json::to_vec(&m).unwrap();
    secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
    secure::atomic_write_private(
        &root.join("CURRENT"),
        &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
    )
    .unwrap();
    let mut w = dir.writer();
    w.maintain(B).unwrap();
    assert_eq!(dir.manifest().generation, m.generation);
    assert_eq!(
        append(&mut w, vec![point(12)]).position.unwrap().sequence,
        80001
    );
    assert!(dir.manifest().active_wal.is_some());
    assert_eq!(dir.manifest().frames.len(), 8);
    drop(w);
    // A staged run from a previous incarnation is never a committed input.
    let mut w = dir.writer();
    let mut sequence = 80001;
    for _ in 0..10 {
        sequence += 1;
        assert_eq!(
            append(&mut w, vec![point(13)]).position.unwrap().sequence,
            sequence
        );
        assert_eq!(
            dir.manifest()
                .frames
                .iter()
                .filter(|f| f.level == Some(0))
                .count(),
            8
        );
        w.maintain(B).unwrap();
        if dir.manifest().frames.iter().any(|f| f.level == Some(1)) {
            break;
        }
    }
    let m = dir.manifest();
    assert_eq!(m.frames.iter().filter(|f| f.block).count(), 1);
    assert_eq!(m.frames[0].count, 80000);
    let view = dir.read();
    assert_eq!(view.coverage, Coverage::Complete);
    assert!(view.records.iter().map(|r| r.sequence).eq(1..=sequence));
    let closed = Budget {
        now_ns: DAY + HOUR,
        ..B
    };
    for _ in 0..16 {
        w.maintain(closed).unwrap();
        if dir.manifest().frames.iter().any(|f| f.level == Some(2)) {
            break;
        }
        sequence += 1;
        assert_eq!(
            w.append([Ok(point(closed.now_ns))], [], closed)
                .unwrap()
                .position
                .unwrap()
                .sequence,
            sequence
        );
    }
    assert_eq!(dir.manifest().frames[0].level, Some(2));
    assert_eq!(dir.read().records.len() as u64, sequence);
}

#[test]
fn streamed_time_window_keeps_scan_limits_and_bounds_retained_rows() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let d = Temp::new();
    let mut w = d.writer();
    let mut samples = vec![point(10); 5000];
    samples.push(point(50_000_000));
    samples.push(point(60_000_000));
    assert_eq!(append(&mut w, samples).accepted.len(), 5002);
    w.compact(B).unwrap();
    let mut plan:MetricPlanV1=serde_json::from_str(r#"{"version":1,"lookback_ms":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    plan.limits.max_intermediate_bytes = 512 << 10;
    let grid = Grid {
        from_ms: 50,
        to_ms: 50,
        step_ms: 1,
    };
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), false);
    let checked = plan.clone().check().unwrap();
    for explain in [true, false] {
        let (snap, cost) = metric_snapshot(&d.0, &checked, grid, &pace, explain).unwrap();
        let cost = cost.unwrap();
        assert_eq!(cost.bounds.samples, 5002);
        let f = &d.manifest().frames[0];
        let bytes = fs::read(d.0.join(ROOT).join(f.name())).unwrap();
        let footer = u64::from_le_bytes(bytes[bytes.len() - 8..].try_into().unwrap());
        assert_eq!(cost.bounds.decoded_bytes, f.decoded as u64 - footer);
        assert_eq!(cost.selected_series, 1);
        assert!(cost.intermediate_bytes <= 512 << 10);
        assert_eq!(snap.records.len(), usize::from(!explain));
    }
    let many = Grid {
        from_ms: 1,
        to_ms: 1,
        ..grid
    };
    assert_eq!(
        metric_snapshot(&d.0, &checked, many, &pace, false)
            .unwrap_err()
            .code,
        "max_intermediate_bytes"
    );
    plan.limits.max_scanned_samples = 5000;
    assert_eq!(
        metric_snapshot(&d.0, &plan.check().unwrap(), grid, &pace, false)
            .unwrap_err()
            .code,
        "max_scanned_samples"
    );
}

#[test]
fn golden_histogram_payloads_preserve_nan_and_signed_zero() {
    let nan = f64::from_bits(0x7ff8_0000_0000_0042);
    let mut exp = sample(
        10,
        V::Exponential(Box::new(vela_core::ExpHistogram {
            count: 5,
            scale: -2,
            zero_count: 1,
            zero_threshold: 0.125,
            sum: nan,
            min: -0.,
            max: 1.,
            positive: vela_core::Buckets {
                offset: -7,
                bucket_counts: vec![1, 2],
            },
            negative: vela_core::Buckets {
                offset: 2,
                bucket_counts: vec![1],
            },
        })),
    );
    Arc::make_mut(&mut exp.series).kind = Kind::Exponential(Temporality::Delta);
    let mut explicit = sample(
        10,
        V::Explicit(Box::new(vela_core::ExplicitHistogram {
            count: 2,
            sum: Some(-0.),
            min: None,
            max: Some(1.),
            bounds: vec![0.5],
            bucket_counts: vec![1, 1],
        })),
    );
    Arc::make_mut(&mut explicit.series).kind = Kind::Explicit(Temporality::Cumulative);
    for (sample, payload) in [
        (
            exp,
            vec![
                4, 3, 5, 66, 0, 0, 0, 0, 0, 248, 127, 0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0,
                240, 63, 1, 0, 0, 0, 0, 0, 0, 192, 63, 13, 2, 1, 2, 4, 1, 1,
            ],
        ),
        (
            explicit,
            vec![
                4, 2, 1, 0, 0, 0, 0, 0, 0, 0, 128, 0, 1, 0, 0, 0, 0, 0, 0, 240, 63, 1, 0, 0, 0, 0,
                0, 0, 224, 63, 2, 1, 1,
            ],
        ),
    ] {
        let mut row = Record {
            sequence: 1,
            sample,
        };
        row.sample.received_ns = 10;
        let series = row.sample.series.clone();
        let bytes = codec::binary::chunk(0, &[row]);
        assert_eq!(&bytes[..8], &[0, 1, 1, 10, 10, 1, 1, 0]);
        assert_eq!(bytes[8..], payload);
        let mut data = &bytes[1..];
        let rows = codec::binary::decode_chunk(&mut data, &series, 1).unwrap();
        assert!(data.is_empty());
        assert_eq!(codec::binary::chunk(0, &rows), bytes);
        let mut bad = bytes.clone();
        bad[6] = 3;
        assert!(codec::binary::decode_chunk(&mut &bad[1..], &series, 1).is_err());
        bad[6] = 1;
        bad[8] = 5;
        assert!(codec::binary::decode_chunk(&mut &bad[1..], &series, 1).is_err());
    }
}

#[test]
fn expired_partition_is_pruned_before_promotion_and_frees_catalog() {
    let dir = Temp::new();
    let mut w = Writer::open(
        &dir.0,
        EvidenceAccess::Private,
        Limits {
            max_series: 1,
            ..Limits::default()
        },
        10,
    )
    .unwrap();
    append(&mut w, vec![point(10)]);
    w.compact(B).unwrap();
    let b = Budget {
        now_ns: HOUR,
        cutoff_ns: 11,
        ..B
    };
    w.maintain(b).unwrap();
    let m = dir.manifest();
    assert!(m.frames.is_empty());
    assert_eq!(m.pruned_through, Some(10));
    let mut next = point(HOUR);
    Arc::make_mut(&mut next.series).name = "replacement".into();
    assert_eq!(w.append([Ok(next)], [], b).unwrap().accepted, [0]);
}

#[test]
fn manifest_rejects_invalid_format_level_and_offsets() {
    let dir = Temp::new();
    let mut w = dir.writer();
    append(&mut w, vec![point(10)]);
    w.compact(B).unwrap();
    drop(w);
    let root = dir.0.join(ROOT);
    let mut orig = dir.manifest();
    orig.active_wal = None;
    orig.high = 2;
    orig.frames.push(seed_legacy_v1_wal(
        &root,
        orig.generation,
        1,
        &[Record {
            sequence: 2,
            sample: point(11),
        }],
    ));
    for (index, format, level, offset) in [
        (0, 4, Some(0), 0),
        (0, 0, Some(0), 0),
        (0, 2, None, 0),
        (0, 2, Some(3), 0),
        (0, 2, Some(0), 1),
        (0, 3, None, 0),
        (0, 3, Some(3), 0),
        (0, 3, Some(0), 1),
        (1, 2, Some(0), 0),
        (1, 3, Some(0), 0),
        (1, 1, None, u64::MAX),
    ] {
        let mut m = orig.clone();
        let frame = &mut m.frames[index];
        frame.format = format;
        frame.level = level;
        frame.offset = offset;
        let data = serde_json::to_vec(&m).unwrap();
        secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
        secure::atomic_write_private(
            &root.join("CURRENT"),
            &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
        )
        .unwrap();
        assert!(Manifest::load(&root).is_err());
    }
}

#[test]
fn promotions_back_off_without_blocking_or_rebuilding_on_append() {
    for reason in [io::ErrorKind::StorageFull, io::ErrorKind::OutOfMemory] {
        let d = Temp::new();
        let limits = if reason == io::ErrorKind::OutOfMemory {
            Limits {
                max_series: 10,
                max_labels: 100,
                resident_bytes: 1 << 20,
                overlap_bytes: Some(4096),
                ..Limits::default()
            }
        } else {
            Limits::default()
        };
        let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 10).unwrap();
        for i in 0..8 {
            append(&mut w, vec![point(10 + i)]);
            w.compact(B).unwrap();
        }
        let tight = if reason == io::ErrorKind::StorageFull {
            Budget {
                peak: w.bytes().unwrap() + (1 << 20),
                ..B
            }
        } else {
            B
        };
        writer::CRASH.set("catalog_rebuild");
        assert_eq!(w.maintain(tight).unwrap_err().kind(), reason);
        let deferred = w.compaction_deferral().unwrap();
        assert_eq!(
            (deferred.level, deferred.start_ns, deferred.reason),
            (1, 0, reason)
        );
        let after = deferred.retry_after_ns;
        assert!(after > B.now_ns);
        for n in 9..=12 {
            assert_eq!(
                w.append([Ok(point(20))], [], tight)
                    .unwrap()
                    .position
                    .unwrap()
                    .sequence,
                n
            );
            w.maintain(Budget {
                now_ns: after - 1,
                ..tight
            })
            .unwrap();
            assert_eq!(w.compaction_deferral().unwrap().retry_after_ns, after);
        }
        if reason == io::ErrorKind::StorageFull {
            w.maintain(B).unwrap();
            assert!(w.compaction_deferral().is_none());
            assert_eq!(d.manifest().frames[0].level, Some(1));
        } else {
            assert_eq!(
                w.maintain(Budget {
                    now_ns: after,
                    ..tight
                })
                .unwrap_err()
                .kind(),
                reason
            );
            assert!(w.compaction_deferral().unwrap().retry_after_ns > after);
        }
        writer::CRASH.set("");
        assert_eq!(d.read().records.len(), 12);
    }
}

#[test]
fn retryable_rollback_restores_catalog_and_manifest_without_rebuild() {
    let d = Temp::new();
    let limits = Limits {
        max_series: 2,
        overlap_chunks: Some(1),
        ..Limits::default()
    };
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, 10).unwrap();
    append(&mut w, vec![point(20)]);
    let before = w.bytes().unwrap();
    writer::CRASH.set("catalog_rebuild");
    writer::FAIL.set("wal");
    let mut other = point(25);
    Arc::make_mut(&mut other.series).name = "discarded".into();
    assert!(matches!(
        w.append([Ok(point(100)), Ok(point(90)), Ok(other)], [], B),
        Err(WriteError::Retryable(_))
    ));
    assert_eq!(w.bytes().unwrap(), before);
    writer::FAIL.set("manifest_synced");
    assert!(w.compact(B).is_err());
    assert_eq!(w.bytes().unwrap(), before);
    writer::FAIL.set("");
    let mut accepted = point(30);
    Arc::make_mut(&mut accepted.series).name = "accepted".into();
    let outcome = append(&mut w, vec![point(21), point(19), accepted]);
    assert_eq!(outcome.accepted, [0, 1, 2]);
    assert_eq!(outcome.position.unwrap().sequence, 4);
    writer::CRASH.set("");
    assert_eq!(d.read().coverage, Coverage::Complete);
}

fn install_manifest(root: &Path, m: &Manifest) {
    let data = serde_json::to_vec(m).unwrap();
    secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
    secure::atomic_write_private(
        &root.join("CURRENT"),
        &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
    )
    .unwrap();
}

#[test]
fn daily_time_admission_reads_only_intersecting_groups() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    append(&mut dir.writer(), vec![point(10)]);
    let mut m = dir.manifest();
    m.active_wal = None;
    // One observation per half-second. Distinct identities force the
    // selective cursor to advance past dictionary entries in skipped groups.
    m.high = 150_000;
    let mut s = point(10);
    let rows = (1..=m.high).map(|sequence| {
        if sequence % 1000 == 1 {
            Arc::make_mut(&mut s.series)
                .labels
                .insert("slot".into(), format!("{:04}", sequence / 1000).into());
        }
        s.event_ns = sequence * 500_000_000;
        Ok(Record {
            sequence,
            sample: s.clone(),
        })
    });
    let f = block::write(
        &root,
        EvidenceAccess::Private,
        m.generation,
        1,
        2,
        B.peak,
        rows,
    )
    .unwrap()
    .unwrap();
    m.frames = vec![f.clone()];
    install_manifest(&root, &m);
    let mut plan:MetricPlanV1=serde_json::from_str(r#"{"version":1,"lookback_ms":300000,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    plan.limits.max_scanned_samples = 40_000;
    plan.limits.max_decoded_bytes = 256 << 10;
    let grid = Grid {
        from_ms: 75_000_000,
        to_ms: 75_000_000,
        step_ms: 1,
    };
    let checked = plan.check().unwrap();
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), true);
    let path = root.join(f.name());
    let mut bytes = fs::read(&path).unwrap();
    let trailer = bytes.len() - 24;
    let offset = u64::from_le_bytes(bytes[trailer..trailer + 8].try_into().unwrap()) as usize;
    let mut at = 8;
    let mut last = (0, 0, 0);
    while at < offset {
        let len = zstd::zstd_safe::find_frame_compressed_size(&bytes[at..offset]).unwrap();
        let group = zstd::bulk::decompress(&bytes[at..at + len], 256 << 10).unwrap();
        last = (at, len, group.len());
        at += len;
    }
    assert!(last.0 > 8);
    bytes[8] ^= 1;
    fs::write(&path, &bytes).unwrap();
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    let (view, cost) = metric_snapshot(&dir.0, &checked, grid, &pace, false).unwrap();
    let bounds = cost.unwrap().bounds;
    assert!(bounds.samples < 40_000 && bounds.samples >= 601);
    assert_eq!(bounds.decoded_bytes, last.2 as u64);
    assert_eq!(view.coverage, Coverage::Complete);
    assert!(
        view.records
            .iter()
            .map(|r| r.sequence)
            .eq(149_400..=150_000)
    );
    block::READ_GROUPS.with_borrow(|reads| assert_eq!(reads, &[(last.0 as u64, last.1 as u64)]));
    assert_eq!(dir.read().coverage, Coverage::Partial);
    bytes[last.0] ^= 1;
    fs::write(path, bytes).unwrap();
    let damaged = metric_snapshot(&dir.0, &checked, grid, &pace, false)
        .unwrap()
        .0;
    assert_eq!(damaged.coverage, Coverage::Partial);
    assert!(damaged.records.is_empty());
}

#[test]
fn excluded_interleaved_runs_and_overlaps_are_verified() {
    let d = Temp::new();
    let root = d.0.join(ROOT);
    append(&mut d.writer(), vec![point(10)]);
    let mut m = d.manifest();
    m.active_wal = None;
    let make = |id, items: &[(u64, u64)]| {
        let rows = items.iter().map(|&(sequence, t)| {
            Ok(Record {
                sequence,
                sample: point(t),
            })
        });
        block::write(&root, EvidenceAccess::Private, 1, id, 1, B.peak, rows)
            .unwrap()
            .unwrap()
    };
    m.high = 4;
    m.frames = vec![make(1, &[(1, 10), (3, 11)]), make(2, &[(2, 20), (4, 21)])];
    install_manifest(&root, &m);
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    let view = read_raw(&d.0, 20, 21);
    assert_eq!(view.coverage, Coverage::Complete);
    assert_eq!(view.records.len(), 2);
    block::READ_GROUPS.with_borrow(|reads| assert_eq!(reads.len(), 1));
    m.frames.push(make(3, &[(1, 10)]));
    install_manifest(&root, &m);
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    assert_eq!(read_raw(&d.0, 20, 21).coverage, Coverage::Complete);
    block::READ_GROUPS.with_borrow(|reads| assert_eq!(reads.len(), 3));
    m.frames[2] = make(4, &[(1, 25)]);
    install_manifest(&root, &m);
    assert_eq!(read_raw(&d.0, 20, 21).coverage, Coverage::Partial);
    // Total frame count matches high, but one ID appears twice and one is absent.
    m.frames[2] = make(5, &[(1, 10)]);
    m.high = 5;
    install_manifest(&root, &m);
    assert_eq!(read_raw(&d.0, 20, 21).coverage, Coverage::Partial);
}

#[test]
fn repeated_block_fingerprints_cross_batch_boundary() {
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    append(&mut dir.writer(), vec![point(10)]);
    let mut m = dir.manifest();
    m.active_wal = None;
    m.high = 8200;
    m.frames = (1..=2)
        .map(|file| {
            let rows = (1..=m.high).map(|sequence| {
                Ok(Record {
                    sequence,
                    sample: point(10 + sequence * 2 + u64::from(file == 2 && sequence == 8193)),
                })
            });
            block::write(
                &root,
                EvidenceAccess::Private,
                m.generation,
                file,
                1,
                B.peak,
                rows,
            )
            .unwrap()
            .unwrap()
        })
        .collect();
    install_manifest(&root, &m);
    let view = dir.read();
    assert_eq!(view.coverage, Coverage::Partial);
    assert_eq!(view.records.len(), 8199);
    assert!(view.records.iter().all(|r| r.sequence != 8193));
    assert!(view.reasons.iter().any(|s| s == "conflicting raw sequence"));
}

#[test]
fn interleaved_index_passes_preserve_group_exclusions() {
    let d = Temp::new();
    let root = d.0.join(ROOT);
    append(&mut d.writer(), vec![point(10)]);
    let mut m = d.manifest();
    m.active_wal = None;
    m.high = 80_000;
    m.frames = (1..=2)
        .map(|file| {
            let mut sample = point(10);
            let rows = (file..=m.high).step_by(2).map(|sequence| {
                sample.event_ns = 10 + sequence;
                Ok(Record {
                    sequence,
                    sample: sample.clone(),
                })
            });
            block::write(
                &root,
                EvidenceAccess::Private,
                m.generation,
                file,
                1,
                B.peak,
                rows,
            )
            .unwrap()
            .unwrap()
        })
        .collect();
    install_manifest(&root, &m);
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    let view = read_raw(&d.0, 80_009, 80_010);
    assert_eq!(view.coverage, Coverage::Complete);
    assert!(view.records.iter().map(|r| r.sequence).eq(79_999..=80_000));
    block::READ_GROUPS.with_borrow(|reads| assert_eq!(reads.len(), 2));
}

#[test]
fn out_of_window_v1_frames_are_not_charged_or_read() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    append(&mut dir.writer(), vec![point(1_000_000)]);
    let mut m = dir.manifest();
    m.active_wal = None;
    // Legacy v1 block at t=1_000_000..=1_000_009 (10 samples, disjoint sequences 1..=10).
    let legacy_rows: Vec<Record> = (1..=10)
        .map(|sequence| Record {
            sequence,
            sample: point(1_000_000 + sequence - 1),
        })
        .collect();
    let legacy_data = codec::block(&legacy_rows).unwrap();
    let legacy_bytes = zstd::bulk::compress(&legacy_data, 1).unwrap();
    let legacy = Frame {
        block: true,
        format: 1,
        level: None,
        generation: m.generation,
        file: 1,
        offset: 0,
        len: legacy_bytes.len() as u64,
        decoded: legacy_data.len(),
        digest: hash(&legacy_bytes),
        first: 1,
        last: 10,
        count: 10,
        min_ns: 1_000_000,
        max_ns: 1_000_009,
    };
    fs::write(root.join(legacy.name()), &legacy_bytes).unwrap();
    // Intersecting CLB2 block at t=9_999_000_000..=9_999_000_001 (2 samples, sequences 11..=12).
    let clb2_rows = (11..=12).map(|sequence| {
        Ok(Record {
            sequence,
            sample: point(9_999_000_000 + sequence - 11),
        })
    });
    let clb2 = block::write(
        &root,
        EvidenceAccess::Private,
        m.generation,
        11,
        1,
        B.peak,
        clb2_rows,
    )
    .unwrap()
    .unwrap();
    m.high = 12;
    m.frames = vec![legacy.clone(), clb2];
    install_manifest(&root, &m);

    // Corrupt the out-of-window legacy v1 block to prove narrow query never opens/decodes it.
    fs::write(root.join(legacy.name()), b"corrupt").unwrap();

    let mut plan: MetricPlanV1 = serde_json::from_str(
        r#"{"version":1,"lookback_ms":1000,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#,
    )
    .unwrap();
    plan.limits.max_scanned_samples = 4;
    let grid = Grid {
        from_ms: 10_000,
        to_ms: 10_000,
        step_ms: 1_000,
    };
    let checked = plan.check().unwrap();
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), true);
    let (view, cost) = metric_snapshot(&dir.0, &checked, grid, &pace, false).unwrap();
    let bounds = cost.unwrap().bounds;
    assert_eq!(bounds.samples, 2);
    assert_eq!(view.coverage, Coverage::Complete);
    assert!(view.records.iter().map(|r| r.sequence).eq(11..=12));
    // Full-range read still intersects and detects the corrupted legacy v1 block.
    assert_eq!(dir.read().coverage, Coverage::Partial);
}

#[test]
fn indexed_mixed_store_matches_scan_and_skips_payload_ranges() {
    use vela_compute::{
        Limits as ComputeLimits,
        metric::{Matcher, MetricPlanV1, Node},
    };
    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    let mut w = dir.writer();
    append(&mut w, vec![point(2_000_000)]);
    w.compact(B).unwrap();
    drop(w);
    let mut m = dir.manifest();
    m.active_wal = None;
    let f = &mut m.frames[0];
    let data = codec::block(&[Record {
        sequence: 1,
        sample: point(2_000_000),
    }])
    .unwrap();
    let bytes = zstd::bulk::compress(&data, 1).unwrap();
    f.format = 1;
    f.level = None;
    f.decoded = data.len();
    f.len = bytes.len() as u64;
    f.digest = hash(&bytes);
    fs::write(root.join(f.name()), bytes).unwrap();
    // Include a legacy v1 WAL frame (seq 2) alongside v1 block, CLB2, and CLB3.
    m.frames.push(seed_legacy_v1_wal(
        &root,
        m.generation,
        1,
        &[Record {
            sequence: 2,
            sample: point(3_000_000),
        }],
    ));

    // Every hash collides, including across domains. Even/odd runs alternate
    // between files, so both membership and skipped counts matter.
    block::COLLIDE.set(true);
    let mut seed = 731u64;
    for file in 3..=4 {
        let mut rows = vec![];
        for i in 0..60 {
            let mut s = point(4_000_000);
            let series = Arc::make_mut(&mut s.series);
            series.name = format!("metric_{}", i / 20).into();
            series.service = format!("svc_{}", i / 10 % 2).into();
            series.labels.insert("id".into(), format!("{i:02}").into());
            if i % 2 == 1 {
                series.labels.insert("zone".into(), (i % 3).into());
            }
            for j in 0..800 {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                s.event_ns += 100_000 + seed % 1000;
                s.value = V::Double((seed >> 12) | (1023 << 52));
                rows.push(Record {
                    sequence: file + 2 * (i * 800 + j),
                    sample: s.clone(),
                });
            }
        }
        let written = if file == 3 {
            block::write_v2(
                &root,
                EvidenceAccess::Private,
                1,
                file,
                2,
                B.peak,
                rows.into_iter().map(Ok),
            )
        } else {
            block::write(
                &root,
                EvidenceAccess::Private,
                1,
                file,
                2,
                B.peak,
                rows.into_iter().map(Ok),
            )
        };
        m.frames.push(written.unwrap().unwrap());
    }
    m.high = 96_002;
    publish_fixture(&root, &m);
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    let mut oracle = dir.read();
    oracle.records.retain(|r| r.sample.event_ns <= 10_000_000);
    assert_eq!(oracle.coverage, Coverage::Complete);
    let ranges = block::READ_GROUPS.take();
    assert!(ranges.len() >= 4);
    let grid = Grid {
        from_ms: 10,
        to_ms: 10,
        step_ms: 1,
    };
    let select = |terms: &[(&str, &str, &str)]| Node {
        op: "select".into(),
        matchers: terms
            .iter()
            .map(|&(k, o, v)| Matcher {
                key: k.into(),
                op: o.into(),
                value: v.into(),
            })
            .collect(),
        ..Node::default()
    };
    let exact = select(&[
        ("__name__", "=", "metric_2"),
        ("__service__", "=", "svc_1"),
        ("id", "=", "59"),
    ]);
    let typed = select(&[("zone", "=", "1"), ("id", "=~", "0[1-9]")]);
    let absent = select(&[
        ("zone", "=", ""),
        ("__name__", "=", "metric_0"),
        ("id", "!=", "02"),
    ]);
    let union = Node {
        op: "or".into(),
        args: vec![0, 1],
        ..Node::default()
    };
    for nodes in [
        vec![exact.clone()],
        vec![typed.clone()],
        vec![absent.clone()],
        vec![exact.clone(), typed, union.clone()],
        vec![
            absent,
            select(&[("__name__", "=~", "requests|metric_2"), ("id", "!~", ".+")]),
            union,
        ],
    ] {
        let mut plan = MetricPlanV1::new(nodes);
        plan.lookback_ms = 9;
        let checked = plan.check().unwrap();
        let exhaustive = Pacer::new(
            ComputeLimits {
                profile: Some("performance".into()),
                ..ComputeLimits::default()
            }
            .resolve()
            .unwrap(),
            true,
        );
        let evaluate = |snap: &Snapshot, pace: &Pacer| {
            let mut data = snap.evidence();
            let samples = || snap.records.iter().map(|r| r.sample.clone());
            data.catalog(&checked, samples(), pace).unwrap();
            assert!(!data.exhausted);
            let counts = data
                .series
                .iter()
                .map(|(k, v)| (k.clone(), v.len()))
                .collect::<BTreeMap<_, _>>();
            let mut data = snap.evidence();
            data.load(&checked, samples(), pace).unwrap();
            let mut result = checked.run(grid, &data, pace).unwrap();
            assert!(!result.truncated);
            result.throttled_ms = 0;
            (counts, serde_json::to_value(result).unwrap())
        };
        let expected = evaluate(&oracle, &exhaustive);
        for profile in ["constrained", "performance"] {
            let pace = Pacer::new(
                ComputeLimits {
                    profile: Some(profile.into()),
                    ..ComputeLimits::default()
                }
                .resolve()
                .unwrap(),
                true,
            );
            block::READ_GROUPS.with_borrow_mut(Vec::clear);
            let (snap, cost) = metric_snapshot(&dir.0, &checked, grid, &pace, false).unwrap();
            assert_eq!(snap.coverage, oracle.coverage);
            assert_eq!(snap.reasons, oracle.reasons);
            assert_eq!(evaluate(&snap, &pace), expected);
            if checked.plan.nodes == [exact.clone()] {
                let reads = block::READ_GROUPS.take();
                assert_eq!(reads.len(), 2);
                assert!(reads.iter().all(|r| r.0 > 8 && ranges.contains(r)));
                assert_eq!(snap.records.len(), 118);
                assert!(cost.unwrap().bounds.samples < m.high);
            }
        }
    }
    let mut plan = MetricPlanV1::new(vec![exact]);
    plan.lookback_ms = 9;
    let checked = plan.check().unwrap();
    let pace = Pacer::new(
        ComputeLimits {
            profile: Some("performance".into()),
            ..ComputeLimits::default()
        }
        .resolve()
        .unwrap(),
        true,
    );
    let read = || {
        metric_snapshot(&dir.0, &checked, grid, &pace, false)
            .unwrap()
            .0
    };
    let path = root.join(m.frames[2].name());
    let mut bytes = fs::read(&path).unwrap();
    bytes[8] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(read().coverage, Coverage::Complete);
    assert_eq!(dir.read().coverage, Coverage::Partial);
    bytes[8] ^= 1;
    fs::write(&path, &bytes).unwrap();
    // A duplicate outside the predicate still forces payload verification.
    for (file, t) in [(5, 2_000_000), (6, 3_000_000)] {
        let record = Record {
            sequence: 1,
            sample: point(t),
        };
        m.frames.push(
            block::write(
                &root,
                EvidenceAccess::Private,
                1,
                file,
                0,
                B.peak,
                [Ok(record)].into_iter(),
            )
            .unwrap()
            .unwrap(),
        );
        install_manifest(&root, &m);
        let snap = read();
        assert_eq!(
            snap.coverage,
            if file == 5 {
                Coverage::Complete
            } else {
                Coverage::Partial
            }
        );
        if file == 6 {
            assert!(snap.reasons.iter().any(|r| r == "conflicting raw sequence"));
        }
        m.frames.pop();
    }
    m.high += 1;
    install_manifest(&root, &m);
    assert_eq!(read().coverage, Coverage::Partial);
    block::COLLIDE.set(false);
}

#[test]
fn distinct_series_limit_unions_overlapping_dictionaries() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};
    let dir = Temp::new();
    let mut writer = dir.writer();
    let mut plan: MetricPlanV1 = serde_json::from_str(r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#).unwrap();
    plan.limits.max_selected_series = 50;
    let checked = plan.check().unwrap();
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), false);
    let grid = Grid {
        from_ms: 1,
        to_ms: 1,
        step_ms: 1,
    };
    for start in 0..=1 {
        let rows = (start..start + 50)
            .map(|i| {
                let mut row = point(100 + start);
                Arc::make_mut(&mut row.series)
                    .labels
                    .insert("host.id".into(), i.to_string().into());
                row
            })
            .collect();
        append(&mut writer, rows);
        writer.compact(B).unwrap();
        let result = metric_snapshot(&dir.0, &checked, grid, &pace, true);
        if start == 0 {
            assert_eq!(result.unwrap().1.unwrap().selected_series, 50);
        } else {
            let err = result.unwrap_err();
            assert_eq!(err.code, "max_selected_series");
            assert_eq!((err.estimate, err.limit), (Some(51), Some(50)));
        }
    }

    // No scrape evidence is present. Gap inspection can authenticate the
    // directories and run union without touching a single sample group.
    block::READ_GROUPS.with_borrow_mut(Vec::clear);
    let gaps = visit_diagnostic(&dir.0, &checked, grid, &pace, true, |_, _| unreachable!())
        .unwrap()
        .unwrap();
    assert_eq!(gaps.coverage, Coverage::Complete);
    assert!(block::READ_GROUPS.take().is_empty());
    let mut plan = checked.plan;
    plan.limits.max_selected_series = 51;
    plan.limits.max_scanned_samples = 99;
    assert_eq!(
        metric_snapshot(&dir.0, &plan.check().unwrap(), grid, &pace, false)
            .unwrap_err()
            .code,
        "max_scanned_samples"
    );
}

/// Requests of the group test: some accepted, some expired, one with a
/// decode loss of its own.
fn group_requests() -> Vec<(Vec<Sample>, Vec<Loss>)> {
    (0..20u64)
        .map(|i| {
            let mut rows = vec![point(100 + i), point(5)];
            if i % 3 == 0 {
                let mut other = point(200 + i);
                Arc::make_mut(&mut other.series).name = format!("series-{i}").into();
                rows.push(other);
            }
            let losses = if i == 7 {
                vec![Loss {
                    source: "decoder".into(),
                    cause: "malformed".into(),
                    from_ns: 50,
                    through_ns: 50,
                    count: 2,
                }]
            } else {
                vec![]
            };
            (rows, losses)
        })
        .collect()
}

fn summary(o: &Outcome) -> (Vec<usize>, u64, Option<String>) {
    (o.accepted.clone(), o.rejected, o.reason.clone())
}

#[test]
fn group_commit_matches_sequential_commits() {
    let requests = group_requests();
    let one = Temp::new();
    let mut w = one.writer();
    let sequential: Vec<_> = requests
        .iter()
        .map(|(rows, losses)| {
            w.append(rows.iter().cloned().map(Ok), losses.clone(), B)
                .unwrap()
        })
        .collect();

    let group = Temp::new();
    let mut w = group.writer();
    let mut members = requests
        .iter()
        .map(|(rows, losses)| (rows.iter().cloned().map(Ok), losses.clone()));
    let first = w.append_group(&mut members, B).unwrap();
    // One publication for the first MAX_GROUP requests; the rest wait.
    assert_eq!(first.len(), MAX_GROUP);
    assert_eq!(group.manifest().generation, 1);
    assert!(group.manifest().active_wal.is_some());
    assert!(group.manifest().frames.is_empty());
    let position = first[0].position.clone().unwrap();
    assert!(first.iter().all(|o| o.position.as_ref() == Some(&position)));
    assert_eq!(
        position.sequence,
        sequential[MAX_GROUP - 1]
            .position
            .as_ref()
            .unwrap()
            .sequence
    );
    let rest = w.append_group(&mut members, B).unwrap();
    assert_eq!(rest.len(), requests.len() - MAX_GROUP);
    assert!(members.next().is_none());
    assert_eq!(w.used().unwrap(), w.bytes().unwrap());

    let grouped: Vec<_> = first.iter().chain(&rest).map(summary).collect();
    assert_eq!(grouped, sequential.iter().map(summary).collect::<Vec<_>>());
    let (a, b) = (one.read(), group.read());
    assert_eq!(
        serde_json::to_value(&a.records).unwrap(),
        serde_json::to_value(&b.records).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&a.losses).unwrap(),
        serde_json::to_value(&b.losses).unwrap()
    );
    assert_eq!((a.coverage, a.reasons), (b.coverage, b.reasons));

    // Many consecutive batches continue appending cleanly into a single WAL2 segment.
    let d = Temp::new();
    let mut w = d.writer();
    for i in 0..60 {
        append(&mut w, vec![point(1_000 + i)]);
    }
    let mut members = (0..10u64).map(|i| ([Ok(point(2_000 + i))], []));
    assert_eq!(w.append_group(&mut members, B).unwrap().len(), 10);
}

#[test]
fn group_commit_isolates_retryable_failures() {
    // 1. Pre-write `wal` failure on an active WAL2 is Retryable and leaves nothing behind.
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(10)]);
    let before = w.bytes().unwrap();
    let generation = d.manifest().generation;
    writer::FAIL.set("wal");
    let mut members = (0..3u64).map(|i| ([Ok(point(20 + i))], []));
    let failure = w.append_group(&mut members, B);
    writer::FAIL.set("");
    assert!(matches!(failure, Err(WriteError::Retryable(_))));
    assert_eq!(w.bytes().unwrap(), before);
    assert_eq!(d.manifest().generation, generation);
    assert_eq!(d.read().records.len(), 1);
    // Committed alone, each member gets the outcome it would have had.
    for i in 0..3u64 {
        let outcome = append(&mut w, vec![point(20 + i)]);
        assert_eq!(outcome.accepted, [0]);
        assert_eq!(outcome.position.unwrap().sequence, i + 2);
    }
    // 2. Pre-CURRENT manifest failures on `ensure_wal2` are Retryable too.
    for stage in ["manifest", "manifest_synced"] {
        let d = Temp::new();
        let mut w = d.writer();
        writer::FAIL.set(stage);
        let mut members = (0..3u64).map(|i| ([Ok(point(20 + i))], []));
        let failure = w.append_group(&mut members, B);
        writer::FAIL.set("");
        assert!(matches!(failure, Err(WriteError::Retryable(_))), "{stage}");
        assert!(d.read().records.is_empty(), "{stage}");
    }
    // 3. An interruption on WAL2 group commit leaves each member whole or out (with torn-tail gap).
    for stage in ["wal", "short_wal", "wal_written", "wal_synced"] {
        let d = Temp::new();
        let mut w = d.writer();
        append(&mut w, vec![point(10)]);
        writer::CRASH.set(stage);
        let interrupted = std::panic::catch_unwind(move || {
            let mut members = (0..3u64).map(|i| ([Ok(point(20 + i))], []));
            w.append_group(&mut members, B).unwrap();
        });
        writer::CRASH.set("");
        assert!(interrupted.is_err(), "{stage}");
        let count = match stage {
            "wal" => 1,
            // Half of the bytes: the frame of the first member is complete.
            "short_wal" => 2,
            _ => 4,
        };
        assert_eq!(d.read().records.len(), count, "{stage}");
        let mut w = d.writer();
        assert_eq!(
            append(&mut w, vec![point(30)]).position.unwrap().sequence,
            count as u64 + 1
        );
    }
}

#[test]
fn reordering_within_the_wal_is_not_overlap() {
    let d = Temp::new();
    let limits = Limits {
        overlap_chunks: Some(1),
        ..Limits::default()
    };
    let open = || Writer::open(&d.0, EvidenceAccess::Private, limits.clone(), 10).unwrap();
    let mut w = open();
    // Consecutive batches of one series arrive out of order, as from
    // concurrent exporters; the WAL sorts them when it is sealed.
    for batch in [3u64, 1, 2, 0] {
        let rows = (0..20).map(|i| point(1_000 + batch * 100 + i)).collect();
        assert_eq!(append(&mut w, rows).rejected, 0, "{batch}");
    }
    // A restart rebuilds the same state from the WAL.
    drop(w);
    let mut w = open();
    assert_eq!(append(&mut w, vec![point(1_050)]).rejected, 0);
    w.compact(B).unwrap();
    let view = d.read();
    assert_eq!(view.records.len(), 81);
    assert!(view.losses.is_empty());
    // Before the sealed head, a sample overlaps blocks and is bounded.
    let late = append(&mut w, vec![point(1_060), point(1_070)]);
    assert_eq!(late.accepted, [0]);
    assert_eq!(late.reason.as_deref(), Some("raw overlap limit"));
    drop(w);
    let mut w = open();
    assert_eq!(
        append(&mut w, vec![point(1_080)]).reason.as_deref(),
        Some("raw overlap limit")
    );
    // After the head, nothing is late.
    assert_eq!(append(&mut w, vec![point(2_000)]).rejected, 0);
}

#[test]
fn unset_overlap_bounds_fit_the_resident_budget() {
    let limits = Limits::default();
    assert_eq!(
        (limits.overlap_bytes(), limits.overlap_chunks()),
        (8 << 20, 8192)
    );
    limits.validate().unwrap();
    // Configurations that were valid with the earlier fixed defaults stay valid.
    for resident in [18 << 20, 20 << 20, 24 << 20] {
        let limits = Limits {
            resident_bytes: resident,
            ..Limits::default()
        };
        limits.validate().unwrap();
        assert!(limits.overlap_bytes() >= 2 << 20);
    }
    let limits = Limits {
        overlap_bytes: Some(512),
        ..Limits::default()
    };
    limits.validate().unwrap();
    assert_eq!(limits.overlap_chunks(), 512);
    for invalid in [Some(0), Some(64 << 20)] {
        let limits = Limits {
            overlap_bytes: invalid,
            ..Limits::default()
        };
        assert!(limits.validate().is_err());
    }
}

#[test]
fn metric_planner_narrows_wal_and_admits_multi_thousand_series_range_queries() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};

    let d = Temp::new();
    let limits = Limits {
        max_series: 16_000,
        max_labels: 16_000,
        resident_bytes: 32 << 20,
        ..Limits::default()
    };
    let base_ns = 1_700_000_000_u64 * 1_000_000_000;
    let mut w = Writer::open(&d.0, EvidenceAccess::Private, limits, base_ns).unwrap();

    // Build 3,500+ series:
    // - 20 instances x 16 CPUs x 8 modes = 2,560 `node_cpu_seconds_total` counter series
    // - 20 instances x 1 `node_memory_MemAvailable_bytes` gauge series
    // - 1,000 background noise series
    // Spanning 2 hours (1h compacted into binary block + 1h in live WAL frames) plus an
    // out-of-range WAL frame 3 hours earlier.
    let modes = [
        "idle", "user", "system", "iowait", "irq", "softirq", "steal", "nice",
    ];
    let make_series = |name: &str, inst: &str, extra: &[(&str, &str)], counter: bool| {
        let mut labels = BTreeMap::new();
        labels.insert("instance".into(), inst.into());
        for (k, v) in extra {
            labels.insert((*k).into(), (*v).into());
        }
        Arc::new(Series {
            service: "node".into(),
            resource: BTreeMap::from([("service.instance.id".into(), inst.into())]).into(),
            resource_schema: String::new().into(),
            scope: String::new(),
            scope_version: String::new(),
            scope_schema: String::new(),
            scope_labels: BTreeMap::new(),
            name: name.into(),
            unit: String::new().into(),
            labels,
            kind: if counter {
                vela_core::raw::Kind::Sum {
                    temporality: vela_core::raw::Temporality::Cumulative,
                    monotonic: true,
                }
            } else {
                vela_core::raw::Kind::Gauge
            },
        })
    };
    let mut cpu_series = Vec::new();
    let mut mem_series = Vec::new();
    for t in 0..20 {
        let inst = format!("node-{t:03}:9100");
        mem_series.push(make_series(
            "node_memory_MemAvailable_bytes",
            &inst,
            &[],
            false,
        ));
        for c in 0..16 {
            let cpu = c.to_string();
            for m in modes {
                cpu_series.push(make_series(
                    "node_cpu_seconds_total",
                    &inst,
                    &[("cpu", &cpu), ("mode", m)],
                    true,
                ));
            }
        }
    }
    let noise_series: Vec<Arc<Series>> = (0..1000)
        .map(|i| make_series(&format!("noise_metric_{i}"), "node-000:9100", &[], false))
        .collect();

    let mk_sample = |series: &Arc<Series>, ts_ns: u64, v: f64| Sample {
        series: Arc::clone(series),
        start_ns: base_ns,
        event_ns: ts_ns,
        received_ns: ts_ns,
        explicit_time: true,
        flags: 0,
        value: V::Double(v.to_bits()),
    };

    let b = Budget {
        cap: 512 << 20,
        now_ns: base_ns + 5 * HOUR,
        cutoff_ns: 0,
        peak: 128 << 20,
        ..B
    };

    // 1. First hour (base_ns .. base_ns + 1h) -> compact into binary block.
    for step in 0..12_u64 {
        let ts = base_ns + step * 300_000_000_000;
        let mut batch =
            Vec::with_capacity(cpu_series.len() + mem_series.len() + noise_series.len());
        for s in &mem_series {
            batch.push(Ok(mk_sample(s, ts, 1024.0 + step as f64)));
        }
        for s in &cpu_series {
            batch.push(Ok(mk_sample(s, ts, (step * 300) as f64)));
        }
        for s in &noise_series {
            batch.push(Ok(mk_sample(s, ts, step as f64)));
        }
        w.append(batch, [], b).unwrap();
    }
    w.compact(b).unwrap();

    // 2. Second hour: append steps 12..24 at real-time now_ns so the tail remains in live WAL
    // frames (not auto-closed into a block), plus an out-of-range WAL frame at +2h30m.
    for step in 12..24_u64 {
        let ts = base_ns + step * 300_000_000_000;
        let mut batch =
            Vec::with_capacity(cpu_series.len() + mem_series.len() + noise_series.len());
        for s in &mem_series {
            batch.push(Ok(mk_sample(s, ts, 1024.0 + step as f64)));
        }
        for s in &cpu_series {
            batch.push(Ok(mk_sample(s, ts, (step * 300) as f64)));
        }
        for s in &noise_series {
            batch.push(Ok(mk_sample(s, ts, step as f64)));
        }
        w.append(batch, [], Budget { now_ns: ts, ..b }).unwrap();
    }
    // Out-of-range WAL frame at +2h30m (must be excluded from scanned sample counts).
    let far_ts = base_ns + 2 * HOUR + 1_800_000_000_000;
    w.append(
        noise_series
            .iter()
            .map(|s| Ok(mk_sample(s, far_ts, 99.0)))
            .collect::<Vec<_>>(),
        [],
        Budget {
            now_ns: far_ts,
            ..b
        },
    )
    .unwrap();
    drop(w);

    let perf = Pacer::new(
        ComputeLimits {
            profile: Some("performance".into()),
            ..Default::default()
        }
        .resolve()
        .unwrap(),
        false,
    );

    // Verify we have both compacted binary blocks and a live WAL2 segment on disk.
    let manifest = d.manifest();
    assert!(manifest.frames.iter().any(|f| f.block));
    let active = manifest
        .active_wal
        .as_ref()
        .expect("expected live WAL2 segment");
    let wal_scan = wal2::scan(
        &File::open(d.0.join(ROOT).join(active.name())).unwrap(),
        active.file,
        &manifest.epoch,
        active.base_sequence,
        None,
        None,
        None,
        None,
    )
    .unwrap();
    let total_wal_samples = wal_scan.total_count;
    assert!(
        total_wal_samples > 1_000,
        "expected > 1000 live WAL samples, got {total_wal_samples}"
    );
    let max_block_ns = manifest
        .frames
        .iter()
        .filter(|f| f.block)
        .map(|f| f.max_ns)
        .max()
        .unwrap();
    let wal_only_from_ms = (max_block_ns / 1_000_000) + 120_000;
    let at_ms = (base_ns + 23 * 300_000_000_000) / 1_000_000;
    let wal_window_ms = at_ms.saturating_sub(wal_only_from_ms);
    assert!(wal_window_ms >= 300_000, "wal_window_ms={wal_window_ms}");

    // A1. Single-series WAL query must narrow WAL frames BEFORE check_scan even with
    // a tiny max_scanned_samples limit far smaller than total WAL samples,
    // and exclude out-of-range WAL frames.
    let mut wal_single_plan: MetricPlanV1 = serde_json::from_str(&format!(
        r#"{{
            "version": 1,
            "lookback_ms": 60000,
            "nodes": [
                {{"op": "select", "window_ms": {wal_window_ms}, "matchers": [
                    {{"key": "__name__", "op": "=", "value": "node_memory_MemAvailable_bytes"}},
                    {{"key": "instance", "op": "=", "value": "node-007:9100"}}
                ]}},
                {{"op": "count_over_time", "args": [0]}}
            ]
        }}"#
    ))
    .unwrap();
    wal_single_plan.limits.max_scanned_samples = 500;
    let wal_single_checked = wal_single_plan.check().unwrap();
    let single_grid = Grid {
        from_ms: at_ms,
        to_ms: at_ms,
        step_ms: 60_000,
    };
    let (wal_snap, wal_series, wal_cost) =
        metric_series(&d.0, &wal_single_checked, single_grid, &perf, false)
            .expect("single-series WAL range must narrow WAL before check_scan");
    assert_eq!(wal_snap.coverage, Coverage::Complete);
    assert_eq!(wal_series.len(), 1);
    let wal_cost = wal_cost.unwrap();
    assert_eq!(wal_cost.selected_series, 1);
    assert!(
        wal_cost.bounds.samples > 0 && wal_cost.bounds.samples <= 12,
        "WAL narrowing + out-of-range exclusion must keep only matching WAL samples: {}",
        wal_cost.bounds.samples
    );

    // A2. Single-series 1h range spanning both compacted binary blocks and WAL frames
    // admits cleanly under default limits with WAL frames narrowed before check_scan.
    let single_plan: MetricPlanV1 = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [
                {"op": "select", "window_ms": 3600000, "matchers": [
                    {"key": "__name__", "op": "=", "value": "node_memory_MemAvailable_bytes"},
                    {"key": "instance", "op": "=", "value": "node-007:9100"}
                ]},
                {"op": "count_over_time", "args": [0]}
            ]
        }"#,
    )
    .unwrap();
    let single_checked = single_plan.check().unwrap();
    let (snap, series, cost) = metric_series(&d.0, &single_checked, single_grid, &perf, false)
        .expect("single-series 1h range across blocks + WAL must admit under default limits");
    assert_eq!(snap.coverage, Coverage::Complete);
    assert_eq!(series.len(), 1);
    let cost = cost.unwrap();
    assert_eq!(cost.selected_series, 1);
    assert!(
        cost.bounds.samples < 80_000,
        "WAL narrowing must exclude non-matching WAL series: {}",
        cost.bounds.samples
    );

    // B. visit_diagnostic must ALSO narrow WAL frames before check_scan.
    let mut diag_plan: MetricPlanV1 = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [{"op": "select", "matchers": [
                {"key": "__name__", "op": "=", "value": "node_memory_MemAvailable_bytes"},
                {"key": "instance", "op": "=", "value": "node-007:9100"}
            ]}]
        }"#,
    )
    .unwrap();
    diag_plan.limits.max_scanned_samples = 500;
    let diag_checked = diag_plan.check().unwrap();
    let diag_grid = Grid {
        from_ms: wal_only_from_ms,
        to_ms: at_ms,
        step_ms: 60_000,
    };
    let mut diag_seen = 0_usize;
    let diag_snap = visit_diagnostic(&d.0, &diag_checked, diag_grid, &perf, false, |_, _| {
        diag_seen += 1;
        true
    })
    .expect("visit_diagnostic must narrow WAL before check_scan")
    .expect("diagnostic fold succeeded");
    assert_eq!(diag_snap.coverage, Coverage::Complete);
    assert!(diag_seen > 0 && diag_seen <= 12, "diag_seen={diag_seen}");

    // C. Aggregated 1h range query (`sum by (mode) (rate(node_cpu_seconds_total[5m]))`) over
    // 2,560 CPU series across blocks + WAL admits cleanly under default MetricLimits.
    let agg_plan: MetricPlanV1 = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [
                {"op": "select", "window_ms": 300000, "matchers": [
                    {"key": "__name__", "op": "=", "value": "node_cpu_seconds_total"}
                ]},
                {"op": "rate", "args": [0]},
                {"op": "sum", "args": [1], "grouping": "by", "labels": ["mode"]}
            ]
        }"#,
    )
    .unwrap();
    let agg_checked = agg_plan.check().unwrap();
    let agg_grid = Grid {
        from_ms: at_ms - 3_600_000,
        to_ms: at_ms,
        step_ms: 60_000,
    };
    let (agg_snap, agg_series, agg_cost) =
        metric_series(&d.0, &agg_checked, agg_grid, &perf, false)
            .expect("aggregated 1h range over multi-thousand-series blocks+WAL must admit cleanly");
    assert_eq!(agg_snap.coverage, Coverage::Complete);
    assert_eq!(agg_series.len(), 2560);
    assert!(agg_cost.unwrap().intermediate_bytes <= 256 << 20);
}

#[test]
fn clb3_codecs_roundtrip_bit_exact_including_signed_zero_nan_decimal_gorilla_and_histograms() {
    let dir = Temp::new();
    let mut w = dir.writer();
    let base_ns = 1_700_000_000_000_000_000u64;
    let b = Budget {
        now_ns: base_ns + 10_000_000_000,
        cutoff_ns: 1,
        ..B
    };
    let mut expected_rows: Vec<Sample> = Vec::new();
    let make_series = |name: &str, kind: Kind| -> Arc<Series> {
        Arc::new(Series {
            service: "bench".into(),
            name: name.into(),
            unit: "1".into(),
            resource: Arc::default(),
            resource_schema: "".into(),
            scope: String::new(),
            scope_version: String::new(),
            scope_schema: String::new(),
            scope_labels: BTreeMap::new(),
            labels: BTreeMap::new(),
            kind,
        })
    };

    let s_const = make_series("m_const_neg_zero", Kind::Gauge);
    let s_int = make_series("m_int_extremes", Kind::Gauge);
    let s_dec = make_series(
        "m_decimal_counter",
        Kind::Sum {
            temporality: Temporality::Cumulative,
            monotonic: true,
        },
    );
    let s_gorilla = make_series("m_gorilla_specials", Kind::Gauge);
    let s_stale = make_series("m_stale", Kind::Gauge);
    let s_hist = make_series("m_explicit_hist", Kind::Explicit(Temporality::Cumulative));
    let s_exp = make_series("m_exp_hist", Kind::Exponential(Temporality::Delta));

    let nan_payload_a = f64::from_bits(0x7ff8_0000_0000_0042).to_bits();
    let nan_payload_b = f64::from_bits(0x7ff8_0000_0000_1337).to_bits();

    for step in 0..40u64 {
        let t = base_ns + step * 15_000_000_000;
        let recv = base_ns + step * 15_000_000_000 + 5_000_000;
        let mut push_s = |series: &Arc<Series>, start: u64, exp_t: bool, fl: u32, val: V| {
            expected_rows.push(Sample {
                series: Arc::clone(series),
                start_ns: start,
                event_ns: t,
                received_ns: recv,
                explicit_time: exp_t,
                flags: fl,
                value: val,
            });
        };
        push_s(&s_const, 0, true, 0, V::Double((-0.0f64).to_bits()));
        let int_v = match step % 4 {
            0 => i64::MIN,
            1 => i64::MAX,
            2 => step.cast_signed() * 1000 - 500,
            _ => -step.cast_signed(),
        };
        push_s(&s_int, 0, step % 2 == 0, 0, V::Int(int_v));
        // Decimal 2nd-order DoD: 2 decimal places monotonic counter.
        let dec_v = ((step * step + 100 * step) as f64) / 100.0;
        push_s(&s_dec, base_ns, true, 0, V::Double(dec_v.to_bits()));
        // Non-decimal / signed-zero / NaN payload / subnormal -> Gorilla/Chimp XOR.
        let g_bits = match step % 6 {
            0 => (-0.0f64).to_bits(),
            1 => 0.0f64.to_bits(),
            2 => nan_payload_a,
            3 => nan_payload_b,
            4 => f64::from_bits(1).to_bits(),
            _ => (std::f64::consts::PI * (step as f64 + 1.0)).to_bits(),
        };
        push_s(&s_gorilla, 0, true, 0, V::Double(g_bits));
        push_s(
            &s_stale,
            0,
            true,
            vela_core::raw::FLAG_NO_RECORDED_VALUE,
            V::Stale,
        );
        push_s(
            &s_hist,
            base_ns,
            true,
            0,
            V::Explicit(Box::new(vela_core::ExplicitHistogram {
                count: (step + 1) * 3,
                sum: Some((step as f64 + 1.0) * 1.5),
                min: Some(0.1),
                max: Some(10.0),
                bounds: vec![0.5, 2.0, 5.0],
                bucket_counts: vec![step + 1, step + 1, step + 1, 0],
            })),
        );
        push_s(
            &s_exp,
            base_ns,
            true,
            0,
            V::Exponential(Box::new(vela_core::ExpHistogram {
                scale: 1,
                count: 2,
                sum: 3.5,
                min: 1.0,
                max: 2.5,
                zero_count: 0,
                zero_threshold: 0.0,
                positive: vela_core::Buckets {
                    offset: 0,
                    bucket_counts: vec![1, 1],
                },
                negative: vela_core::Buckets::default(),
            })),
        );
    }

    let b_big = Budget {
        now_ns: base_ns + 40 * 15_000_000_000 + 1_000_000,
        cutoff_ns: 1,
        ..b
    };
    w.append(expected_rows.iter().cloned().map(Ok), [], b_big)
        .unwrap();
    w.compact(b_big).unwrap();
    let m = dir.manifest();
    assert!(!m.frames.is_empty());
    assert!(m.frames.iter().all(|f| f.block && f.format == 3));
    drop(w);

    let snap = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(snap.coverage, Coverage::Complete);
    assert_eq!(snap.records.len(), expected_rows.len());
    // Bit-exact comparison of every single Sample (including -0.0 and NaN payloads!).
    let mut got: Vec<&Sample> = snap.records.iter().map(|r| &r.sample).collect();
    let mut exp: Vec<&Sample> = expected_rows.iter().collect();
    got.sort_by_key(|s| (s.series.name.clone(), s.event_ns));
    exp.sort_by_key(|s| (s.series.name.clone(), s.event_ns));
    assert_eq!(
        serde_json::to_vec(&got).unwrap(),
        serde_json::to_vec(&exp).unwrap()
    );
    // Also check exact IEEE-754 bits on -0.0 and NaN payloads.
    for (g, e) in got.iter().zip(exp.iter()) {
        if let (V::Double(gb), V::Double(eb)) = (&g.value, &e.value) {
            assert_eq!(gb, eb, "bit mismatch on {}", g.series.name);
        }
    }
}

#[test]
fn wal2_grouped_sync_lock_free_reads_and_power_loss_gap_recovery() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));

    // Batch 1: written under grouped sync (visible immediately to lock-free readers,
    // watermark NOT yet advanced until fdatasync).
    let out1 = w.append([Ok(point(100)), Ok(point(200))], [], B).unwrap();
    assert_eq!(out1.accepted, [0, 1]);
    assert_eq!(out1.position.as_ref().map(|p| p.sequence), Some(2));
    assert_eq!(w.position(), None);

    // Lock-free reader sees batch 1 immediately without any manifest rewrite!
    let live_snap = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(live_snap.coverage, Coverage::Complete);
    assert_eq!(live_snap.records.len(), 2);
    assert_eq!(live_snap.records[0].sequence, 1);
    assert_eq!(live_snap.records[1].sequence, 2);

    // Explicit sync advances synced_through watermark.
    assert!(w.force_sync_wal().unwrap());
    assert_eq!(w.position().map(|p| p.sequence), Some(2));

    // Batch 2: written and NOT synced yet.
    let out2 = w.append([Ok(point(300))], [], B).unwrap();
    assert_eq!(out2.accepted, [0]);
    assert_eq!(w.position().map(|p| p.sequence), Some(2));

    // Simulate unclean crash (no flush / no WAL2_ACTIVE removal) + corrupt/torn tail bytes!
    let active_name = dir.manifest().active_wal.unwrap().name();
    let wal_path = dir.0.join(ROOT).join(active_name);
    w.simulate_crash();

    // Append torn non-zero garbage frame at end of WAL2.
    {
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&wal_path)
            .unwrap();
        let len = f.metadata().unwrap().len();
        // Find valid end by scanning or corrupt the tail right after valid data.
        let mut bytes = fs::read(&wal_path).unwrap();
        // Overwrite the last non-zero byte of batch 2 (corrupting batch 2's CRC32C!).
        if let Some(pos) = bytes.iter().rposition(|&b| b != 0) {
            bytes[pos] ^= 0xFF;
            std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(0)).unwrap();
            f.write_all(&bytes).unwrap();
        }
        assert!(len > 36);
    }

    // Reopen recovers valid prefix (batch 1), ignores torn batch 2, seals to CLB3,
    // and records durable `power_loss_gap`!
    let w2 = dir.writer();
    assert_eq!(w2.position().map(|p| p.sequence), Some(2));
    drop(w2);

    let after = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(after.records.len(), 2);
    assert_eq!(after.coverage, Coverage::Partial);
    assert!(
        after.reasons.iter().any(|r| r == "power_loss_gap"),
        "expected power_loss_gap, got {:?}",
        after.reasons
    );
    assert!(
        dir.manifest()
            .frames
            .iter()
            .all(|f| f.block && f.format == 3)
    );
    assert!(dir.manifest().active_wal.is_none());
}

#[test]
fn mixed_clb2_clb3_and_wal2_differential_and_footer_cache() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};

    let dir = Temp::new();
    let root = dir.0.join(ROOT);
    let mut w = dir.writer();
    // Write initial CLB3 block via strict path.
    let base = 1_000_000_000u64;
    let b = Budget {
        now_ns: base + 10_000_000_000,
        cutoff_ns: 1,
        ..B
    };
    let mut b1_rows = Vec::new();
    for i in 0..20u64 {
        let mut s = sample(base + i * 1_000_000, V::Double((i as f64 * 0.25).to_bits()));
        Arc::make_mut(&mut s.series).name = "cpu".into();
        b1_rows.push(s);
    }
    w.append(b1_rows.into_iter().map(Ok), [], b).unwrap();
    w.compact(b).unwrap();
    // Add a legacy CLB2 block (format = 2) manually into the manifest with disjoint sequences.
    drop(w);
    let mut m = dir.manifest();
    let mut v2_rows = Vec::new();
    for i in 0..20u64 {
        let mut s = sample(
            base + (20 + i) * 1_000_000,
            V::Double(((20 + i) as f64 * 0.25).to_bits()),
        );
        Arc::make_mut(&mut s.series).name = "cpu".into();
        v2_rows.push(Record {
            sequence: m.high + 1 + i,
            sample: s,
        });
    }
    let f_v2 = block::write_v2(
        &root,
        EvidenceAccess::Private,
        m.generation,
        99,
        0,
        b.peak,
        v2_rows.into_iter().map(Ok),
    )
    .unwrap()
    .unwrap();
    assert_eq!(f_v2.format, 2);
    m.high += 20;
    m.frames.push(f_v2);
    let data = serde_json::to_vec(&m).unwrap();
    secure::atomic_write_private(&root.join(m.name()), &data).unwrap();
    secure::atomic_write_private(
        &root.join("CURRENT"),
        &serde_json::to_vec(&(m.generation, hash(&data))).unwrap(),
    )
    .unwrap();

    // Reopen with grouped sync and append live WAL2 tail!
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_secs(10));
    let mut wal2_rows = Vec::new();
    for i in 0..20u64 {
        let mut s = sample(
            base + (40 + i) * 1_000_000,
            V::Double(((40 + i) as f64 * 0.25).to_bits()),
        );
        Arc::make_mut(&mut s.series).name = "cpu".into();
        wal2_rows.push(s);
    }
    w.append(wal2_rows.into_iter().map(Ok), [], b).unwrap();

    // Verify cold read (populates footer cache) and warm read (hits footer cache) agree bit-for-bit!
    let plan: MetricPlanV1 = serde_json::from_str(
        r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"cpu"}]}]}"#,
    )
    .unwrap();
    let checked = plan.check().unwrap();
    let grid = Grid {
        from_ms: 1000,
        to_ms: 1060,
        step_ms: 10,
    };
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), true);
    let (snap1, series1, cost1) = metric_series(&dir.0, &checked, grid, &pace, false).unwrap();
    let (snap2, series2, cost2) = metric_series(&dir.0, &checked, grid, &pace, false).unwrap();
    assert_eq!(snap1.coverage, Coverage::Complete);
    assert_eq!(snap2.coverage, Coverage::Complete);
    assert_eq!(series1.len(), 1);
    assert_eq!(series1[0].len(), 60);
    assert_eq!(series2.len(), 1);
    assert_eq!(series2[0].len(), 60);
    let (c1, c2) = (cost1.unwrap(), cost2.unwrap());
    assert_eq!(c1.intermediate_bytes, c2.intermediate_bytes);
    // Warm read skipped footer I/O via the resident immutable footer cache!
    assert!(
        c2.bytes_read < c1.bytes_read,
        "expected warm cache hit bytes_read ({}) < cold bytes_read ({})",
        c2.bytes_read,
        c1.bytes_read
    );

    // Clean shutdown seals WAL2 into CLB3 cleanly with zero power_loss_gap!
    w.flush_on_shutdown(b).unwrap();
    drop(w);
    let final_snap = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(final_snap.coverage, Coverage::Complete);
    assert_eq!(final_snap.records.len(), 60);
    assert!(dir.manifest().active_wal.is_none());
}

#[test]
fn clean_cutover_on_fresh_store_vs_legacy_interval_store() {
    // 1. Fresh raw-only store (even with empty `metrics/owner.lock`, hidden `.tmp`,
    //    empty subdirectory, or non-interval `job.json` without 20-digit interval files):
    let fresh = Temp::new();
    secure::ensure_private_dir(&fresh.0.join("metrics/otlp-empty")).unwrap();
    fs::write(fresh.0.join("metrics/owner.lock"), b"").unwrap();
    fs::write(fresh.0.join("metrics/.temp.tmp"), b"x").unwrap();
    crate::ensure_otlp_job_record(&fresh.0.join("metrics/otlp-empty"), "otlp-empty", 60_000)
        .unwrap();
    let mut w = Writer::open(
        &fresh.0,
        EvidenceAccess::Private,
        Limits::default(),
        1_000_000,
    )
    .unwrap();
    append(&mut w, vec![point(500)]);
    let snap = read_raw(&fresh.0, 0, 1_000_000);
    assert_eq!(snap.coverage, Coverage::Complete);
    assert_eq!(snap.cutover_ns, Some(0));
    assert!(snap.reasons.is_empty());

    // 2. Store with a real 20-digit legacy interval file (`<k:020>.json`):
    let legacy = Temp::new();
    secure::ensure_private_dir(&legacy.0.join("metrics/otlp-legacy")).unwrap();
    fs::write(
        legacy
            .0
            .join("metrics/otlp-legacy/00000000000000000001.json"),
        b"{}",
    )
    .unwrap();
    let mut w = Writer::open(
        &legacy.0,
        EvidenceAccess::Private,
        Limits::default(),
        1_000_000,
    )
    .unwrap();
    append(&mut w, vec![point(1_000_500)]);
    let snap = read_raw(&legacy.0, 0, 2_000_000);
    assert_eq!(snap.coverage, Coverage::Partial);
    assert_eq!(snap.cutover_ns, Some(1_000_000));
    assert!(
        snap.reasons
            .iter()
            .any(|r| r == "raw history before cutover unavailable")
    );
}

#[test]
fn unsynced_wal2_never_advances_manifest_high_across_maintenance_and_restart() {
    let d = Temp::new();
    let mut w = d.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));

    // Seal batch 1 (seqs 1..=2) so manifest high == 2.
    w.append([Ok(point(100)), Ok(point(200))], [], B).unwrap();
    w.compact(B).unwrap();
    assert_eq!(d.manifest().high, 2);
    assert_eq!(w.position().map(|p| p.sequence), Some(2));

    // Append batch 2 (seqs 3..=4) under grouped sync WITHOUT fdatasync.
    let out = w.append([Ok(point(300)), Ok(point(400))], [], B).unwrap();
    assert_eq!(out.position.as_ref().map(|p| p.sequence), Some(4));
    assert_eq!(w.position().map(|p| p.sequence), Some(2));

    // Manifest `high` and `synced_high` MUST stay at sealed/synced watermark (2),
    // even across maintenance checks.
    w.maintain(B).unwrap();
    let m = d.manifest();
    assert_eq!(m.high, 2);
    assert_eq!(m.synced_high, Some(2));
    assert!(m.active_wal.is_some());

    // Simulate power loss dropping unsynced WAL2 frames from page cache.
    let wal_path = d.0.join(ROOT).join(m.active_wal.as_ref().unwrap().name());
    let old_epoch = m.epoch.clone();
    w.simulate_crash();
    File::options()
        .write(true)
        .open(&wal_path)
        .unwrap()
        .set_len(wal2::HEADER_LEN as u64)
        .unwrap();

    let w2 = d.writer();
    assert_eq!(w2.position().map(|p| p.sequence), Some(2));
    drop(w2);
    let recovered = d.manifest();
    assert_eq!(recovered.high, 2);
    assert_ne!(recovered.epoch, old_epoch);
    assert!(recovered.active_wal.is_none());
    let snap = d.read();
    assert_eq!(snap.records.len(), 2);
    assert_eq!(snap.coverage, Coverage::Partial);
    assert!(snap.reasons.iter().any(|r| r == "power_loss_gap"));
}

#[test]
fn interrupted_wal2_recovery_reclaims_orphan_block_without_collision() {
    let d = Temp::new();
    let mut w = d.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(100)), Ok(point(200))], [], B).unwrap();
    w.force_sync_wal().unwrap();
    let next_gen = d.manifest().generation + 1;
    w.simulate_crash();

    // Plant orphan recovery blocks at `block-<next_gen>-1` and `-2` simulating a crash
    // between writing recovery blocks and updating CURRENT.
    let root = d.0.join(ROOT);
    let orphan1 = root.join(format!("block-{next_gen}-1"));
    let orphan2 = root.join(format!("block-{next_gen}-2"));
    fs::write(&orphan1, b"interrupted recovery orphan 1").unwrap();
    fs::write(&orphan2, b"interrupted recovery orphan 2").unwrap();

    // Reopen must reclaim/avoid collision with orphans and seal the recovered prefix cleanly.
    let w2 = d.writer();
    assert_eq!(w2.position().map(|p| p.sequence), Some(2));
    drop(w2);
    assert!(d.manifest().active_wal.is_none());
    let snap = d.read();
    assert_eq!(snap.records.len(), 2);
    assert!(snap.reasons.iter().any(|r| r == "power_loss_gap"));
}

#[cfg(unix)]
#[test]
fn transient_io_error_preserves_active_wal2_without_deletion() {
    use std::os::unix::fs::PermissionsExt;
    // PermissionDenied test requires non-root UID (root bypasses mode 000).
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let d = Temp::new();
    let mut w = d.writer();
    append(&mut w, vec![point(100), point(200)]);
    drop(w);
    let m_before = d.manifest();
    let wal_name = m_before.active_wal.as_ref().unwrap().name();
    let wal_path = d.0.join(ROOT).join(&wal_name);
    fs::set_permissions(&wal_path, fs::Permissions::from_mode(0o000)).unwrap();

    // Reopen must propagate PermissionDenied and MUST NOT delete active_wal or publish a gap.
    let err = Writer::open(&d.0, EvidenceAccess::Private, Limits::default(), 10)
        .err()
        .expect("expected PermissionDenied on unreadable active WAL2");
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(wal_path.exists(), "active WAL2 must not be deleted");
    let m_after_err = d.manifest();
    assert_eq!(m_after_err.generation, m_before.generation);
    assert_eq!(m_after_err.active_wal, m_before.active_wal);
    assert!(m_after_err.losses.is_empty());

    // Restoring permissions recovers all records cleanly with Complete coverage.
    fs::set_permissions(&wal_path, fs::Permissions::from_mode(0o600)).unwrap();
    let w2 = d.writer();
    assert_eq!(w2.position().map(|p| p.sequence), Some(2));
    drop(w2);
    let snap = read_raw(&d.0, 0, u64::MAX);
    assert_eq!(snap.coverage, Coverage::Complete);
    assert_eq!(snap.records.len(), 2);
}

#[test]
fn torn_tail_recovery_rotates_epoch_and_records_conservative_power_loss_gap() {
    let d = Temp::new();
    let mut w = d.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(10_000))], [], B).unwrap();
    w.force_sync_wal().unwrap();
    let old_epoch = d.manifest().epoch.clone();
    let wal_path =
        d.0.join(ROOT)
            .join(d.manifest().active_wal.as_ref().unwrap().name());
    let valid_end = wal2::scan(
        &File::open(&wal_path).unwrap(),
        d.manifest().active_wal.as_ref().unwrap().file,
        &old_epoch,
        1,
        None,
        None,
        None,
        None,
    )
    .unwrap()
    .valid_end;

    w.append([Ok(point(20_000))], [], B).unwrap();
    w.simulate_crash();

    // Corrupt a byte in batch 2 so `saw_torn_tail == true`.
    let mut raw = fs::read(&wal_path).unwrap();
    raw[valid_end as usize + 5] ^= 0xFF;
    fs::write(&wal_path, &raw).unwrap();

    // Offline lock-free reader MUST surface Partial + power_loss_gap on torn tail.
    let offline = read_raw(&d.0, 0, u64::MAX);
    assert_eq!(offline.coverage, Coverage::Partial);
    assert_eq!(offline.records.len(), 1);
    assert!(offline.reasons.iter().any(|r| r == "power_loss_gap"));

    // Reopen rotates epoch and records conservative power_loss_gap covering backfilled
    // timestamps strictly earlier than scanned.max_ns (10_000).
    let w2 = d.writer();
    drop(w2);
    let m = d.manifest();
    assert_ne!(
        m.epoch, old_epoch,
        "epoch must rotate after torn-tail recovery"
    );
    let gap = m
        .losses
        .iter()
        .find(|l| l.cause == "power_loss_gap")
        .expect("expected durable power_loss_gap");
    assert_eq!(gap.from_ns, 0);
    let backfill_view = read_raw(&d.0, 5_000, 5_500);
    assert_eq!(backfill_view.coverage, Coverage::Partial);
    assert!(backfill_view.reasons.iter().any(|r| r == "power_loss_gap"));
}

#[test]
fn wal2_loss_record_chunks_over_4096_entries_round_trip() {
    let d = Temp::new();
    let epoch = "0123456789abcdef0123456789abcdef";
    let path = d.0.join("wal2-1");
    let hdr = wal2::encode_header(1, epoch).unwrap();
    let losses: Vec<Loss> = (0..5_000u64)
        .map(|i| Loss {
            source: format!("svc-{i}"),
            cause: "decode".into(),
            from_ns: 100 + i,
            through_ns: 200 + i,
            count: 1,
        })
        .collect();
    let mut enc = wal2::Encoder::new();
    enc.encode_losses(&losses).unwrap();
    let mut f = File::create(&path).unwrap();
    f.write_all(&hdr).unwrap();
    f.write_all(enc.frame_bytes()).unwrap();
    f.sync_all().unwrap();
    drop(f);

    let scanned = wal2::scan(
        &File::open(&path).unwrap(),
        1,
        epoch,
        1,
        None,
        None,
        None,
        None,
    )
    .unwrap();
    assert!(!scanned.saw_torn_tail);
    assert_eq!(scanned.losses.len(), 5_000);
    assert_eq!(scanned.losses[0].source, "svc-0");
    assert_eq!(scanned.losses[4_999].source, "svc-4999");
}

#[test]
fn warm_footer_cache_skips_excluded_exponential_histogram_in_selected_group() {
    use vela_compute::{Limits as ComputeLimits, metric::MetricPlanV1};

    let d = Temp::new();
    let mut w = d.writer();
    let base = 1_000_000_000u64;
    let b = Budget {
        now_ns: base + 10_000_000_000,
        cutoff_ns: 1,
        ..B
    };
    let mut exp = sample(
        base,
        V::Exponential(Box::new(vela_core::ExpHistogram {
            count: 4,
            scale: 1,
            zero_count: 1,
            zero_threshold: 0.0,
            sum: 12.5,
            min: 1.0,
            max: 5.0,
            positive: vela_core::Buckets {
                offset: 0,
                bucket_counts: vec![1, 2],
            },
            negative: vela_core::Buckets {
                offset: 0,
                bucket_counts: vec![],
            },
        })),
    );
    {
        let s = Arc::make_mut(&mut exp.series);
        s.name = "aaa_exp_hist".into();
        s.kind = Kind::Exponential(Temporality::Cumulative);
    }
    let mut gauge = sample(base, V::Double(42.0f64.to_bits()));
    Arc::make_mut(&mut gauge.series).name = "zzz_sibling_gauge".into();

    // Put both series in the exact same CLB3 group.
    w.append([Ok(exp), Ok(gauge)], [], b).unwrap();
    w.compact(b).unwrap();
    drop(w);

    let plan: MetricPlanV1 = serde_json::from_str(
        r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"zzz_sibling_gauge"}]}]}"#,
    )
    .unwrap();
    let checked = plan.check().unwrap();
    let grid = Grid {
        from_ms: 1000,
        to_ms: 1001,
        step_ms: 1,
    };
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), true);

    // Cold read populates footer cache; warm read hits cache and MUST still skip
    // excluded `aaa_exp_hist` with `exponential = true`.
    let (s1, ser1, c1) = metric_series(&d.0, &checked, grid, &pace, false).unwrap();
    let (s2, ser2, c2) = metric_series(&d.0, &checked, grid, &pace, false).unwrap();
    assert_eq!(s1.coverage, Coverage::Complete);
    assert_eq!(s2.coverage, Coverage::Complete);
    assert_eq!(ser1.len(), 1);
    assert_eq!(ser2.len(), 1);
    assert_eq!(ser1[0].len(), 1);
    assert_eq!(ser2[0].len(), 1);
    assert!(c2.unwrap().bytes_read < c1.unwrap().bytes_read);
}

#[test]
fn wal2_wins_timestamp_ties_over_sealed_blocks() {
    use vela_compute::{
        Limits as ComputeLimits,
        metric::{MetricPlanV1, Reading, SeriesData},
    };
    let dir = Temp::new();
    let mut writer = dir.writer();
    let ts = 100_000_000u64;
    let budget = Budget {
        now_ns: ts + 10_000_000,
        cutoff_ns: 1,
        ..B
    };
    writer
        .append([Ok(sample(ts, V::Int(1)))], [], budget)
        .unwrap();
    writer.compact(budget).unwrap();
    // Same series, exact same timestamp, newer value in active WAL2.
    writer
        .append([Ok(sample(ts, V::Int(2)))], [], budget)
        .unwrap();

    let plan: MetricPlanV1 = serde_json::from_str(
        r#"{"version":1,"nodes":[{"op":"select","matchers":[{"key":"__name__","op":"=","value":"requests"}]}]}"#,
    )
    .unwrap();
    let checked = plan.check().unwrap();
    let grid = Grid {
        from_ms: 100,
        to_ms: 100,
        step_ms: 1,
    };
    let pace = Pacer::new(ComputeLimits::default().resolve().unwrap(), true);
    let extract_vals = |data: &[SeriesData]| -> Vec<i64> {
        match &data[0] {
            SeriesData::Numbers(nums) => nums
                .values
                .iter()
                .map(|r| match *r {
                    Reading::Int(val) => val,
                    _ => panic!("expected Int"),
                })
                .collect(),
            SeriesData::Samples(rows) => rows
                .iter()
                .map(|s| match s.value {
                    V::Int(val) => val,
                    _ => panic!("expected Int"),
                })
                .collect(),
            SeriesData::Distributions(_) => panic!("unexpected distribution"),
        }
    };

    let (snap_before, series_before, _) =
        metric_series(&dir.0, &checked, grid, &pace, false).unwrap();
    assert_eq!(snap_before.coverage, Coverage::Complete);
    assert_eq!(extract_vals(&series_before), vec![1, 2]);

    writer.compact(budget).unwrap();
    let (snap_after, series_after, _) =
        metric_series(&dir.0, &checked, grid, &pace, false).unwrap();
    assert_eq!(snap_after.coverage, Coverage::Complete);
    assert_eq!(extract_vals(&series_after), vec![1, 2]);
}

#[test]
fn clb3_bounds_chunk_rows_and_rejects_malformed_skip_payloads() {
    use super::codec::clb3;

    let mut ks = clb3::KeysV3::default();
    let mut sa = Vec::new();
    let mut sb = Vec::new();
    let mut si = Vec::new();

    // 1. Oversized chunk row count (> MAX_CHUNK_ROWS) must fail in `keys()` before allocation.
    let mut bad_keys = Vec::new();
    codec::put((clb3::MAX_CHUNK_ROWS + 1) as u64, &mut bad_keys);
    bad_keys.push(0); // mode = direct
    assert!(
        clb3::keys(
            &mut bad_keys.as_slice(),
            &[],
            u64::MAX,
            true,
            &mut ks,
            &mut sa,
            &mut sb,
            &mut si
        )
        .is_err()
    );

    // Helper: encode a 1-chunk CLB3 group and slice out `(batches, body_after_keys)`.
    let encode_body = |rows: Vec<Record>| -> (Vec<clb3::BatchEntry>, clb3::KeysV3, Vec<u8>) {
        let group = clb3::encode_group(&[(0, rows)]);
        let mut cursor = group.as_slice();
        let mut batches = Vec::new();
        clb3::decode_batch_table(&mut cursor, &mut batches).unwrap();
        assert_eq!(codec::get(&mut cursor).unwrap(), 1); // chunk_count = 1
        assert_eq!(codec::get(&mut cursor).unwrap(), 0); // series_id = 0
        let mut decoded_keys = clb3::KeysV3::default();
        let (mut scratch_u0, mut scratch_u1, mut scratch_i) = (Vec::new(), Vec::new(), Vec::new());
        clb3::keys(
            &mut cursor,
            &batches,
            u64::MAX,
            true,
            &mut decoded_keys,
            &mut scratch_u0,
            &mut scratch_u1,
            &mut scratch_i,
        )
        .unwrap();
        (batches, decoded_keys, cursor.to_vec())
    };

    // 2. Non-zero trailing padding bit in explicit_time bitmap rejected by `clb3::skip` and `records`.
    let mut r0 = Record {
        sequence: 1,
        sample: sample(100, V::Int(10)),
    };
    let mut r1 = Record {
        sequence: 2,
        sample: sample(200, V::Int(20)),
    };
    r0.sample.explicit_time = true;
    r1.sample.explicit_time = false;
    let series = r0.sample.series.clone();
    let (_, k, body) = encode_body(vec![r0, r1]);
    // body[0] = col_flags (start=const(1), exp=bitpacked(2), flags=zero(0));
    // body[1] = start_ns varint (1); body[2] = explicit_time bitpacked byte (only bits 0..1 used).
    assert_eq!((body[0] >> 2) & 0x03, 2);
    let mut bad_pad = body.clone();
    bad_pad[2] |= 0b1000_0000;
    assert!(clb3::skip(&mut bad_pad.as_slice(), 2, false).is_err());
    assert!(clb3::records(&mut bad_pad.as_slice(), &k, &series).is_err());

    // 3. Overlong non-canonical LEB128 varint in Tag 1 (Int DoD) rejected by `clb3::skip`.
    let mut bad_leb = body.clone();
    let last_idx = bad_leb.len() - 1;
    bad_leb[last_idx] = 0x80;
    bad_leb.push(0x00);
    assert!(clb3::skip(&mut bad_leb.as_slice(), 2, false).is_err());

    // 4. Gorilla Tag 3 changed-value marker (`1`) with zero XOR rejected by both `records` and `skip`.
    let f_rows = vec![
        Record {
            sequence: 1,
            sample: sample(100, V::Double(std::f64::consts::PI.to_bits())),
        },
        Record {
            sequence: 2,
            sample: sample(200, V::Double(std::f64::consts::E.to_bits())),
        },
    ];
    let (_, fk, f_body) = encode_body(f_rows);
    // col_flags (start=1, exp=all_true(1), flags=0) -> 1 byte + 1 byte start_ns varint = 2 bytes,
    // followed by tag=3 + 8-byte first IEEE-754 double.
    assert_eq!(f_body[2], 3);
    // Replace Gorilla bitstream after first 8 bytes with: control=1 (changed), sub=1 (new window),
    // lead=0 (5 bits), len_m1=0 (6 bits -> 1 bit), payload=0 (1 bit -> xor == 0!).
    let mut bad_gorilla = f_body[..2 + 1 + 8].to_vec();
    bad_gorilla.extend_from_slice(&[0xC0, 0x00]);
    assert!(clb3::records(&mut bad_gorilla.as_slice(), &fk, &series).is_err());
    assert!(clb3::skip(&mut bad_gorilla.as_slice(), 2, false).is_err());
}

#[test]
fn strict_zero_sync_uses_wal2_and_per_batch_deadline_triggers_sync() {
    let d = Temp::new();
    let mut w = d.writer();
    // Default sync_interval is 0s (strict per-batch sync) -> uses WAL2, not legacy v1 frames.
    assert_eq!(w.sync_interval(), std::time::Duration::ZERO);
    let out = append(&mut w, vec![point(100)]);
    assert_eq!(out.position.as_ref().map(|p| p.sequence), Some(1));
    assert_eq!(w.position().map(|p| p.sequence), Some(1));
    let m = d.manifest();
    assert!(m.active_wal.is_some());
    assert!(m.frames.is_empty());

    // Configure long default sync interval (60s), then commit one batch with a 30ms deadline.
    w.set_sync_interval(std::time::Duration::from_mins(1));
    let mut members = std::iter::once(([Ok(point(200))], Vec::<Loss>::new()));
    let outs = w
        .append_group_with_sync(&mut members, B, std::time::Duration::from_millis(30))
        .unwrap();
    assert_eq!(outs[0].position.as_ref().map(|p| p.sequence), Some(2));
    // Not yet synced before deadline.
    assert_eq!(w.position().map(|p| p.sequence), Some(1));
    // Wait past the 30ms per-batch deadline (well before the 60s default) -> sync_wal fires!
    std::thread::sleep(std::time::Duration::from_millis(45));
    assert!(w.sync_wal().unwrap());
    assert_eq!(w.position().map(|p| p.sequence), Some(2));
}

#[test]
fn storage_full_unclean_recovery_rotates_epoch_and_blocks_old_wal2_append() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(100)), Ok(point(200))], [], B).unwrap();
    w.force_sync_wal().unwrap();
    let old_epoch = dir.manifest().epoch.clone();
    let wal_name = dir.manifest().active_wal.as_ref().unwrap().name();
    let wal_path = dir.0.join(ROOT).join(&wal_name);
    let valid_end = wal2::scan(
        &File::open(&wal_path).unwrap(),
        dir.manifest().active_wal.as_ref().unwrap().file,
        &old_epoch,
        1,
        None,
        None,
        None,
        None,
    )
    .unwrap()
    .valid_end;

    // Write unsynced batch 2, simulate unclean crash, and corrupt batch 2 (torn tail).
    w.append([Ok(point(300))], [], B).unwrap();
    let cur_bytes = w.bytes().unwrap();
    w.simulate_crash();
    let mut raw_bytes = fs::read(&wal_path).unwrap();
    raw_bytes[valid_end as usize + 5] ^= 0xFF;
    fs::write(&wal_path, &raw_bytes).unwrap();

    // Reopen with a tight disk_cap: enough for manifest + CURRENT update (~600B),
    // NOT enough for staging a new CLB3 recovery block + manifest!
    let tight_cap = cur_bytes + 700;
    let mut w2 = Writer::open_with_budget(
        &dir.0,
        EvidenceAccess::Private,
        Limits::default(),
        10,
        Some(tight_cap),
    )
    .unwrap();
    let m = dir.manifest();
    assert_ne!(
        m.epoch, old_epoch,
        "StorageFull unclean recovery must still rotate manifest epoch"
    );
    let active = m
        .active_wal
        .as_ref()
        .expect("WAL2 must be preserved when recovery seal does not fit");
    assert_eq!(active.epoch.as_deref(), Some(old_epoch.as_str()));
    assert!(m.losses.iter().any(|l| l.cause == "power_loss_gap"));
    assert!(
        m.frames.is_empty(),
        "no recovery block should be published under tight_cap"
    );
    // No orphan recovery blocks left behind and total bytes stay within tight_cap.
    let root = dir.0.join(ROOT);
    assert!(
        fs::read_dir(&root)
            .unwrap()
            .flatten()
            .all(|e| !e.file_name().to_string_lossy().starts_with("block-"))
    );
    assert!(w2.bytes().unwrap() <= tight_cap);

    // Valid prefix from old-epoch WAL2 stays readable offline.
    let snap = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(snap.records.len(), 2);
    assert_eq!(snap.coverage, Coverage::Partial);
    assert!(snap.reasons.iter().any(|r| r == "power_loss_gap"));

    // Appending while disk is still full (0 headroom above current bytes) MUST fail
    // (cannot append new rows to old-epoch WAL2 without sealing/rotating first).
    let cur_used = w2.bytes().unwrap();
    let full = Budget {
        cap: cur_used,
        peak: cur_used,
        ..B
    };
    assert!(matches!(
        w2.append([Ok(point(400))], [], full),
        Err(WriteError::Retryable(_))
    ));
    assert_eq!(read_raw(&dir.0, 0, u64::MAX).records.len(), 2);

    // Once space frees up, appending seals old-epoch WAL2 and opens a fresh new-epoch WAL2.
    let out = w2.append([Ok(point(400))], [], B).unwrap();
    let pos = out.position.unwrap();
    assert_eq!(pos.epoch, m.epoch);
    assert_eq!(pos.sequence, 3);
    let m_after = dir.manifest();
    assert_eq!(m_after.frames.len(), 1);
    assert_eq!(m_after.active_wal.as_ref().unwrap().epoch, None);
    assert_eq!(read_raw(&dir.0, 0, u64::MAX).records.len(), 3);
}

#[test]
fn fdatasync_failure_reload_preserves_dirty_state_and_does_not_advance_watermark() {
    let dir = Temp::new();
    let mut w = dir.writer();
    let out1 = append(&mut w, vec![point(100)]);
    assert_eq!(out1.position.as_ref().map(|p| p.sequence), Some(1));
    assert_eq!(w.position().map(|p| p.sequence), Some(1));
    assert_eq!(
        read_raw(&dir.0, 0, u64::MAX)
            .synced_through
            .map(|p| p.sequence),
        Some(1)
    );

    // Fail fdatasync (`wal_synced`) on batch 2: in-process reload MUST NOT mark seq 2 durable.
    writer::FAIL.set("wal_synced");
    let err = w.append([Ok(point(200))], [], B);
    writer::FAIL.set("");
    assert!(matches!(err, Err(WriteError::Visible(_))));
    assert_eq!(
        w.position().map(|p| p.sequence),
        Some(1),
        "watermark must not advance past failed fdatasync"
    );
    assert_eq!(
        read_raw(&dir.0, 0, u64::MAX)
            .synced_through
            .map(|p| p.sequence),
        Some(1),
        "offline synced_through must not advance past failed fdatasync"
    );

    // Dirty flag must still be set so force_sync_wal actually syncs and advances watermark to 2.
    assert!(w.force_sync_wal().unwrap());
    assert_eq!(w.position().map(|p| p.sequence), Some(2));
    assert_eq!(
        read_raw(&dir.0, 0, u64::MAX)
            .synced_through
            .map(|p| p.sequence),
        Some(2)
    );
}

#[test]
fn lock_free_reader_requires_wal2_synced_proof_even_without_active_marker() {
    let dir = Temp::new();
    let mut w = dir.writer();
    append(&mut w, vec![point(100)]);
    let root = dir.0.join(ROOT);
    assert!(!root.join("WAL2_ACTIVE").exists());
    assert!(root.join("WAL2_SYNCED").exists());
    assert_eq!(
        read_raw(&dir.0, 0, u64::MAX)
            .synced_through
            .map(|p| p.sequence),
        Some(1)
    );

    // Removing WAL2_SYNCED while WAL2_ACTIVE is absent (simulating page-cache write before
    // fdatasync completes) must NOT allow lock-free readers to infer durability.
    fs::remove_file(root.join("WAL2_SYNCED")).unwrap();
    let snap_missing = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(snap_missing.records.len(), 1);
    assert_eq!(snap_missing.synced_through, None);

    // Corrupted WAL2_SYNCED proof must also be rejected.
    fs::write(root.join("WAL2_SYNCED"), [0xFFu8; 48]).unwrap();
    let snap_corrupt = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(snap_corrupt.records.len(), 1);
    assert_eq!(snap_corrupt.synced_through, None);

    // A subsequent synced append writes a fresh valid WAL2_SYNCED proof.
    append(&mut w, vec![point(200)]);
    assert_eq!(
        read_raw(&dir.0, 0, u64::MAX)
            .synced_through
            .map(|p| p.sequence),
        Some(2)
    );
}

#[test]
fn flush_on_shutdown_fallback_resets_dirty_marker_for_subsequent_grouped_appends() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(100))], [], B).unwrap();
    let root = dir.0.join(ROOT);
    assert!(root.join("WAL2_ACTIVE").exists());

    // Tight budget forces flush_on_shutdown into fallback sync (removing WAL2_ACTIVE).
    let used = w.bytes().unwrap();
    let tight = Budget {
        cap: used,
        peak: used,
        ..B
    };
    w.flush_on_shutdown(tight).unwrap();
    assert!(!root.join("WAL2_ACTIVE").exists());
    assert!(root.join("WAL2_SYNCED").exists());

    // Continuing to append under grouped sync on the same live writer MUST recreate WAL2_ACTIVE.
    w.append([Ok(point(200))], [], B).unwrap();
    assert!(
        root.join("WAL2_ACTIVE").exists(),
        "dirty_marker_written must be reset so subsequent grouped appends recreate WAL2_ACTIVE"
    );
}

#[test]
fn small_cap_seal_and_retry_propagates_non_resource_errors_and_reloads() {
    let dir = Temp::new();
    let mut w = dir.writer();
    // Small cap (< 32 MiB -> wal_cap = cap / 8 < 4 MiB) enters small-cap seal-and-retry.
    let small_cap = 32 << 10;
    let small_b = Budget {
        cap: small_cap,
        peak: small_cap,
        ..B
    };
    // Fill WAL2 near wal_cap (4 KiB) with one large-label sample.
    let mut big = point(100);
    Arc::make_mut(&mut big.series)
        .labels
        .insert("pad".into(), "a".repeat(2500).into());
    w.append([Ok(big.clone())], [], small_b).unwrap();

    // Inject non-resource compaction error (`block_synced`) during seal-and-retry.
    writer::FAIL.set("block_synced");
    let res = w.append([Ok(big.clone())], [], small_b);
    writer::FAIL.set("");
    assert!(
        res.is_err(),
        "non-resource compact failure during seal-and-retry must propagate"
    );

    // After clearing fault, retry succeeds cleanly (seals first, then appends).
    let out = w.append([Ok(big)], [], small_b).unwrap();
    assert_eq!(out.accepted, [0]);
    assert_eq!(read_raw(&dir.0, 0, u64::MAX).records.len(), 2);
}

#[test]
fn clb3_selective_skip_rejects_out_of_range_constant_flags() {
    use super::codec::clb3;

    // 1. Direct codec check: constant flags_mode=1 with u32::MAX + 1 (4294967296).
    let mut r0 = Record {
        sequence: 1,
        sample: sample(100, V::Int(10)),
    };
    let mut r1 = Record {
        sequence: 2,
        sample: sample(200, V::Int(20)),
    };
    r0.sample.flags = 7;
    r1.sample.flags = 7;
    let series = r0.sample.series.clone();
    let group = clb3::encode_group(&[(0, vec![r0, r1])]);
    let mut cursor = group.as_slice();
    let mut batches = Vec::new();
    clb3::decode_batch_table(&mut cursor, &mut batches).unwrap();
    assert_eq!(codec::get(&mut cursor).unwrap(), 1);
    assert_eq!(codec::get(&mut cursor).unwrap(), 0);
    let mut decoded_keys = clb3::KeysV3::default();
    let (mut s0, mut s1, mut si) = (Vec::new(), Vec::new(), Vec::new());
    clb3::keys(
        &mut cursor,
        &batches,
        u64::MAX,
        true,
        &mut decoded_keys,
        &mut s0,
        &mut s1,
        &mut si,
    )
    .unwrap();
    // body[0] = col_flags (start=const(1), exp=all_true(1), flags=const(1)),
    // body[1] = start_ns varint (1), body[2] = constant flags varint (7).
    assert_eq!((cursor[0] >> 4) & 0x03, 1);
    assert_eq!(cursor[2], 7);
    let mut bad_body = Vec::new();
    bad_body.extend_from_slice(&cursor[..2]);
    codec::put(u64::from(u32::MAX) + 1, &mut bad_body); // 4294967296
    bad_body.extend_from_slice(&cursor[3..]);
    assert!(clb3::skip(&mut bad_body.as_slice(), 2, false).is_err());
    assert!(clb3::records(&mut bad_body.as_slice(), &decoded_keys, &series).is_err());
}

#[test]
fn wal2_scan_budget_and_group_stop_on_wal_ceiling() {
    // 1. ScanBudget must abort BEFORE allocating column decode vectors for oversized batches.
    let dir = Temp::new();
    let mut w = dir.writer();
    let rows: Vec<Sample> = (0..1000u64).map(|i| point(100 + i)).collect();
    append(&mut w, rows);
    let m = dir.manifest();
    let active = m.active_wal.as_ref().unwrap();
    let wal_file = File::open(dir.0.join(ROOT).join(active.name())).unwrap();
    // Tiny memory limit (512 bytes) is smaller than 1000 * 24-byte temp column vectors,
    // even when time range `(999_999..=999_999)` excludes all rows.
    let mut tiny_budget = wal2::ScanBudget::new(None, Some(100_000), Some(512));
    let scanned = wal2::scan(
        &wal_file,
        active.file,
        &m.epoch,
        active.base_sequence,
        Some((999_999, 999_999)),
        None,
        None,
        Some(&mut tiny_budget),
    )
    .unwrap();
    assert!(
        scanned.exhausted,
        "ScanBudget must reject oversized batch temp allocation even when rows are out-of-range"
    );

    // 2. Multi-member group stops consuming further members upon hitting WAL ceiling instead
    //    of permanently rejecting all remaining members with losses.
    let d2 = Temp::new();
    let mut w2 = d2.writer();
    let cap = 32 << 10; // wal_cap = 4 KiB
    let tight_b = Budget {
        cap,
        peak: cap,
        ..B
    };
    let make_big = |t: u64| {
        let mut s = point(t);
        Arc::make_mut(&mut s.series)
            .labels
            .insert("pad".into(), "x".repeat(3000).into());
        s
    };
    let mut members = (0..5u64).map(|i| ([Ok(make_big(100 + i))], Vec::<Loss>::new()));
    let first = w2.append_group(&mut members, tight_b).unwrap();
    assert_eq!(
        first.len(),
        1,
        "tight-cap group must stop before popping a second member that would hit WAL ceiling"
    );
    assert!(
        first.iter().all(|o| o.accepted == [0] && o.rejected == 0),
        "no member in first group should be rejected"
    );
    // Remaining 4 members still in the iterator succeed cleanly across subsequent calls.
    let mut accepted_total = 1usize;
    while let Ok(batch) = w2.append_group(&mut members, tight_b) {
        if batch.is_empty() {
            break;
        }
        for o in batch {
            assert_eq!(o.accepted, [0]);
            assert_eq!(o.rejected, 0);
            accepted_total += 1;
        }
    }
    assert_eq!(accepted_total, 5);
}

#[test]
fn strict_wal2_full_frame_truncation_detected_by_sync_proof_in_reader_and_recovery() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::ZERO);
    let o1 = w.append([Ok(point(100))], [], B).unwrap();
    let o2 = w.append([Ok(point(200))], [], B).unwrap();
    assert_eq!(o1.position.as_ref().unwrap().sequence, 1);
    let epoch_before = o2.position.as_ref().unwrap().epoch.clone();
    assert_eq!(o2.position.as_ref().unwrap().sequence, 2);
    drop(w);

    let root = dir.0.join(ROOT);
    assert!(!root.join("WAL2_ACTIVE").exists());
    assert!(root.join("WAL2_SYNCED").exists());

    // Cleanly truncate the second frame back to the exact end of the first frame
    // (no CRC error, no torn tail bytes — only WAL2_SYNCED proves sequence 2 existed).
    let m = dir.manifest();
    let active = m.active_wal.as_ref().unwrap();
    let wal_path = root.join(active.name());
    let orig = fs::read(&wal_path).unwrap();
    let mut off = wal2::HEADER_LEN;
    let mut frame_ends = Vec::new();
    while off + 9 <= orig.len() {
        let len = u32::from_le_bytes(orig[off..off + 4].try_into().unwrap()) as usize;
        if len == 0 {
            break;
        }
        off += 9 + len;
        frame_ends.push(off);
    }
    assert!(
        frame_ends.len() >= 3,
        "expected SeriesDef + 2 SampleBatch frames"
    );
    let after_first_batch = frame_ends[frame_ends.len() - 2];
    fs::OpenOptions::new()
        .write(true)
        .open(&wal_path)
        .unwrap()
        .set_len(after_first_batch as u64)
        .unwrap();

    // Lock-free offline reader MUST detect WAL2_SYNCED mismatch as partial + power_loss_gap.
    let snap = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(snap.coverage, Coverage::Partial);
    assert!(snap.reasons.iter().any(|r| r == "power_loss_gap"));
    assert_eq!(snap.records.len(), 1);

    // Reopen recovery MUST detect lost_proof_synced, rotate epoch, and record power_loss_gap.
    let mut w2 = dir.writer();
    let m2 = dir.manifest();
    assert_ne!(
        m2.epoch, epoch_before,
        "epoch must rotate when WAL2_SYNCED detects lost frame"
    );
    assert!(m2.losses.iter().any(|l| l.cause == "power_loss_gap"));
    let o3 = w2.append([Ok(point(300))], [], B).unwrap();
    assert_ne!(o3.position.as_ref().unwrap().epoch, epoch_before);
}

#[test]
fn storage_full_fallback_preserves_torn_tail_and_sync_proof_if_publish_fails() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::ZERO);
    w.append([Ok(point(100))], [], B).unwrap();
    w.append([Ok(point(200))], [], B).unwrap();
    let root = dir.0.join(ROOT);
    let m = dir.manifest();
    let active = m.active_wal.as_ref().unwrap();
    let wal_path = root.join(active.name());
    let before_size = fs::metadata(&wal_path).unwrap().len();
    let used_now = w.bytes().unwrap();
    drop(w);

    // Corrupt the last byte of the second valid frame (before any preallocated zero tail)
    // to create a torn tail with no WAL2_ACTIVE marker.
    let mut raw = fs::read(&wal_path).unwrap();
    let mut off = wal2::HEADER_LEN;
    let mut last_frame_end = off;
    while off + 9 <= raw.len() {
        let len = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
        if len == 0 {
            break;
        }
        off += 9 + len;
        last_frame_end = off;
    }
    assert!(last_frame_end > wal2::HEADER_LEN);
    raw[last_frame_end - 1] ^= 0xff;
    fs::write(&wal_path, &raw).unwrap();

    // Force StorageFull during recovery seal (cap too small for a new block, but big enough
    // for a ~1 KiB manifest update) AND fail manifest publish before CURRENT flips.
    let tight_cap = used_now + 2048;
    writer::FAIL.set("manifest");
    let res = Writer::open_with_budget(
        &dir.0,
        EvidenceAccess::Private,
        Limits::default(),
        B.now_ns,
        Some(tight_cap),
    );
    writer::FAIL.set("");
    assert!(res.is_err());

    // Because CURRENT never updated, BOTH the torn tail length AND WAL2_SYNCED must still exist.
    assert_eq!(fs::metadata(&wal_path).unwrap().len(), before_size);
    assert!(root.join("WAL2_SYNCED").exists());

    // Clearing the fault lets the next open detect the torn tail cleanly and rotate epoch.
    let _w2 = Writer::open_with_budget(
        &dir.0,
        EvidenceAccess::Private,
        Limits::default(),
        B.now_ns,
        Some(tight_cap),
    )
    .unwrap();
    let m2 = dir.manifest();
    assert_ne!(m2.epoch, m.epoch);
    assert!(m2.losses.iter().any(|l| l.cause == "power_loss_gap"));
    assert!(!root.join("WAL2_SYNCED").exists());
}

#[test]
fn scan_budget_enforces_combined_payload_and_column_temp_peak() {
    let dir = Temp::new();
    let mut w = dir.writer();
    let rows: Vec<Sample> = (0..200u64).map(|i| point(100 + i)).collect();
    append(&mut w, rows);
    let m = dir.manifest();
    let active = m.active_wal.as_ref().unwrap();
    let wal_file = File::open(dir.0.join(ROOT).join(active.name())).unwrap();
    // Each of payload (~3.2 KiB) and column decode vecs (200 * 24 = 4.8 KiB) fits under 6 KiB
    // individually, but their simultaneous peak (~8 KiB) exceeds 6 KiB.
    let mut combined_budget = wal2::ScanBudget::new(None, Some(100_000), Some(6_000));
    let scanned = wal2::scan(
        &wal_file,
        active.file,
        &m.epoch,
        active.base_sequence,
        Some((999_999, 999_999)),
        None,
        None,
        Some(&mut combined_budget),
    )
    .unwrap();
    assert!(
        scanned.exhausted,
        "ScanBudget must reject simultaneous payload + column-vector peak exceeding mem_limit"
    );
}

/// The manifest can name samples that the crash took with their proof.
#[test]
fn samples_the_manifest_had_as_durable_are_missed() {
    let dir = Temp::new();
    let mut w = dir.writer();
    append(&mut w, vec![point(100)]);
    append(&mut w, vec![point(200)]);
    // A transaction that keeps the WAL records what is synced.
    w.republish_for_test(B);
    let m = dir.manifest();
    let active = m.active_wal.clone().unwrap();
    w.simulate_crash();
    let root = dir.0.join(ROOT);
    let path = root.join(active.name());
    let bytes = fs::read(&path).unwrap();
    let mut end = wal2::HEADER_LEN;
    let mut batches = 0;
    while batches < 1 {
        let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        batches += usize::from(bytes[end + 4] == 2);
        end += wal2::FRAME_HEADER_LEN + len;
    }
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(end as u64).unwrap();
    fs::remove_file(root.join("WAL2_SYNCED")).unwrap();
    let view = read_raw(&dir.0, 0, u64::MAX);
    assert_eq!(view.records.len(), 1);
    assert_eq!(view.coverage, Coverage::Partial);
    assert!(view.reasons.iter().any(|r| r == "power_loss_gap"));
}

/// What was synced before a seal stays so when the seal fails.
#[test]
fn a_failed_seal_keeps_the_proof_of_its_sync() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(100))], [], B).unwrap();
    assert_eq!(w.position(), None);
    writer::FAIL.set("block_synced");
    assert!(w.compact(B).is_err());
    writer::FAIL.set("");
    assert_eq!(w.position().map(|p| p.sequence), Some(1));
    let durable = |d: &Temp| d.read().synced_through.map(|p| p.sequence);
    assert_eq!(durable(&dir), Some(1));
}

/// A sync that failed once is not made good by one that has nothing to write.
#[test]
fn unsynced_frames_are_written_again_after_a_failed_sync() {
    for lost in [false, true] {
        let dir = Temp::new();
        let mut w = dir.writer();
        w.set_sync_interval(std::time::Duration::from_mins(1));
        w.append([Ok(point(100))], [], B).unwrap();
        writer::FAIL.set("wal_synced");
        assert!(w.force_sync_wal().is_err());
        writer::FAIL.set("");
        if lost {
            let name = dir.manifest().active_wal.unwrap().name();
            let path = dir.0.join(ROOT).join(name);
            let mut bytes = fs::read(&path).unwrap();
            bytes[wal2::HEADER_LEN..].fill(0);
            fs::write(&path, bytes).unwrap();
        }
        let epoch = dir.manifest().epoch;
        assert_eq!(w.force_sync_wal().is_ok(), !lost);
        assert_eq!(w.position().is_some(), !lost);
        // What was lost has no number that another sample may get.
        w.append([Ok(point(101))], [], B).unwrap();
        w.flush_on_shutdown(B).unwrap();
        let m = dir.manifest();
        assert_eq!(m.epoch != epoch, lost);
        assert_eq!(m.losses.iter().any(|l| l.cause == "power_loss_gap"), lost);
    }
}

/// A recovery that fails does not make the next one forget what was written.
#[test]
fn a_shorter_file_is_a_gap_however_often_recovery_fails() {
    let dir = Temp::new();
    let mut w = dir.writer();
    w.set_sync_interval(std::time::Duration::from_mins(1));
    w.append([Ok(point(100))], [], B).unwrap();
    w.append([Ok(point(101))], [], B).unwrap();
    let before = dir.manifest();
    let path = dir.0.join(ROOT).join(before.active_wal.unwrap().name());
    writer::FAIL.set("wal_synced");
    assert!(w.force_sync_wal().is_err());
    let mut bytes = fs::read(&path).unwrap();
    bytes[wal2::HEADER_LEN..].fill(0);
    fs::write(&path, bytes).unwrap();
    writer::FAIL.set("");
    assert!(w.force_sync_wal().is_err());
    for _ in 0..3 {
        writer::FAIL.set("catalog_rebuild");
        assert!(w.append([Ok(point(102))], [], B).is_err());
    }
    writer::FAIL.set("");
    w.append([Ok(point(103))], [], B).unwrap();
    let after = dir.manifest();
    assert_ne!(after.epoch, before.epoch);
    assert!(after.losses.iter().any(|l| l.cause == "power_loss_gap"));
}

/// A torn frame only loses what its own request had lost.
#[test]
fn grouped_requests_keep_their_own_losses() {
    let dir = Temp::new();
    let mut w = dir.writer();
    let loss = |source: &str| Loss {
        source: source.into(),
        cause: "test".into(),
        from_ns: 100,
        through_ns: 101,
        count: 1,
    };
    let mut members = [
        (vec![Ok(point(100))], [loss("a")]),
        (vec![], [loss("b")]),
        (vec![Ok(point(101))], [loss("c")]),
    ]
    .into_iter();
    assert_eq!(w.append_group(&mut members, B).unwrap().len(), 3);
    let name = dir.manifest().active_wal.unwrap().name();
    let bytes = fs::read(dir.0.join(ROOT).join(name)).unwrap();
    let mut at = wal2::HEADER_LEN;
    let mut kinds = Vec::new();
    while let Some(len) = bytes.get(at..at + 4) {
        let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
        if len == 0 {
            break;
        }
        kinds.push(bytes[at + 4]);
        at += wal2::FRAME_HEADER_LEN + len;
    }
    kinds.retain(|kind| *kind != 1);
    assert_eq!(kinds, [2, 3, 3, 2, 3]);
    drop(w);
    let losses = dir.read().losses;
    let sources: BTreeSet<_> = losses.into_iter().map(|l| l.source).collect();
    for source in ["a", "b", "c"] {
        assert!(sources.contains(source), "{sources:?}");
    }
}

/// Limits and frames are those of a request, whoever it is grouped with.
#[test]
fn grouped_requests_keep_their_own_limits_and_frames() {
    let dir = Temp::new();
    let mut w = dir.writer();
    let width = Limits::default().block_width_ms * 1_000_000;
    let b = Budget {
        now_ns: 400 * width,
        cutoff_ns: 0,
        ..B
    };
    let rows = |from: u64, n: u64| (from..from + n).map(|i| Ok(point(i * width + 1))).collect();
    let mut members = [rows(1, 128), rows(129, 128)]
        .into_iter()
        .map(|rows: Vec<Result<Sample, Loss>>| (rows, []));
    let out = w.append_group(&mut members, b).unwrap();
    assert_eq!(out.len(), 2);
    for o in &out {
        assert_eq!((o.accepted.len(), o.rejected), (128, 0), "{:?}", o.reason);
    }
    let name = dir.manifest().active_wal.unwrap().name();
    let path = dir.0.join(ROOT).join(name);
    let bytes = fs::read(&path).unwrap();
    let mut at = wal2::HEADER_LEN;
    let mut counts = Vec::new();
    while let Some(len) = bytes.get(at..at + 4) {
        let len = u32::from_le_bytes(len.try_into().unwrap()) as usize;
        if len == 0 {
            break;
        }
        if bytes[at + 4] == 2 {
            let count = at + wal2::FRAME_HEADER_LEN + 16;
            counts.push(u32::from_le_bytes(
                bytes[count..count + 4].try_into().unwrap(),
            ));
        }
        at += wal2::FRAME_HEADER_LEN + len;
    }
    assert_eq!(counts, [128, 128]);
}

/// Nothing was lost between two losses, so nothing there is uncertain.
#[test]
fn losses_that_do_not_touch_stay_apart() {
    let loss = |from_ns, through_ns| Loss {
        source: "a".into(),
        cause: "decode".into(),
        from_ns,
        through_ns,
        count: 1,
    };
    let mut ledger = Vec::new();
    for (from, through) in [(10, 20), (100, 110), (21, 30), (50, 60), (25, 49)] {
        writer::coalesce_loss(&mut ledger, loss(from, through));
    }
    ledger.sort_by_key(|l| l.from_ns);
    let got: Vec<_> = ledger
        .iter()
        .map(|l| (l.from_ns, l.through_ns, l.count))
        .collect();
    assert_eq!(got, [(10, 60, 4), (100, 110, 1)]);
    for i in 0..1000 {
        writer::coalesce_loss(&mut ledger, loss(1_000 + 10 * i, 1_000 + 10 * i));
    }
    assert!(ledger.len() <= 16);
    assert_eq!(ledger.iter().map(|l| l.count).sum::<u64>(), 1_005);
    for i in 0..1000 {
        let t = 1_000 + 10 * i;
        assert!(ledger.iter().any(|l| l.from_ns <= t && t <= l.through_ns));
    }

    let dir = Temp::new();
    let mut w = dir.writer();
    w.append::<Sample>([], [loss(10, 20), loss(100, 110)], B)
        .unwrap();
    let between = read_raw(&dir.0, 50, 60);
    assert!(between.losses.is_empty(), "{:?}", between.losses);
}
