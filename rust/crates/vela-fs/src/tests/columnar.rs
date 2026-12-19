//! Version 8 segments: trust, damage, crashes and conflicts.

use super::*;
use crate::col::file::{Footer, HEADER, Reader, TRAILER, Trailer, read_footer};

/// Enough records for three blocks, with a few rare fields.
fn lines() -> Vec<String> {
    rows_lines((0..9000).map(|i| {
        let mut row = rec(i, T0);
        row.trace_id = Some(format!("{:032x}", i / 7));
        row.fields
            .insert("user".into(), json!(format!("u{}", i % 97)));
        if i.is_multiple_of(11) {
            row.fields.insert("nested".into(), json!({"a": i}));
        }
        row
    }))
}
/// As the store writes them.
fn rows_lines(rows: impl IntoIterator<Item = Row>) -> Vec<String> {
    rows.into_iter()
        .map(|row| {
            let mut out = Vec::new();
            assert!(LogRecord::from_row(&row, T0 * 1_000_000).write_json(&mut out, 1 << 20));
            String::from_utf8(out).unwrap()
        })
        .collect()
}
fn everything_spec() -> QuerySpec {
    QuerySpec {
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
fn footer_of(dir: &Path) -> Footer {
    let mut file = File::open(dir.join(col_name(1))).unwrap();
    Footer::decode(read_footer(&mut file).unwrap()).unwrap()
}

#[test]
fn trust_reads_no_chunk_and_verification_reads_all() {
    let tmp = TempDir::new("col-trust");
    let dir = &tmp.0;
    let meta = sealed_v8(dir, 1, &lines());
    let seg = dir.join(col_name(1));
    let intact = fs::read(&seg).unwrap();
    assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [0; 0]);
    let stored = footer_of(dir).trailer.footer_at as usize;
    let mut bytes = intact.clone();
    bytes[HEADER..stored].fill(0);
    fs::write(&seg, &bytes).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (0, 1));
    assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [1]);
}

#[test]
fn damage_anywhere_is_found_by_verification_and_never_changes_an_answer_silently() {
    let tmp = TempDir::new("col-damage");
    let dir = &tmp.0;
    let meta = sealed_v8(dir, 1, &lines());
    let seg = dir.join(col_name(1));
    let intact = fs::read(&seg).unwrap();
    let all = query_dir_report(dir, &everything_spec()).unwrap().records;
    assert_eq!(all.len(), 9000);
    let footer_at = footer_of(dir).trailer.footer_at as usize;
    let end = intact.len();
    let chunks = (HEADER..footer_at).step_by((footer_at - HEADER) / 12);
    let places: Vec<usize> = [0, 5, 6, 9, 15]
        .into_iter()
        .chain(chunks)
        .chain([footer_at - 1, footer_at, footer_at + 20, end - TRAILER - 1])
        .chain((end - TRAILER..end).step_by(5))
        .collect();
    for at in places {
        let mut bytes = intact.clone();
        bytes[at] ^= 0x14;
        fs::write(&seg, &bytes).unwrap();
        let described = !(HEADER..footer_at).contains(&at);
        assert_eq!(
            meta.trust_for(&seg) == MetaTrust::Trusted,
            !described,
            "{at}"
        );
        let report = query_dir_report(dir, &everything_spec()).unwrap();
        if report.unreadable == 0 {
            // A filter or the catalog, which this query does not need.
            assert_eq!(report.records, all, "{at}");
        } else {
            assert!(report.records.iter().all(|row| all.contains(row)), "{at}");
        }
        assert!(!described || report.unreadable == 1, "{at}");
        let damaged = verify_dir(dir, &compute::fast()).unwrap().damaged;
        assert_eq!(damaged, [1], "{at}");
    }
    for len in [0, 10, HEADER, footer_at, end - 1] {
        fs::write(&seg, &intact[..len]).unwrap();
        let report = query_dir_report(dir, &everything_spec()).unwrap();
        assert_eq!(report.unreadable, 1, "{len}");
    }
}

/// What a footer says is not trusted to be consistent, even if it is signed.
#[test]
fn no_footer_makes_a_reader_panic() {
    let tmp = TempDir::new("col-footer");
    let dir = &tmp.0;
    sealed_v8(dir, 1, &lines()[..4500]);
    let path = dir.join(col_name(1));
    let (trailer, stored, sha256) = read_footer(&mut File::open(&path).unwrap()).unwrap();
    let plain = zstd::decode_all(&stored[..]).unwrap();
    let mut state = 7_u64;
    let mut random = move |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % below as u64) as usize
    };
    let mut accepted = 0;
    for round in 0..400 {
        let mut bytes = plain.clone();
        for _ in 0..=random(3) {
            let at = random(bytes.len());
            match random(3) {
                0 => bytes[at] = random(256) as u8,
                1 => bytes[at] = 0xff,
                _ => drop(bytes.remove(at)),
            }
        }
        let packed = zstd::encode_all(&bytes[..], 1).unwrap();
        let trailer = Trailer {
            footer_len: bytes.len() as u64,
            footer_stored: packed.len() as u64,
            ..trailer
        };
        let Ok(footer) = Footer::decode((trailer, packed, sha256)) else {
            continue;
        };
        accepted += 1;
        // Blocks are read slowly without optimization.
        if round % 8 == 0 {
            let mut reader = Reader::new(File::open(&path).unwrap()).unwrap();
            for block in 0..footer.blocks.len() {
                let _ = reader.lines(&footer, block, &mut Vec::new());
            }
            let _ = reader.extras(&footer);
        }
    }
    assert!(accepted > 10, "{accepted}");
}

#[test]
fn a_payload_of_another_seal_is_not_trusted() {
    let (a, b) = (TempDir::new("col-a"), TempDir::new("col-b"));
    let lines = &lines()[..300];
    let meta = sealed_v8(&a.0, 1, lines);
    sealed_v8(&b.0, 1, lines);
    let (seg, other) = (a.0.join(col_name(1)), b.0.join(col_name(1)));
    let intact = fs::read(&seg).unwrap();
    assert_eq!(intact.len() as u64, fs::metadata(&other).unwrap().len());
    fs::copy(&other, &seg).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::IntegrityMismatch);
    assert!(crate::blocks::Blocks::open(&a.0, 1, None).is_none());
    let report = query_dir_report(&a.0, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (300, 1));
    // The same generation number, but under another name.
    fs::write(&seg, &intact).unwrap();
    assert_eq!(meta.trust_for(&seg), MetaTrust::Trusted);
    fs::rename(&seg, a.0.join(col_name(2))).unwrap();
    assert_ne!(meta.trust_for(&a.0.join(col_name(2))), MetaTrust::Trusted);
}

/// Every state that a crash can leave behind has each record once, and the
/// next owner completes the seal.
#[test]
fn recovery_completes_every_interrupted_seal() {
    let lines = &lines()[..500];
    let raw = lines.join("\n") + "\n";
    for step in 0..4 {
        let tmp = TempDir::new(&format!("col-crash{step}"));
        let dir = &tmp.0;
        sealed_v8(dir, 1, lines);
        let (seg, index) = (dir.join(col_name(1)), dir.join(idx_name(1)));
        fs::write(dir.join(active_name(1)), &raw).unwrap();
        let sealed = fs::read(&seg).unwrap();
        match step {
            // While the payload is written.
            0 => {
                fs::write(
                    dir.join(format!(".{}.0123456789abcdef.tmp", col_name(1))),
                    &sealed[..99],
                )
                .unwrap();
                fs::remove_file(&seg).unwrap();
                fs::remove_file(&index).unwrap();
            }
            // Before the index.
            1 => fs::remove_file(&index).unwrap(),
            // While the index is written.
            2 => {
                fs::rename(
                    &index,
                    dir.join(format!(".{}.0123456789abcdef.tmp", idx_name(1))),
                )
                .unwrap();
            }
            // Before the raw file is removed.
            _ => {}
        }
        let count = || {
            let report = query_dir_report(dir, &everything_spec()).unwrap();
            assert_eq!(report.unreadable, 0, "step {step}");
            let ids: BTreeSet<_> = report.records.iter().map(|row| row.id.clone()).collect();
            assert_eq!(ids.len(), report.records.len());
            ids.len()
        };
        assert_eq!(count(), 500, "step {step}");
        let mut store = LogFsStore::open(dir, None).unwrap();
        store.maintain_report(T0, true).unwrap();
        drop(store);
        assert_eq!(count(), 500, "step {step}");
        assert!(!dir.join(active_name(1)).exists(), "step {step}");
        assert_eq!(verify_dir(dir, &compute::fast()).unwrap().damaged, [0; 0]);
        for entry in fs::read_dir(dir).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.ends_with(".tmp"), "{name}");
        }
    }
}

#[test]
fn raw_is_only_retired_for_an_equal_and_intact_payload() {
    let lines = &lines()[..500];
    let raw = lines.join("\n") + "\n";
    // Damage in a chunk, which trusting the footer would not find.
    let tmp = TempDir::new("col-retire");
    let dir = &tmp.0;
    sealed_v8(dir, 1, lines);
    let seg = dir.join(col_name(1));
    let active = dir.join(active_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    bytes[HEADER + 3] ^= 1;
    fs::write(&seg, &bytes).unwrap();
    fs::write(&active, &raw).unwrap();
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (500, 1));
    drop(LogFsStore::open(dir, None).unwrap());
    assert!(active.exists());

    // Another text of the same length.
    let tmp = TempDir::new("col-conflict");
    let dir = &tmp.0;
    sealed_v8(dir, 1, lines);
    let active = dir.join(active_name(1));
    fs::write(&active, raw.replace("rec-1", "rec-X")).unwrap();
    drop(LogFsStore::open(dir, None).unwrap());
    assert!(active.exists() && dir.join(col_name(1)).exists());
    assert!(
        query_dir_report(dir, &everything_spec())
            .unwrap()
            .unreadable
            > 0
    );
}

#[test]
fn a_payload_without_an_index_is_kept_and_its_number_reserved() {
    let tmp = TempDir::new("col-indexless");
    let dir = &tmp.0;
    sealed_v8(dir, 7, &lines()[..50]);
    fs::remove_file(dir.join(idx_name(7))).unwrap();
    let mut store = LogFsStore::open(dir, None).unwrap();
    store.write_legacy_row(&rec(1, T0)).unwrap();
    store.rotate_now(T0).unwrap();
    drop(store);
    assert!(dir.join(col_name(7)).exists());
    assert!(dir.join(idx_name(8)).exists(), "the number was used again");
    assert!(
        query_dir_report(dir, &everything_spec())
            .unwrap()
            .unreadable
            > 0
    );
}

/// `VELA_COL_SEGMENTS=<dir> cargo test --release what_segments -- --ignored --nocapture`
#[test]
#[ignore = "describes given segments"]
fn what_segments_hold() {
    let dir = std::env::var("VELA_COL_SEGMENTS").unwrap();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "col") {
            let footer = read_footer(&mut File::open(&path).unwrap()).unwrap();
            let size = footer.1.len();
            let footer = Footer::decode(footer).unwrap();
            let mut ids: Vec<_> = footer.defined.iter().map(|d| d.1).collect();
            ids.sort_unstable();
            ids.dedup();
            println!(
                "{path:?}: footer {size} of {}, {} blocks, {} names, {} definitions, {} of {} ids",
                fs::metadata(&path).unwrap().len(),
                footer.blocks.len(),
                footer.names.len(),
                footer.definitions.len(),
                footer.defined.len(),
                ids.len(),
            );
            println!(
                "{:?}",
                footer.names.iter().map(|n| &*n.text).collect::<Vec<_>>()
            );
            for (counted, parts) in &footer.blocks {
                println!(
                    "  {} lines, {} records, {} in columns",
                    parts.lines, counted.records, parts.rows
                );
            }
        }
    }
}

#[test]
fn an_index_is_kept_until_one_of_its_files_changes() {
    let tmp = TempDir::new("cache-hit");
    let dir = &tmp.0;
    sealed_v8(dir, 1, &lines());
    let settle = || std::thread::sleep(std::time::Duration::from_millis(250));
    let open = || {
        let listing = layout::list_for_query(dir, None).unwrap();
        assert_eq!((listing.segments.len(), listing.unreadable), (1, 0));
        listing.segments[0].1.blocks.clone().unwrap()
    };
    settle();
    let first = open();
    assert!(Arc::ptr_eq(&first, &open()));
    for name in [col_name(1), idx_name(1)] {
        // The same bytes in another file.
        let before = open();
        let (file, copy) = (dir.join(name), dir.join("copy"));
        fs::copy(&file, &copy).unwrap();
        fs::rename(&copy, &file).unwrap();
        // This could change again within the same tick of the clock.
        assert!(!Arc::ptr_eq(&before, &open()) && !Arc::ptr_eq(&open(), &open()));
        settle();
        assert!(Arc::ptr_eq(&open(), &open()));
    }
    // Damage in place is seen although the index was kept.
    let path = dir.join(col_name(1));
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - TRAILER - 6;
    bytes[last] ^= 1;
    fs::write(&path, bytes).unwrap();
    let report = query_dir_report(dir, &everything_spec()).unwrap();
    assert_eq!((report.records.len(), report.unreadable), (0, 1));
}

#[test]
fn an_active_file_that_is_sealed_after_it_was_listed_is_read_as_a_segment() {
    let tmp = TempDir::new("sealed-since");
    let dir = &tmp.0;
    let active = dir.join(active_name(1));
    assert!(layout::sealed_since(&active, None).is_none());
    sealed_v8(dir, 1, &lines());
    assert!(!active.exists());
    let (path, meta) = layout::sealed_since(&active, None).unwrap();
    assert_eq!(path, dir.join(col_name(1)));
    assert!(meta.blocks.is_some());
}

#[test]
fn matching_records_keep_the_positions_they_have_in_the_whole_file() {
    let tmp = TempDir::new("positions");
    let dir = &tmp.0;
    let mut all = lines();
    // Epochs in, before and after blocks that are read, and twice in a row.
    for (at, start) in [
        (8999, 5),
        (7000, 900),
        (4096, 40),
        (4096, 7),
        (30, 1),
        (0, 70),
    ] {
        let epoch = format!("{:032x}", at + start);
        all.insert(
            at,
            format!("{{\"vela_def\":\"epoch\",\"epoch\":\"{epoch}\",\"start_ordinal\":{start}}}"),
        );
    }
    all.insert(5000, "{\"vela_def\":\"future\"}".into());
    for line in all.iter().filter(|line| line.contains("start_ordinal")) {
        let epoch = vela_core::classify(line);
        assert!(matches!(epoch, Some(vela_core::Line::Epoch(..))), "{line}");
    }
    sealed_v8(dir, 1, &all);
    let visit = |spec: Option<&QuerySpec>| {
        let mut seen = Vec::new();
        let issues =
            compute::visit_committed_matching(dir, 0, true, spec, &compute::fast(), |p, r, _| {
                seen.push((
                    (p.generation, p.epoch.clone(), p.last_ordinal),
                    r.trace_id.clone(),
                    r.received_unix_nano,
                ));
            });
        (seen, issues.unwrap())
    };
    let (whole, issues) = visit(None);
    assert_eq!((whole.len(), issues.len()), (9000, 0));
    for at in [0, 3, 29, 30, 4090, 4096, 6999, 7001, 8990, 8999] {
        let id = whole[at].1.clone().unwrap();
        let spec = QuerySpec {
            filter: Some(vela_core::Filter::parse(&format!("trace_id = '{id}'")).unwrap()),
            ..QuerySpec::default()
        };
        let (seen, issues) = visit(Some(&spec));
        assert_eq!(issues.len(), 0);
        let wanted = whole.iter().filter(|r| r.1.as_ref() == Some(&id));
        assert_eq!(seen, wanted.cloned().collect::<Vec<_>>(), "{at}");
    }
    let (seen, _) = visit(Some(&QuerySpec::default()));
    assert_eq!(seen, whole);
}
