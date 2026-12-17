//! Capture and replay of one stream's committed generations, lock-free.
//!
//! Coordinates are generation numbers and record ordinals, which sealing and
//! owner restarts preserve. Byte offsets and the newest epoch are not.
use crate::{
    AggregateResult, AggregateSpec, Aggregator, FsError, SegmentMeta, compute::Position,
    compute::visit_file, has_pull_gap, layout, pruned_watermark_checked,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use vela_core::{
    Definition, LogRecord,
    snapshot::{MAX_GENERATION_RANGES, SNAPSHOT_TOO_LARGE, StreamFrontierV1},
};

type Files = BTreeMap<u64, (PathBuf, Option<SegmentMeta>)>;

/// Store-layout generations by number, the numbers that exist on disk without
/// a readable source, and whether the unnumbered 0.1 layout is present.
fn files(dir: &Path) -> Result<(Files, BTreeSet<u64>, bool), FsError> {
    use layout::StoreName;
    let listing = layout::list(dir)?;
    let mut out = Files::new();
    let mut legacy = false;
    let sources = listing
        .segments
        .into_iter()
        .map(|(p, m)| (p, Some(m)))
        .chain(listing.actives.into_iter().map(|p| (p, None)));
    for (path, meta) in sources {
        match path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(layout::parse_store_name)
        {
            Some(StoreName::Segment(n) | StoreName::Active(n)) => {
                out.insert(n, (path, meta));
            }
            _ => legacy = true,
        }
    }
    let mut damaged = BTreeSet::new();
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                if let Some(StoreName::Segment(n) | StoreName::Index(n)) = entry?
                    .file_name()
                    .to_str()
                    .and_then(layout::parse_store_name)
                    && !out.contains_key(&n)
                {
                    damaged.insert(n);
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    Ok((out, damaged, legacy))
}

/// Visit one generation, following a concurrent `active` to `seg` rename.
/// `Ok(None)` means it is gone; `Ok(Some(false))` means it is damaged.
fn read_generation(
    dir: &Path,
    generation: u64,
    known: &(PathBuf, Option<SegmentMeta>),
    visit: &mut dyn FnMut(&Position, &LogRecord, Option<&Definition>),
) -> Result<Option<bool>, FsError> {
    let mut source = Some(known.clone());
    for _ in 0..3 {
        let Some((path, meta)) = &source else {
            return Ok(None);
        };
        // Opening precedes the first visit, so a retry never repeats records.
        match path.symlink_metadata() {
            Ok(_) => match visit_file(
                path,
                meta.as_ref(),
                generation,
                false,
                &crate::compute::fast(),
                &mut *visit,
            ) {
                Err(FsError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Ok(Some(false)),
                Ok(ok) => return Ok(Some(ok)),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        source = files(dir)?.0.remove(&generation);
    }
    Ok(None)
}

/// Capture the committed generations of `dir` overlapping `[from_ms, to_ms)`.
///
/// Damaged generations that cannot be dated are captured, so the frontier
/// verifies as expired rather than silently omitting them.
pub fn capture(
    dir: &Path,
    stream_id: String,
    from_ms: u64,
    to_ms: u64,
) -> Result<StreamFrontierV1, FsError> {
    capture_with_hook(dir, stream_id, from_ms, to_ms, || {})
}

fn capture_with_hook(
    dir: &Path,
    stream_id: String,
    from_ms: u64,
    to_ms: u64,
    after_list: impl FnOnce(),
) -> Result<StreamFrontierV1, FsError> {
    let mut out = StreamFrontierV1 {
        stream_id,
        ..Default::default()
    };
    // List files BEFORE reading `pruned.json`: retention always publishes `pruned.json`
    // before unlinking a segment, so any prune that finished before listing is guaranteed
    // visible in the watermark read afterward, while any prune after listing removes a
    // captured generation that replay detects as missing.
    let (files, damaged, legacy) = files(dir)?;
    out.legacy |= legacy;
    after_list();
    match pruned_watermark_checked(dir) {
        Ok(w) => out.pruned_through_ms = w,
        // Unattributable loss cannot be ruled out later.
        Err(_) => out.legacy = true,
    }
    let mut captured = damaged;
    let mut tails = BTreeMap::new();
    for (&generation, source) in &files {
        if let Some(m) = &source.1 {
            if m.record_count > 0 && m.min_ts_ms < to_ms && m.max_ts_ms >= from_ms {
                captured.insert(generation);
            }
            continue;
        }
        let mut overlap = false;
        let mut tail = None;
        let ok = read_generation(dir, generation, source, &mut |pos, rec, _| {
            overlap |= (from_ms..to_ms).contains(&(rec.effective_unix_nano() / 1_000_000));
            tail = Some((pos.last_ordinal, pos.epoch.clone()));
        })?;
        if overlap || ok == Some(false) || ok.is_none() {
            captured.insert(generation);
            tails.insert(generation, tail);
        }
    }
    let captured: Vec<u64> = captured.into_iter().collect();
    out.generation_ranges = StreamFrontierV1::ranges(&captured);
    if out.generation_ranges.len() > MAX_GENERATION_RANGES {
        return Err(std::io::Error::other(SNAPSHOT_TOO_LARGE).into());
    }
    if let Some(&last) = captured.last() {
        out.max_generation = last;
        let tail = if let Some(t) = tails.remove(&last) {
            t
        } else {
            let mut tail = None;
            if let Some(source) = files.get(&last) {
                read_generation(dir, last, source, &mut |pos, _, _| {
                    tail = Some((pos.last_ordinal, pos.epoch.clone()));
                })?;
            }
            tail
        };
        if let Some((ordinal, epoch)) = tail {
            out.max_ordinal = Some(ordinal.to_string());
            out.max_ordinal_epoch = epoch;
        }
        out.legacy |= out.max_ordinal_epoch.is_none();
    }
    Ok(out)
}

/// Visit exactly the captured records and return why the capture can no longer
/// be reproduced (empty when it can). `from_ms` is the query range start.
///
/// Later generations are ignored, and so is their eviction: the live watermark
/// is consulted only when there is no captured file to attest the range.
pub fn visit(
    dir: &Path,
    frontier: &StreamFrontierV1,
    from_ms: u64,
    mut visit: impl FnMut(&Position, &LogRecord, Option<&Definition>),
) -> Result<Vec<String>, FsError> {
    let mut reasons = Vec::new();
    if frontier.legacy {
        reasons.push("legacy_stream".into());
    }
    if frontier.pruned_through_ms.is_some_and(|t| from_ms <= t) {
        reasons.push("retention_gap".into());
    }
    if !dir.is_dir() {
        reasons.push("stream_missing".into());
        return Ok(reasons);
    }
    let (files, _, _) = files(dir)?;
    let cut = frontier.ordinal();
    let mut seen = 0_u64;
    let mut tail = None;
    let mut unreadable = false;
    for (&generation, source) in files.iter().filter(|(g, _)| frontier.contains(**g)) {
        let last = generation == frontier.max_generation;
        let ok = read_generation(dir, generation, source, &mut |pos, rec, def| {
            if last && cut.is_some_and(|n| pos.last_ordinal > n) {
                return;
            }
            if last {
                tail = Some((pos.last_ordinal, pos.epoch.clone()));
            }
            visit(pos, rec, def);
        })?;
        match ok {
            Some(true) => seen += 1,
            Some(false) => {
                seen += 1;
                unreadable = true;
                reasons.push(format!("generation_damaged:{generation}"));
            }
            None => {}
        }
    }
    // Widths come from the caller, so compare counts instead of expanding.
    let missing = frontier.generation_count().saturating_sub(seen);
    if missing > 0 {
        unreadable = true;
        reasons.push(format!("generation_missing:{missing}"));
    }
    if !frontier.generation_ranges.is_empty()
        && (cut.is_none() || tail != cut.map(|n| (n, frontier.max_ordinal_epoch.clone())))
    {
        reasons.push("tail_mismatch".into());
    }
    if frontier.generation_ranges.is_empty() || unreadable {
        match pruned_watermark_checked(dir) {
            Ok(Some(t)) if from_ms <= t => reasons.push("retention_gap".into()),
            Err(_) => reasons.push("retention_unverifiable".into()),
            _ => {}
        }
    }
    reasons.sort();
    reasons.dedup();
    Ok(reasons)
}

/// A frozen pull gap still makes an answer partial, without expiring it.
#[must_use]
pub fn pull_gap(dir: &Path) -> bool {
    has_pull_gap(dir)
}

/// [`crate::aggregate_dir`] restricted to a captured frontier. The returned
/// `reasons` are expiry reasons; group-limit reasons come first.
pub fn aggregate(
    dir: &Path,
    frontier: &StreamFrontierV1,
    spec: &AggregateSpec,
) -> Result<(AggregateResult, Vec<String>), FsError> {
    let mut acc = Aggregator::new(spec);
    let expired = visit(
        dir,
        frontier,
        spec.filter.from_ms.unwrap_or_default(),
        |_, rec, def| acc.observe(&rec.to_row(def)),
    )?;
    Ok((acc.finish(Vec::new()), expired))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pins::tests::{Root, numbers, record, small};
    use crate::{LogFsStore, now_epoch_ms, pins, store};
    use vela_core::LocalSink;

    const DAY: u64 = 86_400_000;
    fn grab(dir: &Path, from: u64, to: u64) -> StreamFrontierV1 {
        capture(dir, "logs/app".into(), from, to).unwrap()
    }
    fn replay(dir: &Path, f: &StreamFrontierV1, from: u64) -> (Vec<u64>, Vec<String>) {
        let mut seen = vec![];
        let reasons = visit(dir, f, from, |_, rec, _| {
            seen.push(rec.effective_unix_nano() / 1_000_000);
        })
        .unwrap();
        (seen, reasons)
    }

    #[test]
    fn replay_survives_sealing_restarts_and_later_writes() {
        let root = Root::new("frontier-seal");
        let dir = root.fill("app", &[100, 200], &[300, 301]);
        let gens = numbers(&dir);
        let f = grab(&dir, 0, 1000);
        assert_eq!(f.generation_ranges, [(gens[0], gens[2])]);
        assert_eq!(f.max_generation, gens[2]);
        assert_eq!(f.max_ordinal.as_deref(), Some("1"));
        assert!(!f.legacy);
        let expected = replay(&dir, &f, 0);
        assert_eq!(expected, (vec![100, 200, 300, 301], vec![]));

        // A restart appends a new epoch marker to the same active generation.
        let mut store = LogFsStore::open(&dir, Some(small())).unwrap();
        store.write(&record(302), None).unwrap();
        store.flush().unwrap();
        assert_eq!(replay(&dir, &f, 0), expected);
        // The active generation is then sealed, and a later one is written.
        assert!(store.rotate_now(now_epoch_ms()).unwrap());
        store.write(&record(400), None).unwrap();
        store.flush().unwrap();
        drop(store);
        assert!(dir.join(layout::seg_name(gens[2])).exists());
        assert_eq!(replay(&dir, &f, 0), expected);
        assert_eq!(replay(&dir, &grab(&dir, 0, 1000), 0).0.len(), 6);
        // The captured epoch owns the tail, not the stream's newest epoch.
        let now = grab(&dir, 0, 303);
        assert_ne!(now.max_ordinal_epoch, f.max_ordinal_epoch);
    }

    #[test]
    fn evicting_later_generations_keeps_a_pinned_historical_range() {
        let root = Root::new("frontier-history");
        let old = now_epoch_ms() - 100 * DAY;
        let dir = root.fill("app", &[old, old + DAY, old + 2 * DAY], &[now_epoch_ms()]);
        let gens = numbers(&dir);
        let f = grab(&dir, old, old + 1);
        assert_eq!(f.generation_ranges, [(gens[0], gens[0])]);
        pins::create_offline(
            &root.0,
            "logs",
            "app",
            pins::Request {
                min_generation: gens[0],
                max_generation: gens[0],
                ttl_ms: DAY,
                ..Default::default()
            },
            pins::Limits::new(1 << 30),
        )
        .unwrap();
        let (aged, _, _) = store::retain_unopened_age_only(&dir, 3600, now_epoch_ms()).unwrap();
        assert_eq!(aged, 2);
        assert_eq!(numbers(&dir), [gens[0], gens[3]]);
        // Ordinary reads honor the live watermark; the pinned replay does not.
        assert!(crate::pruned_watermark(&dir).unwrap() >= old + 2 * DAY);
        assert_eq!(replay(&dir, &f, old), (vec![old], vec![]));
        // An empty capture has no file to attest its range.
        let empty = StreamFrontierV1 {
            stream_id: "logs/app".into(),
            ..Default::default()
        };
        assert_eq!(
            replay(&dir, &empty, old),
            (vec![], vec!["retention_gap".into()])
        );
    }

    #[test]
    fn replay_reports_every_kind_of_drift() {
        let root = Root::new("frontier-drift");
        let dir = root.fill("app", &[100, 200, 300], &[400]);
        let gens = numbers(&dir);
        let f = grab(&dir, 0, 1000);
        let with = |change: &dyn Fn(&mut StreamFrontierV1)| {
            let mut f = f.clone();
            change(&mut f);
            replay(&dir, &f, 0).1
        };
        assert_eq!(
            with(&|f| f.max_ordinal_epoch = Some("0".repeat(32))),
            ["tail_mismatch"]
        );
        assert_eq!(
            with(&|f| f.max_ordinal = Some("7".into())),
            ["tail_mismatch"]
        );
        assert_eq!(with(&|f| f.legacy = true), ["legacy_stream"]);
        assert_eq!(with(&|f| f.pruned_through_ms = Some(0)), ["retention_gap"]);
        let wide = with(&|f| {
            f.generation_ranges = vec![(0, u64::MAX)];
            f.max_generation = u64::MAX;
        });
        assert!(wide[0].starts_with("generation_missing:"), "{wide:?}");
        // Sealed damage fails integrity instead of returning altered records.
        let seg = dir.join(layout::seg_name(gens[1]));
        let mut bytes = std::fs::read(&seg).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xff;
        std::fs::write(&seg, bytes).unwrap();
        assert_eq!(
            replay(&dir, &f, 0).1,
            [format!("generation_damaged:{}", gens[1])]
        );
        std::fs::remove_file(dir.join(layout::seg_name(gens[0]))).unwrap();
        std::fs::remove_file(dir.join(layout::idx_name(gens[0]))).unwrap();
        assert!(
            replay(&dir, &f, 0)
                .1
                .contains(&"generation_missing:1".into())
        );
        assert_eq!(replay(&root.dir("gone"), &f, 0).1, ["stream_missing"]);
    }

    #[test]
    fn capture_omits_empty_and_unrelated_generations() {
        let root = Root::new("frontier-range");
        let dir = root.fill("app", &[100, 500, 900], &[]);
        let gens = numbers(&dir);
        let f = grab(&dir, 400, 600);
        assert_eq!(f.generation_ranges, [(gens[1], gens[1])]);
        let none = grab(&dir, 600, 700);
        assert!(none.generation_ranges.is_empty());
        assert_eq!((none.max_generation, none.max_ordinal), (0, None));
        assert_eq!(replay(&dir, &grab(&dir, 600, 700), 600), (vec![], vec![]));
        assert_eq!(
            grab(&dir, 0, 1000).generation_ranges,
            [(gens[0], gens[2])],
            "the newly created empty generation is not captured"
        );
    }

    #[test]
    fn capture_after_list_watermark_catches_concurrent_eviction() {
        let root = Root::new("frontier-race");
        let dir = root.fill("app", &[100, 200, 300], &[]);
        let gens = numbers(&dir);
        // Eviction happens right between listing files and reading pruned.json:
        // gen 1 was listed (captured) AND pruned.json now reflects it -> replay must expire.
        let evicted = std::cell::Cell::new(false);
        let f = capture_with_hook(&dir, "logs/app".into(), 50, 400, || {
            store::evict_oldest_segment_locked(&dir, &layout::seg_name(gens[0])).unwrap();
            evicted.set(true);
        })
        .unwrap();
        assert!(evicted.get());
        assert!(
            f.pruned_through_ms.is_some_and(|w| w >= 100),
            "post-list watermark must observe eviction: {f:?}"
        );
        let (_, reasons) = replay(&dir, &f, 50);
        assert!(
            reasons
                .iter()
                .any(|r| r == "retention_gap" || r.starts_with("generation_missing:")),
            "concurrent eviction must never produce reproducible snapshot: {reasons:?}"
        );
    }
}
