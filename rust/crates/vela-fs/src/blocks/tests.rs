use super::*;
use crate::checks::{CHECKS_FILE, Verification};
use crate::store::{compress, compress_with_delta_budgeted};
use crate::{EvidenceAccess, FsError, LogFsStore, QueryReport, query_dir_report, verify_dir};
use std::fs;
use vela_core::Definition;

struct Stream(PathBuf);
impl Drop for Stream {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl std::ops::Deref for Stream {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

fn line(i: u64) -> String {
    format!(
        r#"{{"received_unix_nano":{},"body":"item{i} word{}","attributes":{{"pad":"{}"}},"res":1}}"#,
        (i + 1) * 1_000_000,
        ["alpha", "beta", "gamma"][(i % 3) as usize],
        "x".repeat(400),
    )
}

/// One sealed segment of 3000 records in about 6 blocks. Id 1 is redefined in
/// the middle of a block.
fn sealed(tag: &str) -> Stream {
    let dir = std::env::temp_dir().join(format!("vela-blocks-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    drop(LogFsStore::open(&dir, None).unwrap());
    let mut raw = String::new();
    for i in 0..3000 {
        if i % 1700 == 0 {
            raw += &Definition::service(if i == 0 { "api" } else { "web" }).to_line(1);
            raw += "\n";
        }
        raw += &line(i);
        raw += "\n";
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    Stream(dir)
}
fn compressed(tag: &str) -> Stream {
    let dir = sealed(tag);
    assert!(compress(&dir, 5, 3).unwrap());
    dir
}
fn query(dir: &Path, contains: &str) -> QueryReport {
    query_from(dir, contains, 0)
}
fn query_from(dir: &Path, contains: &str, from_ms: u64) -> QueryReport {
    let spec = QuerySpec {
        from_ms: Some(from_ms),
        contains: Some(contains.into()),
        limit: 10_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    };
    query_dir_report(dir, &spec).unwrap()
}
fn open(dir: &Path) -> Option<Arc<Blocks>> {
    Blocks::open(dir, 5, &Checks::load(dir), None).map(|meta| meta.blocks.unwrap())
}

#[test]
fn every_block_decodes_alone_with_its_own_definitions() {
    let dir = compressed("alone");
    let blocks = open(&dir).unwrap();
    assert!(blocks.parts.len() > 4, "{}", blocks.parts.len());
    assert!(!blocks.stable);
    let mut seen = 0;
    for number in (0..blocks.parts.len()).rev() {
        let mut reader = blocks.reader().unwrap();
        let text = reader.read(number).unwrap();
        let mut decoder = vela_core::LineDecoder::default();
        let rows: Vec<_> = text
            .definitions
            .into_iter()
            .chain(text.lines.lines())
            .filter_map(|line| decoder.decode(line))
            .collect();
        for row in &rows {
            let service = if row.ts_ms > 1700 { "web" } else { "api" };
            assert_eq!(row.service, service, "{}", row.ts_ms);
        }
        let block = &blocks.parts[number];
        assert_eq!(rows.len() as u64, block.records);
        let counted: u64 = block.counts.iter().map(|count| count.2).sum();
        assert_eq!(counted, block.records);
        seen += rows.len();
    }
    assert_eq!(seen, 3000);
    assert_eq!(query(&dir, "item1700 ").records[0].service, "web");

    // Other tools, and older versions, see one plain zstd stream.
    let file = fs::File::open(dir.join(layout::seg_name(5))).unwrap();
    let raw = std::io::read_to_string(zstd::Decoder::new(file).unwrap()).unwrap();
    let records: Vec<&str> = raw.lines().filter(|l| !l.contains("vela_def")).collect();
    assert_eq!(records, (0..3000).map(line).collect::<Vec<_>>());
}

#[test]
fn a_search_text_can_start_and_end_within_words() {
    let dir = compressed("words");
    let blocks = open(&dir).unwrap();
    let count = |text: &str| {
        let spec = QuerySpec {
            contains: Some(text.into()),
            ..QuerySpec::default()
        };
        blocks.select(&spec).iter().filter(|&&keep| keep).count()
    };
    for text in ["EM2999", "lph", "ordalpha", "word"] {
        assert!(!query(&dir, text).records.is_empty(), "{text}");
        assert!(count(text) > 0, "{text}");
    }
    assert_eq!(count("epsilon"), 0);
    assert_eq!(count("item2999 word2"), 0);
    assert_eq!(count("7"), blocks.parts.len());
}

#[test]
fn damage_in_one_block_leaves_the_others() {
    let dir = compressed("one");
    // Only the last block reaches this time.
    let last = |dir: &Path| query_from(dir, "item2999 ", 2990);
    let blocks = open(&dir).unwrap();
    let path = dir.join(layout::seg_name(5));
    let intact = fs::read(&path).unwrap();
    let mut bytes = intact.clone();
    let hit = &blocks.parts[1];
    bytes[hit.offset as usize + hit.len / 2] ^= 4;
    fs::write(&path, &bytes).unwrap();
    let mut reader = blocks.reader().unwrap();
    for number in 0..blocks.parts.len() {
        assert_eq!(reader.read(number).is_ok(), number != 1);
    }
    // A file that changed after it was sealed is not trusted, so even a query
    // that needs none of the damaged records finds out.
    assert!(open(&dir).is_none());
    assert_eq!(last(&dir).unreadable, 1);

    // The same once the change is too long ago to notice, but found by a check.
    assert_eq!(verify_dir(&dir).unwrap().damaged, [5]);
    assert!(open(&dir).is_none());
    assert_eq!(last(&dir).unreadable, 1);

    // Nobody knows about damage for as long as a segment is trusted.
    fs::remove_file(dir.join(CHECKS_FILE)).unwrap();
    let write = |at: u64| {
        let file = format!(r#"{{"version":1,"checked":[[5,5,{at}]],"damaged":[]}}"#);
        fs::write(dir.join(CHECKS_FILE), file).unwrap();
    };
    write(crate::now_epoch_ms());
    let report = last(&dir);
    assert_eq!((report.records.len(), report.unreadable), (1, 0));
    let all = query(&dir, "word");
    assert_eq!(all.unreadable, 1);
    assert_eq!(all.records.len() as u64, 3000 - blocks.parts[1].records);

    // Once found, damage is reported until a later check finds none.
    fs::write(&path, &intact).unwrap();
    let file = r#"{"version":1,"checked":[],"damaged":[[5,1]]}"#;
    fs::write(dir.join(CHECKS_FILE), file).unwrap();
    let report = last(&dir);
    assert_eq!((report.records.len(), report.unreadable), (1, 1));
    assert_eq!(verify_dir(&dir).unwrap().damaged, [0; 0]);
    assert_eq!(last(&dir).unreadable, 0);
    fs::write(&path, &bytes).unwrap();

    // A check from the future proves nothing, and neither does garbage.
    write(crate::now_epoch_ms() + 60_000);
    assert_eq!(last(&dir).unreadable, 1);
    fs::write(dir.join(CHECKS_FILE), "{").unwrap();
    assert!(last(&dir).unreadable > 0);
}

#[test]
fn trust_ends_three_days_after_the_last_check() {
    let dir = compressed("age");
    let day = 24 * 3_600_000;
    let payload = fs::symlink_metadata(dir.join(layout::seg_name(5))).unwrap();
    let sealed = sealed_ms(&dir, 5).unwrap();
    let trusted =
        |days: u64, checks: Checks| checks.at(sealed + days * day).trusts(5, sealed, &payload);
    assert!(trusted(3, Checks::load(&dir)));
    assert!(!trusted(4, Checks::load(&dir)));
    let checks = Checks::load(&dir).checked_at(5, sealed + 2 * day);
    assert!(trusted(5, checks.clone()));
    assert!(!trusted(6, checks));
}

#[test]
fn checks_are_due_once_a_day_and_forget_reclaimed_segments() {
    let dir = compressed("due");
    let mut verification = Verification::start(&dir, false).unwrap();
    assert!(verification.step().is_none(), "sealing reads it in full");
    let mut verification = Verification::start(&dir, true).unwrap();
    assert!(verification.step().is_some());
    assert!(verification.must_save());
    let (added, removed) = verification.save(EvidenceAccess::Private).unwrap();
    let len = fs::metadata(dir.join(CHECKS_FILE)).unwrap().len();
    assert_eq!((added, removed), (len, 0));
    assert!(len <= verification.save_bytes());
    assert!(verification.step().is_none() && !verification.must_save());
    assert!(open(&dir).is_some());

    fs::remove_file(dir.join(layout::seg_name(5))).unwrap();
    let mut verification = Verification::start(&dir, true).unwrap();
    assert!(verification.step().is_none());
    verification.save(EvidenceAccess::Private).unwrap();
    let file = fs::read_to_string(dir.join(CHECKS_FILE)).unwrap();
    assert!(file.contains(r#""checked":[]"#), "{file}");
    // The index alone is of no use, and goes with the next owner.
    drop(LogFsStore::open(&*dir, None).unwrap());
    assert!(!dir.join(layout::blocks_name(5)).exists());
}

#[test]
fn no_damage_to_the_index_changes_an_answer_or_panics() {
    let dir = compressed("fuzz");
    let path = dir.join(layout::blocks_name(5));
    let intact = fs::read(&path).unwrap();
    let wanted = query(&dir, "item1234 ").records;
    assert_eq!(wanted.len(), 1);
    let same = |bytes: &[u8]| {
        fs::write(&path, bytes).unwrap();
        let report = query(&dir, "item1234 ");
        assert_eq!((report.records, report.unreadable), (wanted.clone(), 0));
    };
    for len in (0..intact.len()).step_by(intact.len() / 40) {
        same(&intact[..len]);
    }
    for at in (0..intact.len()).step_by(intact.len() / 150) {
        let mut bytes = intact.clone();
        bytes[at] = !bytes[at];
        same(&bytes);
    }
    // Wrong lengths behind a right digest must not allocate or panic.
    let len = u64::from_le_bytes(intact[8..16].try_into().unwrap()) as usize + 16;
    for at in 16..len {
        let mut bytes = intact.clone();
        bytes[at] = 0xff;
        let check = digest(&bytes[..len]).to_le_bytes();
        bytes[len..len + 8].copy_from_slice(&check);
        fs::write(&path, bytes).unwrap();
        if let Some(blocks) = open(&dir) {
            blocks.select(&QuerySpec {
                contains: Some("item1234 ".into()),
                ..QuerySpec::default()
            });
        }
    }
}

#[test]
fn an_index_of_another_payload_is_not_used() {
    let dir = compressed("reused");
    let path = dir.join(layout::blocks_name(5));
    let old = fs::read(&path).unwrap();
    for name in [layout::seg_name(5), layout::idx_name(5)] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    let raw = format!("{}\n{}\n", Definition::service("api").to_line(1), line(1));
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    compress(&dir, 5, 3).unwrap();
    assert!(open(&dir).is_some());
    fs::write(&path, old).unwrap();
    assert!(open(&dir).is_none());
    assert_eq!(query(&dir, "item1 ").records.len(), 1);
}

#[test]
fn without_room_a_segment_is_sealed_without_an_index() {
    struct Guard;
    impl crate::DiskBudgetGuard for Guard {
        fn settle(self: Box<Self>, _: u64, _: u64) {}
        fn mark_dirty(self: Box<Self>) {}
    }
    struct Hook(std::sync::Mutex<Vec<u64>>);
    impl crate::DiskBudgetHook for Hook {
        fn try_reserve(&self, bytes: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            let mut asked = self.0.lock().unwrap();
            asked.push(bytes);
            (asked.len() > 1).then(|| Box::new(Guard) as _)
        }
        fn begin_mutation(&self, _: u64) -> Option<Box<dyn crate::DiskBudgetGuard>> {
            Some(Box::new(Guard))
        }
    }
    let dir = sealed("room");
    let hook = Hook(std::sync::Mutex::default());
    assert!(compress_with_delta_budgeted(&dir, 5, 3, Some(&hook)).unwrap());
    let asked = hook.0.into_inner().unwrap();
    assert!(asked[0] > asked[1], "{asked:?}");
    assert!(!dir.join(layout::blocks_name(5)).exists());
    assert_eq!(query(&dir, "word").records.len(), 3000);
}

#[test]
fn only_the_owner_verifies() {
    let dir = compressed("owner");
    let owner = LogFsStore::open(&*dir, None).unwrap();
    assert!(matches!(verify_dir(&dir), Err(FsError::StreamBusy)));
    drop(owner);
    assert_eq!(verify_dir(&dir).unwrap().segments, 1);
}
