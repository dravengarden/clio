use super::*;
use crate::store::{compress_lines, compress_old as compress};
use crate::{LogFsStore, QueryReport, query_dir_report, verify_dir};
use serde_json::{Value, json};
use std::fs;
use vela_core::{Definition, Filter};

thread_local! {
    /// Filter sections read on this thread.
    pub(super) static SECTIONS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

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
/// One sealed segment of records with these attributes.
fn with_attributes(tag: &str, attributes: impl IntoIterator<Item = Value>) -> Stream {
    let dir = sealed(tag);
    let mut raw = Definition::service("api").to_line(1) + "\n";
    for (i, attributes) in attributes.into_iter().enumerate() {
        let record = json!({
            "received_unix_nano": (i as u64 + 1) * 1_000_000,
            "body": format!("item{i}"),
            "attributes": attributes,
            "res": 1,
        });
        raw += &record.to_string();
        raw += "\n";
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    dir
}
fn equal(key: &str, value: &str) -> QuerySpec {
    QuerySpec {
        field_equals: BTreeMap::from([(key.into(), value.into())]),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
fn filter(text: &str) -> QuerySpec {
    QuerySpec {
        filter: Some(Filter::parse(text).unwrap()),
        limit: 100_000,
        max_bytes: 1 << 30,
        ..QuerySpec::default()
    }
}
/// The number of blocks that `spec` reads.
fn kept(blocks: &Blocks, spec: &QuerySpec) -> usize {
    blocks
        .select(spec, None, &mut false)
        .iter()
        .filter(|&&keep| keep)
        .count()
}
/// The same answer with and without the block index, which has to be used.
fn same_without_index(dir: &Path, specs: &[QuerySpec]) {
    let index = dir.join(layout::blocks_name(5));
    let bytes = fs::read(&index).unwrap();
    assert!(open(dir).is_some());
    let with: Vec<_> = specs
        .iter()
        .map(|spec| query_dir_report(dir, spec).unwrap())
        .collect();
    fs::remove_file(&index).unwrap();
    for (spec, with) in specs.iter().zip(with) {
        let without = query_dir_report(dir, spec).unwrap();
        assert!(!with.incomplete() && !without.incomplete(), "{spec:?}");
        assert_eq!(with.records, without.records, "{spec:?}");
    }
    fs::write(&index, bytes).unwrap();
}
/// Damage after sealing, which only a read of the damaged part finds: the block
/// index still claims the payload.
fn rot(dir: &Path, payload: &[u8]) {
    fs::write(dir.join(layout::seg_name(5)), payload).unwrap();
    let path = dir.join(layout::blocks_name(5));
    let mut file = fs::read(&path).unwrap();
    let len = u64::from_le_bytes(file[8..16].try_into().unwrap()) as usize + 16;
    // After the seal id: generation, metadata checksum, payload and raw length.
    let mut at = 32;
    for _ in 0..4 {
        at += file[at..].iter().position(|&b| b < 128).unwrap() + 1;
    }
    let end = at + file[at..].iter().position(|&b| b < 128).unwrap() + 1;
    let mut sealed = Vec::new();
    build::put(&mut sealed, crate::now_epoch_ms() + 60_000);
    assert_eq!(sealed.len(), end - at);
    file.splice(at..end, sealed);
    let check = digest(&file[..len]).to_le_bytes();
    file[len..len + 8].copy_from_slice(&check);
    fs::write(&path, file).unwrap();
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
    Blocks::open(dir, 5, None).map(|meta| meta.blocks.unwrap())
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
        blocks
            .select(&spec, None, &mut false)
            .iter()
            .filter(|&&keep| keep)
            .count()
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
    let mut bytes = fs::read(&path).unwrap();
    let hit = &blocks.parts[1];
    bytes[hit.offset as usize + hit.len / 2] ^= 4;
    fs::write(&path, &bytes).unwrap();
    let mut reader = blocks.reader().unwrap();
    for number in 0..blocks.parts.len() {
        assert_eq!(reader.read(number).is_ok(), number != 1);
    }
    // A file that changed after it was sealed has no usable block index. Its
    // version 7 index reads every frame, so even a query that needs none of
    // the damaged records finds out.
    assert!(open(&dir).is_none());
    assert_eq!(last(&dir).unreadable, 1);

    // Damage that comes later is found by the queries that read it. A query
    // that needs only intact blocks is complete.
    rot(&dir, &bytes);
    assert!(open(&dir).is_some());
    let report = last(&dir);
    assert_eq!((report.records.len(), report.unreadable), (1, 0));
    let all = query(&dir, "word");
    assert_eq!(all.unreadable, 1);
    assert_eq!(all.records.len() as u64, 3000 - blocks.parts[1].records);
    assert_eq!(
        verify_dir(&dir, &crate::compute::fast()).unwrap().damaged,
        [5]
    );
}

#[test]
fn verify_reads_every_frame_and_records_nothing() {
    let dir = compressed("verify");
    let names = |dir: &Path| {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let pace = crate::compute::fast();
    // The owner keeps running.
    let owner = LogFsStore::open(&*dir, None).unwrap();
    let before = names(&dir);
    let report = verify_dir(&dir, &pace).unwrap();
    assert_eq!((report.segments, report.damaged.len()), (1, 0));
    let path = dir.join(layout::seg_name(5));
    assert_eq!(report.bytes, fs::metadata(&path).unwrap().len());
    assert_eq!(names(&dir), before);

    let intact = fs::read(&path).unwrap();
    let blocks = open(&dir).unwrap();
    // Damage in any frame, in the trailer, or a missing trailer.
    let last = blocks.parts.last().unwrap();
    let damages = [
        blocks.parts[0].offset as usize + 20,
        (last.offset as usize) + last.len / 2,
        intact.len() - 3,
    ];
    for at in damages {
        let mut bytes = intact.clone();
        bytes[at] ^= 1;
        rot(&dir, &bytes);
        assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [5], "{at}");
    }
    rot(&dir, &intact[..intact.len() - seal::LEN as usize]);
    assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [5]);
    rot(&dir, &intact);
    assert_eq!(verify_dir(&dir, &pace).unwrap().damaged, [0; 0]);
    assert_eq!(names(&dir), before);
    drop(owner);
}

#[test]
fn the_seal_trailer_is_skipped_by_decoders() {
    let dir = compressed("trailer");
    let path = dir.join(layout::seg_name(5));
    let bytes = fs::read(&path).unwrap();
    let meta = layout::read_meta(&dir.join(layout::idx_name(5))).unwrap();
    let blocks = open(&dir).unwrap();
    let (len, trailer) = seal::read(&path).unwrap();
    let trailer = trailer.unwrap();
    assert_eq!(len, bytes.len() as u64);
    assert_eq!(Some(trailer), meta.expected_trailer());
    assert_eq!(trailer.generation, 5);
    assert_eq!(trailer.frames, blocks.parts.len() as u64);
    assert_eq!(trailer.data_len + seal::LEN, len);
    // A zstd skippable frame of 40 bytes.
    let end = &bytes[bytes.len() - seal::LEN as usize..];
    assert_eq!(end[..8], [0x5E, 0x2A, 0x4D, 0x18, 40, 0, 0, 0]);
    assert_eq!(&end[8..24], &trailer.id);

    // Any decoder sees the exact raw generation.
    let raw = zstd::decode_all(&bytes[..]).unwrap();
    assert_eq!(raw.len() as u64, meta.raw_bytes);
    let mut sealed = Vec::new();
    seal::Frames::new(&bytes[..], trailer)
        .unwrap()
        .read_to_end(&mut sealed)
        .unwrap();
    assert_eq!(sealed, raw);
    // Two seals of the same records differ only in their id.
    let again = compressed("trailer-again");
    let other = fs::read(again.join(layout::seg_name(5))).unwrap();
    let len = bytes.len();
    assert_eq!(other.len(), len);
    assert_eq!(other[..len - 40], bytes[..len - 40]);
    assert_eq!(other[len - 24..], bytes[len - 24..]);
    assert_ne!(other, bytes);
}

#[test]
fn value_filters_never_exclude_a_matching_block() {
    let mut state = 7_u64;
    let mut next = |n: u64| {
        state = crate::bloom::splitmix64(state);
        state % n
    };
    let attributes: Vec<Value> = (0..5000)
        .map(|i| {
            let tier = ["gold", "silver", "bronze"][next(3) as usize];
            let mut attributes = json!({
                "user.id": format!("u{}", next(400)),
                "tier": tier,
                "n": next(50),
                "obj": {"k": format!("v{}", next(20))},
                "big": format!("b{i}"),
                "pad": "x".repeat(next(200) as usize),
            });
            if i % 7 == 0 {
                attributes["rare"] = json!(format!("r{}", i / 7 % 5));
            }
            if i > 4000 {
                // Only the last blocks have this one.
                attributes["late"] = json!("yes");
            }
            attributes
        })
        .collect();
    let dir = with_attributes("never", attributes);
    let blocks = open(&dir).unwrap();
    assert!(blocks.parts.len() > 3, "{}", blocks.parts.len());
    let mut specs = Vec::new();
    for _ in 0..40 {
        let user = format!("u{}", next(500));
        let value = format!("v{}", next(25));
        specs.extend([
            equal("user.id", &user),
            equal("n", &next(60).to_string()),
            equal("big", &format!("b{}", next(6000))),
            equal("rare", &format!("r{}", next(7))),
            equal("obj", &format!(r#"{{"k":"{value}"}}"#)),
            filter(&format!(r#"attributes.obj.k = "{value}""#)),
            filter(&format!(
                r#"attributes["user.id"] in ["{user}", "u{}"]"#,
                next(500)
            )),
            filter(&format!(
                r#"attributes.tier = "gold" and attributes["user.id"] = "{user}""#
            )),
            filter(&format!(
                r#"attributes.rare = "r1" or attributes.rare = "{value}""#
            )),
            filter(&format!(
                r#"attributes.rare = "r1" or attributes.tier = "{value}""#
            )),
            filter(&format!(r#"not attributes["user.id"] = "{user}""#)),
        ]);
    }
    specs.extend([
        equal("late", "yes"),
        equal("late", "no"),
        equal("absent", "x"),
    ]);
    same_without_index(&dir, &specs);
    // And they prune.
    assert!(kept(&blocks, &equal("late", "yes")) < blocks.parts.len());
    assert_eq!(kept(&blocks, &equal("absent", "x")), 0);
    // Filters have false positives.
    let absent: usize = (0..20)
        .map(|i| {
            kept(&blocks, &equal("user.id", &format!("u-absent{i}")))
                + kept(
                    &blocks,
                    &filter(&format!(r#"attributes.obj.k = "none{i}""#)),
                )
        })
        .sum();
    assert!(absent <= 4, "{absent}");
}

#[test]
fn nested_and_typed_values_are_reachable_by_equality() {
    let attributes = (0..2000).map(|i| {
        json!({
            "http": {"route": "/a", "code": 200, "inner": {"deep": "d"}, "x.y": "dotted"},
            "count": 7,
            "flag": true,
            "nothing": null,
            "ratio": 0.5,
            "dotted.key": "x",
            "list": ["a"],
            "span_id": format!("{i:016x}"),
            "pad": format!("{i:0>200}"),
        })
    });
    let dir = with_attributes("nested", attributes);
    let blocks = open(&dir).unwrap();
    let all = blocks.parts.len();
    let found = [
        equal("count", "7"),
        equal("flag", "true"),
        equal("nothing", "null"),
        equal("ratio", "0.5"),
        equal("list", r#"["a"]"#),
        equal("dotted.key", "x"),
        equal(
            "http",
            r#"{"code":200,"inner":{"deep":"d"},"route":"/a","x.y":"dotted"}"#,
        ),
        filter(r#"attributes.http.route = "/a""#),
        filter(r#"attributes.http.inner.deep = "d""#),
        filter(r#"attributes.http.x.y = "dotted""#),
        filter(r#"attributes["dotted.key"] = "x""#),
        filter("attributes.count = 7"),
    ];
    for spec in &found {
        assert_eq!(kept(&blocks, spec), all, "{spec:?}");
        assert_eq!(
            query_dir_report(&*dir, spec).unwrap().records.len(),
            2000,
            "{spec:?}"
        );
    }
    let missing = [
        equal("count", "8"),
        equal("flag", "false"),
        equal("http", "/a"),
        filter(r#"attributes.http.route = "/b""#),
        filter(r#"attributes.http.inner = "d""#),
        filter(r#"attributes["dotted.key"] = "y""#),
    ];
    for spec in &missing {
        assert_eq!(kept(&blocks, spec), 0, "{spec:?}");
    }
    // Span ids are left to their own filter.
    let span = equal("span_id", &format!("{:016x}", 7));
    assert_eq!(kept(&blocks, &equal("span_id", "none")), all);
    assert_eq!(query_dir_report(&*dir, &span).unwrap().records.len(), 1);
    same_without_index(
        &dir,
        &[found.to_vec(), missing.to_vec(), vec![span]].concat(),
    );
}

#[test]
fn keys_over_budget_are_marked_and_never_pruned() {
    // Every record has a value of its own.
    let dir = with_attributes(
        "values",
        (0..4000).map(|i| json!({"id": format!("{i:0>40}"), "small": "s"})),
    );
    let blocks = open(&dir).unwrap();
    let full = |b: &Block| b.records > 1024;
    assert!(blocks.parts.iter().filter(|b| full(b)).count() > 1);
    let keep = blocks.select(&equal("id", "absent"), None, &mut false);
    for (keep, block) in keep.iter().zip(&blocks.parts) {
        assert!(*keep || !full(block));
    }
    assert_eq!(kept(&blocks, &equal("small", "absent")), 0);
    let found = equal("id", &format!("{:0>40}", 1234));
    assert_eq!(query_dir_report(&*dir, &found).unwrap().records.len(), 1);
    same_without_index(&dir, &[found, equal("id", "absent")]);

    // A block with more keys has no value filter.
    let dir = with_attributes(
        "keys",
        (0..300).map(|i| {
            let keys = (0..300).map(|k| (format!("k{k}"), json!(format!("{i}"))));
            Value::Object(keys.collect())
        }),
    );
    let blocks = open(&dir).unwrap();
    assert!(
        blocks
            .parts
            .iter()
            .any(|b| b.filters[Kind::Value as usize].is_none())
    );
    for block in &blocks.parts {
        assert!(block.filters[Kind::Text as usize].is_some());
    }
    assert_eq!(kept(&blocks, &equal("k1", "absent")), blocks.parts.len());
    same_without_index(&dir, &[equal("k1", "absent"), equal("k299", "17")]);
}

#[test]
fn value_filters_are_dropped_before_the_index_is_omitted() {
    let mut state = 11_u64;
    let mut next = || {
        state = crate::bloom::splitmix64(state);
        state % 1000
    };
    // Values that compress far better than a filter can keep them.
    let attributes: Vec<Value> = (0..8000)
        .map(|_| {
            let keys = (0..24).map(|k| (format!("k{k}"), json!(format!("{:03}", next()))));
            let mut attributes: serde_json::Map<_, _> = keys.collect();
            attributes.insert("few".into(), json!(format!("{}", next() % 4)));
            Value::Object(attributes)
        })
        .collect();
    let dir = with_attributes("drop", attributes);
    let blocks = open(&dir).unwrap();
    let has = |kind: Kind| {
        blocks
            .parts
            .iter()
            .any(|b| b.filters[kind as usize].is_some())
    };
    assert!(!has(Kind::ValueHigh));
    assert!(has(Kind::Value) && has(Kind::Text));
    let size = fs::metadata(dir.join(layout::blocks_name(5)))
        .unwrap()
        .len();
    let payload = fs::metadata(dir.join(layout::seg_name(5))).unwrap().len();
    assert!(size <= (payload / 4).max(64 * 1024), "{size} {payload}");
    // Keys whose values were left out keep their blocks.
    let keep = blocks.select(&equal("k3", "absent"), None, &mut false);
    for (keep, block) in keep.iter().zip(&blocks.parts) {
        assert!(*keep || block.records < 1000);
    }
    assert_eq!(kept(&blocks, &equal("few", "absent")), 0);
    same_without_index(
        &dir,
        &[equal("k3", "007"), equal("few", "2"), equal("few", "9")],
    );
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
            let spec = QuerySpec {
                contains: Some("item1234 ".into()),
                ..QuerySpec::default()
            };
            blocks.select(&spec, None, &mut false);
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
    assert!(
        compress_lines(
            &dir,
            5,
            3,
            Some(&hook),
            crate::fs_security::EvidenceAccess::Private
        )
        .unwrap()
    );
    let asked = hook.0.into_inner().unwrap();
    assert!(asked[0] > asked[1], "{asked:?}");
    assert!(!dir.join(layout::blocks_name(5)).exists());
    assert_eq!(query(&dir, "word").records.len(), 3000);
}

#[test]
fn span_id_objects_are_indexed_like_other_attributes() {
    let dir = with_attributes(
        "span-object",
        (0..3000).map(|i| {
            let pad = format!("{i:0>200}");
            if i < 1500 {
                json!({"span_id": format!("{i:016x}"), "pad": pad})
            } else {
                json!({"span_id": {"child": format!("c{}", i % 3)}, "pad": pad})
            }
        }),
    );
    let blocks = open(&dir).unwrap();
    let child = filter(r#"attributes.span_id.child = "c1""#);
    assert!(kept(&blocks, &child) > 0);
    assert_eq!(query_dir_report(&*dir, &child).unwrap().records.len(), 500);
    assert_eq!(
        kept(&blocks, &filter(r#"attributes.span_id.child = "none""#)),
        0
    );
    same_without_index(
        &dir,
        &[
            child,
            equal("span_id", r#"{"child":"c2"}"#),
            equal("span_id", &format!("{:016x}", 9)),
        ],
    );
}

#[test]
fn a_block_index_is_used_only_with_a_trusted_segment_index() {
    let dir = compressed("trusted-index");
    let path = dir.join(layout::idx_name(5));
    let intact = fs::read_to_string(&path).unwrap();
    assert!(open(&dir).is_some());
    let tail = &intact[intact.find("\"seal\"").unwrap()..];
    let record_count = format!("\"record_count\": {}", 3000);
    assert!(intact.contains(&record_count), "{intact}");
    for damaged in [
        // An earlier field that the checksum covers.
        intact.replace(&record_count, "\"record_count\": 2999"),
        // Not an index at all, with the right end.
        format!("{{\"version\": 7,\n  {tail}"),
        format!("garbage {tail}"),
    ] {
        fs::write(&path, &damaged).unwrap();
        assert!(open(&dir).is_none(), "{damaged}");
        let report = query(&dir, "item1234 ");
        assert_eq!(report.records.len(), 1);
    }
    fs::write(&path, &intact).unwrap();
    assert!(open(&dir).is_some());
}

/// Wants every block when it is selected, and none once it was read.
#[derive(Default)]
struct Late(std::collections::HashSet<*const Block>);
impl crate::scan::Visit<()> for Late {
    fn select(&mut self, blocks: &Blocks, _: &vela_compute::Pacer, _: &mut bool) -> Vec<usize> {
        (0..blocks.parts.len()).rev().collect()
    }
    fn wants(&mut self, block: &Block) -> bool {
        self.0.insert(std::ptr::from_ref(block))
    }
    fn accept(&mut self, _: (u8, u64), _: u64, (): ()) -> std::ops::ControlFlow<()> {
        std::ops::ControlFlow::Continue(())
    }
}

fn scan_with(listing: layout::Listing, visitor: &mut Late) -> usize {
    let files = crate::scan::newest_first(listing);
    let pace = crate::compute::fast();
    crate::scan::scan(&files, None, &pace, |_| Some(()), visitor).unreadable
}

#[test]
fn damage_in_a_block_that_was_read_is_reported_even_when_not_needed() {
    let dir = compressed("late");
    let blocks = open(&dir).unwrap();
    let listing = || layout::list_for_query(&dir, None).unwrap();
    assert_eq!(scan_with(listing(), &mut Late::default()), 0);
    let path = dir.join(layout::seg_name(5));
    let mut bytes = fs::read(&path).unwrap();
    let hit = &blocks.parts[1];
    bytes[hit.offset as usize + hit.len / 2] ^= 4;
    rot(&dir, &bytes);
    assert!(open(&dir).is_some());
    assert_eq!(scan_with(listing(), &mut Late::default()), 1);
}

#[test]
fn a_segment_sealed_during_a_scan_is_read_through_its_index() {
    let dir = sealed("race");
    let path = dir.join(layout::seg_name(5));
    let raw = fs::read(dir.join(layout::active_name(5))).unwrap();
    // Listed as an active file, which is sealed before it is read.
    let listing = layout::list_for_query(&dir, None).unwrap();
    assert_eq!(listing.actives.len(), 1);
    assert!(compress(&dir, 5, 3).unwrap());
    assert_eq!(scan_with(listing, &mut Late::default()), 0);

    // The same with a replacement whose seal does not match its index.
    for name in [
        layout::seg_name(5),
        layout::idx_name(5),
        layout::blocks_name(5),
    ] {
        fs::remove_file(dir.join(name)).unwrap();
    }
    fs::write(dir.join(layout::active_name(5)), &raw).unwrap();
    let listing = layout::list_for_query(&dir, None).unwrap();
    assert_eq!(listing.actives.len(), 1);
    assert!(compress(&dir, 5, 3).unwrap());
    let mut bytes = fs::read(&path).unwrap();
    let at = bytes.len() - 30;
    bytes[at] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(scan_with(listing, &mut Late::default()), 1);
}

#[test]
fn a_selection_reads_each_filter_once_at_its_pace() {
    let dir = with_attributes(
        "sections",
        (0..3000).map(|i| {
            let mut attributes =
                json!({"a": format!("{}", i % 7), "b": "x", "pad": format!("{i:0>200}")});
            for k in 0..20 {
                attributes[format!("k{k}")] = json!(format!("{}", (i + k) % 31));
            }
            attributes
        }),
    );
    let blocks = open(&dir).unwrap();
    let spec = QuerySpec {
        field_equals: BTreeMap::from([("a".into(), "3".into()), ("b".into(), "x".into())]),
        filter: Some(
            Filter::parse(r#"attributes.a in ["3", "4"] and attributes.c = "y""#).unwrap(),
        ),
        ..QuerySpec::default()
    };
    let before = SECTIONS_READ.get();
    assert_eq!(kept(&blocks, &spec), 0);
    // Only the base value filter: every key has few values.
    assert_eq!(SECTIONS_READ.get() - before, 1);

    // Reading it is charged to the pace of the query.
    let len = blocks.sections[Kind::Value as usize].1 as u64;
    assert!(len > 1000, "{len}");
    let limits = vela_compute::Limits {
        profile: Some("performance".into()),
        max_read_bytes_per_sec: Some(vela_compute::Size::Bytes(len * 5)),
        ..Default::default()
    };
    let pace = vela_compute::Pacer::new(limits.resolve().unwrap(), false);
    let spec = equal("a", "3");
    blocks.select(&spec, Some(&pace), &mut false);
    assert!(pace.throttled_ms() >= 100, "{}", pace.throttled_ms());

    // Past its deadline, a selection reads nothing and keeps every block.
    let limits = vela_compute::Limits {
        profile: Some("performance".into()),
        max_wall_ms: Some(1),
        ..Default::default()
    };
    let pace = vela_compute::Pacer::new(limits.resolve().unwrap(), false);
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert!(pace.expired());
    let before = SECTIONS_READ.get();
    let keep = blocks.select(&spec, Some(&pace), &mut false);
    assert_eq!(SECTIONS_READ.get(), before);
    assert!(keep.iter().all(|&keep| keep));
}

#[test]
fn a_block_longer_than_any_block_is_never_read() {
    let dir = std::env::temp_dir().join(format!("vela-blocks-long-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    drop(LogFsStore::open(&dir, None).unwrap());
    let dir = Stream(dir);
    let mut raw = Definition::service("api").to_line(1) + "\n";
    for i in 0..6000 {
        raw += &line(i);
        raw += "\n";
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    let wanted = query(&dir, "item1234 ").records;
    assert_eq!(wanted.len(), 1);

    // Claim all raw bytes for the first block and none for the others: the
    // total still matches the segment, behind a right digest.
    let parts: Vec<_> = open(&dir)
        .unwrap()
        .parts
        .iter()
        .map(|b| (b.len, b.raw_len))
        .collect();
    let total: usize = parts.iter().map(|&(_, raw_len)| raw_len).sum();
    assert!(total as u64 > MAX_BLOCK_RAW_BYTES);
    let path = dir.join(layout::blocks_name(5));
    let mut file = fs::read(&path).unwrap();
    let mut len = u64::from_le_bytes(file[8..16].try_into().unwrap()) as usize + 16;
    for (n, &(packed, raw_len)) in parts.iter().enumerate() {
        let encode = |raw_len: usize| {
            let mut out = Vec::new();
            build::put(&mut out, packed as u64);
            build::put(&mut out, raw_len as u64);
            out
        };
        let (old, new) = (encode(raw_len), encode(if n == 0 { total } else { 0 }));
        let at = file[..len]
            .windows(old.len())
            .position(|w| w == old)
            .unwrap();
        file.splice(at..at + old.len(), new.iter().copied());
        len = len + new.len() - old.len();
    }
    file[8..16].copy_from_slice(&((len - 16) as u64).to_le_bytes());
    let check = digest(&file[..len]).to_le_bytes();
    file[len..len + 8].copy_from_slice(&check);
    fs::write(&path, file).unwrap();

    assert!(open(&dir).is_none());
    let report = query(&dir, "item1234 ");
    assert_eq!((report.records, report.unreadable), (wanted, 0));
}

#[test]
fn verify_counts_records_as_sealing_does() {
    let dir = std::env::temp_dir().join(format!("vela-blocks-blank-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    drop(LogFsStore::open(&dir, None).unwrap());
    let dir = Stream(dir);
    let mut raw = Definition::service("api").to_line(1) + "\r\n";
    for i in 0..10 {
        raw += &line(i);
        raw += ["\n", "\r\n", "\n \t\n", "\n\r\n", "\n\n"][i as usize % 5];
    }
    fs::write(dir.join(layout::active_name(5)), raw).unwrap();
    assert!(compress(&dir, 5, 3).unwrap());
    let meta = layout::read_meta(&dir.join(layout::idx_name(5))).unwrap();
    assert_eq!(meta.record_count, 10);
    let report = verify_dir(&dir, &crate::compute::fast()).unwrap();
    assert_eq!((report.segments, report.damaged), (1, vec![]));
}

#[test]
fn verify_reports_half_segments_without_a_raw_copy() {
    let dir = compressed("orphans");
    let pace = crate::compute::fast();
    let [payload, index, raw] = [
        layout::seg_name(5),
        layout::idx_name(5),
        layout::active_name(5),
    ]
    .map(|name| dir.join(name));
    let (intact, meta) = (fs::read(&payload).unwrap(), fs::read(&index).unwrap());
    let found = || {
        let report = verify_dir(&dir, &pace).unwrap();
        (report.segments, report.damaged, report.orphans)
    };
    assert_eq!(found(), (1, vec![], vec![]));

    // Only a payload, or only an index.
    fs::remove_file(&index).unwrap();
    assert_eq!(found(), (0, vec![], vec![5]));
    fs::write(&index, &meta).unwrap();
    fs::remove_file(&payload).unwrap();
    assert_eq!(found(), (0, vec![], vec![5]));

    // A raw copy still covers the generation, as while it is sealed.
    fs::write(&raw, line(0) + "\n").unwrap();
    assert_eq!(found(), (0, vec![], vec![]));
    fs::write(&payload, &intact).unwrap();
    fs::remove_file(&index).unwrap();
    assert_eq!(found(), (0, vec![], vec![]));
}
