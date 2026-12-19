use serde_json::{Value, json};
use std::{
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use vela_core::{
    Definition, ExplicitHistogram, LocalSink, LogRecord,
    raw::{Kind, Sample, SampleValue, Series, Temporality::Cumulative},
};
use vela_fs::{
    LogFsStore,
    raw::{Budget, Limits, Loss, Writer},
};

const TRACE: &str = "abcdef0123456789abcdef0123456789";
const PARENT: &str = "aaaaaaaaaaaaaaaa";
const GROUP: &str = "v1:1111111111111111";
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "vela-errors-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn write(&self, stream: &str, rows: impl IntoIterator<Item = LogRecord>) {
        let mut store = LogFsStore::open(self.0.join(stream), None).unwrap();
        let def = Arc::new(Definition::service("api"));
        for row in rows {
            store.write(&row, Some(&def)).unwrap();
        }
        store.flush().unwrap();
    }
    fn run(&self, args: &[&str], exit: i32) -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_vela"));
        cmd.args(args).arg("--json");
        if args[0] == "trace" || (!args.contains(&"--sources") && !args.contains(&"--dir")) {
            cmd.arg("--data-dir").arg(&self.0);
        }
        let out = cmd.output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(exit),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        if args[0] == "errors" {
            validate_schema(&out.stdout);
        }
        serde_json::from_slice(&out.stdout).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// Reuse the repository's dependency-free JSON Schema validator. Adapt its
// OpenAPI reference prefix and enforce exactly one command-specific branch.
fn validate_schema(data: &[u8]) {
    let mut child=Command::new("python3").current_dir(concat!(env!("CARGO_MANIFEST_DIR"),"/../../..")).args(["-c",r"
import json, pathlib, runpy, sys
validate = runpy.run_path('scripts/check-openapi-contract.py')['validate_value']
schema = json.loads(pathlib.Path('contracts/error-diagnostics-v1.json').read_text().replace('#/$defs/', '#/components/schemas/'))
value = json.load(sys.stdin)
validate(schema['$defs'], schema, value, '$')
matches = []
for branch in schema['oneOf']:
    try:
        validate(schema['$defs'], branch, value, '$')
        matches.append(branch)
    except AssertionError:
        if value['command'] in branch['properties']['command']['enum']:
            raise
assert len(matches) == 1
"]).stdin(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(data).unwrap();
    assert!(child.wait().unwrap().success());
}
fn record(attrs: Value) -> LogRecord {
    LogRecord {
        received_unix_nano: 900_000_000_000,
        attributes: match attrs {
            Value::Object(map) => map,
            _ => panic!(),
        },
        body: Some(json!("incident")),
        ..Default::default()
    }
}
fn failure(group: &str, release: &str) -> LogRecord {
    record(
        json!({"vela.error.group":group,"vela.error.group_version":"v1","vela.error.is_failure":true,"vela.error.group_confidence":"high","service.version":release,"exception.type":"Timeout"}),
    )
}
fn span(meta: &Value) -> LogRecord {
    LogRecord {
        trace_id: Some(TRACE.into()),
        span_id: Some("bbbbbbbbbbbbbbbb".into()),
        event_name: Some("otel.span".into()),
        ..record(json!({"otel.span":meta}))
    }
}
#[test]
fn trace_coverage_and_completeness_decision_table() {
    let root = json!({"projection":"full","parent_provenance":"root"});
    for (meta, expected) in [
        (root.clone(), "complete_local"),
        (
            json!({"projection":"full","parent_provenance":"remote","parent_id":PARENT}),
            "complete_local",
        ),
        (
            json!({"projection":"full","parent_provenance":"local","parent_id":PARENT}),
            "partial",
        ),
        (
            json!({"projection":"full","parent_provenance":"unknown","parent_id":PARENT}),
            "unverified",
        ),
        (
            json!({"projection":"summary","parent_provenance":"root"}),
            "unverified",
        ),
        (
            json!({"projection":"diagnostic","parent_provenance":"root"}),
            "unverified",
        ),
        (json!({"duration_ms":2}), "unverified"),
        (
            json!({"projection":"full","parent_provenance":"root","stack_truncated":true}),
            "partial",
        ),
        (
            json!({"projection":"full","parent_provenance":"root","attrs_truncated":true}),
            "partial",
        ),
        (
            json!({"projection":"full","parent_provenance":"root","attrs_truncated":2}),
            "partial",
        ),
        (
            json!({"projection":"full","parent_provenance":"root","dropped_count":3}),
            "partial",
        ),
    ] {
        let d = Fixture::new();
        d.write("traces/api", [span(&meta)]);
        let r = d.run(&["trace", TRACE], 0);
        assert_eq!(r["coverage"], "complete");
        assert_eq!(r["trace_completeness"], expected, "{r}");
        for (provenance, key) in [
            ("remote", "remote_parent_boundaries"),
            ("local", "missing_local_parents"),
        ] {
            assert_eq!(
                r[key],
                if meta["parent_provenance"] == provenance {
                    json!([PARENT])
                } else {
                    json!([])
                }
            );
        }
    }
    let d = Fixture::new();
    d.write(
        "logs/api",
        [LogRecord {
            trace_id: Some(TRACE.into()),
            ..record(json!({}))
        }],
    );
    assert_eq!(
        d.run(&["trace", TRACE], 0)["trace_completeness"],
        "unverified"
    );
    d.write("traces/api", [span(&root)]);
    let r = d.run(&["trace", TRACE, "--limit", "1"], 3);
    assert_eq!(r["coverage"], "partial");
    assert_eq!(r["trace_completeness"], "partial");
}
#[test]
fn top_and_show_validate_schema_and_scrub_correlated_evidence() {
    let d = Fixture::new();
    let mut row = failure(GROUP, "A");
    row.trace_id = Some(TRACE.into());
    row.attributes.extend(json!({"exception.message":"token=secret123","exception.stacktrace":"x".repeat(9999),"vela.exception.frames":vec!["frame";40],"vela.breadcrumbs":vec!["crumb";42],"password":"secret123","vela.diagnostic":{"stack_truncated":true}}).as_object().unwrap().clone());
    let mut handled = failure(GROUP, "B");
    handled
        .attributes
        .insert("vela.error.is_failure".into(), false.into());
    handled.received_unix_nano -= 1_000_000;
    d.write("logs/api", [row, handled, record(json!({}))]);
    d.write(
        "traces/api",
        [span(
            &json!({"projection":"full","parent_provenance":"root"}),
        )],
    );
    let top = d.run(&["errors", "top", "--service", "api", "--release", "A"], 0);
    assert_eq!(top["groups"][0]["count"], 1);
    let show = d.run(&["errors", "show", GROUP], 0);
    assert!(!show.to_string().contains("secret123"));
    assert_eq!(show["group"]["failure_count"], 1);
    assert_eq!(show["group"]["handled_count"], 1);
    assert_eq!(show["group"]["first_observed_release"], "B");
    assert_eq!(show["group"]["first_observed"], 899_999);
    assert_eq!(show["trace_completeness"], "partial");
    assert_eq!(show["trace"]["spans"], 1);
    assert_eq!(show["trace"]["logs"], 1);
    assert!(show["red_baseline"].is_null());
    let rep = &show["representative"];
    assert_eq!(rep["frames"].as_array().unwrap().len(), 32);
    assert_eq!(rep["breadcrumbs"].as_array().unwrap().len(), 32);
    assert_eq!(rep["stacktrace"].as_str().unwrap().len(), 8192);
    let dir = d.0.join("logs/api");
    let sources = d.0.join("sources.json");
    std::fs::write(
        &sources,
        json!({"version":1,"sources":[{"name":"api","kind":"log_fs","path":dir}]}).to_string(),
    )
    .unwrap();
    let all = d.run(
        &[
            "errors",
            "top",
            "--sources",
            sources.to_str().unwrap(),
            "--include-handled",
        ],
        0,
    );
    assert_eq!(all["groups"][0]["count"], 2);
    let filtered = d.run(
        &[
            "errors",
            "top",
            "--dir",
            dir.to_str().unwrap(),
            "--to",
            "899999",
            "--include-handled",
        ],
        0,
    );
    assert_eq!(filtered["groups"][0]["handled_count"], 1);
    assert_eq!(filtered["groups"][0]["failure_count"], 0);
}

#[test]
fn storm_admission_keeps_counting_and_exits_partial() {
    let d = Fixture::new();
    let mut rows: Vec<_> = (0..1026)
        .map(|i| failure(&format!("v1:{i:016x}"), "A"))
        .collect();
    let first = "v1:0000000000000000";
    rows.extend((1..=32).map(|i| failure(first, &i.to_string())));
    rows.push(failure(first, "A"));
    d.write("logs/api", rows);
    let r = d.run(&["errors", "top", "--limit", "1"], 3);
    assert_eq!(r["coverage"], "partial");
    assert_eq!(
        r["reasons"],
        json!(["group_admission_limit", "release_admission_limit"])
    );
    assert_eq!(r["omitted_groups"], 2);
    assert_eq!(r["omitted_records"], 3);
    assert_eq!(r["groups"][0]["releases"]["A"], 2);
    assert_eq!(r["groups"][0]["releases"].as_object().unwrap().len(), 32);
    let r = d.run(&["errors", "show", first], 3);
    assert_eq!(r["reasons"], json!(["release_admission_limit"]));
}

#[test]
fn compare_retained_release_counts_and_top_limit() {
    let d = Fixture::new();
    let mut rows = vec![];
    for (i, versions) in ["A", "ABA", "ABB", "B", "AB"].iter().enumerate() {
        for v in versions.chars() {
            rows.push(failure(&format!("v1:{i:016x}"), &v.to_string()));
        }
    }
    d.write("logs/api", rows);
    let r = d.run(
        &["errors", "compare", "--release", "A", "--against", "B"],
        0,
    );
    let actual: Vec<_> = r["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| &g["classification"])
        .collect();
    assert_eq!(
        actual,
        [
            "new_in_release",
            "regressed",
            "improved",
            "resolved_in_release",
            "unchanged"
        ]
    );
    let top = d.run(&["errors", "top", "--limit", "1"], 0);
    assert_eq!(top["truncated"], true);
    assert_eq!(top["omitted_records"], 0);
}
#[test]
fn unavailable_and_usage_exits() {
    let d = Fixture::new();
    assert_eq!(d.run(&["errors", "top"], 1)["coverage"], "unavailable");
    for args in [
        vec!["errors", "compare"],
        vec!["errors", "show", GROUP, "--from", "bad"],
        vec!["trace", TRACE, "--from", "20", "--to", "10"],
    ] {
        assert_eq!(
            Command::new(env!("CARGO_BIN_EXE_vela"))
                .args(args)
                .output()
                .unwrap()
                .status
                .code(),
            Some(2)
        );
    }
}

fn show_with_red(observations: &[(u64, &str, i64, u64)], losses: Vec<Loss>) -> Value {
    let d = Fixture::new();
    d.write("logs/api", [failure(GROUP, "A")]);
    let mut w = Writer::open(&d.0, vela_fs::EvidenceAccess::Private, Limits::default(), 1).unwrap();
    let mut rows = vec![];
    for &(time, status, count, start_ns) in observations {
        let series = Series {
            service: "api".into(),
            resource: Arc::default(),
            resource_schema: "".into(),
            scope: "vela.span_red".into(),
            scope_version: "1".into(),
            scope_schema: String::new(),
            scope_labels: std::collections::BTreeMap::new(),
            name: "vela_span_calls_total".into(),
            unit: "1".into(),
            labels: [
                ("status".into(), json!(status)),
                ("service".into(), json!("api")),
                ("span_name".into(), json!("op")),
                ("kind".into(), json!("server")),
            ]
            .into(),
            kind: Kind::Sum {
                temporality: Cumulative,
                monotonic: true,
            },
        };
        let sample = Sample {
            series: Arc::new(series.clone()),
            start_ns,
            event_ns: time * 1_000_000_000,
            received_ns: time * 1_000_000_000,
            explicit_time: true,
            flags: 0,
            value: SampleValue::Int(count),
        };
        rows.push(sample.clone());
        let n = count.unsigned_abs();
        rows.push(Sample {
            series: Arc::new(Series {
                name: "vela_span_duration_seconds".into(),
                unit: "s".into(),
                kind: Kind::Explicit(Cumulative),
                ..series
            }),
            value: SampleValue::Explicit(Box::new(ExplicitHistogram {
                count: n,
                sum: None,
                min: None,
                max: None,
                bounds: vec![0.1, 1.],
                bucket_counts: if status == "ok" {
                    vec![n, 0, 0]
                } else {
                    vec![0, n, 0]
                },
            })),
            ..sample
        });
    }
    w.append(
        rows.into_iter().map(Ok),
        losses,
        Budget {
            now_ns: 1_200_000_000_000,
            cutoff_ns: 1,
            peak: 64 << 20,
            cap: 64 << 20,
            max_services: 64,
        },
    )
    .unwrap();
    d.run(
        &[
            "errors",
            "show",
            GROUP,
            "--metrics-dir",
            d.0.to_str().unwrap(),
        ],
        0,
    )
}

#[test]
fn show_reads_raw_red_rate_ratio_and_latency_deltas() {
    let r = show_with_red(
        &[
            (600, "ok", 0, 1),
            (600, "error", 1, 1),
            (900, "ok", 300, 1),
            (900, "error", 1, 1),
            (910, "ok", 310, 1),
            (910, "error", 1, 1),
            (1200, "ok", 600, 1),
            (1200, "error", 301, 1),
        ],
        vec![],
    );
    assert_eq!(r["red_baseline"]["coverage"], "complete");
    assert_eq!(r["red_baseline"]["reasons"], json!([]));
    let delta = &r["red_baseline"]["delta"];
    assert!(
        delta["rate_per_second"].as_f64().is_some_and(|x| x > 0.9),
        "{r}"
    );
    assert!((delta["error_ratio"].as_f64().unwrap() - 0.5).abs() < 0.01);
    assert!(delta["p95_seconds"].as_f64().unwrap() > 0.5);
}

#[test]
fn resolved_local_parent_and_retention_gap_while_writer_is_open() {
    let d = Fixture::new();
    let dir = d.0.join("traces/api");
    let mut store = LogFsStore::open(&dir, None).unwrap();
    let mut root = span(&json!({"parent_provenance":"root","projection":"full"}));
    root.span_id = Some(PARENT.into());
    let mut child =
        span(&json!({"parent_provenance":"local","parent_id":PARENT,"projection":"full"}));
    child.attributes.extend(failure(GROUP, "A").attributes);
    for row in [root, child] {
        store.write(&row, None).unwrap();
    }
    store.flush().unwrap();
    let r = d.run(&["errors", "show", GROUP], 0);
    assert_eq!(r["trace_completeness"], "complete_local");
    assert_eq!(r["trace"]["missing_local_parents"], json!([]));
    std::fs::write(
        dir.join("pruned.json"),
        br#"{"pruned_effective_max_ms":850000}"#,
    )
    .unwrap();
    let r = d.run(&["errors", "show", GROUP], 3);
    assert_eq!(r["coverage"], "partial");
    assert_eq!(r["trace_completeness"], "partial");
    let r = d.run(&["trace", TRACE, "--from", "850001"], 0);
    assert_eq!(r["trace_completeness"], "complete_local");
}

#[cfg(unix)]
#[test]
fn configured_unverified_source_preserves_coverage_and_exit() {
    use std::os::unix::fs::PermissionsExt;
    let d = Fixture::new();
    // journald is the one source kind that cannot prove completeness; a stub
    // `journalctl` keeps the test independent of the host journal.
    let bin = d.0.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let stub = bin.join("journalctl");
    std::fs::write(&stub, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = d.0.join("sources.json");
    std::fs::write(
        &path,
        json!({"version":1,"sources":[{"name":"empty","kind":"journald","unit":"api.service"}]})
            .to_string(),
    )
    .unwrap();
    let file = path.to_str().unwrap();
    for args in [
        ["errors", "top", "--sources", file],
        ["trace", TRACE, "--sources", file],
    ] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_vela"));
        cmd.args(args).arg("--json").env("PATH", &bin);
        if args[0] == "trace" {
            cmd.arg("--data-dir").arg(&d.0);
        }
        let out = cmd.output().unwrap();
        let r: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(out.status.code(), Some(3), "{r}");
        // Never upgraded to complete; the trace path's unpaced journald scan
        // also reports its byte cap, which is partial rather than unverified.
        let expected = if args[0] == "trace" {
            "partial"
        } else {
            "unverified"
        };
        assert_eq!(r["coverage"], expected, "{r}");
        assert_eq!(r["trace_completeness"], expected, "{r}");
        assert!(!r["reasons"].as_array().unwrap().is_empty());
    }
}

#[test]
fn show_first_error_after_observation_preserves_scan_and_ratio_jump() {
    // A newly created tuple may have only one flush. Its start can
    // reflect a new collector or an older collector's process epoch.
    for start in [910_000_000_000, 1] {
        let r = show_with_red(
            &[
                (600, "ok", 0, 1),
                (900, "ok", 300, 1),
                (1200, "ok", 600, 1),
                (1200, "error", 100, start),
            ],
            vec![],
        );
        assert_eq!(r["coverage"], "complete", "{r}");
        assert_eq!(r["reasons"], json!([]));
        let red = &r["red_baseline"];
        assert_eq!(red["before"]["error_ratio"], json!(0.0), "{r}");
        assert_eq!(red["after"]["error_ratio"], json!(0.25), "{r}");
        assert_eq!(red["delta"]["error_ratio"], json!(0.25));
        assert!(red["delta"]["p95_seconds"].as_f64().unwrap() > 0.5);
        if start == 1 {
            assert_eq!(red["coverage"], "partial");
            assert_eq!(red["reasons"], json!(["lost_predecessor"]));
        } else {
            assert_eq!(red["coverage"], "complete", "{r}");
        }
    }
}

#[test]
fn show_red_loss_and_silence_are_local_to_enrichment() {
    let loss = Loss {
        source: "api".into(),
        cause: "red_overflow".into(),
        from_ns: 910_000_000_000,
        through_ns: 930_000_000_000,
        count: 1,
    };
    let r = show_with_red(
        &[(600, "ok", 0, 1), (900, "ok", 300, 1), (1200, "ok", 600, 1)],
        vec![loss],
    );
    assert_eq!(r["coverage"], "complete");
    assert_eq!(r["reasons"], json!([]));
    assert_eq!(r["red_baseline"]["coverage"], "partial", "{r}");
    assert!(
        r["red_baseline"]["reasons"]
            .to_string()
            .contains("red_overflow")
    );
    assert_eq!(r["red_baseline"]["after"]["rate_per_second"], json!(1.0));

    let r = show_with_red(&[(1200, "error", 30, 910_000_000_000)], vec![]);
    assert_eq!(r["coverage"], "complete");
    assert_eq!(r["red_baseline"]["coverage"], "unverified", "{r}");
    assert!(
        r["red_baseline"]["reasons"]
            .to_string()
            .contains("push_silence")
    );
    assert!(r["red_baseline"]["before"].is_null());
    assert_eq!(r["red_baseline"]["after"]["error_ratio"], json!(1.0));
}

#[test]
fn mixed_sources_fallback_counts_once_and_correlates_only_the_winner() {
    let d = Fixture::new();
    let mut row = failure(GROUP, "A");
    row.trace_id = Some(TRACE.into());
    let file = d.0.join("replica.ndjson");
    let path = d.0.join("sources.json");
    let config = path.to_str().unwrap();
    let replica = serde_json::to_string(&row.to_row(Some(&Definition::service("api")))).unwrap();
    d.write("logs/api", [row]);
    std::fs::write(&file, format!("{replica}\n")).unwrap();
    let local = json!({"name":"primary","kind":"log_fs","priority":1,"path":d.0.join("logs/api")});
    let mut other = json!({"name":"replica","kind":"ndjson_file","priority":2,"path":file});
    // Deliberately list the lower priority entry first.
    for (priority, winner, shadowed) in [(2, "primary", "replica"), (0, "replica", "primary")] {
        other["priority"] = json!(priority);
        std::fs::write(
            &path,
            json!({"version":1,"sources":[other,local]}).to_string(),
        )
        .unwrap();
        let top = d.run(&["errors", "top", "--sources", config], 0);
        let show = d.run(&["errors", "show", GROUP, "--sources", config], 0);
        for (packet, g) in [(&top, &top["groups"][0]), (&show, &show["group"])] {
            assert_eq!(packet["coverage"], "complete", "{packet}");
            assert_eq!(g["count"], 1);
            assert_eq!(g["failure_count"], 1);
            assert_eq!(g["releases"]["A"], 1);
            let tried = packet["sources_tried"].to_string();
            assert!(
                tried.contains(winner) && !tried.contains(shadowed),
                "{tried}"
            );
        }
        assert_eq!(show["trace"]["logs"], 1, "{show}");
        assert!(
            !show["trace"]["sources_tried"]
                .to_string()
                .contains(shadowed)
        );
    }
    // Empty sources fall through. Damage in an earlier empty source
    // remains a scan gap even if a later source supplies the record.
    for (content, exit) in [("", 0), ("invalid\n", 3)] {
        std::fs::write(&file, content).unwrap();
        let show = d.run(&["errors", "show", GROUP, "--sources", config], exit);
        assert_eq!(show["group"]["count"], 1);
        assert_eq!(show["trace"]["coverage"], "complete");
        assert_eq!(show["trace"]["logs"], 1);
        assert_eq!(show["sources_tried"][0], "replica");
        assert_eq!(show["sources_tried"][1], "primary");
    }
}
