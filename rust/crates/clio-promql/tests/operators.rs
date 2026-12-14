use clio_compute::{
    Limits, Pacer,
    metric::{Dataset, Grid, MetricPlanV1, Output, Result},
};
use clio_core::{
    Coverage, ExpHistogram, ExplicitHistogram,
    raw::{Kind, Sample, SampleValue as V, Series, Temporality},
};
use clio_promql::compile;
use serde_json::json;
use std::sync::Arc;
const COUNTER: Kind = Kind::Sum {
    temporality: Temporality::Cumulative,
    monotonic: true,
};
fn point(name: &str, id: &str, t: u64, v: i64) -> Sample {
    Sample {
        series: Arc::new(Series {
            service: "test".into(),
            name: name.into(),
            unit: "1".into(),
            scope: String::new(),
            scope_version: String::new(),
            scope_schema: String::new(),
            resource: Arc::default(),
            resource_schema: "".into(),
            scope_labels: std::collections::BTreeMap::default(),
            labels: [("id".into(), json!(id))].into(),
            kind: if name == "c" { COUNTER } else { Kind::Gauge },
        }),
        event_ns: t * 1_000_000_000,
        received_ns: t * 1_000_000_000,
        start_ns: 0,
        explicit_time: true,
        flags: 0,
        value: V::Int(v),
    }
}
fn execute(expr: &str, rows: &[Sample]) -> Result<Output> {
    let pace = Pacer::new(
        Limits {
            profile: Some("performance".into()),
            ..Limits::default()
        }
        .resolve()
        .unwrap(),
        false,
    );
    let c = compile(expr)?;
    let mut d = Dataset::default();
    d.load(&c, rows.iter().cloned(), &pace)?;
    let g = Grid {
        from_ms: 15000,
        to_ms: 15000,
        step_ms: 1000,
    };
    let out = c.run(g, &d, &pace)?;
    let structured: MetricPlanV1 = serde_json::from_value(json!(c.plan)).unwrap();
    assert_eq!(json!(out), json!(structured.check()?.run(g, &d, &pace)?));
    Ok(out)
}
fn expect(rows: &[Sample], cases: &[(&str, f64)]) {
    for &(expr, x) in cases {
        let out = execute(expr, rows).unwrap_or_else(|e| panic!("{expr} {e:?}"));
        let actual = out.steps[0]
            .rows
            .first()
            .unwrap_or_else(|| panic!("{expr} {out:?}"))
            .samples[0]
            .value;
        assert!((actual - x).abs() < 1e-9, "{expr} {out:?} != {x}");
    }
}
#[test]
fn strict_syntax_types_and_arity() {
    for expr in [
        "",
        "foo()",
        "x @ 12",
        "x[0s]",
        "x[1m:]",
        "rate(x)",
        "abs(x[1s])",
        "{}",
        "{id=~\".*\"}",
        "{id=~\"(?=foo)\"}",
        "sum by(id,id)(x)",
        "x and group_left y",
        "x + bool y",
        "x + on(id) 1",
        "x offset 1m offset 1m",
        "label_join(x,\"a\")",
        "sum(x,)",
        "x[1m] + y",
        "1 > 0",
        "x[1m:0s]",
        "x +",
        "1e999",
    ] {
        assert!(compile(expr).is_err(), "{expr}");
    }
    assert_eq!(
        compile("unknown(x)").err().unwrap().code,
        "METRIC_UNSUPPORTED"
    );
    assert_eq!(
        execute("rate(x[1m])", &[point("x", "a", 12, 2)])
            .unwrap_err()
            .code,
        "METRIC_TYPE"
    );
}
#[test]
fn sparse_wide_and_restarted_counters() {
    let mut r = vec![point("c", "a", 9, 10), point("c", "a", 12, 16)];
    expect(
        &r,
        &[
            ("increase(c[5s])", 6.),
            ("rate(c[5s])", 2.),
            ("irate(c[5s])", 2.),
            ("resets(c[5s])", 0.),
        ],
    );
    r.push(point("c", "a", 14, 4));
    r.push(point("c", "a", 14, 3));
    expect(
        &r,
        &[
            ("increase(c[5s])", 9.),
            ("irate(c[5s])", 1.5),
            ("resets(c[5s])", 1.),
        ],
    );
    r[3].value = V::Int(20);
    r[3].start_ns = 13_000_000_000;
    expect(&r, &[("increase(c[5s])", 26.)]);
    r[2].value = V::Stale;
    r[2].flags = 1;
    r.pop();
    assert!(execute("rate(c[5s])", &r).unwrap().steps[0].rows.is_empty());
    expect(
        &[
            point("c", "a", 9, 1 << 60),
            point("c", "a", 12, (1 << 60) + 1),
        ],
        &[("increase(c[5s])", 1.)],
    );
}
#[test]
fn gauge_rollups_and_grids() {
    let rows = [
        point("x", "a", 10, 9),
        point("x", "a", 11, 2),
        point("x", "a", 13, 4),
        point("x", "a", 15, 6),
    ];
    expect(
        &rows,
        &[
            ("x offset 2s", 4.),
            ("timestamp(x offset 2s)", 13.),
            ("changes(x[5s])", 2.),
            ("delta(x[5s])", 4.),
            ("idelta(x[5s])", 2.),
            ("deriv(x[5s])", 1.),
            ("predict_linear(x[5s],2)", 8.),
            ("avg_over_time(x[5s])", 4.),
            ("sum_over_time(x[5s])", 12.),
            ("count_over_time(x[5s])", 3.),
            ("present_over_time(x[5s])", 1.),
            ("last_over_time(x[5s])", 6.),
            ("min_over_time(x[5s])", 2.),
            ("max_over_time(x[5s])", 6.),
            ("quantile_over_time(.5,x[5s])", 4.),
            ("stddev_over_time(x[5s])", (8f64 / 3.).sqrt()),
            ("stdvar_over_time(x[5s])", 8. / 3.),
            ("sum_over_time((x+1)[5s:2s])", 8.),
            ("sum_over_time(max_over_time(x[2s:1s])[4s:2s])", 6.),
            ("time()", 15.),
            ("scalar(vector(3))", 3.),
            ("round(abs(-x)/4)", 2.),
            ("ceil(x/4)", 2.),
            ("floor(x/4)", 1.),
            ("clamp(x,1,3)", 3.),
            ("clamp_min(x,8)", 8.),
            ("clamp_max(x,5)", 5.),
            ("1 + 3 * 2 ^ 3 % 5 - 1", 4.),
            ("x > bool 2", 1.),
            ("x >= 6", 6.),
            ("x < bool 2", 0.),
            ("x <= bool 7", 1.),
            ("x == bool 6", 1.),
            ("x != bool 6", 0.),
        ],
    );
}
#[test]
fn grouping_membership_matching_and_labels() {
    let rows = [
        point("x", "a", 15, 2),
        point("x", "b", 15, 4),
        point("y", "a", 15, 1),
    ];
    expect(
        &rows,
        &[
            ("sum(x)", 6.),
            ("avg without(id)(x)", 3.),
            ("min(x)", 2.),
            ("max(x)", 4.),
            ("count(x)", 2.),
            ("group(x)", 1.),
            ("stddev(x)", 1.),
            ("stdvar(x)", 1.),
            ("topk(1,x)", 4.),
            ("bottomk(1,x)", 2.),
            ("quantile(.25,x)", 2.5),
            ("sum by(id)(x) + on(id) y", 3.),
            ("x / ignoring(id) group_left y", 2.),
            ("y * on() group_right x", 2.),
            ("x and y", 2.),
            ("x unless y", 4.),
            ("count(x or y)", 2.),
            ("x{id!=\"a\",id=~\"b|c\",id!~\"c\",id=\"b\"}", 4.),
        ],
    );
    let out=execute("label_join(label_replace(x,\"a\",\"${1}z\",\"id\",\"(.*)\"),\"joined\",\"-\",\"id\",\"a\")",&rows).unwrap();
    assert_eq!(out.steps[0].rows[0].labels["joined"], "a-az");
    assert_eq!(
        execute("x + on() x", &rows).unwrap_err().code,
        "METRIC_MATCH"
    );
    assert_eq!(
        execute("label_replace(x,\"id\",\"same\",\"id\",\".*\")", &rows)
            .unwrap_err()
            .code,
        "METRIC_DUPLICATE"
    );
}
#[test]
fn distributions_and_schema_changes() {
    let classic: Vec<_> = [("2", 4), ("+Inf", 5)]
        .into_iter()
        .map(|(le, count)| {
            let mut p = point("h_bucket", "a", 15, count);
            Arc::make_mut(&mut p.series)
                .labels
                .insert("le".into(), json!(le));
            p
        })
        .collect();
    expect(
        &classic,
        &[
            ("histogram_quantile(.4,h_bucket)", 1.),
            ("histogram_quantile(.99,h_bucket)", 2.),
        ],
    );
    let mut p = point("h", "a", 9, 0);
    Arc::make_mut(&mut p.series).kind = Kind::Explicit(Temporality::Cumulative);
    let hist = |a, b| {
        V::Explicit(ExplicitHistogram {
            count: a + b,
            bounds: vec![2.],
            bucket_counts: vec![a, b],
            sum: Some(6.),
            min: None,
            max: None,
        })
    };
    p.value = hist(5, 1);
    let mut next = p.clone();
    next.event_ns = 12_000_000_000;
    next.value = hist(4, 4);
    expect(
        &[p.clone(), next.clone()],
        &[
            ("histogram_quantile(.25,sum(rate(h[5s])))", 1.),
            ("histogram_sum(h)", 6.),
            ("histogram_count(h)", 8.),
            ("histogram_fraction(0,2,h)", 0.5),
            ("histogram_count(increase(h[5s]))", 8.),
        ],
    );
    if let V::Explicit(h) = &mut next.value {
        h.bounds[0] = 3.;
    }
    let out = execute("histogram_quantile(.5,rate(h[5s]))", &[p.clone(), next]).unwrap();
    assert!(out.reasons.contains("incompatible_histogram"));
    Arc::make_mut(&mut p.series).kind = Kind::Exponential(Temporality::Cumulative);
    let mut h = ExpHistogram {
        scale: 0,
        count: 6,
        zero_count: 2,
        zero_threshold: 0.5,
        ..Default::default()
    };
    h.positive.bucket_counts = vec![2];
    h.negative.bucket_counts = vec![2];
    p.value = V::Exponential(h);
    expect(
        &[p],
        &[
            ("histogram_quantile(.5,h)", 0.),
            ("histogram_quantile(1/6,h)", -2f64.sqrt()),
            ("histogram_quantile(5/6,h)", 2f64.sqrt()),
        ],
    );
}
#[test]
fn absence_needs_complete_ticks() {
    let mut rows = vec![];
    for (name, x) in [
        ("scrape_interval_ms", 5000),
        ("scrape_expected_ms", 15000),
        ("up", 1),
        ("scrape_complete", 1),
    ] {
        let mut p = point(name, "a", 15, x);
        let s = Arc::make_mut(&mut p.series);
        s.service = "prometheus".into();
        s.scope = "clio.pull".into();
        s.labels = [("target_id".into(), json!("a"))].into();
        rows.push(p);
    }
    for expr in ["absent(x)", "absent_over_time(x[5s])"] {
        let out = execute(expr, &rows).unwrap();
        assert_eq!(out.coverage, Coverage::Complete);
        assert_eq!(out.steps[0].rows.len(), 1);
        let out = execute(expr, &rows[..3]).unwrap();
        assert_eq!(out.coverage, Coverage::Partial);
        assert!(out.steps[0].rows.is_empty());
        let out = execute(expr, &[]).unwrap();
        assert_eq!(out.coverage, Coverage::Unverified);
        assert!(out.steps[0].rows.is_empty());
    }
}

#[test]
fn cost_dimensions_and_runtime_exhaustion() {
    use clio_compute::metric::Bounds;
    let grid = Grid {
        from_ms: 10000,
        to_ms: 15000,
        step_ms: 1000,
    };
    let bounds = Bounds {
        samples: 10,
        decoded_bytes: 1024,
        frame_bytes: 128,
    };
    for (limit, expr) in [
        ("max_scanned_samples", "x"),
        ("max_selected_series", "x"),
        ("max_decoded_bytes", "x"),
        ("max_output_samples", "x"),
        ("max_evaluation_steps", "x"),
        ("max_window_samples", "x[5s]"),
        ("max_join_entries", "x+y"),
        ("max_histogram_buckets", "histogram_quantile(.5,h)"),
        ("max_regex_work", "x{id=~\"a\"}"),
        ("max_intermediate_bytes", "x"),
    ] {
        let mut plan = json!(compile(expr).unwrap().plan);
        plan["limits"][limit] = json!(0);
        let checked = serde_json::from_value::<MetricPlanV1>(plan)
            .unwrap()
            .check()
            .unwrap();
        let err = checked.admit(grid, bounds, 32 << 20).unwrap_err();
        assert_eq!(err.code, limit);
        assert_eq!(err.limit, Some(0));
        assert!(err.estimate.unwrap() > 0);
        assert!(!err.suggestion.is_empty());
    }
    let mut plan = clio_promql::parse("x{id=~\".+\"}").unwrap();
    plan.limits.max_regex_work = 10;
    let checked = plan.check().unwrap();
    let pace = Pacer::new(Limits::default().resolve().unwrap(), false);
    let mut data = Dataset::default();
    data.load(&checked, [point("x", "long_label_value", 12, 9)], &pace)
        .unwrap();
    let out = checked.run(grid, &data, &pace).unwrap();
    assert!(out.truncated && out.reasons.contains("compute_budget_exceeded"));
}

#[test]
fn stale_push_and_dependency_gaps_do_not_prove_absence() {
    use clio_compute::metric::Gap;
    let mut stale = point("x", "a", 14, 0);
    stale.value = V::Stale;
    stale.flags = 1;
    let out = execute("absent(x)", &[stale]).unwrap();
    assert!(out.steps[0].rows.is_empty() && out.coverage == Coverage::Unverified);
    let checked = compile("x unless y offset 2s").unwrap();
    let mut data = Dataset::default();
    let pace = Pacer::new(Limits::default().resolve().unwrap(), false);
    data.load(
        &checked,
        [point("y", "b", 12, 1), point("x", "a", 14, 5)],
        &pace,
    )
    .unwrap();
    data.gaps.push(Gap {
        source: "*".into(),
        from_ns: 11_000_000_000,
        through_ns: 11_000_000_000,
        count: 1,
        cause: "pruned".into(),
    });
    let mut plan = checked.plan;
    plan.lookback_ms = 2000;
    let out = plan
        .check()
        .unwrap()
        .run(
            Grid {
                from_ms: 15000,
                to_ms: 16000,
                step_ms: 1000,
            },
            &data,
            &pace,
        )
        .unwrap();
    assert_eq!(out.steps[0].quality.coverage, Coverage::Partial);
    assert_eq!(out.steps[1].quality.coverage, Coverage::Complete);
}

#[test]
fn classic_reset_is_shared_before_aggregation() {
    let rows = [(9, "2", 5), (9, "+Inf", 6), (12, "2", 4), (12, "+Inf", 8)].map(|(t, le, x)| {
        let mut p = point("h_bucket", "a", t, x);
        let s = Arc::make_mut(&mut p.series);
        s.kind = COUNTER;
        s.labels.insert("le".into(), json!(le));
        p
    });
    expect(
        &rows,
        &[("histogram_quantile(.25,sum by(le)(rate(h_bucket[5s])))", 1.)],
    );
}
