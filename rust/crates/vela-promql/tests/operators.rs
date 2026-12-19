use serde_json::json;
use std::sync::Arc;
use vela_compute::{
    Limits, Pacer,
    metric::{Dataset, Grid, MetricPlanV1, Output, Result},
};
use vela_core::{
    Coverage, ExpHistogram, ExplicitHistogram,
    raw::{Kind, Sample, SampleValue as V, Series, Temporality},
};
use vela_promql::compile;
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
        V::Explicit(Box::new(ExplicitHistogram {
            count: a + b,
            bounds: vec![2.],
            bucket_counts: vec![a, b],
            sum: Some(6.),
            min: None,
            max: None,
        }))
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
    p.value = V::Exponential(Box::new(h));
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
        s.scope = "vela.pull".into();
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
    use vela_compute::metric::Bounds;
    let grid = Grid {
        from_ms: 10000,
        to_ms: 15000,
        step_ms: 1000,
    };
    let bounds = Bounds {
        workspace_bytes: 0,
        series: 3,
        evidence: 0,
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
    // Encoded bytes are an upper bound of the buckets and no reason to refuse.
    let wide = Bounds {
        decoded_bytes: 8_000_000,
        ..bounds
    };
    let checked = compile("histogram_quantile(.5,h)").unwrap();
    assert!(checked.admit(grid, wide, 256 << 20).is_ok());
    let mut plan = vela_promql::parse("x{id=~\".+\"}").unwrap();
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
    use vela_compute::metric::Gap;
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

// Reference v1: seconds, 5s left-open windows ending at 15s, bounded
// predecessor, no endpoint extrapolation. Deliberately scan every input
// for each timestamp. No plan nodes, data indexes or evaluator helpers.
fn oracle_value(expr: &str, input: &[Sample], expected: f64, labels: &[(&str, &str)]) {
    let output = execute(expr, input).unwrap();
    assert_eq!(output.coverage, Coverage::Complete, "{expr}: {output:?}");
    assert!(output.reasons.is_empty());
    let [step] = output.steps.as_slice() else {
        panic!("{expr}")
    };
    assert_eq!(step.at_ms, 15000);
    let [row] = step.rows.as_slice() else {
        panic!("{expr}: {step:?}")
    };
    assert_eq!(
        *row.labels,
        labels
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        "{expr}"
    );
    let [sample] = row.samples.as_slice() else {
        panic!("{expr}")
    };
    assert_eq!(sample.at_ns, 15_000_000_000);
    assert!(
        (sample.value - expected).abs() <= 1e-9 * expected.abs().max(1.),
        "{expr}: {sample:?} vs {expected}"
    );
}

#[test]
fn brute_force_observations_and_grids_v1() {
    let labels = [("__service__", "test"), ("id", "a")];
    for seed in 1..=12 {
        let mut stream = vec![(8, 10), (9, 10), (12, 16)];
        if seed != 1 {
            stream.extend([(12, seed * 7), (13, seed % 4), (15, seed + 1)]);
        }
        let latest = |at| stream.iter().rev().find(|&&(t, _)| t <= at).unwrap().1;
        let counter: Vec<_> = stream.iter().map(|&(t, v)| point("c", "a", t, v)).collect();
        let mut total = 0;
        let mut resets = 0;
        let mut previous = latest(10);
        let mut last = 9;
        for tick in 11..=15 {
            if stream.iter().any(|&(t, _)| t == tick) {
                let value = latest(tick);
                if value < previous {
                    resets += 1;
                    total += value;
                } else {
                    total += value - previous;
                }
                previous = value;
                last = tick;
            }
        }
        for (expr, value) in [
            ("increase(c[5s])", total as f64),
            ("rate(c[5s])", total as f64 / (last - 9) as f64),
            ("resets(c[5s])", f64::from(resets)),
        ] {
            oracle_value(expr, &counter, value, &labels);
        }
        let gauges: Vec<_> = stream
            .iter()
            .map(|&(t, v)| point("psi", "a", t, v))
            .collect();
        let values: Vec<_> = (11..=15)
            .filter(|&t| stream.iter().any(|&(s, _)| s == t))
            .map(|t| latest(t) as f64)
            .collect();
        let n = values.len() as f64;
        let sum = values.iter().sum::<f64>();
        let variance = values.iter().map(|v| v * v).sum::<f64>() / n - (sum / n).powi(2);
        for (name, value) in [
            ("sum", sum),
            ("avg", sum / n),
            ("count", n),
            ("present", 1.),
            ("stddev", variance.sqrt()),
            ("stdvar", variance),
            (
                "max",
                values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
            ),
            ("min", values.iter().copied().fold(f64::INFINITY, f64::min)),
            ("last", latest(15) as f64),
        ] {
            oracle_value(
                &format!("{name}_over_time(psi[5s])"),
                &gauges,
                value,
                &labels,
            );
        }
        let subquery = (11..=15)
            .filter(|t| t % 2 == 0)
            .map(|t| latest(t) as f64 + 1.)
            .sum();
        oracle_value("sum_over_time((psi+1)[5s:2s])", &gauges, subquery, &labels);
        assert_eq!(
            execute("psi", &gauges).unwrap().steps[0].rows[0].samples[0].integer,
            Some(latest(15))
        );
    }
}

#[test]
fn brute_force_distributions_and_host_signals_v1() {
    let labels = [("__service__", "test"), ("id", "a")];
    for (signal, used, capacity) in [
        ("cpu", 13, 16),
        ("swap", 3, 64),
        ("memory", 57, 64),
        ("disk", 999, 1000),
        ("db_connections", 99, 100),
        ("http_errors", 2, 500),
    ] {
        let points = [
            point(signal, "a", 15, used),
            point("capacity", "b", 15, 77),
            point("capacity", "a", 15, capacity),
        ];
        oracle_value(
            &format!("{signal} / on(id) capacity"),
            &points,
            used as f64 / capacity as f64,
            &[("id", "a")],
        );
    }
    let states = [1, 1, 0, 1, 0];
    let points: Vec<_> = states
        .iter()
        .enumerate()
        .map(|(i, &v)| point("systemd_active", "a", 11 + i as u64, v))
        .collect();
    oracle_value(
        "changes(systemd_active[5s])",
        &points,
        states.windows(2).filter(|w| w[0] != w[1]).count() as f64,
        &labels,
    );
    let disk: Vec<_> = [11, 12, 15]
        .map(|t| point("free", "a", t, 50 - 2 * t.cast_signed()))
        .into();
    oracle_value(
        "predict_linear(free[5s],10)",
        &disk,
        50. - 2. * 25.,
        &labels,
    );

    let buckets: Vec<_> = [("1", 3), ("4", 8), ("+Inf", 10)]
        .into_iter()
        .map(|(le, n)| {
            let mut p = point("latency_bucket", "a", 15, n);
            Arc::make_mut(&mut p.series)
                .labels
                .insert("le".into(), json!(le));
            p
        })
        .collect();
    let mut distribution = point("latency", "a", 15, 0);
    Arc::make_mut(&mut distribution.series).kind = Kind::Exponential(Temporality::Cumulative);
    let mut hist = ExpHistogram {
        count: 10,
        scale: 0,
        ..Default::default()
    };
    hist.positive.bucket_counts = vec![3, 5, 2];
    distribution.value = V::Exponential(Box::new(hist));
    for rank in 1..=10 {
        let q = f64::from(rank) / 10.;
        let (lower, upper, fraction) = if rank <= 3 {
            (1., 2., f64::from(rank) / 3.)
        } else if rank <= 8 {
            (2., 4., f64::from(rank - 3) / 5.)
        } else {
            (4., 8., f64::from(rank - 8) / 2.)
        };
        let classic = if rank <= 3 {
            fraction
        } else if rank <= 8 {
            1. + 3. * fraction
        } else {
            4.
        };
        oracle_value(
            &format!("histogram_quantile({q},latency_bucket)"),
            &buckets,
            classic,
            &labels,
        );
        oracle_value(
            &format!("histogram_quantile({q},latency)"),
            std::slice::from_ref(&distribution),
            lower * f64::powf(upper / lower, fraction),
            &labels,
        );
    }
}

#[test]
fn captured_pressure_and_gap_oracle_v1() {
    // Sanitized Linux CPU PSI averages (10, 60 and 300 seconds), in
    // hundredths of a percent. Synthetic tick times and a single loss.
    let input = [87, 68, 130];
    let plan = compile("avg_over_time(psi[2s])").unwrap();
    let pace = Pacer::new(Limits::default().resolve().unwrap(), true);
    let mut data = Dataset::default();
    let samples = input
        .iter()
        .enumerate()
        .map(|(i, &v)| point("psi", "a", 11 + i as u64, v));
    data.load(&plan, samples, &pace).unwrap();
    data.gaps.push(vela_compute::metric::Gap {
        source: "test".into(),
        cause: "loss".into(),
        from_ns: 11_000_000_000,
        through_ns: 11_000_000_000,
        count: 1,
    });
    let output = plan
        .run(
            Grid {
                from_ms: 11000,
                to_ms: 13000,
                step_ms: 1000,
            },
            &data,
            &pace,
        )
        .unwrap();
    assert_eq!(output.steps.len(), 3);
    for (i, step) in output.steps.iter().enumerate() {
        let window = &input[i.saturating_sub(1)..=i];
        let reference = window.iter().sum::<i64>() as f64 / window.len() as f64;
        assert_eq!(step.at_ms, 11000 + i as u64 * 1000);
        assert_eq!(
            step.quality.coverage,
            if i < 2 {
                Coverage::Partial
            } else {
                Coverage::Complete
            }
        );
        assert_eq!(
            step.quality.reasons,
            if i < 2 {
                ["loss".into()].into()
            } else {
                std::collections::BTreeSet::new()
            }
        );
        assert!((step.rows[0].samples[0].value - reference).abs() <= 1e-9 * reference);
    }
}

#[test]
fn quoted_otlp_names_lower_to_checked_matchers() {
    let forms = [
        r#"{__name__="http.server.duration","service.name"="spool","host.id"="42"}"#,
        r#"{"http.server.duration","service.name"="spool","host.id"="42"}"#,
    ];
    let mut sample = point("http.server.duration", "a", 4, 1);
    let s = Arc::make_mut(&mut sample.series);
    s.labels.insert("service.name".into(), json!("spool"));
    s.labels.insert("host.id".into(), json!("42"));
    Arc::make_mut(&mut s.resource).insert("host.id".into(), json!("resource-host"));
    let labels = vela_compute::metric::labels(s);
    let projected =
        compile(r#"{"http.server.duration","resource.host.id"="resource-host"}"#).unwrap();
    assert!(projected.matches(0, &labels));
    assert_eq!(
        projected.equalities(),
        vec![vec![("__name__", "http.server.duration")]]
    );
    for expr in forms {
        let plan = compile(expr).unwrap().plan;
        let checked = serde_json::from_value::<MetricPlanV1>(json!(plan))
            .unwrap()
            .check()
            .unwrap();
        assert!(checked.matches(0, &labels));
        assert_eq!(
            checked.equalities(),
            vec![vec![
                ("__name__", "http.server.duration"),
                ("service.name", "spool"),
                ("host.id", "42")
            ]]
        );
    }
    for expr in [
        r#"{"a","b"}"#,
        r#"x{"b"}"#,
        r#"{""}"#,
        r#"{"a..b"="v"}"#,
        "http.server.duration",
    ] {
        assert!(compile(expr).is_err(), "{expr}");
    }
}

#[test]
fn loading_does_not_depend_on_shared_series() {
    let c = compile("sum(rate(c[15s])) * on() sum(g)").unwrap();
    let pace = || Pacer::new(Limits::default().resolve().unwrap(), false);
    // Interleaved series, each sample with its own copy of the identity.
    let copies: Vec<Sample> = (1..=15)
        .flat_map(|t| {
            ["a", "b"]
                .into_iter()
                .flat_map(move |id| ["c", "g", "other"].map(|name| point(name, id, t, 3)))
        })
        .collect();
    let mut known: Vec<Arc<_>> = vec![];
    let shared: Vec<Sample> = copies
        .iter()
        .cloned()
        .map(|mut s| {
            if let Some(series) = known.iter().find(|k| ***k == *s.series) {
                s.series = Arc::clone(series);
            } else {
                known.push(Arc::clone(&s.series));
            }
            s
        })
        .collect();
    let load = |parts: &[&[Sample]]| {
        let mut d = Dataset::default();
        for part in parts {
            d.load(&c, part.iter().cloned(), &pace()).unwrap();
        }
        d.series
    };
    let expected = load(&[&copies]);
    assert_eq!(expected.len(), 4);
    assert!(expected.values().all(|points| points.len() == 15));
    assert_eq!(load(&[&shared]), expected);
    assert_eq!(load(&[&shared[..40], &copies[40..]]), expected);

    // Different identities with equal labels are refused, shared or not.
    let mut clash = shared;
    Arc::make_mut(&mut clash.last_mut().unwrap().series).name = "c".into();
    Arc::make_mut(&mut clash.last_mut().unwrap().series).unit = "s".into();
    let error = Dataset::default()
        .load(&c, clash, &pace())
        .expect_err("collision");
    assert_eq!(error.code, "METRIC_IDENTITY");
}
#[test]
fn answers_do_not_depend_on_the_number_of_threads() {
    let mut rows = vec![];
    for id in 0..49u64 {
        for t in 0..420 {
            // Some series begin late or have gaps, and some restart.
            if t < id * 3 || (t / 40 + id) % 11 == 0 {
                continue;
            }
            for name in ["c", "g"] {
                let x = t * (id + 1) % 700;
                let mut p = point(name, &id.to_string(), t, x.cast_signed());
                let labels = &mut Arc::make_mut(&mut p.series).labels;
                labels.insert("group".into(), json!((id % 5).to_string()));
                if id % 16 == 1 && t % 90 == 0 {
                    p.value = V::Stale;
                }
                rows.push(p);
            }
        }
    }
    let grid = Grid {
        from_ms: 5000,
        to_ms: 410_000,
        step_ms: 1000,
    };
    let run = |plan: &MetricPlanV1, threads| {
        let limits = Limits {
            profile: Some("performance".into()),
            max_threads: Some(threads),
            ..Limits::default()
        };
        let pace = Pacer::new(limits.resolve().unwrap(), false);
        let c = plan.clone().check()?;
        let mut d = Dataset::default();
        d.load(&c, rows.iter().cloned(), &pace)?;
        c.run(grid, &d, &pace)
    };
    let mut truncated = [0; 4];
    let mut refused = 0;
    for expr in [
        "sum by(group)(rate(c[20s]))",
        "topk(3, g)",
        "max_over_time(sum by(group)(g)[10s:2s])",
        "avg by(group)(g) / on(group) count by(group)(increase(c[9s]))",
        "label_replace(g, \"id\", \"x$1\", \"id\", \"(.*)\")",
        "g > 300",
        // Two series have equal labels, from a certain step on.
        "label_replace(g, \"id\", \"17\", \"id\", \"40\")",
    ] {
        let mut plan = compile(expr).unwrap().plan;
        let all = plan.limits.clone();
        for (limit, truncated) in truncated.iter_mut().enumerate() {
            for part in [1, 8, 60] {
                plan.limits = all.clone();
                let l = &mut plan.limits;
                match limit {
                    0 => {}
                    1 => l.max_output_samples = 300 * part,
                    2 => l.max_intermediate_bytes = (2 << 20) + (part << 18),
                    _ => l.max_evaluation_steps = 5000 + 1000 * part,
                }
                match (run(&plan, 1), run(&plan, 4)) {
                    (Ok(one), Ok(out)) => {
                        assert!(json!(one) == json!(out), "{expr} {limit} {part}");
                        *truncated += usize::from(one.truncated);
                    }
                    (Err(one), Err(e)) => {
                        assert_eq!(one.code, e.code);
                        refused += 1;
                    }
                    (one, out) => panic!("{expr} {limit} {part}: {one:?} {out:?}"),
                }
                if limit == 0 {
                    break;
                }
            }
        }
    }
    assert!(truncated[0] == 0 && truncated[1..].iter().all(|n| *n > 2));
    assert!(refused > 0);
}

/// The limit can be met between two series. What was loaded can still be run.
#[test]
fn a_series_over_the_limit_ends_the_answer() {
    let mut plan = compile("sum(x) + sum({__name__=~\"x|y\"})").unwrap().plan;
    plan.limits.max_selected_series = 2;
    let c = plan.check().unwrap();
    let pace = Pacer::new(Limits::default().resolve().unwrap(), false);
    let rows = ["a", "b", "c"].map(|id| point("x", id, 14, 1));
    let mut data = Dataset::default();
    data.load(&c, rows, &pace).unwrap();
    let grid = Grid {
        from_ms: 15_000,
        to_ms: 15_000,
        step_ms: 1000,
    };
    let out = c.run(grid, &data, &pace).unwrap();
    assert!(out.truncated && out.coverage == Coverage::Partial);
}

/// A tick only has the last sample. What ended or began again between two ticks
/// has to be seen all the same.
#[test]
fn counters_of_a_subquery_do_not_bridge_what_ended() {
    let at = |ms: u64, v| {
        let mut p = point("c", "a", 0, v);
        p.event_ns = ms * 1_000_000;
        p
    };
    let mut end = at(13_500, 0);
    end.value = V::Stale;
    end.flags = 1;
    let rows = [at(13_000, 100), end, at(14_000, 5), at(15_000, 7)];
    expect(
        &rows,
        &[
            ("increase(c[2s:1s])", 2.),
            ("increase(c[2s])", 2.),
            ("resets(c[2s:1s])", 0.),
            (
                "increase(label_replace(c,\"z\",\"1\",\"id\",\"a\")[2s:1s])",
                2.,
            ),
            ("max_over_time(c[3s:1s])", 100.),
        ],
    );
    // The start is before the tick of the sample that it follows.
    let mut began = at(14_700, 50);
    began.start_ns = 13_500_000_000;
    let rows = [at(13_200, 5), began];
    expect(
        &rows,
        &[
            ("increase(c[1s:1s])", 50.),
            ("increase(c[2s])", 50.),
            ("resets(c[1s:1s])", 1.),
        ],
    );
}

#[test]
fn a_scrape_only_proves_the_absence_of_what_it_could_bring() {
    let rows: Vec<_> = [
        ("scrape_interval_ms", 5000),
        ("scrape_expected_ms", 15000),
        ("up", 1),
        ("scrape_complete", 1),
    ]
    .into_iter()
    .map(|(name, x)| {
        let mut p = point(name, "a", 15, x);
        let s = Arc::make_mut(&mut p.series);
        s.service = "prometheus".into();
        s.scope = "vela.pull".into();
        s.labels = [("target_id".into(), json!("a"))].into();
        p
    })
    .collect();
    for (matcher, proven) in [
        ("__service__=\"prometheus\"", true),
        ("__service__=~\"prom.*\"", true),
        ("__service__!=\"other\"", true),
        ("__scope__!~\"other.*\"", true),
        ("__service__=\"other\"", false),
        ("__service__!=\"prometheus\"", false),
        ("__service__!~\"prom.*\"", false),
        ("__service__=~\"other\"", false),
        ("__scope__!=\"vela.pull\"", false),
        ("__scope__=~\"other\"", false),
    ] {
        let out = execute(&format!("absent(x{{{matcher}}})"), &rows).unwrap();
        assert_eq!(out.coverage == Coverage::Complete, proven, "{matcher}");
        assert_eq!(out.steps[0].rows.len(), usize::from(proven), "{matcher}");
    }
}

/// Explicit histograms can come with a count and a sum only.
#[test]
fn histograms_without_buckets_keep_their_counts() {
    let hist = |id: &str, t, count, buckets: Vec<u64>| {
        let mut p = point("h", id, t, 0);
        Arc::make_mut(&mut p.series).kind = Kind::Explicit(Temporality::Cumulative);
        p.value = V::Explicit(Box::new(ExplicitHistogram {
            count,
            sum: Some(count as f64 / 2.),
            min: None,
            max: None,
            bounds: vec![],
            bucket_counts: buckets,
        }));
        p
    };
    let rows = [
        hist("a", 12, 3, vec![]),
        hist("a", 14, 8, vec![]),
        hist("b", 12, 1, vec![]),
        hist("b", 14, 5, vec![]),
    ];
    expect(
        &rows,
        &[
            ("histogram_count(sum(h))", 13.),
            ("histogram_sum(sum(h))", 6.5),
            ("histogram_count(avg(h))", 6.5),
            ("histogram_count(sum(increase(h[5s])))", 9.),
            ("histogram_count(sum(increase(h[5s:1s])))", 9.),
            ("count(h)", 2.),
        ],
    );
    // A single bucket has no bounds either, but its count is known.
    let mixed = [hist("a", 14, 8, vec![]), hist("b", 14, 5, vec![5])];
    let out = execute("sum(h)", &mixed).unwrap();
    assert!(out.reasons.contains("incompatible_histogram"));
    assert!(out.steps[0].rows.is_empty());
}

#[test]
fn the_highest_quantile_is_in_the_last_bucket() {
    for (seconds, counts) in (1..60).flat_map(|s| [(s, [3, 5, 11]), (s, [1, 7, 0])]) {
        let hist = |t, counts: Vec<u64>| {
            let mut p = point("h", "a", t, 0);
            Arc::make_mut(&mut p.series).kind = Kind::Explicit(Temporality::Cumulative);
            p.event_ns = 15_000_000_000 - t * 100_000_000;
            p.value = V::Explicit(Box::new(ExplicitHistogram {
                count: counts.iter().sum(),
                sum: None,
                min: None,
                max: None,
                bounds: vec![1., 2., 4.],
                bucket_counts: counts,
            }));
            p
        };
        let last = hist(0, vec![counts[0], counts[1], counts[2], 0]);
        let rows = [hist(seconds, vec![0; 4]), last];
        let high = if counts[2] > 0 { 4. } else { 2. };
        expect(&rows, &[("histogram_quantile(1,rate(h[10s]))", high)]);
    }
}

/// Nothing but NaN is not infinite.
#[test]
fn a_nan_is_neither_the_least_nor_the_greatest() {
    let double = |id: &str, t, x: f64| {
        let mut p = point("x", id, t, 0);
        p.value = V::Double(x.to_bits());
        p
    };
    let value = |expr: &str, rows: &[Sample]| {
        let out = execute(expr, rows).unwrap();
        out.steps[0].rows[0].samples[0].value
    };
    for nan in [f64::NAN, -f64::NAN] {
        let only = [double("a", 13, nan), double("a", 14, nan)];
        for expr in [
            "min(x)",
            "max(x)",
            "min_over_time(x[5s])",
            "max_over_time(x[5s])",
            "max(max_over_time(x[5s]))",
            "min(min_over_time(x[5s]))",
            "clamp(x,1,2)",
            "clamp_min(x,1)",
            "clamp_max(x,1)",
        ] {
            assert!(value(expr, &only).is_nan(), "{expr}");
        }
        let some = [
            double("a", 14, nan),
            double("b", 14, 3.),
            double("c", 14, -2.),
        ];
        expect(
            &some,
            &[
                ("min(x)", -2.),
                ("max(x)", 3.),
                ("topk(1,x)", 3.),
                ("bottomk(1,x)", -2.),
                ("quantile(1,x)", 3.),
                ("quantile(0.5,x)", -2.),
            ],
        );
    }
    // Which of two is kept does not depend on their signs.
    let both = [double("a", 14, -f64::NAN), double("b", 14, f64::NAN)];
    for rows in [
        both.clone(),
        both.map(|mut p| {
            let V::Double(bits) = &mut p.value else {
                unreachable!()
            };
            *bits ^= 1 << 63;
            p
        }),
    ] {
        for expr in ["topk(1,x)", "bottomk(1,x)"] {
            let out = execute(expr, &rows).unwrap();
            let kept = &out.steps[0].rows;
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].labels["id"], json!("a"), "{expr}");
        }
    }
}

/// The counts of the buckets can be too large to add one to.
#[test]
fn the_highest_quantile_survives_the_rounding_of_counts() {
    let mut p = point("h", "a", 14, 0);
    Arc::make_mut(&mut p.series).kind = Kind::Explicit(Temporality::Cumulative);
    p.value = V::Explicit(Box::new(ExplicitHistogram {
        count: (1 << 53) + 1,
        sum: None,
        min: None,
        max: None,
        bounds: vec![1., 2.],
        bucket_counts: vec![1 << 53, 1, 0],
    }));
    expect(&[p], &[("histogram_quantile(1,h)", 2.)]);
}
