//! Merge counts and bounded distributions before computing cohort ratios.
use super::{
    Coverage, LocalExecTuple, QueryContext, QueryV1, Result, ResultV1, Value, assertions, json,
};
use clio_core::protocol::{Cohort, Comparison};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Serialize, Deserialize)]
struct Distribution {
    numbers: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    histogram: Option<clio_core::ExpHistogram>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    explicit: Option<clio_core::ExplicitHistogram>,
    #[serde(default)]
    incompatible: bool,
    failures: u64,
    active: u64,
    pass: u64,
    total: u64,
    conflicts: u64,
    retracted: u64,
}
fn int(v: &Value) -> Option<i128> {
    if matches!(v["@t"].as_str(), Some("i64" | "u64")) {
        if v["@t"] == "i64" {
            v["v"].as_str()?.parse::<i64>().ok().map(i128::from)
        } else {
            v["v"].as_str()?.parse::<u64>().ok().map(i128::from)
        }
    } else {
        v.as_i64()
            .map(i128::from)
            .or_else(|| v.as_u64().map(i128::from))
    }
}
fn number(v: &Value) -> Option<f64> {
    int(v).map(|i| i as f64).or_else(|| v.as_f64())
}
fn ratio(n: u64, d: u64) -> Option<f64> {
    (d > 0).then(|| n as f64 / d as f64)
}
impl Distribution {
    fn merge(&mut self, b: Self) {
        self.incompatible |= b.incompatible;
        if let Some(h) = b.histogram {
            self.add_histogram(h);
        }
        if let Some(h) = b.explicit {
            self.add_explicit(h);
        }
        self.numbers.extend(b.numbers);
        self.failures += b.failures;
        self.active += b.active;
        self.pass += b.pass;
        self.total += b.total;
        self.conflicts += b.conflicts;
        self.retracted += b.retracted;
    }
    fn add_explicit(&mut self, h: clio_core::ExplicitHistogram) {
        if !h.is_valid() {
            self.incompatible = true;
        } else if let Some(prev) = self.explicit.as_mut() {
            self.incompatible |= !prev.merge(&h);
        } else {
            self.explicit = Some(h);
        }
    }
    fn add_histogram(&mut self, h: clio_core::ExpHistogram) {
        if !h.is_valid() {
            self.incompatible = true;
        } else if let Some(prev) = self.histogram.as_mut() {
            self.incompatible |= !prev.merge(&h);
        } else {
            self.histogram = Some(h);
        }
    }
    fn output(&mut self) -> Value {
        if let Some(h) = &self.explicit {
            return json!({"count":h.count,"min":h.min,"max":h.max,"sum":h.sum,
"p50":h.quantile(0.5),"p95":h.quantile(0.95),"p99":h.quantile(0.99)});
        }
        if let Some(h) = &self.histogram {
            return json!({
            "count":h.count,"min":h.min,"max":h.max,"sum":h.sum,
            "p50":h.quantile(0.5),"p95":h.quantile(0.95),"p99":h.quantile(0.99)
            });
        }
        self.numbers.sort_by(|a, b| match (int(a), int(b)) {
            (Some(x), Some(y)) => x.cmp(&y),
            _ => number(a)
                .partial_cmp(&number(b))
                .unwrap_or(std::cmp::Ordering::Equal),
        });
        let n = self.numbers.len();
        let quantile = |p: usize| self.numbers.get((p * n).div_ceil(100).saturating_sub(1));
        let sum = self
            .numbers
            .iter()
            .try_fold(0i128, |acc, v| acc.checked_add(int(v)?));
        json!({
        "count":n,"failures":self.failures,"error_rate":ratio(self.failures,n as u64),
        "sum_exact":sum.map(|s|s.to_string()),"min":self.numbers.first(),"max":self.numbers.last(),
        "p50":quantile(50),"p95":quantile(95),"p99":quantile(99),
        "active":self.active,"pass":self.pass,"total":self.total,"ratio":ratio(self.pass,self.total),
        "conflicts":self.conflicts,"retracted":self.retracted
        })
    }
}
#[derive(Default, Serialize, Deserialize)]
struct Sample {
    samples: u64,
    metrics: BTreeMap<String, Distribution>,
    assertions: BTreeMap<String, BTreeMap<String, Distribution>>,
    schemas: BTreeMap<String, BTreeSet<String>>,
}
impl Sample {
    fn merge(&mut self, b: Self) {
        self.samples += b.samples;
        for (k, d) in b.metrics {
            self.metrics.entry(k).or_default().merge(d);
        }
        for (k, lines) in b.assertions {
            for (l, d) in lines {
                self.assertions
                    .entry(k.clone())
                    .or_default()
                    .entry(l)
                    .or_default()
                    .merge(d);
            }
        }
        for (k, x) in b.schemas {
            self.schemas.entry(k).or_default().extend(x);
        }
    }
    fn output(&mut self) -> Value {
        let mut out = json!({"samples":self.samples,"metrics":{},"assertions":{}});
        for (k, d) in &mut self.metrics {
            out["metrics"][k] = d.output();
        }
        for (k, lines) in &mut self.assertions {
            for (l, d) in lines {
                out["assertions"][k][l] = d.output();
            }
        }
        out
    }
}
fn collect(
    ctx: &QueryContext,
    query: &QueryV1,
    c: &Comparison,
    cohort: &Cohort,
    reasons: &mut Vec<String>,
    truncated: &mut bool,
) -> Result<Sample> {
    let mut sub = query.clone();
    sub.range = cohort.time_range;
    let (data, coverage, issues, clipped, _) =
        assertions::records(ctx, &sub, cohort.service.clone(), cohort.filter.clone())?;
    reasons.extend(issues);
    if coverage != Coverage::Complete {
        reasons.push("incomplete_coverage".into());
    }
    *truncated |= clipped;
    let mut sample = Sample::default();
    let mut states = vec![];
    if !c.assertion_keys.is_empty() || cohort.assertion_filter.is_some() {
        match assertions::snapshot(ctx) {
            Ok(store) => {
                reasons.extend(store.reasons(0));
                let tenant = ctx.tenant().unwrap_or_else(|| "default".into());
                let mut keys: BTreeSet<&str> =
                    c.assertion_keys.iter().map(String::as_str).collect();
                if let Some(f) = &cohort.assertion_filter {
                    keys.insert(
                        f["key"]
                            .as_str()
                            .ok_or_else(|| anyhow::anyhow!("invalid_argument"))?,
                    );
                }
                let mut targets = BTreeSet::new();
                for row in assertions::array(&data, "records") {
                    for target in assertions::refs(row) {
                        targets.insert(serde_json::from_value::<clio_core::assertion::TargetRef>(
                            target,
                        )?);
                    }
                }
                for target in targets {
                    for k in &keys {
                        let mut rows = vec![];
                        store.visit_range(
                            &tenant,
                            Some(&target),
                            Some(k),
                            None,
                            0..=u64::MAX,
                            |r| {
                                rows.push(json!(r));
                                if rows.len() > query.budget.max_groups as usize {
                                    *truncated = true;
                                    return false;
                                }
                                true
                            },
                        )?;
                        states.extend(assertions::latest(rows));
                        if states.len() > query.budget.max_groups as usize {
                            *truncated = true;
                            break;
                        }
                    }
                    if *truncated && states.len() > query.budget.max_groups as usize {
                        break;
                    }
                }
            }
            Err(e) => reasons.push(e.to_string()),
        }
    }
    let mut matched = BTreeSet::new();
    for row in assertions::array(&data, "records") {
        let refs = assertions::refs(row);
        if let Some(f) = &cohort.assertion_filter
            && !states.iter().any(|s| {
                s["state"] == "active"
                    && refs.contains(&s["target"])
                    && s["key"] == f["key"]
                    && (f["lineage_id"].is_null() || f["lineage_id"] == s["lineage_id"])
                    && (f.get("value").is_none()
                        || f["value"] == s["variants"][0]["op"]["value"]["value"])
            })
        {
            continue;
        }
        sample.samples += 1;
        matched.extend(refs.iter().map(Value::to_string));
        for k in &c.metric_fields {
            let v = row["attributes"]
                .get(k.strip_prefix("attributes.").unwrap_or(k))
                .unwrap_or(&row[k]);
            let d = sample.metrics.entry(k.clone()).or_default();
            if v.get("bucket_counts").is_some()
                && let Ok(h) = serde_json::from_value::<clio_core::ExplicitHistogram>(v.clone())
            {
                sample
                    .schemas
                    .entry(k.clone())
                    .or_default()
                    .insert(format!("explicit:{:?}", h.bounds));
                d.add_explicit(h);
                continue;
            }
            if v.is_object()
                && v.get("scale").is_some()
                && let Ok(h) = serde_json::from_value(v.clone())
            {
                d.add_histogram(h);
                sample
                    .schemas
                    .entry(k.clone())
                    .or_default()
                    .insert("histogram".into());
                continue;
            }
            if number(v).is_some() {
                d.numbers.push(v.clone());
                d.failures += u64::from(
                    row["severity_number"].as_u64().is_some_and(|n| n >= 17)
                        || matches!(
                            row["severity"].as_str(),
                            Some("error" | "critical" | "fatal")
                        ),
                );
            }
            if !v.is_null() {
                sample.schemas.entry(k.clone()).or_default().insert(
                    if number(v).is_some() {
                        "number"
                    } else {
                        "incompatible"
                    }
                    .into(),
                );
            }
        }
    }
    for s in states {
        if !matched.contains(&s["target"].to_string()) {
            continue;
        }
        let key = s["key"].as_str().unwrap();
        if !c.assertion_keys.iter().any(|k| k == key) {
            continue;
        }
        let d = sample
            .assertions
            .entry(key.into())
            .or_default()
            .entry(s["lineage_id"].as_str().unwrap().into())
            .or_default();
        match s["state"].as_str() {
            Some("conflict") => d.conflicts += 1,
            Some("retracted") => d.retracted += 1,
            _ => {
                d.active += 1;
                let value = &s["variants"][0]["op"]["value"];
                let v = &value["value"];
                sample
                    .schemas
                    .entry(format!("assertion:{key}"))
                    .or_default()
                    .insert(value["type"].to_string());
                if let Some(b) = v.as_bool() {
                    d.total += 1;
                    d.pass += u64::from(b);
                } else if number(v).is_some() {
                    d.numbers.push(v.clone());
                }
            }
        }
    }
    Ok(sample)
}
fn report(c: &Comparison, mut samples: [Sample; 2], incomplete: bool, truncated: bool) -> Value {
    let mut issues = BTreeSet::new();
    if incomplete {
        issues.insert("incomplete_coverage");
    }
    if truncated {
        issues.insert("truncated");
    }
    for s in &samples {
        if s.metrics.values().any(|d| d.incompatible) {
            issues.insert("incompatible_histograms");
        }
        if s.samples < c.min_samples.unwrap_or(1) {
            issues.insert("insufficient_samples");
        }
        if s.assertions
            .values()
            .flat_map(BTreeMap::values)
            .any(|d| d.conflicts > 0)
        {
            issues.insert("assertion_conflict");
        }
        if s.schemas
            .values()
            .any(|v| v.len() > 1 || v.contains("incompatible"))
        {
            issues.insert("incompatible_schema");
        }
    }
    if samples[0].schemas != samples[1].schemas {
        issues.insert("incompatible_schema");
    }
    let [base, candidate] = samples.each_mut().map(Sample::output);
    let mut deltas = json!({});
    for k in &c.metric_fields {
        let sum = |v: &Value| v["metrics"][k]["sum_exact"].as_str()?.parse::<i128>().ok();
        if let (Some(a), Some(b)) = (sum(&base), sum(&candidate)) {
            deltas[k] = json!({"sum_exact":(b-a).to_string()});
        }
    }
    let mut assertion_deltas = json!({});
    for key in &c.assertion_keys {
        let lines = samples
            .iter()
            .filter_map(|s| s.assertions.get(key))
            .flat_map(BTreeMap::keys)
            .collect::<BTreeSet<_>>();
        for line in lines {
            let a = &base["assertions"][key][line];
            let b = &candidate["assertions"][key][line];
            for name in ["active", "pass", "total", "conflicts", "retracted"] {
                assertion_deltas[key][line][name] = json!(
                    i128::from(b[name].as_u64().unwrap_or(0))
                        - i128::from(a[name].as_u64().unwrap_or(0))
                );
            }
            if let (Some(x), Some(y)) = (a["sum_exact"].as_str(), b["sum_exact"].as_str())
                && let (Ok(x), Ok(y)) = (x.parse::<i128>(), y.parse::<i128>())
            {
                assertion_deltas[key][line]["sum_exact"] = json!((y - x).to_string());
            }
        }
    }
    json!({"baseline":base,"candidate":candidate,"deltas":deltas,
"assertion_deltas":assertion_deltas,"comparable":issues.is_empty(),
"incomparable_reasons":issues,"distributions":samples})
}
pub(super) fn local(ctx: &QueryContext, q: &QueryV1, c: &Comparison) -> Result<LocalExecTuple> {
    let mut reasons = vec![];
    let mut truncated = false;
    let a = collect(ctx, q, c, &c.baseline, &mut reasons, &mut truncated)?;
    let b = collect(ctx, q, c, &c.candidate, &mut reasons, &mut truncated)?;
    let partial = truncated || !reasons.is_empty();
    Ok((
        report(c, [a, b], partial, truncated),
        if partial {
            Coverage::Partial
        } else {
            Coverage::Complete
        },
        reasons,
        truncated,
        None,
    ))
}
pub(super) fn merge(
    c: &Comparison,
    leaves: &[(String, ResultV1<Value>)],
    incomplete: bool,
    truncated: bool,
) -> Result<Value> {
    let mut samples = [Sample::default(), Sample::default()];
    for (id, r) in leaves {
        for (i, cohort) in [&c.baseline, &c.candidate].iter().enumerate() {
            if cohort.targets.as_ref().is_none_or(|ids| ids.contains(id))
                && let Some(v) = r.data["distributions"].get(i)
            {
                samples[i].merge(serde_json::from_value(v.clone())?);
            }
        }
    }
    let mut out = report(c, samples, incomplete, truncated);
    out.as_object_mut().unwrap().remove("distributions");
    Ok(out)
}
