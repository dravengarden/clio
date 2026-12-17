//! Freshness comes from retained OTLP measurements, never collector liveness.
use crate::{LocalExecTuple, QueryContext};
use anyhow::{Result, ensure};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
};
use vela_core::{
    Coverage,
    protocol::HealthState,
    raw::{Sample, SampleValue},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub id: String,
    pub service: String,
    pub expected_interval_ms: u64,
    pub max_stale_ms: u64,
}

pub fn validate(jobs: &[Profile]) -> Result<()> {
    ensure!(jobs.len() <= 64, "job count cap");
    let mut seen = BTreeSet::new();
    for j in jobs {
        ensure!(
            seen.insert(&j.id)
                && [&j.id, &j.service].iter().all(|s| !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))),
            "invalid or duplicate job"
        );
        ensure!(
            j.expected_interval_ms > 0 && j.max_stale_ms >= j.expected_interval_ms,
            "invalid freshness bounds"
        );
    }
    Ok(())
}

pub fn load(path: &Path) -> Result<Vec<Profile>> {
    #[derive(Deserialize)]
    struct Profiles {
        job: Vec<Profile>,
    }
    let mut text = String::new();
    std::fs::File::open(path)?
        .take(65537)
        .read_to_string(&mut text)?;
    ensure!(text.len() <= 65536, "profile file too large");
    let profiles: Profiles = toml::from_str(&text)?;
    validate(&profiles.job)?;
    Ok(profiles.job)
}

pub(super) fn scan(
    ctx: &QueryContext,
    from: u64,
    to: u64,
    name: &str,
) -> Option<vela_fs::raw::Snapshot> {
    use vela_compute::metric::Grid;
    let root = ctx
        .data_dir
        .as_deref()
        .unwrap_or(Path::new("/var/lib/vela"));
    let plan = vela_promql::compile(name).ok()?;
    let limits = ctx.limits.clone().unwrap_or_default();
    let pace = vela_compute::Pacer::new(limits.resolve().ok()?, false);
    // Include the final millisecond, then remove lookbehind and the exclusive endpoint.
    let grid = Grid {
        from_ms: from,
        to_ms: to.checked_add(1)?,
        step_ms: to - from + 1,
    };
    let (mut snap, _) = vela_fs::raw::metric_snapshot(root, &plan, grid, &pace, false).ok()?;
    snap.records.retain(|r| {
        r.sample.series.name.as_ref() == name
            && (from..=to).contains(&(r.sample.event_ns / 1_000_000))
    });
    snap.records
        .sort_by_key(|r| (r.sample.event_ns, r.sequence));
    Some(snap)
}

fn number(s: &Sample) -> Option<f64> {
    match s.value {
        SampleValue::Int(i) => Some(i as f64),
        SampleValue::Double(bits) => Some(f64::from_bits(bits)).filter(|v| v.is_finite()),
        _ => None,
    }
}

#[derive(Default)]
pub(super) struct Observations {
    pub probes: BTreeMap<(String, String), (u64, bool)>,
    jobs: BTreeMap<String, Tick>,
    coverage: Option<Coverage>,
}
#[derive(Default)]
struct Tick {
    success: Option<u64>,
    completions: Option<serde_json::Value>,
    failures: Option<serde_json::Value>,
    failed_at: u64,
}
impl Observations {
    pub fn read(ctx: &QueryContext, from: u64, to: u64) -> Self {
        let mut out = Self::default();
        let names = if ctx.jobs.is_empty() {
            &["vela_probe_success"][..]
        } else {
            &[
                "vela_probe_success",
                "last_success_timestamp",
                "completions_total",
                "failures_total",
            ][..]
        };
        for name in names {
            let Some(snapshot) = scan(ctx, from, to, name) else {
                out.coverage = Some(Coverage::Partial);
                continue;
            };
            out.coverage = Some(
                out.coverage
                    .map_or(snapshot.coverage, |c| c.max(snapshot.coverage)),
            );
            for record in snapshot.records {
                let s = record.sample;
                let Some(value) = number(&s) else { continue };
                let labels = &s.series.labels;
                let svc = labels
                    .get("service.name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(&s.series.service);
                let ts = s.event_ns / 1_000_000;
                if s.series.name.as_ref() == "vela_probe_success" {
                    if let Some(id) = labels.get("probe.id").and_then(serde_json::Value::as_str) {
                        let entry = out.probes.entry((svc.into(), id.into())).or_default();
                        if ts >= entry.0 {
                            *entry = (ts, value > 0.0);
                        }
                    }
                    continue;
                }
                let Some(id) = labels.get("job.id").and_then(serde_json::Value::as_str) else {
                    continue;
                };
                if !ctx.jobs.iter().any(|j| j.id == id && j.service == svc) {
                    continue;
                }
                let job = out.jobs.entry(id.into()).or_default();
                let counter = match s.value {
                    SampleValue::Int(i) => json!(i),
                    _ => json!(value),
                };
                match s.series.name.as_ref() {
                    "last_success_timestamp" => {
                        job.success = Some((value * 1000.) as u64).filter(|v| *v > 0 && *v <= ts);
                    }
                    "completions_total" => job.completions = Some(counter),
                    "failures_total" => {
                        if job.failures.as_ref().is_some_and(|last| {
                            match (last.as_i64(), counter.as_i64()) {
                                (Some(a), Some(b)) => b > a,
                                _ => value > last.as_f64().unwrap_or_default(),
                            }
                        }) || (job.failures.is_none() && value > 0. && job.success.is_none())
                        {
                            job.failed_at = ts;
                        }
                        job.failures = Some(counter);
                    }
                    _ => {}
                }
            }
        }
        out
    }
    pub fn state(&self, j: &Profile, now: u64) -> (HealthState, Option<u64>) {
        let tick = self.jobs.get(&j.id);
        let success = tick.and_then(|t| t.success);
        let state = if tick.is_some_and(|t| t.failed_at > success.unwrap_or(0)) {
            HealthState::Unhealthy
        } else if let Some(last) = success {
            if now.saturating_sub(last) > j.max_stale_ms {
                HealthState::Degraded
            } else if self.coverage == Some(Coverage::Complete) {
                HealthState::Healthy
            } else {
                HealthState::Unknown
            }
        } else {
            HealthState::Unknown
        };
        (state, success)
    }
    pub fn coverage(&self) -> Coverage {
        self.coverage.unwrap_or(Coverage::Unavailable)
    }
}

pub(super) fn execute(
    ctx: &QueryContext,
    id: &str,
    from: u64,
    to: u64,
    now: u64,
) -> LocalExecTuple {
    let Some(j) = ctx.jobs.iter().find(|j| j.id == id) else {
        return (
            json!({"id":id,"state":"unknown"}),
            Coverage::Unavailable,
            vec!["missing_job_profile".into()],
            false,
            None,
        );
    };
    let obs = Observations::read(ctx, from, to);
    let (state, last) = obs.state(j, now);
    let tick = obs.jobs.get(id);
    (
        json!({"id":id,"service":j.service,"state":state,"last_success_ms":last,
        "schedule_lag_ms":last.map(|t|now.saturating_sub(t).saturating_sub(j.expected_interval_ms)),
        "completions_total":tick.and_then(|t|t.completions.as_ref()),"failures_total":tick.and_then(|t|t.failures.as_ref())}),
        obs.coverage(),
        vec![],
        false,
        None,
    )
}
