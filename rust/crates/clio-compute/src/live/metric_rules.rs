//! Raw query results already have event windows and groups. They bypass
//! the row reducer, but share decision programs, timers and checkpoint state.
use super::{
    BTreeMap, ComputeConfig, Decision, Decisions, Family, Group, History, Live, Program, RuleV1, S,
    Signal, Timer, digest,
};
use crate::metric::Step;
use clio_core::Coverage;

impl Live {
    pub fn install_metric(
        &mut self,
        config: &ComputeConfig,
        spec: RuleV1,
        when: Program,
        clear: Option<Program>,
        start: u64,
    ) {
        self.hash = digest(&serde_json::to_vec(config).unwrap());
        let mut history = History {
            clean_since: start.saturating_sub(spec.lateness_ms),
            watermark: start.saturating_sub(spec.lateness_ms) / spec.step_ms * spec.step_ms,
            ..History::default()
        };
        history.health.warming = true;
        for key in &spec.expected_keys {
            history.groups.insert(key.clone(), Group::default());
        }
        self.graphs[Signal::Metric as usize].families.push(Family {
            track: None,
            fields: vec![],
            predicate: None,
            key: None,
            reducers: vec![],
            buckets: 0,
            decisions: vec![Decision {
                spec,
                when,
                clear,
                emit: None,
                columns: vec![],
            }],
            history,
        });
    }

    #[must_use]
    pub fn metric_watermark(&self, id: &str) -> Option<u64> {
        self.graphs[Signal::Metric as usize]
            .families
            .iter()
            .find(|f| f.decisions[0].spec.id == id && f.decisions[0].spec.raw_metric())
            .map(|f| f.history.watermark)
    }

    /// Skip unobservable ticks, preserving active episodes across the gap.
    pub fn metric_gap(&mut self, id: &str, end: u64) {
        if let Some(f) = self.graphs[Signal::Metric as usize]
            .families
            .iter_mut()
            .find(|f| f.decisions[0].spec.id == id && f.decisions[0].spec.raw_metric())
        {
            let step = f.decisions[0].spec.step_ms;
            f.history.watermark = f.history.watermark.max(end / step * step);
            f.history.gap(end);
        }
    }

    /// Match checkpoint restore at a known offline restart boundary.
    pub fn metric_restart(&mut self, id: &str, end: u64) {
        self.metric_gap(id, end);
        if let Some(f) = self.graphs[Signal::Metric as usize]
            .families
            .iter_mut()
            .find(|f| f.decisions[0].spec.id == id && f.decisions[0].spec.raw_metric())
        {
            f.history.last_restart = Some(end);
        }
    }

    pub fn metric_step(
        &mut self,
        id: &str,
        step: Step,
        horizon: u64,
        out: &mut Decisions,
    ) -> Result<(), &'static str> {
        let f = self.graphs[Signal::Metric as usize]
            .families
            .iter_mut()
            .find(|f| f.decisions[0].spec.id == id && f.decisions[0].spec.raw_metric())
            .ok_or("unknown metric rule")?;
        let h = &mut f.history;
        let d = &f.decisions[0];
        let r = &d.spec;
        let end = step.at_ms;
        let contiguous = h.watermark.checked_add(r.step_ms) == Some(end);
        h.watermark = h.watermark.max(end);
        if !contiguous || step.quality.coverage != Coverage::Complete {
            h.gap(h.watermark);
            return Err("incomplete metric evidence");
        }
        // A retained pre-restart observation must never resolve an
        // established firing episode during warm-up.
        if h.last_restart
            .is_some_and(|at| end.saturating_sub(at) < horizon)
        {
            h.health.warming = true;
            return Err("metric history warming");
        }
        // Validate the entire vector before changing any timer. Projecting
        // multiple rows onto a single label is ambiguous, never a reduction.
        let mut values = BTreeMap::new();
        for row in step.rows {
            let key = if let Some(label) = &r.group_by {
                row.labels
                    .get(label)
                    .filter(|v| !v.is_empty() && v.len() <= 128)
                    .cloned()
            } else {
                Some(digest(&serde_json::to_vec(&row.labels).unwrap()))
            };
            let (Some(key), [point]) = (key, row.samples.as_slice()) else {
                h.gap(end);
                return Err("invalid metric key or result shape");
            };
            if point.histogram.is_some()
                || !point.value.is_finite()
                || values.insert(key, point.value).is_some()
            {
                h.gap(end);
                return Err("non-numeric or duplicate metric group");
            }
            if values.len() > r.max_groups {
                h.health.overflow += 1;
                h.gap(end);
                return Err("metric group limit");
            }
        }
        let new = values.keys().filter(|k| !h.groups.contains_key(*k)).count();
        if h.groups.len() + new > r.max_groups
            || (out.transitions.len() + h.groups.len() + new) > self.limit / 4096
        {
            h.health.overflow += 1;
            h.gap(end);
            return Err(crate::EXHAUSTED);
        }
        for key in values.keys() {
            h.groups.entry(key.clone()).or_default();
        }
        h.health.warming = false;
        for (key, g) in &mut h.groups {
            g.timers.resize_with(1, Timer::default);
            let timer = &mut g.timers[0];
            let value = values.get(key);
            if value.is_some() {
                g.last_seen = Some(end);
            }
            let expected = r.expected_keys.contains(key);
            if value.is_none() && !expected {
                timer.freeze();
                continue;
            }
            self.slots.0.clear();
            let scalar = value.map_or(S::Missing, |v| S::Double(*v));
            if value.is_some() {
                h.health.population.observe(&scalar);
            }
            self.slots.0.push(scalar);
            if let Some(ms) = r.missing_for {
                if end.saturating_sub(h.clean_since) < ms {
                    timer.freeze();
                    h.health.warming = true;
                    continue;
                }
                self.slots.0.push(S::Bool(
                    expected && g.last_seen.is_none_or(|t| t <= end - ms),
                ));
            }
            let unknown = h.health.population.unknown;
            d.decide(
                key,
                timer,
                end,
                horizon.max(r.missing_for.unwrap_or(0)),
                &self.slots,
                &mut self.regs,
                &mut h.health.population,
                out,
            );
            if h.health.population.unknown != unknown {
                h.health.warming = true;
            }
        }
        Ok(())
    }
}
