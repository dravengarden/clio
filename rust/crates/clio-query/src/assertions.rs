//! Assertion reads and coordinator-side chain resolution.
use super::{
    Coverage, LocalExecTuple, NextHandle, OperationV1, OutputEncoding, QueryBudget, QueryContext,
    QueryV1, Result, ResultV1, Value, json, pages, query_hash,
};
use anyhow::{bail, ensure};
use base64::prelude::*;
use clio_core::{
    assertion::{TargetRef, decimal},
    protocol::{AssertionQuery, ChainState, NsRange},
};
use clio_fs::assertions::Snapshot;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn root(ctx: &QueryContext) -> &std::path::Path {
    let mut root = ctx
        .data_dir
        .as_deref()
        .unwrap_or_else(|| std::path::Path::new("/var/lib/clio"));
    if let Some(t) = ctx.tenant()
        && ctx
            .auth
            .as_ref()
            .is_some_and(super::AuthContext::scoped_dir)
        && root.ends_with(t)
    {
        root = root.parent().unwrap_or(root);
    }
    root
}
/// Highest recorded time the query may observe.
pub(super) fn cut(ctx: &QueryContext, q: &QueryV1) -> u64 {
    if q.snapshot.is_none() {
        return u64::MAX;
    }
    super::snapshots::assertion_frontier(q, ctx)
        .and_then(|f| decimal(&f.last_recorded_ns))
        .unwrap_or_default()
}
pub(super) fn snapshot(ctx: &QueryContext, q: &QueryV1) -> Result<Snapshot> {
    let root = root(ctx);
    ensure!(
        root.join("assertions-v1/CURRENT").exists()
            && (q.snapshot.is_none() || super::snapshots::assertion_frontier(q, ctx).is_some()),
        "assertions_store_not_initialized"
    );
    Ok(Snapshot::open(root)?)
}
fn timestamp(v: &Value) -> u64 {
    v["recorded_time_ns"]
        .as_str()
        .and_then(decimal)
        .unwrap_or_default()
}
fn position(v: &Value) -> (u64, String) {
    (
        timestamp(v),
        v["assertion_id"].as_str().unwrap_or_default().into(),
    )
}
type Cursor = (String, String, (u64, String));
pub(super) fn cursor(q: &QueryV1) -> Result<Option<Cursor>> {
    let Some(s) = q.operation.cursor() else {
        return Ok(None);
    };
    ensure!(s.len() <= 2048, "invalid_cursor");
    let Some(c) = BASE64_URL_SAFE_NO_PAD
        .decode(s)
        .ok()
        .and_then(|b| serde_json::from_slice::<Cursor>(&b).ok())
    else {
        bail!("invalid_cursor")
    };
    ensure!(
        c.0 == query_hash(q)? && decimal(&c.1).is_some(),
        "invalid_cursor"
    );
    Ok(Some(c))
}
fn in_range(range: Option<&NsRange>, n: u64) -> bool {
    range.is_none_or(|r| (decimal(&r.from_ns).unwrap()..decimal(&r.to_ns).unwrap()).contains(&n))
}
pub(super) fn records(
    ctx: &QueryContext,
    q: &QueryV1,
    service: Option<String>,
    filter: Option<String>,
) -> Result<LocalExecTuple> {
    let mut left = q.clone();
    left.encoding = OutputEncoding::Objects;
    left.operation = OperationV1::Records {
        service,
        filter,
        select: None,
        include_body: Some(false),
        include_definition: Some(false),
        cursor: None,
    };
    pages::scan(ctx, &left)
}
pub(super) fn refs(row: &Value) -> Vec<Value> {
    let mut targets = vec![];
    if !row["origin"].is_null() {
        targets.push(json!({"type":"record","origin":row["origin"]}));
    }
    if !row["trace_id"].is_null() {
        targets.push(json!({"type":"trace","trace_id":row["trace_id"]}));
        if !row["span_id"].is_null() {
            targets
                .push(json!({"type":"span","trace_id":row["trace_id"],"span_id":row["span_id"]}));
        }
    }
    targets
}
pub(super) fn local(ctx: &QueryContext, q: &QueryV1, a: &AssertionQuery) -> Result<LocalExecTuple> {
    let store = match snapshot(ctx, q) {
        Ok(s) => s,
        Err(e) => {
            return Ok((
                if a.joins() {
                    json!({"join_honesty":"unverified","candidates_complete":false})
                } else {
                    json!({"anti_join_honesty":"unverified"})
                },
                Coverage::Unavailable,
                vec![e.to_string()],
                false,
                None,
            ));
        }
    };
    let tenant = ctx.tenant().unwrap_or_else(|| "default".into());
    let lookup = a.mode == "lookup";
    let fallback = lookup && a.recorded_range.is_none() && a.effective_range.is_none();
    let start = if fallback {
        q.range.from_ms.saturating_mul(1_000_000)
    } else {
        a.recorded_range
            .as_ref()
            .and_then(|r| decimal(&r.from_ns))
            .unwrap_or_default()
    };
    let mut reasons = store.reasons(start);
    let left = if a.joins() || a.mode == "anti_join" {
        left_side(ctx, q, a)?
    } else {
        Left::default()
    };
    let after = cursor(q)?;
    let cut = after
        .as_ref()
        .and_then(|c| decimal(&c.1))
        .or_else(|| a.as_of_recorded_ns.as_deref().and_then(decimal))
        .unwrap_or(store.watermark())
        .min(self::cut(ctx, q));
    let end = if fallback {
        q.range.to_ms.saturating_mul(1_000_000).saturating_sub(1)
    } else {
        a.recorded_range
            .as_ref()
            .and_then(|r| decimal(&r.to_ns))
            .map_or(u64::MAX, |n| n - 1)
    }
    .min(cut);
    let start = after.as_ref().map_or(start, |c| start.max(c.2.0));
    let mut page = BTreeMap::new();
    let mut states = Chains::new();
    let mut truncated = false;
    let timer = std::time::Instant::now();
    let deadline = std::time::Duration::from_millis(q.budget.deadline_ms.into());
    let limit = chain_limit(q, a);
    let mut scan = |target: Option<&TargetRef>| -> Result<()> {
        store.visit_range(
            &tenant,
            target,
            a.key.as_deref(),
            a.lineage_id.as_deref(),
            start..=end,
            |r| {
                if timer.elapsed() >= deadline {
                    truncated = true;
                    return false;
                }
                let time = decimal(&r.recorded_time_ns).unwrap();
                let effective = r
                    .input
                    .effective_time_ns
                    .as_deref()
                    .and_then(decimal)
                    .unwrap_or(time);
                if !in_range(a.effective_range.as_ref(), effective)
                    || lookup
                        && !a.include_retracted
                        && matches!(
                            r.input.op,
                            clio_core::assertion::AssertionOp::Retract { .. }
                        )
                {
                    return true;
                }
                let mut v = json!(r);
                v["effective_time_ns"] = json!(effective.to_string());
                if lookup {
                    page.insert(position(&v), v);
                    if page.len() > limit + usize::from(after.is_some()) + 1 {
                        page.pop_last();
                        return false;
                    }
                } else {
                    insert(&mut states, v);
                    if states.len() > limit
                        || states.values().any(|(_, variants)| variants.len() > limit)
                    {
                        truncated = true;
                        return false;
                    }
                }
                true
            },
        )?;
        Ok(())
    };
    if a.joins() && a.candidates != Some(true) && a.target.is_none() && a.targets.is_empty() {
        // A standalone join needs only the chains of its own left side.
        for x in &left.targets {
            scan(Some(&serde_json::from_value(x.clone())?))?;
        }
    } else if a.targets.is_empty() {
        scan(a.target.as_ref())?;
    } else {
        for x in a.targets.iter().collect::<BTreeSet<_>>() {
            scan(Some(x))?;
        }
    }
    if truncated {
        reasons.push("assertion_scan_budget".into());
    }
    let right_complete = reasons.is_empty();
    let rows = if lookup {
        page.into_values().collect()
    } else {
        states
            .into_values()
            .flat_map(|(_, variants)| variants.into_values())
            .collect()
    };
    truncated |= left.truncated;
    reasons.extend(left.reasons.iter().cloned());
    if a.joins() {
        let (data, issues) = join(q, a, rows, left, cut, right_complete);
        // A fork is a property of the data, not of the scan.
        let complete = reasons.is_empty() && !truncated && issues.iter().all(|r| r == FORK);
        reasons.extend(issues);
        let coverage = if complete {
            Coverage::Complete
        } else {
            Coverage::Partial
        };
        return Ok((data, coverage, reasons, truncated, None));
    }
    let mut data = resolve(
        q,
        a,
        rows,
        left.targets,
        left.legacy,
        cut,
        !reasons.is_empty() || truncated,
    )?;
    if data["_limited"] == true {
        truncated = true;
        reasons.push("row_budget".into());
    }
    data.as_object_mut().unwrap().remove("_limited");
    Ok((
        data,
        if reasons.is_empty() && !truncated {
            Coverage::Complete
        } else {
            Coverage::Partial
        },
        reasons,
        truncated,
        None,
    ))
}
const FORK: &str = "assertion_fork_conflict";
/// Chains are bounded by the group budget in joins, where one left row may
/// carry several of them.
fn chain_limit(q: &QueryV1, a: &AssertionQuery) -> usize {
    if a.joins() {
        q.budget.max_groups as usize
    } else {
        q.budget.max_rows as usize
    }
}
/// Bounded left-hand telemetry of a join.
#[derive(Default)]
struct Left {
    targets: Vec<Value>,
    /// Records predating canonical origins, which nothing can refer to.
    legacy: u64,
    reasons: Vec<String>,
    truncated: bool,
}
fn left_side(ctx: &QueryContext, q: &QueryV1, a: &AssertionQuery) -> Result<Left> {
    let (data, coverage, reasons, truncated, _) =
        records(ctx, q, a.service.clone(), a.filter.clone())?;
    let mut out = Left {
        reasons,
        truncated,
        ..Default::default()
    };
    if coverage != Coverage::Complete {
        out.reasons.push("left_incomplete".into());
    }
    let traces = a.left.as_deref() == Some("traces");
    for row in array(&data, "records") {
        if let Some(x) = refs(row)
            .into_iter()
            .find(|x| x["type"] == if traces { "trace" } else { "record" })
        {
            out.targets.push(x);
        } else if !traces {
            out.legacy += 1;
        }
    }
    Ok(out)
}
/// Does a resolved chain satisfy the filter? `state` is its default when the
/// caller did not name one; `None` accepts every live state.
fn accepts(chain: &Value, a: &AssertionQuery, state: Option<ChainState>) -> bool {
    let filter = a.value_filter.as_ref();
    let want = filter.and_then(|f| f.state).or(state);
    want.map_or(a.include_retracted || chain["state"] != "retracted", |w| {
        chain["state"] == w.as_str()
    }) && filter.and_then(|f| f.eq.as_ref()).is_none_or(|eq| {
        let eq = json!(eq);
        array(chain, "variants")
            .iter()
            .any(|v| v["op"]["value"] == eq)
    })
}
/// Resolve `semi_join` and `left_join` from unfiltered candidates. Forks are
/// scoped to their own chain; an incomplete right side proves nothing.
fn join(
    q: &QueryV1,
    a: &AssertionQuery,
    rows: Vec<Value>,
    mut left: Left,
    cut: u64,
    mut right_complete: bool,
) -> (Value, Vec<String>) {
    let mut reasons = vec![];
    let mut chains = latest(rows);
    if chains.len() > chain_limit(q, a) {
        chains.truncate(chain_limit(q, a));
        right_complete = false;
        reasons.push("assertion_scan_budget".into());
    }
    left.targets.sort_by_cached_key(Value::to_string);
    left.targets.dedup();
    let limit = q.budget.max_rows as usize;
    if left.targets.len() > limit {
        left.targets.truncate(limit);
        left.truncated = true;
        reasons.push("row_budget".into());
    }
    let mut data = json!({
        "as_of_recorded_ns":cut.to_string(),"unaddressable_count":left.legacy
    });
    if left.legacy > 0 {
        reasons.push("unaddressable_records".into());
    }
    if a.candidates == Some(true) {
        data["left_targets"] = json!(left.targets);
        data["assertions"] = json!(chains);
        data["candidates_complete"] = json!(right_complete);
        data["join_honesty"] = json!("unverified");
        return (data, reasons);
    }
    if !right_complete {
        reasons.push("assertion_scan_incomplete".into());
    }
    let mut by_target = BTreeMap::<String, Vec<Value>>::new();
    for chain in chains {
        by_target
            .entry(chain["target"].to_string())
            .or_default()
            .push(chain);
    }
    let of = |t: &Value| by_target.get(&t.to_string()).map_or(&[][..], Vec::as_slice);
    let mut ambiguous = vec![];
    if a.mode == "semi_join" {
        let explicit = a.value_filter.as_ref().and_then(|f| f.state) == Some(ChainState::Conflict);
        let mut matched = vec![];
        for t in left.targets.iter().filter(|_| right_complete) {
            if !explicit && of(t).iter().any(|c| c["state"] == "conflict") {
                ambiguous.push(t);
            }
            if of(t)
                .iter()
                .any(|c| accepts(c, a, Some(ChainState::Active)))
            {
                matched.push(t);
            }
        }
        data["matched"] = json!(matched);
        data["ambiguous"] = json!(ambiguous);
    } else {
        let rows: Vec<_> = left
            .targets
            .iter()
            .map(|t| {
                let chains: Vec<_> = of(t)
                    .iter()
                    .filter(|c| !right_complete || accepts(c, a, None))
                    .map(|c| {
                        let mut c = c.clone();
                        c.as_object_mut().unwrap().remove("target");
                        if !right_complete {
                            c["state"] = json!("unknown");
                        }
                        c
                    })
                    .collect();
                // Absence is a claim that only a complete scan supports.
                json!({"target":t,"unmatched":right_complete && chains.is_empty(),
                    "assertions":chains})
            })
            .collect();
        data["rows"] = json!(rows);
    }
    let left_complete = left.reasons.is_empty() && !left.truncated && left.legacy == 0;
    let verified = right_complete && left_complete && ambiguous.is_empty();
    data["join_honesty"] = json!(if verified { "verified" } else { "unverified" });
    if !ambiguous.is_empty() {
        reasons.push(FORK.into());
    }
    (data, reasons)
}
pub(super) fn array<'a>(v: &'a Value, k: &str) -> &'a [Value] {
    v[k].as_array().map_or(&[], Vec::as_slice)
}
type Chains = BTreeMap<String, (u64, BTreeMap<String, Value>)>;
fn insert(groups: &mut Chains, v: Value) {
    let key = json!([v["target"], v["key"], v["lineage_id"]]).to_string();
    let rev = v["revision"].as_str().and_then(decimal).unwrap_or_default();
    let (high, variants) = groups.entry(key).or_default();
    if rev > *high {
        variants.clear();
        *high = rev;
    }
    if rev == *high {
        variants.insert(v["assertion_id"].to_string(), v);
    }
}
pub(super) fn latest(rows: Vec<Value>) -> Vec<Value> {
    let mut groups = Chains::new();
    for v in rows {
        insert(&mut groups, v);
    }
    groups
        .into_values()
        .map(|(_, variants)| {
            let values: Vec<_> = variants.into_values().collect();
            let v = &values[0];
            let state = if values.len() > 1 {
                "conflict"
            } else if v["op"]["type"] == "retract" {
                "retracted"
            } else {
                "active"
            };
            json!({
                "target":v["target"],"key":v["key"],"lineage_id":v["lineage_id"],
                "revision":v["revision"],"state":state,"variants":values
            })
        })
        .collect()
}
fn resolve(
    q: &QueryV1,
    a: &AssertionQuery,
    mut rows: Vec<Value>,
    mut left: Vec<Value>,
    legacy: u64,
    cut: u64,
    mut incomplete: bool,
) -> Result<Value> {
    let mut data = json!({"as_of_recorded_ns":cut.to_string()});
    let limit = q.budget.max_rows as usize;
    if a.mode == "lookup" {
        rows.retain(|v| {
            timestamp(v) <= cut && (a.include_retracted || v["op"]["type"] != "retract")
        });
        rows.sort_by_key(position);
        rows.dedup_by_key(|v| position(v));
        if let Some(c) = cursor(q)? {
            let Some(i) = rows.iter().position(|v| position(v) == c.2) else {
                bail!("cursor_expired")
            };
            rows.drain(..=i);
        }
        data["_more"] = json!(rows.len() > limit);
        rows.truncate(limit);
        data["assertions"] = json!(rows);
    } else {
        let mut states = latest(rows);
        if states.len() > limit {
            states.truncate(limit);
            incomplete = true;
            data["_limited"] = json!(true);
        }
        if incomplete {
            for v in &mut states {
                v["state"] = json!("unknown");
            }
        }
        if a.mode == "latest" {
            if !a.include_retracted {
                states.retain(|v| v["state"] != "retracted");
            }
            data["assertions"] = json!(states);
        } else {
            left.sort_by_cached_key(Value::to_string);
            left.dedup();
            if left.len() > limit {
                left.truncate(limit);
                data["_limited"] = json!(true);
                incomplete = true;
            }
            data["unaddressable_count"] = json!(legacy);
            data["anti_join_honesty"] = json!(if incomplete { "unverified" } else { "verified" });
            data["missing"] = json!(
                left.iter()
                    .filter(|x| !incomplete
                        && !states
                            .iter()
                            .any(|s| s["target"] == **x && s["state"] != "retracted"))
                    .collect::<Vec<_>>()
            );
            data["left_targets"] = json!(left);
            data["assertions"] = json!(states);
        }
    }
    Ok(data)
}
pub(super) fn merge(
    q: &QueryV1,
    a: &AssertionQuery,
    leaves: &[(String, ResultV1<Value>)],
    incomplete: bool,
    answered: bool,
) -> Result<(Value, Vec<String>, bool)> {
    let mut rows = vec![];
    let mut left = vec![];
    let mut legacy = 0;
    let mut cut = 0;
    let mut reasons = vec![];
    for (_, r) in leaves {
        reasons.extend(r.reasons.clone());
        cut = cut.max(
            r.data["as_of_recorded_ns"]
                .as_str()
                .and_then(decimal)
                .unwrap_or_default(),
        );
        legacy += r.data["unaddressable_count"].as_u64().unwrap_or_default();
        left.extend_from_slice(array(&r.data, "left_targets"));
        for v in array(&r.data, "assertions") {
            if a.mode == "lookup" {
                rows.push(v.clone());
            } else {
                rows.extend_from_slice(array(v, "variants"));
            }
        }
    }
    if a.joins() {
        let right_complete = answered
            && leaves
                .iter()
                .all(|(_, r)| r.data["candidates_complete"] == true);
        let side = Left {
            targets: left,
            legacy,
            reasons: vec![],
            truncated: incomplete,
        };
        let (data, issues) = join(q, a, rows, side, cut, right_complete);
        let limited = issues.iter().any(|r| r.ends_with("_budget"));
        reasons.extend(issues);
        let mut seen = BTreeSet::new();
        reasons.retain(|r| seen.insert(r.clone()));
        return Ok((data, reasons, limited));
    }
    let mut data = resolve(q, a, rows, left, legacy, cut, incomplete)?;
    if a.mode == "lookup"
        && leaves
            .iter()
            .any(|(_, r)| r.next.as_ref().is_some_and(|n| n.cursor.is_some()))
    {
        data["_more"] = json!(true);
    }
    let limited = data["_limited"] == true;
    data.as_object_mut().unwrap().remove("_limited");
    if incomplete || limited {
        reasons.push("assertion_target_incomplete".into());
    }
    Ok((data, reasons, limited))
}
pub(super) fn finish(mut r: ResultV1<Value>, budget: QueryBudget) -> Result<ResultV1<Value>> {
    let mut more = r
        .data
        .as_object_mut()
        .and_then(|m| m.remove("_more"))
        .is_some_and(|v| v == true);
    loop {
        if more {
            let Some(last) = array(&r.data, "assertions").last() else {
                bail!("byte budget too small for assertion")
            };
            let cursor = BASE64_URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(
                &r.query_hash,
                &r.data["as_of_recorded_ns"],
                position(last),
            ))?);
            r.next
                .get_or_insert_with(|| NextHandle {
                    cursor: None,
                    pending: vec![],
                    suggested: vec![],
                })
                .cursor = Some(cursor);
        }
        if serde_json::to_vec(&r)?.len() <= budget.max_bytes as usize {
            return Ok(r);
        }
        if let Some(rows) = r.data["assertions"].as_array_mut()
            && rows.pop().is_some()
        {
            more = true;
        } else {
            bail!("byte budget too small for assertion")
        }
    }
}

/// Narrow the next leaf scan to the coordinator position, inclusively, so
/// deletion of the last returned assertion is detectable.
pub(super) fn resume(q: &QueryV1, a: &mut AssertionQuery) -> Result<()> {
    a.cursor = None;
    if let Some((_, cut, (time, _))) = cursor(q)? {
        a.as_of_recorded_ns = Some(cut);
        let fallback = a.effective_range.is_none() && a.recorded_range.is_none();
        let end = a
            .recorded_range
            .as_ref()
            .and_then(|r| decimal(&r.to_ns))
            .unwrap_or_else(|| {
                if fallback {
                    q.range.to_ms.saturating_mul(1_000_000)
                } else {
                    u64::MAX
                }
            });
        let start = a
            .recorded_range
            .as_ref()
            .and_then(|r| decimal(&r.from_ns))
            .unwrap_or_else(|| {
                if fallback {
                    q.range.from_ms.saturating_mul(1_000_000)
                } else {
                    0
                }
            });
        ensure!((start..end).contains(&time), "invalid_cursor");
        a.recorded_range = Some(NsRange {
            from_ns: time.to_string(),
            to_ns: end.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{execute, protocol_test::record_store, targets::TargetsConfig};
    use clio_core::{assertion::Source, protocol::TargetSelector};
    use clio_fs::assertions::{Limits, Owner};
    use std::{fs, path::PathBuf};

    struct Node {
        dir: PathBuf,
        owner: Owner,
    }
    impl Drop for Node {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
    impl Node {
        /// Three records on three traces, `t1`..`t3`.
        fn new(label: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("clio-join-{label}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            record_store(&dir.join("logs/api"), &[1, 2, 3]);
            let owner = Owner::open(&dir, Limits::default()).unwrap();
            Self { dir, owner }
        }
        fn put(&mut self, id: &str, trace: u64, rev: &str, op: &Value) {
            let r = self
                .owner
                .put(
                    "default",
                    Source::Api,
                    vec![
                        json!({"assertion_id":id,"target":target(trace),"key":"label",
                        "lineage_id":"one","revision":rev,"op":op}),
                    ],
                )
                .unwrap();
            assert_eq!(r[0]["status"], "created", "{r:?}");
        }
        fn ctx(&self) -> QueryContext {
            QueryContext {
                data_dir: Some(self.dir.clone()),
                ..Default::default()
            }
        }
    }
    fn target(n: u64) -> Value {
        json!({"type":"trace","trace_id":format!("{n:032x}")})
    }
    fn set(v: i64) -> Value {
        json!({"type":"set","value":{"type":"int","value":v}})
    }
    fn join_query(mode: &str, filter: Option<Value>) -> QueryV1 {
        let mut op = json!({"op":"assertions","mode":mode,"left":"traces"});
        if let Some(f) = filter {
            op["value_filter"] = f;
        }
        serde_json::from_value(json!({"v":1,"operation":op,"budget":{"max_bytes":65536},
            "range":{"from_ms":1,"to_ms":1000}}))
        .unwrap()
    }

    #[test]
    fn value_filter_is_typed_closed_and_join_only() {
        let valid = |mode: &str, f: Value| {
            let mut op = json!({"op":"assertions","mode":mode});
            op["value_filter"] = f;
            serde_json::from_value::<QueryV1>(
                json!({"v":1,"operation":op,"range":{"from_ms":1,"to_ms":2}}),
            )
            .is_ok_and(|q| q.validate().is_ok())
        };
        for mode in ["semi_join", "left_join"] {
            assert!(valid(mode, json!({"eq":{"type":"int","value":1}})));
            assert!(valid(mode, json!({"state":"conflict"})));
            assert!(!valid(mode, json!({"state":"unknown"})));
            assert!(!valid(mode, json!({"eq":1})));
            assert!(!valid(mode, json!({"gt":1})));
        }
        for mode in ["lookup", "latest", "anti_join"] {
            assert!(!valid(mode, json!({"state":"active"})));
        }
        // Existing requests keep their exact wire form.
        let q = join_query("anti_join", None);
        assert!(!json!(q).to_string().contains("value_filter"));
    }

    #[test]
    fn semi_join_matches_values_and_isolates_forks() {
        let mut n = Node::new("semi");
        n.put("a1", 1, "1", &set(7));
        n.put("a2", 2, "1", &set(8));
        n.put("a3", 3, "1", &set(7));
        let run = |n: &Node, f| execute(&join_query("semi_join", f), &n.ctx()).unwrap();
        let eq = |v: i64| Some(json!({"eq":{"type":"int","value":v}}));
        let r = run(&n, None);
        assert_eq!(r.data["matched"], json!([target(1), target(2), target(3)]));
        assert_eq!(r.data["join_honesty"], "verified", "{r:?}");
        assert_eq!(r.coverage, Coverage::Complete);
        assert_eq!(
            run(&n, eq(7)).data["matched"],
            json!([target(1), target(3)])
        );
        // A fork on one target is ambiguous there and nowhere else.
        n.put("a3-fork", 3, "1", &set(9));
        n.put("a2-gone", 2, "2", &json!({"type":"retract"}));
        let r = run(&n, eq(7));
        assert_eq!(r.data["matched"], json!([target(1)]));
        assert_eq!(r.data["ambiguous"], json!([target(3)]));
        assert_eq!(r.data["join_honesty"], "unverified");
        assert_eq!(r.reasons, [FORK]);
        assert_eq!(r.coverage, Coverage::Complete, "the scan was complete");
        let r = run(&n, Some(json!({"state":"conflict"})));
        assert_eq!(r.data["matched"], json!([target(3)]));
        assert_eq!(r.data["ambiguous"], json!([]));
        let r = run(&n, Some(json!({"state":"retracted"})));
        assert_eq!(r.data["matched"], json!([target(2)]));
        // An incomplete right side never proves a match.
        n.owner.loss("otlp_mapping_queue_loss", 1).unwrap();
        let r = run(&n, None);
        assert_eq!(r.data["matched"], json!([]));
        assert_eq!(r.data["join_honesty"], "unverified");
        assert_eq!(r.coverage, Coverage::Partial);
    }

    #[test]
    fn left_join_attaches_chains_and_degrades_honestly() {
        let mut n = Node::new("left");
        n.put("a1", 1, "1", &set(7));
        n.put("a2", 2, "1", &set(8));
        n.put("a2-fork", 2, "1", &set(9));
        let run = |n: &Node, f| execute(&join_query("left_join", f), &n.ctx()).unwrap();
        let r = run(&n, None);
        let rows = r.data["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        let row = |r: &ResultV1<Value>, t: u64| {
            array(&r.data, "rows")
                .iter()
                .find(|x| x["target"] == target(t))
                .unwrap()
                .clone()
        };
        assert_eq!(row(&r, 1)["assertions"][0]["state"], "active");
        assert_eq!(row(&r, 2)["assertions"][0]["state"], "conflict");
        assert_eq!(
            row(&r, 2)["assertions"][0]["variants"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            (&row(&r, 3)["assertions"], &row(&r, 3)["unmatched"]),
            (&json!([]), &json!(true))
        );
        assert_eq!(r.data["join_honesty"], "verified");
        let r = run(&n, Some(json!({"eq":{"type":"int","value":7}})));
        assert_eq!(row(&r, 1)["unmatched"], false);
        assert_eq!(row(&r, 2)["unmatched"], true);
        n.owner.loss("otlp_mapping_queue_loss", 1).unwrap();
        let r = run(&n, None);
        assert_eq!(row(&r, 1)["assertions"][0]["state"], "unknown");
        assert_eq!(row(&r, 3)["unmatched"], false, "absence is unproven");
        assert_eq!(r.data["join_honesty"], "unverified");
        assert_eq!(r.coverage, Coverage::Partial);
    }

    #[test]
    fn joins_report_records_that_cannot_be_addressed() {
        let mut n = Node::new("legacy");
        n.put("a1", 1, "1", &set(7));
        let old = n.dir.join("logs/old");
        fs::create_dir_all(&old).unwrap();
        fs::write(
            old.join("active-00000000000000000001.jsonl"),
            "{\"received_unix_nano\":5000000}\n",
        )
        .unwrap();
        let mut q = join_query("semi_join", None);
        if let OperationV1::Assertions(a) = &mut q.operation {
            a.left = None;
        }
        let r = execute(&q, &n.ctx()).unwrap();
        assert_eq!(r.data["unaddressable_count"], 1);
        assert_eq!(r.data["join_honesty"], "unverified");
        assert_eq!(r.coverage, Coverage::Partial);
    }

    #[test]
    fn coordinator_resolves_revisions_and_forks_across_targets() {
        let mut a = Node::new("fed-a");
        let mut b = Node::new("fed-b");
        a.put("x", 1, "1", &set(7));
        a.put("y", 2, "1", &set(7));
        a.put("z", 3, "1", &set(7));
        // The other node supersedes one chain and forks another.
        b.put("x2", 1, "2", &json!({"type":"retract"}));
        b.put("y2", 2, "1", &set(8));
        let mut ctx = a.ctx();
        let targets: TargetsConfig = serde_json::from_value(json!({"targets":{
            "a":{"via":["local"],"data_dir":a.dir},"b":{"via":["local"],"data_dir":b.dir}}}))
        .unwrap();
        ctx.targets = Some(targets);
        let fed = |mode: &str, f| {
            let mut q = join_query(mode, f);
            q.targets = TargetSelector::Ids {
                ids: vec!["a".into(), "b".into()],
            };
            q
        };
        let eq = json!({"eq":{"type":"int","value":7}});
        let r = execute(&fed("semi_join", Some(eq.clone())), &ctx).unwrap();
        assert_eq!(r.data["matched"], json!([target(3)]), "{r:?}");
        assert_eq!(r.data["ambiguous"], json!([target(2)]));
        assert_eq!(r.reasons, [FORK]);
        assert_eq!(r.coverage, Coverage::Complete);
        let r = execute(&fed("left_join", None), &ctx).unwrap();
        let states: Vec<_> = array(&r.data, "rows")
            .iter()
            .map(|x| x["assertions"][0]["state"].clone())
            .collect();
        assert_eq!(states, [Value::Null, json!("conflict"), json!("active")]);
        // Losing one node leaves every verdict unproven.
        fs::remove_file(b.dir.join("assertions-v1/CURRENT")).unwrap();
        let r = execute(&fed("semi_join", Some(eq)), &ctx).unwrap();
        assert_eq!(r.data["matched"], json!([]));
        assert_eq!(r.data["join_honesty"], "unverified");
        assert_eq!(r.coverage, Coverage::Partial);
    }
}
