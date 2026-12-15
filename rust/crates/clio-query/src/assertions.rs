//! Assertion reads and coordinator-side chain resolution.
use super::{
    Coverage, LocalExecTuple, NextHandle, OperationV1, OutputEncoding, QueryBudget, QueryContext,
    QueryV1, Result, ResultV1, Value, json, pages, query_hash,
};
use anyhow::{bail, ensure};
use base64::prelude::*;
use clio_core::{
    assertion::{TargetRef, decimal},
    protocol::{AssertionQuery, NsRange},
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
pub(super) fn snapshot(ctx: &QueryContext) -> Result<Snapshot> {
    let root = root(ctx);
    ensure!(
        root.join("assertions-v1/CURRENT").exists(),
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
    let store = match snapshot(ctx) {
        Ok(s) => s,
        Err(e) => {
            return Ok((
                json!({"anti_join_honesty":"unverified"}),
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
    let after = cursor(q)?;
    let cut = after
        .as_ref()
        .and_then(|c| decimal(&c.1))
        .or_else(|| a.as_of_recorded_ns.as_deref().and_then(decimal))
        .unwrap_or(store.watermark());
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
    let limit = q.budget.max_rows as usize;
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
    if a.targets.is_empty() {
        scan(a.target.as_ref())?;
    } else {
        for x in a.targets.iter().collect::<BTreeSet<_>>() {
            scan(Some(x))?;
        }
    }
    let mut left = vec![];
    let mut legacy = 0;
    if truncated {
        reasons.push("assertion_scan_budget".into());
    }
    let rows = if lookup {
        page.into_values().collect()
    } else {
        states
            .into_values()
            .flat_map(|(_, variants)| variants.into_values())
            .collect()
    };
    if a.mode == "anti_join" {
        let (data, c, issues, t, _) = records(ctx, q, a.service.clone(), a.filter.clone())?;
        truncated |= t;
        reasons.extend(issues);
        if c != Coverage::Complete {
            reasons.push("left_incomplete".into());
        }
        for row in array(&data, "records") {
            let traces = a.left.as_deref() == Some("traces");
            if let Some(x) = refs(row)
                .into_iter()
                .find(|x| x["type"] == if traces { "trace" } else { "record" })
            {
                left.push(x);
            } else if !traces {
                legacy += 1;
            }
        }
    }
    let mut data = resolve(
        q,
        a,
        rows,
        left,
        legacy,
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
