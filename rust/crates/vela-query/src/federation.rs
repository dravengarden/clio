//! Partition disjointness across federated leaves.
//!
//! A leaf may answer with explicit `partitions` (and, for L0, the exact
//! `l0_ranges` it read). Leaves that predate 0.4 summary imports still do.
//! Federation refuses any answer in which two leaves could hold the same data.
use super::{Deserialize, QueryV1, Resolution, Result, ResultV1, Serialize, Value, bail};
use vela_core::protocol::{PartitionIdentity, check_partition_disjointness};

/// `l0_ranges` row: a node plus the exact source bytes one leaf read.
#[derive(Clone, Serialize, Deserialize)]
struct NodeRange {
    node_id: String,
    stream_id: String,
    epoch: Option<String>,
    start_generation: u64,
    start_byte: u64,
    end_generation: u64,
    end_byte: u64,
}
impl NodeRange {
    fn start(&self) -> (u64, u64) {
        (self.start_generation, self.start_byte)
    }
}

/// No two ranges may hold the same source bytes.
fn disjoint(mut all: Vec<NodeRange>) -> Result<()> {
    all.sort_by(|a, b| {
        (&a.node_id, &a.stream_id, &a.epoch, a.start()).cmp(&(
            &b.node_id,
            &b.stream_id,
            &b.epoch,
            b.start(),
        ))
    });
    for w in all.windows(2) {
        let (a, b) = (&w[0], &w[1]);
        if a.node_id == b.node_id
            && a.stream_id == b.stream_id
            && a.epoch == b.epoch
            && b.start() < (a.end_generation, a.end_byte)
        {
            bail!("overlapping_partition");
        }
    }
    Ok(())
}

/// Combined resolution and every explicit partition, or `overlapping_partition`.
///
/// `identity` resolves a leaf id to the store's canonical node id, so a leaf
/// reached under an alias still cannot double count a partitioned node.
pub(super) fn check(
    q: &QueryV1,
    leaves: &[(String, ResultV1<Value>)],
    identity: impl Fn(&str) -> Option<String>,
) -> Result<(Resolution, Vec<PartitionIdentity>)> {
    let mut parts = vec![];
    let mut resolution = None;
    let mut raw = vec![];
    let mut l0_ranges = vec![];
    for (id, r) in leaves {
        resolution = Some(if resolution.is_none_or(|v| v == r.resolution) {
            r.resolution
        } else {
            Resolution::Mixed
        });
        if let Some(v) = r.data.get("partitions") {
            let own: Vec<PartitionIdentity> = serde_json::from_value(v.clone())?;
            let ranges: Vec<NodeRange> =
                serde_json::from_value(r.data["l0_ranges"].clone()).unwrap_or_default();
            // Every L0 partition must prove which source bytes it holds.
            if own.iter().any(|p| {
                p.resolution == Resolution::L0
                    && !ranges.iter().any(|r| {
                        r.node_id == p.node
                            && Some(&r.stream_id) == p.stream_id.as_ref()
                            && r.epoch.is_some()
                    })
            }) {
                bail!("overlapping_partition");
            }
            l0_ranges.extend(ranges);
            parts.extend(own);
        } else {
            raw.push((id, r));
        }
    }
    if !parts.is_empty() {
        for (id, r) in raw {
            let node = r.scope.targets.first().map_or(id, |t| &t.target);
            for n in [node, id] {
                if parts.iter().any(|p| {
                    &p.node == n
                        && p.range.from_ms < q.range.to_ms
                        && q.range.from_ms < p.range.to_ms
                }) {
                    bail!("overlapping_partition")
                }
            }
            // Aliases may differ, so compare the store's own identity too.
            let canonical = identity(id);
            if parts.iter().any(|p| match &canonical {
                Some(c) => {
                    p.node == *c
                        && p.range.from_ms < q.range.to_ms
                        && q.range.from_ms < p.range.to_ms
                }
                None => p.resolution == Resolution::L0,
            }) {
                bail!("overlapping_partition")
            }
        }
        disjoint(l0_ranges)?;
        for (i, a) in parts.iter().enumerate() {
            for b in &parts[..i] {
                if a.resolution != b.resolution {
                    check_partition_disjointness(&[a.clone(), b.clone()])
                        .map_err(anyhow::Error::msg)?;
                }
            }
        }
    }
    Ok((resolution.unwrap_or(Resolution::L0), parts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const EPOCH: &str = "0123456789abcdef0123456789abcdef";

    fn query() -> QueryV1 {
        serde_json::from_value(
            json!({"v":1,"range":{"from_ms":1,"to_ms":1000},"operation":{"op":"records"}}),
        )
        .unwrap()
    }
    fn leaf(target: &str, resolution: &str, data: &Value) -> ResultV1<Value> {
        serde_json::from_value(json!({
            "v": 1,
            "op": "records",
            "query_hash": "h",
            "coverage": "complete",
            "resolution": resolution,
            "as_of_ms": 1,
            "population": "records",
            "truncated": false,
            "telemetry_untrusted": false,
            "scope": {"basis":"explicit","expected":1,"answered":1,"targets":[{
                "target": target, "via": "local", "coverage": "complete",
                "resolution": resolution, "as_of_ms": 1, "latency_ms": 0
            }]},
            "data": data,
        }))
        .unwrap()
    }
    fn partition(node: &str, resolution: &str, from: u64, to: u64) -> Value {
        json!({"node":node,"signal":"logs","resolution":resolution,
               "range":{"from_ms":from,"to_ms":to},"stream_id":"s"})
    }
    fn range(node: &str, start: u64, end: u64) -> Value {
        json!({"node_id":node,"stream_id":"s","epoch":EPOCH,"start_generation":1,
               "start_byte":start,"end_generation":1,"end_byte":end})
    }
    fn l0(id: &str, node: &str, ranges: &[(u64, u64)]) -> (String, ResultV1<Value>) {
        let ranges: Vec<_> = ranges.iter().map(|(a, b)| range(node, *a, *b)).collect();
        let data =
            json!({"records":[],"partitions":[partition(node,"l0",1,500)],"l0_ranges":ranges});
        (id.into(), leaf(id, "l0", &data))
    }
    fn plain(id: &str) -> (String, ResultV1<Value>) {
        (id.into(), leaf(id, "l0", &json!({"records":[]})))
    }
    fn run(leaves: &[(String, ResultV1<Value>)], canonical: Option<&str>) -> Result<usize> {
        check(&query(), leaves, |_| canonical.map(Into::into)).map(|(_, p)| p.len())
    }
    fn overlaps(leaves: &[(String, ResultV1<Value>)], canonical: Option<&str>) {
        let error = run(leaves, canonical).unwrap_err().to_string();
        assert!(error.contains("overlapping_partition"), "{error}");
    }

    #[test]
    fn unpartitioned_leaves_federate_without_checks() {
        let (resolution, parts) = check(&query(), &[plain("a"), plain("b")], |_| None).unwrap();
        assert_eq!(resolution, Resolution::L0);
        assert!(parts.is_empty());
    }

    #[test]
    fn partitions_prove_disjointness_by_canonical_identity() {
        // Disjoint source bytes of one node, plus an unrelated live store.
        let ok = [
            l0("a", "n", &[(0, 10)]),
            l0("b", "n", &[(10, 20)]),
            plain("edge"),
        ];
        assert_eq!(run(&ok, Some("live")).unwrap(), 2);
        // Two leaves holding the same source bytes.
        overlaps(
            &[l0("a", "n", &[(0, 10)]), l0("b", "n", &[(5, 20)])],
            Some("live"),
        );
        // An L0 partition that cannot name its source bytes.
        let mut unproven = l0("a", "n", &[]);
        unproven.1.data["l0_ranges"] = json!([]);
        overlaps(&[unproven], None);
        // The live store is the partitioned node under another alias.
        overlaps(&[l0("a", "n", &[(0, 10)]), plain("edge")], Some("n"));
        // ...or under its own name.
        overlaps(&[l0("a", "n", &[(0, 10)]), plain("n")], Some("live"));
        // An identity that cannot be read cannot be disjoint either.
        overlaps(&[l0("a", "n", &[(0, 10)]), plain("edge")], None);
    }

    #[test]
    fn mixed_resolutions_must_not_overlap_in_time() {
        let l1 = |from, to| {
            let data = json!({"groups":[],"partitions":[partition("n","l1",from,to)]});
            ("summary".to_owned(), leaf("summary", "l1", &data))
        };
        let (resolution, parts) =
            check(&query(), &[l0("a", "n", &[(0, 10)]), l1(500, 900)], |_| {
                None
            })
            .unwrap();
        assert_eq!(resolution, Resolution::Mixed);
        assert_eq!(parts.len(), 2);
        overlaps(&[l0("a", "n", &[(0, 10)]), l1(400, 900)], None);
    }
}
