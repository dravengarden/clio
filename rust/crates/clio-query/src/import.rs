//! The receipt and the payload always have one visibility point.
use super::{
    Deserialize, OperationV1, QueryV1, Resolution, Result, ResultV1, Serialize, Value,
    aggregate_spec, bail, json, l0,
};
use clio_core::{
    batch::{Batch, BatchImportResponse, BatchTier, PayloadEncoding},
    protocol::{PartitionIdentity, check_partition_disjointness},
};
use std::{fs, io::Read, path::Path};
#[derive(Serialize, Deserialize)]
pub struct Commit {
    pub batch: Batch,
    pub receipt: BatchImportResponse,
    pub partition: PartitionIdentity,
    pub received_ms: u64,
    #[serde(default)]
    pub lease: Option<(u64, u64)>,
}
pub fn decode(batch: &Batch) -> Result<Value> {
    let bytes = batch
        .verified_bytes(16 << 20, 64 << 20)
        .map_err(anyhow::Error::msg)?;
    let len = batch.envelope.decoded_bytes;
    let bytes = match batch.envelope.payload_encoding {
        PayloadEncoding::Json => bytes,
        PayloadEncoding::ZstdJson => {
            let mut out = Vec::new();
            let mut decoder = zstd::stream::Decoder::new(&bytes[..])?;
            decoder.window_log_max(26)?;
            decoder.take(len + 1).read_to_end(&mut out)?;
            if out.len() as u64 != len {
                bail!("decoded length mismatch")
            }
            out
        }
    };
    let value: Value = serde_json::from_slice(&bytes)?;
    if value.as_array().map_or(1, Vec::len) as u64 != batch.envelope.item_count {
        bail!("item count mismatch")
    }
    Ok(value)
}
/// Answer from one tenant's imported batches.
pub(super) fn answer(dir: &Path, tenant: &str, q: &QueryV1) -> Result<l0::Imported> {
    let mut reasons = vec![];
    match &q.operation {
        OperationV1::Records { .. } | OperationV1::Trace { .. } => return l0::page(dir, tenant, q),
        OperationV1::Aggregate {
            service,
            group_by,
            bucket_ms,
            metric_field,
            filter,
        } => {
            let spec = aggregate_spec(
                service.as_deref(),
                group_by.as_deref(),
                *bucket_ms,
                metric_field.as_deref(),
                filter.as_deref(),
                q.range
                    .to_inclusive_ms()
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
                &q.budget,
            )?;
            let (answer, more) = l0::aggregate(dir, tenant, q, &spec)?;
            if let Some(answer) = answer {
                return Ok(answer);
            }
            reasons = more;
        }
        _ => {}
    }
    let (data, resolution, truncated) = read(dir, tenant, q)?;
    Ok(l0::Imported {
        data,
        resolution,
        truncated,
        reasons,
    })
}
fn read(dir: &Path, tenant: &str, q: &QueryV1) -> Result<(Value, Resolution, bool)> {
    let mut parts = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut ranges = Vec::new();
    let mut rows = Vec::new();
    let mut files = Vec::new();
    let mut used = 0;
    for entry in fs::read_dir(dir)? {
        let p = entry?.path();
        if p.extension().is_some_and(|v| v == "batch")
            && p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!("{tenant}~"))
        {
            files.push(p);
        }
    }
    files.sort();
    let mut truncated = false;
    for p in files {
        let Some(bytes) = l0::read_present(&p)? else {
            continue;
        };
        let c: Commit = serde_json::from_slice(&bytes)?;
        if c.receipt.tenant_id != tenant
            || c.partition.range.from_ms < q.range.from_ms
            || c.partition.range.to_ms > q.range.to_ms
        {
            continue;
        }
        let service = match &q.operation {
            OperationV1::Episodes { service, .. }
                if c.batch.envelope.tier == BatchTier::L2Episode =>
            {
                service
            }
            OperationV1::ErrorsTop {
                service,
                release: None,
                ..
            } if c.batch.envelope.tier == BatchTier::L3Alert => service,
            OperationV1::Aggregate {
                service,
                filter: None,
                metric_field: None,
                ..
            } if c.batch.envelope.tier == BatchTier::L1Summary => service,
            _ => continue,
        };
        let payload = decode(&c.batch)?;
        let mut added = false;
        for item in payload
            .as_array()
            .map_or(std::slice::from_ref(&payload), Vec::as_slice)
        {
            if service
                .as_ref()
                .is_some_and(|s| item["service"] != s.as_str())
            {
                continue;
            }
            used += serde_json::to_vec(item)?.len();
            if used > q.budget.max_bytes as usize || rows.len() >= q.budget.max_rows as usize {
                truncated = true;
                break;
            }
            added = true;
            rows.push(item.clone());
        }
        if added {
            let e = c.batch.envelope;
            if !seen.insert((e.node_id.clone(), e.batch_id)) {
                bail!("duplicate_fragment");
            }
            if let Some(src) = e.source_range {
                for (node, r) in &ranges {
                    let r: &clio_core::batch::SourceRange = r;
                    if node == &e.node_id
                        && r.stream_id == src.stream_id
                        && r.epoch == src.epoch
                        && (r.start_generation, r.start_byte) < (src.end_generation, src.end_byte)
                        && (src.start_generation, src.start_byte) < (r.end_generation, r.end_byte)
                    {
                        bail!("overlapping_partition");
                    }
                }
                ranges.push((e.node_id, src));
            }
            parts.push(c.partition);
        }
        if truncated {
            break;
        }
    }

    let resolution = parts.first().map_or(Resolution::Mixed, |p| p.resolution);
    let name = if matches!(q.operation, OperationV1::Episodes { .. }) {
        "episodes"
    } else {
        "groups"
    };
    Ok((
        json!({(name):rows,"partitions":parts}),
        resolution,
        truncated,
    ))
}
pub(super) fn federation(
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
            let ranges: Vec<l0::NodeRange> =
                serde_json::from_value(r.data["l0_ranges"].clone()).unwrap_or_default();
            // Every L0 partition must prove which source bytes it holds.
            if own.iter().any(|p| {
                p.resolution == Resolution::L0
                    && !ranges.iter().any(|r| {
                        r.node_id == p.node
                            && Some(&r.range.stream_id) == p.stream_id.as_ref()
                            && r.range.epoch.is_some()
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
                    bail!("overlapping Hub and edge partitions")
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
        l0::disjoint(l0_ranges)?;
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

#[test]
fn same_millisecond_fragments_require_disjoint_source_ranges() {
    use clio_core::batch::{BatchEnvelopeV1, SourceRange};
    let schema: Value =
        serde_json::from_str(include_str!("../../../../contracts/batch-envelope-v1.json")).unwrap();
    let dir = std::env::temp_dir().join(format!("clio-fragments-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let write = |file: &str, start: u64| {
        let mut e: BatchEnvelopeV1 = serde_json::from_value(schema["examples"][0].clone()).unwrap();
        e.from_ms = 1;
        e.to_ms = 2;
        e.tier = BatchTier::L1Summary;
        e.source_range = Some(SourceRange {
            stream_id: "logs".into(),
            epoch: None,
            start_generation: 1,
            start_byte: start,
            end_generation: 1,
            end_byte: start + 2,
        });
        let batch = Batch::seal(e, br#"[{"service":"api","count":1}]"#);
        let e = &batch.envelope;
        let commit = Commit {
            receipt: BatchImportResponse {
                accepted: true,
                deduplicated: false,
                tenant_id: "t".into(),
                node_id: e.node_id.clone(),
                batch_id: e.batch_id.clone(),
                payload_sha256: e.payload_sha256.clone(),
            },
            partition: e.partition(),
            batch,
            received_ms: 2,
            lease: None,
        };
        fs::write(dir.join(file), serde_json::to_vec(&commit).unwrap()).unwrap();
    };
    let q = serde_json::from_value(
        json!({"v":1,"range":{"from_ms":1,"to_ms":2},"operation":{"op":"aggregate"}}),
    )
    .unwrap();
    write("t~a.batch", 0);
    write("t~b.batch", 2);
    assert_eq!(
        read(&dir, "t", &q).unwrap().0["groups"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    write("t~b.batch", 1);
    assert!(read(&dir, "t", &q).is_err());
    fs::remove_dir_all(dir).unwrap();
}
