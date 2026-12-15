//! The receipt and the payload always have one visibility point.
use super::{
    Deserialize, OperationV1, QueryV1, Resolution, Result, ResultV1, Serialize, Value, bail, json,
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
pub(super) fn read(dir: &Path, tenant: &str, q: &QueryV1) -> Result<(Value, Resolution, bool)> {
    let mut parts = Vec::new();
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
        let c: Commit = serde_json::from_slice(&fs::read(p)?)?;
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
            parts.push(c.partition);
        }
        if truncated {
            break;
        }
    }
    check_partition_disjointness(&parts).map_err(anyhow::Error::msg)?;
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
) -> Result<(Resolution, Vec<PartitionIdentity>)> {
    let mut parts = vec![];
    let mut resolution = None;
    let mut raw = vec![];
    for (id, r) in leaves {
        resolution = Some(if resolution.is_none_or(|v| v == r.resolution) {
            r.resolution
        } else {
            Resolution::Mixed
        });
        if let Some(v) = r.data.get("partitions") {
            parts.extend(serde_json::from_value::<Vec<PartitionIdentity>>(v.clone())?);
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
        }
        check_partition_disjointness(&parts).map_err(anyhow::Error::msg)?;
    }
    Ok((resolution.unwrap_or(Resolution::L0), parts))
}
