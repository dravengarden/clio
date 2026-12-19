//! V1 ABI. Inputs are owned byte buffers. Results begin with a little-endian
//! u32 JSON size. Free both with the exact allocation length (including prefix).
//! Zero means the allocation budget was exhausted. No caller pointer is dereferenced.
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
};
use vela_core::{
    batch::{safe_id, sha256_bytes},
    protocol::{
        AlgebraicPartial, ErrorTopPartition, LogPartition, PartitionIdentity, QueryV1, Resolution,
        StatusInputs, check_partition_disjointness, derive_service_status, merge_error_top_k,
        merge_log_suffix,
    },
};

const MAX: usize = 1 << 20;
#[derive(Default)]
struct Pool {
    live: BTreeMap<usize, Box<[u8]>>,
    used: usize,
}
thread_local! { static POOL:RefCell<Pool>=RefCell::default(); }
impl Pool {
    fn insert(&mut self, mut bytes: Box<[u8]>) -> usize {
        if self.used + bytes.len() > 8 * MAX || self.live.len() >= 1024 {
            return 0;
        }
        let ptr = bytes.as_mut_ptr() as usize;
        self.used += bytes.len();
        self.live.insert(ptr, bytes);
        ptr
    }
}
#[unsafe(no_mangle)]
pub extern "C" fn vela_alloc(len: usize) -> usize {
    if !(1..=MAX).contains(&len) {
        return 0;
    }
    POOL.with_borrow_mut(|p| p.insert(vec![0; len].into_boxed_slice()))
}
#[unsafe(no_mangle)]
pub extern "C" fn vela_free(ptr: usize, len: usize) -> u32 {
    POOL.with_borrow_mut(|p| {
        if p.live.get(&ptr).is_none_or(|b| b.len() != len) {
            return 0;
        }
        p.live.remove(&ptr);
        p.used -= len;
        1
    })
}
type Result<T> = std::result::Result<T, &'static str>;
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| "serialization")?;
    if bytes.len() > MAX {
        return Err("output_limit");
    }
    Ok(bytes)
}
fn call(ptr: usize, len: usize, op: fn(&[u8]) -> Result<Vec<u8>>) -> usize {
    POOL.with_borrow_mut(|p| {
        let bytes = p
            .live
            .get(&ptr)
            .and_then(|b| b.get(..len))
            .filter(|_| len <= MAX)
            .ok_or("invalid_buffer")
            .and_then(op)
            .unwrap_or_else(|error| json!({"error":error}).to_string().into_bytes());
        let mut output = Vec::with_capacity(bytes.len() + 4);
        output.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        output.extend(bytes);
        p.insert(output.into_boxed_slice())
    })
}
macro_rules! export {
    ($name:ident, |$arg:ident : $ty:ty| $body:block) => {
        #[unsafe(no_mangle)]
        pub extern "C" fn $name(ptr: usize, len: usize) -> usize {
            call(ptr, len, |bytes| {
                let $arg: $ty = serde_json::from_slice(bytes).map_err(|_| "invalid_json")?;
                $body
            })
        }
    };
}
export!(vela_validate_query_v1, |query: QueryV1| {
    query.validate().map_err(|_| "invalid_query")?;
    let hash = query
        .canonical_hash(sha256_bytes)
        .map_err(|_| "invalid_hash")?;
    encode(&json!({"query":query,"query_hash":hash}))
});
#[derive(Deserialize)]
struct Logs {
    parts: Vec<LogPartition>,
    limit: usize,
    max_bytes: usize,
}
export!(vela_merge_logs, |input: Logs| {
    if input
        .parts
        .iter()
        .any(|p| p.node_id.len() > 128 || p.stream_id.len() > 128)
    {
        return Err("invalid_source");
    }
    encode(&merge_log_suffix(
        input.parts,
        input.limit,
        input.max_bytes.min(MAX),
    ))
});
export!(vela_merge_aggregates, |parts: Vec<AlgebraicPartial>| {
    let mut result = AlgebraicPartial::default();
    for p in parts {
        if !result.merge(&p)
            || !result.sum.is_finite()
            || result
                .histogram
                .as_ref()
                .is_some_and(|h| !h.is_valid() || !h.sum.is_finite())
        {
            return Err("invalid_aggregate");
        }
    }
    encode(&result)
});
#[derive(Deserialize)]
struct Errors {
    parts: Vec<ErrorTopPartition>,
    k: usize,
}
export!(vela_merge_errors_top, |input: Errors| {
    if input.parts.len() > 128 || input.parts.iter().map(|p| p.counts.len()).sum::<usize>() > 8192 {
        return Err("group_limit");
    }
    encode(&merge_error_top_k(&input.parts, input.k))
});
#[derive(Deserialize)]
struct Fragment {
    partition: PartitionIdentity,
    batch_id: Option<String>,
}
export!(vela_check_disjointness, |parts: Vec<Fragment>| {
    if parts.len() > 256 {
        return Err("partition_limit");
    }
    let mut seen = BTreeSet::new();
    for (i, part) in parts.iter().enumerate() {
        let a = &part.partition;
        a.range.validate().map_err(|_| "invalid_range")?;
        if !safe_id(&a.node) || !safe_id(&a.signal) {
            return Err("invalid_identity");
        }
        if let Some(id) = &part.batch_id
            && (!safe_id(id)
                || !matches!(a.resolution, Resolution::L1 | Resolution::L2)
                || !seen.insert((&a.node, id)))
        {
            return Err("invalid_fragment");
        }
        for other in &parts[..i] {
            if a.resolution != other.partition.resolution
                || part.batch_id.is_none()
                || other.batch_id.is_none()
            {
                check_partition_disjointness(&[a.clone(), other.partition.clone()])
                    .map_err(|_| "overlapping_partition")?;
            }
        }
    }
    encode(&true)
});
export!(vela_derive_service_status, |input: StatusInputs| {
    let (state, measurement_health, reasons) = derive_service_status(input);
    encode(&json!({"state":state,"measurement_health":measurement_health,"reasons":reasons}))
});

#[derive(Deserialize)]
struct Columns {
    cols: Vec<String>,
    rows: Vec<serde_json::Value>,
}
export!(vela_columns, |input: Columns| {
    if input.cols.len() > 32 || input.rows.len() > 256 || input.cols.iter().any(|s| s.len() > 128) {
        return Err("column_limit");
    }
    let mut unique = BTreeSet::new();
    if !input.cols.iter().all(|s| unique.insert(s)) {
        return Err("duplicate_column");
    }
    let cols: Vec<_> = input.cols.iter().map(String::as_str).collect();
    encode(&vela_core::protocol::to_columnar_rows(&cols, &input.rows))
});
export!(vela_redact, |value: serde_json::Value| {
    encode(&vela_core::redact_json_value(&value, None))
});
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    fn run(f: extern "C" fn(usize, usize) -> usize, bytes: &[u8]) -> Value {
        let ptr = vela_alloc(bytes.len());
        POOL.with_borrow_mut(|p| p.live.get_mut(&ptr).unwrap().copy_from_slice(bytes));
        let out = f(ptr, bytes.len());
        let result = POOL.with_borrow(|p| serde_json::from_slice(&p.live[&out][4..]).unwrap());
        let len = POOL.with_borrow(|p| p.live[&out].len());
        assert_eq!(vela_free(out, len), 1);
        assert_eq!(vela_free(ptr, bytes.len()), 1);
        result
    }
    fn hash(query: &Value) -> Value {
        let out = run(vela_validate_query_v1, query.to_string().as_bytes());
        let native: QueryV1 = serde_json::from_value(query.clone()).unwrap();
        assert_eq!(
            out["query_hash"],
            native.canonical_hash(sha256_bytes).unwrap(),
            "{query}"
        );
        out["query_hash"].clone()
    }
    #[test]
    fn golden_parity() {
        let range = json!({"from_ms":1,"to_ms":2});
        hash(&json!({"v":1,"operation":{"op":"status"},"range":range}));
        // Projected canonical `records`: the projection is part of the
        // question, the continuation cursor is not.
        let records = |op: Value| hash(&json!({"v":1,"operation":op,"range":range}));
        let all = records(json!({"op":"records"}));
        let projected = records(json!({"op":"records","select":["origin","attributes.a.b"]}));
        let with_body = records(json!({"op":"records","select":["origin"],"include_body":true}));
        assert_ne!(all, projected);
        assert_ne!(projected, with_body);
        assert_eq!(
            projected,
            records(json!({"op":"records","select":["origin","attributes.a.b"],"cursor":"c"}))
        );
        // Exact `sum_exact` plans keep integers beyond 2^53 distinct.
        let plan = |n: u64| {
            hash(&json!({"v":1,"operation":{"op":"plan","plan":{"version":1,
                "fields":{"n":{"attr":"attributes.a.b","type":"int"}},
                "threshold":n,
                "reduce":{"total":{"op":"sum","expr":"n"}}}},"range":range}))
        };
        assert_ne!(plan(9_007_199_254_740_992), plan(9_007_199_254_740_993));
        let exact = json!([{"count":1,"failures":0,"samples":1,"sum":9.007_199_254_740_992e15,"sum_exact":"9007199254740993"}]);
        assert_eq!(
            run(vela_merge_aggregates, exact.to_string().as_bytes())["sum_exact"],
            "9007199254740993"
        );
        // Retired operations and fields fail validation closed.
        for retired in [
            json!({"v":1,"operation":{"op":"assertions","mode":"lookup"},"range":range}),
            json!({"v":1,"operation":{"op":"compare","baseline":{},"candidate":{}},"range":range}),
            json!({"v":1,"operation":{"op":"status"},"range":range,"tenant_id":"t"}),
            json!({"v":1,"operation":{"op":"status"},"range":range,"snapshot":{}}),
            json!({"v":1,"operation":{"op":"status"},"range":range,"capture_snapshot":true}),
        ] {
            let out = run(vela_validate_query_v1, retired.to_string().as_bytes());
            assert!(out["error"].is_string(), "{retired} -> {out}");
            assert!(out.get("query_hash").is_none());
        }
    }
    #[test]
    fn adversarial_abi() {
        assert_eq!(vela_alloc(MAX + 1), 0);
        let ptr = vela_alloc(5);
        assert_eq!(vela_free(ptr, 6), 0);
        assert_eq!(vela_free(ptr, 5), 1);
        assert_eq!(vela_free(ptr, 5), 0);
        for bad in [ptr, 0, usize::MAX] {
            let out = vela_validate_query_v1(bad, usize::MAX);
            POOL.with_borrow(|p| {
                assert!(
                    std::str::from_utf8(&p.live[&out][4..])
                        .unwrap()
                        .contains("invalid_buffer")
                );
            });
        }
        assert!(run(vela_validate_query_v1, b"{")["error"].is_string());
        let mut h = vela_core::ExpHistogram::default();
        h.record(1.);
        h.scale = i32::MIN;
        let input = json!([{"count":1,"failures":0,"sum":1,"histogram":h}]);
        assert_eq!(
            run(vela_merge_aggregates, input.to_string().as_bytes())["error"],
            "invalid_aggregate"
        );
    }
}
