//! Optional assertion owner, independent write listener and bounded mapping worker.
use crate::ClioConfig;
use anyhow::{Result, ensure};
use clio_core::{Definition, LogRecord, assertion::Source, batch::safe_id};
use clio_fs::assertions::{Limits, Owner};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
    mpsc::{SyncSender, sync_channel},
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub max_age: Option<String>,
    pub max_bytes: Option<String>,
    pub profile: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bridge {
    pub otlp_mappings: Vec<Mapping>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mapping {
    pub tenant_id: String,
    pub allowed_lineages: Vec<String>,
    pub event_name: String,
    pub service: Option<String>,
    #[serde(default)]
    pub prefix: String,
}
pub type Shared = Arc<Mutex<Owner>>;
pub fn limits(c: &ClioConfig) -> Result<Limits> {
    let mut limits = Limits::default();
    if let Some(cfg) = &c.assertions {
        limits.max_bytes = match cfg.profile.as_deref().unwrap_or("standard") {
            "tiny" => 32 << 20,
            "standard" => 512 << 20,
            "generous" => 4 << 30,
            _ => anyhow::bail!("invalid assertion profile"),
        };
        if let Some(s) = &cfg.max_bytes {
            limits.max_bytes = crate::parse_byte_size(s).map_err(anyhow::Error::msg)?;
        }
        if let Some(s) = &cfg.max_age {
            limits.max_age_ns = if s == "0" {
                0
            } else {
                crate::parse_duration_ms(s)
                    .map_err(anyhow::Error::msg)?
                    .checked_mul(1_000_000)
                    .ok_or_else(|| anyhow::anyhow!("age overflow"))?
            };
        }
        ensure!(limits.max_bytes > 0, "invalid assertion budget");
    }
    for m in mappings(c) {
        ensure!(
            safe_id(&m.tenant_id)
                && !m.event_name.is_empty()
                && !m.allowed_lineages.is_empty()
                && m.allowed_lineages.iter().all(|s| safe_id(s)),
            "invalid assertion mapping"
        );
    }
    Ok(limits)
}
fn mappings(c: &ClioConfig) -> &[Mapping] {
    c.signals
        .assertions
        .as_ref()
        .map_or(&[], |b| &b.otlp_mappings)
}
pub fn open(c: &ClioConfig) -> Result<Option<Shared>> {
    if c.assertions_api.is_none() && mappings(c).is_empty() && c.assertions.is_none() {
        return Ok(None);
    }
    Ok(Some(Arc::new(Mutex::new(Owner::open(
        &c.storage.data_dir,
        limits(c)?,
    )?))))
}
pub struct Queue {
    rules: Vec<Mapping>,
    sender: Option<SyncSender<(usize, Value)>>,
    worker: Option<std::thread::JoinHandle<()>>,
    lost: Arc<AtomicU64>,
}
impl Drop for Queue {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
impl Queue {
    #[must_use]
    pub fn start(c: &ClioConfig, owner: Option<Shared>) -> Option<Arc<Self>> {
        let rules = mappings(c).to_vec();
        if rules.is_empty() {
            return None;
        }
        let owner = owner?;
        let (sender, rx) = sync_channel::<(usize, Value)>(256);
        let lost = Arc::new(AtomicU64::default());
        let worker_rules = rules.clone();
        let worker_lost = lost.clone();
        let worker = std::thread::spawn(move || {
            let rules = worker_rules;
            let lost = worker_lost;
            while let Ok((i, v)) = rx.recv() {
                let Ok(mut store) = owner.lock() else { break };
                if store
                    .put(&rules[i].tenant_id, Source::OtlpMapping, vec![v])
                    .is_err()
                {
                    lost.fetch_add(1, Ordering::Relaxed);
                }
                let n = lost.swap(0, Ordering::Relaxed);
                if n > 0 && store.loss("otlp_mapping_queue_loss", n).is_err() {
                    lost.fetch_add(n, Ordering::Relaxed);
                }
            }
        });
        Some(Arc::new(Self {
            rules,
            sender: Some(sender),
            lost,
            worker: Some(worker),
        }))
    }
    pub fn send(&self, d: &Definition, r: &LogRecord) {
        for (i, m) in self.rules.iter().enumerate() {
            if r.event_name.as_ref() != Some(&m.event_name)
                || m.service
                    .as_deref()
                    .is_some_and(|s| Some(s) != d.service_name())
            {
                continue;
            }
            let get = |k: &str| {
                r.attributes
                    .get(&format!("{}{k}", m.prefix))
                    .cloned()
                    .unwrap_or_default()
            };
            let lineage = get("lineage_id");
            if !m.allowed_lineages.iter().any(|l| lineage == *l) || !get("assertion_id").is_string()
            {
                continue;
            }
            let op = match get("op").as_str() {
                Some("set") => {
                    json!({"type":"set","value":get("value"),"rationale":get("rationale")})
                }
                Some("retract") => json!({"type":"retract","reason":get("reason")}),
                _ => continue,
            };
            let v = json!({"target":get("target"),"key":get("key"),"lineage_id":lineage,"revision":get("revision"),"assertion_id":get("assertion_id"),"op":op});
            if self.sender.as_ref().unwrap().try_send((i, v)).is_err() {
                self.lost.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
pub fn request(
    owner: &Shared,
    path: &str,
    scope: &crate::services::Token,
    b: &[u8],
) -> Result<Value, u16> {
    let t = if scope.tenant_id.is_empty() {
        "default"
    } else {
        &scope.tenant_id
    };
    let mut store = owner.lock().map_err(|_| 500u16)?;
    if path == "/v1/assertions" {
        let value: Value = serde_json::from_slice(b).map_err(|_| 400u16)?;
        let items = match value {
            Value::Array(a) => a,
            v => vec![v],
        };
        if items.is_empty() || items.len() > 256 {
            return Err(400);
        }
        return Ok(json!({"items":store.put(t,Source::Api,items).map_err(|_|500u16)?}));
    }
    if scope.role.as_deref() != Some("assertion_admin") {
        return Err(403);
    }
    if path == "/v1/assertions/pins" {
        let v: Value = serde_json::from_slice(b).map_err(|_| 400u16)?;
        let field = |k: &str| v[k].as_str().ok_or(400u16);
        store
            .pin(
                t,
                field("pin_id")?,
                Some((
                    serde_json::from_value(v["target"].clone()).map_err(|_| 400u16)?,
                    field("key")?.into(),
                    field("lineage_id")?.into(),
                )),
            )
            .map_err(|_| 400u16)?;
    } else if let Some(id) = path.strip_prefix("/v1/assertions/pins/") {
        store.pin(t, id, None).map_err(|_| 400u16)?;
    } else {
        return Err(404);
    }
    Ok(json!({"ok":true}))
}
