//! One writer per directory. The listener serializes quota admission with commit.
use crate::services::{Config, Token};
use anyhow::Result;
use clio_core::batch::{
    Batch, BatchImportResponse, BatchTier, RelayAckRequest, RelayLeaseItem, safe_id,
};
use clio_fs::{durable, now_epoch_ms};
use clio_query::import::{Commit, decode};
use serde_json::{Value, json};
use std::{fs, path::PathBuf};

pub struct Store {
    dir: PathBuf,
    _owner: fs::File,
    cfg: Config,
    relay: bool,
    age: u64,
}
impl Store {
    pub fn open(cfg: &Config, relay: bool) -> Result<Self> {
        let dir = cfg.data_dir.clone().unwrap();
        let owner = durable::owner(&dir)?;
        for entry in fs::read_dir(&dir)? {
            let p = entry?.path();
            if p.extension().is_some_and(|v| v == "tmp") {
                durable::remove(&p)?;
            }
        }
        Ok(Self {
            dir,
            _owner: owner,
            cfg: cfg.clone(),
            relay,
            age: crate::parse_duration_ms(&cfg.max_age).map_err(anyhow::Error::msg)?,
        })
    }
    fn lease_id(&self) -> Result<u64> {
        let p = self.dir.join("lease.seq");
        let prev = if p.try_exists()? {
            fs::read_to_string(&p)?.parse::<u64>()?
        } else {
            0
        };
        let id = prev
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("lease sequence exhausted"))?;
        durable::save(&p, id.to_string().as_bytes())?;
        Ok(id)
    }
    pub fn request(&self, path: &str, scope: &Token, body: &[u8]) -> Result<(u16, Value)> {
        if path == "/v1/capabilities" {
            return Ok((
                200,
                json!({"proto":[1],"features":if self.relay{vec![]}else{vec!["source_range_v1"]}}),
            ));
        }
        let drain = match (self.relay, path) {
            (true, "/v1/relay/lease" | "/v1/relay/ack") => true,
            (true, "/v1/relay/push") | (false, "/v1/import/batch") => false,
            _ => return Ok((404, Value::Null)),
        };
        if drain != (scope.role.as_deref() == Some("drainer")) {
            return Ok((403, Value::Null));
        }
        let tenant = &scope.tenant_id;
        let permitted = |node: &String| {
            scope
                .authorized_node_ids
                .as_ref()
                .is_some_and(|v| v.contains(node))
        };
        let file = |node: &str, id: &str| {
            self.dir.join(format!(
                "{tenant}~{}.batch",
                clio_core::batch::digest(format!("{node}~{id}").as_bytes())
            ))
        };
        let now = now_epoch_ms();
        let conflict = Ok((409, Value::Null));
        if path == "/v1/relay/ack" {
            let Ok(a) = serde_json::from_slice::<RelayAckRequest>(body) else {
                return Ok((400, Value::Null));
            };
            if !permitted(&a.node_id) || !safe_id(&a.batch_id) {
                return conflict;
            }
            let p = file(&a.node_id, &a.batch_id);
            if !p.try_exists()? {
                return conflict;
            }
            let c: Commit = serde_json::from_slice(&fs::read(&p)?)?;
            if c.receipt.tenant_id != *tenant
                || c.receipt.batch_id != a.batch_id
                || c.receipt.node_id != a.node_id
                || c.receipt.payload_sha256 != a.payload_sha256
                || !c
                    .lease
                    .is_some_and(|(id, end)| id == a.lease_id && end > now)
            {
                return conflict;
            }
            durable::remove(&p)?;
            return Ok((200, json!({"accepted":true})));
        }
        let mut count = 0;
        let mut bytes = 0;
        let mut total = 0;
        let mut files = fs::read_dir(&self.dir)?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()?;
        files.sort();
        for p in files {
            if p.extension().is_none_or(|v| v != "batch") {
                continue;
            }
            let len = p.metadata()?.len();
            let own = p
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(&format!("{tenant}~"));
            if self.relay {
                let mut c: Commit = serde_json::from_slice(&fs::read(&p)?)?;
                if now.saturating_sub(c.received_ms) >= self.age {
                    durable::remove(&p)?;
                    continue;
                }
                if drain
                    && own
                    && permitted(&c.receipt.node_id)
                    && c.lease.is_none_or(|(_, end)| end <= now)
                {
                    let lease_id = self.lease_id()?;
                    let lease_expires_ms = now
                        .saturating_add(self.cfg.lease_ttl_ms)
                        .min(c.received_ms.saturating_add(self.age));
                    c.lease = Some((lease_id, lease_expires_ms));
                    durable::save(&p, &serde_json::to_vec(&c)?)?;
                    return Ok((
                        200,
                        json!(RelayLeaseItem {
                            batch_id: c.receipt.batch_id,
                            node_id: c.receipt.node_id,
                            lease_id,
                            lease_expires_ms,
                            payload_sha256: c.receipt.payload_sha256,
                            envelope: c.batch.envelope,
                            payload_b64: c.batch.payload_b64
                        }),
                    ));
                }
            }
            total += len;
            if own {
                bytes += len;
                count += 1;
            }
        }
        if drain {
            return Ok((200, Value::Null));
        }
        let Ok(batch) = serde_json::from_slice::<Batch>(body) else {
            return Ok((400, Value::Null));
        };
        let e = &batch.envelope;
        if !permitted(&e.node_id) || (!self.relay && e.tier == BatchTier::RawRelay) {
            return Ok((403, Value::Null));
        }
        if decode(&batch).is_err() {
            return Ok((422, Value::Null));
        }
        let p = file(&e.node_id, &e.batch_id);
        if p.try_exists()? {
            let mut old: Commit = serde_json::from_slice(&fs::read(&p)?)?;
            if old.receipt.payload_sha256 != e.payload_sha256 {
                return conflict;
            }
            durable::sync(&p)?;
            old.receipt.deduplicated = true;
            return Ok((200, json!(old.receipt)));
        }
        let receipt = BatchImportResponse {
            accepted: true,
            deduplicated: false,
            batch_id: e.batch_id.clone(),
            payload_sha256: e.payload_sha256.clone(),
            node_id: e.node_id.clone(),
            tenant_id: tenant.clone(),
        };
        let c = Commit {
            receipt,
            partition: e.partition(),
            batch,
            received_ms: now,
            lease: None,
        };
        let data = serde_json::to_vec(&c)?;
        let size = data.len() as u64 + if self.relay { 48 } else { 0 };
        if count >= self.cfg.tenant_max_batches
            || bytes + size > self.cfg.tenant_max_bytes
            || total + size > self.cfg.max_bytes
        {
            return Ok((429, Value::Null));
        }
        durable::save(&p, &data)?;
        Ok((200, json!(c.receipt)))
    }
}
