//! One writer per directory. The listener serializes quota admission with commit.
use crate::services::{Config, Token};
use anyhow::Result;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};
use vela_core::batch::{
    Batch, BatchImportResponse, BatchTier, RelayAckRequest, RelayLeaseItem, safe_id,
};
use vela_fs::{durable, now_epoch_ms};
use vela_query::{
    import::{Commit, decode},
    l0::{self, ExpiryLedger},
};

/// `<tenant>~l0-<received_ms>-<receipt>.batch`: a Hub's raw pool is accounted
/// and expired from names alone.
fn raw_name(path: &Path) -> Option<(u64, &str)> {
    let (_, rest) = path.file_stem()?.to_str()?.split_once('~')?;
    let (received, receipt) = rest.strip_prefix(l0::FILE_TAG)?.split_once('-')?;
    Some((received.parse().ok()?, receipt))
}
#[derive(Default)]
struct Pool {
    own_batches: u64,
    own_bytes: u64,
    batches: u64,
    bytes: u64,
}
impl Pool {
    fn add(&mut self, own: bool, bytes: u64) {
        self.batches += 1;
        self.bytes += bytes;
        if own {
            self.own_batches += 1;
            self.own_bytes += bytes;
        }
    }
}

pub struct Store {
    dir: PathBuf,
    _owner: fs::File,
    cfg: Config,
    relay: bool,
    age: u64,
    raw_age: u64,
    /// Loaded with the first raw batch; `None` while untouched.
    ledger: Option<ExpiryLedger>,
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
            raw_age: crate::parse_duration_ms(&cfg.raw_l0_max_age).map_err(anyhow::Error::msg)?,
            ledger: None,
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
    fn ledger(&mut self) -> Result<&mut ExpiryLedger> {
        if self.ledger.is_none() {
            self.ledger = Some(ExpiryLedger::load(&self.dir)?);
        }
        Ok(self.ledger.as_mut().expect("loaded above"))
    }
    /// Drop raw Hub batches past their age. The ledger is durable before the
    /// first unlink, so a crash leaves an explained batch, never a silent hole.
    pub fn expire(&mut self) -> Result<()> {
        if self.relay {
            return Ok(());
        }
        let now = now_epoch_ms();
        let mut due = vec![];
        for entry in fs::read_dir(&self.dir)? {
            let p = entry?.path();
            if p.extension().is_some_and(|v| v == "batch")
                && raw_name(&p).is_some_and(|(at, _)| now.saturating_sub(at) >= self.raw_age)
            {
                due.push(p);
            }
        }
        if due.is_empty() {
            return Ok(());
        }
        due.sort();
        let mut next = self.ledger()?.clone();
        for p in &due {
            let c: Commit = serde_json::from_slice(&fs::read(p)?)?;
            next.expire(&c.receipt.tenant_id, &c.batch.envelope, c.received_ms);
        }
        next.save(&self.dir)?;
        self.ledger = Some(next);
        for p in &due {
            durable::remove(p)?;
        }
        Ok(())
    }
    pub fn request(&mut self, path: &str, scope: &Token, body: &[u8]) -> Result<(u16, Value)> {
        if path == "/v1/capabilities" {
            return Ok((
                200,
                json!({"proto":[1],"features":if self.relay || self.cfg.allow_raw_l0 != Some(true) {
                    vec!["source_range_v1"]
                } else {
                    vec!["source_range_v1", "raw_l0_import_v1"]
                }}),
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
            self.dir
                .join(format!("{tenant}~{}.batch", l0::receipt_id(node, id)))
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
        // An expiry failure leaves ordinary tiers working; raw imports report it.
        let expiry = self.expire();
        let exclude_raw = drain
            && serde_json::from_slice::<Value>(body)
                .ok()
                .and_then(|v| v.get("exclude_raw").and_then(Value::as_bool))
                .unwrap_or(false);
        let mut ordinary = Pool::default();
        let mut raw_pool = Pool::default();
        let mut raw_files = vec![];
        let mut lease_candidate: Option<(u8, PathBuf, Commit, u64)> = None;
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
            let mut raw = !self.relay && raw_name(&p).is_some();
            if self.relay {
                let c: Commit = serde_json::from_slice(&fs::read(&p)?)?;
                let is_raw_tier = c.batch.envelope.tier == BatchTier::RawRelay;
                raw = is_raw_tier && self.cfg.isolates_raw_l0();
                let age = if raw { self.raw_age } else { self.age };
                if now.saturating_sub(c.received_ms) >= age {
                    durable::remove(&p)?;
                    continue;
                }
                if drain
                    && own
                    && permitted(&c.receipt.node_id)
                    && c.lease.is_none_or(|(_, end)| end <= now)
                    && (!exclude_raw || !is_raw_tier)
                {
                    let prio = match c.batch.envelope.tier {
                        BatchTier::L3Alert => 0,
                        BatchTier::L2Episode => 1,
                        BatchTier::L1Summary => 2,
                        BatchTier::RawRelay => 3,
                    };
                    if lease_candidate
                        .as_ref()
                        .is_none_or(|(best, ..)| prio < *best)
                    {
                        lease_candidate = Some((prio, p.clone(), c, age));
                    }
                    continue;
                }
            }
            if raw {
                raw_pool.add(own, len);
                if own {
                    raw_files.push(p);
                }
            } else {
                ordinary.add(own, len);
            }
        }
        if drain {
            if let Some((_, p, mut c, age)) = lease_candidate {
                let lease_id = self.lease_id()?;
                let lease_expires_ms = now
                    .saturating_add(self.cfg.lease_ttl_ms)
                    .min(c.received_ms.saturating_add(age));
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
            return Ok((200, Value::Null));
        }
        let Ok(batch) = serde_json::from_slice::<Batch>(body) else {
            return Ok((400, Value::Null));
        };
        let e = &batch.envelope;
        let raw = e.tier == BatchTier::RawRelay;
        let admitted = if self.relay {
            self.cfg.allow_raw_l0 != Some(false) && scope.allow_raw_l0 != Some(false)
        } else {
            self.cfg.allow_raw_l0 == Some(true) && scope.allow_raw_l0 == Some(true)
        };
        if !permitted(&e.node_id) || (raw && !admitted) {
            return Ok((403, Value::Null));
        }
        let import_raw = raw && !self.relay;
        if if import_raw {
            l0::records(&batch).is_err()
        } else {
            decode(&batch).is_err()
        } {
            return Ok((422, Value::Null));
        }
        let mut receipt = BatchImportResponse {
            accepted: true,
            deduplicated: false,
            batch_id: e.batch_id.clone(),
            payload_sha256: e.payload_sha256.clone(),
            node_id: e.node_id.clone(),
            tenant_id: tenant.clone(),
        };
        let id = l0::receipt_id(&e.node_id, &e.batch_id);
        let p = if import_raw {
            if expiry.is_err() {
                return Ok((503, Value::Null));
            }
            let Ok(ledger) = self.ledger() else {
                return Ok((503, Value::Null));
            };
            let known = raw_files
                .into_iter()
                .find(|p| raw_name(p).is_some_and(|(_, r)| r == id));
            if known.is_none() && ledger.expired(tenant, e) {
                // Its data is gone: acknowledge the retry and keep the gap.
                let mut next = ledger.clone();
                next.lose(tenant, e);
                if next != *ledger {
                    next.save(&self.dir)?;
                    self.ledger = Some(next);
                }
                receipt.deduplicated = true;
                return Ok((200, json!(receipt)));
            }
            known.unwrap_or_else(|| {
                self.dir
                    .join(format!("{tenant}~{}{now:013}-{id}.batch", l0::FILE_TAG))
            })
        } else {
            self.dir.join(format!("{tenant}~{id}.batch"))
        };
        if p.try_exists()? {
            let mut old: Commit = serde_json::from_slice(&fs::read(&p)?)?;
            if old.receipt.payload_sha256 != e.payload_sha256 {
                return conflict;
            }
            durable::sync(&p)?;
            old.receipt.deduplicated = true;
            return Ok((200, json!(old.receipt)));
        }
        let c = Commit {
            receipt,
            partition: e.partition(),
            batch,
            received_ms: now,
            lease: None,
        };
        let data = serde_json::to_vec(&c)?;
        let size = data.len() as u64 + if self.relay { 48 } else { 0 };
        let full = if import_raw || (raw && self.cfg.isolates_raw_l0()) {
            raw_pool.own_batches >= self.cfg.raw_l0_tenant_max_batches
                || raw_pool.batches >= self.cfg.raw_l0_max_batches
                || raw_pool.own_bytes + size > self.cfg.raw_l0_tenant_max_bytes
                || raw_pool.bytes + size > self.cfg.raw_l0_max_bytes
        } else {
            ordinary.own_batches >= self.cfg.tenant_max_batches
                || ordinary.own_bytes + size > self.cfg.tenant_max_bytes
                || ordinary.bytes + size > self.cfg.max_bytes
        };
        if full {
            return Ok((429, Value::Null));
        }
        durable::save(&p, &data)?;
        Ok((200, json!(c.receipt)))
    }
}
