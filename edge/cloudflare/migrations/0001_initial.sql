-- Expand only. Never reset a sequence when deleting payloads.
CREATE TABLE IF NOT EXISTS schema_meta(schema_version INTEGER PRIMARY KEY);
INSERT OR IGNORE INTO schema_meta VALUES(1);
CREATE TABLE IF NOT EXISTS relay_lease_seq(id INTEGER PRIMARY KEY, generation TEXT NOT NULL, claim_id TEXT);
INSERT OR IGNORE INTO relay_lease_seq(id,generation) VALUES(1,'0');

-- Both pending and published uploads occupy one slot until retirement.
CREATE TABLE IF NOT EXISTS tenant_quotas(
 tenant_id TEXT PRIMARY KEY, bytes TEXT NOT NULL DEFAULT '0',
 slots TEXT NOT NULL DEFAULT '0', version TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS relay_pending_uploads(
 upload_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, node_id TEXT NOT NULL,
 batch_id TEXT NOT NULL, r2_key TEXT NOT NULL UNIQUE, encoded_bytes TEXT NOT NULL,
 payload_sha256 TEXT NOT NULL, created_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL,
 claim_id TEXT, claim_expires_ms INTEGER, envelope_version INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS pending_expiry ON relay_pending_uploads(envelope_version,expires_ms);
CREATE TABLE IF NOT EXISTS relay_batches(
 tenant_id TEXT NOT NULL, node_id TEXT NOT NULL, batch_id TEXT NOT NULL,
 upload_id TEXT NOT NULL UNIQUE, r2_key TEXT NOT NULL UNIQUE,
 payload_sha256 TEXT NOT NULL, envelope_version INTEGER NOT NULL,
 envelope_json TEXT NOT NULL, encoded_bytes TEXT NOT NULL,
 received_ms INTEGER NOT NULL, expires_ms INTEGER NOT NULL,
 lease_id TEXT, lease_expires_ms INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(tenant_id,node_id,batch_id)
);
CREATE INDEX IF NOT EXISTS batch_expiry ON relay_batches(envelope_version,expires_ms);
CREATE INDEX IF NOT EXISTS lease_lookup ON relay_batches(tenant_id,node_id,envelope_version,lease_expires_ms,received_ms);
CREATE TABLE IF NOT EXISTS relay_retire_queue(
 r2_key TEXT PRIMARY KEY, created_ms INTEGER NOT NULL, claim_id TEXT, claim_expires_ms INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS retire_expiry ON relay_retire_queue(claim_expires_ms);
CREATE TRIGGER IF NOT EXISTS retire_batch AFTER DELETE ON relay_batches BEGIN
 INSERT INTO relay_retire_queue(r2_key,created_ms) VALUES(OLD.r2_key,unixepoch()*1000);
END;
CREATE TRIGGER IF NOT EXISTS retire_pending AFTER DELETE ON relay_pending_uploads
 WHEN NOT EXISTS(SELECT 1 FROM relay_batches WHERE upload_id=OLD.upload_id) BEGIN
 INSERT OR IGNORE INTO relay_retire_queue(r2_key,created_ms) VALUES(OLD.r2_key,unixepoch()*1000);
END;

CREATE TABLE IF NOT EXISTS hub_receipts(
 tenant_id TEXT NOT NULL, node_id TEXT NOT NULL, batch_id TEXT NOT NULL,
 payload_sha256 TEXT NOT NULL, tier TEXT NOT NULL, signal TEXT NOT NULL,
 from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL, received_ms INTEGER NOT NULL,
 owner TEXT NOT NULL, PRIMARY KEY(tenant_id,node_id,batch_id)
);
CREATE TABLE IF NOT EXISTS hub_contributions(
 tenant_id TEXT NOT NULL, node_id TEXT NOT NULL, batch_id TEXT NOT NULL, bucket_5m INTEGER NOT NULL,
 tier TEXT NOT NULL, signal TEXT NOT NULL, from_ms INTEGER NOT NULL, to_ms INTEGER NOT NULL,
 resolution TEXT NOT NULL, payload_sha256 TEXT NOT NULL,
 contribution_json TEXT NOT NULL CHECK(length(CAST(contribution_json AS BLOB))<=262144),
 PRIMARY KEY(tenant_id,node_id,batch_id,bucket_5m)
);
CREATE INDEX IF NOT EXISTS contribution_lookup ON hub_contributions(tenant_id,node_id,bucket_5m);
CREATE TABLE IF NOT EXISTS cost_windows(
 window_start_ms INTEGER NOT NULL, window_end_ms INTEGER NOT NULL, lane TEXT NOT NULL,
 version TEXT NOT NULL, reserved TEXT NOT NULL DEFAULT '{}', worker_requests TEXT NOT NULL, r2_class_a_ops TEXT NOT NULL,
 r2_class_b_ops TEXT NOT NULL, r2_stored_bytes TEXT NOT NULL, d1_rows_read TEXT NOT NULL,
 d1_rows_written TEXT NOT NULL, do_requests TEXT NOT NULL, do_active_ms TEXT NOT NULL,
 l3_alert_bytes TEXT NOT NULL, PRIMARY KEY(window_start_ms,lane)
);
CREATE TABLE IF NOT EXISTS provider_reconciliations(
 provider TEXT NOT NULL, account_id TEXT NOT NULL, resource_id TEXT NOT NULL,
 window_start_ms INTEGER NOT NULL, window_end_ms INTEGER NOT NULL, snapshot_id TEXT NOT NULL,
 revision TEXT NOT NULL, complete INTEGER NOT NULL, counters TEXT NOT NULL, baseline TEXT NOT NULL,
 PRIMARY KEY(provider,account_id,resource_id,window_start_ms,window_end_ms,snapshot_id)
);
CREATE INDEX IF NOT EXISTS provider_latest ON provider_reconciliations(
 provider,account_id,resource_id,window_start_ms,window_end_ms,length(revision) DESC,revision DESC
);
CREATE INDEX IF NOT EXISTS provider_window ON provider_reconciliations(
 window_start_ms,length(revision) DESC,revision DESC
);
