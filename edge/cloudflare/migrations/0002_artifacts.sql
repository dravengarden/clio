CREATE TABLE artifact_domains(domain TEXT PRIMARY KEY, domain_key_fingerprint TEXT NOT NULL);
CREATE TABLE artifact_domain_quotas(
 domain TEXT PRIMARY KEY, version INTEGER NOT NULL DEFAULT 0,
 stored_bytes INTEGER NOT NULL DEFAULT 0 CHECK(stored_bytes>=0),
 object_count INTEGER NOT NULL DEFAULT 0 CHECK(object_count>=0)
);
CREATE TABLE artifact_pending_uploads(
 domain TEXT NOT NULL, upload_id TEXT PRIMARY KEY, byte_len INTEGER NOT NULL,
 expires_ms INTEGER NOT NULL
);
CREATE INDEX artifact_expiry ON artifact_pending_uploads(expires_ms);
CREATE TABLE artifact_objects(
 domain TEXT NOT NULL, artifact_id TEXT NOT NULL, upload_id TEXT UNIQUE NOT NULL,
 byte_len INTEGER NOT NULL, media_type TEXT NOT NULL, deny_tag TEXT NOT NULL,
 kind TEXT NOT NULL, PRIMARY KEY(domain,artifact_id)
);
CREATE TABLE artifact_manifests(
 domain TEXT NOT NULL, artifact_id TEXT NOT NULL, resolved_entries INTEGER NOT NULL,
 subtree_depth INTEGER NOT NULL, base_chain_len INTEGER NOT NULL,
 PRIMARY KEY(domain,artifact_id)
);
CREATE TABLE artifact_refs(
 domain TEXT NOT NULL, ref_id TEXT NOT NULL, artifact_id TEXT NOT NULL,
 expires_ms INTEGER NOT NULL, PRIMARY KEY(domain,ref_id)
);
CREATE TABLE artifact_tombstones(
 domain TEXT NOT NULL, artifact_id TEXT NOT NULL, deny_tag TEXT NOT NULL,
 PRIMARY KEY(domain,artifact_id), UNIQUE(domain,deny_tag)
);
CREATE TABLE artifact_retire_queue(domain TEXT NOT NULL, upload_id TEXT PRIMARY KEY, byte_len INTEGER NOT NULL);
