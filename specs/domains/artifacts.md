---
type: living
status: current
description: Specify isolated opaque payloads, tree manifests, retention and bounded inspection.
---

# Artifact storage and inspection

[Artifact v1](../../contracts/artifact-v1.json) separates immutable payloads from
ordinary telemetry. Scrub sensitive data before uploading. Keep the domain key
with the store when backing up or restoring. Use a durable ref with expiry
covering retention for telemetry and remote assertions. Commit local assertions
before the upload lease expires, extending the lease by uploading again if needed.
