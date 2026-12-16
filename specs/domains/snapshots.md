---
type: living
status: current
description: Specify reproducible read frontiers, bounded stream pins and conflict-honest assertion joins.
---

# Snapshots, stream pins and assertion joins

A frontier names what a query read. It holds no data and protects none. Add a stream pin when the data must outlive ordinary retention. `query_hash` covers the frontier's content and excludes its derived `snapshot_id` and `semantic_hash`, so a leaf cursor survives a coordinator.
