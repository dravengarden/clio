# clio-sdk

Zero-dependency Python SDK for [Clio](https://dravengarden.github.io/clio/):
`record-v2` and `event-v1` contracts and validators, secret redaction,
episode storm budgets, HTTP and Unix-socket event transports, and a
best-effort ingest client that feeds records to `clio ingest`.

```python
from clio_sdk import IngestClient, new_record, service_definition

client = IngestClient(stream="/var/lib/myapp/logs")
api = service_definition("api", {"host.name": "node-1"})
client.log(api, new_record("error", "upstream timeout", {"http.route": "/v1"}))
client.close()
```

The CLI (`clio`, ≥ 0.2.0) must be on `PATH`; install it with
`pip install clio-logs`, `cargo install clio-cli`, or `npm i -g @dravengarden/clio`.
