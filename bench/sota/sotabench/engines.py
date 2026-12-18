"""Per-system adapters: start, ingest, settle/merge, size and the query suite."""

from __future__ import annotations

import datetime as dt
import json
import os
import resource
import subprocess
import urllib.error
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import systems
from .systems import Limits, Server, dir_bytes, free_port, request, wait_http

OTLP_HEADERS = {"Content-Type": "application/x-protobuf"}
SIGNAL = {"struct": "logs", "loghub": "logs", "traces": "traces", "metrics": "metrics"}


def rfc3339(ns: int) -> str:
    sec, frac = divmod(ns, 10**9)
    return dt.datetime.fromtimestamp(sec, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{frac:09d}Z"


def _internal(port: int, path: str) -> None:
    """VictoriaMetrics-family maintenance endpoints (POST in newer releases)."""
    try:
        request("POST", f"http://127.0.0.1:{port}{path}")
    except urllib.error.HTTPError as e:
        if e.code != 405:
            raise
        request("GET", f"http://127.0.0.1:{port}{path}")


def _sorted_topk(groups: dict, k: int) -> list:
    items = sorted(groups.items(), key=lambda kv: (-kv[1], kv[0]))
    return [[list(key), n] for key, n in items[:k]]


class Engine:
    name = "?"
    kinds: set = set()
    fmt = "otlp"
    server: Server | None = None

    def __init__(self, bin_dir: dict, limits: Limits):
        self.bins = bin_dir
        self.limits = limits
        self.notes: list[str] = []
        self.extra_cpu_s = 0.0

    # lifecycle -------------------------------------------------------------
    def start(self, workdir: Path, kind: str) -> None:
        raise NotImplementedError

    def ingest(self, kind: str, shards: list[str]) -> systems.LoadResult:
        raise NotImplementedError

    def merge(self) -> None:
        """Force compaction where the system supports it."""

    def finish(self) -> None:
        """Stop the server (and run any offline compaction)."""
        if self.server:
            self.server.stop()

    def stored(self) -> dict:
        raise NotImplementedError

    def cpu_seconds(self) -> float:
        return self.server.cpu_seconds() + self.extra_cpu_s

    def version(self) -> str:
        raise NotImplementedError


# ---------------------------------------------------------------------------
class Vela(Engine):
    name = "vela"
    kinds = {"struct", "loghub", "traces", "metrics"}

    def start(self, workdir, kind):
        self.workdir = workdir
        self.kind = kind
        self.data = workdir / "data"
        self.port = free_port()
        cfg = workdir / "vela.toml"
        cfg.write_text(f"""machine = "bench"
[server]
http_listen = "127.0.0.1:{self.port}"
max_request_bytes = "64 MiB"
[storage]
data_dir = "{self.data}"
global_max_bytes = "200 GiB"
max_streams = 1024
[signals.logs]
enabled = true
max_age = "30d"
max_bytes_per_stream = "50 GiB"
[signals.metrics]
enabled = true
max_age = "30d"
max_bytes = "50 GiB"
[signals.traces]
mode = "full"
max_age = "30d"
max_bytes_per_stream = "50 GiB"
""")
        self.server = Server("vela", [self.bins["vela"], "serve", "--config", str(cfg)], workdir, self.limits)
        wait_http(self.server, f"http://127.0.0.1:{self.port}/healthz")

    def ingest(self, kind, shards):
        return systems.load_shards(self.port, f"/v1/{SIGNAL[kind]}", shards, OTLP_HEADERS)

    def finish(self):
        self.server.stop()
        self.bytes_before_maintain = dir_bytes(self.data)
        # Seal what is still in raw active files, as `vela maintain` would on
        # an idle store. Its CPU time is added to the ingest cost.
        for sig in ("logs", "traces"):
            root = self.data / sig
            if not root.is_dir():
                continue
            for stream in sorted(root.iterdir()):
                if stream.is_dir():
                    self._run_counted([self.bins["vela"], "maintain", "--dir", str(stream), "--force-rotate"])

    def _run_counted(self, argv):
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        out = subprocess.run(["taskset", "-c", self.limits.cpus] + argv, capture_output=True, text=True)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        self.extra_cpu_s += (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
        if out.returncode != 0:
            self.notes.append(f"{' '.join(argv[1:3])}: exit {out.returncode}: {out.stderr.strip()[:300]}")

    def cpu_seconds(self):
        return self.server.cpu_seconds() + self.extra_cpu_s

    def stored(self):
        parts = {}
        for child in self.data.iterdir():
            parts[child.name] = dir_bytes(child)
        raw = 0
        for root, _d, files in os.walk(self.data):
            raw += sum(os.lstat(os.path.join(root, f)).st_size for f in files if f.startswith("active-"))
        return {"bytes": dir_bytes(self.data), "parts": parts, "raw_active_bytes": raw,
                "bytes_before_maintain": self.bytes_before_maintain}

    def version(self):
        return systems.version([self.bins["vela"], "--version"])

    # queries -----------------------------------------------------------------
    def _cli(self, argv, threads: int | None = None) -> dict:
        out = subprocess.run(["taskset", "-c", self.limits.cpus, self.bins["vela"]] + argv
                             + ["--profile", "performance", "--max-threads", str(threads or self.limits.cores)],
                             capture_output=True, text=True)
        if out.returncode not in (0, 3):
            raise RuntimeError(f"vela {argv[0]} exit {out.returncode}: {out.stdout.strip()[:300]} "
                               f"{out.stderr.strip()[:200]}")
        doc = json.loads(out.stdout)
        cov = doc.get("coverage")
        if cov and cov != "complete":
            self.last_note = f"coverage={cov} reasons={doc.get('reasons')}"
        return doc

    def log_query(self, q, ctx):
        self.last_note = None
        if "trace_id" in q:
            doc = self._cli(["trace", q["trace_id"], "--data-dir", str(self.data), "--json"])
            spans = doc.get("spans", 0)
            return spans if isinstance(spans, int) else len(spans)
        fields, select = {}, []
        argv = ["plan", "run", "--json"]
        if "window" in q:
            a = (ctx["base"] + q["window"]["from"]) // 10**6
            b = (ctx["base"] + q["window"]["to"]) // 10**6 - 1
            argv += ["--from", str(a), "--to", str(b)]
        if "service" in q and "service" not in q.get("group", []):
            argv += ["--service", q["service"]]
        if "min_level" in q:
            argv += ["--level", q["min_level"]]
        if "attr" in q:
            fields["a"] = {"attr": f"attributes.{q['attr']}", "type": "int" if q.get("int") else "string",
                           "missing": "exclude"}
            select.append(f"a == {json.dumps(q['value'])}")
        if "phrase" in q:
            argv += ["--contains", q["phrase"]]
            fields["m"] = {"attr": "msg", "type": "string"}
            select.append(f"m.contains({json.dumps(q['phrase'])})")
        group = []
        for i, g in enumerate(q.get("group", [])):
            name = f"g{i}"
            if g == "service":
                fields[name] = {"attr": "service", "type": "string"}
            elif g == "body":
                fields[name] = {"attr": "msg", "type": "string"}
            else:
                fields[name] = {"attr": f"attributes.{g.split(':', 1)[1]}", "type": "int" if q.get("int") else "string",
                                "missing": "exclude"}
            group.append(name)
        plan = {"version": 1, "fields": fields, "reduce": {"n": {"op": "count"}}}
        if select:
            plan["select"] = " && ".join(select)
        if group:
            plan["group_by"] = group
            plan["max_groups"] = 4096
        pf = self.workdir / "plan.json"
        pf.write_text(json.dumps(plan))
        argv += ["--file", str(pf)]
        if self.kind == "traces":
            # `plan run --data-dir` discovers log streams only, and a log_fs
            # source over traces/ hits the source-chain scan cap, so run the
            # plan on every trace stream directory concurrently and merge.
            streams = [d for d in sorted((self.data / "traces").iterdir()) if d.is_dir()
                       and ("service" not in q or "service" in q.get("group", []) or d.name == q["service"])]
            with ThreadPoolExecutor(self.limits.cores) as ex:
                docs = list(ex.map(lambda d: self._cli(argv + ["--dir", str(d)], threads=1), streams))
        else:
            docs = [self._cli(argv + ["--data-dir", str(self.data)])]
        results = [r for doc in docs for r in doc.get("results", [])]
        if q["shape"] == "count":
            return sum(r["values"]["n"]["value"] for r in results)
        groups: dict = {}
        for r in results:
            if r.get("overflow"):
                self.last_note = "group overflow"
                continue
            key = tuple(str(k) for k in r["key"])
            groups[key] = groups.get(key, 0) + r["values"]["n"]["value"]
        return _sorted_topk(groups, q["k"])

    def metric_query(self, q, ctx):
        self.last_note = None
        expr = q["expr"].replace("{INSTANCE}", '{"resource.service.instance.id"="%s"}' % q.get("instance", ""))
        if q["kind"] == "instant":
            at = (ctx["base"] + q["at_s"] * 10**9) // 10**6
            argv = ["--from", str(at), "--to", str(at)]
        else:
            argv = ["--from", str((ctx["base"] + q["from_s"] * 10**9) // 10**6),
                    "--to", str((ctx["base"] + q["to_s"] * 10**9) // 10**6), "--step", f"{q['step_s']}s"]
        doc = self._cli(["metrics", "query", "--dir", str(self.data), "--expr", expr, "--json"] + argv)
        acc, n = {}, {}
        for step in doc.get("steps", []):
            for row in step.get("rows", []):
                lab = row["labels"].get(q["by"], "") if q["by"] else ""
                for s in row.get("samples", []):
                    acc[lab] = acc.get(lab, 0.0) + s["value"]
                    n[lab] = n.get(lab, 0) + 1
        steps = max(1, len(doc.get("steps", [])))
        return {k: v / steps for k, v in acc.items()}


# ---------------------------------------------------------------------------
class VictoriaLogs(Engine):
    name = "victorialogs"
    kinds = {"struct", "loghub"}
    binary = "victoria-logs"
    insert_path = "/insert/opentelemetry/v1/logs"

    def start(self, workdir, kind):
        self.data = workdir / "data"
        self.port = free_port()
        self.server = Server(self.name, [self.bins[self.binary], f"-storageDataPath={self.data}",
                                         f"-httpListenAddr=127.0.0.1:{self.port}", "-retentionPeriod=30d",
                                         "-loggerLevel=WARN"], workdir, self.limits,
                             env={"GOMAXPROCS": str(self.limits.cores)})
        wait_http(self.server, f"http://127.0.0.1:{self.port}/health")

    def ingest(self, kind, shards):
        return systems.load_shards(self.port, self.insert_path, shards, OTLP_HEADERS)

    def merge(self):
        _internal(self.port, "/internal/force_flush")
        _internal(self.port, "/internal/force_merge")

    def stored(self):
        return {"bytes": dir_bytes(self.data)}

    def version(self):
        return systems.version([self.bins[self.binary], "-version"])

    def logsql(self, query: str):
        body = systems.post_form(f"http://127.0.0.1:{self.port}/select/logsql/query", {"query": query})
        return [json.loads(line) for line in body.decode().splitlines() if line.strip()]

    # field names of the stored records
    svc = "service.name"

    def _filters(self, q, ctx):
        f = []
        if "window" in q:
            f.append(f"_time:[{rfc3339(ctx['base'] + q['window']['from'])}, {rfc3339(ctx['base'] + q['window']['to'])})")
        else:
            f.append("*")
        if "service" in q and "service" not in q.get("group", []):
            f.append(f'{{"{self.svc}"="{q["service"]}"}}')
        if "min_level" in q:
            f.append(self.sev_filter())
        if "attr" in q:
            f.append(f'{json.dumps(self.attr_field(q["attr"]))}:={json.dumps(str(q["value"]))}')
        if "phrase" in q:
            f.append(json.dumps(q["phrase"]))
        if "trace_id" in q:
            f.append(f'{self.trace_field}:={json.dumps(q["trace_id"])}')
        return " ".join(f)

    trace_field = "trace_id"

    def sev_filter(self):
        return "severity_number:>=17"

    def attr_field(self, name):
        return name

    def log_query(self, q, ctx):
        self.last_note = None
        base = self._filters(q, ctx)
        if q["shape"] == "count":
            rows = self.logsql(f"{base} | stats count() n")
            return int(rows[0]["n"]) if rows else 0
        cols = []
        for g in q["group"]:
            if g == "service":
                cols.append(self.svc)
            elif g == "body":
                cols.append(self.body_field)
                if self.body_field != "_msg":
                    base += f" {json.dumps(self.body_field)}:*"  # skip trace index rows
            else:
                name = self.attr_field(g.split(":", 1)[1])
                cols.append(name)
                base += f" {json.dumps(name)}:*"
        by = ", ".join(json.dumps(c) for c in cols)
        rows = self.logsql(f"{base} | stats by ({by}) count() n | sort by (n desc) | limit {q['k']}")
        return [[[r.get(c, "") for c in cols], int(r["n"])] for r in rows]

    body_field = "_msg"


class VictoriaTraces(VictoriaLogs):
    name = "victoriatraces"
    kinds = {"traces"}
    binary = "victoria-traces"
    insert_path = "/insert/opentelemetry/v1/traces"
    svc = "resource_attr:service.name"
    body_field = "name"

    def sev_filter(self):
        return "status_code:=2"

    def attr_field(self, name):
        return f"span_attr:{name}"


# ---------------------------------------------------------------------------
CH_LOGS = """CREATE TABLE IF NOT EXISTS otel_logs (
    Timestamp DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TimestampTime DateTime DEFAULT toDateTime(Timestamp),
    TraceId String CODEC(ZSTD(1)),
    SpanId String CODEC(ZSTD(1)),
    TraceFlags UInt8,
    SeverityText LowCardinality(String) CODEC(ZSTD(1)),
    SeverityNumber UInt8,
    ServiceName LowCardinality(String) CODEC(ZSTD(1)),
    Body String CODEC(ZSTD(1)),
    ResourceSchemaUrl LowCardinality(String) CODEC(ZSTD(1)),
    ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ScopeSchemaUrl LowCardinality(String) CODEC(ZSTD(1)),
    ScopeName String CODEC(ZSTD(1)),
    ScopeVersion LowCardinality(String) CODEC(ZSTD(1)),
    ScopeAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    LogAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    EventName String CODEC(ZSTD(1)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_log_attr_key mapKeys(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_log_attr_value mapValues(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_body Body TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 8
) ENGINE = MergeTree
PARTITION BY toDate(TimestampTime)
PRIMARY KEY (ServiceName, TimestampTime)
ORDER BY (ServiceName, TimestampTime, Timestamp)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1"""

CH_TRACES = """CREATE TABLE IF NOT EXISTS otel_traces (
    Timestamp DateTime64(9) CODEC(Delta(8), ZSTD(1)),
    TraceId String CODEC(ZSTD(1)),
    SpanId String CODEC(ZSTD(1)),
    ParentSpanId String CODEC(ZSTD(1)),
    TraceState String CODEC(ZSTD(1)),
    SpanName LowCardinality(String) CODEC(ZSTD(1)),
    SpanKind LowCardinality(String) CODEC(ZSTD(1)),
    ServiceName LowCardinality(String) CODEC(ZSTD(1)),
    ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ScopeName String CODEC(ZSTD(1)),
    ScopeVersion String CODEC(ZSTD(1)),
    SpanAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    Duration UInt64 CODEC(ZSTD(1)),
    StatusCode LowCardinality(String) CODEC(ZSTD(1)),
    StatusMessage String CODEC(ZSTD(1)),
    Events Nested (Timestamp DateTime64(9), Name LowCardinality(String), Attributes Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    Links Nested (TraceId String, SpanId String, TraceState String, Attributes Map(LowCardinality(String), String)) CODEC(ZSTD(1)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_span_attr_key mapKeys(SpanAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_span_attr_value mapValues(SpanAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_duration Duration TYPE minmax GRANULARITY 1
) ENGINE = MergeTree
PARTITION BY toDate(Timestamp)
ORDER BY (ServiceName, SpanName, toDateTime(Timestamp))
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1"""

CH_TRACE_ID_TS = """CREATE TABLE IF NOT EXISTS otel_traces_trace_id_ts (
    TraceId String CODEC(ZSTD(1)),
    Start DateTime CODEC(Delta, ZSTD(1)),
    End DateTime CODEC(Delta, ZSTD(1)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE = MergeTree
PARTITION BY toDate(Start)
ORDER BY (TraceId, Start)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1"""

CH_TRACE_ID_MV = """CREATE MATERIALIZED VIEW IF NOT EXISTS otel_traces_trace_id_ts_mv TO otel_traces_trace_id_ts
AS SELECT TraceId, min(Timestamp) AS Start, max(Timestamp) AS End
FROM otel_traces WHERE TraceId != '' GROUP BY TraceId"""

CH_CONFIG = """<clickhouse>
  <logger><level>warning</level><console>1</console></logger>
  <timezone>UTC</timezone>
  <listen_host>127.0.0.1</listen_host>
  <http_port>{http}</http_port>
  <tcp_port>{tcp}</tcp_port>
  <path>{path}/</path>
  <tmp_path>{path}/tmp/</tmp_path>
  <user_files_path>{path}/user_files/</user_files_path>
  <format_schema_path>{path}/format_schemas/</format_schema_path>
  <mark_cache_size>268435456</mark_cache_size>
  <users>
    <default>
      <password></password>
      <networks><ip>127.0.0.1</ip></networks>
      <profile>default</profile>
      <quota>default</quota>
      <access_management>1</access_management>
    </default>
  </users>
  <profiles><default><max_threads>{threads}</max_threads></default></profiles>
  <quotas><default/></quotas>
</clickhouse>
"""


class ClickHouse(Engine):
    """ClickHouse with the OpenTelemetry Collector exporter's default schema.

    Rows are inserted directly over HTTP as JSONEachRow batches of 10k
    (the exporter's own batching is similar); no collector runs, so the
    measured CPU is ClickHouse's alone.
    """

    name = "clickhouse"
    kinds = {"struct", "loghub", "traces"}
    fmt = "ch"

    def start(self, workdir, kind):
        self.data = workdir / "data"
        self.data.mkdir(parents=True, exist_ok=True)
        self.port = free_port()
        cfg = workdir / "config.xml"
        cfg.write_text(CH_CONFIG.format(http=self.port, tcp=free_port(), path=self.data, threads=self.limits.cores))
        self.server = Server(self.name, [self.bins["clickhouse"], "server", f"--config-file={cfg}"], workdir,
                             self.limits, env={"CLICKHOUSE_WATCHDOG_ENABLE": "0", "TZ": "UTC"})
        wait_http(self.server, f"http://127.0.0.1:{self.port}/ping")
        if kind == "traces":
            for ddl in (CH_TRACES, CH_TRACE_ID_TS, CH_TRACE_ID_MV):
                self.sql(ddl)
        else:
            self.sql(CH_LOGS)
        self.table = "otel_traces" if kind == "traces" else "otel_logs"

    def sql(self, query: str, fmt: str | None = None):
        if fmt:
            query += f" FORMAT {fmt}"
        _, body = request("POST", f"http://127.0.0.1:{self.port}/", query.encode())
        return body

    def ingest(self, kind, shards):
        q = urllib.parse.quote(f"INSERT INTO {self.table} SETTINGS date_time_input_format='best_effort' FORMAT JSONEachRow")
        return systems.load_shards(self.port, f"/?query={q}", shards, {"Content-Type": "application/json"})

    def merge(self):
        for t in ("otel_logs", "otel_traces", "otel_traces_trace_id_ts"):
            if self.sql(f"EXISTS TABLE {t}", "TSV").strip() == b"1":
                self.sql(f"OPTIMIZE TABLE {t} FINAL")

    def stored(self):
        rows = self.sql("SELECT table, sum(bytes_on_disk) b, sum(rows) r, count() parts FROM system.parts "
                        "WHERE active AND database = 'default' GROUP BY table", "JSONEachRow")
        tables = {r["table"]: r for r in map(json.loads, rows.decode().splitlines())}
        return {"bytes": sum(int(t["b"]) for t in tables.values()), "tables": tables,
                "dir_bytes": dir_bytes(self.data)}

    def version(self):
        return systems.version([self.bins["clickhouse"], "server", "--version"])

    def _where(self, q, ctx):
        w = []
        trace = self.table == "otel_traces"
        if "window" in q:
            a, b = ctx["base"] + q["window"]["from"], ctx["base"] + q["window"]["to"]
            w.append(f"Timestamp >= fromUnixTimestamp64Nano({a}) AND Timestamp < fromUnixTimestamp64Nano({b})")
            if not trace:
                w.append(f"TimestampTime >= toDateTime({a // 10**9}) AND TimestampTime <= toDateTime({b // 10**9})")
        if "service" in q and "service" not in q.get("group", []):
            w.append(f"ServiceName = '{q['service']}'")
        if "min_level" in q:
            w.append("StatusCode = 'Error'" if trace else "SeverityNumber >= 17")
        if "attr" in q:
            col = "SpanAttributes" if trace else "LogAttributes"
            w.append(f"{col}['{q['attr']}'] = '{q['value']}'")
        if "phrase" in q:
            w.append(f"Body LIKE '%{q['phrase']}%'")
        return " AND ".join(w) or "1"

    def log_query(self, q, ctx):
        self.last_note = None
        trace = self.table == "otel_traces"
        if "trace_id" in q:
            tid = q["trace_id"]
            sql = (f"WITH (SELECT (min(Start), max(End)) FROM otel_traces_trace_id_ts WHERE TraceId = '{tid}') AS r "
                   f"SELECT count() FROM otel_traces WHERE TraceId = '{tid}' "
                   f"AND Timestamp >= r.1 AND Timestamp <= r.2 + 1")
            return int(self.sql(sql, "TSV"))
        where = self._where(q, ctx)
        if q["shape"] == "count":
            return int(self.sql(f"SELECT count() FROM {self.table} WHERE {where}", "TSV"))
        cols = []
        for g in q["group"]:
            if g == "service":
                cols.append("ServiceName")
            elif g == "body":
                cols.append("SpanName" if trace else "Body")
            else:
                key = g.split(":", 1)[1]
                col = "SpanAttributes" if trace else "LogAttributes"
                cols.append(f"{col}['{key}']")
                where += f" AND mapContains({col}, '{key}')"
        sel = ", ".join(f"{c} AS k{i}" for i, c in enumerate(cols))
        keys = ", ".join(f"k{i}" for i in range(len(cols)))
        rows = self.sql(f"SELECT {sel}, count() AS n FROM {self.table} WHERE {where} GROUP BY {keys} "
                        f"ORDER BY n DESC LIMIT {q['k']}", "JSONEachRow")
        out = []
        for line in rows.decode().splitlines():
            r = json.loads(line)
            out.append([[str(r[f"k{i}"]) for i in range(len(cols))], int(r["n"])])
        return out


# ---------------------------------------------------------------------------
class PromLike(Engine):
    kinds = {"metrics"}
    instance_label = "instance"

    def ingest(self, kind, shards):
        return systems.load_shards(self.port, self.otlp_path, shards, OTLP_HEADERS)

    def _api(self, path, params):
        return json.loads(systems.post_form(f"http://127.0.0.1:{self.port}{path}", params))

    def metric_query(self, q, ctx):
        self.last_note = None
        expr = q["expr"].replace("{INSTANCE}", '{%s="%s"}' % (self.instance_label, q.get("instance", "")))
        if q["kind"] == "instant":
            doc = self._api("/api/v1/query", {"query": expr, "time": f"{(ctx['base'] + q['at_s'] * 10**9) / 1e9:.3f}"})
            res = doc["data"]["result"]
            return {(r["metric"].get(q["by"], "") if q["by"] else ""): float(r["value"][1]) for r in res}
        doc = self._api("/api/v1/query_range", {
            "query": expr, "start": f"{(ctx['base'] + q['from_s'] * 10**9) / 1e9:.3f}",
            "end": f"{(ctx['base'] + q['to_s'] * 10**9) / 1e9:.3f}", "step": f"{q['step_s']}s"})
        steps = (q["to_s"] - q["from_s"]) // q["step_s"] + 1
        out = {}
        for r in doc["data"]["result"]:
            lab = r["metric"].get(q["by"], "") if q["by"] else ""
            out[lab] = sum(float(v) for _, v in r["values"]) / steps
        return out


class VictoriaMetrics(PromLike):
    name = "victoriametrics"
    otlp_path = "/opentelemetry/v1/metrics"
    instance_label = "service.instance.id"

    def start(self, workdir, kind):
        self.data = workdir / "data"
        self.port = free_port()
        self.server = Server(self.name, [self.bins["victoria-metrics"], f"-storageDataPath={self.data}",
                                         f"-httpListenAddr=127.0.0.1:{self.port}", "-retentionPeriod=1y",
                                         "-search.disableCache", "-search.latencyOffset=0s", "-loggerLevel=WARN"],
                             workdir, self.limits, env={"GOMAXPROCS": str(self.limits.cores)})
        wait_http(self.server, f"http://127.0.0.1:{self.port}/health")

    def merge(self):
        _internal(self.port, "/internal/force_flush")
        _internal(self.port, "/internal/force_merge")

    def stored(self):
        return {"bytes": dir_bytes(self.data)}

    def version(self):
        return systems.version([self.bins["victoria-metrics"], "-version"])


class Prometheus(PromLike):
    name = "prometheus"
    otlp_path = "/api/v1/otlp/v1/metrics"

    def start(self, workdir, kind):
        self.data = workdir / "data"
        self.port = free_port()
        cfg = workdir / "prometheus.yml"
        cfg.write_text("global: {}\notlp:\n  translation_strategy: NoTranslation\n")
        self.server = Server(self.name, [self.bins["prometheus"], f"--config.file={cfg}",
                                         f"--storage.tsdb.path={self.data}", f"--web.listen-address=127.0.0.1:{self.port}",
                                         "--web.enable-otlp-receiver", "--web.enable-admin-api",
                                         "--storage.tsdb.retention.time=1y", "--log.level=warn"],
                             workdir, self.limits, env={"GOMAXPROCS": str(self.limits.cores)})
        wait_http(self.server, f"http://127.0.0.1:{self.port}/-/ready")

    def merge(self):
        # A snapshot writes the head as persistent blocks; its size is the
        # settled footprint (the live directory also holds the WAL).
        doc = json.loads(request("POST", f"http://127.0.0.1:{self.port}/api/v1/admin/tsdb/snapshot")[1])
        self.snapshot = self.data / "snapshots" / doc["data"]["name"]

    def stored(self):
        snap = dir_bytes(self.snapshot)
        live = dir_bytes(self.data) - snap
        return {"bytes": snap, "live_dir_bytes": live, "wal_bytes": dir_bytes(self.data / "wal")}

    def version(self):
        return systems.version([self.bins["prometheus"], "--version"])


ENGINES = {e.name: e for e in (Vela, VictoriaLogs, VictoriaTraces, ClickHouse, VictoriaMetrics, Prometheus)}
