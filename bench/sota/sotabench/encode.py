"""Encode canonical records into request shards.

A shard file is a sequence of ``[u32 little-endian length][request body]``.
Shard ``i`` is replayed by loader connection ``i`` so that per-series order
is preserved for metrics (series are sharded by target).
"""

from __future__ import annotations

import json
import struct
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from . import datasets, otlp

LOG_BATCH = 1000
CH_BATCH = 10000
METRIC_STEPS_PER_REQUEST = 10
KIND = {"internal": 1, "server": 2, "client": 3}
CH_KIND = {"internal": "Internal", "server": "Server", "client": "Client"}


def _records(kind: str, src: dict):
    if kind == "struct":
        return datasets.struct_records(Path(src["raw"]))
    if kind == "loghub":
        return datasets.loghub_records([(s, Path(p)) for s, p in src["files"]])
    if kind == "traces":
        return datasets.trace_records(Path(src["raw"]))
    raise KeyError(kind)


def _ch_ts(ns: int) -> str:
    return f"{ns // 10**9}.{ns % 10**9:09d}"


def _encode_logs_otlp(batch, shift):
    groups = defaultdict(list)
    for ts, res, level, body, attrs in batch:
        groups[res].append(otlp.log_record(ts + shift, level, body, attrs))
    return otlp.logs_request(groups.items())


def _encode_logs_ch(batch, shift):
    out = []
    for ts, res, level, body, attrs in batch:
        out.append(json.dumps({
            "Timestamp": _ch_ts(ts + shift), "SeverityText": level.upper(),
            "SeverityNumber": otlp.SEVERITY.get(level, 9), "ServiceName": res[0][1], "Body": body,
            "ResourceAttributes": {k: str(v) for k, v in res}, "ScopeName": "vela-bench-sota", "ScopeVersion": "1",
            "LogAttributes": {k: str(v) for k, v in attrs},
        }, separators=(",", ":")))
    return ("\n".join(out) + "\n").encode()


def _span_attrs(sp):
    return tuple(sp["attributes"].items())


def _encode_traces_otlp(batch, shift):
    groups = defaultdict(list)
    for sp in batch:
        res = tuple(sp["resource"].items())
        groups[res].append(otlp.span(
            bytes.fromhex(sp["trace_id"]), bytes.fromhex(sp["span_id"]), bytes.fromhex(sp["parent_span_id"]),
            sp["name"], KIND[sp["kind"]], sp["start"] + shift, sp["end"] + shift, _span_attrs(sp),
            2 if sp["status"] == "error" else 0, sp["status_message"]))
    return otlp.traces_request(groups.items())


def _encode_traces_ch(batch, shift):
    out = []
    for sp in batch:
        out.append(json.dumps({
            "Timestamp": _ch_ts(sp["start"] + shift), "TraceId": sp["trace_id"], "SpanId": sp["span_id"],
            "ParentSpanId": sp["parent_span_id"], "TraceState": "", "SpanName": sp["name"],
            "SpanKind": CH_KIND[sp["kind"]], "ServiceName": sp["resource"]["service.name"],
            "ResourceAttributes": sp["resource"], "ScopeName": "vela-bench-sota", "ScopeVersion": "1",
            "SpanAttributes": {k: str(v) for k, v in sp["attributes"].items()},
            "Duration": sp["end"] - sp["start"], "StatusCode": "Error" if sp["status"] == "error" else "Unset",
            "StatusMessage": sp["status_message"],
        }, separators=(",", ":")))
    return ("\n".join(out) + "\n").encode()


ENCODERS = {
    ("struct", "otlp"): (_encode_logs_otlp, LOG_BATCH), ("struct", "ch"): (_encode_logs_ch, CH_BATCH),
    ("loghub", "otlp"): (_encode_logs_otlp, LOG_BATCH), ("loghub", "ch"): (_encode_logs_ch, CH_BATCH),
    ("traces", "otlp"): (_encode_traces_otlp, LOG_BATCH), ("traces", "ch"): (_encode_traces_ch, CH_BATCH),
}


def _worker(args):
    kind, src, fmt, shift, shard, shards, out = args
    enc, size = ENCODERS[(kind, fmt)]
    n_req = n_rec = n_bytes = 0
    batch, idx = [], 0
    with open(out, "wb") as f:
        def flush():
            nonlocal n_req, n_rec, n_bytes
            body = enc(batch, shift)
            f.write(struct.pack("<I", len(body)))
            f.write(body)
            n_req += 1
            n_rec += len(batch)
            n_bytes += len(body)
        for rec in _records(kind, src):
            if idx // size % shards == shard:
                batch.append(rec)
                if len(batch) == size:
                    flush()
                    batch = []
            idx += 1
        if batch:
            flush()
    return n_req, n_rec, n_bytes


def encode(kind: str, src: dict, fmt: str, shift: int, out_dir: Path, shards: int = 4) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    jobs = [(kind, src, fmt, shift, i, shards, str(out_dir / f"shard-{i}.bin")) for i in range(shards)]
    with ProcessPoolExecutor(max_workers=shards) as ex:
        res = list(ex.map(_worker, jobs))
    return {"requests": sum(r[0] for r in res), "records": sum(r[1] for r in res),
            "wire_bytes": sum(r[2] for r in res), "shards": [j[-1] for j in jobs]}


def encode_metrics(raw: Path, shift: int, out_dir: Path, shards: int = 4) -> dict:
    """OTLP metrics: one request per (target, 10 scrapes), sharded by target."""
    out_dir.mkdir(parents=True, exist_ok=True)
    files = [open(out_dir / f"shard-{i}.bin", "wb") for i in range(shards)]
    pending: dict[str, dict] = {}
    steps: dict[str, list] = defaultdict(list)
    targets: dict[str, int] = {}
    n_req = n_rec = n_bytes = 0
    start_ns = datasets.BASE_NS + shift - 3600 * 10**9

    def flush(inst):
        nonlocal n_req, n_bytes
        by_name = pending.pop(inst)
        steps.pop(inst, None)
        metrics = []
        for name, pts in by_name.items():
            mono = name.endswith("_total")
            enc = [otlp.number_point(ts, start_ns if mono else 0, v, labels) for ts, labels, v in pts]
            metrics.append(otlp.metric(name, "", enc, mono))
        body = otlp.metrics_request([((("service.name", "node"), ("service.instance.id", inst)), metrics)])
        f = files[targets[inst] % shards]
        f.write(struct.pack("<I", len(body)))
        f.write(body)
        n_req += 1
        n_bytes += len(body)

    for ts, inst, name, labels, value in datasets.metric_samples(raw):
        if inst not in targets:
            targets[inst] = len(targets)
        st = steps[inst]
        if not st or st[-1] != ts:
            if len(st) == METRIC_STEPS_PER_REQUEST:
                flush(inst)
                st = steps[inst]
            st.append(ts)
        pending.setdefault(inst, {}).setdefault(name, []).append((ts + shift, labels, value))
        n_rec += 1
    for inst in list(pending):
        flush(inst)
    for f in files:
        f.close()
    return {"requests": n_req, "records": n_rec, "wire_bytes": n_bytes,
            "shards": [str(out_dir / f"shard-{i}.bin") for i in range(shards)]}


def read_shard(path: str):
    with open(path, "rb") as f:
        while True:
            hdr = f.read(4)
            if not hdr:
                return
            (n,) = struct.unpack("<I", hdr)
            yield f.read(n)
