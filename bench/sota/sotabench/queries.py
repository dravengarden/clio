"""The fixed query suite and its ground truth.

Each query is a small dict; engines translate it to their own language. The
expected answer is computed in Python from the canonical records, so every
engine is checked against the data rather than against another engine.

Result shapes:
- ``count``: an int;
- ``topk``: a list of ``[key, count]`` (key is a list of strings), ordered
  by count desc; ties at the cut are compared by count only;
- ``promql``: ``{label_value: float}`` compared with a relative tolerance.
"""

from __future__ import annotations

import bisect
import collections

from . import datasets

MIN = 60 * 10**9
NOT_PRESENT = "00000000-0000-4000-8000-000000000000"


def log_queries(kind: str, service: str) -> list[dict]:
    w = {"from": 20 * MIN, "to": 30 * MIN}
    qs = [
        {"id": "window_service", "shape": "count", "service": service, "window": w},
        {"id": "severity_error", "shape": "count", "min_level": "error"},
    ]
    if kind == "struct":
        qs += [
            {"id": "attr_eq", "shape": "count", "attr": "cache_status", "value": "bypass"},
            {"id": "attr_eq_absent", "shape": "count", "attr": "request_id", "value": NOT_PRESENT},
            {"id": "groupby_attr_topk", "shape": "topk", "group": ["attr:status"], "k": 10, "int": True},
            {"id": "error_group_topk", "shape": "topk", "group": ["service", "body"], "k": 10, "min_level": "error"},
        ]
    else:
        qs += [
            {"id": "phrase", "shape": "count", "phrase": "Failed password"},
            {"id": "phrase_absent", "shape": "count", "phrase": "qzxwvj"},
            {"id": "groupby_service_topk", "shape": "topk", "group": ["service"], "k": 10},
        ]
    return qs


def trace_queries(trace_id: str, service: str) -> list[dict]:
    return [
        {"id": "trace_by_id", "shape": "count", "trace_id": trace_id},
        {"id": "window_service", "shape": "count", "service": service, "window": {"from": 20 * MIN, "to": 30 * MIN}},
        {"id": "status_error", "shape": "count", "min_level": "error"},
        {"id": "attr_eq", "shape": "count", "attr": "http.response.status_code", "value": 503, "int": True},
        {"id": "attr_eq_absent", "shape": "count", "attr": "http.route", "value": "/does/not/exist"},
        {"id": "groupby_name_topk", "shape": "topk", "group": ["body"], "k": 10},
        {"id": "error_group_topk", "shape": "topk", "group": ["service", "body"], "k": 10, "min_level": "error"},
    ]


SEV = {"trace": 1, "debug": 5, "info": 9, "warn": 13, "warning": 13, "error": 17, "fatal": 21}


def _match(q, ts, service, level, body, attrs, trace_id=None) -> bool:
    if "window" in q and not (q["window"]["from"] <= ts - datasets.BASE_NS < q["window"]["to"]):
        return False
    if "service" in q and service != q["service"]:
        return False
    if "min_level" in q and SEV.get(level, 9) < SEV[q["min_level"]]:
        return False
    if "attr" in q and str(attrs.get(q["attr"])) != str(q["value"]):
        return False
    if "phrase" in q and q["phrase"] not in body:
        return False
    if "trace_id" in q and trace_id != q["trace_id"]:
        return False
    return True


def _key(q, service, body, attrs):
    key = []
    for g in q["group"]:
        if g == "service":
            key.append(service)
        elif g == "body":
            key.append(body)
        else:
            v = attrs.get(g.split(":", 1)[1])
            if v is None:
                return None
            key.append(str(v))
    return tuple(key)


def truth(queries: list[dict], rows) -> dict:
    """rows yields (ts, service, level, body, attrs dict, trace_id)."""
    counts = {q["id"]: 0 for q in queries if q["shape"] == "count"}
    groups = {q["id"]: collections.Counter() for q in queries if q["shape"] == "topk"}
    for ts, service, level, body, attrs, tid in rows:
        for q in queries:
            if not _match(q, ts, service, level, body, attrs, tid):
                continue
            if q["shape"] == "count":
                counts[q["id"]] += 1
            else:
                k = _key(q, service, body, attrs)
                if k is not None:
                    groups[q["id"]][k] += 1
    out = dict(counts)
    for q in queries:
        if q["shape"] == "topk":
            out[q["id"]] = [[list(k), n] for k, n in groups[q["id"]].most_common()]
    return out


def compare(q: dict, expected, got) -> tuple[bool, str]:
    if got is None:
        return False, "no result"
    if q["shape"] == "count":
        return got == expected, f"expected {expected}, got {got}"
    if q["shape"] == "topk":
        k = q["k"]
        exp_counts = [n for _, n in expected[:k]]
        got_counts = [n for _, n in got[:k]]
        if exp_counts != got_counts:
            return False, f"top-{k} counts differ: expected {exp_counts}, got {got_counts}"
        full = {tuple(key): n for key, n in expected}
        for key, n in got[:k]:
            if full.get(tuple(key)) != n:
                return False, f"group {key} has {n}, expected {full.get(tuple(key))}"
        return True, "ok"
    if q["shape"] == "promql":
        tol = q.get("rel_tol", 0.0)
        if set(expected) != set(got):
            return False, f"label sets differ: expected {sorted(expected)}, got {sorted(got)}"
        for lab, v in expected.items():
            g = got[lab]
            if abs(g - v) > tol * max(abs(v), 1e-12):
                return False, f"{lab}: expected {v}, got {g} (tolerance {tol})"
        return True, "ok"
    raise KeyError(q["shape"])


# ---------------------------------------------------------------------------
# Metrics. Times are offsets from the first sample (dataset time).

def metric_queries(hours: float, instance: str) -> list[dict]:
    end = int(hours * 3600) - 60  # seconds after the first sample
    at = end - 30 * 60 + 7  # deliberately not aligned to the scrape grid
    return [
        {"id": "series_range_1h", "shape": "promql", "kind": "instant", "at_s": at,
         "expr": "count_over_time(node_memory_MemAvailable_bytes{INSTANCE}[1h])", "instance": instance,
         "by": None, "rel_tol": 0.0},
        {"id": "sum_by_rate_instant", "shape": "promql", "kind": "instant", "at_s": at,
         "expr": "sum by (mode) (rate(node_cpu_seconds_total[5m]))", "by": "mode", "rel_tol": 0.02},
        {"id": "sum_by_rate_range_1h", "shape": "promql", "kind": "range", "from_s": at - 3600, "to_s": at, "step_s": 60,
         "expr": "sum by (mode) (rate(node_cpu_seconds_total[5m]))", "by": "mode", "rel_tol": 0.02},
    ]


def metric_truth(queries, samples, interval_s: int = 15) -> dict:
    """samples yields (ts_ns, instance, name, labels, value) in dataset time."""
    base = datasets.BASE_NS
    series = collections.defaultdict(list)
    for ts, inst, name, labels, v in samples:
        if name in ("node_memory_MemAvailable_bytes", "node_cpu_seconds_total"):
            series[(name, inst, labels)].append(((ts - base) / 1e9, v))
    out = {}
    for q in queries:
        if q["id"] == "series_range_1h":
            at = q["at_s"]
            n = sum(1 for t, _ in series[("node_memory_MemAvailable_bytes", q["instance"], ())] if at - 3600 < t <= at)
            out[q["id"]] = {"": float(n)}
            continue
        ats = [q["at_s"]] if q["kind"] == "instant" else list(range(q["from_s"], q["to_s"] + 1, q["step_s"]))
        acc = collections.defaultdict(float)
        for (name, _inst, labels), pts in series.items():
            if name != "node_cpu_seconds_total":
                continue
            mode = dict(labels)["mode"]
            times = [t for t, _ in pts]
            for at in ats:
                lo, hi = bisect.bisect_right(times, at - 300), bisect.bisect_right(times, at)
                if hi - lo >= 2:
                    (t0, v0), (t1, v1) = pts[lo], pts[hi - 1]
                    acc[mode] += (v1 - v0) / (t1 - t0) / len(ats)
        out[q["id"]] = dict(acc)
    return out
