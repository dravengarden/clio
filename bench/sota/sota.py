#!/usr/bin/env python3
"""Vela SOTA comparison benchmark.

    sota.py run --scratch DIR [--scale default|smoke] [--vela PATH] ...
    sota.py compare RESULTS.json [--allowlist bench/sota/allowlist.json]

`run` fetches or generates the datasets into DIR, loads the same data into
Vela and every available baseline under equal CPU/memory limits, measures
size, ingest cost, memory and query latency, checks query results against
ground truth, writes DIR/out/results.json and DIR/out/summary.md, and exits
non-zero when the gate fails. See README.md.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import platform
import resource
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

sys.dont_write_bytecode = True  # keep the repository tree free of __pycache__

from sotabench import datasets, encode, engines, queries, report  # noqa: E402
from sotabench.systems import Limits  # noqa: E402

HERE = Path(__file__).resolve().parent
UNITS = {"struct": "line", "loghub": "line", "traces": "span", "metrics": "sample"}
DEFAULT_ENGINES = {
    "struct": ["vela", "victorialogs", "clickhouse"],
    "loghub": ["vela", "victorialogs", "clickhouse"],
    "traces": ["vela", "victoriatraces", "clickhouse"],
    "metrics": ["vela", "victoriametrics", "prometheus"],
}


def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def which(name: str) -> str | None:
    return shutil.which(name)


# ---------------------------------------------------------------------------
def prepare(kind: str, scale: dict, scratch: Path, pins: dict, strict: bool) -> dict:
    d = scratch / "datasets" / kind
    d.mkdir(parents=True, exist_ok=True)
    gen_key = f"{kind}:{json.dumps(scale, sort_keys=True)}"
    if kind == "loghub":
        files = []
        for system, pin in pins["loghub"]["systems"].items():
            # Each download gets its own directory; only the log member is read.
            z = datasets.fetch(pin["url"], pin["sha256"], scratch / "downloads" / system)
            out = d / f"{system}.log"
            if not out.exists():
                full = d / f"{system}.full"
                datasets.extract_loghub(z, system, full)
                limit = scale.get("max_lines_per_system")
                if limit:
                    with open(full, "rb") as src, open(out, "wb") as dst:
                        for i, line in enumerate(src):
                            if i >= limit:
                                break
                            dst.write(line)
                    full.unlink()
                else:
                    full.rename(out)
            files.append((system, str(out)))
        raw = [p for _, p in files]
        src = {"files": files}
    else:
        raw_path = d / {"struct": "logs.jsonl", "traces": "spans.jsonl", "metrics": "samples.prom"}[kind]
        if not raw_path.exists():
            log(f"generating {kind} {scale}")
            tmp = raw_path.with_suffix(".tmp")
            if kind == "struct":
                datasets.generate_struct_logs(tmp, scale["lines"])
            elif kind == "traces":
                datasets.generate_traces(tmp, scale["traces"])
            else:
                datasets.generate_metrics(tmp, scale["targets"], scale["hours"])
            tmp.rename(raw_path)
        digest = datasets.sha256_file(raw_path)
        pinned = pins.get("generated_sha256", {}).get(gen_key)
        if pinned and pinned != digest:
            msg = f"{kind}: generated sha256 {digest} != pinned {pinned} (generator or Python changed?)"
            if strict:
                raise SystemExit(msg)
            log("WARNING " + msg)
        elif not pinned:
            log(f"note: no pinned sha256 for {gen_key}; generated {digest}")
        raw = [str(raw_path)]
        src = {"raw": str(raw_path), "sha256": digest}
    src["raw_bytes"] = sum(os.stat(p).st_size for p in raw)
    src["raw_files"] = raw
    return src


def truth_rows(kind: str, src: dict):
    if kind in ("struct", "loghub"):
        it = datasets.struct_records(Path(src["raw"])) if kind == "struct" else \
            datasets.loghub_records([(s, Path(p)) for s, p in src["files"]])
        for ts, res, level, body, attrs in it:
            yield ts, res[0][1], level, body, dict(attrs), None
    else:
        for sp in datasets.trace_records(Path(src["raw"])):
            yield (sp["start"], sp["resource"]["service.name"], "error" if sp["status"] == "error" else "info",
                   sp["name"], sp["attributes"], sp["trace_id"])


def build_queries(kind: str, src: dict, scale: dict):
    if kind == "struct":
        first = next(datasets.struct_records(Path(src["raw"])))
        qs = queries.log_queries("struct", first[1][0][1])
    elif kind == "loghub":
        qs = queries.log_queries("loghub", "openssh")
    elif kind == "traces":
        n = sum(1 for _ in open(src["raw"]))
        mid = None
        for i, sp in enumerate(datasets.trace_records(Path(src["raw"]))):
            if i == n // 2:
                mid = sp["trace_id"]
                break
        qs = queries.trace_queries(mid, "checkout")
    else:
        qs = queries.metric_queries(scale["hours"], "node-007:9100" if scale["targets"] > 7 else "node-001:9100")
    if kind == "metrics":
        exp = queries.metric_truth(qs, datasets.metric_samples(Path(src["raw"])))
    else:
        exp = queries.truth(qs, truth_rows(kind, src))
    return qs, exp


def zstd_refs(src: dict, levels=(3, 19)) -> dict:
    out = {}
    if not which("zstd"):
        return out
    for lvl in levels:
        total, cpu = 0, 0.0
        for p in src["raw_files"]:
            before = resource.getrusage(resource.RUSAGE_CHILDREN)
            proc = subprocess.run(["zstd", f"-{lvl}", "-T4", "-q", "-c", p], stdout=subprocess.PIPE, check=True)
            after = resource.getrusage(resource.RUSAGE_CHILDREN)
            total += len(proc.stdout)
            cpu += (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
        out[f"zstd-{lvl}"] = {"bytes": total, "cpu_s": cpu}
    return out


def pct(values, p):
    s = sorted(values)
    return s[max(0, math.ceil(p * len(s)) - 1)]


def run_queries(eng, kind, qs, expected, ctx, runs: int) -> dict:
    out = {}
    for q in qs:
        fn = eng.metric_query if kind == "metrics" else eng.log_query
        lat, got, answers, err = [], None, [], None
        try:
            t = time.perf_counter()
            got = fn(q, ctx)  # warm-up run
            warm_ms = (time.perf_counter() - t) * 1000
            # Bound slow queries to about 30 s each, but keep at least 3 runs.
            for _ in range(min(runs, max(3, int(30_000 / max(warm_ms, 1.0))))):
                t = time.perf_counter()
                run_got = fn(q, ctx)
                lat.append((time.perf_counter() - t) * 1000)
                answers.append(run_got)
        except Exception as e:  # noqa: BLE001
            err = f"{type(e).__name__}: {e}"
        # Validate warm-up and every timed run outside the timed interval.
        if err:
            ok, detail = False, err
        else:
            ok, detail = queries.compare(q, expected[q["id"]], got)
            if ok:
                for idx, ans in enumerate(answers, start=1):
                    run_ok, run_detail = queries.compare(q, expected[q["id"]], ans)
                    if not run_ok:
                        ok, detail = False, f"timed run {idx}: {run_detail}"
                        break
        entry = {
            "correct": ok,
            "detail": detail,
            "validated_runs": len(answers) + (1 if got is not None else 0),
            "result": got if q["shape"] != "topk" else (got or [])[:3],
        }
        if lat:
            entry.update(p50_ms=pct(lat, 0.50), p95_ms=pct(lat, 0.95), runs=len(lat))
        else:
            entry.update(p50_ms=float("nan"), p95_ms=float("nan"), runs=0)
        note = getattr(eng, "last_note", None)
        if note:
            entry["note"] = note
        out[q["id"]] = entry
        log(f"    {q['id']}: {'ok' if ok else 'WRONG'} p50={entry['p50_ms']:.1f}ms {'' if ok else detail}")
    return out


def run_engine(name, kind, src, enc, qs, expected, ctx, args, bins, limits, workroot) -> dict:
    eng = engines.ENGINES[name](bins, limits)
    workdir = workroot / name
    shutil.rmtree(workdir, ignore_errors=True)
    workdir.mkdir(parents=True)
    entry: dict = {}
    try:
        eng.start(workdir, kind)
        cpu0 = eng.server.cpu_seconds()
        log(f"  {name}: loading {enc[eng.fmt]['records']:,} records ({enc[eng.fmt]['requests']} requests)")
        load = eng.ingest(kind, enc[eng.fmt]["shards"])
        if load.errors:
            entry["load_errors"] = load.errors[:5]
            log(f"  {name}: {len(load.errors)} request errors, first: {load.errors[0]}")
        settle1 = eng.server.settle()
        cpu_settled = eng.server.cpu_seconds()
        pre_maintain_bytes = eng.steady_state_bytes()
        if name == "vela":
            eng.server_cpu = cpu_settled
            entry["peak_rss_bytes"] = eng.server.peak_rss()
            entry["memory_peak_cgroup"] = eng.server.memory_peak()
            eng.finish()
            ingest_cpu = cpu_settled - cpu0 + eng.extra_cpu_s
        else:
            eng.merge()
            eng.server.settle()
            ingest_cpu = eng.server.cpu_seconds() - cpu0
            entry["peak_rss_bytes"] = eng.server.peak_rss()
            entry["memory_peak_cgroup"] = eng.server.memory_peak()
        n = enc[eng.fmt]["records"]
        stored = eng.stored()
        steady_bytes = stored.get("bytes_before_maintain", pre_maintain_bytes)
        entry.update({
            "version": eng.version(), "records": n, "stored": stored,
            "steady_state_bytes": steady_bytes,
            "steady_state_bytes_per_record": steady_bytes / n,
            "post_maintain_bytes": stored["bytes"],
            "bytes_per_record": stored["bytes"] / n,
            "ingest_cpu_s": ingest_cpu, "ingest_cpu_s_per_1M": ingest_cpu / n * 1e6,
            "records_per_cpu_s": n / ingest_cpu if ingest_cpu else None,
            "load_wall_s": load.wall_s, "wall_records_per_s": n / load.wall_s, "settle_s": settle1,
            "requests": load.requests, "retries": load.retries,
            "request_p50_ms": pct(load.latencies_ms, 0.5) if load.latencies_ms else None,
            "request_p99_ms": pct(load.latencies_ms, 0.99) if load.latencies_ms else None,
        })
        log(f"  {name}: steady {steady_bytes / n:.1f} B/rec, post-seal {stored['bytes'] / n:.1f} B/rec, "
            f"{ingest_cpu:.1f} CPU-s, wall {load.wall_s:.1f}s, rss {entry['peak_rss_bytes'] / 2**20:.0f} MiB")
        entry["queries"] = run_queries(eng, kind, qs, expected, ctx, args.query_runs)
        if eng.notes:
            entry["notes"] = eng.notes
    except Exception as e:  # noqa: BLE001
        entry["error"] = f"{type(e).__name__}: {e}"
        log(f"  {name}: FAILED {entry['error']}")
        traceback.print_exc()
    finally:
        try:
            if name != "vela" or eng.server.proc.poll() is None:
                eng.server and eng.server.stop()
        except Exception:  # noqa: BLE001
            pass
        if not args.keep:
            shutil.rmtree(workdir / "data", ignore_errors=True)
    return entry


def cmd_run(args) -> int:
    scratch = Path(args.scratch).resolve()
    repo = HERE.parent.parent.resolve()
    if scratch == repo or repo in scratch.parents:
        raise SystemExit("--scratch must be outside the repository")
    scratch.mkdir(parents=True, exist_ok=True)
    pins = json.loads((HERE / "datasets.json").read_text())
    scale = pins["scales"][args.scale]
    limits = Limits(cpus=args.cpus, cpu_quota_pct=100 * Limits(cpus=args.cpus).cores, memory_max=args.memory,
                    use_scope=not args.no_scope and bool(which("systemd-run")))
    bins = {"vela": str(Path(args.vela).resolve())}
    for b in ("victoria-logs", "victoria-traces", "victoria-metrics", "clickhouse", "prometheus"):
        bins[b] = which(b)
    need = {"victorialogs": "victoria-logs", "victoriatraces": "victoria-traces", "victoriametrics": "victoria-metrics",
            "clickhouse": "clickhouse", "prometheus": "prometheus", "vela": "vela"}
    kinds = args.datasets.split(",")
    only = set(args.engines.split(",")) if args.engines else None
    results = {"meta": {
        "date": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "scale": args.scale,
        "limits": {"cpus": limits.cpus, "cores": limits.cores, "cpu_quota_pct": limits.cpu_quota_pct,
                   "memory_max": limits.memory_max, "cgroup_scope": limits.use_scope},
        "query_runs": args.query_runs, "host": {"cpu": _cpu_model(), "nproc": os.cpu_count(),
                                                "kernel": platform.release(), "python": platform.python_version()},
        "versions": {},
    }, "datasets": {}, "references": {}, "results": {}}
    out_dir = scratch / "out"
    out_dir.mkdir(exist_ok=True)
    for kind in kinds:
        log(f"dataset {kind}")
        try:
            src = prepare(kind, scale[kind], scratch, pins, args.strict_checksums)
        except (SystemExit, OSError) as e:
            log(f"dataset {kind} unavailable: {e}")
            results["results"][kind] = {"vela": {"error": f"dataset unavailable: {e}"}}
            results["datasets"][kind] = {"records": 0, "unit": UNITS[kind], "raw_bytes": 0, "error": str(e)}
            continue
        qs, expected = build_queries(kind, src, scale[kind])
        span_s = scale[kind]["hours"] * 3600 if kind == "metrics" else 3600
        shift = time.time_ns() - (datasets.BASE_NS + span_s * 10**9) - 60 * 10**9
        shift -= shift % 10**6  # keep window bounds on whole milliseconds
        ctx = {"base": datasets.BASE_NS + shift}
        enc = {}
        names = [e for e in DEFAULT_ENGINES[kind] if (not only or e in only)]
        fmts = {engines.ENGINES[e].fmt for e in names}
        encdir = scratch / "encoded" / kind
        shutil.rmtree(encdir, ignore_errors=True)
        for fmt in sorted(fmts):
            log(f"  encoding {fmt}")
            if kind == "metrics":
                enc[fmt] = encode.encode_metrics(Path(src["raw"]), shift, encdir / fmt)
            else:
                enc[fmt] = encode.encode(kind, src, fmt, shift, encdir / fmt)
        records = enc["otlp"]["records"] if "otlp" in enc else next(iter(enc.values()))["records"]
        results["datasets"][kind] = {
            "records": records, "unit": UNITS[kind], "raw_bytes": src["raw_bytes"], "scale": scale[kind],
            "sha256": src.get("sha256"), "otlp_wire_bytes": enc.get("otlp", {}).get("wire_bytes"),
            "expected": {k: (v if not isinstance(v, list) else v[:3]) for k, v in expected.items()},
            "queries": qs,
        }
        results["references"][kind] = zstd_refs(src)
        res = {}
        for name in names:
            b = need[name]
            if not bins.get(b):
                res[name] = {"error": f"{b} not found on PATH (use `nix develop .#bench`)"}
                continue
            res[name] = run_engine(name, kind, src, enc, qs, expected, ctx, args, bins, limits, scratch / "run" / kind)
            if res[name].get("version"):
                results["meta"]["versions"][name] = res[name]["version"]
        results["results"][kind] = res
        if not args.keep:
            shutil.rmtree(encdir, ignore_errors=True)
        (out_dir / "results.json").write_text(json.dumps(results, indent=1, default=str))
    allow = report.load_allowlist(args.allowlist)
    rows = report.compare(results, allow)
    results["gate"] = rows
    (out_dir / "results.json").write_text(json.dumps(results, indent=1, default=str))
    md = report.summary_md(results, rows)
    (out_dir / "summary.md").write_text(md)
    print(md)
    log(f"wrote {out_dir / 'results.json'} and {out_dir / 'summary.md'}")
    return 1 if any(r["status"] == "fail" for r in rows) else 0


def _cpu_model() -> str:
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor()


def cmd_compare(args) -> int:
    results = json.loads(Path(args.results).read_text())
    rows = report.compare(results, report.load_allowlist(args.allowlist))
    print(report.summary_md(results, rows))
    return 1 if any(r["status"] == "fail" for r in rows) else 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--scratch", required=True, help="work directory outside the repository")
    r.add_argument("--scale", default="default", choices=["default", "smoke"])
    r.add_argument("--vela", default=str(HERE.parent.parent / "rust/target/release/vela"))
    r.add_argument("--datasets", default="struct,loghub,traces,metrics")
    r.add_argument("--engines", default="", help="comma list to restrict engines")
    r.add_argument("--cpus", default="0-3", help="taskset CPU list shared by every system")
    r.add_argument("--memory", default="8G", help="MemoryMax for every system's scope")
    r.add_argument("--query-runs", type=int, default=10)
    r.add_argument("--no-scope", action="store_true", help="skip systemd-run scopes (taskset only)")
    r.add_argument("--keep", action="store_true", help="keep data directories and encoded requests")
    r.add_argument("--strict-checksums", action="store_true", help="fail when a generated dataset changes")
    r.add_argument("--allowlist", default=str(HERE / "allowlist.json"))
    c = sub.add_parser("compare")
    c.add_argument("results")
    c.add_argument("--allowlist", default=str(HERE / "allowlist.json"))
    args = p.parse_args()
    return cmd_run(args) if args.cmd == "run" else cmd_compare(args)


if __name__ == "__main__":
    sys.exit(main())
