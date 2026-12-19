"""Gate comparison and the Markdown summary."""

from __future__ import annotations

import fnmatch
import json

GATE_RATIO = 1.10


def metrics_of(entry: dict) -> dict:
    """Flatten one engine's result into gate metrics (lower is better)."""
    out = {}
    if entry.get("bytes_per_record") is not None:
        out["bytes_per_record"] = entry["bytes_per_record"]
    if entry.get("ingest_cpu_s_per_1M") is not None:
        out["ingest_cpu_s_per_1M"] = entry["ingest_cpu_s_per_1M"]
    if entry.get("peak_rss_bytes"):
        out["peak_rss_bytes"] = entry["peak_rss_bytes"]
    for qid, q in entry.get("queries", {}).items():
        if q.get("correct"):
            out[f"query.{qid}.p50_ms"] = q["p50_ms"]
            out[f"query.{qid}.p95_ms"] = q["p95_ms"]
    return out


def compare(results: dict, allowlist: dict, ratio: float = GATE_RATIO) -> list[dict]:
    rows = []
    for ds, engines in results["results"].items():
        vela = engines.get("vela")
        if not vela or vela.get("error"):
            rows.append({"key": f"{ds}.run", "vela": None, "best": None, "best_engine": None, "ratio": None,
                         "status": "fail", "why": (vela or {}).get("error", "vela did not run")})
            continue
        vm = metrics_of(vela)
        base = {name: metrics_of(e) for name, e in engines.items() if name != "vela" and not e.get("error")}
        for qid, q in vela.get("queries", {}).items():
            if not q.get("correct"):
                rows.append(_judge(f"{ds}.query.{qid}.correct", None, None, None, allowlist, ratio,
                                   forced=f"vela result wrong: {q.get('detail')}"))
        keys = sorted(set(vm) | {k for m in base.values() for k in m})
        for key in keys:
            cands = [(m[key], name) for name, m in base.items() if key in m]
            if not cands:
                continue
            best, best_name = min(cands)
            v = vm.get(key)
            if v is None:
                rows.append(_judge(f"{ds}.{key}", None, best, best_name, allowlist, ratio,
                                   forced="no correct vela measurement"))
                continue
            rows.append(_judge(f"{ds}.{key}", v, best, best_name, allowlist, ratio))
    return rows


def _judge(key, v, best, best_name, allowlist, ratio, forced=None):
    r = None if v is None or not best else v / best
    row = {"key": key, "vela": v, "best": best, "best_engine": best_name, "ratio": r}
    failing = forced is not None or (r is not None and r > ratio)
    entry = next((allowlist[p] for p in allowlist if fnmatch.fnmatchcase(key, p)), None)
    if not failing:
        row["status"] = "pass"
        if entry:
            row["why"] = "allowlisted but passing; consider removing the entry"
    elif entry and (entry.get("max_ratio") is None or (r is not None and r <= entry["max_ratio"])):
        row["status"] = "allowlisted"
        row["why"] = entry.get("reason", "")
    else:
        row["status"] = "fail"
        row["why"] = forced or (f"ratio {r:.2f} > {entry['max_ratio']} (allowlist cap)" if entry else f"ratio {r:.2f} > {ratio}")
    return row


def _fmt(v, key):
    if v is None:
        return "-"
    if key.endswith("peak_rss_bytes"):
        return f"{v / 2**20:.0f} MiB"
    if isinstance(v, float):
        return f"{v:.3g}" if v < 100 else f"{v:,.0f}"
    return str(v)


def summary_md(results: dict, rows: list[dict]) -> str:
    out = ["# Vela SOTA comparison", ""]
    m = results["meta"]
    out.append(f"- date: {m['date']}; scale: `{m['scale']}`; limits: {m['limits']}")
    out.append("- versions: " + ", ".join(f"{k} {v}" for k, v in m["versions"].items()))
    out.append("")
    for ds, engines in results["results"].items():
        info = results["datasets"][ds]
        if info.get("error") or not info.get("records"):
            out += [f"## {ds}: not run ({info.get('error', 'no records')})", ""]
            continue
        out.append(f"## {ds}: {info['records']:,} {info['unit']}s, raw {info['raw_bytes'] / 2**20:.1f} MiB "
                   f"({info['raw_bytes'] / info['records']:.0f} B/{info['unit']})")
        out.append("")
        names = list(engines)
        out.append("| metric | " + " | ".join(names) + " |")
        out.append("|---|" + "---|" * len(names))
        def row(label, fn):
            out.append(f"| {label} | " + " | ".join(fn(engines[n]) for n in names) + " |")
        def steady_bpr(e):
            if e.get("steady_state_bytes_per_record") is not None:
                return e["steady_state_bytes_per_record"]
            b = e.get("stored", {}).get("bytes_before_maintain")
            n = e.get("records")
            return b / n if b is not None and n else None

        row(f"bytes/{info['unit']} (steady-state)", lambda e: _fmt(steady_bpr(e), ""))
        row(f"bytes/{info['unit']} (post-maintain)", lambda e: _fmt(e.get("bytes_per_record"), ""))
        row("ingest CPU s / 1M", lambda e: _fmt(e.get("ingest_cpu_s_per_1M"), ""))
        row(f"{info['unit']}s / CPU-s", lambda e: _fmt(e.get("records_per_cpu_s"), ""))
        row(f"wall {info['unit']}s/s", lambda e: _fmt(e.get("wall_records_per_s"), ""))
        row("peak RSS", lambda e: _fmt(e.get("peak_rss_bytes"), "peak_rss_bytes"))
        qids = sorted({q for e in engines.values() for q in e.get("queries", {})})
        for qid in qids:
            def cell(e, qid=qid):
                q = e.get("queries", {}).get(qid)
                if not q:
                    return "-"
                mark = "" if q.get("correct") else " (wrong)"
                return f"{q['p50_ms']:.1f} / {q['p95_ms']:.1f}{mark}"
            row(f"`{qid}` p50/p95 ms", cell)
        refs = results.get("references", {}).get(ds, {})
        if refs:
            out.append("")
            out.append("Reference points (raw input): " + ", ".join(
                f"{k} {v['bytes'] / info['records']:.1f} B/{info['unit']} ({v['cpu_s']:.1f} CPU-s)" for k, v in refs.items()))
        errs = {n: e["error"] for n, e in engines.items() if e.get("error")}
        for n, e in errs.items():
            out.append(f"\n- {n} failed: {e}")
        out.append("")
    out.append("## Gate (Vela / best baseline, lower is better, limit 1.10x)")
    out.append("")
    out.append("| metric | vela | best | best engine | ratio | status |")
    out.append("|---|---|---|---|---|---|")
    for r in rows:
        ratio = "-" if r["ratio"] is None else f"{r['ratio']:.2f}"
        out.append(f"| `{r['key']}` | {_fmt(r['vela'], r['key'])} | {_fmt(r['best'], r['key'])} | "
                   f"{r['best_engine'] or '-'} | {ratio} | {r['status']} |")
    fails = [r for r in rows if r["status"] == "fail"]
    out.append("")
    out.append(f"**{len(fails)} failing, {sum(r['status'] == 'allowlisted' for r in rows)} allowlisted, "
               f"{sum(r['status'] == 'pass' for r in rows)} passing.**")
    return "\n".join(out) + "\n"


def load_allowlist(path) -> dict:
    with open(path) as f:
        doc = json.load(f)
    return doc.get("metrics", {})
