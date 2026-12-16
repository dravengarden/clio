"""Linux process benchmark. Pass a release vela executable. No external services."""
import collections
import concurrent.futures
import grp
import gzip
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time

os.environ.update(TOKIO_WORKER_THREADS="2", MALLOC_ARENA_MAX="1", MALLOC_TRIM_THRESHOLD_="65536", MALLOC_MMAP_THRESHOLD_="65536")
BIN = str(Path(sys.argv[1]).resolve())
SEED = 731
TARGETS = dict(host=15, unit=30, database=30, network=15, disk=30)
runs = collections.Counter()


class Exporter(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        name = self.server.target
        runs[name] += 1
        tick = runs[name]
        # Capture numeric pressure only. No identifiers leave the host.
        pressure = Path("/proc/pressure/cpu").read_text().split()[1].split("=")[1]
        body = [f"cpu_pressure {pressure}"]
        for i in range(2000):
            generation = tick % 2 if i < 10 else 0
            labels = (f'instance="node",zone="a",slot="{i}",pool="{i%16}",'
                      f'generation="{generation}"')
            body.append(f'{name}_usage{{{labels}}} {(SEED*i+tick)%1000/10}')
        data = ("\n".join(body) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def manifest(root):
    for _ in range(3):
        generation, digest = json.loads((root / "CURRENT").read_bytes())
        try:
            data = (root / f"manifest-{generation}").read_bytes()
        except FileNotFoundError:
            continue
        assert list(hashlib.sha256(data).digest()) == digest
        return json.loads(data)
    raise RuntimeError("manifest changed repeatedly")


def quantile(samples):
    return sorted(samples)[math.ceil(len(samples)*.95)-1]


def post(sock, ns, name, count, start=0, target=None):
    points = [{"timeUnixNano": str(ns), "asInt": str((SEED*i+ns//10**9)%1000),
               "attributes": [{"key": "slot", "value": {"stringValue": str(i)}}]}
              for i in range(start, start+count)]
    if target:
        # Reuse live label sets instead of interning a second, unrelated
        # population of historical series in the writer catalog.
        for i, point in enumerate(points, start):
            for key, value in dict(target_id=target, instance="node", zone="a",
                                   pool=str(i%16), generation="0").items():
                point["attributes"].append({"key": key, "value": {"stringValue": value}})
    metric = {"name": name, "gauge": {"dataPoints": points}}
    data = {"resourceMetrics": [{"scopeMetrics": [{"metrics": [metric]}]}]}
    if target:
        resource = data["resourceMetrics"][0]
        resource["resource"] = {"attributes": [{"key": "service.name",
                                               "value": {"stringValue": "prometheus"}}]}
        resource["scopeMetrics"][0]["scope"] = {"name": "vela.pull"}
    conn = http.client.HTTPConnection("localhost", timeout=20)
    conn.sock = socket.socket(socket.AF_UNIX)
    conn.sock.settimeout(20)
    conn.sock.connect(str(sock))
    conn.request("POST", "/v1/metrics", gzip.compress(json.dumps(data).encode()), {"Content-Encoding":"gzip", "Content-Type": "application/json"})
    res = conn.getresponse()
    body = res.read()
    conn.close()
    assert res.status == 200 and b"partialSuccess" not in body, (res.status, body)


def query(root, profile, ns):
    before = time.perf_counter_ns()
    result = subprocess.run(
        [BIN, "metrics", "query", "--dir", str(root.parent),
         "--expr", "avg(cgroup_usage)", "--profile", profile,
         "--max-memory-bytes", "32MiB", "--to", str(ns//10**6+1), "--lookback", "1s"],
        capture_output=True, env=dict(os.environ, VELA_METRIC_SIZING="1"))
    ms = (time.perf_counter_ns()-before)/10**6
    assert result.returncode == 0, (result.stdout[:500], result.stderr)
    answer = json.loads(result.stdout)
    assert answer["coverage"] == "complete" and not answer["truncated"]
    step, = answer["steps"]
    row, = step["rows"]
    point, = row["samples"]
    expected = sum((SEED*i+ns//10**9)%1000 for i in range(500))/500
    assert math.isclose(point["value"], expected, abs_tol=1e-9)
    stats = json.loads(result.stderr)
    assert 0 < stats["charged"] <= 32 << 20 and stats["read"] > 0
    return ms, stats["charged"], stats["read"]


def benchmark(base, children, pool):
    sock = base / "run/sock"
    root = base / "data/raw-metrics-v1"
    servers = []
    group = grp.getgrgid(os.getgid()).gr_name
    (base / "serve.toml").write_text(f"""machine='node'
[server]
max_request_bytes="16 MiB"
unix_socket='{sock}'
unix_socket_group='{group}'
[storage]
data_dir='{base}/data'
global_max_bytes='160 GiB'
[signals.metrics]
max_age='30d'
max_bytes='128 GiB'
""")
    config = f"socket='{sock}'\nstate_dir='{base}/state'\n"
    for name, period in TARGETS.items():
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Exporter)
        server.target = name
        servers.append(server)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        config += f"""[[prometheus]]
id='{name}'
url='http://127.0.0.1:{server.server_port}/metrics'
interval_ms={period*1000}
timeout_ms=10000
"""
    (base / "pull.toml").write_text(config)

    def launch(mode):
        children[mode] = subprocess.Popen([BIN, mode, "--config", f"{mode}.toml"], cwd=base)

    launch("serve")
    for _ in range(300):
        if sock.exists():
            break
        assert children["serve"].poll() is None
        time.sleep(.02)
    # Thirty historical daily cohorts. This measures sparse preload only.
    now = time.time_ns()
    start = time.monotonic()
    for day in reversed(range(30)):
        for index, name in enumerate(TARGETS):
            for offset in range(0, 2000, 500):
                post(sock, now-(day*86400+85800-index*30)*10**9,
                     name+"_usage", 500, offset, name)
    print("preload samples/s", 300000/(time.monotonic()-start), flush=True)
    snapshot = manifest(root)
    initial = snapshot["high"]
    assert initial == 300000
    first_ms = time.time_ns()//10**6
    launch("pull")
    rss = collections.defaultdict(list)
    latency = collections.defaultdict(list)
    peak_disk = 0
    start = time.monotonic()
    next_push = 0
    next_query = 32
    next_rss = 0
    while (elapsed := time.monotonic()-start) < 92:
        if elapsed >= next_push:
            ns = time.time_ns()
            post(sock, ns, "cgroup_usage", 500)
            next_push += 15
        if elapsed >= next_rss:
            assert elapsed < next_rss+1
            next_rss += 1
            for name, child in children.items():
                status = Path(f"/proc/{child.pid}/status").read_text()
                assert child.poll() is None
                rss[name].append((elapsed, int(status.split("VmRSS:")[1].split()[0]),
                                  int(status.split("VmHWM:")[1].split()[0])))
        try:
            peak_disk = max(peak_disk, sum(f.stat().st_size for f in root.iterdir()))
        except FileNotFoundError:
            pass  # Reclamation raced the sample.
        if elapsed >= next_query:
            next_query += 2
            for profile in ["constrained", "performance"]:
                latency[profile].append(pool.submit(query, root, profile, ns))
        time.sleep(.1)
    # Stop between scrapes so the final manifest and membership are stable.
    for _ in range(100):
        states = [json.loads((base / f"state/prometheus-{name}").read_bytes()[32:])[1]
                  for name in TARGETS]
        if all(not state["gaps"] and state["next_ms"]>time.time()*1000+300 for state in states):
            break
        time.sleep(.1)
    else:
        raise RuntimeError("scrapes did not settle")
    children["pull"].terminate()
    children["pull"].wait()
    for name, readings in rss.items():
        print(name, "steady p95 KiB", quantile([r for t,r,_ in readings if t>=32]),
              "peak KiB", max(p for _,_,p in readings))
    assert next_push == 105 and next_rss == 92 and next_query == 92
    assert quantile([r for t,r,_ in rss["serve"] if t>=32]) <= 40*1024
    for name, futures in latency.items():
        times, charged, reads = zip(*(f.result() for f in futures))
        print(name, len(times), "query p95 ms", quantile(times),
              "charged peak", max(charged), "read p95", quantile(reads), "read peak", max(reads))
    print("scrapes", dict(runs))
    for name in TARGETS:
        state = json.loads((base / f"state/prometheus-{name}").read_bytes()[32:])[1]
        interval = TARGETS[name]*1000
        phase = int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big") % interval
        first = first_ms + (phase-first_ms) % interval
        assert state["next_ms"] == first + runs[name]*interval, (name, runs, state["next_ms"], first)
        assert state["active"] and not state["missed"] and not state["gaps"], name
    m = manifest(root)
    assert m["high"] == initial + 3500 + sum(2010*n + 10*(n-1)+1 for n in runs.values()), m["high"]
    assert not m["losses"] and not m["pruned"] and not m["damaged"], m["losses"]
    high = 0
    for frame in sorted(m["frames"], key=lambda f: f["first"]):
        assert frame["first"] == high + 1 and frame["last"] == high + frame["count"]
        high = frame["last"]
    assert high == m["high"]
    promoted = [f for f in m["frames"] if (f.get("level") or 0) > 0
                and f["generation"] > snapshot["generation"]]
    assert promoted, "no concurrent L1 or L2 publication"
    print("new promoted frames", len(promoted))
    sizes = collections.Counter()
    for path in root.iterdir():
        sizes[path.name.split("-")[0]] += path.stat().st_size
    retained = sum(sizes.values())
    print("retained", retained, "samples", m["high"], "bytes/sample", retained/m["high"],
          "sampled peak disk", peak_disk, "live samples/s", (m["high"]-initial)/elapsed, dict(sizes))
    print("frames",len(m["frames"]),"missed 0 dropped 0")
    for server in servers:
        server.shutdown()


if not __debug__:
    raise RuntimeError("enable Python assertions")
density = subprocess.run(["cargo", "test", "--release", "-p", "vela-fs", "--lib",
                "raw::writer::density::full_density", "--", "--exact", "--ignored", "--nocapture"],
               cwd=Path(__file__).resolve().parents[3], check=True, stdout=subprocess.PIPE,
               env={k: v for k, v in os.environ.items() if k != "VELA_DENSITY_DAY"})
print(density.stdout.decode(), flush=True)
assert b"base 1296000000 extras" in density.stdout
with tempfile.TemporaryDirectory() as tmp, concurrent.futures.ThreadPoolExecutor(12) as pool:
    processes = {}
    try:
        benchmark(Path(tmp), processes, pool)
    finally:
        for child in reversed(processes.values()):
            child.terminate()
            child.wait()
