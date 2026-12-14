"""Linux process benchmark. Pass a release clio executable. No external services."""
import collections
import grp
import gzip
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
    generation, _ = json.loads((root / "CURRENT").read_bytes())
    return json.loads((root / f"manifest-{generation}").read_bytes())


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
        resource["scopeMetrics"][0]["scope"] = {"name": "clio.pull"}
    conn = http.client.HTTPConnection("localhost", timeout=20)
    conn.sock = socket.socket(socket.AF_UNIX)
    conn.sock.settimeout(20)
    conn.sock.connect(str(sock))
    conn.request("POST", "/v1/metrics", gzip.compress(json.dumps(data).encode()), {"Content-Encoding":"gzip", "Content-Type": "application/json"})
    res = conn.getresponse()
    body = res.read()
    conn.close()
    assert res.status == 200 and b"partialSuccess" not in body, (res.status, body)


def retention_preflight():
    """Conservative lower bound for this workload and v1 writer/codec."""
    # Exclude synthetic points and churn, making the test optimistic.
    samples = 30*86400*(sum(2000/period for period in TARGETS.values()) + 500/15)
    # Stage compaction reads at most 2 MiB of previous blocks. Each JSON
    # timestamp tuple alone needs >=50 bytes with two 19-digit timestamps.
    # WAL maintenance triggers at 1 MiB decoded. Allow 100 bytes per
    # uncompressed WAL record and the entire final 500-point batch.
    max_rows = (2 << 20)//50 + (1 << 20)//100 + 500
    # Even an all-zero digest and single-digit metadata need 195 bytes.
    min_manifest = math.ceil(samples/max_rows)*195
    print("30d samples before markers", int(samples), "minimum manifest bytes",
          min_manifest, "limit", 4 << 20, "fits", min_manifest <= 4 << 20)


def benchmark(base, children):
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
    initial = manifest(root)["high"]
    launch("pull")
    rss = collections.defaultdict(list)
    latency = collections.defaultdict(list)
    peak_disk = 0
    start = time.monotonic()
    next_push = 0
    last_query = 0
    while (elapsed := time.monotonic()-start) < 92:
        if elapsed >= next_push:
            ns = time.time_ns()
            post(sock, ns, "cgroup_usage", 500)
            next_push += 15
        for name, child in children.items():
            status = Path(f"/proc/{child.pid}/status").read_text()
            assert child.poll() is None
            rss[name].append((elapsed, int(status.split("VmRSS:")[1].split()[0]),
                              int(status.split("VmHWM:")[1].split()[0])))
        try:
            peak_disk = max(peak_disk, sum(f.stat().st_size for f in root.iterdir()))
        except FileNotFoundError:
            pass  # Reclamation raced the sample.
        if elapsed >= 32 and elapsed-last_query >= 2:
            last_query = elapsed
            for profile in ["constrained", "performance"]:
                before = time.perf_counter_ns()
                result = subprocess.run([BIN, "metrics", "query", "--dir", str(root.parent),
                                         "--expr", "avg(cgroup_usage)", "--profile", profile,
                                         "--max-memory-bytes", "64MiB", "--to", str(ns//10**6+1), "--lookback", "1s"],
                                        capture_output=True)
                latency[profile].append((time.perf_counter_ns()-before)/10**6)
                assert result.returncode == 0, (result.stdout[:500], result.stderr)
                assert json.loads(result.stdout)["steps"][0]["rows"]
        time.sleep(.1)
    # Stop between scrapes so the final manifest and membership are stable.
    for _ in range(100):
        states = [json.loads((base / f"state/prometheus-{name}").read_bytes()[32:])[1]
                  for name in TARGETS]
        if all(not state["gaps"] and state["next_ms"]>time.time()*1000+300 for state in states):
            break
        time.sleep(.1)
    children["pull"].terminate()
    children["pull"].wait()
    for name, readings in rss.items():
        print(name, "steady p95 KiB", quantile([r for t,r,_ in readings if t>=32]),
              "peak KiB", max(p for _,_,p in readings))
    for name, times in latency.items():
        print(name, len(times), "query p95 ms", quantile(times))
    print("scrapes", dict(runs))
    for name in TARGETS:
        state = json.loads((base / f"state/prometheus-{name}").read_bytes()[32:])[1]
        assert state["active"] and not state["missed"] and not state["gaps"], name
    m = manifest(root)
    assert m["high"] == initial + 3500 + sum(2010*n + 10*(n-1)+1 for n in runs.values()), m["high"]
    assert not m["losses"] and not m["pruned"] and not m["damaged"], m["losses"]
    sizes = collections.Counter()
    for path in root.iterdir():
        sizes[path.name.split("-")[0]] += path.stat().st_size
    retained = sum(sizes.values())
    print("retained", retained, "samples", m["high"], "bytes/sample", retained/m["high"],
          "sampled peak disk", peak_disk, "live samples/s", (m["high"]-initial)/elapsed, dict(sizes))
    print("frames",len(m["frames"]),"missed 0 dropped 0")
    for server in servers:
        server.shutdown()


retention_preflight()
with tempfile.TemporaryDirectory() as tmp:
    processes = {}
    try:
        benchmark(Path(tmp), processes)
    finally:
        for child in reversed(processes.values()):
            child.terminate()
            child.wait()
