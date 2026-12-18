"""System launchers, resource accounting and OTLP/HTTP loaders.

Every server runs in its own transient systemd user scope with the same
``CPUQuota`` and ``MemoryMax`` and is pinned with ``taskset`` to the same CPU
set. CPU time comes from the scope's ``cpu.stat`` (it includes background
merges); peak RSS is the largest resident set seen for the scope's processes.
"""

from __future__ import annotations

import http.client
import json
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

from . import encode


@dataclass
class Limits:
    cpus: str = "0-3"
    cpu_quota_pct: int = 400
    memory_max: str = "8G"
    use_scope: bool = True

    @property
    def cores(self) -> int:
        n = 0
        for part in self.cpus.split(","):
            a, _, b = part.partition("-")
            n += int(b or a) - int(a) + 1
        return n


def _env() -> dict:
    env = dict(os.environ)
    env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    return env


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try:
                total += os.lstat(os.path.join(root, f)).st_size
            except FileNotFoundError:
                pass
    return total


class Server:
    """A process in a resource-limited scope."""

    def __init__(self, name: str, argv: list[str], workdir: Path, limits: Limits, env: dict | None = None):
        self.name = name
        self.workdir = workdir
        self.limits = limits
        self.unit = f"vela-bench-{name}-{os.getpid()}-{int(time.time())}"
        cmd = ["taskset", "-c", limits.cpus] + argv
        if limits.use_scope:
            cmd = ["systemd-run", "--user", "--scope", "--quiet", "--collect", f"--unit={self.unit}",
                   "-p", f"CPUQuota={limits.cpu_quota_pct}%", "-p", f"MemoryMax={limits.memory_max}",
                   "-p", "MemorySwapMax=0", "--"] + cmd
        self.log = open(workdir / f"{name}.log", "ab")
        e = _env()
        if env:
            e.update(env)
        self.proc = subprocess.Popen(cmd, cwd=workdir, stdout=self.log, stderr=subprocess.STDOUT, env=e,
                                     start_new_session=True)
        self.cgroup = None
        self._peak_rss = 0
        self._stop = threading.Event()
        for _ in range(100):
            if self.proc.poll() is not None:
                raise RuntimeError(f"{name} exited early; see {workdir / (name + '.log')}")
            cg = self._read_cgroup()
            if cg and (not limits.use_scope or cg.endswith(self.unit + ".scope")):
                self.cgroup = cg
                break
            time.sleep(0.05)
        self._mon = threading.Thread(target=self._monitor, daemon=True)
        self._mon.start()

    def _read_cgroup(self):
        try:
            with open(f"/proc/{self.proc.pid}/cgroup") as f:
                rel = f.read().strip().split("::", 1)[1]
            return "/sys/fs/cgroup" + rel
        except (FileNotFoundError, IndexError, ProcessLookupError):
            return None

    def pids(self) -> list[int]:
        if self.limits.use_scope and self.cgroup:
            try:
                with open(os.path.join(self.cgroup, "cgroup.procs")) as f:
                    return [int(x) for x in f.read().split()]
            except FileNotFoundError:
                return []
        return [self.proc.pid]

    def _rss(self, key="VmRSS") -> int:
        total = 0
        for pid in self.pids():
            try:
                with open(f"/proc/{pid}/status") as f:
                    for line in f:
                        if line.startswith(key + ":"):
                            v = int(line.split()[1]) * 1024
                            total = max(total, v) if key == "VmHWM" else total + v
            except (FileNotFoundError, ProcessLookupError):
                pass
        return total

    def _monitor(self):
        while not self._stop.is_set():
            self._peak_rss = max(self._peak_rss, self._rss(), self._rss("VmHWM"))
            self._stop.wait(0.25)

    def peak_rss(self) -> int:
        return max(self._peak_rss, self._rss("VmHWM"))

    def cpu_seconds(self) -> float:
        if self.limits.use_scope and self.cgroup:
            with open(os.path.join(self.cgroup, "cpu.stat")) as f:
                for line in f:
                    if line.startswith("usage_usec"):
                        return int(line.split()[1]) / 1e6
        with open(f"/proc/{self.proc.pid}/stat") as f:
            parts = f.read().rsplit(")", 1)[1].split()
        return (int(parts[11]) + int(parts[12])) / os.sysconf("SC_CLK_TCK")

    def memory_peak(self) -> int | None:
        try:
            with open(os.path.join(self.cgroup, "memory.peak")) as f:
                return int(f.read())
        except (OSError, TypeError, ValueError):
            return None

    def settle(self, idle_cores: float = 0.03, quiet_s: float = 5.0, timeout_s: float = 600.0) -> float:
        """Wait until the scope burns less than ``idle_cores`` for ``quiet_s``."""
        t0 = time.monotonic()
        last_cpu, last_t, quiet_since = self.cpu_seconds(), time.monotonic(), None
        while time.monotonic() - t0 < timeout_s:
            time.sleep(1.0)
            cpu, now = self.cpu_seconds(), time.monotonic()
            rate = (cpu - last_cpu) / (now - last_t)
            last_cpu, last_t = cpu, now
            if rate < idle_cores:
                quiet_since = quiet_since or now
                if now - quiet_since >= quiet_s:
                    return now - t0
            else:
                quiet_since = None
        return time.monotonic() - t0

    def stop(self, timeout: float = 120.0) -> None:
        self._stop.set()
        if self.proc.poll() is None:
            for pid in self.pids() or [self.proc.pid]:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            try:
                self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                for pid in self.pids() or [self.proc.pid]:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                self.proc.wait(30)
        # Wait for helper processes (e.g. forked watchdogs) to leave the scope.
        for _ in range(100):
            if not self.pids():
                break
            time.sleep(0.1)
        self.log.close()


def wait_http(server: Server, url: str, timeout: float = 120.0, expect=(200,)) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if server.proc.poll() is not None:
            raise RuntimeError(f"{server.name} exited with {server.proc.returncode}; see {server.workdir / (server.name + '.log')}")
        try:
            with urllib.request.urlopen(url, timeout=2) as r:
                if r.status in expect:
                    return
        except Exception:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"timeout waiting for {url}")


def request(method: str, url: str, body: bytes | None = None, headers: dict | None = None, timeout: float = 600):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()


@dataclass
class LoadResult:
    wall_s: float = 0.0
    requests: int = 0
    retries: int = 0
    errors: list = field(default_factory=list)
    latencies_ms: list = field(default_factory=list)


def load_shards(port: int, path: str, shards: list[str], headers: dict) -> LoadResult:
    """Replay request shards over keep-alive connections, one per shard."""
    res = LoadResult()
    lock = threading.Lock()

    def run(shard):
        try:
            _run(shard)
        except Exception as e:  # noqa: BLE001
            with lock:
                res.errors.append(f"loader: {type(e).__name__}: {e}")

    def _run(shard):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
        lat, n, retries = [], 0, 0
        for body in encode.read_shard(shard):
            for attempt in range(60):
                t = time.perf_counter()
                try:
                    conn.request("POST", path, body=body, headers=headers)
                    r = conn.getresponse()
                    data = r.read()
                except (http.client.HTTPException, OSError) as e:
                    conn.close()
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
                    retries += 1
                    if attempt == 59:
                        with lock:
                            res.errors.append(str(e))
                    time.sleep(0.5)
                    continue
                if r.status in (429, 503):
                    retries += 1
                    time.sleep(0.2 * (attempt + 1))
                    continue
                if r.status >= 300:
                    with lock:
                        res.errors.append(f"{r.status}: {data[:300]!r}")
                break
            lat.append((time.perf_counter() - t) * 1000)
            n += 1
        conn.close()
        with lock:
            res.requests += n
            res.retries += retries
            res.latencies_ms.extend(lat)

    t0 = time.perf_counter()
    threads = [threading.Thread(target=run, args=(s,)) for s in shards]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    res.wall_s = time.perf_counter() - t0
    return res


def version(argv: list[str]) -> str:
    try:
        out = subprocess.run(argv, capture_output=True, text=True, timeout=60)
        text = (out.stdout or out.stderr).strip().splitlines()
        if text:
            return text[0]
    except Exception:  # noqa: BLE001
        pass
    # Fall back to the Nix store package name (`<hash>-<name>-<version>`).
    real = Path(shutil.which(argv[0]) or argv[0]).resolve()
    for part in real.parts:
        if part.count("-") >= 2 and len(part.split("-", 1)[0]) == 32:
            return part.split("-", 1)[1]
    return "unknown"


def free_port() -> int:
    import socket

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def rmtree(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def get_json(url: str, timeout: float = 600):
    _, body = request("GET", url, timeout=timeout)
    return json.loads(body)


def post_form(url: str, params: dict, timeout: float = 600):
    _, body = request("POST", url, urllib.parse.urlencode(params).encode(),
                   {"Content-Type": "application/x-www-form-urlencoded"}, timeout)
    return body
