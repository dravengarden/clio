"""Dataset generation, download and canonicalisation.

Every dataset ends up as a *raw* file (the bytes the zstd reference points
compress) plus a stream of canonical records that the encoders turn into
OTLP protobuf requests or ClickHouse rows. Generated datasets are seeded and
their raw files are pinned by SHA-256 in ``datasets.json``; downloads are
pinned by URL and SHA-256 and are treated as untrusted data (parsed, never
executed).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import re
import shutil
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path

# All generated timestamps are offsets from this instant; loaders shift them
# so the newest record lands just before "now" on the benchmark host.
BASE_NS = 1_767_225_600 * 10**9  # 2026-01-01T00:00:00Z


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def rfc3339_ns(ns: int) -> str:
    sec, frac = divmod(ns, 10**9)
    days, rem = divmod(sec - BASE_NS // 10**9, 86400)
    hh, rem = divmod(rem, 3600)
    mm, ss = divmod(rem, 60)
    return f"2026-01-{1 + days:02d}T{hh:02d}:{mm:02d}:{ss:02d}.{frac:09d}Z"


def parse_rfc3339_ns(text: str) -> int:
    # Only the format written by rfc3339_ns (January 2026, nanoseconds, Z).
    day = int(text[8:10]) - 1
    hh, mm, ss = int(text[11:13]), int(text[14:16]), int(text[17:19])
    frac = int(text[20:29])
    return BASE_NS + ((day * 24 + hh) * 60 + mm) * 60 * 10**9 + ss * 10**9 + frac


# ---------------------------------------------------------------------------
# D1: structured logs, a port of VictoriaMetrics logs-benchmark's synthetic
# generator (internal/source/synthetic at 7f1a692). The field pool, the
# const/enum/dynamic split, stream layout (hosts x apps), level weights and
# the 22-32 app fields are kept; gofakeit's word lists are replaced by the
# small lists below, so lines are similar in shape and size, not identical.

WORDS = (
    "amber anchor apex aspen atlas aurora badger basil beacon birch bison blaze bloom boulder breeze brook "
    "cactus canyon cedar cinder cliff clover cobalt comet coral cosmos crane crest cypress delta dune eagle "
    "ember finch fern fjord flint forest fox frost garnet glacier granite grove harbor hazel heron hollow "
    "indigo iris island ivory jade jasper juniper kestrel lagoon lark laurel lotus lynx maple marble meadow "
    "mesa mist moss nectar nova oak onyx orchid otter pebble pine plume prairie quartz raven reef ridge river "
    "sage sequoia shadow sierra slate swallow spruce stone summit thistle thunder tide timber topaz tundra "
    "valley vapor violet willow wren yarrow zephyr"
).split()
APP_A = "swift bright quiet rapid lucky silver golden hidden noble clever brave happy mighty steady".split()
APP_B = "ledger relay forge pilot hub gate vault stream beacon atlas engine bridge cart mesh".split()
H_ABBR = "TCP HTTP SDD RAM GB CSS SSL AGP SQL FTP PCI AI ADP RSS XML EXE COM HDD THX SMTP SMS USB PNG JSON".split()
H_ADJ = "auxiliary primary back-end digital open-source virtual cross-platform redundant online haptic multi-byte bluetooth wireless 1080p neural optical solid state mobile".split()
H_NOUN = "driver protocol bandwidth panel microchip program port card array interface system sensor firewall hard drive pixel alarm feed monitor application transmitter bus circuit capacitor matrix".split()
H_VERB = "back up bypass hack override compress copy navigate index connect generate quantify calculate synthesize input transmit program reboot parse".split()
H_ING = "backing up bypassing hacking overriding compressing copying navigating indexing connecting generating quantifying calculating synthesizing transmitting programming parsing".split()
HACKER = [
    "If we {verb} the {noun}, we can get to the {abbr} {noun} through the {adj} {abbr} {noun}!",
    "We need to {verb} the {adj} {abbr} {noun}!",
    "Try to {verb} the {abbr} {noun}, maybe it will {verb} the {adj} {noun}!",
    "You can't {verb} the {noun} without {ing} the {adj} {abbr} {noun}!",
    "Use the {adj} {abbr} {noun}, then you can {verb} the {adj} {noun}!",
    "The {abbr} {noun} is down, {verb} the {adj} {noun} so we can {verb} the {abbr} {noun}!",
    "{ing} the {noun} won't do anything, we need to {verb} the {adj} {abbr} {noun}!",
    "I'll {verb} the {adj} {abbr} {noun}, that should {noun} the {abbr} {noun}!",
    "My {abbr} {noun} is down, our only choice is to {verb} and {verb} the {adj} {noun}!",
    "They're inside the {noun}, use the {adj} {abbr} {noun} to {verb} their {noun}!",
]
BS_V = "aggregate architect benchmark brand cultivate deliver deploy disintermediate drive e-enable embrace empower enable engage engineer enhance envisioneer evolve expedite exploit extend facilitate generate grow harness implement incentivize incubate innovate integrate iterate leverage matrix maximize mesh monetize morph optimize orchestrate productize recontextualize redefine reintermediate reinvent repurpose revolutionize scale seize strategize streamline syndicate synergize synthesize target transform transition unleash utilize visualize whiteboard".split()
BS_A = "24/7 b2b b2c back-end best-of-breed bleeding-edge bricks-and-clicks clicks-and-mortar collaborative compelling cross-media customized cutting-edge distributed dot-com dynamic e-business efficient end-to-end enterprise extensible frictionless front-end global granular holistic impactful innovative integrated interactive intuitive killer leading-edge magnetic mission-critical next-generation one-to-one open-source out-of-the-box plug-and-play proactive real-time revolutionary rich robust scalable seamless sexy sticky strategic synergistic transparent turn-key ubiquitous user-centric value-added vertical viral virtual visionary web-enabled wireless world-class".split()
BS_N = "action-items applications architectures bandwidth channels communities content convergence deliverables e-business e-commerce e-markets e-services e-tailers experiences eyeballs functionalities infomediaries infrastructures initiatives interfaces markets methodologies metrics mindshare models networks niches paradigms partnerships platforms portals relationships ROI synergies web-readiness schemas solutions supply-chains systems technologies users vortals web services".split()
TLDS = "com net org io info biz name".split()
UA_TMPL = [
    "Mozilla/5.0 (Windows NT {a}.{b}; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{c}.0.{d}.{e} Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_{a}_{b}) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/{a}.{b} Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:{c}.0) Gecko/20100101 Firefox/{c}.0",
    "Opera/9.{a} (Windows NT {b}.0; en-US) Presto/2.{d}.{e} Version/{c}.00",
    "Mozilla/5.0 (iPhone; CPU iPhone OS {a}_{b} like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148",
]
ERROR_MESSAGES = [f"{t} ({c})" for t in (
    "upstream connect error or disconnect/reset before headers", "context deadline exceeded",
    "connection refused by upstream", "database connection pool exhausted", "failed to acquire lock",
    "unexpected EOF while reading request body", "TLS handshake timeout", "permission denied on resource",
    "out of memory while decoding payload", "invalid token signature",
) for c in ("E1001", "E2002", "E3003", "E4004")]

# (name, kind, values, weights, numeric); kind: c=const, e=enum, d=dynamic
HOST_FIELDS = [
    ("zone", ["us-east1-b", "us-east1-c", "us-east1-d", "us-central1-a", "us-central1-b", "europe-west1-b", "europe-west1-c", "asia-southeast1-a"]),
    ("instance_type", ["n2d-standard-4", "n2d-standard-8", "n2d-standard-16", "n2d-highmem-8", "c2d-highcpu-16", "e2-standard-8"]),
    ("os_image", ["cos-109-lts", "cos-113-lts", "ubuntu-2204-lts", "ubuntu-2404-lts"]),
]
FIELD_POOL = [
    ("namespace", "c", "payments checkout auth search catalog media messaging analytics platform edge".split(), None, False),
    ("team", "c", "core growth sre data identity infra search media platform payments".split(), None, False),
    ("env", "c", "prod staging canary dev".split(), None, False),
    ("tier", "c", "frontend backend batch cache gateway".split(), None, False),
    ("component", "c", "api worker scheduler ui proxy consumer".split(), None, False),
    ("part_of", "c", "storefront billing identity logistics search-suite media-stack".split(), None, False),
    ("managed_by", "c", "helm argocd kustomize flux".split(), None, False),
    ("release_channel", "c", "stable beta edge".split(), None, False),
    ("app_version", "c", "1.0.3 1.4.0 2.1.7 2.3.1 3.0.2 0.9.8 4.2.0 1.12.5".split(), None, False),
    ("image_digest", "c", "a3f9c2e1 91d04b7f 5c22ae90 fe0187d3 3b6c5a12 c47e92b8".split(), None, False),
    ("build_id", "c", "2481 2513 2600 2744 2812 2901".split(), None, False),
    ("vcs_branch", "c", "main release-1.4 release-2.1 hotfix-auth".split(), None, False),
    ("runtime", "c", "go1.24 openjdk-21 python-3.12 node-22 dotnet-8 rust-1.79".split(), None, False),
    ("sdk_version", "c", "otel-1.27.0 otel-1.28.1 otel-1.30.0 otel-1.31.2".split(), None, False),
    ("service_mesh", "c", "istio linkerd none".split(), None, False),
    ("ingress_class", "c", "nginx traefik envoy none".split(), None, False),
    ("autoscaler", "c", "hpa keda none".split(), None, False),
    ("replicas", "c", "1 2 3 4 6 8".split(), None, True),
    ("cpu_request", "c", "250m 500m 1 2".split(), None, False),
    ("memory_request", "c", "256Mi 512Mi 1Gi 2Gi 4Gi".split(), None, False),
    ("storage_class", "c", "standard premium-ssd none".split(), None, False),
    ("priority_class", "c", "system-high default batch-low".split(), None, False),
    ("qos_class", "c", "Guaranteed Burstable BestEffort".split(), None, False),
    ("security_profile", "c", "restricted baseline".split(), None, False),
    ("service_account", "c", "default app-runner batch-runner ingest-sa".split(), None, False),
    ("cost_center", "c", "cc-1001 cc-1015 cc-2203 cc-3410 cc-5120".split(), None, False),
    ("criticality", "c", "p1 p2 p3 p4".split(), None, False),
    ("sla_tier", "c", "gold silver bronze".split(), None, False),
    ("on_call", "c", "platform-primary payments-primary search-primary data-primary sre-primary".split(), None, False),
    ("kafka_topic", "c", "events-orders events-users events-clicks events-payments events-audit".split(), None, False),
    ("db_pool", "c", "pg-main pg-replica mysql-main none".split(), None, False),
    ("cache_backend", "c", "redis memcached none".split(), None, False),
    ("queue_backend", "c", "kafka rabbitmq sqs none".split(), None, False),
    ("feature_set", "c", "alpha standard extended".split(), None, False),
    ("tenant_mode", "c", "shared dedicated".split(), None, False),
    ("backup_policy", "c", "hourly daily none".split(), None, False),
    ("method", "e", "GET POST PUT DELETE PATCH HEAD".split(), [70, 15, 5, 4, 3, 3], False),
    ("protocol", "e", "HTTP/1.1 HTTP/2.0 HTTP/1.0".split(), [60, 35, 5], False),
    ("status", "e", "200 301 302 400 404 500".split(), [85, 3, 3, 4, 3, 2], True),
    ("cache_status", "e", "hit miss bypass".split(), [70, 25, 5], False),
    ("retries", "e", "0 1 2".split(), [90, 8, 2], True),
    ("tls_version", "e", "TLSv1.3 TLSv1.2".split(), [85, 15], False),
    ("compression", "e", "gzip br none".split(), [60, 25, 15], False),
    ("sampled", "e", "false true".split(), [90, 10], False),
    ("content_type", "e", "application/json text/html application/x-protobuf".split(), [70, 20, 10], False),
    ("path", "d", None, None, False),
    ("ip", "d", None, None, False),
    ("user_agent", "d", None, None, False),
    ("user_id", "d", None, None, False),
    ("referer", "d", None, None, False),
    ("bytes_sent", "d", None, None, True),
    ("request_id", "d", None, None, False),
    ("span_id", "d", None, None, False),
    ("duration_ms", "d", None, None, True),
]
LEVELS, LEVEL_W = ["debug", "info", "warning", "error"], [10, 80, 7, 3]


def _weighted(r: random.Random, values, weights):
    x = r.randint(1, sum(weights))
    for v, w in zip(values, weights):
        x -= w
        if x <= 0:
            return v
    return values[-1]


def _bs(r):
    return f"{r.choice(BS_V)} {r.choice(BS_A)} {r.choice(BS_N)}"


def _dynamic(name: str, r: random.Random) -> str:
    if name == "path":
        return "".join("/" + _bs(r).replace(" ", "+").replace("/", "%2F") for _ in range(r.randint(1, 4))).lower()
    if name == "ip":
        return ".".join(str(r.randint(0, 255)) for _ in range(4))
    if name == "user_agent":
        return r.choice(UA_TMPL).format(a=r.randint(5, 15), b=r.randint(0, 9), c=r.randint(60, 130),
                                        d=r.randint(1000, 6000), e=r.randint(10, 200))
    if name == "user_id":
        return "-" if r.randint(0, 1) == 0 else f"{r.choice(WORDS)}{r.randint(1, 9999)}"
    if name == "referer":
        return f"https://www.{r.choice(BS_A)}{r.choice(WORDS)}.{r.choice(TLDS)}/{_bs(r).split()[2]}/{r.choice(BS_V)}"
    if name == "bytes_sent":
        return str(r.randint(0, 30000))
    if name == "request_id":
        b = bytearray(r.getrandbits(128).to_bytes(16, "big"))
        b[6] = (b[6] & 0x0F) | 0x40
        b[8] = (b[8] & 0x3F) | 0x80
        h = b.hex()
        return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"
    if name == "span_id":
        return f"{r.getrandbits(64):016x}"
    if name == "duration_ms":
        return str(r.randint(0, 5000))
    raise KeyError(name)


def _hacker(r: random.Random) -> str:
    t = r.choice(HACKER)
    out = []
    for part in re.split(r"(\{\w+\})", t):
        if part == "{verb}":
            out.append(r.choice(H_VERB))
        elif part == "{noun}":
            out.append(r.choice(H_NOUN))
        elif part == "{adj}":
            out.append(r.choice(H_ADJ))
        elif part == "{abbr}":
            out.append(r.choice(H_ABBR))
        elif part == "{ing}":
            out.append(r.choice(H_ING))
        else:
            out.append(part)
    s = "".join(out)
    return s[0].upper() + s[1:]


def generate_struct_logs(path: Path, lines: int, seed: int = 1, hosts: int = 125, apps: int = 40,
                         span_s: int = 3600) -> None:
    fr = random.Random(seed)
    host_names = [f"{fr.choice(WORDS)}-{i:02d}" for i in range(hosts)]
    app_names = [f"{fr.choice(APP_A)}{fr.choice(APP_B)}-{i}" for i in range(apps)]
    host_consts = [[(n, fr.choice(v)) for n, v in HOST_FIELDS] for _ in range(hosts)]
    app_consts, app_lines = [], []
    for _ in range(apps):
        n = fr.randint(22, 32)
        sel = sorted(fr.sample(range(len(FIELD_POOL)), n))
        consts, dyn = [], []
        for j in sel:
            name, kind, values, weights, numeric = FIELD_POOL[j]
            if kind == "c":
                consts.append((name, fr.choice(values), numeric))
            else:
                dyn.append(FIELD_POOL[j])
        app_consts.append(consts)
        app_lines.append(dyn)
    r = random.Random(seed + 1)
    step = span_s * 10**9 // lines
    dumps = json.dumps
    with open(path, "w", encoding="utf-8") as f:
        for i in range(lines):
            h, a = r.randrange(hosts), r.randrange(apps)
            level = _weighted(r, LEVELS, LEVEL_W)
            prio = r.randint(0, 191)
            msg = r.choice(ERROR_MESSAGES) if level == "error" else _hacker(r)
            ts = BASE_NS + i * step + r.randrange(step)
            parts = [f'"_time":"{rfc3339_ns(ts)}","host":"{host_names[h]}","app":"{app_names[a]}",'
                     f'"level":"{level}","priority":{prio},"message":{dumps(msg)}']
            for k, v in host_consts[h]:
                parts.append(f'"{k}":"{v}"')
            for k, v, numeric in app_consts[a]:
                parts.append(f'"{k}":{v}' if numeric else f'"{k}":"{v}"')
            for name, kind, values, weights, numeric in app_lines[a]:
                v = _weighted(r, values, weights) if kind == "e" else _dynamic(name, r)
                parts.append(f'"{name}":{v}' if numeric else f'"{name}":{dumps(v)}')
            f.write("{" + ",".join(parts) + "}\n")


STRUCT_RESOURCE_KEYS = ("host", "app", "zone", "instance_type", "os_image")


def struct_records(path: Path):
    """Canonical log records from the D1 raw file."""
    with open(path, encoding="utf-8") as f:
        for line in f:
            d = json.loads(line)
            res = (("service.name", d.pop("app")), ("host.name", d.pop("host")), ("zone", d.pop("zone")),
                   ("instance_type", d.pop("instance_type")), ("os_image", d.pop("os_image")))
            ts = parse_rfc3339_ns(d.pop("_time"))
            level = d.pop("level")
            body = d.pop("message")
            yield ts, res, level, body, tuple(d.items())


# ---------------------------------------------------------------------------
# D2: Loghub-2.0 text logs (Zenodo record 8275861). Only the *_full.log member
# of each archive is read, as bytes; nothing from the archive is executed.

LEVEL_RE = re.compile(rb"\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|CRITICAL|SEVERE)\b")
LEVEL_MAP = {b"TRACE": "trace", b"DEBUG": "debug", b"INFO": "info", b"WARN": "warn", b"WARNING": "warn",
             b"ERROR": "error", b"FATAL": "fatal", b"CRITICAL": "fatal", b"SEVERE": "fatal"}


def fetch(url: str, sha256: str, dest_dir: Path) -> Path:
    """Download into a new empty directory and verify the pinned checksum."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    out = dest_dir / "download.bin"
    if out.exists() and sha256_file(out) == sha256:
        return out
    if any(dest_dir.iterdir()):
        shutil.rmtree(dest_dir)
        dest_dir.mkdir(parents=True)
    tmp = dest_dir / "download.part"
    got = None
    for _attempt in range(3):  # retry truncated transfers
        req = urllib.request.Request(url, headers={"User-Agent": "vela-bench-sota"})
        with urllib.request.urlopen(req, timeout=600) as resp, open(tmp, "wb") as f:
            shutil.copyfileobj(resp, f, 1 << 20)
        got = sha256_file(tmp)
        if got == sha256:
            tmp.rename(out)
            return out
        tmp.unlink()
    raise SystemExit(f"checksum mismatch for {url}: got {got}, pinned {sha256}")


def extract_loghub(zip_path: Path, system: str, out: Path) -> None:
    member = f"{system}/{system}_full.log"
    with zipfile.ZipFile(zip_path) as z:
        names = z.namelist()
        if member not in names:
            cands = [n for n in names if n.endswith("_full.log")]
            if len(cands) != 1:
                raise SystemExit(f"{zip_path}: no unique *_full.log member: {names}")
            member = cands[0]
        with z.open(member) as src, open(out, "wb") as dst:
            shutil.copyfileobj(src, dst, 1 << 20)


def loghub_records(files: list[tuple[str, Path]], span_s: int = 3600):
    """One stream per system; timestamps spread evenly over the window in file order."""
    for system, path in files:
        with open(path, "rb") as f:
            n = sum(1 for _ in f)
        step = span_s * 10**9 // max(n, 1)
        res = (("service.name", system.lower()), ("host.name", "loghub"))
        with open(path, "rb") as f:
            for i, raw in enumerate(f):
                line = raw.rstrip(b"\r\n")
                m = LEVEL_RE.search(line, 0, 200)
                level = LEVEL_MAP[m.group(1)] if m else "info"
                yield BASE_NS + i * step, res, level, line.decode("utf-8", "replace"), ()


# ---------------------------------------------------------------------------
# D3: synthetic OTLP traces modelled on the Jaeger ClickHouse benchmark
# generator (10 services, 10 spans/trace, 11 attributes/span drawn from 97
# keys and 1,000 values) plus semantic HTTP/DB attributes, span kinds,
# log-normal durations and a 2% error rate.

TRACE_SERVICES = {
    "frontend": ["GET /", "GET /api/products", "POST /api/cart", "GET /api/recommendations", "POST /api/checkout"],
    "cart": ["GetCart", "AddItem", "EmptyCart", "redis GET", "redis SET"],
    "checkout": ["PlaceOrder", "prepareOrderItems", "chargeCard", "shipOrder"],
    "payment": ["Charge", "validateCard", "fraudCheck"],
    "shipping": ["GetQuote", "ShipOrder", "calculateRate"],
    "currency": ["Convert", "GetSupportedCurrencies"],
    "email": ["SendOrderConfirmation", "renderTemplate"],
    "recommendation": ["ListRecommendations", "getProductIds"],
    "ad": ["GetAds", "selectAds"],
    "product-catalog": ["GetProduct", "ListProducts", "SearchProducts", "postgres SELECT"],
}
ROUTES = ["/", "/api/products", "/api/cart", "/api/checkout", "/api/recommendations", "/api/ads",
          "/api/currency", "/api/shipping", "/api/data", "/api/products/{id}"]
TRACE_ERRORS = ["rpc error: code = Unavailable", "context deadline exceeded", "card declined",
                "connection reset by peer", "invalid argument"]


def generate_traces(path: Path, traces: int, seed: int = 3, spans_per_trace: int = 10, span_s: int = 3600) -> None:
    r = random.Random(seed)
    services = list(TRACE_SERVICES)
    keys = [f"app.attr_{k:02d}" for k in range(97)]
    values = [f"value-{r.getrandbits(32):08x}" for _ in range(1000)]
    hosts = {s: [f"{s}-{r.getrandbits(24):06x}" for _ in range(3)] for s in services}
    step = span_s * 10**9 // traces
    with open(path, "w", encoding="utf-8") as f:
        for t in range(traces):
            tid = f"{r.getrandbits(128):032x}"
            start = BASE_NS + t * step + r.randrange(step)
            spans = []
            for i in range(spans_per_trace):
                svc = "frontend" if i == 0 else r.choice(services[1:])
                parent = None if i == 0 else spans[r.randrange(len(spans))]
                kind = "server" if i == 0 else r.choice(["server", "client", "internal"])
                name = r.choice(TRACE_SERVICES[svc])
                p_start = start if parent is None else parent["start"]
                s_start = p_start + int(r.random() * 2_000_000)
                dur = int(math.exp(r.gauss(13.5, 1.2)))  # ~0.7 ms median
                attrs = {}
                if kind == "server" or i == 0:
                    attrs["http.request.method"] = _weighted(r, ["GET", "POST", "PUT"], [80, 15, 5])
                    attrs["http.route"] = r.choice(ROUTES)
                    attrs["http.response.status_code"] = _weighted(r, [200, 201, 400, 404, 500, 503], [85, 5, 3, 3, 2, 2])
                elif kind == "client":
                    attrs["rpc.system"] = "grpc"
                    attrs["server.address"] = f"{r.choice(services)}:8080"
                    attrs["rpc.grpc.status_code"] = _weighted(r, [0, 2, 4, 14], [95, 2, 1, 2])
                else:
                    attrs["db.system"] = r.choice(["postgresql", "redis"])
                    attrs["db.operation.name"] = r.choice(["SELECT", "INSERT", "GET", "SET"])
                    attrs["thread.id"] = r.randint(1, 64)
                for k in r.sample(keys, 11 - len(attrs)):
                    attrs[k] = r.choice(values)
                err = r.random() < 0.02
                sp = {
                    "trace_id": tid, "span_id": f"{r.getrandbits(64):016x}",
                    "parent_span_id": parent["span_id"] if parent else "",
                    "name": name, "kind": kind, "start": s_start, "end": s_start + dur,
                    "status": "error" if err else "unset", "status_message": r.choice(TRACE_ERRORS) if err else "",
                    "resource": {"service.name": svc, "service.version": "1.4.2", "host.name": r.choice(hosts[svc]),
                                 "deployment.environment.name": "prod", "telemetry.sdk.language": "go"},
                    "attributes": attrs,
                }
                spans.append(sp)
            for sp in spans:
                f.write(json.dumps(sp, separators=(",", ":")) + "\n")


def trace_records(path: Path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


# ---------------------------------------------------------------------------
# D4: node_exporter-like metrics. Each target exposes CPU (per core and
# mode), memory, load, disk, network, filesystem, softnet and process
# series with realistic dynamics (monotonic counters with jitter, slowly
# drifting gauges, integer byte counts), scraped every 15 s.

CPU_MODES = ["idle", "user", "system", "iowait", "irq", "softirq", "steal", "nice"]
MODE_SHARE = {"idle": 0.80, "user": 0.12, "system": 0.05, "iowait": 0.01, "irq": 0.002, "softirq": 0.008,
              "steal": 0.005, "nice": 0.005}
MEM_GAUGES = ["MemTotal", "MemFree", "MemAvailable", "Buffers", "Cached", "SwapTotal", "SwapFree", "Active",
              "Inactive", "Dirty", "Writeback", "Slab", "SReclaimable", "SUnreclaim", "PageTables",
              "Committed_AS", "AnonPages", "Mapped", "Shmem", "HugePages_Total"]
DISK_COUNTERS = ["reads_completed_total", "writes_completed_total", "read_bytes_total", "written_bytes_total",
                 "read_time_seconds_total", "write_time_seconds_total", "io_time_seconds_total",
                 "io_time_weighted_seconds_total", "reads_merged_total", "writes_merged_total"]
NET_COUNTERS = ["receive_bytes_total", "transmit_bytes_total", "receive_packets_total", "transmit_packets_total",
                "receive_errs_total", "transmit_errs_total", "receive_drop_total", "transmit_drop_total"]
FS_GAUGES = ["size_bytes", "free_bytes", "avail_bytes", "files", "files_free"]


@dataclass
class Series:
    name: str
    labels: tuple
    counter: bool
    value: float
    rate: float  # per second for counters, drift scale for gauges
    integer: bool


def node_series(r: random.Random, cores: int = 16) -> list[Series]:
    out: list[Series] = []
    for c in range(cores):
        for m in CPU_MODES:
            out.append(Series("node_cpu_seconds_total", (("cpu", str(c)), ("mode", m)), True,
                              r.uniform(1e5, 1e6) * MODE_SHARE[m], MODE_SHARE[m] * r.uniform(0.5, 1.5), False))
        for k in ("processed", "dropped", "times_squeezed"):
            out.append(Series(f"node_softnet_{k}_total", (("cpu", str(c)),), True, float(r.randint(0, 10**7)),
                              {"processed": 900.0, "dropped": 0.01, "times_squeezed": 0.2}[k], True))
    total = r.choice([32, 64, 128]) * 2**30
    for g in MEM_GAUGES:
        v = total if g in ("MemTotal", "SwapTotal") else total * r.uniform(0.01, 0.6)
        out.append(Series(f"node_memory_{g}_bytes", (), False, float(int(v)),
                          0.0 if g.endswith("Total") else v * 0.002, True))
    for g in ("node_load1", "node_load5", "node_load15"):
        out.append(Series(g, (), False, r.uniform(0.5, 4.0), 0.05, False))
    for dev in ("nvme0n1", "nvme1n1", "sda"):
        for k in DISK_COUNTERS:
            rate = r.uniform(10, 5000) * (4096 if "bytes" in k else 1) * (0.001 if "seconds" in k else 1)
            out.append(Series(f"node_disk_{k}", (("device", dev),), True, float(r.randint(10**6, 10**9)), rate,
                              "seconds" not in k))
    for dev in ("eth0", "eth1", "lo", "docker0"):
        for k in NET_COUNTERS:
            rate = r.uniform(1e3, 1e6) if "bytes" in k else (r.uniform(10, 1e3) if "packets" in k else 0.01)
            out.append(Series(f"node_network_{k}", (("device", dev),), True, float(r.randint(10**6, 10**10)), rate, True))
    for mp, fst in (("/", "ext4"), ("/boot", "vfat"), ("/var", "xfs"), ("/data", "xfs")):
        size = r.choice([1, 2, 4, 8]) * 2**38
        for k in FS_GAUGES:
            base = size if k == "size_bytes" else size * r.uniform(0.2, 0.8)
            out.append(Series(f"node_filesystem_{k}", (("device", "/dev/sd" + mp.strip("/")[:1]), ("fstype", fst), ("mountpoint", mp)),
                              False, float(int(base)), 0.0 if k in ("size_bytes", "files") else base * 1e-5, True))
    for name, v, rate in (("node_context_switches_total", 1e9, 2e4), ("node_intr_total", 5e9, 3e4),
                          ("node_forks_total", 1e7, 20.0)):
        out.append(Series(name, (), True, v, rate, True))
    for name, v in (("node_procs_running", 4.0), ("node_procs_blocked", 0.0), ("node_boot_time_seconds", 1.7e9),
                    ("node_entropy_available_bits", 256.0), ("node_filefd_allocated", 9000.0)):
        out.append(Series(name, (), False, v, 0.0 if "boot" in name else 1.0, True))
    return out


def generate_metrics(path: Path, targets: int, hours: float, seed: int = 4, interval_s: int = 15) -> None:
    """Raw form: Prometheus text exposition lines with millisecond timestamps."""
    r = random.Random(seed)
    tgt = [node_series(r) for _ in range(targets)]
    steps = int(hours * 3600 / interval_s)
    with open(path, "w", encoding="ascii") as f:
        for k in range(steps):
            ts_ms = BASE_NS // 10**6 + k * interval_s * 1000
            for t, series in enumerate(tgt):
                inst = f"node-{t:03d}:9100"
                for s in series:
                    if s.counter:
                        s.value += max(0.0, s.rate * interval_s * r.uniform(0.6, 1.4))
                    elif s.rate:
                        s.value = max(0.0, s.value + r.gauss(0, s.rate))
                    v = float(int(s.value)) if s.integer else round(s.value, 2)
                    lab = ",".join([f'instance="{inst}"', 'job="node"'] + [f'{a}="{b}"' for a, b in s.labels])
                    f.write(f"{s.name}{{{lab}}} {v!r} {ts_ms}\n")


SAMPLE_RE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)\{(.*)\} (\S+) (\d+)$')
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')


def metric_samples(path: Path):
    """Yield (ts_ns, instance, name, labels tuple, value)."""
    with open(path, encoding="ascii") as f:
        for line in f:
            m = SAMPLE_RE.match(line)
            labels = LABEL_RE.findall(m.group(2))
            inst = labels[0][1]
            yield int(m.group(4)) * 10**6, inst, m.group(1), tuple(labels[2:]), float(m.group(3))


def file_size(path: Path) -> int:
    return os.stat(path).st_size
