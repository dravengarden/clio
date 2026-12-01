import json
import os
import pathlib
import subprocess
import tempfile
import unittest

from dataclasses import dataclass
from typing import ClassVar

from clio_sdk import (
    Attributes,
    EpisodeBudget,
    LogEvent,
    Resource,
    Severity,
    Sink,
    redact_str,
    sanitize_event,
    validate_event,
    validate_verdict,
)
from clio_sdk.records import encode_attributes
from clio_sdk.ingest import version_less

FIXTURES = pathlib.Path(__file__).resolve().parents[2] / "contracts" / "fixtures"


def fixture(name):
    return json.loads((FIXTURES / name).read_text())


class SharedFixtures(unittest.TestCase):
    def test_fixtures(self):
        self.assertIsNone(validate_event(fixture("valid-event-critical.json")))
        self.assertIsNotNone(validate_event(fixture("invalid-event-empty-title.json")))
        self.assertIsNone(validate_verdict(fixture("valid-verdict.json")))

    def test_redaction_and_budget(self):
        out = redact_str("Bearer abcdefghijk12345 api_key=sk-1234567890abcdef https://user:pass@host.test/x")
        self.assertNotIn("abcdefghijk12345", out)
        self.assertNotIn("sk-1234567890abcdef", out)
        self.assertIn("https://[REDACTED]@host.test/x", out)
        ev = sanitize_event({**fixture("valid-event-critical.json"), "body": "x" * 5000})
        self.assertEqual(len(ev["body"]), 4096)
        b = EpisodeBudget(1000, 10_000, 2)
        self.assertEqual(b.admit("a", 0), "allow")
        self.assertEqual(b.admit("a", 10), "deduplicated")
        self.assertEqual(b.admit("b", 20), "allow")
        self.assertEqual(b.admit("c", 30), "quota_exceeded")
        self.assertTrue(version_less("0.1.9", "0.2.0"))
        self.assertFalse(version_less("0.2.0", "0.2.0"))


@dataclass(frozen=True)
class UpstreamTimeout(LogEvent):
    name: ClassVar[str] = "http.upstream_timeout"
    severity: ClassVar[Severity] = "error"
    route: str
    latency_ms: int

    def attributes(self) -> Attributes:
        return {"http.route": self.route, "latency_ms": self.latency_ms}


class Encoding(unittest.TestCase):
    def test_values(self):
        self.assertEqual(
            encode_attributes({"s": "x", "i": 7, "f": 1.0, "nan": float("nan"), "b": True, "raw": b"\x00\x01\x02\x03", "list": [1, 2]}),
            '{"s":"x","i":7,"f":1.0,"nan":{"@t":"f64","v":"NaN"},"b":true,"raw":{"@t":"bytes","v":"AAECAw=="},"list":[1,2]}',
        )
        self.assertIsNone(encode_attributes({"bad": None}))
        self.assertIsNone(encode_attributes({"bad": {"nested": 1}}))
        deep: object = 1
        for _ in range(9):
            deep = [deep]
        self.assertIsNone(encode_attributes({"deep": deep}))
        self.assertIsNone(encode_attributes({"big": 2**63}))
        self.assertIsNone(encode_attributes({"s": "\ud800"}))
        self.assertIsNone(encode_attributes(["not", "a", "mapping"]))  # type: ignore[arg-type]
        self.assertEqual(Resource("api", {"service.name": 7}).encode(), '{"resource":{"attributes":{"service.name":"api"}}}')
        self.assertIsNone(Resource("").encode())
        self.assertEqual(encode_attributes({"r": range(3)}), '{"r":[0,1,2]}')
        from clio_sdk.ingest import Logger
        mv = memoryview(b"abc")
        attrs = {"m": mv, "l": [1]}
        log = Logger(None, Resource("api", attrs))  # type: ignore[arg-type]
        attrs["l"].append(2)
        self.assertEqual(log.scope("http")._definition, '{"resource":{"attributes":{"m":[97,98,99],"l":[1],"service.name":"api"}},"scope":{"name":"http"}}')


@unittest.skipUnless(os.environ.get("CLIO_BIN"), "CLIO_BIN not set")
class Ingest(unittest.TestCase):
    def test_round_trip(self):
        binary = os.environ["CLIO_BIN"]
        stream = os.path.join(tempfile.mkdtemp(prefix="clio-py-"), "stream")
        with Sink(stream, binary=binary, flush_interval_s=0.05) as sink:
            api = sink.logger(Resource("api", {"host.name": "node-1"}))
            for i in range(10):
                self.assertTrue(api.error("upstream timeout", {"i": i}))
            self.assertTrue(api.event(UpstreamTimeout(route="/v1", latency_ms=900)))
            self.assertTrue(api.scope("http").info("scoped"))
            self.assertFalse(api.info("bad", {"x": object()}))
        st = sink.stats()
        self.assertEqual(st.enqueued, 12)
        self.assertEqual(st.dropped, 1)
        self.assertGreaterEqual(st.batches_ok, 1, st)
        self.assertEqual(st.batches_failed + st.batches_unknown, 0)
        out = subprocess.run(
            [binary, "query", "--dir", stream, "--filter", "resource.host.name = 'node-1'", "--json"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        res = json.loads(out)
        self.assertEqual(res["coverage"], "complete")
        self.assertEqual(len(res["records"]), 12)
        self.assertEqual(res["records"][10]["code"], "http.upstream_timeout")
        self.assertEqual(res["records"][11]["fields"]["scope.name"], "http")


if __name__ == "__main__":
    unittest.main()
