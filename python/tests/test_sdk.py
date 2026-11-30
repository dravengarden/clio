import json
import os
import pathlib
import subprocess
import tempfile
import unittest

from clio_sdk import (
    EpisodeBudget,
    IngestClient,
    new_record,
    redact_str,
    sanitize_event,
    service_definition,
    validate_event,
    validate_verdict,
)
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


@unittest.skipUnless(os.environ.get("CLIO_BIN"), "CLIO_BIN not set")
class Ingest(unittest.TestCase):
    def test_round_trip(self):
        binary = os.environ["CLIO_BIN"]
        stream = os.path.join(tempfile.mkdtemp(prefix="clio-py-"), "stream")
        api = service_definition("api", {"host.name": "node-1"})
        with IngestClient(stream, binary=binary, flush_interval_s=0.05) as client:
            for i in range(10):
                self.assertTrue(client.log(api, new_record("error", "upstream timeout", {"i": i})))
            self.assertFalse(client.log(api, new_record("info", float("nan"))))
            # A definition that cannot be encoded drops only its records.
            self.assertTrue(client.log({"resource": {"attributes": {"bad": object()}}}, new_record("info", "x")))
            # A stale caller `res` is ignored.
            self.assertTrue(client.log(api, {**new_record("error", "again"), "res": 77}))
        st = client.stats()
        self.assertEqual(st.enqueued, 12)
        self.assertEqual(st.dropped, 2)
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
        self.assertEqual(len(res["records"]), 11)


if __name__ == "__main__":
    unittest.main()
