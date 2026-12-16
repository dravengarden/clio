"""Invoked by the ignored phase3_benchmark integration test on Linux."""
import json
import os
import pathlib
import resource
import subprocess
import sys
import time

binary = sys.argv[1]
indexes = [json.loads(p.read_text()) for p in pathlib.Path(".").glob("*.idx.json")]
raw = sum(m["raw_bytes"] for m in indexes) / 2**20
disk = sum(m["compressed_bytes"] for m in indexes) / 2**20
print(f"{len(indexes)} segments {raw:.2f} MiB raw {disk:.2f} MiB compressed, binary {os.stat(binary).st_size} B")
for plan, options in [
    ("scan", []),
    ("scan", ["--max-cpu-ratio", "1", "--max-read-bytes-per-sec", "4 MiB"]),
    *[("scan", ["--profile", "performance", "--max-threads", str(n)]) for n in (1, 2, 4, 8)],
    ("track", ["--profile", "performance", "--max-threads", "1"]),
]:
    start = time.monotonic()
    child = subprocess.Popen([binary, "plan", "run", "--json", "--file", plan + ".json", *options],
                             stdout=subprocess.PIPE)
    output = json.load(child.stdout)
    _, status, usage = os.wait4(child.pid, 0)
    child.returncode = os.waitstatus_to_exitcode(status)
    elapsed = time.monotonic() - start
    assert child.returncode == 0 and output["coverage"] == "complete"
    assert output["results"][0]["values"]["n"]["value"] == (480000 if plan == "scan" else 160000)
    cpu = (usage.ru_utime + usage.ru_stime) / elapsed
    print(plan, options, f"{elapsed:.3f}s {cpu:.1%} CPU {disk/elapsed:.2f} MiB/s disk "
          f"{raw/elapsed:.1f} MiB/s raw {480000/elapsed:.0f} rows/s "
          f"{usage.ru_maxrss} KiB RSS {output['throttled_ms']} ms throttled")
    if not options:
        assert cpu <= .28 and disk / elapsed <= 33
    elif options[0] == "--max-cpu-ratio":
        assert disk / elapsed <= 4.1
    else:
        assert output["throttled_ms"] == 0
