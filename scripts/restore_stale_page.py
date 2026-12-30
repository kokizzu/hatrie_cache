"""Compare sorted restore page allocations in two builds with identical input."""
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time


def run(root, overlay, *flags):
    command = ["go", "test"]
    if overlay:
        command.append("-overlay=" + str(overlay))
    start = time.monotonic()
    result = subprocess.run(
        [*command, *flags, "./hat/hatCache"], text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        env=dict(os.environ, TMPDIR=str(root), GOTMPDIR=str(root), GOMAXPROCS="1"),
    )
    print("overlay" if overlay else "primary", flags[0], result.returncode,
          f"{time.monotonic() - start:.2f}s", flush=True)
    if {p.name for p in root.iterdir()} != {"snapshot.go", "overlay.json"}:
        raise SystemExit("unexpected Go test residue")
    if result.returncode:
        raise SystemExit(result.stdout)
    return result.stdout


def compare(root, overlay):
    for build in (None, overlay):
        result = run(root, build, "-run=Test(DeleteKeysNotIn|LoadSnapshot|SnapshotRoundTrip|SortedStalePage|LevelDBStoreLoad|LocalPartition.*Restore)", "-count=1", "-v")
        if "--- PASS: TestSortedStalePageParity" not in result:
            raise SystemExit("missing parity test")
    samples = {}
    for build in (None, overlay):
        output = run(root, build, "-run=^$", "-bench=^BenchmarkSortedStalePage$",
                     "-benchmem", "-benchtime=50x", "-count=5")
        for case in ("0", "1", "1024"):
            pairs = re.findall(rf"^BenchmarkSortedStalePage/stale{case}(?:-\d+)?\s+50\s+.*?\s+(\d+) B/op\s+(\d+) allocs/op", output, re.M)
            if len(pairs) != 5:
                raise SystemExit(output)
            samples[build, case] = tuple(median(map(int, col)) for col in zip(*pairs))
    for case in ("0", "1", "1024"):
        base, trial = samples[None, case], samples[overlay, case]
        print(case, "stale, median (B/op, allocs/op)", base, trial)
        if any(b > a for a, b in zip(base, trial)) or (case == "0" and trial[1] >= base[1]):
            raise SystemExit("allocation gate failed")


def main():
    source = Path("hat/hatCache/snapshot.go").resolve()
    original = source.read_text()
    start = original.index("func (ht *HatTrie) staleKeysNotInSortedPageLocked(")
    end = original.index("\n}", start)
    body = original[start:end]
    reserve = "make([]Entry, 0, limit)"
    append = "page.entries = append(page.entries, entry)"
    if body.count(reserve) != 1 or body.count(append) != 1:
        raise SystemExit("review changed page allocation before running")
    body = body.replace(reserve, "[]Entry{}").replace(
        append, "if cap(page.entries) == 0 {\n\t\t\tpage.entries = " + reserve +
        "\n\t\t}\n\t\t" + append)
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        root = Path(directory)
        trial = root / "snapshot.go"
        overlay = root / "overlay.json"
        print("Disposable fixture", root, trial, overlay, flush=True)
        trial.write_text(original[:start] + body + original[end:])
        overlay.write_text(json.dumps({"Replace": {str(source): str(trial)}}))
        compare(root, overlay)


if __name__ == "__main__":
    main()
