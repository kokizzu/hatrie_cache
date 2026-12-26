"""Check a query-local BM25 length cache without changing production files."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time


SOURCE = Path("hat/hatDataStructure/chu48_ranked_token_postings_index.go").resolve()
DIGEST = "9bdc65d04fae1cd83c49e21dad3d8f1658a006863e130a6d576e21a9374dc360"


def overlay(folder):
    raw = SOURCE.read_bytes()
    if hashlib.sha256(raw).hexdigest() != DIGEST:
        raise RuntimeError("review ranked scorer changes before running this experiment")
    text = raw.decode()
    start = text.index("func tokenPostingsBM25Score(")
    end = text.index("\n}", start) + 2
    # Keep the exhaustive test reference on the original helper.
    scorer = text[start:end]
    cached = scorer[:scorer.index("\tnormalization :=")].replace(
        "tokenPostingsBM25Score(", "fts093Score(").replace(
        "averageLength, k1, b float64", "normalization, k1 float64")
    cached += scorer[scorer.index("\tscore := 0.0"):]
    original = "\t\tscore := tokenPostingsBM25Score(index.rows[row], document, terms, queryPositions, averageLength, k1, b)"
    replacement = """\t\tif document.length != lastLength || lastLength == 0 {
            lastLength = document.length
            norm = k1 * (1 - b + b*float64(document.length)/averageLength)
            if norm <= 0 {
                norm = k1
            }
        }
        score := fts093Score(index.rows[row], document, terms, queryPositions, norm, k1)"""
    if text.count(original) != 1:
        raise RuntimeError("missing scoring site")
    text = text.replace("\theap.Init(&top)", "\theap.Init(&top)\n\tvar lastLength uint32\n\tvar norm float64")
    modified = folder / SOURCE.name
    modified.write_text(text.replace(original, replacement) + "\n" + cached + "\n")
    config = folder / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(SOURCE): str(modified)}}))
    return "-overlay=" + str(config)


def frame(binary, env):
    assembly = subprocess.check_output(
        ["go", "tool", "objdump", "-s", r"TokenPostingsIndex\)\.MatchRankedInto$", binary],
        text=True, env=env)
    match = re.search(r"PUSHQ BP\s+.*?SUBQ \$(0x[0-9a-f]+), SP", assembly, re.S)
    if not match or assembly.count("TEXT ") != 1:
        raise RuntimeError("unrecognized amd64 ranked query prologue")
    return 8 + int(match[1], 16)


def check(folder):
    env = dict(os.environ, TMPDIR=str(folder), GOTMPDIR=str(folder),
               GOCACHE=str(folder / "cache"), GOWORK="off", GOFLAGS="")
    print(subprocess.check_output(["go", "version"], env=env, text=True).strip())
    frames = {}
    for arm in ("primary", "cached"):
        start = time.monotonic()
        flags = [] if arm == "primary" else [overlay(folder)]
        binary = folder / arm
        subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary,
                        "./hat/hatDataStructure"], env=env, check=True)
        subprocess.run([binary, "-test.v", "-test.run=^Test(FTS093|CHU48RankedTokenPostingsIndex)"],
                       env=env, cwd=folder, check=True)
        frames[arm] = frame(binary, env)
        print(f"{arm} frame={frames[arm]} elapsed={time.monotonic()-start:.2f}s", flush=True)
    print("frame decision:", "reject" if frames["cached"] > frames["primary"] else "pass")


if __name__ == "__main__":
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="fts093-", dir="/tmp") as scratch:
        try:
            check(Path(scratch))
        finally:
            print(f"cleanup_preview={scratch}")
    if Path(scratch).exists():
        raise RuntimeError("scratch remains")
