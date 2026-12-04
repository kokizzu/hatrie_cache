#!/usr/bin/env python3
"""Print concise benchmark and cleanup receipts from one evidence directory."""

from __future__ import annotations

import argparse
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    logs = sorted(args.root.glob("go-test-*.log"))
    if not logs:
        raise SystemExit(f"no Go test or benchmark logs found under {args.root}")
    for path in logs:
        print(f"LOG {path}")
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith(("command:", "Benchmark", "ok ", "FAIL", "exit_code:", "scratch_removed:", "tmp_status_exit:", "tmp_status_total:")):
                print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
