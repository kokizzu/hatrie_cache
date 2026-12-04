#!/usr/bin/env python3
"""Remove Go benchmark metadata padding from the two saved comparison logs."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOGS = (
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-benchmark.log",
    "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-benchmark.log",
)


def main() -> int:
    for relative in LOGS:
        path = ROOT / relative
        original = path.read_text()
        normalized = "\n".join(line.rstrip() for line in original.splitlines()) + "\n"
        if normalized == original:
            print(f"already clean: {relative}")
            continue
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=".benchmark-log-",
            delete=False,
        ) as staged:
            staged.write(normalized)
            staged_path = Path(staged.name)
        try:
            os.replace(staged_path, path)
        finally:
            staged_path.unlink(missing_ok=True)
        print(f"normalized trailing whitespace: {relative}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
