#!/usr/bin/env python3
"""Restore the reviewed historical Values contract fixture without clobbering work."""

from __future__ import annotations

import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMMIT = "6331e141980496c6fc419294fc416a58f98ab4a8"
SOURCE = "hat/hatCommand/wire_values_test.go"
DEST = ROOT / SOURCE
REQUIRED = (
    "TestFillCacheCommandRequestProtoReusesBoundedValuesBacking",
    "TestReleaseCommandRequestProtoRetainsBoundedValuesAndClearsReferences",
    "TestPooledCommandRequestValuesParityAndErrorRecovery",
    "TestCommandRequestBodyProtobufValuesErrorRecovery",
)


def main() -> int:
    result = subprocess.run(
        ["git", "show", f"{COMMIT}:{SOURCE}"], cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    if result.returncode:
        raise SystemExit(f"cannot read reviewed fixture: {result.stderr.strip()}")
    content = result.stdout
    missing = [name for name in REQUIRED if name not in content]
    if missing:
        raise SystemExit(f"historical fixture is incomplete: {', '.join(missing)}")
    if DEST.exists():
        if DEST.read_text() == content:
            print(f"fixture already matches {COMMIT}:{SOURCE}; unchanged")
            return 0
        raise SystemExit(f"refusing to overwrite existing file: {DEST.relative_to(ROOT)}")

    DEST.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=DEST.parent, prefix=".wire-values-",
        delete=False,
    ) as staged:
        staged.write(content)
        staged_path = Path(staged.name)
    try:
        staged_path.replace(DEST)
    finally:
        staged_path.unlink(missing_ok=True)
    print(f"restored {SOURCE} from {COMMIT}; bytes={DEST.stat().st_size}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
