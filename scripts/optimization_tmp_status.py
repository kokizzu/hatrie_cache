#!/usr/bin/env python3
"""Verify scratch owned by the current Values replay has been removed."""

from __future__ import annotations

import json
from pathlib import Path


PREFIX = "hatrie-go-test-values."
ROOT = Path("/tmp")


def main() -> int:
    remaining = sorted(str(path) for path in ROOT.glob(f"{PREFIX}*"))
    print(json.dumps({"owned_prefix": PREFIX, "remaining": remaining, "total": len(remaining)}, indent=2))
    return 1 if remaining else 0


if __name__ == "__main__":
    raise SystemExit(main())
