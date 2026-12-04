#!/usr/bin/env python3
"""Verify scratch owned by the current Values replay has been removed."""

from __future__ import annotations

import json
from pathlib import Path


PREFIX = "hatrie-go-test-values."
OWNED_PREFIXES = (PREFIX, "hatrie-sql-in-")
ROOT = Path("/tmp")


def main() -> int:
    remaining = sorted(
        str(path)
        for prefix in OWNED_PREFIXES
        for path in ROOT.glob(f"{prefix}*")
    )
    print(
        json.dumps(
            {
                "owned_prefix": PREFIX,
                "owned_prefixes": list(OWNED_PREFIXES),
                "remaining": remaining,
                "total": len(remaining),
            },
            indent=2,
        )
    )
    return 1 if remaining else 0


if __name__ == "__main__":
    raise SystemExit(main())
