#!/usr/bin/env python3
"""Preview and remove one unchanged private patch file from /tmp."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
from pathlib import Path


DEFAULT_PLAN = Path("/tmp/hatrie-optimization-stage-patch-cleanup.plan")
TMP_ROOT = Path("/tmp")


def validate_plan_path(path: Path) -> None:
    if not path.is_absolute() or path.parent != TMP_ROOT:
        raise ValueError("plan path must be an absolute top-level /tmp path")
    if not path.name.startswith("hatrie-") or path.suffix != ".plan":
        raise ValueError("plan path must use the private hatrie-*.plan name")


def describe_patch(path: Path) -> dict[str, int | str]:
    if not path.is_absolute() or path.parent != TMP_ROOT:
        raise ValueError("patch path must be an absolute top-level /tmp path")
    if not path.name.startswith("hatrie-") or path.suffix != ".patch":
        raise ValueError("only private hatrie-*.patch files can be selected")
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("selected path must be a regular file, not a symlink or directory")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "sha256": digest,
    }


def plan(path: Path, plan_path: Path) -> int:
    validate_plan_path(plan_path)
    if plan_path.exists():
        raise ValueError(f"cleanup plan already exists: {plan_path}")
    selection = describe_patch(path)
    descriptor = os.open(plan_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as plan_file:
        plan_file.write(json.dumps(selection, sort_keys=True) + "\n")
    print(f"REMOVE {selection['path']} size={selection['size']} sha256={selection['sha256']}")
    print(f"Plan: {plan_path}")
    return 0


def apply(path: Path, plan_path: Path) -> int:
    validate_plan_path(plan_path)
    if not stat.S_ISREG(plan_path.lstat().st_mode):
        raise ValueError("cleanup plan must be a regular file, not a symlink or directory")
    selection = json.loads(plan_path.read_text(encoding="utf-8"))
    if selection.get("path") != str(path):
        raise ValueError("cleanup plan does not select the requested patch path")
    current = describe_patch(path)
    if current != selection:
        raise ValueError("patch changed since preview; refusing removal")
    path.unlink()
    plan_path.unlink()
    print(f"Removed reviewed patch: {path}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("plan", "apply"))
    parser.add_argument("--path", type=Path, required=True)
    parser.add_argument("--plan", type=Path, default=DEFAULT_PLAN)
    args = parser.parse_args()

    try:
        if args.mode == "plan":
            return plan(args.path, args.plan)
        return apply(args.path, args.plan)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        parser.error(str(error))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
