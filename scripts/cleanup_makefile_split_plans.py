#!/usr/bin/env python3
"""Preview and remove an explicit set of unchanged Makefile split plans."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import stat
from pathlib import Path
from typing import Any

TMP_ROOT = Path("/tmp")
SCHEMA_VERSION = 1


def _validate_owned_regular_file(path: Path, *, suffix: str) -> os.stat_result:
    if not path.is_absolute() or path.parent != TMP_ROOT:
        raise ValueError("selected paths must be absolute top-level /tmp paths")
    if not path.name.startswith("hatrie-makefile-") or not path.name.endswith(suffix):
        raise ValueError(f"selected path must be a private hatrie-makefile-*{suffix} file")
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("selected path must be a single-link regular file")
    if info.st_uid != os.geteuid():
        raise ValueError("selected file must be owned by this user")
    return info


def _validate_private_regular_file(path: Path, *, suffix: str) -> os.stat_result:
    info = _validate_owned_regular_file(path, suffix=suffix)
    if stat.S_IMODE(info.st_mode) & 0o077:
        raise ValueError("selected file must be private")
    return info


def describe_split_plan(path: Path) -> dict[str, int | str]:
    info = _validate_private_regular_file(path, suffix=".plan.json")
    return {
        "path": str(path),
        "device": info.st_dev,
        "inode": info.st_ino,
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "mode": stat.S_IMODE(info.st_mode),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def _validate_selection_plan(path: Path) -> os.stat_result:
    return _validate_private_regular_file(path, suffix=".plan")


def plan(selection_path: Path, paths: list[Path]) -> int:
    _validate_selection_plan_path(selection_path)
    if selection_path.exists() or selection_path.is_symlink():
        raise ValueError(f"cleanup selection already exists: {selection_path}")
    if not paths:
        raise ValueError("at least one explicit split plan path is required")
    if len({str(path) for path in paths}) != len(paths):
        raise ValueError("duplicate paths are not allowed")
    if any(path == selection_path for path in paths):
        raise ValueError("the cleanup selection cannot select itself")

    selected = [describe_split_plan(path) for path in paths]
    document = {
        "schema_version": SCHEMA_VERSION,
        "selection_path": str(selection_path),
        "files": selected,
    }
    encoded = (json.dumps(document, sort_keys=True, indent=2) + "\n").encode()
    descriptor = os.open(selection_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(encoded)
        stream.flush()
        os.fsync(stream.fileno())

    for entry in selected:
        print(f"REMOVE {entry['path']} size={entry['size']} sha256={entry['sha256']}")
    print(f"Selection plan: {selection_path}")
    return 0


def privatize_split_plan(path: Path) -> int:
    _validate_owned_regular_file(path, suffix=".plan.json")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"invalid split plan: {error}") from error
    if (
        not isinstance(document, dict)
        or document.get("operation") != "extract-section-to-include"
        or document.get("status") not in {"planned", "applied", "verified"}
        or not isinstance(document.get("source"), str)
        or not isinstance(document.get("destination"), str)
    ):
        raise ValueError("selected file is not a recognized Makefile split plan")
    os.chmod(path, 0o600, follow_symlinks=False)
    info = _validate_private_regular_file(path, suffix=".plan.json")
    print(f"Private split plan: {path} mode={stat.S_IMODE(info.st_mode):04o}")
    return 0


def _validate_selection_plan_path(path: Path) -> None:
    if not path.is_absolute() or path.parent != TMP_ROOT:
        raise ValueError("selection plan must be an absolute top-level /tmp path")
    if not path.name.startswith("hatrie-makefile-") or not path.name.endswith(".plan"):
        raise ValueError("selection plan must use a private hatrie-makefile-*.plan name")


def _load_selection(selection_path: Path) -> list[dict[str, Any]]:
    _validate_selection_plan_path(selection_path)
    _validate_selection_plan(selection_path)
    try:
        document = json.loads(selection_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        raise ValueError(f"invalid cleanup selection: {error}") from error
    if not isinstance(document, dict) or set(document) != {"schema_version", "selection_path", "files"}:
        raise ValueError("cleanup selection has an unexpected structure")
    if document["schema_version"] != SCHEMA_VERSION or document["selection_path"] != str(selection_path):
        raise ValueError("cleanup selection version or path changed")
    files = document["files"]
    if not isinstance(files, list) or not files:
        raise ValueError("cleanup selection contains no files")
    paths: set[str] = set()
    for entry in files:
        if not isinstance(entry, dict) or set(entry) != {
            "path", "device", "inode", "size", "mtime_ns", "mode", "sha256"
        }:
            raise ValueError("cleanup selection contains an invalid file record")
        if not isinstance(entry["path"], str) or entry["path"] in paths:
            raise ValueError("cleanup selection contains a duplicate or invalid path")
        paths.add(entry["path"])
    return files


def apply(selection_path: Path) -> int:
    files = _load_selection(selection_path)
    # Validate every remaining file before deleting any of them.
    for entry in files:
        path = Path(entry["path"])
        if not path.exists() and not path.is_symlink():
            continue
        if describe_split_plan(path) != entry:
            raise ValueError(f"split plan changed since preview; refusing removal: {path}")

    removed: list[str] = []
    already_absent: list[str] = []
    for entry in files:
        path = Path(entry["path"])
        if not path.exists() and not path.is_symlink():
            already_absent.append(str(path))
            continue
        if describe_split_plan(path) != entry:
            raise ValueError(f"split plan changed during cleanup; refusing removal: {path}")
        path.unlink()
        removed.append(str(path))

    selection_path.unlink()
    for path in removed:
        print(f"Removed reviewed split plan: {path}")
    for path in already_absent:
        print(f"Already absent: {path}")
    print(f"Removed selection plan: {selection_path}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("plan", "apply", "secure"))
    parser.add_argument("--plan", type=Path, help="private /tmp cleanup selection manifest")
    parser.add_argument("--paths", help="space-separated explicit split plan paths")
    args = parser.parse_args()
    try:
        if args.mode == "plan":
            if args.plan is None or not args.paths:
                raise ValueError("--plan and --paths are required for plan mode")
            return plan(args.plan, [Path(item) for item in args.paths.split()])
        if args.mode == "secure":
            if args.plan is not None or not args.paths:
                raise ValueError("secure mode requires --paths with exactly one split plan")
            paths = [Path(item) for item in args.paths.split()]
            if len(paths) != 1:
                raise ValueError("secure mode accepts exactly one split plan")
            return privatize_split_plan(paths[0])
        if args.plan is None:
            raise ValueError("--plan is required for apply mode")
        if args.paths is not None:
            raise ValueError("--paths is not accepted in apply mode; use the reviewed selection")
        return apply(args.plan)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
