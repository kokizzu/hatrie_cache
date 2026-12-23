#!/usr/bin/env python3
"""Preview, remove, and verify explicitly selected recovery-artifact files."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import stat
import subprocess
from pathlib import Path
from typing import Any


DEFAULT_PLAN = Path("/tmp/hatrie-recovery-artifact-cleanup.plan")
TMP_ROOT = Path("/tmp").resolve()
SCHEMA_VERSION = 1


def _validate_plan_location(path: Path) -> None:
    if not path.is_absolute() or not path.name.startswith("hatrie-") or path.suffix != ".plan":
        raise ValueError("plan must be an absolute private hatrie-*.plan path under /tmp")
    try:
        path.parent.resolve(strict=True).relative_to(TMP_ROOT)
    except (OSError, ValueError) as error:
        raise ValueError("plan directory must be under /tmp") from error


def _validate_plan_file(path: Path) -> os.stat_result:
    _validate_plan_location(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("plan must be a single-link regular file")
    if info.st_uid != os.geteuid():
        raise ValueError("plan must be owned by the current user")
    if stat.S_IMODE(info.st_mode) & 0o077:
        raise ValueError("plan must be private")
    return info


def _validate_relative_path(relative: Path) -> None:
    if relative.is_absolute() or not relative.parts or relative.parts[0] != "recovery-artifacts":
        raise ValueError("selected path must be under recovery-artifacts/")
    if any(part in {"", ".", ".."} for part in relative.parts):
        raise ValueError("selected path must not contain traversal components")
    if len(relative.parts) < 2:
        raise ValueError("selected path must name a file under recovery-artifacts/")


def _path_under_root(root: Path, relative: Path) -> Path:
    _validate_relative_path(relative)
    root = root.resolve(strict=True)
    current = root
    for part in relative.parts[:-1]:
        current = current / part
        try:
            info = current.lstat()
        except FileNotFoundError:
            return current / Path(*relative.parts[len(current.relative_to(root).parts) :])
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ValueError("selected path has a symlink or non-directory parent")
    return root.joinpath(*relative.parts)


def is_tracked(root: Path, relative: Path) -> bool:
    result = subprocess.run(
        ["git", "ls-files", "--error-unmatch", "--", relative.as_posix()],
        cwd=root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    if result.returncode == 0:
        return True
    if result.returncode == 1:
        return False
    raise ValueError(f"could not verify Git tracking state for {relative}")


def describe_artifact(root: Path, relative: Path) -> dict[str, int | str]:
    path = _path_under_root(root, relative)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("selected artifact must be a single-link regular file")
    if info.st_uid != os.geteuid():
        raise ValueError("selected artifact must be owned by the current user")
    if is_tracked(root, relative):
        raise ValueError(f"refusing tracked artifact: {relative}")
    return {
        "path": relative.as_posix(),
        "device": info.st_dev,
        "inode": info.st_ino,
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "mode": stat.S_IMODE(info.st_mode),
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def _parse_paths(value: str) -> list[Path]:
    paths = [Path(item) for item in shlex.split(value)]
    if not paths:
        raise ValueError("provide at least one explicit recovery-artifact path")
    if len({path.as_posix() for path in paths}) != len(paths):
        raise ValueError("duplicate paths are not allowed")
    return paths


def plan(root: Path, relative_paths: list[Path], plan_path: Path) -> int:
    _validate_plan_location(plan_path)
    if plan_path.exists() or plan_path.is_symlink():
        raise ValueError(f"cleanup plan already exists: {plan_path}")
    if not relative_paths:
        raise ValueError("provide at least one explicit recovery-artifact path")
    if len({path.as_posix() for path in relative_paths}) != len(relative_paths):
        raise ValueError("duplicate paths are not allowed")

    root = root.resolve(strict=True)
    selected = [describe_artifact(root, relative) for relative in relative_paths]
    document = {
        "schema_version": SCHEMA_VERSION,
        "root": str(root),
        "files": selected,
    }
    encoded = (json.dumps(document, sort_keys=True, indent=2) + "\n").encode()
    descriptor = os.open(plan_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        try:
            plan_path.unlink()
        except OSError:
            pass
        raise

    for entry in selected:
        print(f"REMOVE {entry['path']} size={entry['size']} sha256={entry['sha256']}")
    print(f"Plan: {plan_path}")
    return 0


def apply(root: Path, plan_path: Path) -> int:
    _validate_plan_file(plan_path)
    document = json.loads(plan_path.read_text(encoding="utf-8"))
    root = root.resolve(strict=True)
    if (
        not isinstance(document, dict)
        or document.get("schema_version") != SCHEMA_VERSION
        or document.get("root") != str(root)
        or not isinstance(document.get("files"), list)
        or not document["files"]
    ):
        raise ValueError("cleanup plan does not match this repository")

    paths: list[tuple[Path, dict[str, Any]]] = []
    for entry in document["files"]:
        if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
            raise ValueError("cleanup plan contains an invalid file entry")
        relative = Path(entry["path"])
        current = describe_artifact(root, relative)
        if current != entry:
            raise ValueError(f"artifact changed since preview; refusing removal: {relative}")
        paths.append((_path_under_root(root, relative), entry))

    for path, entry in paths:
        path.unlink()
        print(f"Removed reviewed artifact: {entry['path']}")
    plan_path.unlink()
    print(f"Removed cleanup plan: {plan_path}")
    return 0


def verify(root: Path, relative_paths: list[Path]) -> int:
    root = root.resolve(strict=True)
    for relative in relative_paths:
        path = _path_under_root(root, relative)
        if path.exists() or path.is_symlink():
            raise ValueError(f"selected artifact still exists: {relative}")
        print(f"Verified absent: {relative.as_posix()}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("plan", "apply", "verify"))
    parser.add_argument("--plan", type=Path, default=DEFAULT_PLAN)
    parser.add_argument("--paths", default="", help="space-separated explicit repo-relative paths")
    args = parser.parse_args()
    root = Path.cwd()

    try:
        if args.mode == "plan":
            return plan(root, _parse_paths(args.paths), args.plan)
        if args.mode == "apply":
            if args.paths:
                raise ValueError("--paths is accepted only in plan and verify modes")
            return apply(root, args.plan)
        if args.plan != DEFAULT_PLAN:
            raise ValueError("--plan is accepted only in plan and apply modes")
        return verify(root, _parse_paths(args.paths))
    except (OSError, ValueError, json.JSONDecodeError) as error:
        parser.error(str(error))
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
