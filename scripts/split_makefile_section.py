#!/usr/bin/env python3
"""Plan, extract, and verify one ordered Makefile section as an include."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import sys
import argparse
from pathlib import Path


DEFAULT_SOURCE = Path("Makefile")
ROOT = DEFAULT_SOURCE
DEFAULT_PLAN = Path("recovery-artifacts/makefile-split-c015-20261204/plan.json")
DEFAULT_HEADING = b"# c015-simd-targets"
DEFAULT_DESTINATION = Path("make/c015-simd.mk")
DEFAULT_INCLUDE_LINE = "include make/c015-simd.mk"
DEFAULT_PREVIEW_TARGET = "test-c015"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def normalize_section(section: bytes) -> tuple[bytes, bytes]:
    module = section
    separator = b""
    while module.endswith(b"\n\n"):
        module = module[:-1]
        separator += b"\n"
    return module, separator


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as temp:
        temp_path = Path(temp.name)
        temp.write(data)
        temp.flush()
        os.fsync(temp.fileno())
    os.replace(temp_path, path)


def selected_span(lines: list[bytes], heading: bytes, end_anchor: bytes | None = None) -> tuple[int, int]:
    matches = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == heading]
    if len(matches) != 1:
        raise SystemExit(f"expected one {heading.decode()} heading, found {len(matches)}")
    start = matches[0]
    if end_anchor is not None:
        ends = [i for i, line in enumerate(lines) if line.rstrip(b"\r\n") == end_anchor]
        if len(ends) != 1:
            raise SystemExit(f"expected one {end_anchor.decode()} end anchor, found {len(ends)}")
        if ends[0] <= start:
            raise SystemExit("end anchor must follow the selected section heading")
        return start, ends[0]

    def is_heading(index: int) -> bool:
        line = lines[index]
        if not line.startswith(b"# ") or len(line) > 122:
            return False
        if index > 0 and lines[index - 1].strip():
            return False
        if index + 1 < len(lines) and lines[index + 1].startswith(b"#"):
            return False
        return True

    next_heading = next(
        (i for i in range(start + 1, len(lines)) if is_heading(i)),
        len(lines),
    )
    return start, next_heading


def target_preview(section: bytes) -> list[str]:
    target_pattern = re.compile(rb"^([^#\t\s][^\r\n]*?)\s*::?\s*(?:[^=].*)?$")
    result: list[str] = []
    for line in section.splitlines():
        match = target_pattern.match(line)
        if match:
            result.append(match.group(1).decode("utf-8", errors="replace").strip())
    return result


def recipe_preview(section: bytes, target_name: bytes) -> list[bytes]:
    lines = section.splitlines()
    for index, line in enumerate(lines):
        if line.rstrip().startswith(target_name + b":"):
            result = [line]
            for following in lines[index + 1 : index + 18]:
                if following.startswith(b"\t") or not following.strip():
                    result.append(following)
                else:
                    break
            return result
    return []


def make_plan(
    plan_path: Path,
    heading: bytes,
    destination: Path,
    include_line: str,
    preview_target: str,
    end_anchor: bytes | None = None,
) -> dict[str, object]:
    original = ROOT.read_bytes()
    lines = original.splitlines(keepends=True)
    start, end = selected_span(lines, heading, end_anchor)
    section = b"".join(lines[start:end])
    module, separator = normalize_section(section)
    plan = {
        "operation": "extract-section-to-include",
        "status": "planned",
        "source": str(ROOT),
        "source_sha256": digest(original),
        "source_line_count": len(lines),
        "start_line": start + 1,
        "end_line": end,
        "end_anchor": end_anchor.decode() if end_anchor is not None else None,
        "section_sha256": digest(section),
        "section_line_count": end - start,
        "module_sha256": digest(module),
        "module_line_count": len(module.splitlines()),
        "separator_newlines": len(separator),
        "destination": str(destination),
        "include_line": include_line,
    }
    if plan_path.exists():
        raise SystemExit(f"refusing to overwrite existing split plan: {plan_path}")
    plan_path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(plan_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
        stream.write(json.dumps(plan, indent=2) + "\n")
    names = target_preview(section)
    print(f"planned {ROOT}:{start + 1}-{end} ({end - start} lines)")
    if end_anchor is not None:
        print(f"end anchor: {end_anchor.decode()}")
    print(f"destination: {destination}")
    print(f"source sha256: {plan['source_sha256']}")
    print(f"section sha256: {plan['section_sha256']}")
    print(f"module sha256: {plan['module_sha256']}; separator newlines: {plan['separator_newlines']}")
    print(f"target definitions found: {len(names)}")
    print("first target lines:")
    for name in names[:12]:
        print(f"  {name}")
    recipe = recipe_preview(section, preview_target.encode())
    if recipe:
        print(f"{preview_target} recipe preview:")
        for line in recipe:
            print(f"  {line.decode('utf-8', errors='replace')}")
    print(f"plan: {plan_path}")
    return plan


def load_plan(plan_path: Path) -> dict[str, object]:
    return json.loads(plan_path.read_text(encoding="utf-8"))


def apply_plan(plan_path: Path) -> None:
    plan = load_plan(plan_path)
    original = ROOT.read_bytes()
    if digest(original) != plan["source_sha256"]:
        raise SystemExit("Makefile changed after preview; regenerate and review the split plan")
    lines = original.splitlines(keepends=True)
    start = int(plan["start_line"]) - 1
    end = int(plan["end_line"])
    section = b"".join(lines[start:end])
    if digest(section) != plan["section_sha256"]:
        raise SystemExit("selected Makefile section no longer matches the reviewed plan")
    destination = Path(str(plan["destination"]))
    if destination.exists():
        raise SystemExit(f"refusing to overwrite existing module: {destination}")
    module, separator = normalize_section(section)
    include_line = (str(plan["include_line"]) + "\n").encode()
    new_root = b"".join(lines[:start]) + include_line + separator + b"".join(lines[end:])
    atomic_write(destination, module)
    atomic_write(ROOT, new_root)
    plan["status"] = "applied"
    plan_path.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    print(f"extracted {plan['section_line_count']} lines into {destination}")


def normalize_applied(plan_path: Path) -> None:
    plan = load_plan(plan_path)
    module_path = Path(str(plan["destination"]))
    module = module_path.read_bytes()
    module_hash = digest(module)
    if module_hash == plan["section_sha256"]:
        normalized, separator = normalize_section(module)
    elif module_hash == plan.get("module_sha256"):
        normalized = module
        separator = b"\n" * int(plan.get("separator_newlines", 0))
    else:
        raise SystemExit("existing module no longer matches the reviewed section or normalized module")
    lines = ROOT.read_bytes().splitlines(keepends=True)
    include_line = (str(plan["include_line"]) + "\n").encode()
    positions = [i for i, line in enumerate(lines) if line == include_line]
    if len(positions) != 1:
        raise SystemExit(f"expected one include line, found {len(positions)}")
    index = positions[0]
    suffix = index + 1
    for _ in range(int(plan.get("separator_newlines", 0))):
        if suffix >= len(lines) or lines[suffix] != b"\n":
            raise SystemExit("root Makefile no longer contains the planned blank separator")
        suffix += 1
    lines[index] = include_line + separator
    del lines[index + 1 : suffix]
    atomic_write(module_path, normalized)
    atomic_write(ROOT, b"".join(lines))
    plan["module_sha256"] = digest(normalized)
    plan["module_line_count"] = len(normalized.splitlines())
    plan["separator_newlines"] = len(separator)
    plan["status"] = "applied-normalized"
    plan_path.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")
    print(f"normalized module EOF while preserving the original Makefile bytes via {len(separator)} separator line(s)")


def verify_plan(plan_path: Path) -> None:
    plan = load_plan(plan_path)
    root = ROOT.read_bytes()
    module = Path(str(plan["destination"])).read_bytes()
    expected_module_hash = plan.get("module_sha256", plan["section_sha256"])
    if digest(module) != expected_module_hash:
        raise SystemExit("included module does not match the reviewed source section")
    lines = root.splitlines(keepends=True)
    include_line = (str(plan["include_line"]) + "\n").encode()
    positions = [i for i, line in enumerate(lines) if line == include_line]
    if len(positions) != 1:
        raise SystemExit(f"expected one {include_line.decode().strip()} line, found {len(positions)}")
    position = positions[0]
    separator = b"\n" * int(plan.get("separator_newlines", 0))
    suffix = position + 1
    for _ in range(int(plan.get("separator_newlines", 0))):
        if suffix >= len(lines) or lines[suffix] != b"\n":
            raise SystemExit("root Makefile no longer contains the planned blank separator")
        suffix += 1
    reconstructed = b"".join(lines[:position]) + module + separator + b"".join(lines[suffix:])
    if digest(reconstructed) != plan["source_sha256"]:
        raise SystemExit("include reconstruction differs from the pre-split Makefile")
    print(f"verified {plan['destination']} reconstructs the exact pre-split Makefile")


def main() -> int:
    global ROOT

    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices={"plan", "apply", "normalize", "verify"})
    parser.add_argument(
        "--source",
        type=Path,
        help="Makefile to edit (defaults to Makefile; apply/normalize/verify infer it from the plan)",
    )
    parser.add_argument("--plan", type=Path, default=DEFAULT_PLAN)
    parser.add_argument("--heading", default=DEFAULT_HEADING.decode())
    parser.add_argument("--end-anchor", default=None)
    parser.add_argument("--destination", type=Path, default=DEFAULT_DESTINATION)
    parser.add_argument("--include-line", default=DEFAULT_INCLUDE_LINE)
    parser.add_argument("--preview-target", default=DEFAULT_PREVIEW_TARGET)
    args = parser.parse_args()
    action = args.action
    if action == "plan":
        ROOT = args.source or DEFAULT_SOURCE
        make_plan(
            args.plan,
            args.heading.encode(),
            args.destination,
            args.include_line,
            args.preview_target,
            args.end_anchor.encode() if args.end_anchor else None,
        )
    else:
        plan_source = Path(str(load_plan(args.plan)["source"]))
        if args.source is not None and args.source != plan_source:
            raise SystemExit(
                f"--source {args.source} does not match the plan source {plan_source}"
            )
        ROOT = args.source or plan_source

    if action == "apply":
        apply_plan(args.plan)
    elif action == "normalize":
        normalize_applied(args.plan)
    elif action == "verify":
        verify_plan(args.plan)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
