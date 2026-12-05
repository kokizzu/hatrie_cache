#!/usr/bin/env python3
"""Verify Makefile includes and review large section boundaries."""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
from pathlib import Path


root = Path("Makefile")
root_bytes = root.read_bytes()
root_lines = root_bytes.decode("utf-8", errors="replace").splitlines()
print(f"root Makefile: {len(root_lines)} lines, {len(root_bytes)} bytes")

root_diff = subprocess.run(
    ["git", "diff", "--no-ext-diff", "--unified=2", "--", "Makefile"],
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
    text=True,
)
diff_lines = root_diff.stdout.splitlines()
print(f"root Makefile worktree diff: {len(diff_lines)} lines")
for line in diff_lines[:400]:
    print(line)
if len(diff_lines) > 400:
    print(f"... {len(diff_lines) - 400} diff lines omitted from this bounded preview")

include_re = re.compile(r"^\s*(-?include|sinclude)\s+(.+?)\s*$")
missing_includes: list[str] = []
print("direct include modules:")
for number, line in enumerate(root_lines, 1):
    match = include_re.match(line)
    if not match:
        continue
    name = match.group(2).strip().strip("'\"")
    if "$" in name or "*" in name:
        print(f"  {number}: dynamic include {name}")
        continue
    exists = Path(name).is_file()
    print(f"  {number}: {name} ({'present' if exists else 'MISSING'})")
    if not exists:
        missing_includes.append(name)


def is_heading(lines: list[str], index: int) -> bool:
    line = lines[index]
    if not line.startswith("# ") or len(line) > 122:
        return False
    if index > 0 and lines[index - 1].strip():
        return False
    if index + 1 < len(lines) and lines[index + 1].startswith("#"):
        return False
    return True


target_re = re.compile(r"^([^#\t\s][^\r\n]*?)\s*::?\s*(?:[^=].*)?$")
headings = [i for i in range(len(root_lines)) if is_heading(root_lines, i)]
sections: list[tuple[int, int, str, list[str]]] = []
for slot, start in enumerate(headings):
    end = headings[slot + 1] if slot + 1 < len(headings) else len(root_lines)
    if end - start < 80:
        continue
    targets = []
    for line in root_lines[start:end]:
        match = target_re.match(line)
        if match:
            targets.append(match.group(1).strip())
    sections.append((start + 1, end, root_lines[start], targets))

print(f"large root sections (80+ lines): {len(sections)}")
for start, end, heading, targets in sections:
    substantive = [target for target in targets if target != ".PHONY"]
    preview = ", ".join(substantive[:4]) if substantive else "(no target lines detected)"
    print(f"  {start}-{end} ({end - start + 1} lines, {len(substantive)} targets): {heading}")
    print(f"    {preview}")

module_path = Path("make/sql-feature-targets.mk")
print("extracted SQL section versus HEAD:")
head_module = subprocess.run(
    ["git", "show", "HEAD:make/sql-feature-targets.mk"],
    stdout=subprocess.PIPE,
    stderr=subprocess.PIPE,
)
current_module = module_path.read_bytes() if module_path.exists() else b""
if head_module.returncode == 0:
    print(f"  committed module SHA-256 {hashlib.sha256(head_module.stdout).hexdigest()}")
    print(f"  current module SHA-256 {hashlib.sha256(current_module).hexdigest()}")
    print(f"  exact match: {head_module.stdout == current_module}")
else:
    head_root = subprocess.run(
        ["git", "show", "HEAD:Makefile"],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ).stdout
    head_lines = head_root.splitlines(keepends=True)
    marker = b"# CH048_NULL_FEATURE_TARGETS_BEGIN"
    matches = [i for i, line in enumerate(head_lines) if line.rstrip(b"\r\n") == marker]
    if len(matches) != 1:
        print(f"  marker occurrences in HEAD Makefile: {len(matches)}")
    else:
        start = matches[0]
        end = next(
            (
                i
                for i in range(start + 1, len(head_lines))
                if head_lines[i].startswith(b"# ")
                and len(head_lines[i]) <= 122
                and (i == 0 or not head_lines[i - 1].strip())
                and not (i + 1 < len(head_lines) and head_lines[i + 1].startswith(b"#"))
            ),
            len(head_lines),
        )
        section = b"".join(head_lines[start:end])
        while section.endswith(b"\n\n"):
            section = section[:-1]
        print(f"  HEAD section lines: {start + 1}-{end}; normalized SHA-256 {hashlib.sha256(section).hexdigest()}")
        print(f"  current module SHA-256 {hashlib.sha256(current_module).hexdigest()}")
        print(f"  exact match: {section == current_module}")

if missing_includes:
    print("include verification failed")
    sys.exit(1)
print("include verification passed")
if len(root_lines) > 300:
    print("root Makefile remains oversized; more cohesive sections remain to split")
