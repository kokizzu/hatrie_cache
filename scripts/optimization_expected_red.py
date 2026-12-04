#!/usr/bin/env python3
"""Run the preregistered expected-red test and verify its exact assertions."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOG = "recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/expected-red.log"
EXPECTED = (
    "bounded Values backing was not reused",
    "bounded Values capacity was not retained",
)


def main() -> int:
    log_path = ROOT / LOG
    if log_path.exists():
        raise SystemExit(f"refusing to overwrite durable log: {LOG}")
    env = os.environ.copy()
    env.update({
        "GO_TEST_PACKAGE": "./hat/hatCommand",
        "GO_TEST_RUN": "^(TestFillCacheCommandRequestProtoReusesBoundedValuesBacking|TestReleaseCommandRequestProtoRetainsBoundedValuesAndClearsReferences)$",
        "GO_TEST_LOG": LOG,
        "GO_TEST_MODE": "test",
        "GO_TEST_SCRATCH_PREFIX": "hatrie-go-test-values",
    })
    runner = subprocess.run(["bash", "scripts/go-test-isolated.sh"], cwd=ROOT, env=env, check=False)
    status = subprocess.run(["make", "optimization-tmp-current-status"], cwd=ROOT, check=False)
    if status.returncode:
        print("temporary cleanup verification failed")
        return status.returncode
    if runner.returncode == 0:
        raise SystemExit("expected the unchanged-source contract assertions to fail")
    text = log_path.read_text(errors="replace") if log_path.exists() else ""
    missing = [assertion for assertion in EXPECTED if assertion not in text]
    if missing:
        raise SystemExit(
            "runner failed without all assertion-specific expected-red markers: "
            + ", ".join(missing)
        )
    print("expected-red verified: both bounded Values assertions failed on unchanged source")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
