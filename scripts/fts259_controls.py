"""Run paired controls on parity-checked keyset or snapshot binaries."""

from functools import partial
import hashlib
import os
from pathlib import Path
import subprocess
import sys

import fts073_controls as gate
from sql_secondary_controls import require_fts205


PLAN = gate.FTS259
FIXED_INPUTS_SHA256 = "8318ddac7f529f3c7574165a98fbca761ce6bd78b226a466c7d5d5f484b9c57d"
BINARY_INPUTS_SHA256 = "36f01b5b002f3973eda837a0f862f39765b7ebbeb1ef93669039de76cae997e9"
XOR_INPUTS_SHA256 = "7d6ff424df4e0299574a45a0633d1c4540c34efd617f3e42b60bb136423f9912"
CUCKOO_INPUTS_SHA256 = "2975434e4fd15692a5fe8bd74e9223edcc6db94447bce7692a292ee91d33552c"
CUCKOORESTORE_INPUTS_SHA256 = "0169cc36b2de57839f7bd16c38d09ce807ef32eb1224b7a87b012656674ff350"
XORRESTORE_INPUTS_SHA256 = "947e2f08bc5512b69149949c083cbab85ab8b43f35fdd671c6d92d476881e0bc"
HOTXOR_INPUTS_SHA256 = "84c3a501b72b44c234affbb0adb832f5fa00fcb175b816a4b9a42c5b334c51ea"
HOTFIXED_INPUTS_SHA256 = "8f0e5267e670c61385b9f35294cb4342dfed9cc419272a8655d6aecf13272b10"
HOTBYTE_INPUTS_SHA256 = "29eec0b16a4bdaa2ef46e41977f3e8cb77818dac278b012e87e1640526e8f518"
BASE64_INPUTS_SHA256 = "d34fcd12279cb1418e24e202ba4b49c20a9135ceb304688d92cedf2fad4d4b17"
CMSROW_INPUTS_SHA256 = "713b7b80aaa8525d6d670fd05f26507cd3b22d691e0b6150c0c291b363fc9bda"
HLLPAYLOAD_INPUTS_SHA256 = "a4f5d5a12cfac2e2b568e4d5c0be10c35c778f48abeb23da4f597c9ab04a02f5"
TDIGEST_INPUTS_SHA256 = "2c4d9e7bd83f7bde4a311462b3d200c2ec9cc25bff0de6c1a244a3a3a83fa65c"
# CP4926 ordered names, values and JSON outputs.
ROARING_INPUTS_SHA256 = "c364090ee44b6dc98b5781ea885b70dd865a779d08d1a011e5cdf7b0a33d0952"


HLL_INPUTS_SHA256 = "484ba68111e0c4f864a7e1fcd859ea75ab9600106075890e5335fd7478960092"
BLOOM_INPUTS_SHA256 = "0f4c72e64979d5ff73218c695cdbdd316310b041bb0542934cc4b60cd9222cc9"
CMS_INPUTS_SHA256 = "bc5258e4c6d8d95eebd750592da65a7bf339192a4d8822ebf961d06d35015cc0"
QUANTILE_INPUTS_SHA256 = "af3c8df1419f704f176b545af00aa3a7a539fe85834706f13ce31112fbf08386"


def ready(head):
    prerequisite = require_fts205()
    if prerequisite["status"] not in ("finished", "rejected"):
        raise RuntimeError("incomplete FTS-205")
    if gate.primary() != head:
        raise RuntimeError("source changed during build")
    for receipt in (PLAN.receipt, PLAN.receipt.with_name("comparison.jsonl")):
        if receipt.exists():
            raise FileExistsError(receipt)
    return dict(head=head, fts205=prerequisite, initial=gate.check_host())


def measure(commands, cpu, tmp, name):
    binary, cell = gate.audit_arm(name, commands)
    if cell not in PLAN.cells:
        raise ValueError("unexpected workload")
    args = ["taskset", "-c", str(cpu), binary, "-test.run=^$",
            f"-test.bench={gate.selector(PLAN, cell)}", "-test.cpu=1", "-test.benchmem",
            f"-test.benchtime={PLAN.duration}", "-test.count=1"]
    env = dict(os.environ, GOMAXPROCS="1", GOGC="100")
    output = subprocess.check_output(args, cwd=tmp, env=env, text=True)
    return gate.parse(output, cell, PLAN)


def storage_inputs(tmp, plan):
    suffix, expected = {
        gate.BASE64_BUFFER: (".inputs", BASE64_INPUTS_SHA256),
        gate.HOTBYTE_LOAD: (".inputs", HOTBYTE_INPUTS_SHA256),
        gate.HOTFIXED_LOAD: (".fixed.inputs", HOTFIXED_INPUTS_SHA256),
        gate.HOTXOR_LOAD: (".xor.inputs", HOTXOR_INPUTS_SHA256),
        gate.XORRESTORE: (".restore.inputs", XORRESTORE_INPUTS_SHA256),
        gate.CUCKOORESTORE: (".cuckoo.inputs", CUCKOORESTORE_INPUTS_SHA256),
        gate.CUCKOO_OWNED: (".owned.inputs", CUCKOO_INPUTS_SHA256),
        gate.XOR_OWNED: (".xor-owned.inputs", XOR_INPUTS_SHA256),
        gate.BINARY_OWNED: (".binary-owned.inputs", BINARY_INPUTS_SHA256),
        gate.FIXED_BINARY: (".fixed-binary.inputs", FIXED_INPUTS_SHA256),
    }[plan]
    manifest = (tmp / ("primary" + suffix)).read_bytes()
    digest = hashlib.sha256(manifest).hexdigest()
    if (digest != expected
            or manifest != (tmp / (plan.candidate + suffix)).read_bytes()
            or tuple(line.partition(" ")[0] for line in manifest.decode().splitlines()) != plan.cells):
        raise ValueError("snapshot benchmark inputs differ")
    return digest


def run(head, tmp):
    metadata = ready(head)
    commands = {arm: tmp / (arm + ".test") for arm in (PLAN.baseline, PLAN.candidate)}
    for arm, binary in commands.items():
        with binary.open("rb") as stream:
            metadata[arm + "_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    if metadata["primary_sha256"] == metadata[PLAN.candidate + "_sha256"]:
        raise ValueError("identical binaries")
    if PLAN in (gate.BASE64_BUFFER, gate.HOTBYTE_LOAD, gate.HOTFIXED_LOAD, gate.HOTXOR_LOAD,
                gate.XORRESTORE, gate.CUCKOORESTORE, gate.CUCKOO_OWNED, gate.XOR_OWNED,
                gate.BINARY_OWNED, gate.FIXED_BINARY):
        metadata["inputs_sha256"] = storage_inputs(tmp, PLAN)
    elif PLAN in (gate.SPARSE_SPLIT, gate.ROARING_SPLIT, gate.HLL_OWNED, gate.BLOOM_OWNED,
                gate.CMS_OWNED, gate.CMSROW_PAIRS, gate.QUANTILE_BORROWED, gate.TDIGEST_VIEW, gate.HLLPAYLOAD_VIEW):
        manifest = (tmp / "primary.inputs").read_bytes()
        rows = [line.split() for line in manifest.decode().splitlines()]
        digest = hashlib.sha256(manifest).hexdigest()
        if (manifest != (tmp / (PLAN.candidate + ".inputs")).read_bytes()
                or (PLAN == gate.HLL_OWNED and digest != HLL_INPUTS_SHA256)
                or (PLAN == gate.HLLPAYLOAD_VIEW and digest != HLLPAYLOAD_INPUTS_SHA256)
                or (PLAN == gate.BLOOM_OWNED and digest != BLOOM_INPUTS_SHA256)
                or (PLAN == gate.CMS_OWNED and digest != CMS_INPUTS_SHA256)
                or (PLAN == gate.CMSROW_PAIRS and digest != CMSROW_INPUTS_SHA256)
                or (PLAN == gate.QUANTILE_BORROWED and digest != QUANTILE_INPUTS_SHA256)
                or (PLAN == gate.TDIGEST_VIEW and digest != TDIGEST_INPUTS_SHA256)
                or (PLAN == gate.ROARING_SPLIT and digest != ROARING_INPUTS_SHA256)
                or (PLAN == gate.SPARSE_SPLIT and any(len(row) != 3 or row[1] != "7" for row in rows))
                or any(not row for row in rows)
                or tuple(row[0] for row in rows) != PLAN.cells):
            raise ValueError("snapshot benchmark inputs differ")
        metadata["inputs_sha256"] = digest
    metadata.update(benchmark=PLAN.benchmark, cells=PLAN.cells, pairs=PLAN.pairs,
                    go=subprocess.check_output(["go", "version"], text=True).strip(),
                    postbuild=gate.postbuild_ready_samples())
    cpu, method = gate.screened_cpu(PLAN, metadata)
    if cpu is None:
        raise RuntimeError("no CPU available")
    metadata.update(cpu=cpu, method=method, prewarm=ready(head)["initial"])
    check = gate.sibling_monitor(metadata["siblings"], gate.check_host)
    return gate.json_schedule(PLAN.receipt, partial(measure, commands, cpu, tmp), check, metadata, PLAN)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--sparse"]:
        PLAN = gate.SPARSE_SPLIT
        del sys.argv[1]
    elif sys.argv[1:2] == ["--roaring"]:
        PLAN = gate.ROARING_SPLIT
        del sys.argv[1]
    elif sys.argv[1:2] == ["--hll"]:
        PLAN = gate.HLL_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--bloom"]:
        PLAN = gate.BLOOM_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--fixed-binary"]:
        PLAN = gate.FIXED_BINARY
        del sys.argv[1]
    elif sys.argv[1:2] == ["--binary-owned"]:
        PLAN = gate.BINARY_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--xor-owned"]:
        PLAN = gate.XOR_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--cuckoo-owned"]:
        PLAN = gate.CUCKOO_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--cuckoo-restore"]:
        PLAN = gate.CUCKOORESTORE
        del sys.argv[1]
    elif sys.argv[1:2] == ["--xor-restore"]:
        PLAN = gate.XORRESTORE
        del sys.argv[1]
    elif sys.argv[1:2] == ["--hot-xor"]:
        PLAN = gate.HOTXOR_LOAD
        del sys.argv[1]
    elif sys.argv[1:2] == ["--hot-fixed"]:
        PLAN = gate.HOTFIXED_LOAD
        del sys.argv[1]
    elif sys.argv[1:2] == ["--hot-bytes"]:
        PLAN = gate.HOTBYTE_LOAD
        del sys.argv[1]
    elif sys.argv[1:2] == ["--base64"]:
        PLAN = gate.BASE64_BUFFER
        del sys.argv[1]
    elif sys.argv[1:2] == ["--cms-row"]:
        PLAN = gate.CMSROW_PAIRS
        del sys.argv[1]
    elif sys.argv[1:2] == ["--cms"]:
        PLAN = gate.CMS_OWNED
        del sys.argv[1]
    elif sys.argv[1:2] == ["--hll-payload"]:
        PLAN = gate.HLLPAYLOAD_VIEW
        del sys.argv[1]
    elif sys.argv[1:2] == ["--tdigest"]:
        PLAN = gate.TDIGEST_VIEW
        del sys.argv[1]
    elif sys.argv[1:2] == ["--quantile"]:
        PLAN = gate.QUANTILE_BORROWED
        del sys.argv[1]
    try:
        if len(sys.argv) == 2:
            ready(sys.argv[1])
        elif len(sys.argv) != 3 or not run(sys.argv[1], Path(sys.argv[2])):
            raise SystemExit(1)
    except (RuntimeError, ValueError, FileExistsError) as error:
        raise SystemExit(str(error)) from None
