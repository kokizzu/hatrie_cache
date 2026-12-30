"""CP4530: fixed-work SQL secondary resolver controls, then comparison."""

import argparse
from dataclasses import dataclass
import hashlib
from itertools import pairwise
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

import fts073_controls as gate
from bloom_restore_frames import frame_size
from sql_row50_probe_screen import overlay_files, replace_once, universal_postings
from t_u50_benchmark_gate import HOST_CPU_COUNT, HOST_LOAD_LIMIT, HOST_RUNNABLE_LIMIT


@dataclass(frozen=True)
class Plan:
    candidate: str
    batch: str
    marker: str
    targets: tuple[str, str]
    cells: tuple[str, ...]
    receipt: Path


UNIVERSAL = Plan("universal", "TestSQLSecondaryBatch", "ROW50 ", ("early", "late"),
                 ("full", "early", "late", "mixed", "partial", "repeat", "empty", "union",
                  "alternate", "phase", "resume", "all"),
                 Path("recovery-artifacts/sql-secondary-universal-001/attempt.jsonl"))
AND_CONTROLS = ("full", "mixed", "partial")
UNION = Plan("union", "TestSQLSecondaryUnionBatch", "ROW51 ", ("first", "last"),
             ("first", "last", "repeat", "sparse", "missing", "none", *AND_CONTROLS),
             Path("recovery-artifacts/sql-secondary-union-001/attempt.jsonl"))
SINGLE = Plan("single", "TestSQLSecondarySingleBatch", "SINGLE51 ", ("left", "middle"),
              ("left", "middle", "right", "lateSecond", "equal", "empty", *AND_CONTROLS),
              Path("recovery-artifacts/sql-secondary-single-001/attempt.jsonl"))
PLANS = {"": UNIVERSAL, "union": UNION, "single": SINGLE}
MARKERS = tuple(plan.marker for plan in PLANS.values())


def parse(output, cell, *, plan=UNIVERSAL):
    lines = [line for line in output.splitlines() if line.startswith(MARKERS)]
    if len(lines) != 1 or "--- SKIP:" in output:
        raise ValueError("missing or duplicate SQL sample")
    match = re.fullmatch(plan.marker + re.escape(cell) + r" 512" + r" ([1-9][0-9]*)"*4, lines[0])
    if not match:
        raise ValueError("unexpected SQL batch")
    return tuple(map(int, match.groups()))


def schedule(measure, check, record, warm=None, *, plan=UNIVERSAL):
    targets, candidate = plan.targets, plan.candidate
    wins = []
    for phase in ("controls", "comparison"):
        controls = phase == "controls"
        if not controls and warm is not None:
            warm("primary")
            warm(candidate)
        for cell in plan.cells:
            pairs = []
            for block in range(12):
                order = "ABBA" if block % 2 == 0 else "BAAB"
                for offset in (0, 2):
                    values = {}
                    for arm in order[offset:offset+2]:
                        binary = "primary" if controls or arm == "A" else candidate
                        values[arm] = measure(binary, cell)
                        record(dict(phase=phase, cell=cell, block=block, arm=arm, binary=binary,
                                    sample=values[arm]))
                    record(dict(host=check()))
                    a, b = values["A"], values["B"]
                    pairs.append((a, b))
                    if any(b[i] > a[i] or (controls and a[i] != b[i]) for i in (2, 3)):
                        raise ValueError(f"{phase}/{cell} resource mismatch")
                    for i in (0, 1):
                        if controls and not 0.95 <= b[i]/a[i] <= 1.05:
                            raise ValueError(f"{cell} control ratio")
                        for series in ([x[i] for x, y in pairs], [y[i] for x, y in pairs],
                                       [y[i]/x[i] for x, y in pairs]):
                            if max(series)/min(series) > 1.05:
                                raise ValueError(f"{phase}/{cell} unstable clock {i}")
            for i in (0, 1):
                relative = median(y[i] for x, y in pairs) / median(x[i] for x, y in pairs)
                paired = median(y[i]/x[i] for x, y in pairs)
                record(dict(phase=phase, cell=cell, clock=i, relative=relative, paired=paired))
                if max(relative, paired) > 1.05:
                    raise ValueError(f"{phase}/{cell} median regression")
                if not controls and i == 0 and cell in targets and max(relative, paired) <= 0.90:
                    wins.append(cell)
            if not controls and cell == targets[-1] and not wins:
                raise ValueError("neither target reached 10% CPU savings")
    return wins


PARITY = ("TestSQLSecondaryBatch", "TestSQLSecondaryBitmapUniversal",
          "TestSQLSecondaryBitmapProbeOrderSensitivity", "TestSQLSecondaryBitmapProbeSwitch",
          "TestSQLSecondaryBitmapProbeOrderCandidateParity", "TestSQLBitmapSecondaryIndexIntersectionAndUnion",
          "TestSQLBitmapSecondaryIndexThreeAndFourPredicateIntersections")
MODE = "HATRIE_SQL_SECONDARY_BATCH"


def checked_output(cmd, tmp, env, required):
    result = subprocess.run(cmd, cwd=tmp, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        print(result.stdout[-2000:])
        result.check_returncode()
    if "--- SKIP:" in result.stdout or any(result.stdout.count("--- PASS: " + name + " (") != 1
                                          for name in required):
        raise ValueError("missing or skipped resolver checks")
    return result.stdout


def covering_union(text):
    call = "ordinals := sqlSecondaryBitmapOrdinals(operation, postings)"
    # Keep the existing non-nil empty result for a JSON null source.
    start = text.index(call)
    end = text.index("\treturn hatSql.CloneRows(rows), true, nil", start)
    fallback = replace_once(text[start:end], "rows := make(", "rows = make(")
    fallback = "\n".join("\t" + line for line in fallback.splitlines())
    return text[:start] + """var rows []SQLRow
	if operation == "OR" && len(indexes[0].rows) > 0 {
		for i := range postings {
			if postings[i].Count() == uint64(len(indexes[0].rows)) {
				rows = indexes[0].rows
				break
			}
		}
	}
	if rows == nil {
	""" + fallback + "\n\t}\n" + text[end:]


def single_posting(text):
    anchor = "merged := hatDataStructure.NewRoaringBitmap()"
    return replace_once(text, anchor, """only := -1
	for i := range postings {
		if postings[i].Count() == 0 {
			continue
		}
		if only >= 0 {
			only = -1
			break
		}
		only = i
	}
	if only >= 0 {
		return postings[only].Values()
	}
	""" + anchor)


def builds(tmp, env, race, record, *, plan):
    candidate = plan.candidate
    single = candidate == "single"
    union = candidate in ("single", "union")
    binaries = {}
    frames = {}
    helper_frames = {}
    allocations = {}
    owner = Path("hat/hatCache/sql_query.go").resolve()
    prefix = "hatrie_cache/hat/hatCache."
    name = "(*HatTrie).ResolveSQLSecondaryIndexedSource"
    parity = (*PARITY, "TestSQLSecondaryBitmapUnionCoverage", UNION.batch) if union else PARITY
    if single:
        parity = (*parity, "TestSQLSecondarySinglePosting", SINGLE.batch)
    required = list(parity)
    for trial in PLANS.values():
        if trial.batch in parity:
            required.extend(trial.batch + "/" + cell for cell in trial.cells)
    pattern = "-test.run=^(" + "|".join(parity) + ")$"
    for arm in ("primary", candidate):
        binary = tmp / (arm + (".race" if race else ".test"))
        flags = ["-race"] if race else []
        if arm == candidate:
            transform = covering_union if union else universal_postings
            if single:
                transform = single_posting
            flags.append(overlay_files(tmp, {owner: transform(owner.read_text())}))
        start = time.monotonic()
        try:
            compile_env = env.copy()
            if union:
                compile_env.pop("GOMAXPROCS", None)
            subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary, "./hat/hatCache"],
                           env=compile_env, check=True)
        finally:
            elapsed = round(time.monotonic()-start, 2)
            print(f"{binary.name} build {elapsed}s", flush=True)
            record(dict(build=binary.name, seconds=elapsed))
        output = checked_output([binary, "-test.v", pattern], tmp, dict(env, HATRIE_SQL_SECONDARY_BATCH="verify"),
                                required)
        if any(marker in output for marker in MARKERS):
            raise ValueError("unexpected timing during parity")
        if union:
            cases = set(plan.cells) - set(AND_CONTROLS)
            rows = re.findall(candidate + r" (\w+) allocs=(\d+)", output)
            allocations[arm] = {cell: int(value) for cell, value in rows}
            if len(rows) != len(cases) or set(allocations[arm]) != cases:
                raise ValueError("missing SQL union cases")
            if not race:
                print(arm, allocations[arm], flush=True)
        if not race:
            assembly = subprocess.check_output(["go", "tool", "objdump", "-s", "^" + re.escape(prefix+name) + "$",
                                                binary], text=True, env=env)
            frames[arm] = frame_size(assembly, name, package=prefix)
            if single:
                helper = "sqlSecondaryBitmapOrdinals"
                code = subprocess.check_output(["go", "tool", "objdump", "-s", "^" + re.escape(prefix+helper) + "$",
                                                binary], text=True, env=env)
                helper_frames[arm] = frame_size(code, helper, package=prefix)
                print(arm, "ordinal frame", helper_frames[arm], flush=True)
        with binary.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        record(dict(verified=binary.name, sha256=digest, frame=frames.get(arm),
                    ordinal_frame=helper_frames.get(arm), allocations=allocations.get(arm)))
        print(binary.name, f"verified {len(required)-len(parity)} batches and {len(parity)} tests, frame",
              frames.get(arm), flush=True)
        binaries[arm] = binary
    if not race and frames[candidate] > frames["primary"]:
        raise ValueError("resolver frame growth")
    if single and not race and helper_frames[candidate] > helper_frames["primary"]:
        raise ValueError("ordinal frame growth")
    if union and not race and any(n > allocations["primary"][k] for k, n in allocations[candidate].items()):
        raise ValueError("union allocation growth")
    return binaries


def run(tmp, mode, record, head=None):
    env = dict(os.environ, TMPDIR=str(tmp), GOTMPDIR=str(tmp), GOFLAGS="", GOWORK="off",
               GOMAXPROCS="1", GOGC="100")
    env.pop(MODE, None)
    prefix, _, mode = mode.rpartition("-")
    plan = PLANS[prefix]
    test, cells = plan.batch, plan.cells
    if mode in ("race", "paired"):
        builds(tmp, env, True, record, plan=plan)
    if mode == "race":
        return
    binaries = builds(tmp, env, False, record, plan=plan)
    if mode == "verify":
        return
    record(dict(postbuild=gate.postbuild_ready_samples()))
    cpu, siblings, activity = gate.select_quiet_core(12)
    record(dict(cpu=cpu, siblings=siblings, activity=activity))
    if gate.primary() != head:
        raise RuntimeError("source changed during setup")
    monitor = gate.sibling_monitor(siblings, gate.check_host)

    def invoke(arm, pattern, batch_mode, required):
        return checked_output(["taskset", "-c", str(cpu), binaries[arm], "-test.cpu=1",
                               "-test.v", "-test.run=" + pattern], tmp, dict(env, HATRIE_SQL_SECONDARY_BATCH=batch_mode),
                              required)

    def measure(arm, cell):
        output = invoke(arm, "^" + test + "$/^" + cell + "$", "measure", [test, test + "/" + cell])
        return parse(output, cell, plan=plan)

    def warm(arm):
        invoke(arm, "^" + test + "$", "verify", [test + "/" + c for c in cells])
        record(dict(warm=arm, host=monitor()))

    gate.check_host()
    warm("primary")
    wins = schedule(measure, monitor, record, warm, plan=plan)
    if gate.primary() != head:
        raise RuntimeError("source changed during measurement")
    return wins


def ranked_host_ready(sample):
    """A valid settling sample may still be too busy to start timing."""
    if not isinstance(sample, dict):
        raise ValueError("missing FTS-205 host sample")
    ready = True
    for key in ("load1", "load5", "load15"):
        value = sample.get(key)
        if type(value) not in (int, float) or not 0 <= value < math.inf:
            raise ValueError(f"invalid FTS-205 {key}")
        ready = ready and value < HOST_LOAD_LIMIT
    cpus, runnable = sample.get("cpus"), sample.get("runnable")
    if (type(cpus) is not int or cpus != HOST_CPU_COUNT or
            type(runnable) is not int or runnable < 0):
        raise ValueError("invalid FTS-205 host counts")
    return ready and runnable <= HOST_RUNNABLE_LIMIT


def verify_ranked_host(sample):
    """After warmup each sample must include the pinned core's sibling activity."""
    ready = ranked_host_ready(sample)
    busy = sample.get("sibling_busy")
    if not ready or type(busy) not in (float, int) or not 0 <= busy <= gate.SIBLING_BUSY_LIMIT:
        raise ValueError("invalid FTS-205 host or sibling activity")


def ranked_setup(meta):
    """Replay the first consecutive ready pair from postbuild_ready_samples."""
    initial, postbuild, prewarm = (meta.get(key) for key in ("initial", "postbuild", "prewarm"))
    if not ranked_host_ready(initial) or not ranked_host_ready(prewarm):
        raise ValueError("FTS-205 host busy before build or warmup")
    if not isinstance(postbuild, list) or not 2 <= len(postbuild) <= 7:
        raise ValueError("invalid FTS-205 settling sample count")
    ready = [ranked_host_ready(sample) for sample in postbuild]
    if not all(ready[-2:]) or any(a and b for a, b in pairwise(ready[:-1])):
        raise ValueError("invalid FTS-205 settling sequence")
    return initial, postbuild, prewarm


def verify_ranked_pairs(body, phase, summary=None, *, spec=None):
    """Replay alternating measurements without rerunning the benchmark."""
    spec = spec or gate.FTS205
    interrupted = summary is None
    cells = spec.cells if interrupted else spec.cells[:len(summary)]
    limit = len(cells) * spec.pairs * 3
    if len(body) > limit or (not interrupted and len(body) != limit):
        raise ValueError("wrong FTS-205 record count")
    records = iter(body)
    verified = {}
    for cell in cells:
        pairs = []
        for pair in range(1, spec.pairs + 1):
            values = {}
            for arm in ("AB" if pair % 2 else "BA"):
                line = next(records, None)
                if interrupted and line is None:
                    return {}
                row = json.loads(line)
                if (not isinstance(row, dict) or row.get("cell") != cell or
                        type(row.get("pair")) is not int or
                        row.get("pair") != pair or row.get("arm") != arm):
                    raise ValueError("unexpected FTS-205 measurement order")
                sample = row.get("measurement")
                if (not isinstance(sample, list) or len(sample) != 3 or
                        type(sample[0]) not in (float, int) or not math.isfinite(sample[0]) or
                        sample[0] <= 0 or any(type(x) is not int or x < 0 for x in sample[1:])):
                    raise ValueError("invalid FTS-205 measurement")
                values[arm] = sample
            line = next(records, None)
            if interrupted and line is None:
                return {}
            host = json.loads(line)
            if (not isinstance(host, dict) or host.get("cell") != cell or
                    type(host.get("pair")) is not int or host.get("pair") != pair):
                raise ValueError("missing FTS-205 pair check")
            verify_ranked_host(host.get("host"))
            pairs.append((values["A"], values["B"]))
        passed = gate.stable(pairs, cell if phase == "comparison" else None, spec)
        if interrupted:
            # A stop may interrupt verdict recording, but the runner never
            # starts another cell after a failed stability check.
            if not passed and next(records, None) is not None:
                raise ValueError("FTS-205 continued after a failed case")
            continue
        if passed is not summary[cell]:
            raise ValueError("FTS-205 summary disagrees with measurements")
        verified[cell] = pairs
    return verified


def ranked_selection(meta, *, spec=None):
    """Validate the recorded physical core screen without sampling the live host."""
    spec = spec or gate.FTS205
    cpu, siblings = meta.get("cpu"), meta.get("siblings")
    if (meta.get("method") != "physical-core-peak" or meta.get("duration") != spec.duration or
            type(meta.get("core_intervals")) is not int or meta["core_intervals"] != spec.core_intervals or
            type(cpu) is not int or cpu < 0 or not isinstance(siblings, list) or
            any(type(s) is not int or s < 0 or s == cpu for s in siblings) or
            len(set(siblings)) != len(siblings)):
        raise ValueError("invalid FTS-205 core or workload")
    selection = meta.get("selection")
    if not isinstance(selection, dict):
        raise ValueError("missing FTS-205 core screen")
    peak, mean = selection.get("peak"), selection.get("mean")
    # Summing equal busy fractions can round the mean just above the
    # maximum. The runner applies the strict activity limit to peak.
    if (type(peak) not in (int, float) or type(mean) not in (int, float) or
            not 0 <= peak <= gate.SIBLING_BUSY_LIMIT or not 0 <= mean <= peak * (1 + 1e-13)):
        raise ValueError("invalid FTS-205 core activity")
    return cpu, tuple(siblings), peak, mean


def ranked_phase(path, phase, report=None, *, spec=None):
    spec = spec or gate.FTS205
    rows = path.read_text(encoding="utf-8").splitlines()
    if not rows:
        raise RuntimeError("FTS-205 still in progress")
    header = json.loads(rows[0])
    meta = header.get("metadata", {})
    if meta.get("phase") != phase or meta.get("benchmark") != spec.benchmark:
        raise ValueError("unexpected FTS-205 receipt")
    identity = tuple(meta.get(key, "") for key in ("head", "primary_sha256", spec.candidate + "_sha256"))
    if not re.fullmatch("[0-9a-f]{40}", identity[0]) or any(
            not re.fullmatch("[0-9a-f]{64}", value) for value in identity[1:]):
        raise ValueError("missing FTS-205 source or binary identity")
    # Controls deliberately run primary twice. Comparison needs a distinct build.
    if phase == "comparison" and identity[1] == identity[2]:
        raise ValueError("FTS-205 comparison used identical binaries")
    result = json.loads(rows[-1])
    status = result.get("status")
    if status == "finished":
        if result.get("stable") != dict.fromkeys(spec.cells, True):
            raise ValueError("incomplete FTS-205 results")
    elif status == "rejected":
        stable = result.get("stable", {})
        cells = spec.cells
        if (not stable or list(stable) != list(cells[:len(stable)]) or
                list(stable.values()) != [True]*(len(stable)-1) + [False] or
                result.get("unmeasured") != list(cells[len(stable):])):
            raise ValueError("invalid FTS-205 rejection")
    elif status != "incomplete" or "reason" not in result:
        raise RuntimeError("FTS-205 still in progress")
    verified = {}
    if status in ("finished", "rejected"):
        verify_ranked_host(header.get("postwarm"))
        verified = verify_ranked_pairs(rows[1:-1], phase, result["stable"], spec=spec)
    else:
        if not isinstance(result["reason"], str) or "stable" in result:
            raise ValueError("invalid FTS-205 interruption")
        if "stage" in result:
            if (phase != "comparison" or result["stage"] != "warmup" or
                    len(rows) != 2 or "postwarm" in header):
                raise ValueError("invalid FTS-205 warmup stop")
        else:
            verify_ranked_host(header.get("postwarm"))
            verify_ranked_pairs(rows[1:-1], phase, spec=spec)
    if report is not None:
        report.append((phase, status, verified))
    return identity + ranked_selection(meta, spec=spec) + ranked_setup(meta), status


def require_passing_trial(spec):
    """Only successful controls and comparison on the same builds qualify."""
    reference = None
    for phase in ("controls", "comparison"):
        path = spec.receipt.with_name(phase + ".jsonl")
        if not path.is_file():
            raise RuntimeError(f"{spec.benchmark} missing {phase}")
        try:
            identity, status = ranked_phase(path, phase, spec=spec)
        except (ValueError, RuntimeError, TypeError, AttributeError, KeyError) as error:
            raise ValueError(f"{spec.benchmark} invalid {phase} evidence") from error
        if status != "finished":
            raise RuntimeError(f"{spec.benchmark} {phase} did not pass")
        if reference is not None and reference != identity:
            raise ValueError(f"{spec.benchmark} inconsistent trial identity")
        reference = identity


def require_fts205(report=None):
    return read_ranked_trial(gate.FTS205, report)


def read_ranked_trial(spec, report):
    path = spec.receipt
    if not path.is_file():
        raise RuntimeError("FTS-205 must run first")
    identity, status = ranked_phase(path, "controls", report, spec=spec)
    comparison = path.with_name("comparison.jsonl")
    if status == "finished":
        other, status = ranked_phase(comparison, "comparison", report, spec=spec)
        if other != identity:
            raise ValueError("FTS-205 comparison used different binaries, revision, core or host setup")
    elif comparison.exists():
        raise ValueError("comparison exists without passing FTS-205 controls")
    return dict(head=identity[0], status=status)


def ranked_rejection(phase, cell, pairs, a, b, ratios, *, sparse=False, pair_bound=False):
    """Explain the ranked decision before display rounding."""
    reasons = []
    for label, series in (("A", a), ("B", b), ("paired ratio", ratios)):
        if max(series) / min(series) > 1.05:
            reasons.append(f"{label} spread above 5%")
    controls = phase == "controls"
    require_saving = False
    if controls:
        for number, ratio in enumerate(ratios, 1):
            if not 0.95 <= ratio <= 1.05:
                reasons.append(f"control ratio outside 95–105% on pair {number}")
                break
    else:
        if sparse or pair_bound:
            limit, require_saving = gate.sparse_limits(cell, pair_bound=pair_bound)
        else:
            limit = 0.90 if cell in gate.STRICT_TARGETS[gate.FTS205.benchmark] else 1.05
        if median(b) > limit * median(a):
            reasons.append(f"median time above {limit:.0%}")
        if median(ratios) > limit:
            reasons.append(f"median paired ratio above {limit:.0%}")
    for index, label in ((1, "B/op"), (2, "allocs/op")):
        for number, (x, y) in enumerate(pairs, 1):
            if require_saving and index == 1 and y[index] == x[index]:
                reasons.append(f"B/op did not decrease on pair {number}")
                break
            if y[index] > x[index] or (controls and y[index] != x[index]):
                issue = "mismatch" if controls else "growth"
                reasons.append(f"{label} {issue} on pair {number}")
                break
    if not reasons:
        raise ValueError("unexplained FTS-205 rejection")
    return f"Rejected `{cell}` due to " + ", ".join(reasons) + "."


def ranked_report(*, sparse=False, pair_bound=False):
    """Render both phases from verified receipts only."""
    phases = []
    if pair_bound:
        spec, title, candidate = gate.FTS147BOUND, "Two-term ranked union", "two-term bound"
    elif sparse:
        spec, title, candidate = gate.FTS147SPARSE, "Bounded sparse union", "bounded sparse seed"
    else:
        spec, title, candidate = gate.FTS205, "FTS-205", "typed insertion"
    result = read_ranked_trial(spec, phases)
    lines = [f"{title} at `{result['head']}` with {spec.pairs} pairs per measured case.",
             f"A is primary. B is primary for controls and {candidate} for comparison.",
             "Times and paired B/A ratios are medians. Spread is max/min minus one.",
             "Resource deltas are the largest paired B minus A. Each block is 5% of paired time change, capped at 20 blocks."]
    for phase, status, cells in phases:
        lines.extend(["", f"### {title} {phase} ({status})", ""])
        if not cells:
            lines.append("Interrupted phase. No validated summary.")
            continue
        lines.extend(["| Case | A ns/op | B ns/op | B/A | Spread A/B/ratio | Δ B/op | Δ allocs/op | Change |",
                      "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |"])
        for cell, pairs in cells.items():
            a = [x[0] for x, _ in pairs]
            b = [y[0] for _, y in pairs]
            ratios = [y / x for x, y in zip(a, b)]
            spread = " / ".join(f"{max(v) / min(v) - 1:.2%}" for v in (a, b, ratios))
            size, count = (max(y[i] - x[i] for x, y in pairs) for i in (1, 2))
            ratio = median(ratios)
            change = ratio - 1
            bar = "█" * min(20, round(abs(change) * 20))
            label = f"{change:+.1%}".replace("-", "−")
            lines.append(f"| {cell} | {median(a):.12g} | {median(b):.12g} | {ratio:.4f} | {spread} | "
                         f"{size} | {count} | {label} {bar or '·'} |")
            if status == "rejected" and cell == next(reversed(cells)):
                lines.extend(["", ranked_rejection(phase, cell, pairs, a, b, ratios,
                                                    sparse=sparse, pair_bound=pair_bound)])
                if sparse or pair_bound:
                    remaining = spec.cells[len(cells):]
                    lines.append(f"Unmeasured ({len(remaining)}) — " + (", ".join(remaining) or "none"))
    return "\n".join(lines)


def main(mode):
    if mode in ("fts205-report", "fts147sparse-report", "fts147bound-report"):
        sparse = mode == "fts147sparse-report"
        pair_bound = mode == "fts147bound-report"
        try:
            print(ranked_report(sparse=sparse, pair_bound=pair_bound))
        except (RuntimeError, ValueError, OSError, AttributeError, TypeError, KeyError) as exc:
            if pair_bound:
                reason = str(exc).replace("FTS-205", "two-term ranked union")
                raise SystemExit(f"Pair report unavailable. {reason}") from None
            if sparse:
                reason = str(exc).replace("FTS-205", "bounded sparse union")
                raise SystemExit(f"Sparse report unavailable. {reason}") from None
            raise SystemExit(f"FTS-205 report unavailable. {exc}") from None
        return
    os.umask(0o077)
    head = None
    log = None
    prefix, _, action = mode.rpartition("-")
    if action == "paired":
        receipt = PLANS[prefix].receipt
        if receipt.exists():
            raise FileExistsError(receipt)
        ranked = require_fts205()
        head = gate.primary()
        receipt.parent.mkdir(parents=True, exist_ok=True)
        log = receipt.open("x", encoding="utf-8")

    def record(event):
        if log is not None:
            print(json.dumps(dict(time=time.time(), **event)), file=log, flush=True)
            os.fsync(log.fileno())

    try:
        if log is not None:
            record(dict(head=head, mode=mode, fts205=ranked))
            record(dict(initial=gate.check_host()))
        record(dict(head=head, go=subprocess.check_output(["go", "version"], text=True).strip()))
        with tempfile.TemporaryDirectory(prefix="sql-secondary-controls-", dir="/tmp") as folder:
            try:
                wins = run(Path(folder), mode, record, head)
            finally:
                print("cleanup_preview=" + folder, flush=True)
        if Path(folder).exists():
            raise RuntimeError("SQL controls scratch remains")
        record(dict(status="finished", wins=wins))
    except BaseException as exc:
        record(dict(status="retired", reason=str(exc)))
        raise
    finally:
        if log is not None:
            log.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("fts205-report", "fts147sparse-report", "fts147bound-report",
                                         "verify", "race", "paired", "union-verify", "union-race", "union-paired",
                                         "single-verify", "single-race", "single-paired"))
    main(parser.parse_args().mode)
