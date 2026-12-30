"""CP4880: compare unchanged SQL with an isolated single-field evaluator."""
import argparse
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

from sql_subquery_scope import SPEC, TRIGRAM_PACKAGE, frame_size, gate, replace_once, write_position_overlay


def overlay(tmp, probe, add=False):
    source = Path("hat/hatSql/subquery.go").resolve()
    text = replace_once(source.read_text(), 'import "fmt"', 'import ("fmt"; "context"; "reflect")')
    signature = "func evalSQLScalarSubquery(expr sqlExpr, row sqlExecRow) interface{} {"
    hit = 'fmt.Println("sql76-hit", row.environment.control.options.Workers, value)' if probe else ""
    text = replace_once(text, signature, signature + """
    if value, ok := sqlSingleField(expr.query, row.environment); ok {
        """ + hit + """
        return value
    }
""")
    text += """
func sqlSingleField(q *sqlQuery, env *sqlEvalEnvironment) (interface{}, bool) {
    if q == nil || q.from == nil || q.from.kind != "VALUES" || len(q.selects) != 1 ||
        len(q.from.values) != 1 || len(q.from.values[0]) != 1 || len(q.from.columns) != 1 {
        return nil, false
    }
    src, field := q.from, &q.selects[0].expr
    if src.final || src.lateral || src.query != nil || len(src.fieldTypes) != 0 ||
        src.alias == "" || field.kind != "field" || field.qualifier != src.alias ||
        field.name != src.columns[0] || field.collation != "" || field.window != nil ||
        field.filter != nil || field.windowName != "" {
        return nil, false
    }
    value := src.values[0][0]
    if _, ok := value.(int64); !ok || q.cacheVolatile || q.indexHint != (SQLIndexHint{}) ||
        q.maxThreads != 0 || len(q.ctes) != 0 || len(q.joins) != 0 ||
        q.where.kind != "" || q.prewhere.kind != "" || len(q.groupBy) != 0 ||
        len(q.groupingSets) != 0 || len(q.groupingDimensions) != 0 || q.groupingSetsTemplate != nil ||
        q.having.kind != "" || q.qualify.kind != "" || len(q.orderBy) != 0 || len(q.windows) != 0 ||
        q.sample != nil || q.limitBy != nil || q.limit != -1 || q.limitWithTies || q.offset != 0 ||
        q.distinct || len(q.unions) != 0 || q.explain || q.explainCost || q.pipeline || q.analyze {
        return nil, false
    }
    if env == nil || env.resolver != nil || env.metrics != nil || len(env.ctes) != 0 ||
        env.control == nil || env.control.ctx != context.Background() || len(env.control.parameters) != 0 {
        return nil, false
    }
    options := env.control.options
    options.Workers = 0
    return value, reflect.ValueOf(&options).Elem().IsZero()
}
"""
    if add:
        marker = "src, field := q.from, &q.selects[0].expr"
        text = replace_once(text, marker, marker + """
    var literal interface{}
    if field.kind == "binary" {
        if field.op != "+" || field.left == nil || field.right == nil ||
            field.right.kind != "literal" || field.collation != "" || field.likeProgram != nil ||
            field.window != nil || field.filter != nil || field.windowName != "" {
            return nil, false
        }
        if _, ok := field.right.value.(int64); !ok {
            return nil, false
        }
        literal = field.right.value
        field = field.left
    }""")
        text = replace_once(text, "return value, reflect.ValueOf(&options).Elem().IsZero()", """
    if !reflect.ValueOf(&options).Elem().IsZero() {
        return nil, false
    }
    if literal != nil {
        return sqlArithmeticValue("+", value, literal), true
    }
    return value, true""")
    return write_position_overlay(tmp, source, text)


def build(tmp, env, arm, race, add=False):
    binary = tmp / f"{arm}-{race}.test"
    flags = ["-race"] if race else []
    if arm != "primary":
        flags.append(overlay(tmp, arm == "probe", add))
    start = time.monotonic()
    try:
        subprocess.run(["go", "test", "-mod=readonly", "-c", *flags, "-o", binary, "./hat/hatSql"],
                       env=env, check=True)
    finally:
        print(arm, "race", race, "build", round(time.monotonic()-start, 2), flush=True)
    return binary


def run(binary, env, pattern, cpu=4):
    result = subprocess.run([binary, "-test.v", f"-test.cpu={cpu}", "-test.run=" + pattern],
                            env=env, cwd=binary.parent, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if result.returncode:
        print(result.stdout[-4000:])
        result.check_returncode()
    if env.get("SQL76_TIMER_ISOLATION") == "1" and "SQL76 timer isolated" not in result.stdout:
        raise ValueError("missing timer isolation")
    return result.stdout


def parity(binary, env):
    out = run(binary, env, SPEC.test_pattern)
    gate.verify_checks(out, SPEC)
    if any(f"--- PASS: TestSQLCorrelatedSingleValue{name} " not in out for name in ("Field", "Add", "Fallback")):
        raise ValueError("missing field controls")
    print(binary.name, out.count("--- PASS:"), "checks passed", flush=True)


def frames(binary, env):
    sizes = {}
    for name in ("evalSQLScalarSubquery", "executeSQLExpressionSubquery", "executeSQLQueryWithMetricsOuter"):
        symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
        asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
        sizes[name] = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(binary.name, sizes, flush=True)
    return sizes


def sample(binary, env, mode):
    child = dict(env, SQL76_SCREEN=mode, GOMAXPROCS="1", GOGC="off")
    if mode != "heap":
        child["GODEBUG"] = "memprofilerate=1"
        lines = Path("hat/hatSql/query.go").read_text().splitlines()
        for key, call in (("SQL76_SERIAL", "projectGroup(group)"), ("SQL76_WORKER", "projectGroup(groups[index])")):
            line, = [i for i, src in enumerate(lines, 1) if src.strip().endswith(call)]
            child[key] = str(line)
    start = time.monotonic()
    try:
        out = run(binary, child, "^TestSQLCorrelatedProjectionMatrix$", 1)
    finally:
        print(binary.name, mode, round(time.monotonic()-start, 2), flush=True)
    pattern = (r"^sql76 (\w+) (\d+) (\d+) (\d+) (\d+)$" if mode == "heap" else
               r"^sites (\w+) (\d+) (\d+) \[\[(\d+) (\d+)\] \[\4 \5\]\]$")
    rows = re.findall(pattern, out, re.M)
    cells = {(name, int(n), int(w)): (int(b), int(a)) for name, n, w, b, a in rows}
    expected = {(name, n, w) for name in ("direct", "field", "add", "literal", "null", "empty", "correlated")
                for n in (1, 2, 16, 256, 1024) for w in (0, 4)}
    if len(rows) != len(expected) or cells.keys() != expected:
        raise ValueError("incomplete or unstable matrix")
    return cells


def heap(tmp, env, add, isolate):
    samples = {}
    measurement = dict(env, SQL76_TIMER_ISOLATION="1") if isolate else env
    targets = {"field", "add"} if add else {"field"}
    trial = "add-sites" if add else "field-sites"
    for arm in ("primary", "field"):
        binary = build(tmp, env, arm, False, add)
        parity(binary, env)
        sites = sample(binary, measurement, "sites" if arm == "primary" else trial)
        whole = [sample(binary, measurement, "heap") for _ in range(3)]
        if isolate:
            require_stable(whole)
        samples[arm] = sites, whole
    misses = []
    for key in sorted(samples["primary"][0]):
        costs = []
        for arm, (sites, whole) in samples.items():
            runs = [row[key] for row in whole]
            if len(set(runs)) > 1:
                print("variable", arm, key, runs)
            costs.append((*sites[key], *(median(column) / 4 for column in zip(*runs))))
        before, after = costs
        if key[0] in targets:
            ok = all(y < x for x, y in zip(before, after))
        else:
            ok = before[:2] == after[:2] and all(y <= x for x, y in zip(before[2:], after[2:]))
        if not ok:
            misses.append(key)
        print("pass" if ok else "miss", key, before, after)
    if misses:
        raise ValueError(f"allocation gate missed {len(misses)} cases")


def require_stable(whole):
    unstable = [key for key in whole[0] if len({row[key] for row in whole}) != 1]
    for key in unstable:
        print("variable", key, [row[key] for row in whole])
    print("stable cells", len(whole[0])-len(unstable), "of", len(whole[0]), flush=True)
    if unstable:
        raise ValueError("unstable unprofiled controls")


def literal_profile(tmp, env, timer):
    binary = build(tmp, env, "primary", False)
    parity(binary, env)
    if timer:
        env = dict(env, SQL76_TIMER_ISOLATION="1")
    child = dict(env, GOMAXPROCS="1", GOGC="off", GODEBUG="memprofilerate=1", SQL76_SCREEN="literal-profile")
    samples = []
    for i in range(3):
        start = time.monotonic()
        out = run(binary, child, "^TestSQLCorrelatedProjectionMatrix$", 1)
        row, = re.findall(r"^literal-profile((?: [0-9]+){8})$", out, re.M)
        counts = tuple(map(int, row.split()))
        print(i, "caller worker other process", counts, round(time.monotonic()-start, 2), flush=True)
        samples.append(counts[:4] + (counts[6:] if timer else ()))
    if len(set(samples)) != 1:
        raise ValueError("unstable allocation counts")
    if timer:
        whole = [sample(binary, env, "heap") for _ in range(3)]
        require_stable(whole)


def screen(tmp, measure, add, profile, timer, isolate):
    env = dict(os.environ, TMPDIR=str(tmp), GOTMPDIR=str(tmp), GOFLAGS="", GOWORK="off")
    env.pop("SQL76_SCREEN", None)
    env.pop("SQL_SCOPE_HEAP", None)
    env.pop("SQL76_TIMER_ISOLATION", None)
    if profile or timer:
        return literal_profile(tmp, env, timer)
    if measure:
        return heap(tmp, env, add, isolate)
    probe = build(tmp, env, "probe", False, add)
    # Two eligible calls per query. All other inputs must take the fallback.
    for name, values in (("Field", [40]), ("Add", [42, 9007199254740995, -(1 << 63)] if add else []),
                         ("Fallback", [])):
        test = "TestSQLCorrelatedSingleValue" + name
        out = run(probe, env, "^" + test + "$")
        hits = sorted(line for line in out.splitlines() if line.startswith("sql76-hit"))
        expected = sorted(f"sql76-hit {w} {v}" for w in (0, 4) for v in values for _ in range(2))
        if hits != expected or f"--- PASS: {test} " not in out:
            raise ValueError(out)
        print(name, len(hits), "hits", flush=True)
    print("probe passed", flush=True)
    sizes = {}
    for race in (False, True):
        for arm in ("primary", "field"):
            binary = build(tmp, env, arm, race, add)
            parity(binary, env)
            if not race:
                sizes[arm] = frames(binary, env)
    if any(sizes["field"][key] > size for key, size in sizes["primary"].items()):
        raise ValueError("frame growth")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--heap", action="store_true")
    parser.add_argument("--add", action="store_true")
    control = parser.add_mutually_exclusive_group()
    control.add_argument("--literal-profile", action="store_true")
    control.add_argument("--timer-control", action="store_true")
    control.add_argument("--isolate", action="store_true")
    args = parser.parse_args()
    if args.isolate and not args.heap:
        parser.error("--isolate requires --heap")
    if (args.literal_profile or args.timer_control) and (args.heap or args.add):
        parser.error("literal profile requires unchanged primary")
    with tempfile.TemporaryDirectory(prefix="hatrie-sql-in-", dir="/tmp") as directory:
        try:
            screen(Path(directory), args.heap, args.add, args.literal_profile, args.timer_control, args.isolate)
        finally:
            print("cleanup_preview", directory, flush=True)
