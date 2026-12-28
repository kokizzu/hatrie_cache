"""Isolate direct field lookup in ordered and unordered SQL grouping."""

import argparse
import re
import subprocess
import tempfile
from dataclasses import replace
from pathlib import Path

from bloom_restore_frames import TRIGRAM_PACKAGE, frame_size
import fts073_controls as gate
from sql_recursive_scope import build_checked
from sql_row50_probe_screen import replace_once


def overlay(tmp):
    return field_overlay(tmp, "i")


def field_overlay(tmp, index):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    loop = "for " + index + ", expr := range by {\n\t\t\t"
    call = "value := evalSQLExpr(expr, []sqlExecRow{row}, row)"
    trial = replace_once(text, loop + call, loop + """var value interface{}
            if expr.kind == "field" {
                value = sqlField(row, expr.qualifier, expr.name)
            } else {
                value = evalSQLExpr(expr, []sqlExecRow{row}, row)
            }""")
    return gate.write_position_overlay(tmp, source, trial)


def build(tmp, arm, flags, spec=None):
    spec = spec or SPEC
    binary, env, output = build_checked(tmp, arm, flags, spec.test_pattern)
    gate.verify_checks(output, spec)
    print(arm, "group field parity passed", flush=True)
    return binary, env


def query_labels():
    return [f"{key}_{n}_{w}" for n in (4, 256) for key in ("field", "mixed", "expr") for w in (0, 4)]


SPEC = gate.Protocol(
    "BenchmarkSQLGroupField", tuple(query_labels()),
    Path("recovery-artifacts/sql-group-field-001/controls.jsonl"), "Test",
    ("SQLGroupFieldParity", "SQLGroupKeyParts", "SQLParallelProjection/keep_256_4",
     "SQLParallelProjection/half_256_4", "SQLParallelProjection/drop_256_4"),
    test_pattern="^TestSQL(GroupFieldParity|GroupKeyParts|GroupFieldQueries|ParallelProjection)$",
    parity_prefix="SQLGroupFieldQueries/", candidate="direct",
    quiet_core=True, core_intervals=12, wait_after_build=True)


ORDERED = gate.Protocol(
    "BenchmarkSQLOrderedGroupField",
    tuple(f"{path}_{n}_{w}" for n in (4, 256) for path in ("indexed", "fallback") for w in (0, 4)),
    Path("recovery-artifacts/sql-ordered-group-field-001/controls.jsonl"), "Test",
    ("SQLGroupFieldParity", "SQLGroupKeyParts"),
    test_pattern="^TestSQL(GroupFieldParity|GroupKeyParts|OrderedGroupField)$",
    parity_prefix="SQLOrderedGroupField/", candidate="direct",
    quiet_core=True, core_intervals=12, wait_after_build=True)


AGGREGATE = gate.Protocol(
    "BenchmarkSQLOrderedAggregateFields",
    tuple(f"{path}_{n}" for n in (4, 128) for path in ("star", "sum", "multi")),
    Path("recovery-artifacts/sql-ordered-aggregate-001/controls.jsonl"), "Test",
    ("SQLAggregateArgument",), test_pattern="^TestSQL(AggregateArgument|OrderedAggregateFields)$",
    parity_prefix="SQLOrderedAggregateFields/", candidate="direct",
    quiet_core=True, core_intervals=12, wait_after_build=True)


STREAM = replace(
    AGGREGATE, benchmark="BenchmarkSQLOrderedAggregateStream",
    receipt=Path("recovery-artifacts/sql-ordered-aggregate-stream-001/controls.jsonl"),
    required=AGGREGATE.required + ("SQLAggregateStateReset",)
    + tuple(f"SQLAggregateIsolation/{i}" for i in range(1, 5))
    + tuple("SQLAggregateStreamStop/" + k for k in ("limit", "visitor", "argument", "zero"))
    + tuple(AGGREGATE.parity_prefix + k for k in AGGREGATE.cells),
    test_pattern="^TestSQL(AggregateArgument|AggregateStateReset|AggregateIsolation|AggregateStreamStop|OrderedAggregateFields|OrderedAggregateStream)$",
    parity_prefix="SQLOrderedAggregateStream/")


AGGREGATE_PAIR = replace(
    STREAM, benchmark="BenchmarkSQLOrderedAggregate", receipt=AGGREGATE.receipt,
    cells=tuple(f"{path}/{cell}" for path in ("Fields", "Stream") for cell in AGGREGATE.cells),
    required=tuple(k for k in STREAM.required if not k.startswith(AGGREGATE.parity_prefix)),
    parity_prefix="SQLOrderedAggregate")


SMALL_FIELDS = replace(
    AGGREGATE, cells=tuple(f"{path}_{n}" for n in (0, 1) for path in ("star", "sum", "multi")),
    parity_prefix="SQLAggregateSmallFields/")
SMALL_STREAM = replace(
    SMALL_FIELDS, parity_prefix="SQLAggregateSmallStream/",
    test_pattern="^TestSQL(AggregateArgument|AggregateStateReset|AggregateSmallFields|AggregateSmallStream)$",
    required=("SQLAggregateArgument", "SQLAggregateStateReset")
    + tuple(SMALL_FIELDS.parity_prefix + key for key in SMALL_FIELDS.cells))


STATE_PROFILES = (SMALL_FIELDS, SMALL_STREAM, AGGREGATE, STREAM)
STATE_PAIR = replace(
    AGGREGATE_PAIR, benchmark="BenchmarkSQLOrderedState", candidate="reuse",
    receipt=Path("recovery-artifacts/sql-ordered-state-001/controls.jsonl"),
    cells=tuple(spec.parity_prefix.removeprefix("SQL") + key for spec in STATE_PROFILES for key in spec.cells),
    test_pattern="^TestSQL(AggregateArgument|AggregateStateReset|AggregateIsolation|AggregateStreamStop|"
                 "AggregateSmall(Fields|Stream)|OrderedAggregate(Fields|Stream))$",
    parity_prefix="SQL")


INT_KEY = replace(STATE_PAIR, required=STATE_PAIR.required + ("SQLOrderedIntKey",),
                  test_pattern=STATE_PAIR.test_pattern.replace("AggregateArgument", "OrderedIntKey|AggregateArgument"))
KEY_KINDS = ("wide", "negative", "minus", "text", "unsigned")
KEY_RANGE = replace(
    INT_KEY, cells=tuple(f"{path}_{kind}_{n}" for n in (4, 128)
                         for kind in KEY_KINDS
                         for path in ("fields", "stream")),
    parity_prefix="SQLOrderedKeyRange/", required=("SQLOrderedIntKey",),
    test_pattern="^TestSQLOrdered(IntKey|KeyRange)$")
DECIMAL_PAIR = replace(
    INT_KEY, benchmark="BenchmarkSQLOrderedDecimal", candidate="decimal",
    receipt=Path("recovery-artifacts/sql-ordered-decimal-001/controls.jsonl"),
    cells=INT_KEY.cells + tuple("OrderedKeyRange/" + k for k in KEY_RANGE.cells),
    test_pattern=INT_KEY.test_pattern.replace("OrderedIntKey", "OrderedIntKey|OrderedKeyRange"))


PROJECTION_NAMES = replace(
    STATE_PAIR, required=STATE_PAIR.required + ("SQLOrderedProjectionNames", "CH042ColumnarDictionaryGroupTwoLevelUsesCodes"),
    test_pattern=STATE_PAIR.test_pattern + "|^Test(SQLOrderedProjectionNames|CH042ColumnarDictionaryGroupTwoLevelUsesCodes)$")


NAME_CALLERS = (
    "SQLOrderedProjectionNames", "SQLProjectionNameCallers",
    "CH042ColumnarDictionaryGroupMatchesRowSemantics", "CH042ColumnarDictionaryGroupSupportsPackedCodes",
    "CHG01GroupByWithoutOrderUsesExternalSpill", "CHG01CacheStreamGroupByWithoutOrderUsesExternalSpill",
    "CHG01GroupBySpillCleansFilesAfterDiskBudgetFailure")
NAME_COSTS = replace(
    PROJECTION_NAMES, cells=("implicit", "mixed", "literal", "late", "early", "filtered"),
    required=NAME_CALLERS, parity_prefix="SQLProjectionNameCosts/",
    test_pattern="^Test(" + "|".join(NAME_CALLERS) + "|SQLProjectionNameCosts)$")
NAMES_PAIR = replace(
    PROJECTION_NAMES, benchmark="BenchmarkSQLProjectionNames", candidate="names",
    receipt=Path("recovery-artifacts/sql-projection-names-001/controls.jsonl"),
    cells=PROJECTION_NAMES.cells + tuple("ProjectionNameCosts/" + k for k in NAME_COSTS.cells),
    required=tuple(dict.fromkeys(PROJECTION_NAMES.required + NAME_CALLERS)),
    test_pattern=PROJECTION_NAMES.test_pattern + "|" + NAME_COSTS.test_pattern)


GLOBAL_ARGS = replace(
    NAME_COSTS, cells=("star", "count", "sum", "mixed", "expression", "fallback"),
    required=tuple(f"SQLGlobalArgumentIsolation/{i}" for i in range(1, 5)),
    parity_prefix="SQLGlobalArgumentPlan/", test_pattern="^TestSQLGlobalArgument(Plan|Isolation)$")
GLOBAL_QUERIES = replace(
    GLOBAL_ARGS, cells=tuple(f"{case}_{n}" for n in (0, 1, 256) for case in GLOBAL_ARGS.cells if case != "fallback"),
    required=GLOBAL_ARGS.required + ("SQLGlobalArgumentOwnership",),
    parity_prefix="SQLGlobalArgumentQueries/", test_pattern="^TestSQLGlobalArgument(Queries|Ownership|Isolation)$")
GLOBAL_PAIR = replace(
    GLOBAL_QUERIES, benchmark="BenchmarkSQLGlobalArguments", candidate="borrow",
    receipt=Path("recovery-artifacts/sql-global-arguments-001/controls.jsonl"),
    cells=tuple("GlobalArgumentPlan/" + k for k in GLOBAL_ARGS.cells)
    + tuple("GlobalArgumentQueries/" + k for k in GLOBAL_QUERIES.cells),
    parity_prefix="SQL", test_pattern="^TestSQLGlobalArgument(Plan|Queries|Ownership|Isolation)$")


NATIVE_CHECKS = (
    "CompiledSQLNativeDataflowMatchesGlobalAggregates", "CompiledSQLNativeDataflowMatchesGroupedAggregates",
    "CompiledSQLNativeDataflowAggregateRejectsUnsupportedShapes", "CompiledSQLNativeDataflowAggregateChecksContext",
    "CompiledSQLAutomaticNativeConditionalAggregates",
    "CompiledSQLAutomaticNativeConditionalAggregateKeepsExplicitFilterOnFallback",
    "SQLAggregateArgumentField")
NATIVE_ARGS = replace(
    GLOBAL_ARGS, cells=("star", "count", "mixed", "predicate", "conditional", "multiple", "filtered", "fallback"),
    required=NATIVE_CHECKS, parity_prefix="SQLNativeArgumentPlan/",
    test_pattern="^Test(" + "|".join(NATIVE_CHECKS) + "|SQLNativeArgumentPlan)$")
NATIVE_QUERIES = replace(
    NATIVE_ARGS, cells=tuple(f"{case}_{n}" for n in (0, 1, 256)
                             for case in NATIVE_ARGS.cells if case not in ("filtered", "fallback")),
    required=NATIVE_CHECKS + tuple(f"SQLNativeArgumentOwnership/{i}" for i in range(1, 5)),
    parity_prefix="SQLNativeArgumentQueries/",
    test_pattern="^Test(" + "|".join(NATIVE_CHECKS) + "|SQLNativeArgument(Queries|Ownership))$")


NATIVE_PAIR = replace(
    NATIVE_QUERIES, parity_prefix="SQL", benchmark="BenchmarkSQLNativeArguments", candidate="borrow",
    receipt=Path("recovery-artifacts/sql-native-arguments-001/controls.jsonl"),
    cells=tuple(part.parity_prefix.removeprefix("SQL") + case
                for part in (NATIVE_ARGS, NATIVE_QUERIES) for case in part.cells),
    test_pattern=NATIVE_QUERIES.test_pattern + "|^TestSQLNativeArgumentPlan$")

ARGUMENT_FIELDS = replace(
    NATIVE_QUERIES, parity_prefix="SQL", benchmark="BenchmarkSQLAggregateArgumentFields", candidate="field",
    receipt=Path("recovery-artifacts/sql-argument-fields-001/controls.jsonl"),
    cells=tuple(part.parity_prefix.removeprefix("SQL") + case
                for part in (NATIVE_QUERIES, GLOBAL_QUERIES) for case in part.cells),
    required=NATIVE_QUERIES.required + GLOBAL_QUERIES.required,
    test_pattern=NATIVE_QUERIES.test_pattern + "|" + GLOBAL_QUERIES.test_pattern)


FILTER_FIELDS = replace(
    NATIVE_QUERIES, parity_prefix="SQL", benchmark="BenchmarkSQLAggregateFilterFields", candidate="field",
    receipt=Path("recovery-artifacts/sql-filter-fields-001/controls.jsonl"),
    cells=tuple(part.parity_prefix.removeprefix("SQL") + case
                for part in (NATIVE_QUERIES, GLOBAL_QUERIES) for case in part.cells),
    required=NATIVE_QUERIES.required + GLOBAL_QUERIES.required + ("SQLAggregateFilterField",),
    test_pattern=NATIVE_QUERIES.test_pattern + "|" + GLOBAL_QUERIES.test_pattern + "|^TestSQLAggregateFilterField$")


def filter_fields_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    old = "value := evalSQLExpr(*aggregate.filter, []sqlExecRow{row}, row)"
    trial = replace_once(source.read_text(), old, """var value interface{}
        if aggregate.filter.kind == "field" {
            value = sqlField(row, aggregate.filter.qualifier, aggregate.filter.name)
        } else {
            value = evalSQLExpr(*aggregate.filter, []sqlExecRow{row}, row)
        }""")
    return gate.write_position_overlay(tmp, source, trial)


def aggregate_arguments_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    old = """func (aggregate *sqlStreamAggregate) add(row sqlExecRow) error {
	return aggregate.addWithGroup([]sqlExecRow{row}, row)
}"""
    new = """func (aggregate *sqlStreamAggregate) add(row sqlExecRow) error {
	if aggregate.arg != nil && aggregate.arg.kind == "field" {
		return aggregate.addWithGroup(nil, row)
	}
	return aggregate.addWithGroup([]sqlExecRow{row}, row)
}"""
    return gate.write_position_overlay(tmp, source, replace_once(text, old, new))


def native_arguments_overlay(tmp):
    source = Path("hat/hatSql/m052c_native_dataflow.go").resolve()
    text = source.read_text()
    start = text.index("func nativeSQLDataflowAggregateExpression(")
    end = text.index("func nativeSQLDataflowConditionalAggregate(", start)
    block = text[start:end]
    for old, new, count in (
        ("argument := expr.args[0]", "argument := &expr.args[0]", 2),
        ("\tfilter := expr.args[0]", "\tfilter := &expr.args[0]", 1),
        ("argument, filter := expr.args[0], expr.args[1]", "argument, filter := &expr.args[0], &expr.args[1]", 1),
        ("filter := *expr.filter", "filter := expr.filter", 1),
        ("sqlStreamScalarExpr(argument)", "sqlStreamScalarExpr(*argument)", 1),
        ("sqlStreamScalarExpr(filter)", "sqlStreamScalarExpr(*filter)", 1),
        ("aggregate.arg = &argument", "aggregate.arg = argument", 3),
        ("aggregate.filter = &filter", "aggregate.filter = filter", 3),
    ):
        if block.count(old) != count:
            raise ValueError("review native aggregate site " + old)
        block = block.replace(old, new)
    return gate.write_position_overlay(tmp, source, text[:start] + block + text[end:])


def global_arguments_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    start = text.index("func sqlGlobalStreamAggregates(")
    end = text.index('case "ARGMAX", "ARGMIN":', start)
    block = text[start:end]
    for depth in (4, 3):
        old = "argument := expr.args[0]\n" + "\t" * depth + "aggregate.arg = &argument"
        block = replace_once(block, old, "aggregate.arg = &expr.args[0]")
    return gate.write_position_overlay(tmp, source, text[:start] + block + text[end:])


def projection_names_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = replace_once(source.read_text(),
                        "columns := sqlColumns(q.selects)\n\tprojections := make([]sqlOrderedGroupProjection, len(q.selects))",
                        "projections := make([]sqlOrderedGroupProjection, len(q.selects))")
    text = replace_once(text, "projection := sqlOrderedGroupProjection{column: columns[index]}",
                        """projection := sqlOrderedGroupProjection{column: item.alias}
        if projection.column == "" {
            if item.expr.kind == "field" {
                projection.column = item.expr.name
            } else if item.expr.kind == "func" {
                projection.column = strings.ToLower(item.expr.name)
            }
        }""")
    return gate.write_position_overlay(tmp, source, text)


def int_key_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    old = 'currentKey := fmt.Sprintf("%#v", value)'
    if text.count(old) != 2:
        raise ValueError("unexpected ordered key sites")
    trial = text.replace(old, """var currentKey string
        if id, ok := value.(int64); ok {
            currentKey = strconv.FormatInt(id, 10)
        } else {
            currentKey = fmt.Sprintf("%#v", value)
        }""")
    return gate.write_position_overlay(tmp, source, trial)


def state_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    text = source.read_text()
    allocation = "aggregates = make([]sqlOrderedAggregate, len(projections))"
    reset = allocation + """
			for index, projection := range projections {
				if projection.aggregate != nil {
					aggregates[index] = *projection.aggregate
				}
			}"""
    # Only reuse storage within this execution. Keep the full reset on
    # every boundary, after the preceding group's result has been emitted.
    for prefix in ("key, groupValue = currentKey, value", "groupValue = value"):
        block = "\n\t\t\t" + prefix + "\n\t\t\t" + reset
        text = replace_once(text, block, block.replace(allocation, "if aggregates == nil { " + allocation + " }"))
    return gate.write_position_overlay(tmp, source, text)


def aggregate_overlay(tmp):
    source = Path("hat/hatSql/query.go").resolve()
    call = "value := evalSQLExpr(aggregate.field, []sqlExecRow{row}, row)"
    trial = replace_once(source.read_text(), call, """var value interface{}
    if aggregate.field.kind == "field" {
        value = sqlField(row, aggregate.field.qualifier, aggregate.field.name)
    } else {
        value = evalSQLExpr(aggregate.field, []sqlExecRow{row}, row)
    }""")
    return gate.write_position_overlay(tmp, source, trial)


def ordered_overlay(tmp):
    return field_overlay(tmp, "expressionIndex")


def timing(spec=SPEC):
    from sql_secondary_controls import require_fts205
    require_fts205()
    if spec == ARGUMENT_FIELDS:
        return gate.paired_binaries(spec, aggregate_arguments_overlay)
    if spec == NATIVE_PAIR:
        return gate.paired_binaries(spec, native_arguments_overlay)
    if spec == FILTER_FIELDS:
        return gate.paired_binaries(spec, filter_fields_overlay)
    if spec == GLOBAL_PAIR:
        return gate.paired_binaries(spec, global_arguments_overlay)
    if spec == NAMES_PAIR:
        return gate.paired_binaries(spec, projection_names_overlay)
    if spec == DECIMAL_PAIR:
        return gate.paired_binaries(spec, int_key_overlay)
    if spec == STATE_PAIR:
        return gate.paired_binaries(spec, state_overlay)
    if spec == AGGREGATE_PAIR:
        return gate.paired_binaries(spec, aggregate_overlay)
    if spec not in (SPEC, ORDERED):
        raise ValueError("unexpected group field plan")
    return gate.paired_binaries(spec, ordered_overlay if spec == ORDERED else overlay)


def verify_pair(commands, env, *, spec):
    if spec == ARGUMENT_FIELDS:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged aggregate argument controls disagree")
        check_aggregate_arguments(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == NATIVE_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged native argument controls disagree")
        check_native_arguments(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == FILTER_FIELDS:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged filter controls disagree")
        check_filter_fields(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == GLOBAL_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged global argument controls disagree")
        check_global_arguments(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == NAMES_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged projection controls disagree")
        check_projection_names(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == DECIMAL_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged decimal controls disagree")
        check_decimal(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == STATE_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, spec)
        if aggregate_costs(binary.parent, "control", [], spec) != primary:
            raise ValueError("unchanged state controls disagree")
        check_state(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, spec))
        return
    if spec == AGGREGATE_PAIR:
        binary = commands[spec.baseline]
        primary = aggregate_profile(binary, env, spec.baseline, STREAM)
        if aggregate_costs(binary.parent, "control", [], STREAM) != primary:
            raise ValueError("unchanged aggregate controls disagree")
        check_aggregate(primary, aggregate_profile(commands[spec.candidate], env, spec.candidate, STREAM))
        return
    if spec == ORDERED:
        binary = commands[spec.baseline]
        primary = ordered_profile(binary, env, spec.baseline)
        if ordered_costs(binary.parent, "control", []) != primary:
            raise ValueError("unchanged ordered grouping controls disagree")
        check_ordered(primary, ordered_profile(commands[spec.candidate], env, spec.candidate))
        return
    if spec != SPEC:
        raise ValueError("unexpected group field plan")
    binary = commands[spec.baseline]
    primary = profile(binary, env, spec.baseline)
    if queries(binary.parent, "control", []) != primary:
        raise ValueError("unchanged queries disagree")
    check_savings(primary, profile(commands[spec.candidate], env, spec.candidate))


def group_frame(binary, env, arm, name):
    symbol = "^" + re.escape(TRIGRAM_PACKAGE + name) + "$"
    asm = subprocess.check_output(["go", "tool", "objdump", "-s", symbol, binary], env=env, text=True)
    frame = frame_size(asm, name, package=TRIGRAM_PACKAGE)
    print(arm, "frame", frame, flush=True)
    return frame


def measure(tmp, arm, flags):
    binary, env = build(tmp, arm, flags)
    frame = group_frame(binary, env, arm, "groupSQLRowsWithLimit")
    child = dict(env, SQL_GROUP_FIELD_HEAP="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLGroupFieldHeap$"],
                                     cwd=tmp, env=child, text=True)
    rows = re.findall(r"group-field (\w+) (\d+) (\d+) (\d+)$", output, re.M)
    keys = [(case, str(n)) for n in (1, 256) for case in ("field", "literal", "mixed")]
    if [(case, n) for case, n, *_ in rows] != [key for key in keys for _ in range(5)]:
        raise ValueError("incomplete heap samples")
    costs = {}
    for key in keys:
        samples = [(int(b), int(m)) for case, n, b, m in rows if (case, n) == key]
        print(arm, key, samples, flush=True)
        if len(set(samples)) != 1:
            raise ValueError(f"unstable grouping costs {key}")
        costs[key] = samples[0]
    return frame, costs


def queries(tmp, arm, flags):
    binary, env = build(tmp, arm, flags)
    return profile(binary, env, arm)


def profile(binary, env, arm, spec=SPEC):
    name = spec.parity_prefix.rstrip("/")
    child = dict(env, SQL_GROUP_QUERY_PROFILE="1", GOMAXPROCS="1", GOMEMLIMIT="off", GOGC="100")
    result = subprocess.run([binary, "-test.v", "-test.memprofilerate=1", "-test.run=^Test" + name + "$"],
                            cwd=binary.parent, env=child, text=True, stdout=subprocess.PIPE, timeout=180)
    print(arm, result.stdout, flush=True)
    result.check_returncode()
    key_range = spec.parity_prefix == KEY_RANGE.parity_prefix
    pattern = r"(\w+) (\d+) (\d+) (\d+) (\d+) (\d+) (\d+)"
    pattern = r"\bkeygrid " + pattern + r" (\d+)$" if key_range else r"\bgrid " + pattern + "$"
    rows = re.findall(pattern, result.stdout, re.M)
    if [(k, i) for k, i, *_ in rows] != [(k, str(i)) for k in spec.cells for i in range(5)]:
        raise ValueError("missing query batches")
    costs = {}
    for key, _, size, count, assertions, switches, tiny, *extra in rows:
        larger = int(extra[0]) if key_range else 0
        cost = (int(size) - 48 * int(assertions) - 64 * int(switches) - 80 * larger,
                int(count) - int(assertions) - int(switches) - larger, int(tiny))
        if min(cost[:2]) <= 0 or costs.setdefault(key, cost) != cost:
            raise ValueError("unstable query " + key)
    print(arm, costs, flush=True)
    return costs


def compare_queries(tmp):
    primary = queries(tmp, "primary", [])
    if queries(tmp, "control", []) != primary:
        raise ValueError("unchanged queries disagree")
    flag = overlay(tmp)
    trial = queries(tmp, "direct", [flag])
    check_savings(primary, trial)
    build(tmp, "primary-race", ["-race"])
    build(tmp, "direct-race", ["-race", flag])


def check_savings(primary, trial):
    for key, (size, count, tiny) in primary.items():
        saved = 0 if key.startswith("expr_") else 16 * 256
        if trial[key] != (size - 112 * saved, count - saved, tiny):
            raise ValueError("unexpected query savings " + key)


def aggregate_costs(tmp, arm, flags, spec):
    binary, env = build(tmp, arm, flags, spec)
    return aggregate_profile(binary, env, arm, spec)


def aggregate_profile(binary, env, arm, spec):
    if spec == ARGUMENT_FIELDS:
        frames = tuple(group_frame(binary, env, arm, name) for name in (
            "(*sqlStreamAggregate).addWithGroup", "executeNativeSQLDataflowAggregates",
            "executeSQLGlobalAggregateStream"))
        costs = {part.parity_prefix.removeprefix("SQL") + key: cost
                 for part in (NATIVE_QUERIES, GLOBAL_QUERIES)
                 for key, cost in profile(binary, env, arm, part).items()}
        if tuple(costs) != spec.cells:
            raise ValueError("inconsistent aggregate argument profiles")
        return frames, costs
    if spec == FILTER_FIELDS:
        frames = tuple(group_frame(binary, env, arm, name) for name in (
            "(*sqlStreamAggregate).addWithGroup", "executeNativeSQLDataflowAggregates",
            "executeSQLGlobalAggregateStream"))
        costs = {part.parity_prefix.removeprefix("SQL") + key: cost
                 for part in (NATIVE_QUERIES, GLOBAL_QUERIES)
                 for key, cost in profile(binary, env, arm, part).items()}
        if tuple(costs) != spec.cells:
            raise ValueError("inconsistent filter profiles")
        return frames, costs
    if spec in (NATIVE_ARGS, NATIVE_QUERIES, NATIVE_PAIR):
        frames = tuple(group_frame(binary, env, arm, name) for name in (
            "nativeSQLDataflowAggregateExpression", "nativeSQLDataflowAggregatePlan",
            "executeNativeSQLDataflowAggregates"))
        if spec == NATIVE_PAIR:
            costs = {part.parity_prefix.removeprefix("SQL") + key: cost
                     for part in (NATIVE_ARGS, NATIVE_QUERIES)
                     for key, cost in profile(binary, env, arm, part).items()}
            if tuple(costs) != spec.cells:
                raise ValueError("inconsistent native argument profiles")
            return frames, costs
        return frames, profile(binary, env, arm, spec)
    if spec in (GLOBAL_ARGS, GLOBAL_QUERIES, GLOBAL_PAIR):
        frames = tuple(group_frame(binary, env, arm, name) for name in (
            "sqlGlobalStreamAggregates", "executeSQLGlobalAggregateStream", "(*sqlStreamAggregate).addWithGroup"))
        if spec == GLOBAL_PAIR:
            costs = {part.parity_prefix.removeprefix("SQL") + key: cost
                     for part in (GLOBAL_ARGS, GLOBAL_QUERIES)
                     for key, cost in profile(binary, env, arm, part).items()}
            if tuple(costs) != spec.cells:
                raise ValueError("inconsistent global argument profiles")
            return frames, costs
        return frames, profile(binary, env, arm, spec)
    if spec == NAMES_PAIR:
        frames, costs = aggregate_profile(binary, env, arm, PROJECTION_NAMES)
        planner_frames, planner = aggregate_profile(binary, env, arm, NAME_COSTS)
        costs.update({"ProjectionNameCosts/" + k: v for k, v in planner.items()})
        if frames[2] != planner_frames[0] or tuple(costs) != spec.cells:
            raise ValueError("inconsistent projection profiles")
        return frames + planner_frames[1:], costs
    if spec == NAME_COSTS:
        frames = tuple(group_frame(binary, env, arm, name) for name in (
            "sqlOrderedGroupProjections", "sqlSpilledGroupAggregateProjections",
            "sqlColumnarDictionaryGroupAggregatePlan"))
        return frames, profile(binary, env, arm, spec)
    names = ["(*sqlOrderedAggregate).add", "executeSQLOrderedGroupAggregate"]
    if spec == PROJECTION_NAMES:
        names.append("sqlOrderedGroupProjections")
    if spec in (STREAM, SMALL_STREAM, STATE_PAIR, INT_KEY, KEY_RANGE, DECIMAL_PAIR, PROJECTION_NAMES):
        names.extend(("executeSQLIndexedGroupAggregateStream", "executeSQLIndexedGroupAggregateStream.func2"))
    frames = tuple(group_frame(binary, env, arm, name) for name in names)
    if spec in (KEY_RANGE, DECIMAL_PAIR):
        # Isolate runtime type-assertion cache growth across key types.
        costs = {}
        for kind in KEY_KINDS:
            part = replace(KEY_RANGE, cells=tuple(k for k in KEY_RANGE.cells if k.split("_")[1] == kind))
            costs.update(profile(binary, dict(env, SQL_ORDERED_KEY_KIND=kind), arm, part))
        if set(costs) != set(KEY_RANGE.cells):
            raise ValueError("incomplete key range profiles")
        if spec == KEY_RANGE:
            return frames, costs
        ranges = {"OrderedKeyRange/" + k: costs[k] for k in KEY_RANGE.cells}
    if spec in (STATE_PAIR, INT_KEY, DECIMAL_PAIR, PROJECTION_NAMES):
        costs = {part.parity_prefix.removeprefix("SQL") + key: cost for part in STATE_PROFILES
                 for key, cost in profile(binary, env, arm, part).items()}
        if spec == DECIMAL_PAIR:
            costs.update(ranges)
        if tuple(costs) != spec.cells:
            raise ValueError("incomplete state profiles")
        return frames, costs
    fields = SMALL_FIELDS if spec == SMALL_STREAM else AGGREGATE
    costs = {"Fields/" + key: cost for key, cost in profile(binary, env, arm, fields).items()}
    if spec in (STREAM, SMALL_STREAM):
        for key, cost in profile(binary, env, arm, spec).items():
            costs["Stream/" + key] = cost
    return frames, costs


def decimal_savings(key):
    # CP4759 and CP4760, bytes and allocations per 16-query batch.
    path, case = key.split("/")
    if path == "OrderedKeyRange":
        mode, kind, _ = case.split("_")
        if kind in ("text", "unsigned"):
            return 0, 0
        return (360 if kind == "minus" else 368) + (8 if mode == "stream" else 0), 4
    if case.endswith("_0"):
        return 0, 0
    if case.endswith("_128"):
        if path.endswith("Stream"):
            return 6128, 2884
        return (5992 if case == "multi_128" else 6120), 2884
    return (368 if path.endswith("Stream") else 360), 4


def check_decimal(primary, candidate):
    frames, trial = candidate
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("decimal frame grew")
    for key in DECIMAL_PAIR.cells:
        size, count, tiny = primary[1][key]
        saved_bytes, saved_count = decimal_savings(key)
        new_size, new_count, new_tiny = trial[key]
        if (size - new_size, count - new_count) != (saved_bytes, saved_count) or new_tiny > tiny:
            raise ValueError("unexpected decimal cost " + key)


def check_projection_names(primary, candidate):
    frames, trial = candidate
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("projection frame grew")
    # CP4764 planner deltas per 16 calls, including tiny objects.
    planner = {"implicit": (512, 16, 0), "mixed": (1536, 16, 0),
               "literal": (640, 32, 8), "late": (1536, 16, 0),
               "early": (2048, 80, 32), "filtered": (512, 16, 0)}
    for key in NAMES_PAIR.cells:
        path, case = key.split("/")
        if path == "ProjectionNameCosts":
            delta = planner[case]
        else:
            delta = (1536 if case.startswith("multi_") else 512, 16, 0)
        if tuple(a - b for a, b in zip(primary[1][key], trial[key], strict=True)) != delta:
            raise ValueError("unexpected projection savings " + key)


def compare_filter_fields(tmp):
    frames, costs = aggregate_costs(tmp, "primary", [], FILTER_FIELDS)
    if aggregate_costs(tmp, "control", [], FILTER_FIELDS) != (frames, costs):
        raise ValueError("unchanged filter controls disagree")
    flag = filter_fields_overlay(tmp)
    check_filter_fields((frames, costs), aggregate_costs(tmp, "field", [flag], FILTER_FIELDS))
    build(tmp, "primary-race", ["-race"], FILTER_FIELDS)
    build(tmp, "field-race", ["-race", flag], FILTER_FIELDS)


def compare_aggregate_arguments(tmp):
    primary = aggregate_costs(tmp, "primary", [], ARGUMENT_FIELDS)
    if aggregate_costs(tmp, "control", [], ARGUMENT_FIELDS) != primary:
        raise ValueError("unchanged aggregate argument controls disagree")
    flag = aggregate_arguments_overlay(tmp)
    check_aggregate_arguments(primary, aggregate_costs(tmp, "field", [flag], ARGUMENT_FIELDS))
    build(tmp, "primary-race", ["-race"], ARGUMENT_FIELDS)
    build(tmp, "field-race", ["-race", flag], ARGUMENT_FIELDS)


def check_aggregate_arguments(primary, candidate):
    frames, costs = primary
    after, trial = candidate
    if any(b > a for a, b in zip(frames, after, strict=True)):
        raise ValueError("aggregate argument frame grew")
    counts = {"GlobalArgumentQueries": {"count": 1, "sum": 1, "mixed": 5}}
    for key, (size, allocations, tiny) in costs.items():
        path, label = key.split("/")
        case, row_count = label.rsplit("_", 1)
        saved = 16 * int(row_count) * counts.get(path, {}).get(case, 0)
        if trial[key] != (size - 112 * saved, allocations - saved, tiny):
            raise ValueError("unexpected aggregate argument savings " + key)


def check_filter_fields(primary, candidate):
    frames, costs = primary
    after, trial = candidate
    if any(b > a for a, b in zip(frames, after, strict=True)):
        raise ValueError("aggregate filter frame grew")
    for key, (size, count, tiny) in costs.items():
        path, label = key.split("/")
        case, rows = label.split("_")
        fields = {"predicate": 1, "conditional": 1, "multiple": 4}.get(case, 0)
        saved = 16 * int(rows) * fields if path == "NativeArgumentQueries" else 0
        if trial[key] != (size - 112 * saved, count - saved, tiny):
            raise ValueError("unexpected filter savings " + key)


def compare_native_arguments(tmp, spec):
    frames, costs = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != (frames, costs):
        raise ValueError("unchanged native argument controls disagree")
    flag = native_arguments_overlay(tmp)
    check_native_arguments((frames, costs), aggregate_costs(tmp, "borrow", [flag], spec))
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "borrow-race", ["-race", flag], spec)


def check_native_arguments(primary, candidate):
    frames, costs = primary
    after, trial = candidate
    if any(b > a for a, b in zip(frames, after, strict=True)):
        raise ValueError("native aggregate frame grew")
    copies = dict(star=0, count=1, mixed=5, predicate=1, conditional=2, multiple=8, filtered=0, fallback=1)
    for key, (size, count, tiny) in costs.items():
        saved = 16 * copies[key.split("/")[-1].split("_")[0]]
        if trial[key] != (size - 320 * saved, count - saved, tiny):
            raise ValueError("unexpected native argument savings " + key)


def compare_global_arguments(tmp, spec):
    primary = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != primary:
        raise ValueError("unchanged global argument controls disagree")
    flag = global_arguments_overlay(tmp)
    check_global_arguments(primary, aggregate_costs(tmp, "borrow", [flag], spec))
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "borrow-race", ["-race", flag], spec)


def check_global_arguments(primary, candidate):
    frames, trial = candidate
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("global argument frame grew")
    for key, (size, count, tiny) in primary[1].items():
        copies = {"star": 0, "mixed": 5}.get(key.split("/")[-1].split("_")[0], 1)
        if trial[key] != (size - 16 * copies * 320, count - 16 * copies, tiny):
            raise ValueError("unexpected global argument savings " + key)


def compare_projection_names(tmp, spec):
    primary = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != primary:
        raise ValueError("unchanged projection controls disagree")
    flag = projection_names_overlay(tmp)
    frames, trial = aggregate_costs(tmp, "names", [flag], spec)
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("projection frame grew")
    for key, (size, count, tiny) in primary[1].items():
        if spec == NAME_COSTS:
            width = 96 if key in ("mixed", "early", "late") else 32
            new_size, new_count, new_tiny = trial[key]
            if size - new_size < 16 * width or count - new_count < 16 or new_tiny > tiny:
                raise ValueError("insufficient projection savings " + key)
            continue
        width = 96 if "/multi_" in key else 32
        if trial[key] != (size - 16 * width, count - 16, tiny):
            raise ValueError("unexpected projection savings " + key)
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "names-race", ["-race", flag], spec)


def compare_int_key(tmp, spec):
    primary = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != primary:
        raise ValueError("unchanged key controls disagree")
    flag = int_key_overlay(tmp)
    frames, trial = aggregate_costs(tmp, "decimal", [flag], spec)
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("ordered key frame grew")
    for key, (size, count, _) in primary[1].items():
        new_size, new_count, _ = trial[key]
        if new_size > size or new_count > count:
            raise ValueError("ordered key allocation regression " + key)
        if spec == KEY_RANGE and key.split("_")[1] in ("text", "unsigned") and trial[key] != primary[1][key]:
            raise ValueError("ordered key fallback changed " + key)
        if spec == INT_KEY and key.endswith("_128") and (new_size == size or new_count == count):
            raise ValueError("missing ordered key savings " + key)
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "decimal-race", ["-race", flag], spec)


def compare_state(tmp, spec):
    primary = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != primary:
        raise ValueError("unchanged aggregate controls disagree")
    flag = state_overlay(tmp)
    check_state(primary, aggregate_costs(tmp, "reuse", [flag], spec))
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "reuse-race", ["-race", flag], spec)


def check_state(primary, candidate):
    frames, trial = candidate
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("aggregate frame grew")
    for key, (size, count, tiny) in primary[1].items():
        name, groups = key.split("/")[1].split("_")
        saved = 16 * max(0, int(groups) - 1)
        width = 2304 if name == "multi" else 768
        if trial[key] != (size - width * saved, count - saved, tiny):
            raise ValueError("unexpected state savings " + key)


def compare_aggregate(tmp, spec):
    primary = aggregate_costs(tmp, "primary", [], spec)
    if aggregate_costs(tmp, "control", [], spec) != primary:
        raise ValueError("unchanged aggregate controls disagree")
    flag = aggregate_overlay(tmp)
    check_aggregate(primary, aggregate_costs(tmp, "direct", [flag], spec))
    build(tmp, "primary-race", ["-race"], spec)
    build(tmp, "direct-race", ["-race", flag], spec)


def check_aggregate(primary, candidate):
    frames, trial = candidate
    if any(b > a for a, b in zip(primary[0], frames, strict=True)):
        raise ValueError("aggregate frame grew")
    for key, (size, count, tiny) in primary[1].items():
        projection = key.split("/")[1].split("_")[0]
        saved = 16 * 256 * {"star": 0, "sum": 1, "multi": 5}[projection]
        if trial[key] != (size - 112 * saved, count - saved, tiny):
            raise ValueError("unexpected aggregate query savings " + key)


def ordered_costs(tmp, arm, flags):
    binary, env = build(tmp, arm, flags, ORDERED)
    return ordered_profile(binary, env, arm)


def ordered_profile(binary, env, arm):
    return (group_frame(binary, env, arm, "groupSQLRowsOrderedWithLimit"),
            profile(binary, env, arm, ORDERED))


def compare_ordered(tmp):
    primary = ordered_costs(tmp, "primary", [])
    if ordered_costs(tmp, "control", []) != primary:
        raise ValueError("unchanged ordered grouping controls disagree")
    flag = ordered_overlay(tmp)
    check_ordered(primary, ordered_costs(tmp, "direct", [flag]))
    build(tmp, "primary-race", ["-race"], ORDERED)
    build(tmp, "direct-race", ["-race", flag], ORDERED)


def check_ordered(primary, candidate):
    frame, trial = candidate
    if frame > primary[0]:
        raise ValueError("ordered grouping frame grew")
    for key, (size, count, tiny) in primary[1].items():
        saved = 16 * 256 if key.startswith("indexed_") else 0
        if trial[key] != (size - 112 * saved, count - saved, tiny):
            raise ValueError("unexpected ordered query savings " + key)


def compare(tmp):
    primary = measure(tmp, "primary", [])
    if measure(tmp, "control", []) != primary:
        raise ValueError("unchanged controls disagree")
    flag = overlay(tmp)
    frame, costs = measure(tmp, "direct", [flag])
    if frame > primary[0]:
        raise ValueError("group frame grew")
    for key, before in primary[1].items():
        if key[0] == "literal":
            if costs[key] != before:
                raise ValueError("literal control changed")
        elif not all(b < a for a, b in zip(before, costs[key], strict=True)):
            raise ValueError(f"missing savings {key}")
    build(tmp, "primary-race", ["-race"])
    build(tmp, "direct-race", ["-race", flag])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--compare", action="store_true")
    modes.add_argument("--queries", action="store_true")
    modes.add_argument("--ordered-check", action="store_true")
    modes.add_argument("--aggregate-check", action="store_true")
    modes.add_argument("--stream-check", action="store_true")
    modes.add_argument("--stream", action="store_true")
    modes.add_argument("--state", action="store_true")
    modes.add_argument("--int-key-check", action="store_true")
    modes.add_argument("--key-range-check", action="store_true")
    modes.add_argument("--names-check", action="store_true")
    modes.add_argument("--global-args-check", action="store_true")
    modes.add_argument("--global-queries-check", action="store_true")
    modes.add_argument("--native-args-check", action="store_true")
    modes.add_argument("--native-queries-check", action="store_true")
    modes.add_argument("--native-pair-check", action="store_true")
    modes.add_argument("--native-paired", action="store_true")
    modes.add_argument("--aggregate-argument-check", action="store_true")
    modes.add_argument("--aggregate-argument-pair-check", action="store_true")
    modes.add_argument("--aggregate-argument-paired", action="store_true")
    modes.add_argument("--aggregate-arguments", action="store_true")
    modes.add_argument("--filter-fields-check", action="store_true")
    modes.add_argument("--filter-fields", action="store_true")
    modes.add_argument("--filter-pair-check", action="store_true")
    modes.add_argument("--filter-paired", action="store_true")
    modes.add_argument("--native-queries", action="store_true")
    modes.add_argument("--native-args", action="store_true")
    modes.add_argument("--global-queries", action="store_true")
    modes.add_argument("--global-pair-check", action="store_true")
    modes.add_argument("--global-paired", action="store_true")
    modes.add_argument("--global-args", action="store_true")
    modes.add_argument("--names-pair-check", action="store_true")
    modes.add_argument("--names-paired", action="store_true")
    modes.add_argument("--name-costs-check", action="store_true")
    modes.add_argument("--name-costs", action="store_true")
    modes.add_argument("--names", action="store_true")
    modes.add_argument("--key-range", action="store_true")
    modes.add_argument("--decimal-pair-check", action="store_true")
    modes.add_argument("--decimal-paired", action="store_true")
    modes.add_argument("--int-key", action="store_true")
    modes.add_argument("--state-pair-check", action="store_true")
    modes.add_argument("--state-paired", action="store_true")
    modes.add_argument("--small-check", action="store_true")
    modes.add_argument("--small", action="store_true")
    modes.add_argument("--aggregate", action="store_true")
    modes.add_argument("--aggregate-pair-check", action="store_true")
    modes.add_argument("--aggregate-paired", action="store_true")
    modes.add_argument("--ordered", action="store_true")
    modes.add_argument("--ordered-pair-check", action="store_true")
    modes.add_argument("--ordered-paired", action="store_true")
    modes.add_argument("--pair-check", action="store_true")
    modes.add_argument("--paired", action="store_true")
    args = parser.parse_args()
    if args.pair_check:
        raise SystemExit(0 if gate.paired_binaries(SPEC, overlay, parity_only=True) else 1)
    if args.ordered_pair_check:
        raise SystemExit(0 if gate.paired_binaries(ORDERED, ordered_overlay, parity_only=True) else 1)
    if args.aggregate_pair_check:
        raise SystemExit(0 if gate.paired_binaries(AGGREGATE_PAIR, aggregate_overlay, parity_only=True) else 1)
    if args.state_pair_check:
        raise SystemExit(0 if gate.paired_binaries(STATE_PAIR, state_overlay, parity_only=True) else 1)
    if args.decimal_pair_check:
        raise SystemExit(0 if gate.paired_binaries(DECIMAL_PAIR, int_key_overlay, parity_only=True) else 1)
    if args.names_pair_check:
        raise SystemExit(0 if gate.paired_binaries(NAMES_PAIR, projection_names_overlay, parity_only=True) else 1)
    if args.native_pair_check:
        raise SystemExit(0 if gate.paired_binaries(NATIVE_PAIR, native_arguments_overlay, parity_only=True) else 1)
    if args.aggregate_argument_pair_check:
        raise SystemExit(0 if gate.paired_binaries(ARGUMENT_FIELDS, aggregate_arguments_overlay, parity_only=True) else 1)
    if args.filter_pair_check:
        raise SystemExit(0 if gate.paired_binaries(FILTER_FIELDS, filter_fields_overlay, parity_only=True) else 1)
    if args.global_pair_check:
        raise SystemExit(0 if gate.paired_binaries(GLOBAL_PAIR, global_arguments_overlay, parity_only=True) else 1)
    if (args.paired or args.ordered_paired or args.aggregate_paired or args.state_paired
            or args.decimal_paired or args.names_paired or args.global_paired or args.filter_paired
            or args.native_paired or args.aggregate_argument_paired):
        try:
            plan = ORDERED if args.ordered_paired else SPEC
            if args.aggregate_argument_paired:
                plan = ARGUMENT_FIELDS
            if args.native_paired:
                plan = NATIVE_PAIR
            if args.filter_paired:
                plan = FILTER_FIELDS
            if args.global_paired:
                plan = GLOBAL_PAIR
            if args.names_paired:
                plan = NAMES_PAIR
            if args.decimal_paired:
                plan = DECIMAL_PAIR
            if args.state_paired or args.aggregate_paired:
                plan = STATE_PAIR if args.state_paired else AGGREGATE_PAIR
            raise SystemExit(0 if timing(plan) else 1)
        except (RuntimeError, FileExistsError, ValueError) as error:
            raise SystemExit(str(error)) from None
    with tempfile.TemporaryDirectory(prefix="sql-group-field-", dir="/tmp") as tmp:
        try:
            if args.aggregate_arguments:
                compare_aggregate_arguments(tmp)
            elif args.aggregate_argument_check:
                build(tmp, "primary", [], ARGUMENT_FIELDS)
            elif args.filter_fields:
                compare_filter_fields(tmp)
            elif args.filter_fields_check:
                build(tmp, "primary", [], FILTER_FIELDS)
            elif args.native_queries_check:
                build(tmp, "primary", [], NATIVE_QUERIES)
            elif args.native_args or args.native_queries:
                compare_native_arguments(tmp, NATIVE_QUERIES if args.native_queries else NATIVE_ARGS)
            elif args.native_args_check:
                build(tmp, "primary", [], NATIVE_ARGS)
            elif args.global_queries_check:
                build(tmp, "primary", [], GLOBAL_QUERIES)
            elif args.global_args_check:
                build(tmp, "primary", [], GLOBAL_ARGS)
            elif args.global_args or args.global_queries:
                compare_global_arguments(tmp, GLOBAL_QUERIES if args.global_queries else GLOBAL_ARGS)
            elif args.name_costs_check:
                build(tmp, "primary", [], NAME_COSTS)
            elif args.names_check:
                build(tmp, "primary", [], PROJECTION_NAMES)
            elif args.names or args.name_costs:
                compare_projection_names(tmp, NAME_COSTS if args.name_costs else PROJECTION_NAMES)
            elif args.key_range_check:
                build(tmp, "primary", [], KEY_RANGE)
            elif args.int_key_check:
                build(tmp, "primary", [], INT_KEY)
            elif args.int_key or args.key_range:
                compare_int_key(tmp, KEY_RANGE if args.key_range else INT_KEY)
            elif args.small_check:
                build(tmp, "primary", [], SMALL_STREAM)
            elif args.state or args.small:
                compare_state(tmp, SMALL_STREAM if args.small else STREAM)
            elif args.stream_check:
                build(tmp, "primary", [], STREAM)
            elif args.aggregate or args.stream:
                compare_aggregate(tmp, STREAM if args.stream else AGGREGATE)
            elif args.aggregate_check:
                build(tmp, "primary", [], AGGREGATE)
            elif args.ordered:
                compare_ordered(tmp)
            elif args.ordered_check:
                build(tmp, "primary", [], ORDERED)
            elif args.queries:
                compare_queries(tmp)
            elif args.compare:
                compare(tmp)
            else:
                build(tmp, "primary", [])
        finally:
            print("cleanup_preview=" + tmp, flush=True)
