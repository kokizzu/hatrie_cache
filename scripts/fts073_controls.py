"""One-shot benchmark controls and gated JSON comparisons."""

import argparse
from dataclasses import dataclass, replace
from functools import partial
import hashlib
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time

from ch038_bitmap_setops_paired_benchmark import pin_to_least_busy_cpu
from optimization_go_test_runner import read_proc_stat_cpu_times
from t_u50_benchmark_gate import inspect_host_gate


@dataclass(frozen=True)
class Protocol:
    benchmark: str
    cells: tuple[str, ...]
    receipt: Path
    test: str
    required: tuple[str, ...]
    package: str = "./hat/hatSql"
    allocation_env: str = ""
    test_pattern: str = ""
    parity_prefix: str = "Workloads/"
    candidate: str = ""
    duration: str = "500ms"
    pairs: int = 10
    quiet_core: bool = False
    core_intervals: int = 3
    iterations: tuple[int, ...] = ()
    wait_after_build: bool = False
    core_windows: int = 1
    baseline: str = "primary"

    def benchtime(self, cell):
        if self.iterations:
            return f"{self.iterations[self.cells.index(cell)]}x"
        return self.duration


CALL_TARGETS = {"prepared": ("first", "mixed"), "bound": ("outside", "long"),
                "combined": ("first", "mixed", "outside", "long")}
CALL_VARIANTS = {
    arm: Protocol("BenchmarkFTS087Call", ("first", "short", "mixed", "tie", "transpose", "deleteReplace",
                                         "threeEdits", "boundary", "outside", "long", "valid"),
                  Path(f"recovery-artifacts/call-{arm}-001/controls.jsonl"), "TestFTS087",
                  ("Concurrent",), package="./hat/hatCache", parity_prefix="Call/", candidate=arm,
                  test_pattern="^Test(FTS087|CompileSQLCall|FormatSQLDiagnostic)", duration="1s")
    for arm in CALL_TARGETS
}


CALL_DIRECT = {arm: replace(spec, receipt=Path(f"recovery-artifacts/call-{arm}-002/controls.jsonl"))
               for arm, spec in CALL_VARIANTS.items()}


SUB001 = Protocol(
    "BenchmarkSUB001Transfer", ("large", "fanout", "one", "bitmap", "coalesced", "durable", "unchanged", "unrelated"),
    Path("recovery-artifacts/sub001-001/controls.jsonl"), "Test",
    ("SUB001FailureAtomicity", "QuerySubscriptionsPreserveSnapshotsWhenRefreshFails",
     "QuerySubscriptionFrontierHonorsAsOfUpToAndProgress", "QueryDifferentialSubscriptionMarksResetAfterCoalescing",
     "QueryDifferentialSubscriptionPreservesMultiplicityAndTypes", "StoredBitmapReaders/subscription"),
    parity_prefix="SUB001Transfer/", candidate="transfer", duration="200ms", pairs=8,
    test_pattern="^Test(SUB001|QuerySubscription|QueryDifferentialSubscription|StoredBitmap)")

FTS122 = Protocol(
    "BenchmarkFTS122Lookup", ("exhausted", "third", "late", "gap", "repeated", "short", "missing", "single"),
    Path("recovery-artifacts/fts122-001/controls.jsonl"), "Test",
    ("FTS122PositionParity", "TT024TextIndexIsOptInAndPreservesSQLPhraseSemantics",
     "TT024TextIndexPreservesRepeatedTokenPositions", "TT024TextIndexMaintainsInsertAndUpsert",
     "TT024TextIndexBinaryPersistenceRoundTripAndValidation", "TT024TextIndexUnionAdapterDeduplicatesAndPreservesSourceOrder"),
    package="./hat/hatSchema", parity_prefix="FTS122Lookup/", candidate="stop", duration="200ms", pairs=8,
    test_pattern="^Test(FTS122|TT024TextIndex(IsOptIn|PreservesRepeated|Maintains|BinaryPersistence|Union))")

FTS127 = Protocol(
    "BenchmarkFTS127SQL", ("early", "late", "miss", "repeat", "unicode", "short", "single", "third"),
    Path("recovery-artifacts/fts127-001/controls.jsonl"), "Test",
    ("FTS127Pairs", "SQLContainsPhraseAndProximity", "SQLContainsPhraseRejectsInvalidProximityDistance",
     "SQLContainsPhraseORUsesUnionIndex"), parity_prefix="FTS127SQL/", candidate="stream",
    duration="200ms", pairs=8, test_pattern="^Test(FTS127|SQLContainsPhrase)")

FTS128 = Protocol(
    "BenchmarkFTS128SQL", ("triple", "absent", "bounded", "greedy", "overlap", "unicode", "single", "pair"),
    Path("recovery-artifacts/fts128-001/controls.jsonl"), "Test",
    FTS127.required + ("FTS127SQL", "FTS128Ordinals"), parity_prefix="FTS128SQL/", candidate="ordinal",
    duration="200ms", pairs=8, test_pattern="^Test(FTS12[78]|SQLContainsPhrase)")

FTS143 = Protocol(
    "BenchmarkFTS143SQL", ("early", "late", "absent", "overlap", "unicode", "long", "pair", "bounded"),
    Path("recovery-artifacts/fts143-001/controls.jsonl"), "Test",
    FTS128.required + ("FTS128SQL", "FTS143Overlap", "FTS143GapRules"),
    parity_prefix="FTS143SQL/", candidate="prefix", duration="200ms", pairs=8,
    test_pattern="^Test(FTS12[78]|FTS143|SQLContainsPhrase)")

FTS195 = replace(FTS143, benchmark="BenchmarkFTS195SQL",
                 cells=("shortfall", "equalMiss", "gapMiss", "lastStart", "greedy", "bounded", "unicode", "single"),
                 receipt=Path("recovery-artifacts/fts195-001/controls.jsonl"),
                 required=FTS143.required + ("FTS195LastStart",),
                 parity_prefix="FTS195SQL/", candidate="width",
                 test_pattern="^Test(FTS12[78]|FTS143|FTS195|SQLContainsPhrase)")

FTS195LEFT = replace(FTS195, candidate="left", wait_after_build=True,
                     receipt=Path("recovery-artifacts/fts195left-001/controls.jsonl"))

RPD202 = Protocol(
    "BenchmarkRPD202History", ("wide", "wideDouble", "one", "oneDouble", "batch", "batchDouble", "nullable", "nullableDouble"),
    Path("recovery-artifacts/rpd202-001/controls.jsonl"), "Test",
    ("RPD202Wire", "SQLRowBinaryDeltaRoundTrip", "SQLRowBinaryDeltaRejectsMalformedInput",
     "SQLRowBinaryDeltaReducesMonotonicNumericWireSize", "SQLRowBinaryEnumDeltaRejectsOverflowBeforeNarrowing"),
    parity_prefix="RPD202History/", candidate="history", duration="200ms", pairs=8,
    test_pattern="^Test(RPD202(History|Wire)|SQLRowBinaryDelta|SQLRowBinaryEnumDelta)", wait_after_build=True)

RPD202D = replace(RPD202, benchmark="BenchmarkRPD202Decode",
                  receipt=Path("recovery-artifacts/rpd202d-001/controls.jsonl"),
                  required=("RPD202DecodeWire", *RPD202.required[1:]),
                  test_pattern="^Test(RPD202Decode|SQLRowBinaryDelta|SQLRowBinaryEnumDelta)",
                  parity_prefix="RPD202Decode/", candidate="decode")

RPD159 = Protocol(
    "BenchmarkRPD159Stream", ("fixed", "strings", "mixed", "tiny", "large", "bytes", "empty", "single"),
    Path("recovery-artifacts/rpd159-001/controls.jsonl"), "Test",
    ("RPD159Boundaries", "RPD159Cursor", "SQLRowBinaryStreamRoundTripsTypedRows",
     "SQLRowBinaryStreamFinishesEmptyWithColumnMetadata", "SQLRowBinaryStreamReaderDecodesRowsIncrementally"),
    parity_prefix="RPD159Stream/", candidate="buffered", duration="200ms", pairs=8,
    test_pattern="^Test(RPD159|SQLRowBinaryStream)")

RPD159WIDTH = replace(RPD159, candidate="width", required=(*RPD159.required, "RPD159Width", "RPD159Direct"),
                      receipt=Path("recovery-artifacts/rpd159width-002/controls.jsonl"))

FTS135 = Protocol(
    "BenchmarkFTS135SQL", ("early", "late", "absent", "eight", "nine", "single32", "single256", "unicode"),
    Path("recovery-artifacts/fts135-001/controls.jsonl"), "Test",
    ("FTS135Membership", "FTS127Pairs", "FTS128Ordinals", "SQLContainsPhraseAndProximity",
     "SQLContainsPhraseRejectsInvalidProximityDistance", "SQLContainsPhraseORUsesUnionIndex"),
    parity_prefix="FTS135SQL/", candidate="remaining", duration="200ms", pairs=8,
    test_pattern="^Test(FTS135|SQLContainsPhrase|FTS127Pairs|FTS128)")

FTS031 = replace(FTS135, benchmark="BenchmarkFTS031Membership",
                 cells=FTS135.cells[:5] + ("repeated", "repeatedMiss", "separators"),
                 receipt=Path("recovery-artifacts/fts031-001/controls.jsonl"),
                 required=FTS135.required + ("FTS135SQL", "FTS194Ownership", "FTS031SeparatorInput"),
                 parity_prefix="FTS031Membership/", candidate="membership",
                 test_pattern=FTS135.test_pattern.replace("FTS135", "FTS031|FTS135|FTS194"))

FTS031FILL = replace(FTS031, candidate="fill", receipt=Path("recovery-artifacts/fts031fill-001/controls.jsonl"))
FTS031STREAM = replace(FTS031, candidate="stream", required=FTS031.required + ("FTS031WideQuery",),
                      quiet_core=True, core_intervals=12, duration="fixed", wait_after_build=True,
                      iterations=(1024,) * len(FTS031.cells),
                      receipt=Path("recovery-artifacts/fts031stream-001/controls.jsonl"))

FTS031SIZED = replace(FTS031STREAM, candidate="sized", required=FTS031STREAM.required + ("FTS031SizedQuery",),
                     receipt=Path("recovery-artifacts/fts031sized-001/controls.jsonl"))
FTS031LONG = replace(FTS031SIZED, benchmark="BenchmarkFTSBigQuery",
                     cells=("single", "emptyDoc", "reversed", "missingLast", "duplicates",
                            "missingUnique", "oneLongTerm", "padding"),
                     parity_prefix="FTSBigQuery/", iterations=(32, 32, 16, 16, 128, 128, 256, 256),
                     test_pattern=FTS031SIZED.test_pattern.replace("FTS031", "FTS031|FTSBigQuery"),
                     receipt=Path("recovery-artifacts/fts031long-001/controls.jsonl"))

TR023G = Protocol(
    "BenchmarkTR023GLookup", ("eight", "one", "two", "three", "large", "miss", "fresh", "short"),
    Path("recovery-artifacts/tr023g-001/controls.jsonl"), "Test",
    ("TR023GLifecycle", "FunctionalIndexLookupUpdateDeleteAndDuplicateKeys",
     "FunctionalIndexLookupIntoReusesScratchAndClear", "FunctionalIndexRejectsMissingExtractorAndNilReceiver",
     "FunctionalIndexConcurrentMixedOperations"), package="./hat/hatDataStructure",
    parity_prefix="TR023GLookup/", candidate="direct", duration="200ms", pairs=8,
    test_pattern="^Test(TR023G|FunctionalIndex)", wait_after_build=True)

TR023G_FIXED = replace(
    TR023G, receipt=Path("recovery-artifacts/tr023g-002/controls.jsonl"),
    required=TR023G.required + ("TR023GWideDestination", "TR023GCutoff/127",
                                "TR023GCutoff/128", "TR023GCutoff/129"),
    duration="fixed", quiet_core=True, core_intervals=12,
    iterations=(8388608, 16777216, 16777216, 16777216, 524288, 33554432, 2097152, 2097152))

FTS194 = Protocol(
    "BenchmarkFTS194Tokens", ("one", "short", "duplicates", "distinct", "unicode", "empty", "sqlLate", "sqlSingle"),
    Path("recovery-artifacts/fts194-001/controls.jsonl"), "Test",
    FTS135.required + ("FTS194Ownership", "FTS135SQL"),
    parity_prefix="FTS194Tokens/", candidate="compact", duration="200ms", pairs=8,
    test_pattern="^Test(FTS194|FTS135|SQLContainsPhrase|FTS127Pairs|FTS128)")

FTS194COUNT = replace(FTS194, candidate="counted", receipt=Path("recovery-artifacts/fts194count-001/controls.jsonl"))

FTS134 = Protocol(
    "BenchmarkFTS134SQL", ("hit", "miss", "unicode", "anchor", "fold", "invalid", "empty", "complex"),
    Path("recovery-artifacts/fts134-001/controls.jsonl"), "Test",
    ("FTS134LiteralParity", "CH051RegexLiteralEvaluation", "CH051RegexPredicateLiteralEvaluation",
     "CH051RegexDynamicPatternFallsBackToRuntimeCompilation", "CH051RegexInvalidLiteralKeepsEvaluationError",
     "SQLRegexPredicatesAndExtraction", "SQLRegexReportsInvalidPatternsAndReturnsNullForNoMatch"),
    parity_prefix="FTS134SQL/", candidate="literal", duration="200ms", pairs=8,
    test_pattern="^Test(FTS134|CH051Regex|SQLRegex)")

FTS146 = replace(FTS134, benchmark="BenchmarkFTS146SQL",
                 cells=("late", "absent", "repeated", "short", "unicode", "fold", "alternate", "plain"),
                 receipt=Path("recovery-artifacts/fts146-001/controls.jsonl"),
                 required=FTS134.required + ("FTS146SuffixParity",),
                 parity_prefix="FTS146SQL/", candidate="suffix",
                 test_pattern="^Test(FTS146|FTS134LiteralParity|CH051Regex|SQLRegex)")

FTS133 = Protocol(
    "BenchmarkFTS133SQL", ("whole", "zero", "last", "single", "optional", "padded", "missing", "empty"),
    Path("recovery-artifacts/fts133-001/controls.jsonl"), "Test",
    ("FTS133CaptureParity", "CH051RegexLiteralEvaluation", "CH051RegexPredicateLiteralEvaluation",
     "CH051RegexDynamicPatternFallsBackToRuntimeCompilation", "CH051RegexInvalidLiteralKeepsEvaluationError",
     "SQLRegexPredicatesAndExtraction", "SQLRegexReportsInvalidPatternsAndReturnsNullForNoMatch"),
    parity_prefix="FTS133SQL/", candidate="offsets", duration="200ms", pairs=8,
    test_pattern="^Test(FTS133|CH051Regex|SQLRegex)")

FTS129 = Protocol(
    "BenchmarkFTS129SQL", ("suffix", "bookends", "prefix", "miss", "overlap", "adjacent", "contains", "exact"),
    Path("recovery-artifacts/fts129-001/controls.jsonl"), "Test",
    ("FTS129Anchors", "CH056LiteralLikeIsPrepared", "CH056DynamicLikePatternRemainsUnprepared",
     "CH056PreparedLikePreservesPatternSemantics", "CH056PreparedLikeBindsParametersAndPreservesNulls",
     "CH056LiteralLikeColumnarMatcherUsesPreparedProgram", "CH056UnicodeCILikeNGramDoesNotSkipCaseVariantSegment",
     "CH056LiteralLikeBatchEvaluationUsesPreparedProgram"), parity_prefix="FTS129SQL/", candidate="anchors",
    duration="200ms", pairs=8, test_pattern="^Test(FTS129|CH056)")

FTS153 = replace(
    FTS129, benchmark="BenchmarkFTS153SQL",
    cells=("middle", "leading", "several", "overlap", "adjacent", "missing", "open", "single"),
    receipt=Path("recovery-artifacts/fts153-001/controls.jsonl"),
    required=FTS129.required + ("FTS153Interior",), parity_prefix="FTS153SQL/",
    candidate="interior", test_pattern="^Test(FTS153|FTS129|CH056)")

FTS142 = Protocol(
    "BenchmarkFTS142Lookup", ("shortfall", "broken", "late", "spaced", "pair", "mixed", "missing", "single"),
    Path("recovery-artifacts/fts142-001/controls.jsonl"), "Test",
    FTS122.required + ("FTS142RepeatParity", "FTS136Analysis"), package=FTS122.package,
    parity_prefix="FTS142Lookup/", candidate="runs", duration="200ms", pairs=8,
    test_pattern=FTS122.test_pattern.replace("FTS122", "FTS122PositionParity|FTS142|FTS136Analysis"))

FTS123 = Protocol(
    "BenchmarkFTS123Alignment", ("late", "third", "pastEnd", "between", "repeat", "first", "exhausted", "bounded"),
    Path("recovery-artifacts/fts123-001/controls.jsonl"), "Test",
    FTS122.required + ("FTS123ExactSQL",), package=FTS122.package, parity_prefix="FTS123Alignment/",
    candidate="align", duration="200ms", pairs=8, test_pattern=FTS122.test_pattern.replace("FTS122", "FTS12[23]"))

PREFIX_SCAN = Protocol(
    "BenchmarkSQLPrefixScan", ("early", "late", "miss", "repeat", "mixed", "duplicate", "invalid", "empty", "short"),
    Path("recovery-artifacts/sql-prefix-scan-001/controls.jsonl"), "Test",
    ("SQLTextIndexPrefixContains", "SQLTextPrefixContainsWithoutIndex", "SQLTextPrefixResolverRefreshesAndNormalizes"),
    package="./hat/hatCache", parity_prefix="SQLTextPrefixStreamScan/", candidate="stream",
    duration="500ms", pairs=8, quiet_core=True, core_intervals=12, wait_after_build=True,
    test_pattern="^TestSQLText.*Prefix")

RPD204 = Protocol(
    "BenchmarkRPD204Packing", ("byte", "word", "dword", "full", "zero", "one", "seven", "sparse41"),
    Path("recovery-artifacts/rpd204-001/controls.jsonl"), "Test",
    ("RPD204Widths", "BitPackedUint64RoundTripUsesValueWidth", "BitPackedUint64HandlesZeroAndFullWidth",
     "BitPackedUint64RejectsCorruptionAndTrailingBytes", "DefaultValueSuppressionCompactPreservesBitPackedWidths",
     "DefaultValueSuppressionCompactRejectsMalformedPayload", "DefaultValueSuppressionCompactSelectsSparseEncoding",
     "DefaultValueSuppressionCompactKeepsDenseFallback"),
    package="./hat/hatCodec", parity_prefix="RPD204Packing/", candidate="aligned", duration="500ms", pairs=8,
    quiet_core=True, core_intervals=12, wait_after_build=True,
    test_pattern="^Test(RPD204|BitPackedUint64|DefaultValueSuppression)")

ALIGNED_EXTRA = ("bits24", "bits40", "bits48", "bits56")
RPD204INLINE = replace(RPD204, candidate="inline",
                       cells=RPD204.cells + ALIGNED_EXTRA,
                       receipt=Path("recovery-artifacts/rpd204inline-002/controls.jsonl"))

RPD204COMPACT = replace(RPD204INLINE, benchmark="BenchmarkRPD204Compact", candidate="compact",
                        parity_prefix="RPD204Compact/",
                        receipt=Path("recovery-artifacts/rpd204compact-001/controls.jsonl"))

RPD203 = replace(RPD204, benchmark="BenchmarkRPD203Width",
                 cells=("selectbyte", "encodebyte", "selectword", "encodeword",
                        "selectfull", "encodefull", "selectsparse41", "encodesparse41"),
                 receipt=Path("recovery-artifacts/rpd203-001/controls.jsonl"),
                 required=("RPD203Boundaries", *RPD204.required),
                 parity_prefix="RPD203Width/", candidate="union",
                 test_pattern="^Test(RPD203|RPD204|BitPackedUint64|DefaultValueSuppression)")

RPD197PLAN = replace(RPD203, candidate="plan", required=("RPD197Plan", *RPD203.required),
                     receipt=Path("recovery-artifacts/rpd197plan-001/controls.jsonl"),
                     test_pattern=RPD203.test_pattern.replace("RPD203|", "RPD197Plan|RPD203|"))

FTS207COUNT = replace(RPD203, candidate="threshold", required=("FTS207Count", *RPD203.required),
                      receipt=Path("recovery-artifacts/fts207count-001/controls.jsonl"),
                      test_pattern=RPD203.test_pattern.replace("RPD203|", "FTS207Count|RPD203|"))

BOUND_CASES = ("zero", "one", "tie", "sparse", "full")
FLOOR_CASES = ("two", "four", "seven", "winner", "extra", "full", "sparse41",
               "below", "tie", "shorter", "double", "mixed")

FTS207BOUND = replace(
    FTS207COUNT, benchmark="BenchmarkFTS207Bound", candidate="bound",
    cells=tuple(api + case for case in BOUND_CASES for api in ("select", "encode")),
    required=("FTS207BoundEdges", *("FTS207Allocations/bound/" + case for case in BOUND_CASES),
              *FTS207COUNT.required), parity_prefix="FTS207Bound/",
    test_pattern=FTS207COUNT.test_pattern.replace("FTS207Count|", "FTS207|"),
    receipt=Path("recovery-artifacts/fts207bound-001/controls.jsonl"))

FTS207FLOOR = replace(
    FTS207BOUND, benchmark="BenchmarkFTS207Floor", candidate="floor",
    cells=tuple(api + case for case in FLOOR_CASES for api in ("select", "encode")),
    required=("FTS207Floor", "FTS207FloorWide", "FTS207FloorVarints",
              *("FTS207Allocations/floor/" + case for case in FLOOR_CASES), *FTS207BOUND.required),
    parity_prefix="FTS207FloorCases/", receipt=Path("recovery-artifacts/fts207floor-004/controls.jsonl"))

FTS167WIDTH = replace(RPD203, candidate="widthCount", required=("FTS167Width", "RPD197Plan", *FTS207COUNT.required),
                      receipt=Path("recovery-artifacts/fts167width-003/controls.jsonl"),
                      test_pattern=FTS207COUNT.test_pattern.replace("FTS207Count|", "FTS167Width|RPD197Plan|FTS207Count|"))

RPD147SIZE = replace(RPD203, candidate="size", required=("RPD147Sizes", *RPD203.required),
                     receipt=Path("recovery-artifacts/rpd147size-001/controls.jsonl"),
                     test_pattern=RPD203.test_pattern.replace("RPD203|", "RPD147Sizes|RPD203|"))

RPD205 = replace(RPD204, benchmark="BenchmarkRPD205Decode",
                 cells=("byte", "compactbyte", "word", "compactword", "dword", "full", "seven", "sparse41"),
                 receipt=Path("recovery-artifacts/rpd205-001/controls.jsonl"),
                 required=("RPD205Boundaries", *RPD204.required),
                 parity_prefix="RPD205Decode/", candidate="loads",
                 test_pattern="^Test(RPD205|RPD204|BitPackedUint64|DefaultValueSuppression)")

RPD205_EXTRA = tuple(api + cell for cell in ALIGNED_EXTRA for api in ("", "compact"))
RPD205SHIFT = replace(RPD205, candidate="shift",
                      cells=RPD205.cells + RPD205_EXTRA,
                      receipt=Path("recovery-artifacts/rpd205shift-002/controls.jsonl"))

FTS204 = replace(RPD205, benchmark="BenchmarkFTS204Decode", candidate="zeroRead",
                 cells=("zero1024", "compactzero1024", "zero4096", "compactzero4096",
                        "lastone1024", "compactlastone1024", "lastone4096", "compactlastone4096"),
                 receipt=Path("recovery-artifacts/fts204-001/controls.jsonl"),
                 required=("FTS204ZeroWire", *RPD205.required), parity_prefix="FTS204Decode/",
                 test_pattern="^Test(FTS204|RPD205|RPD204|BitPackedUint64|DefaultValueSuppression)")
RPD206 = replace(RPD204, candidate="zeroWrite", required=FTS204.required,
                 receipt=Path("recovery-artifacts/rpd206-001/controls.jsonl"), test_pattern=FTS204.test_pattern)

RPD207 = replace(RPD204, benchmark="BenchmarkRPD207Packing", candidate="balanced",
                 cells=("one", "two", "three", "four", "five", "six", "seven", "sparse41"),
                 receipt=Path("recovery-artifacts/rpd207-003/controls.jsonl"),
                 required=(*RPD204.required, "RPD207Tails"), parity_prefix="RPD207Packing/",
                 test_pattern="^Test(RPD207|RPD204|BitPackedUint64|DefaultValueSuppression)")

RPD207BOOL = replace(RPD204, benchmark="BenchmarkRPD207Bool", candidate="groups",
                     cells=("fifth", "mixed", "dense", "zero", "byte", "tail", "empty"),
                     receipt=Path("recovery-artifacts/rpd207bool-001/controls.jsonl"),
                     required=("BoolBitmapGroupEdges", "BoolBitmapRoundTrip", "BoolBitmapReusesDestination",
                               "BoolBitmapRejectsMalformedFrames", "BoolBitmapRejectsHugeCountsBeforeAllocation",
                               "BoolBitmapKnownFrameSize"),
                     parity_prefix="BoolBitmapGroups/", test_pattern="^TestBoolBitmap")

RPD207CARRY = replace(RPD207, benchmark="BenchmarkRPD207Carry", candidate="carry",
                      cells=("nine", "seventeen", "thirtyThree", "sixtyThree", "sparse41", "short",
                             "byte", "full", "zero", "seven", "word", "dword"),
                      receipt=Path("recovery-artifacts/rpd207carry-004/controls.jsonl"),
                      required=(*RPD207.required, "RPD207CarryEdges"), parity_prefix="RPD207Carry/")

RPD147HEADER = replace(RPD207CARRY, candidate="directCount",
                       receipt=Path("recovery-artifacts/rpd147header-001/controls.jsonl"))

RPD208WIDE = replace(RPD205, benchmark="BenchmarkRPD208Wide", candidate="byteCarry", cells=RPD207CARRY.cells,
                     receipt=Path("recovery-artifacts/rpd208wide-005/controls.jsonl"),
                     required=(*RPD205.required, "RPD208WideEdges"), parity_prefix="RPD208Wide/",
                     test_pattern="^Test(RPD208Wide|RPD205|RPD204|BitPackedUint64|DefaultValueSuppression)")

RPD208 = replace(RPD205, benchmark="BenchmarkRPD208Decode", candidate="reverseBytes", cells=RPD207.cells,
                 receipt=Path("recovery-artifacts/rpd208-005/controls.jsonl"),
                 required=(*RPD205.required, "RPD208Tails"), parity_prefix="RPD208Decode/",
                 test_pattern="^Test(RPD208|RPD205|RPD204|BitPackedUint64|DefaultValueSuppression)")

FTS209 = replace(RPD204, benchmark="BenchmarkFTS209Decode", candidate="setbits",
                 cells=("sparse", "tail", "scattered", "half", "dense", "tiny", "empty", "boundary"),
                 receipt=Path("recovery-artifacts/fts209-001/controls.jsonl"),
                 required=(*RPD204.required, "FTS209Masks"), parity_prefix="FTS209Decode/",
                 test_pattern="^Test(FTS209|RPD204|BitPackedUint64|DefaultValueSuppression)")

RPD147TERMINAL = replace(FTS209, candidate="terminal", benchmark="BenchmarkRPD147Decode",
                         cells=(*FTS209.cells, "short", "mixed", "long"), parity_prefix="RPD147Decode/",
                         receipt=Path("recovery-artifacts/rpd147terminal-002/controls.jsonl"),
                         required=(*FTS209.required, "RPD147Terminal"),
                         test_pattern=FTS209.test_pattern.replace("FTS209|", "RPD147Terminal|RPD147Decode|FTS209|"))

RPD197 = Protocol(
    "BenchmarkRPD197Restore", ("small", "partial", "medium", "large", "empty", "zero", "invalid", "validate"),
    Path("recovery-artifacts/rpd197-001/controls.jsonl"), "Test",
    ("RPD197Errors", "BloomFilterPublicCoreRoundTrip", "BloomFilterHeaderLayoutIsCompact"),
    package="./hat/hatDataStructure", parity_prefix="RPD197Restore/", candidate="reuse", duration="200ms", pairs=8,
    test_pattern="^Test(RPD197|BloomFilter)")

RPD186 = Protocol(
    "BenchmarkRPD186Batch", ("one", "normal", "kilo", "gap", "tail", "overflow", "mixed", "snapshot"),
    Path("recovery-artifacts/rpd186-001/controls.jsonl"), "Test",
    ("RPD186Concurrent", "MetricsBatchBucketParity", "MetricsFractionalLatency",
     "MetricsRecordsIndependentHistogramsAndTransitions", "MetricsRecordsWireBytesByEncoding", "MetricsRecordsQueueTiming"),
    package="./hat/hatReplication", parity_prefix="RPD186Batch/", candidate="direct", duration="200ms", pairs=8,
    test_pattern="^Test(RPD186|Metrics)")

FTS151 = Protocol(
    "BenchmarkFTS151Classes", ("numeric", "identifiers", "punctuation", "short", "letters", "latin", "unicode", "broken"),
    Path("recovery-artifacts/fts151-001/controls.jsonl"), "Test",
    ("FTS151Runes", "CH025TokenPostingsIndexSearchAndUpdates", "CH025TokenPostingsIndexNormalizationAndReusableBuffers",
     "CH025TokenPostingsIndexDeduplicatesRepeatedQueryTokens", "CH025TokenPostingsIndexConcurrentMixedOperations"),
    package="./hat/hatDataStructure", parity_prefix="FTS151Classes/", candidate="classes", duration="200ms", pairs=8,
    test_pattern="^Test(FTS151|CH025TokenPostingsIndex(Search|Normalization|Deduplicates|Concurrent))")

FTS179 = Protocol(
    "BenchmarkFTS179Radius", ("dense", "mixed", "dateline", "polar", "world", "small", "one", "empty"),
    Path("recovery-artifacts/fts179-001/controls.jsonl"), "Test",
    ("FTS179Thresholds", "GeoIndexSubMillimeterBoundaries", "GeoIndexRadiusAcrossDateline"),
    parity_prefix="FTS179Radius/", candidate="prepared", duration="200ms", pairs=8,
    test_pattern="^Test(FTS179|GeoIndex|SQLSpatial)", wait_after_build=True)

FTS173 = Protocol(
    "BenchmarkFTS173Merge", ("dense", "sparse", "large", "tiny", "adopt", "empty", "first", "last"),
    Path("recovery-artifacts/fts173-001/controls.jsonl"), "Test",
    ("FTS173Ranks", "HyperLogLogMergeCombinesPartitionStates", "HyperLogLogMergeRejectsInvalidStateWithoutMutation"),
    package="./hat/hatDataStructure", parity_prefix="FTS173Merge/", candidate="lanes", duration="200ms", pairs=8,
    test_pattern="^Test(FTS173|FTS169|HyperLogLog)")

FTS160 = Protocol(
    "BenchmarkFTS160Boundaries", ("empty", "sparse", "partial", "one", "small", "dense", "hot", "balanced"),
    Path("recovery-artifacts/fts160-001/controls.jsonl"), "Test",
    ("FTS160Edges", "TimeSeriesBucketsIncludeGapsAndRollingAverage", "RollingAverageEvictionOrder"),
    package="./hat/hatDataStructure", parity_prefix="FTS160Boundaries/", candidate="shared", duration="200ms", pairs=8,
    test_pattern="^Test(FTS160|TimeSeriesBuckets|RollingAverage)")

FTS159 = replace(
    FTS151, benchmark="BenchmarkFTS159Single",
    cells=("pair", "long", "broken", "plain", "upper", "wrapped", "unicode", "missing"),
    receipt=Path("recovery-artifacts/fts159-001/controls.jsonl"),
    required=FTS151.required + ("FTS159Boundaries",),
    parity_prefix="FTS159Single/", candidate="deferred",
    test_pattern=FTS151.test_pattern.replace("FTS151", "FTS151|FTS159"))

FTS150 = Protocol(
    "BenchmarkFTS150Positions", ("wide", "repeated", "boundary", "above", "large", "tiny", "single", "missing"),
    Path("recovery-artifacts/fts150-001/controls.jsonl"), "Test",
    ("FTS150LastSlot", "FTS148Concurrent", "FTS113Nonfinite", "FTS112Lifecycle",
     "CHU48RankedTokenPostingsIndexScoreOrder", "CHU48RankedTokenPostingsIndexRequiresOptInAndValidOptions"),
    package="./hat/hatDataStructure", parity_prefix="FTS150Positions/", candidate="table", duration="200ms", pairs=8,
    test_pattern="^Test(FTS150|FTS148Concurrent|FTS113Nonfinite|FTS112Lifecycle|CHU48RankedTokenPostingsIndex)")

FTS150LINKS = replace(FTS150, candidate="links", required=(*FTS150.required, "FTS150Links"),
                      cells=(*FTS150.cells, "spread", "collision"),
                      receipt=Path("recovery-artifacts/fts150links-001/controls.jsonl"))

FTS150BYTE = replace(FTS150LINKS, candidate="byte", required=(*FTS150LINKS.required, "FTS150Byte"),
                     receipt=Path("recovery-artifacts/fts150byte-001/controls.jsonl"))

RANKED_DESTINATION = ("FTS194Destination", "FTS194LocalBuffer")
FTS150MAP = replace(FTS150LINKS, candidate="narrow", receipt=Path("recovery-artifacts/fts150map-001/controls.jsonl"),
                    required=FTS150LINKS.required + RANKED_DESTINATION,
                    test_pattern=FTS150LINKS.test_pattern.replace("FTS150|", "FTS150|FTS194Destination|FTS194LocalBuffer|"))

SPARSE_GROWTH = ("below", "fit", "over", "double", "skew", "odd", "middleFit", "middleOver",
                 "largeFit", "largeOver", "lastSparse", "promote", "capped", "denseFirst",
                 "overlap", "paddingFit", "paddingOver", "highKeys", "replaced", "deleted")
SPARSE_TARGETS = ("middleFit", "largeFit", "capped", "spread", "collision")
SPARSE_SAVINGS = (*SPARSE_TARGETS, "fit", "overlap", "paddingFit", "highKeys", "replaced", "deleted")
FTS147SPARSE = replace(
    FTS150MAP, benchmark="BenchmarkFTS150SparseSchedule", candidate="sparseSeed",
    receipt=Path("recovery-artifacts/fts147sparse-001/controls.jsonl"),
    cells=SPARSE_GROWTH + FTS150MAP.cells, parity_prefix="FTS150SparseSchedule/",
    required=(*FTS150MAP.required, "FTS150SparseSeedOwnership", "FTS147SeedOwnership",
              "FTS150SparseGrowth", "FTS150Positions"),
    test_pattern=FTS150MAP.test_pattern.replace("FTS150|", "FTS147SeedOwnership|FTS150|"),
    quiet_core=True, core_intervals=12, wait_after_build=True)

PAIR_CELLS = ("small", "oneOver", "shared", "partial", "remote", "middle", "big", "denseTail")
FTS147BOUND = replace(
    FTS147SPARSE, benchmark="BenchmarkFTS150PairSchedule", candidate="pairBound",
    cells=PAIR_CELLS + FTS147SPARSE.cells, parity_prefix="FTS150PairSchedule/",
    required=(*FTS147SPARSE.required, "FTS150SparsePair", "FTS150SparseSchedule"),
    receipt=Path("recovery-artifacts/fts147bound-001/controls.jsonl"))


def sparse_limits(cell, *, pair_bound=False):
    target = cell in SPARSE_TARGETS or (pair_bound and cell in ("middle", "big"))
    saving = cell in SPARSE_SAVINGS or (pair_bound and cell in ("small", "shared", "partial", "remote", "middle", "big"))
    return (0.90 if target else 1.00), int(saving)


FTS150DELAY = replace(
    FTS150MAP, benchmark="BenchmarkFTS150Delay", candidate="delay", parity_prefix="FTS150Delay/",
    cells=(*FTS150MAP.cells, "absent128", "last128", "lastPair", "first128", "lateRepeat"),
    receipt=Path("recovery-artifacts/fts150delay-001/controls.jsonl"))
FTS150CAP = replace(FTS150DELAY, candidate="cap", receipt=Path("recovery-artifacts/fts150cap-001/controls.jsonl"))

FTS149 = Protocol(
    "BenchmarkFTS149Pairs", ("run", "alternating", "dense", "short", "distinct", "period3", "unicode", "single"),
    Path("recovery-artifacts/fts149-001/controls.jsonl"), "Test",
    ("FTS149Lifecycle", "FTS149Concurrent", "CHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens",
     "CHU13PhrasePostingsIndexIsOptIn", "CHU13PhrasePostingsIndexLifecycleAndVisit", "CHU13PhrasePostingsIndexVarintTermIDs"),
    package="./hat/hatDataStructure", parity_prefix="FTS149Pairs/", candidate="recent", duration="200ms", pairs=8,
    test_pattern="^Test(FTS149|CHU13PhrasePostingsIndex)")

FTS148 = Protocol(
    "BenchmarkFTS148Sparse", ("interleaved", "overlap", "separate", "repeated", "dense", "multi", "three", "single"),
    Path("recovery-artifacts/fts148-001/controls.jsonl"), "Test",
    ("FTS148Lifecycle", "FTS148Concurrent", "FTS113Nonfinite", "FTS112Lifecycle",
     "CHU48RankedTokenPostingsIndexScoreOrder", "CHU48RankedTokenPostingsIndexRequiresOptInAndValidOptions"),
    package="./hat/hatDataStructure", parity_prefix="FTS148Sparse/", candidate="merge", duration="200ms", pairs=8,
    test_pattern="^Test(FTS148|FTS113Nonfinite|FTS112Lifecycle|CHU48RankedTokenPostingsIndex)")

RANGE_SHAPES = ("tiny", "mixed", "many")
FTS148RANGES = replace(
    FTS148, candidate="ranges", receipt=Path("recovery-artifacts/fts148ranges-001/controls.jsonl"),
    required=(*FTS148.required, "FTS148Ranges", *("FTS148Shapes/" + shape for shape in RANGE_SHAPES)))

FTS148PLAN = replace(
    FTS148RANGES, benchmark="BenchmarkFTS148Plan", cells=(*FTS148.cells, *RANGE_SHAPES),
    parity_prefix="FTS148Plan/", quiet_core=True, core_intervals=12, wait_after_build=True)

FTS147 = Protocol(
    "BenchmarkFTS147Window", ("three", "overlap", "eight", "pair", "single", "mixed", "multi", "sparse"),
    Path("recovery-artifacts/fts147-001/controls.jsonl"), "Test",
    ("FTS147Lifecycle", "FTS147Capacity", "CH025TokenPostingsIndexPublicAPI", "CH025TokenPostingsIndexConcurrentMixedOperations",
     "CH025TokenPostingsIndexZeroValueAndDensePosting", "CHU13MatchAnyPairwiseUnionCandidateParity",
     "CH025MatchAnyDensityCandidateParity"),
    package="./hat/hatDataStructure", parity_prefix="FTS147Window/", candidate="window", duration="200ms", pairs=8,
    test_pattern="^Test(FTS147|CH025TokenPostingsIndex|CHU13MatchAnyPairwiseUnionCandidateParity|CH025MatchAnyDensityCandidateParity)")
FTS147RANK = replace(
    FTS148, benchmark="BenchmarkFTS147Ranked", cells=FTS147.cells, candidate="rankWords",
    receipt=Path("recovery-artifacts/fts147rank-001/controls.jsonl"), parity_prefix="FTS147Ranked/",
    required=(*FTS148.required, "FTS147RankTransitions"),
    test_pattern=FTS148.test_pattern.replace("FTS148|", "FTS147Rank|FTS148|"))

FTS147CURSOR = replace(
    FTS147RANK, candidate="rankCursor", receipt=Path("recovery-artifacts/fts147cursor-001/controls.jsonl"),
    required=(*FTS147RANK.required, "FTS147Cursor", "FTS147CursorConcurrent"),
    test_pattern=FTS147RANK.test_pattern.replace("FTS147Rank|", "FTS147Rank|FTS147Cursor|"))

CURSOR_CASES = ("sparseFirst", "sparseLast", "twoSparse")
FTS147PLAN = replace(
    FTS147CURSOR, benchmark="BenchmarkFTS147CursorPlan", cells=(*FTS147.cells, *CURSOR_CASES),
    parity_prefix="FTS147CursorPlan/", quiet_core=True, core_intervals=12, wait_after_build=True)

FTS147GROUP = replace(
    FTS147PLAN, candidate="rankGroup", receipt=Path("recovery-artifacts/fts147group-001/controls.jsonl"),
    required=(*FTS147PLAN.required, "FTS147Group"),
    test_pattern=FTS147PLAN.test_pattern.replace("FTS147Cursor|", "FTS147Cursor|FTS147Group|"))

GROUP_CASES = ("distinctPair", "seven", "sevenLate")
FTS147GROUPPLAN = replace(
    FTS147GROUP, benchmark="BenchmarkFTS147GroupPlan", cells=(*FTS147PLAN.cells, *GROUP_CASES),
    parity_prefix="FTS147GroupPlan/")

FTS147SEED = replace(
    FTS147GROUPPLAN, candidate="rankSeed", receipt=Path("recovery-artifacts/fts147seed-001/controls.jsonl"),
    required=(*FTS147GROUPPLAN.required, "FTS147SeedOwnership"),
    test_pattern=FTS147GROUPPLAN.test_pattern.replace("FTS147Rank|", "FTS147Seed|FTS147Rank|"))

FTS147FIND = replace(
    FTS147SEED, candidate="rankFind", receipt=Path("recovery-artifacts/fts147find-001/controls.jsonl"),
    required=(*FTS147SEED.required, "FTS147SeedAfterSparse"))

FTS147BLOCKS = replace(
    FTS147FIND, benchmark="BenchmarkFTS147Blocks", candidate="rankBlocks",
    cells=("overlap", "insert", "retained", "mixed", "single", "oneBlock"),
    receipt=Path("recovery-artifacts/fts147blocks-001/controls.jsonl"), parity_prefix="FTS147Blocks/",
    test_pattern=FTS147FIND.test_pattern.replace("FTS147Seed|", "FTS147Blocks|FTS147Seed|"))

FTS207 = replace(FTS147, candidate="cover", receipt=Path("recovery-artifacts/fts207-001/controls.jsonl"),
                 quiet_core=True, core_intervals=12, wait_after_build=True,
                 required=(*FTS147.required, "FTS207Coverage", "FTS207Wide"),
                 test_pattern=FTS147.test_pattern.replace("FTS147|", "FTS207|FTS147|"))
FTS207FUSED = replace(FTS207, candidate="fused", receipt=Path("recovery-artifacts/fts207fused-001/controls.jsonl"))

FTS114 = Protocol(
    "BenchmarkFTS114Required", ("first", "middle", "last", "complete", "shortMiss", "shortHit", "unicode", "tokenless"),
    Path("recovery-artifacts/fts114-001/controls.jsonl"), "Test",
    ("FTS114RequiredLifecycle", "CH025TokenPostingsIndexConcurrentMixedOperations",
     "CH025TokenPostingsIndexZeroValueAndDensePosting", "CH025TokenPostingsIndexPublicAPI"),
    package="./hat/hatDataStructure", parity_prefix="FTS114Required/", candidate="required", duration="200ms", pairs=8,
    test_pattern="^Test(FTS114|CH025TokenPostingsIndex)")

FTS208 = replace(FTS114, benchmark="BenchmarkFTS208Required", candidate="prune",
                 quiet_core=True, core_intervals=12, wait_after_build=True,
                 cells=("all", "onePartial", "twoPartial", "ordinary", "disjoint", "single", "missing", "pair", "partialOnly"),
                 receipt=Path("recovery-artifacts/fts208-004/controls.jsonl"), parity_prefix="FTS208Required/",
                 required=(*FTS114.required, "FTS208Transitions", "FTS208Counts"),
                 test_pattern="^Test(FTS208|FTS114|CH025TokenPostingsIndex)")

FTS002IDS = replace(FTS208, candidate="refs", receipt=Path("recovery-artifacts/fts002ids-002/controls.jsonl"),
                    required=(*FTS208.required, "FTS002SeedPositions"),
                    test_pattern=FTS208.test_pattern.replace("FTS208|", "FTS002SeedPositions|FTS208|"))

FTS208REFS = replace(FTS002IDS, candidate="prunedRefs", cells=(*FTS208.cells, "mixedCoverage"),
                     receipt=Path("recovery-artifacts/fts208refs-001/controls.jsonl"))

RANKED_BASE = Protocol(
    "BenchmarkFTS113Heap", ("large", "all", "exact", "replace", "one", "repeated", "custom", "miss"),
    Path("recovery-artifacts/fts113-001/controls.jsonl"), "Test",
    ("FTS113Nonfinite", "FTS112Lifecycle", "FTS112Concurrent", "CHU48RankedTokenPostingsIndexScoreOrder",
     "CHU48RankedTokenPostingsIndexLifecycleAndConcurrentQueries", "FTS205InsertionOrder"),
    package="./hat/hatDataStructure", parity_prefix="FTS113Heap/", candidate="bulk", duration="200ms", pairs=8,
    test_pattern="^Test(FTS205|FTS113|FTS112|CHU48RankedTokenPostingsIndex)")

FTS113 = replace(RANKED_BASE, receipt=Path("recovery-artifacts/fts113-002/controls.jsonl"),
                 required=(*RANKED_BASE.required, "FTS201QueueOrder"),
                 test_pattern=RANKED_BASE.test_pattern.replace("FTS205|", "FTS201QueueOrder|FTS205|"))

FTS205 = replace(RANKED_BASE, candidate="typed", receipt=Path("recovery-artifacts/fts205-001/controls.jsonl"),
                 required=RANKED_BASE.required + RANKED_DESTINATION,
                 test_pattern=RANKED_BASE.test_pattern.replace("FTS205|", "FTS205|FTS194Destination|FTS194LocalBuffer|"),
                 quiet_core=True, core_intervals=12, wait_after_build=True)

SUFFIX_BASE = replace(FTS205, candidate="suffix", receipt=Path("recovery-artifacts/fts194suffix-001/controls.jsonl"),
                       required=(*FTS205.required, "FTS194SuffixOrder"),
                       test_pattern=FTS205.test_pattern.replace("FTS205|", "FTS194SuffixOrder|FTS205|"))

FTS194SUFFIX = replace(SUFFIX_BASE, receipt=Path("recovery-artifacts/fts194suffix-002/controls.jsonl"),
                       required=(*SUFFIX_BASE.required, "FTS201QueueOrder"),
                       test_pattern=SUFFIX_BASE.test_pattern.replace("FTS205|", "FTS201QueueOrder|FTS205|"))

FTS201 = replace(FTS194SUFFIX, candidate="drain", receipt=Path("recovery-artifacts/fts201-002/controls.jsonl"))

FTS205SUFFIX = replace(SUFFIX_BASE, candidate="typedSuffix",
                       receipt=Path("recovery-artifacts/fts205suffix-001/controls.jsonl"))

FTS205MAP = replace(
    FTS205, candidate="narrowHeap", receipt=Path("recovery-artifacts/fts205map-001/controls.jsonl"),
    required=tuple(dict.fromkeys(FTS205.required + FTS150MAP.required))
             + tuple(FTS150MAP.parity_prefix + cell for cell in FTS150MAP.cells),
    test_pattern=FTS205.test_pattern.replace("FTS205|", "FTS150|FTS148Concurrent|FTS205|"))

FTS205GROW = replace(FTS205MAP, candidate="grow", receipt=Path("recovery-artifacts/fts205grow-001/controls.jsonl"))
FTS206 = replace(FTS205, candidate="reserve", receipt=Path("recovery-artifacts/fts206-001/controls.jsonl"))
FTS206SINGLE = replace(FTS205, candidate="singleReserve", receipt=Path("recovery-artifacts/fts206single-001/controls.jsonl"))
FTS206GROW = replace(FTS205, candidate="growEmpty", receipt=Path("recovery-artifacts/fts206grow-001/controls.jsonl"))
FTS206INIT = replace(FTS205, candidate="initCapacity", receipt=Path("recovery-artifacts/fts206init-002/controls.jsonl"),
                     required=(*FTS205.required, "FTS201QueueOrder"),
                     test_pattern=FTS205.test_pattern.replace("FTS205|", "FTS201QueueOrder|FTS205|"))
FTS205INITSUFFIX = replace(FTS205SUFFIX, candidate="typedInitSuffix",
                           receipt=Path("recovery-artifacts/fts205initsuffix-001/controls.jsonl"))
FTS205INIT = replace(FTS205, candidate="typedInit", receipt=Path("recovery-artifacts/fts205init-001/controls.jsonl"))
FTS205INITMAP = replace(FTS205MAP, candidate="typedInitMap", receipt=Path("recovery-artifacts/fts205initmap-001/controls.jsonl"))
FTS205REPAIR = replace(FTS205, candidate="repair", receipt=Path("recovery-artifacts/fts205repair-001/controls.jsonl"))
FTS205BOTH = replace(FTS205, candidate="both", receipt=Path("recovery-artifacts/fts205both-001/controls.jsonl"))
FTS205ONCE = replace(FTS205, candidate="once", receipt=Path("recovery-artifacts/fts205once-001/controls.jsonl"))
FTS205FIRST = replace(FTS205, candidate="first", receipt=Path("recovery-artifacts/fts205first-001/controls.jsonl"))

FTS112 = Protocol(
    "BenchmarkFTS112Ranked", ("dense", "repeated", "partial", "sparse", "unicode", "multi", "miss", "empty"),
    Path("recovery-artifacts/fts112-001/controls.jsonl"), "Test",
    ("FTS112Lifecycle", "FTS112Concurrent", "CHU48RankedTokenPostingsIndexScoreOrder",
     "CHU48RankedTokenPostingsIndexLifecycleAndConcurrentQueries"),
    package="./hat/hatDataStructure", parity_prefix="FTS112Ranked/", candidate="single", duration="200ms", pairs=8,
    test_pattern="^Test(FTS112|CHU48RankedTokenPostingsIndex)")

FTS112SCORE = replace(
    FTS112, candidate="singleScore", receipt=Path("recovery-artifacts/fts112score-001/controls.jsonl"),
    required=(*FTS112.required, "FTS113Nonfinite", "FTS205InsertionOrder"),
    test_pattern="^Test(FTS112|FTS113Nonfinite|FTS205InsertionOrder|CHU48RankedTokenPostingsIndex)")


FTS207RANK = replace(
    FTS112, candidate="coverRank", receipt=Path("recovery-artifacts/fts207rank-001/controls.jsonl"),
    cells=(*FTS112.cells, "lateCover", "uncovered"),
    required=(*FTS112.required, "FTS207RankCoverage", "FTS207RankConcurrent", *RANKED_DESTINATION),
    test_pattern="^Test(FTS207Rank|FTS194Destination|FTS194LocalBuffer|FTS112|CHU48RankedTokenPostingsIndex)",
    quiet_core=True, core_intervals=12, wait_after_build=True)

FTS112COVER = replace(FTS207RANK, candidate="borrowRank",
                      receipt=Path("recovery-artifacts/fts112cover-001/controls.jsonl"))

FTS031RANK = replace(
    FTS207RANK, candidate="unitFreq", receipt=Path("recovery-artifacts/fts031rank-001/controls.jsonl"),
    required=(*FTS207RANK.required, "FTS031RankFrequencies"),
    test_pattern=FTS207RANK.test_pattern.replace("FTS207Rank", "FTS031Rank|FTS207Rank"))

FTS111_CASES = tuple(shape + op for shape in ("dense", "mixed", "sparse", "empty")
                     for op in ("AND", "OR", "XOR"))
FTS111_MISSES = tuple(shape + op for shape in ("denseMiss", "mixedMiss", "sparseMiss")
                      for op in ("AND", "OR", "XOR"))
FTS111 = Protocol(
    "BenchmarkFTS111Membership", FTS111_CASES + ("nested", "plain", "column", "bound") + FTS111_MISSES,
    Path("recovery-artifacts/fts111-004/controls.jsonl"), "Test",
    ("FTS111CopiedOperands", "FTS111Membership", "FTS111Errors", "SQLBitmapAggregateAndSetFunctions",
     "SQLBitmapFunctionsRejectInvalidValues"),
    parity_prefix="FTS111Public/", candidate="direct", duration="200ms", pairs=8,
    test_pattern="^Test(FTS111Public|FTS111CopiedOperands|FTS111Membership|FTS111Errors|SQLBitmapAggregateAndSetFunctions|SQLBitmapFunctionsRejectInvalidValues)$")

FTS110_CASES = tuple(shape + op for shape in ("overlap", "same", "disjoint", "maximum",
                                              "differentHigh", "crossing", "sparse", "empty")
                     for op in ("AND", "OR", "XOR"))
FTS110 = Protocol(
    "BenchmarkFTS110Count", FTS110_CASES + ("mixed", "reverse", "nested", "plain", "filter",
                                            "null", "diagnostic", "leftError"),
    Path("recovery-artifacts/fts110-002/controls.jsonl"), "Test",
    ("FTS110CopiedOperands", "FTS110Count", "FTS110CountErrors", "SQLBitmapAggregateAndSetFunctions",
     "SQLBitmapFunctionsRejectInvalidValues"),
    parity_prefix="FTS110Public/", candidate="fused", duration="200ms", pairs=8,
    test_pattern="^Test(FTS110CopiedOperands|FTS110Public|FTS110Count|FTS110CountErrors|SQLBitmapAggregateAndSetFunctions|SQLBitmapFunctionsRejectInvalidValues)$")

FTS110CONTAINERS = replace(
    FTS110, candidate="containers", receipt=Path("recovery-artifacts/fts110containers-002/controls.jsonl"),
    required=(*FTS110.required, "FTS110Containers"), quiet_core=True, core_intervals=12, wait_after_build=True,
    test_pattern=FTS110.test_pattern.replace("FTS110Public|", "FTS110Containers|FTS110Public|"))

FTS110_MULTI_CASES = tuple(shape + op for shape in ("four", "late", "alias", "mixed", "fallback")
                           for op in ("AND", "OR", "XOR"))
FTS110MULTI = replace(
    FTS110CONTAINERS, candidate="multiCount", receipt=Path("recovery-artifacts/fts110multi-003/controls.jsonl"),
    cells=FTS110.cells + FTS110_MULTI_CASES,
    required=(*FTS110CONTAINERS.required, "FTS110Multi", "FTS110MultiPublicCounts"),
    test_pattern=FTS110CONTAINERS.test_pattern.replace(
        "FTS110Containers|", "FTS110MultiPublicCounts|FTS110Multi|FTS110Containers|"))

FTS109_TARGETS = ("overlap", "disjoint", "maxRow", "sameRows")
FTS109 = Protocol(
    "BenchmarkFTS109Public", FTS109_TARGETS + ("afterDelete", "sparse", "differentHigh", "crossing",
                                               "single", "missing", "repeated", "three"),
    Path("recovery-artifacts/fts109-001/controls.jsonl"), "Test",
    ("TR026BitmapIndexUnionIntersectionAndVisit", "TR026BitmapIndexNilAndEmptyInputs", "FTS109ZeroBuckets"),
    package="./hat/hatDataStructure", parity_prefix="FTS109Public/", candidate="wordOR",
    duration="200ms", pairs=8,
    test_pattern="^Test(FTS109Public|TR026BitmapIndexUnionIntersectionAndVisit|TR026BitmapIndexNilAndEmptyInputs|FTS109ZeroBuckets)$")

FTS109MIXED = replace(
    FTS109, benchmark="BenchmarkFTS109Mixed", candidate="mixedOR",
    cells=("subset", "reverse", "boundary", "maxRow", "retained", "otherKey", "twoDense", "crossing"),
    receipt=Path("recovery-artifacts/fts109mixed-001/controls.jsonl"),
    parity_prefix="FTS109Mixed/", required=(*FTS109.required, "FTS109Public"),
    quiet_core=True, core_intervals=12, wait_after_build=True,
    test_pattern=FTS109.test_pattern.replace("FTS109Public|", "FTS109Mixed|FTS109Public|"))

FTS109UNARY = replace(
    FTS109, benchmark="BenchmarkFTS109Unary", candidate="cloneOne",
    cells=("dense", "sparse", "multi", "maxRow", "retained", "lateRetained", "tiny", "pair"),
    receipt=Path("recovery-artifacts/fts109unary-001/controls.jsonl"),
    parity_prefix="FTS109Unary/", required=(*FTS109.required, "FTS109Public"),
    quiet_core=True, core_intervals=12, wait_after_build=True,
    test_pattern=FTS109.test_pattern.replace("FTS109Public|", "FTS109Unary|FTS109Public|"))

FTS109DISJOINT = replace(
    FTS109MIXED, benchmark="BenchmarkFTS109Disjoint", candidate="copyRanges",
    cells=("splitMixed", "splitDense", "splitSparse", "splitMulti",
           "splitMax", "retained", "sharedKey", "touching"),
    receipt=Path("recovery-artifacts/fts109disjoint-001/controls.jsonl"),
    parity_prefix="FTS109Disjoint/", required=(*FTS109MIXED.required, "FTS109Mixed"),
    test_pattern=FTS109MIXED.test_pattern.replace("FTS109Mixed|", "FTS109Disjoint|FTS109Mixed|"))

FTS104_TARGETS = ("promotion", "dense", "full", "unaligned")
FTS104 = Protocol(
    "BenchmarkFTS104Range", ("scalar", "sparse", "promotion", "dense", "full", "late4096",
                             "late4097", "late8192", "late65536", "early", "cross", "unaligned"),
    Path("recovery-artifacts/fts104-001/controls.jsonl"), "Test",
    ("FTS104DenseRange", "RoaringBitmapIsUsableByImporters", "RoaringBitmapLookupBoundaries",
     "RoaringBitmapFixedBitmapBackingPreservesTransitions"), package="./hat/hatDataStructure",
    parity_prefix="FTS104Workload/", candidate="direct", duration="1s",
    test_pattern="^Test(FTS104(Workload|DenseRange)|RoaringBitmap(IsUsable|LookupBoundaries|FixedBitmap))")


SEGMENTS = Protocol(
    "BenchmarkSegmentList", ("-1", "0", "1", "16", "256"),
    Path("recovery-artifacts/segment-list-001/controls.jsonl"), "Test",
    ("SegmentListErrors", "ListSegmentsReturnsOrderedValidatedSegments",
     "InspectValidatesSegmentedSequenceContinuity"), package="./hat/hatJournal",
    parity_prefix="SegmentListWorkloads/", candidate="direct", duration="1s")


RPD066 = Protocol(
    "BenchmarkRPD066Public", ("missingPrefix", "missingSpace", "atTail", "one", "limit",
                              "exact", "after", "full", "mixed"),
    Path("recovery-artifacts/rpd066-001/controls.jsonl"), "TestRPD066",
    ("FilteredReplay", "LiveAfterMiss"), package="./hat/hatCache", parity_prefix="Public/",
    candidate="lazy", test_pattern="^TestRPD066", duration="1s")


RPD061 = Protocol(
    "BenchmarkRPD061Writer", ("plain", "escaped", "details", "large", "redacted", "sink", "writerless"),
    Path("recovery-artifacts/rpd061-001/controls.jsonl"), "TestRPD061",
    ("Delivery",), package="./hat/hatAudit", parity_prefix="Writer/", candidate="encoder", duration="1s")


FTS082 = Protocol(
    "BenchmarkFTS082Public", ("firstMiss", "saturated", "utf8", "long", "partial",
                              "absent", "limit", "single", "events"),
    Path("recovery-artifacts/fts082-001/controls.jsonl"), "TestFTS082",
    ("Public/offset", "Public/unicodeCI"), parity_prefix="Public/", candidate="reuse",
    test_pattern="^(TestFTS082Public|TestColumnarStringNGram|TestColumnarNGram|TestCH056UnicodeCILikeNGram)",
    duration="1s")


FTS082FOUR = replace(FTS082, candidate="packedFour", receipt=Path("recovery-artifacts/fts082-002/controls.jsonl"),
                     test_pattern=FTS082.test_pattern.replace("TestFTS082Public", "TestFTS082(Public|Packed)"))


FTS081 = Protocol(
    "BenchmarkFTS081Parser", ("long", "short", "transposed", "missing", "explicit"),
    Path("recovery-artifacts/fts081-001/controls.jsonl"), "TestFTS081",
    ("Suggestions", "Aliases", "Parity", "Allocations"),
    parity_prefix="Parser/", candidate="bounded", duration="1s")


FTS081BYTE = replace(FTS081, receipt=Path("recovery-artifacts/fts081-002/controls.jsonl"),
                     required=(*FTS081.required, "Long"))


FTS073 = Protocol("BenchmarkFTS073DictionaryEmpty",
                  ("first", "last", "absent", "legacy", "nonempty", "stream-last"),
                  Path("recovery-artifacts/fts073-001/receipt.jsonl"),
                  "TestFTS073Dictionary", ("EmptyEquality", "MalformedOffsets", "Workloads"))
TR31 = Protocol("BenchmarkTR31ScalarKey",
                ("integer", "string", "retry", "reversed", "adaptive", "single"),
                Path("recovery-artifacts/tr31-scalar-001/receipt.jsonl"),
                "TestTR31AdaptiveKey", ("ProbeOrder", "ParameterError", "Workloads", "AllocationControl"),
                allocation_env="HATRIE_TR31_ALLOC_CONTROL")
BITMAP = Protocol("BenchmarkSQLBitmapJSON",
                  ("empty", "single", "boundaries", "sparse", "dense", "mixed"),
                  Path("recovery-artifacts/bitmap-json-002/controls.jsonl"),
                  "TestSQLBitmap", ("AggregateAndSetFunctions", "JSONParity", "JSONAllocations"),
                  allocation_env="HATRIE_BITMAP_JSON_ALLOC", parity_prefix="JSONParity/", candidate="visitor")
IP_JSON = Protocol("BenchmarkSQLIPJSON",
                   ("v4zero", "v4mixed", "v4max", "v6zero", "v6loop", "v6tie", "v6max", "v6mapped"),
                   Path("recovery-artifacts/ip-json-001/controls.jsonl"),
                   "TestSQL", ("IPJSONParity", "IPJSONAllocations", "IPTypesParseFormatAndOrder",
                               "RowBinaryIPRoundTrip", "RowBinaryIPBitmapAndStats", "RowBinaryIPStreamRoundTrip"),
                   allocation_env="HATRIE_IP_JSON_ALLOC", test_pattern="^TestSQL(IP|RowBinaryIP)",
                   parity_prefix="IPJSONParity/", candidate="append")
ENTRIES = Protocol("BenchmarkEntriesJSON",
                   ("nil", "empty", "emptyAfter", "emptyNext", "bothEmpty", "escaped", "full"),
                   Path("recovery-artifacts/entries-json-001/controls.jsonl"),
                   "Test", ("EntriesJSONWire", "EntriesJSONEscapes", "EntriesJSONAllocations",
                            "ClientFetchesHealthAndEntries"),
                   package="./hat/hatMonitoring", allocation_env="HATRIE_ENTRIES_JSON_ALLOC",
                   test_pattern="^Test(ClientFetchesHealthAndEntries|EntriesJSON)",
                   parity_prefix="EntriesJSONWire/", candidate="direct")
SCREENED = {
    key: replace(base, duration="1s", quiet_core=True, core_intervals=12,
                 receipt=Path("recovery-artifacts") / key / base.receipt.name)
    for key, base in (("entries-json-002", ENTRIES), ("ip-json-002", IP_JSON),
                      ("bitmap-json-003", BITMAP), ("tr31-scalar-002", TR31))
}

CSV_EXPORT = Protocol("BenchmarkCSVExport",
                      ("header", "one", "text", "mixed", "sparse"),
                      Path("recovery-artifacts/csv-export-001/controls.jsonl"),
                      "Test", ("CSVExportSnapshot", "CSVExportReuse", "CSVExportAllocations",
                               "ExternalTablesImportExportAndScanCSVAndJSON"),
                      allocation_env="HATRIE_CSV_EXPORT_ALLOC",
                      test_pattern="^Test(CSVExport|ExternalTablesImportExportAndScanCSVAndJSON)",
                      parity_prefix="CSVExportReuse/", candidate="reuse")
CSV_SNAPSHOT = Protocol(
    "BenchmarkSnapshotCSV", CSV_EXPORT.cells,
    Path("recovery-artifacts/csv-snapshot-001/controls.jsonl"), "Test",
    ("SnapshotCSVPrimary", "SnapshotCSVCandidate", "SnapshotCSVConcurrent",
     "SnapshotCSVAllocations", "ExternalTablesImportExportAndScanCSVAndJSON",
     *("SnapshotCSVPrimary/" + cell for cell in CSV_EXPORT.cells)),
    allocation_env="HATRIE_CSV_SNAPSHOT_ALLOC",
    test_pattern="^Test(SnapshotCSV|ExternalTablesImportExportAndScanCSVAndJSON)",
    parity_prefix="SnapshotCSVCandidate/", candidate="snapshot")
CSV_IMPORT = Protocol(
    "BenchmarkCSVImportRecovery", ("16/primary", "8192/primary", "8192/reader"),
    Path("recovery-artifacts/csv-import-001/controls.jsonl"), "Test",
    ("CSVImportRecoveryParity", "CSVImportRecoveryContract", "CSVImportRecoveryBudget",
     "ExternalTablesRegisterCopiesCallerRows"),
    test_pattern="^Test(CSVImportRecovery|ExternalTablesRegisterCopiesCallerRows)",
    parity_prefix="CSVImportRecoveryParity/", candidate="recovered")
JSON_IMPORT = Protocol(
    "BenchmarkJSONImportRecovery", ("json16", "json8192", "ndjson16", "ndjson8192", "mixed"),
    Path("recovery-artifacts/json-import-002/controls.jsonl"), "Test",
    ("JSONImportStreamNullRows", "ExternalTablesRegisterCopiesCallerRows") + tuple(
        f"ExternalTablesImportJSON{check}/{fmt}"
        for check in ("OwnedRegistrationAllocationBudget", "PreservesLegacySemantics",
                      "FailureAtomicityAndValidationOrder", "InputAndGetOwnership", "ConcurrentSnapshots")
        for fmt in ("json", "ndjson")),
    test_pattern="^Test(JSONImport|ExternalTablesImportJSON|ExternalTablesRegisterCopiesCallerRows)",
    parity_prefix="JSONImportWorkloads/", candidate="owned")
JSON_EXPORT = Protocol(
    "BenchmarkJSONExport",
    tuple(f"{fmt}/{cell}" for fmt in ("json", "ndjson") for cell in ("empty", "one", "scalar", "nested")),
    Path("recovery-artifacts/json-export-001/controls.jsonl"), "Test",
    tuple(f"JSONExport{kind}/{fmt}" for kind in ("Contract", "ConcurrentReplacement")
          for fmt in ("json", "ndjson")),
    allocation_env="HATRIE_JSON_EXPORT_ALLOC", test_pattern="^Test(JSONExport|ExternalTablesImportExport)",
    parity_prefix="JSONExportWorkloads/", candidate="snapshot")
CH031_CELLS = ("one", "text", "decoded", "nested")
CH031_PATH = Protocol(
    "BenchmarkCH031MaterializePath", CH031_CELLS,
    Path("recovery-artifacts/ch031-path-001/controls.jsonl"), "Test",
    ("CH031AutomaticJSONSubcolumnPromotesAfterThresholdAndTracksGeneration",
     "CH031AutomaticJSONSubcolumnEvictsAndInvalidatesBoundedEntries",
     "CH031TypedJSONSubcolumnSQLPath", "CH031TypedJSONSubcolumnFallsBackWhenUnavailable")
    + tuple("CH031MaterializePathAllocations/" + cell for cell in CH031_CELLS)
    + tuple("CH031MaterializePathParity/" + case for case in
            ("empty", "invalid", "badPathFirst", "decodeFirst", "nullMissing", "root", "object", "escaped", "array")),
    test_pattern="^Test(CH031MaterializePath|CH031TypedJSONSubcolumn|CH031AutomaticJSONSubcolumn|M046TypedJSONSubcolumn)",
    parity_prefix="CH031MaterializePathParity/", candidate="once")


RPD102 = Protocol(
    "BenchmarkRPD102Pull", ("empty", "one", "eight", "nine", "uniform", "first", "second",
                            "eighth", "ninth", "tenth", "last"),
    Path("recovery-artifacts/rpd102-001/controls.jsonl"), "Test",
    ("RPD102Fields", "RPD102Malformed", "RPD102Compact", "RPD102Allocations",
     "CommandJournalTailCompactScalarPullFallsBack", "CommandJournalTailCompactStringOwnsStoredValue",
     "CommandJournalTailCompactScalarPullAppliesAndReplays"),
    package="./hat/hatCache", parity_prefix="RPD102Pull/", candidate="prefix", duration="200ms", pairs=8,
    test_pattern="^Test(RPD102|CommandJournalTailCompact|CompactCommandJournalRecordStaysSmall)")

RPD149 = Protocol(
    "BenchmarkRPD149Spool", ("small", "batch", "medium", "empty", "one", "zero", "boundary", "large"),
    Path("recovery-artifacts/rpd149-001/controls.jsonl"), "Test",
    ("RPD149Truncated", "RPD149ReadError", "RPD149Fallback", "PebbleStoreFullSaveSwitchesExactGenerations",
     "PebbleStoreGenerationSaveCrashBeforeActivationKeepsOldState",
     "PebbleStoreGenerationSaveCrashAfterActivationKeepsNewState",
     "PebbleStoreGenerationSaveReconcilesConcurrentMutations",
     "PebbleStoreGenerationSaveReconcilesConcurrentPartitionMutations",
     "PebbleStoreGenerationSaveSupportsEmptyJSONAndLazyReferences"),
    package="./hat/hatCache", parity_prefix="RPD149Spool/", candidate="window", duration="200ms", pairs=8,
    test_pattern="^Test(RPD149|PebbleStore(FullSaveSwitchesExactGenerations|GenerationSave))")

FALLBACK_SAVES = ("RPD150FallbackSave/small", "RPD150FallbackSave/batch", "RPD150FallbackSave/medium")

RPD167 = replace(RPD149, benchmark="BenchmarkRPD167Capture", candidate="header", wait_after_build=True,
                 receipt=Path("recovery-artifacts/rpd167-001/controls.jsonl"),
                 required=RPD149.required + ("RPD167HeaderBoundary", *FALLBACK_SAVES), parity_prefix="RPD167Capture/",
                 test_pattern="^Test(RPD167|RPD150FallbackSave|RPD149(Truncated|ReadError|Fallback)"
                              "|PebbleStore(FullSaveSwitchesExactGenerations|GenerationSave))")

RPD150 = replace(RPD149, candidate="metadata", wait_after_build=True,
                 receipt=Path("recovery-artifacts/rpd150-001/controls.jsonl"),
                 required=RPD149.required + ("RPD150KeyOwnership", "RPD150PartialReplay",
                                             "RPD150VariableKeys/ascending", "RPD150VariableKeys/descending",
                                             "RPD150VariableKeys/crossing", *FALLBACK_SAVES),
                 test_pattern=RPD149.test_pattern.replace("RPD149", "RPD149|RPD150"))
MERGE_SAVE = replace(RPD150, candidate="bounded", benchmark="BenchmarkRPD150MergeFallback",
                     receipt=Path("recovery-artifacts/rpd150merge-001/controls.jsonl"),
                     cells=("retained", "mixed", "full"), parity_prefix="RPD150MergeFallback/",
                     required=RPD150.required + ("RPD150MergeTruncation", "RPD150MergeSave")
                     + tuple(RPD150.parity_prefix + cell for cell in RPD150.cells),
                     duration="fixed", iterations=(8, 8, 8), quiet_core=True, core_intervals=12)
RPD150SPARE = replace(RPD150, candidate="spare",
                      receipt=Path("recovery-artifacts/rpd150spare-001/controls.jsonl"))
KEY_PRIMARY = replace(RPD150SPARE, benchmark="BenchmarkRPD150VariableKeys",
                      cells=("ascending", "descending", "crossing"), parity_prefix="RPD150VariableKeys/",
                      required=tuple(n for n in RPD150.required if not n.startswith("RPD150VariableKeys/"))
                      + tuple(RPD150.parity_prefix + cell for cell in RPD150.cells),
                      duration="fixed", iterations=(2048,) * 3, quiet_core=True, core_intervals=12,
                      receipt=Path("recovery-artifacts/rpd150keys-001/controls.jsonl"))
KEY_EXACT = replace(KEY_PRIMARY, baseline="metadata",
                    receipt=Path("recovery-artifacts/rpd150exact-001/controls.jsonl"))

RPD132 = Protocol(
    "BenchmarkRPD132Read", ("small", "batch", "large", "noise", "empty", "plain", "exact", "corrupt"),
    Path("recovery-artifacts/rpd132-001/controls.jsonl"), "Test",
    ("RPD132Recovery", "RPD132Idle", "RPD132Concurrent", "CompactProtocolPayloadCompression", "CompactProtocolCompressionIsDefaultOff",
     "CompactProtocolRejectsOversizedCompressedPayload", "CompactProtocolRejectsMalformedCompressedPayload",
     "CompactPeerSessionPayloadCompression"), package="./hat/hatPeer", parity_prefix="RPD132Read/",
    candidate="weak", duration="200ms", pairs=8,
    test_pattern="^Test(RPD132|CompactProtocol|CompactPeerSessionPayloadCompression)")

RPD101 = Protocol(
    "BenchmarkRPD101Tail", ("empty", "one", "compact", "varint127", "varint128", "large",
                            "overLimit", "early", "late", "dynamic", "optional"),
    Path("recovery-artifacts/rpd101-001/controls.jsonl"), "Test",
    ("RPD101HTTP", "RPD101Sequence", "MonitoringJournalTailNegotiatesBinaryAndJSON",
     "CommandJournalTailBinaryAcceptsLegacyEnvelope", "CommandJournalTailStructuredBinaryMatchesBufferedEncoding"),
    package="./hat/hatCache", parity_prefix="RPD101Tail/", candidate="reserved", duration="200ms", pairs=8,
    test_pattern="^Test(RPD101|CommandJournalTail(Binary|Structured)|MonitoringJournalTailNegotiatesBinaryAndJSON)")

RPD101_SNAPSHOT = replace(
    RPD101, candidate="tailSnapshot", receipt=Path("recovery-artifacts/rpd101-004/controls.jsonl"),
    required=(*RPD101.required, "RPD101RecordSnapshot", "CommandJournalBinaryAppendMatchesStandaloneRecord",
              "CommandJournalBinaryStructuredFieldsMatchBufferedEncoding"),
    test_pattern=RPD101.test_pattern[:-1] + "|CommandJournalBinary)")

RPD101_ENTRY = replace(
    RPD101_SNAPSHOT, benchmark="BenchmarkRPD101Entry", parity_prefix="RPD101Entry/",
    cells=("scalarRecord", "scalarPayload", "scalarReuse", "structuredRecord", "structuredPayload", "structuredReuse"),
    receipt=Path("recovery-artifacts/rpd101-entry-004/controls.jsonl"))

JRN001 = Protocol(
    "BenchmarkJRN001Scan", ("active", "one", "many", "late", "zstd", "replay", "progress", "recovery"),
    Path("recovery-artifacts/jrn001-001/controls.jsonl"), "Test",
    ("CommandJournalReplayRotationBoundary", "CommandJournalReplayValidatesExcludedSegments",
     "SegmentedCommandJournalRecoversPartialActiveTail", "SegmentedCommandJournalRejectsMisnamedSegmentBounds",
     "SegmentedCommandJournalZstdCompressionReplaysAndInspects", "TR008EncryptedSegmentedJournalReplaysAndInspects"),
    package="./hat/hatCache", parity_prefix="JRN001Scan/", candidate="direct", duration="200ms", pairs=8,
    test_pattern="^Test(JRN001|TR008EncryptedSegmentedJournal|CommandJournalReplay|SegmentedCommandJournal)")

JRN002 = Protocol(
    "BenchmarkJRN002Payload", JRN001.cells, Path("recovery-artifacts/jrn002-001/controls.jsonl"), "Test",
    JRN001.required + ("JRN002RetainedEntries", "CommandJournalPayloadBufferDoesNotRetainOversizedPayload",
                       "CommandJournalBinaryEntryReaderPreservesEntriesWhenReusingPayloadBuffer"),
    package=JRN001.package, parity_prefix=JRN001.parity_prefix, candidate="shared", duration="200ms", pairs=8,
    test_pattern="^Test(JRN00[12]|TR008EncryptedSegmentedJournal|CommandJournal(Binary|PayloadBuffer|Replay|RejectsOversized|DefaultWrites)|SegmentedCommandJournal)")

JRN003 = Protocol(
    "BenchmarkJRN003Size", JRN001.cells, Path("recovery-artifacts/jrn003-001/controls.jsonl"), "Test",
    JRN002.required + ("JRN003Size", "CommandJournalRejectsOversizedBinaryRecordBeforeAllocation"),
    package=JRN001.package, parity_prefix=JRN001.parity_prefix, candidate="fixed", duration="200ms", pairs=8,
    test_pattern=JRN002.test_pattern.replace("JRN00[12]", "JRN00[123]"))

JRN004 = replace(JRN003, candidate="physical", receipt=Path("recovery-artifacts/jrn004-001/controls.jsonl"),
                 required=JRN003.required + ("JRN004PhysicalBoundaries/plain", "JRN004PhysicalBoundaries/encrypted",
                                            "TR008EncryptedCommandJournalRoundTripAndKeyRotation",
                                            "TR008LegacyJournalCanBeReadBeforeEncryptedAppend",
                                            "TR008EncryptedCommandJournalRecordBatch"),
                 test_pattern=JRN003.test_pattern.replace("JRN00[123]|TR008EncryptedSegmentedJournal",
                                                         "JRN00[1234]|TR008"))


JOURNAL_SAVINGS = {
    JRN001.benchmark: (512, 1),
    JRN002.benchmark: (1024, 32),
    JRN003.benchmark: (512, 64),
}

SQL_POSTING = Protocol(
    "BenchmarkSQLPostingTail", ("prefix", "repeat", "mixed", "empty", "distinct", "fold", "reuse"),
    Path("recovery-artifacts/sql-posting-tail-001/controls.jsonl"), "TestSQL",
    ("TextPostingTailRefresh", "TextPostingTail", "JSONTextIndexAcceleratesTokenContains",
     "TextPhraseIndexMatchesAndRefreshes", "TextPrefixResolverRefreshesAndNormalizes"),
    package="./hat/hatCache", parity_prefix="PostingTailPlan/", candidate="postingTail",
    test_pattern="^TestSQL(PostingTailPlan|TextPostingTail(Refresh)?$|JSONTextIndexAcceleratesTokenContains|TextPhraseIndexMatchesAndRefreshes|TextPrefixResolverRefreshesAndNormalizes)",
    duration="200ms", pairs=8, quiet_core=True, core_intervals=12, wait_after_build=True)

SQL_POSITION = replace(
    SQL_POSTING, benchmark="BenchmarkSQLPosition", candidate="positionStream",
    receipt=Path("recovery-artifacts/sql-position-001/controls.jsonl"), parity_prefix="PositionPlan/",
    required=("TextPositionStream", "TextPhraseIndexMatchesAndRefreshes",
              "TextPhraseResolverPreservesSourceOrder", "TextPhraseIndexUnionDeduplicatesAndPreservesSourceOrder"),
    test_pattern="^TestSQL(PositionPlan|TextPositionStream|TextPhrase)")
SQL_UNION = replace(
    SQL_POSTING, benchmark="BenchmarkSQLPhraseUnion", candidate="unionWords",
    cells=("overlap", "sparse", "dense", "boundary", "miss", "rows1", "rows63", "rows64", "rows65"),
    receipt=Path("recovery-artifacts/sql-union-001/controls.jsonl"), parity_prefix="PhraseUnionPlan/",
    required=("TextPhraseUnionWords", "TextPhraseIndexMatchesAndRefreshes",
              "TextPhraseResolverPreservesSourceOrder", "TextPhraseIndexUnionDeduplicatesAndPreservesSourceOrder"),
    test_pattern="^TestSQL(PhraseUnionPlan|TextPhrase)")
SQL_ROW = replace(SQL_POSTING, candidate="rowHelper",
                  receipt=Path("recovery-artifacts/sql-row-002/controls.jsonl"))
SQL_POSITION_ROW = replace(SQL_POSITION, candidate="splitPositionRow",
                           receipt=Path("recovery-artifacts/sql-position-row-003/controls.jsonl"))
SQL_CONSUME = replace(SQL_UNION, candidate="consumeWords",
                      receipt=Path("recovery-artifacts/sql-union-002/controls.jsonl"))
SQL_COMPOSITE = replace(
    SQL_POSTING, benchmark="BenchmarkSQLCompositeScratch", candidate="refreshScratch",
    cells=("triple", "wide", "pair", "invalid", "empty", "reuse", "mixed"),
    receipt=Path("recovery-artifacts/sql-composite-scratch-002/controls.jsonl"),
    test="Test", parity_prefix="SQLCompositeScratchPlan/",
    required=("SQLCompositePostingIdentity", "SQLCompositePair", "SQLCompositePairRefresh/2", "SQLCompositePairRefresh/3",
              "SQLCompositePairRefresh/16", "HatTrieSQLCompositeJSONIndexPlansAndReportsStatistics",
              "HatTrieSQLCompositeJSONIndexRejectsInvalidDefinitions",
              "HatTrieCompositeJSONIndexProbesMultiColumnInnerAndLeftJoin",
              "SQLJSONPartialIndexRestrictsAndRefreshes"),
    test_pattern="^Test(SQLCompositePair|SQLCompositePostingIdentity|SQLCompositeScratchPlan|HatTrieSQLCompositeJSONIndex|"
                 "HatTrieCompositeJSONIndex|SQLGeneratedSQLiteCompositeIndex|SQLJSONPartialIndex)")
SQL_PARTS = replace(SQL_COMPOSITE, candidate="encodedBuilder",
                    required=(*SQL_COMPOSITE.required, "SQLCompositePairSnapshot"),
                    receipt=Path("recovery-artifacts/sql-parts-002/controls.jsonl"))
RETIRED_SQL_PLANS = (SQL_POSTING, SQL_POSITION, SQL_UNION)
SQL_INDEX_PLANS = (*RETIRED_SQL_PLANS, SQL_ROW, SQL_POSITION_ROW, SQL_CONSUME, SQL_COMPOSITE, SQL_PARTS)

STRICT_TARGETS = {
    FTS204.benchmark: FTS204.cells[:4],
    PREFIX_SCAN.benchmark: ("early", "late", "miss", "repeat", "mixed"),
    RPD205.benchmark: ("byte", "compactbyte", "word", "compactword", "dword", "full", *RPD205_EXTRA),
    FTS207FLOOR.benchmark: ("selecttwo", "selectfour", "selectseven", "selectsparse41", "selectbelow",
                            "selectwinner", "encodewinner", "selectdouble", "selectextra"),
    FTS207BOUND.benchmark: ("selectzero", "selectone", "selecttie"),
    RPD203.benchmark: ("selectbyte", "encodebyte", "selectword", "encodeword"),
    RPD204.benchmark: ("byte", "word", "dword", "full", *ALIGNED_EXTRA),
    RPD204COMPACT.benchmark: ALIGNED_EXTRA,
    RPD207.benchmark: RPD207.cells[:7],
    RPD207BOOL.benchmark: ("fifth", "mixed"),
    RPD207CARRY.benchmark: RPD207CARRY.cells[:5],
    RPD208WIDE.benchmark: RPD208WIDE.cells[:5],
    RPD208.benchmark: RPD208.cells[:7],
    FTS209.benchmark: ("sparse", "tail", "scattered"),
    RPD147TERMINAL.benchmark: ("half", "dense", "mixed", "long"),
    "BenchmarkCHU13Scratch": (),
    "BenchmarkCHU13QueryPlan": ("appendpair", "appendfit", "visitpair", "visitfit"),
    "BenchmarkCHU13MissPlan": ("appendnine", "appendfirst", "visitnine", "visitfirst"),
    "BenchmarkCHU13EdgePlan": ("appendnine", "visitnine", "appendcut63", "appendcut64",
                               "visitcut63", "visitcut64", "freshcut63", "freshcut64"),
    JRN003.benchmark: (),
    JRN002.benchmark: (),
    JRN001.benchmark: (),
    SUB001.benchmark: ("large", "fanout"),
    FTS114.benchmark: ("first", "middle"),
    FTS208.benchmark: ("all", "onePartial", "pair"),
    FTS147.benchmark: ("three", "overlap", "eight"),
    RPD186.benchmark: ("kilo", "tail", "mixed"),
    RPD197.benchmark: ("partial", "medium", "large"),
    FTS151.benchmark: ("numeric", "identifiers", "punctuation"),
    FTS159.benchmark: ("pair", "long", "broken"),
    FTS179.benchmark: ("dense", "mixed", "dateline"),
    FTS173.benchmark: ("dense", "sparse", "large"),
    FTS160.benchmark: ("empty", "sparse", "partial"),
    FTS150.benchmark: ("wide", "repeated", "boundary"),
    FTS150DELAY.benchmark: FTS150DELAY.cells[10:],
    FTS149.benchmark: ("run", "alternating", "dense"),
    FTS148.benchmark: ("interleaved", "overlap", "separate"),
    FTS147PLAN.benchmark: ("three", "overlap", "eight", "pair", "mixed", "sparseFirst", "sparseLast"),
    FTS147BLOCKS.benchmark: ("overlap", "insert"),
    FTS147GROUPPLAN.benchmark: ("three", "overlap", "eight", "pair", "mixed", "sparseFirst", "sparseLast",
                                "twoSparse", *GROUP_CASES),
    FTS148PLAN.benchmark: ("separate", "tiny", "mixed", "many"),
    FTS122.benchmark: ("exhausted", "third"),
    FTS123.benchmark: ("late", "third", "pastEnd"),
    FTS142.benchmark: ("shortfall", "broken", "late"),
    FTS127.benchmark: ("early", "late", "miss"),
    FTS128.benchmark: ("triple", "absent", "bounded"),
    FTS143.benchmark: ("early", "late", "absent"),
    RPD202.benchmark: (),  # Allocation and byte savings on wide schemas.
    RPD202D.benchmark: (),
    RPD159.benchmark: ("fixed", "strings", "mixed"),
    FTS195.benchmark: ("shortfall", "equalMiss", "gapMiss"),
    TR023G.benchmark: ("eight",),
    FTS194.benchmark: ("one", "short"),
    FTS031.benchmark: ("late", "absent", "repeated"),
    FTS031LONG.benchmark: ("reversed", "missingLast"),
    FTS135.benchmark: ("early", "late", "absent", "eight"),
    FTS134.benchmark: ("hit", "miss", "unicode"),
    FTS146.benchmark: ("late", "absent", "repeated"),
    FTS133.benchmark: ("whole", "zero", "last"),
    FTS129.benchmark: ("suffix", "bookends"),
    FTS153.benchmark: ("middle", "leading", "several"),
    FTS113.benchmark: ("large", "all"),
    FTS112.benchmark: ("dense", "repeated", "partial"),
    RPD102.benchmark: (),  # Resource savings, with the same time ceiling everywhere.
    FTS109.benchmark: FTS109_TARGETS,
    FTS109MIXED.benchmark: FTS109MIXED.cells[:4],
    FTS109DISJOINT.benchmark: FTS109DISJOINT.cells[:5],
    FTS109UNARY.benchmark: FTS109UNARY.cells[:4],
    FTS110.benchmark: FTS110_CASES[:12],
    FTS111.benchmark: FTS111_CASES[:6] + FTS111_MISSES[:6],
    RPD101.benchmark: ("large", "varint127", "varint128", "late", "optional"),
    RPD101_ENTRY.benchmark: (),
    RPD149.benchmark: ("small", "batch", "medium"),
    MERGE_SAVE.benchmark: ("mixed", "full"),
    KEY_PRIMARY.benchmark: (),
    RPD167.benchmark: ("small", "batch", "medium"),
    RPD132.benchmark: ("small", "batch", "noise"),
}


SPARSE_SPLIT = Protocol(
    "BenchmarkSparseBitsetSnapshot",
    ("empty", "singleton", "pair", "promoted", "array-limit", "bitmap", "mixed",
     "singletons-256", "pairs-256", "distinct", "alternating", "pair-tail", "count-change"),
    Path("recovery-artifacts/sparse-split-001/controls.jsonl"), "TestSparseBitsetSnapshotWire", (),
    package="./hat/hatDataStructure", candidate="split", duration="200ms", pairs=8,
    quiet_core=True, core_intervals=12, wait_after_build=True)


ROARING_SPLIT = replace(
    SPARSE_SPLIT, benchmark="BenchmarkRoaringBitmapSnapshot", test="TestRoaringBitmapSnapshotWire",
    receipt=Path("recovery-artifacts/roaring-split-001/controls.jsonl"))


HLL_OWNED = replace(
    SPARSE_SPLIT, benchmark="BenchmarkHyperLogLogSnapshot", test="TestHyperLogLogSnapshotWire",
    cells=tuple(f"p{p}/{state}" for p in range(4, 21) for state in ("lazy", "allocated-zero", "populated")),
    candidate="owned", receipt=Path("recovery-artifacts/hll-owned-001/controls.jsonl"))


BLOOM_OWNED = replace(
    HLL_OWNED, benchmark="BenchmarkBloomFilterSnapshot", test="TestBloomFilterSnapshotWire",
    cells=("lazy-max", "allocated-zero", "one-word", "partial", "two-words", "three-words",
           "four-words", "five-words", "before-block", "block", "after-block", "large", "large-tail"),
    receipt=Path("recovery-artifacts/bloom-owned-001/controls.jsonl"))


CMS_OWNED = replace(
    HLL_OWNED, package="./hat/hatCache", benchmark="BenchmarkCountMinSketchSnapshot",
    test="TestCountMinSketchSnapshotWire",
    cells=("1x1", "2x1", "3x1", "191x1", "192x1", "193x1", "2048x4", "8193x4", "16777216x1"),
    receipt=Path("recovery-artifacts/cms-owned-001/controls.jsonl"))


CMSROW_PAIRS = replace(
    CMS_OWNED, benchmark="BenchmarkCountMinRowRestore", test="TestCountMinSketchSnapshotPublicRestore",
    cells=CMS_OWNED.cells + ("4x1", "1024x1", "262144x1", "2097152x1", "zero", "ordinary"),
    candidate="pairs", receipt=Path("recovery-artifacts/cms-row-001/controls.jsonl"))


BASE64_BUFFER = replace(
    SPARSE_SPLIT, package="./hat/hatCache", benchmark="BenchmarkSnapshotBase64",
    test="TestSnapshotBase64Inputs", candidate="trial",
    cells=tuple(f"{op}/{case}" for case in ("empty", "small", "padded", "boundary", "cross",
                                            "newline", "large", "corrupt", "truncated")
                for op in ("validate", "metadata")),
    receipt=Path("recovery-artifacts/snapshot-base64-001/controls.jsonl"))


HOTBYTE_LOAD = replace(
    BASE64_BUFFER, benchmark="BenchmarkStreamedHotBytes", test="TestHotByteInputs",
    cells=tuple(f"{path}/{fmt}/{size}/{limit}" for size in (31, 65536, 65537, 262144)
                for fmt in ("json", "binary") for limit in ("default", "exact")
                for path in ("prepare", "leveldb", "pebble")),
    receipt=Path("recovery-artifacts/hot-bytes-001/controls.jsonl"))


HOTFIXED_LOAD = replace(
    HOTBYTE_LOAD, benchmark="BenchmarkPopulatedHotFixed", test="TestHotFixedInputs",
    cells=tuple(f"{path}/{fmt}/{kind}/{limit}"
                for kind in ("bloom_filter", "count_min_sketch", "hyperloglog", "cuckoo_filter", "string")
                for fmt in ("json", "binary") for limit in ("below", "exact")
                for path in ("prepare", "leveldb", "pebble")),
    receipt=Path("recovery-artifacts/hot-fixed-001/controls.jsonl"))


HOTXOR_LOAD = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkHotXor", test="TestHotXorInputs",
    cells=tuple(f"{path}/{fmt}/{kind}/{limit}"
                for kind in ("built", "large", "empty", "staged", "string")
                for fmt in ("json", "binary")
                for limit in (("unlimited", "one") if kind == "empty" else ("below", "exact"))
                for path in ("prepare", "leveldb", "pebble")),
    receipt=Path("recovery-artifacts/hot-xor-001/controls.jsonl"))


XORRESTORE = replace(
    HOTXOR_LOAD, benchmark="BenchmarkXorRestore", test="TestXorRestoreInputs",
    cells=tuple(f"{path}/{kind}" for kind in ("built", "large", "aligned", "short", "empty", "staged", "corrupt")
                for path in ("restore", "validate", "entry"))
    + tuple(cell for cell in HOTXOR_LOAD.cells if cell.startswith(("leveldb/", "pebble/"))),
    receipt=Path("recovery-artifacts/xor-restore-001/controls.jsonl"))


FIXED_BINARY = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkFixedBinaryDecode", test="TestFixedBinaryDecodeInputs",
    cells=("bf", "cms", "hll", "cf", "built", "large", "empty", "staged", "control"),
    receipt=Path("recovery-artifacts/fixed-binary-001/controls.jsonl"))


BINARY_OWNED = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkSnapshotValueBinaryBytes", test="TestSnapshotValueBinaryBytesInputs",
    cells=tuple(f"v{v}_{n}" for n in (0, 1, 2, 3, 24, 25, 127, 128, 65536) for v in (1, 2)),
    receipt=Path("recovery-artifacts/binary-owned-001/controls.jsonl"))


XOR_OWNED = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkXorSnapshot", test="TestXorSnapshotInputs",
    cells=("empty", "built", "boundary", "large", "staged"),
    receipt=Path("recovery-artifacts/xor-owned-001/controls.jsonl"))


CUCKOO_OWNED = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkCuckooSnapshot", test="TestCuckooSnapshotInputs",
    cells=("omitted", "zero", "tiny", "padded", "dense", "sparse", "large"),
    receipt=Path("recovery-artifacts/cuckoo-owned-001/controls.jsonl"))


CUCKOORESTORE = replace(
    HOTFIXED_LOAD, benchmark="BenchmarkCuckooRestore", test="TestCuckooRestoreInputs",
    cells=tuple(f"{path}/{kind}" for kind in ("populated", "large", "empty", "zero", "short", "corrupt")
                for path in ("restore", "validate", "entry"))
    + tuple(f"{path}/{fmt}/{kind}/{limit}"
            for kind in ("populated", "large", "empty", "string")
            for fmt in ("json", "binary")
            for limit in (("unlimited", "one") if kind == "empty" else ("below", "exact"))
            for path in ("leveldb", "pebble")),
    receipt=Path("recovery-artifacts/cuckoo-restore-001/controls.jsonl"))


HLLPAYLOAD_VIEW = replace(
    HLL_OWNED, benchmark="BenchmarkHyperLogLogPayloadDecode", test="TestHyperLogLogAggregateStateOwnership",
    cells=HLL_OWNED.cells + ("p14/keys20000",), candidate="view",
    receipt=Path("recovery-artifacts/hll-payload-001/controls.jsonl"))


TDIGEST_VIEW = replace(
    SPARSE_SPLIT, benchmark="BenchmarkTDigestPayloadDecode", test="TestTDigestAggregateStateDecodeOwnership",
    cells=("0", "1", "4096", "16384"), candidate="view",
    receipt=Path("recovery-artifacts/tdigest-payload-001/controls.jsonl"))


QUANTILE_BORROWED = replace(
    SPARSE_SPLIT, benchmark="BenchmarkQuantileSketchSize", test="TestQuantileSketchSizeBenchmarkInputs",
    cells=("zero", "empty", "restored-empty", "one", "spare", "extremes", "compressed", "wide"),
    candidate="borrowed", receipt=Path("recovery-artifacts/quantile-size-001/controls.jsonl"))


FTS259 = Protocol(
    "BenchmarkFTS259Pages",
    tuple(f"parts{parts}/tied{tied}/page{page}" for parts in (1, 2, 16)
          for tied in ("false", "true") for page in (1, 2)),
    Path("recovery-artifacts/fts259-001/controls.jsonl"), "TestFTS259", ("Pages", "Errors", "Concurrent"),
    candidate="pair", duration="1s", quiet_core=True, core_intervals=12, wait_after_build=True)


def selector(spec, cell):
    return "/".join(f"^{re.escape(part)}$" for part in [spec.benchmark, *cell.split("/")])


class RunnableSpike(RuntimeError):
    def __init__(self, sample):
        super().__init__(f"host gate closed: {sample}")
        self.runnable = sample.runnable


def host(text, cpus):
    sample, failures = inspect_host_gate(text, cpus)
    if failures == ("runnable",) and max(sample.load1, sample.load5, sample.load15) < 8:
        raise RunnableSpike(sample)
    if failures or max(sample.load1, sample.load5, sample.load15) >= 8:
        raise RuntimeError(f"host gate closed: {sample}")
    return vars(sample)


def check_host():
    return host(Path("/proc/loadavg").read_text(), os.cpu_count())


def postbuild_ready_samples():
    """Keep the two verified binaries only until the pre-warmup deadline."""
    samples = []
    consecutive = 0
    for attempt in range(7):
        if attempt:
            time.sleep(10)
        sample, failures = inspect_host_gate(Path("/proc/loadavg").read_text(), os.cpu_count())
        if "cpus" in failures:
            raise RuntimeError(f"host gate closed: {sample}")
        samples.append(vars(sample))
        ready = not failures and max(sample.load1, sample.load5, sample.load15) < 8
        consecutive = consecutive + 1 if ready else 0
        if consecutive == 2:
            return samples
    raise RuntimeError(f"host did not settle before benchmark warmup: {samples}")


def parse(output, cell, spec=FTS073):
    lines = [line for line in output.splitlines() if line.startswith("Benchmark")]
    if spec in SQL_INDEX_PLANS:
        pattern = (rf"{spec.benchmark}/{re.escape(cell)}\s+[1-9]\d*\s+([\d.]+) ns/op"
                   r"\s+([\d.]+) cpu-ns/op\s+(\d+) B/op\s+(\d+) allocs/op\s*")
        match = re.fullmatch(pattern, lines[0]) if len(lines) == 1 else None
        if not match or not all(0 < float(match[i]) < math.inf for i in (1, 2)):
            raise ValueError("invalid SQL refresh sample")
        return float(match[1]), float(match[2]), int(match[3]), int(match[4])
    pattern = (rf"{spec.benchmark}/{re.escape(cell)}\s+[1-9]\d*\s+([\d.]+) ns/op"
               r"\s+(\d+) B/op\s+(\d+) allocs/op\s*")
    match = re.fullmatch(pattern, lines[0]) if len(lines) == 1 else None
    if not match:
        raise ValueError(f"unexpected benchmark output for {cell}")
    if spec.iterations and lines[0].split()[1] + "x" != spec.benchtime(cell):
        raise ValueError(f"unexpected iteration count for {cell}")
    ns = float(match[1])
    if not math.isfinite(ns) or ns <= 0:
        raise ValueError("invalid duration")
    return ns, int(match[2]), int(match[3])


def posting_stable(pairs, cell, spec):
    if not pairs or (cell is not None and cell not in spec.cells):
        return False
    controls = cell is None
    for left, right in pairs:
        if controls and left[2:] != right[2:]:
            return False
        if any(right[i] > left[i] for i in (2, 3)):
            return False
    for i in (0, 1):
        a = [left[i] for left, _ in pairs]
        b = [right[i] for _, right in pairs]
        ratios = [y / x for x, y in zip(a, b)]
        if any(max(values) / min(values) > 1.05 for values in (a, b, ratios)):
            return False
        if controls and not all(0.95 <= ratio <= 1.05 for ratio in ratios):
            return False
        if not controls and len(pairs) == spec.pairs:
            targets = spec.cells[:2]
            limit = 0.90 if cell in targets else 1.05
            if median(ratios) > limit or median(b) > limit * median(a):
                return False
    return True


SQL_GROUP_BENCHMARKS = ("BenchmarkSQLGroupField", "BenchmarkSQLOrderedGroupField",
                        "BenchmarkSQLOrderedAggregate", "BenchmarkSQLOrderedState", "BenchmarkSQLOrderedDecimal",
                        "BenchmarkSQLProjectionNames", "BenchmarkSQLGlobalArguments", "BenchmarkSQLAggregateFilterFields",
                        "BenchmarkSQLNativeArguments", "BenchmarkSQLAggregateArgumentFields")
SQL_AGGREGATE_ARGUMENT_FIELD_TARGETS = frozenset(
    f"GlobalArgumentQueries/{case}_{rows}"
    for rows in (1, 256) for case in ("count", "sum", "mixed"))


def stable(pairs, cell=None, spec=BITMAP):
    if len(pairs) != spec.pairs:
        return False
    if spec in SQL_INDEX_PLANS:
        return posting_stable(pairs, cell, spec)
    left, right = zip(*pairs)
    a = [row[0] for row in left]
    b = [row[0] for row in right]
    ratios = [y / x for x, y in zip(a, b)]
    if any(max(series) / min(series) > 1.05 for series in (a, b, ratios)):
        return False
    if cell is None and (spec.benchmark in STRICT_TARGETS or spec.quiet_core):
        return all(0.95 <= y[0] / x[0] <= 1.05 and x[1:] == y[1:] for x, y in pairs)
    if cell is not None:
        if cell not in spec.cells:
            return False
        if spec in (FTS147SPARSE, FTS147BOUND):
            limit, saving = sparse_limits(cell, pair_bound=spec == FTS147BOUND)
            return (median(b) <= limit * median(a) and median(ratios) <= limit
                    and all(y[1] + saving <= x[1] and y[2] <= x[2] for x, y in pairs))
        if spec in (HOTBYTE_LOAD, HOTFIXED_LOAD, HOTXOR_LOAD, XORRESTORE, CUCKOORESTORE,
                    CUCKOO_OWNED, XOR_OWNED, BINARY_OWNED, FIXED_BINARY):
            saving = 3
            if spec == FIXED_BINARY:
                target = cell in ("bf", "cms", "hll", "cf", "built", "large")
                saving = 1
            elif spec == BINARY_OWNED:
                target = int(cell.split("_")[1]) >= 25
                saving = 1
            elif spec == XOR_OWNED:
                target = cell in ("built", "boundary", "large")
                saving = 1
            elif spec == CUCKOO_OWNED:
                target = cell in ("padded", "dense", "sparse", "large")
                saving = 1
            elif spec == CUCKOORESTORE:
                target = cell in ("restore/populated", "restore/large", "restore/zero", "restore/short")
                saving = 1
            elif spec == XORRESTORE:
                saving = {"restore/built": 2, "restore/large": 2, "restore/aligned": 1, "restore/short": 1}.get(cell, 0)
                target = saving > 0
            elif spec == HOTXOR_LOAD:
                target = cell.startswith("prepare/") and cell.endswith((
                    "/built/below", "/built/exact", "/large/below", "/large/exact", "/empty/one"))
            elif spec == HOTFIXED_LOAD:
                target = cell.startswith("prepare/") and "/string/" not in cell
            else:
                target = cell in ("prepare/json/65537/exact", "prepare/json/262144/exact")
            return (max(median(ratios), median(b) / median(a)) <= (0.95 if target else 1.0)
                    and all(y[1] < x[1] and y[2] <= x[2] - saving if target
                            else y[1] <= x[1] and y[2] <= x[2] for x, y in pairs))
        if spec in (SPARSE_SPLIT, ROARING_SPLIT, CMSROW_PAIRS, BASE64_BUFFER):
            limit = 0.95 if spec == CMSROW_PAIRS and cell == "ordinary" else 1.0
            return (max(median(ratios), median(b) / median(a)) <= limit
                    and all(x[1:] == y[1:] for x, y in pairs))
        if spec in (FTS259, HLL_OWNED, BLOOM_OWNED, CMS_OWNED, QUANTILE_BORROWED, TDIGEST_VIEW, HLLPAYLOAD_VIEW):
            if spec in (TDIGEST_VIEW, HLLPAYLOAD_VIEW):
                target = True
            elif spec == FTS259:
                target = cell.startswith("parts2/")
            elif spec == HLL_OWNED:
                target = cell in ("p14/populated", "p20/populated")
            elif spec == CMS_OWNED:
                target = cell in ("2048x4", "8193x4")
            elif spec == QUANTILE_BORROWED:
                target = cell in ("compressed", "wide")
            else:
                target = cell in ("large", "large-tail")
            limit = 0.95 if spec == FTS259 and target else 1.0
            return (max(median(ratios), median(b) / median(a)) <= limit
                    and all(y[i] < x[i] if target else y[i] <= x[i]
                            for x, y in pairs for i in (1, 2)))
        if spec.benchmark in ("BenchmarkRegisterLookup", "BenchmarkArrowReserve", "BenchmarkSQLScope",
                              "BenchmarkSQLLateralScope", "BenchmarkSQLRecursiveScope", "BenchmarkSQLRecursiveSeed",
                              "BenchmarkSQLRecursiveMapped", "BenchmarkSQLTypedHit", "BenchmarkSQLParallelProjection",
                              *SQL_GROUP_BENCHMARKS,
                              "BenchmarkParquetText", "BenchmarkParquetBlock", "BenchmarkParquetCombined"):
            if spec.benchmark == "BenchmarkParquetCombined":
                if spec.candidate == "ordinal":
                    target = cell in ("eight", "nine", "full", "transfer")
                elif spec.candidate in ("forward", "combined", "forwardBlocks"):
                    target = (cell in ("crossing", "partial", "full", "tail", "transfer")
                              or (spec.candidate in ("combined", "forwardBlocks") and cell == "nulls"))
                else:
                    return False
            elif spec.benchmark == "BenchmarkParquetBlock":
                target = cell in ("partial", "full", "tail", "transfer", "nulls")
            elif spec.benchmark == "BenchmarkParquetText":
                target = cell in ("partial", "full", "tail", "transfer")
            elif spec.benchmark == "BenchmarkSQLNativeArguments":
                if spec.candidate != "borrow":
                    return False
                target = "/star" not in cell and not cell.endswith(("/filtered", "_256"))
            elif spec.benchmark == "BenchmarkSQLAggregateArgumentFields":
                if spec.candidate != "field":
                    return False
                # Native dataflow calls addWithGroup directly, so only the
                # global streaming path can benefit from this candidate.
                target = cell in SQL_AGGREGATE_ARGUMENT_FIELD_TARGETS
            elif spec.benchmark == "BenchmarkSQLAggregateFilterFields":
                if spec.candidate != "field":
                    return False
                target = cell in ("NativeArgumentQueries/predicate_256", "NativeArgumentQueries/conditional_256",
                                  "NativeArgumentQueries/multiple_256")
            elif spec.benchmark == "BenchmarkSQLGlobalArguments":
                if spec.candidate != "borrow":
                    return False
                target = "/star" not in cell and not cell.endswith("_256")
            elif spec.benchmark == "BenchmarkSQLProjectionNames":
                if spec.candidate != "names":
                    return False
                target = cell.startswith("ProjectionNameCosts/")
            elif spec.benchmark == "BenchmarkSQLOrderedDecimal":
                if spec.candidate != "decimal":
                    return False
                if cell.startswith("OrderedKeyRange/"):
                    target = cell.split("_")[1] in ("wide", "negative", "minus")
                else:
                    target = cell.endswith("_128")
            elif spec.benchmark == "BenchmarkSQLOrderedState":
                if spec.candidate != "reuse":
                    return False
                target = cell.endswith("_128")
            elif spec.benchmark == "BenchmarkSQLOrderedAggregate":
                if spec.candidate != "direct":
                    return False
                target = cell.split("/")[-1].startswith(("sum_", "multi_"))
            elif spec.benchmark in ("BenchmarkSQLGroupField", "BenchmarkSQLOrderedGroupField"):
                if spec.candidate != "direct":
                    return False
                prefixes = ("indexed_",) if spec.benchmark == "BenchmarkSQLOrderedGroupField" else ("field_", "mixed_")
                target = cell.startswith(prefixes)
            elif spec.benchmark == "BenchmarkSQLParallelProjection":
                if spec.candidate != "compact":
                    return False
                target = cell.endswith("_256_4")
            elif spec.benchmark == "BenchmarkSQLTypedHit":
                if spec.candidate != "single":
                    return False
                target = cell in ("hit_256_0", "hit_256_4")
            elif spec.benchmark in ("BenchmarkSQLRecursiveSeed", "BenchmarkSQLRecursiveMapped"):
                expected = "mapped" if spec.benchmark == "BenchmarkSQLRecursiveMapped" else "seed"
                if spec.candidate != expected:
                    return False
                target = cell.startswith(("wide_256_", "search_256_", "cycle_256_", "both_256_"))
            elif spec.benchmark == "BenchmarkSQLRecursiveScope":
                if spec.candidate != "transfer":
                    return False
                target = cell in ("wide_256_0", "wide_256_4", "deep_256_0", "deep_256_4")
            elif spec.benchmark == "BenchmarkSQLLateralScope":
                if spec.candidate != "lateral":
                    return False
                target = cell in ("values_256_0", "values_256_4", "lookup_256_0", "lookup_256_4")
            elif spec.benchmark == "BenchmarkSQLScope":
                if spec.candidate == "cte":
                    target = cell in ("lookup_256_0", "lookup_256_4")
                elif spec.candidate == "borrow":
                    target = cell in ("correlated_256_0", "correlated_256_4", "exists_256_0", "exists_256_4")
                else:
                    return False
            elif spec.benchmark == "BenchmarkArrowReserve":
                target = cell in ("full", "tail", "transfer", "nulls")
            else:
                target = cell.startswith(("dense/", "wide/"))
            limit = 0.90 if target else 1.03
            return (median(b) <= limit * median(a) and median(ratios) <= limit
                    and no_heap_growth(cell, [row[1:] for row in left], [row[1:] for row in right]))
        if spec.benchmark in STRICT_TARGETS:
            targets = STRICT_TARGETS[spec.benchmark]
            if (spec.benchmark, spec.candidate) == (FTS147FIND.benchmark, FTS147FIND.candidate):
                targets = (*targets, "multi")
            if (spec.benchmark, spec.candidate) == (FTS147SEED.benchmark, FTS147SEED.candidate):
                # Terms are sorted before lookup. The three group cases
                # resolve a sparse posting first and stay on the fallback.
                targets = ("three", "overlap", "eight", "pair", "mixed", "multi", *CURSOR_CASES)
            if (spec.benchmark, spec.candidate) == ("BenchmarkCHU13EdgePlan", "collect"):
                targets = ("appendcorpus", "appendnormalized", "freshcorpus", "freshnormalized")
            elif (spec.benchmark, spec.candidate) == ("BenchmarkCHU13MissPlan", "readTokens"):
                targets = tuple(api + c for api in ("append", "visit") for c in ("nine", "first", "second", "last", "long"))
            elif (spec.benchmark, spec.candidate) == (FTS150CAP.benchmark, FTS150CAP.candidate):
                targets = ("absent128", "last128", "first128")
            elif (spec.benchmark, spec.candidate) == (FTS110CONTAINERS.benchmark, FTS110CONTAINERS.candidate):
                targets = (*targets, *FTS110_CASES[12:15], *FTS110_CASES[18:21])
            if (spec.benchmark, spec.candidate) == (FTS110MULTI.benchmark, FTS110MULTI.candidate):
                targets = FTS110_CASES[:21] + FTS110_MULTI_CASES[:12]
            if spec.benchmark == RPD206.benchmark and spec.candidate == RPD206.candidate:
                targets = ("zero",)
            elif spec.benchmark == FTS167WIDTH.benchmark and spec.candidate == FTS167WIDTH.candidate:
                targets = ("selectbyte", "selectword", "selectfull")
            elif spec.benchmark == RPD197PLAN.benchmark and spec.candidate == RPD197PLAN.candidate:
                targets = ("encodebyte", "encodeword", "encodesparse41")
            elif spec.benchmark == RPD147SIZE.benchmark and spec.candidate in (RPD147SIZE.candidate, FTS207COUNT.candidate):
                targets = ("selectsparse41", "encodesparse41")
            elif spec.benchmark == RPD147HEADER.benchmark and spec.candidate == RPD147HEADER.candidate:
                targets = ("short",)
            elif spec.benchmark == RPD159WIDTH.benchmark and spec.candidate == RPD159WIDTH.candidate:
                targets = ("fixed", "mixed")
            elif spec.benchmark == FTS002IDS.benchmark and spec.candidate == FTS002IDS.candidate:
                targets = ("partialOnly",)
            elif spec.benchmark == FTS208REFS.benchmark and spec.candidate == FTS208REFS.candidate:
                targets = (*STRICT_TARGETS[FTS208.benchmark], "partialOnly", "mixedCoverage")
            elif spec.benchmark == FTS207RANK.benchmark and spec.candidate == FTS207RANK.candidate:
                targets = ("multi", "lateCover")
            elif spec.benchmark == FTS031RANK.benchmark and spec.candidate == FTS031RANK.candidate:
                targets = ("miss",)
            elif spec.benchmark == FTS207.benchmark and spec.candidate == FTS207.candidate:
                targets = ("overlap",)
            limit = 0.90 if cell in targets else 1.05
            if spec.benchmark == KEY_PRIMARY.benchmark and cell == "ascending":
                if any(x[1] - y[1] < 30000 or x[2] - y[2] < 200 for x, y in pairs):
                    return False
            if spec.benchmark == "BenchmarkCHU13Scratch" and cell not in ("base", "ranked"):
                if any(x[2] - y[2] < 2 for x, y in pairs):
                    return False
            if spec.benchmark in JOURNAL_SAVINGS and cell in ("many", "late"):
                min_bytes, min_allocs = JOURNAL_SAVINGS[spec.benchmark]
                if any(x[1] - y[1] < min_bytes or x[2] - y[2] < min_allocs for x, y in pairs):
                    return False
            if spec.benchmark in (RPD202.benchmark, RPD202D.benchmark) and cell in ("wide", "wideDouble"):
                min_bytes, min_allocs = (1152, 2) if cell == "wide" else (128, 1)
                if (spec.benchmark, spec.candidate) in ((RPD202.benchmark, "single"), (RPD202D.benchmark, "short")):
                    min_bytes, min_allocs = 2176, 3
                if any(x[1] - y[1] < min_bytes or x[2] - y[2] < min_allocs for x, y in pairs):
                    return False
            if spec.benchmark == RPD102.benchmark and cell in ("second", "eighth", "ninth"):
                if any(x[1] - y[1] < 480000 or x[2] <= y[2] for x, y in pairs):
                    return False
            return (median(b) <= limit * median(a) and median(ratios) <= limit
                    and all(y[i] <= x[i] for x, y in pairs for i in (1, 2)))
        if spec.benchmark == FTS104.benchmark:
            dense = cell in FTS104_TARGETS
            limit = 0.90 if dense else 1.05
            return (median(b) <= limit * median(a) and median(ratios) <= limit
                    and range_resources(cell, [row[1:] for row in left], [row[1:] for row in right]))
        if spec.benchmark == SEGMENTS.benchmark:
            return (median(b) <= 1.05 * median(a) and median(ratios) <= 1.05
                    and segment_resources(cell, [row[1:] for row in left], [row[1:] for row in right]))
        if spec.benchmark == RPD066.benchmark:
            return (median(b) <= 1.05 * median(a) and median(ratios) <= 1.05
                    and replay_resources(cell, [row[1:] for row in left], [row[1:] for row in right]))
        targets = {FTS081.benchmark: ("long", "short"), RPD061.benchmark: ("plain", "escaped"),
                   FTS082.benchmark: ("events",)}.get(spec.benchmark)
        if spec.benchmark == "BenchmarkFTS087Call":
            targets = CALL_TARGETS[spec.candidate]
        if targets:
            limit = 0.90 if cell in targets else 1.05
            return (median(b) <= limit * median(a) and median(ratios) <= limit
                    and no_heap_growth(cell, [row[1:] for row in left], [row[1:] for row in right]))
        if spec.benchmark in (CH031_PATH.benchmark, JSON_EXPORT.benchmark, CSV_SNAPSHOT.benchmark):
            small = cell.rsplit("/", 1)[-1] in ("one", "empty", "header")
            limit = 1.03 if small else 0.90
            batch_saving = 4095 if spec.benchmark == CH031_PATH.benchmark else 256
            saving = 0 if small else batch_saving
            return (median(ratios) <= limit and median(b) <= limit * median(a)
                    and median(row[1] for row in right) <= median(row[1] for row in left)
                    and median(row[2] for row in right) + saving <= median(row[2] for row in left))
        if spec.benchmark in (CSV_IMPORT.benchmark, JSON_IMPORT.benchmark):
            reader = cell == "8192/reader"
            large = cell in ("8192/primary", "json8192", "ndjson8192")
            if spec.benchmark == JSON_IMPORT.benchmark:
                limit = 1.0 if large else 1.02
            else:
                limit = 1.05 if reader else 1.0
            if median(ratios) > limit or median(b) > limit * median(a):
                return False
            old_bytes, old_count = (median(row[i] for row in left) for i in (1, 2))
            new_bytes, new_count = (median(row[i] for row in right) for i in (1, 2))
            if reader:
                return new_bytes <= limit * old_bytes
            if large:
                return new_bytes < old_bytes and new_count < old_count
            return new_bytes <= old_bytes and new_count <= old_count
        if spec.benchmark == IP_JSON.benchmark:
            if any(row[2] != 1 for row in right):
                return False
            limit = 0.90 if cell in ("v4mixed", "v6tie") else 1.03
        elif spec.benchmark == ENTRIES.benchmark:
            limit = 0.90 if cell == "full" else 1.03
        elif spec.benchmark == CSV_EXPORT.benchmark:
            limit = 0.90 if cell in ("text", "mixed") else 1.03
        else:
            limit = 0.95 if cell in ("dense", "mixed") else 1.03
        allocations = median(row[2] for row in left)
        if spec.benchmark == CSV_EXPORT.benchmark:
            budget = allocations if cell in ("header", "one") else 0.8 * allocations
        else:
            budget = allocations if spec.benchmark == BITMAP.benchmark and cell == "empty" else allocations - 1
        return (median(ratios) <= limit
                and median(row[1] for row in right) <= median(row[1] for row in left)
                and median(row[2] for row in right) <= budget)
    return (0.95 <= median(ratios) <= 1.05
            and all(median(row[i] for row in left) == median(row[i] for row in right)
                    for i in (1, 2)))


def schedule(path, measure, check, metadata, spec=FTS073, visitor=None):
    if path.exists():
        raise FileExistsError(path)
    for cell in spec.cells:
        measure(cell)
        if visitor is not None:
            visitor(cell)
    warm = check()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as log:
        def record(**fields):
            print(json.dumps(dict(time=time.time(), **fields)), file=log, flush=True)
            os.fsync(log.fileno())

        record(metadata=metadata, postwarm=warm)
        results = {}
        try:
            for cell in spec.cells:
                pairs = []
                for pair in range(1, spec.pairs + 1):
                    values = {}
                    for arm in ("AB" if pair % 2 else "BA"):
                        run_arm = visitor if visitor is not None and arm == "B" else measure
                        values[arm] = run_arm(cell)
                        record(cell=cell, pair=pair, arm=arm, measurement=values[arm])
                    record(cell=cell, pair=pair, host=check())
                    pairs.append((values["A"], values["B"]))
                    if spec in SQL_INDEX_PLANS and not posting_stable(pairs, cell if visitor else None, spec):
                        break
                results[cell] = stable(pairs, cell if visitor is not None else None, spec)
                if (spec.benchmark in STRICT_TARGETS or spec.quiet_core) and not results[cell]:
                    remaining = spec.cells[len(results):]
                    record(status="rejected", stable=results, unmeasured=remaining)
                    print(f"{spec.benchmark}/{cell} rejected after {len(pairs)} pairs, "
                          f"{len(remaining)} workloads left unmeasured")
                    return False
        except BaseException as error:
            record(status="incomplete", reason=str(error))
            raise
        record(status="finished", stable=results)
        print(json.dumps(results))
        return all(results.values())


def json_schedule(path, measure, check, metadata, spec):
    comparison = path.with_name("comparison.jsonl")
    if comparison.exists():
        raise FileExistsError(comparison)

    def baseline(cell):
        if spec.benchmark == CSV_IMPORT.benchmark:
            return measure(cell)
        return measure(cell + "/" + spec.baseline)

    def visitor(cell):
        if spec.benchmark == CSV_IMPORT.benchmark:
            cell = cell.split("/")[0]
        return measure(cell + "/" + spec.candidate)

    if not schedule(path, baseline, check, dict(metadata, phase="controls"), spec):
        return False
    comparison_metadata = dict(metadata, phase="comparison")
    try:
        return schedule(comparison, baseline, check, comparison_metadata, spec, visitor=visitor)
    except BaseException as error:
        # Once FTS-205 controls are consumed they cannot be replayed. A
        # comparison warmup can fail before schedule opens its own log.
        if spec == FTS205 and not comparison.exists():
            with comparison.open("x", encoding="utf-8") as log:
                print(json.dumps(dict(time=time.time(), metadata=comparison_metadata)), file=log)
                print(json.dumps(dict(time=time.time(), status="incomplete", stage="warmup",
                                      reason=type(error).__name__)), file=log, flush=True)
                os.fsync(log.fileno())
        raise


def primary():
    def git(*args):
        return subprocess.check_output(["git", *args], text=True).strip()

    head = git("rev-parse", "HEAD")
    if (git("branch", "--show-current") != "master" or head != git("rev-parse", "origin/master")
            or git("status", "--porcelain")):
        raise RuntimeError("requires a clean synchronized master")
    return head


def parser_overlay(tmp, spec=FTS081):
    root = Path("hat/hatSql").resolve()
    source = root / "query.go"
    target = root / "fts081_parser_test.go"
    text = source.read_text()
    signature = "func nearestSQLName(value string, candidates []string) string {"
    if text.count(signature) != 1 or target.exists():
        raise RuntimeError("unexpected FTS-081 parser layout")
    modified = Path(tmp) / "query.go"
    modified.write_text(text.replace(signature, "var nearestSQLName = fts081Original\n\n"
                                     + signature.replace("nearestSQLName", "fts081Original")))
    overlay = Path(tmp) / "overlay.json"
    files = {str(source): str(modified), str(target): str(root / "testdata" / target.name)}
    if spec == FTS081BYTE:
        fixture = root / "fts081_suggestion_test.go"
        rows = fixture.read_text()
        # Limits are 0..2. Boundary indices are narrowed only inside that
        # band, and 3 represents every distance above the largest limit.
        for old, new in (("[7]int", "[7]byte"), ("prev[j+3] = j", "prev[j+3] = byte(j)"),
                         ("row[k] = i", "row[k] = byte(i)"), ("lowest := 3", "lowest := byte(3)"),
                         ("min(sub, prev[k+1]+1", "min(3, sub, prev[k+1]+1"),
                         ("if lowest > limit", "if int(lowest) > limit"),
                         ("return prev[len(b)-len(a)+3]", "return int(prev[len(b)-len(a)+3])")):
            if rows.count(old) != 1:
                raise RuntimeError(f"unexpected FTS-081 row layout at {old}")
            rows = rows.replace(old, new)
        trial = Path(tmp) / fixture.name
        trial.write_text(rows)
        files[str(fixture)] = str(trial)
    overlay.write_text(json.dumps({"Replace": files}))
    return f"-overlay={overlay}"


def parser_parity(inspect_binary=None, *, spec=FTS081, race=False):
    with tempfile.TemporaryDirectory(prefix="fts081-parser-", dir="/tmp") as tmp:
        try:
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOCACHE=tmp + "/cache",
                       GOWORK="off", GOFLAGS="")
            binary = Path(tmp) / "parser.test"
            compile_env = dict(env, GOCACHE=build_cache(FTS081, env["GOCACHE"]))
            started = time.monotonic()
            flags = ["-race"] if race else []
            subprocess.run(["go", "test", "-mod=readonly", *flags, parser_overlay(tmp, spec), "-c",
                            "-o", binary, spec.package], check=True, env=compile_env)
            print(f"parser: compilation elapsed {time.monotonic() - started:.2f}s", flush=True)
            output = subprocess.run([binary, "-test.run=^TestFTS081", "-test.v", "-test.cpu=1"],
                                    cwd=tmp, env=env, stdout=subprocess.PIPE, text=True)
            print(output.stdout)
            output.check_returncode()
            verify_checks(output.stdout, spec)
            names = subprocess.check_output([binary, "-test.list=^BenchmarkFTS081Parser$"],
                                            cwd=tmp, env=env, text=True)
            if FTS081.benchmark not in names.splitlines():
                raise RuntimeError("missing FTS081 parser benchmark")
            if inspect_binary:
                inspect_binary(binary, env)
        finally:
            print(f"cleanup_preview={tmp}")
    if Path(tmp).exists():
        raise RuntimeError("parser scratch remains")
    return True


def audit_arm(name, commands):
    cell, arm = name.rsplit("/", 1)
    return commands[arm], cell


def call_direct_overlay(tmp, arm):
    return call_overlay(tmp, arm, dedicated=True)


def call_overlay(tmp, arm, *, dedicated=False):
    if arm not in CALL_VARIANTS:
        raise ValueError("unexpected CALL variant")
    root = Path("hat/hatCache").resolve()
    source = root / "sql.go"
    target = root / "fts087_fields.go"
    text = source.read_text()
    helper = (root / "testdata" / ("fts087_direct.go" if dedicated else target.name)).read_text()
    call = "nearestSQLName(argument.name.text, sqlCallFields)"
    if target.exists() or text.count(call) != 1:
        raise RuntimeError("unexpected CALL field lookup")
    for switch, enabled in (("fts087Prepare", arm != "bound"), ("fts088Bound", arm != "prepared")):
        original = f"const {switch} = false"
        if helper.count(original) != 1:
            raise RuntimeError("unexpected CALL fixture switch")
        if enabled:
            helper = helper.replace(original, f"const {switch} = true")
    folder = Path(tmp) / arm
    folder.mkdir()
    (folder / source.name).write_text(text.replace(call, "fts087Suggest(argument.name.text)"))
    (folder / target.name).write_text(helper)
    overlay = folder / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(p): str(folder / p.name) for p in (source, target)}}))
    return f"-overlay={overlay}"


def journal_plain_overlay(tmp):
    source = Path("hat/hatJournal/reader.go").resolve()
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "5104809415811fa1e431201495ff83f4062d7e340065b135116bfc88af07990e":
        raise RuntimeError("review journal reader against CP4643")
    marker = "\tif physical, ok := reader.source."
    guard = "\tif _, plain := reader.source.(*os.File); plain {\n\t\treturn -1\n\t}\n"
    modified = Path(tmp) / source.name
    modified.write_text(raw.decode().replace(marker, guard + marker, 1))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def journal_physical_overlay(tmp):
    source = Path("hat/hatCache/journal.go").resolve()
    raw = source.read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "0bab40495f431fac562ad00fca574ff5d3bb1bb03e0ffb00f0ad52be8fda714c"
            or hashlib.sha256(source.with_name("jrn004_physical_test.go").read_bytes()).hexdigest()
            != "663883db955979f25af41c080d9e448d3b2242f70c8638b6d5a1d07cb446209a"):
        raise RuntimeError("review physical scan inputs against CP4625")
    text = raw.decode()
    start = text.index("func scanCommandJournalEntriesWithEncryption(")
    end = text.index("\n}", start)
    assertion = "file.(interface{ PhysicalBytes() int64 })"
    body = text[start:end].replace(f"if physical, ok := {assertion}; ok {{", "if hasPhysical {")
    body = body.replace("\tfor {", f"\tphysical, hasPhysical := {assertion}\n\tfor {{", 1)
    modified = Path(tmp) / source.name
    modified.write_text(text[:start] + body + text[end:])
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def journal_size_overlay(tmp):
    source = Path("hat/hatCache/journal.go").resolve()
    raw = source.read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "0bab40495f431fac562ad00fca574ff5d3bb1bb03e0ffb00f0ad52be8fda714c"
            or hashlib.sha256(source.with_name("jrn001_scan_test.go").read_bytes()).hexdigest()
            != "dac878987bf6cec04ad5842d6636488091d932559275bcb1c0b1efcacd9e9636"
            or hashlib.sha256(source.with_name("jrn003_size_test.go").read_bytes()).hexdigest()
            != "ed05b6e8d002011392dc262d1f244aaaea22eb74858c343500bb3166b0ba5bee"):
        raise RuntimeError("review journal size inputs against CP4304")
    text = raw.decode()
    start = text.index("func readCommandJournalRecordSize(")
    end = text.index("\n}", start)
    # Keep the existing byte reader, Uvarint decoder and error paths.
    helper = (text[start:end].replace("uint64, []byte,", "uint64, int,")
              .replace("var raw []byte", "var raw [binary.MaxVarintLen64]byte")
              .replace("for shift := uint(0); shift < 64; shift += 7 {", "for i := range raw {")
              .replace("raw = append(raw, value)", "raw[i] = value")
              .replace("binary.Uvarint(raw)", "binary.Uvarint(raw[:i+1])")
              .replace("return size, raw,", "return size, n,")
              .replace("return 0, nil, false,", "return 0, 0, false,"))
    text = text[:start].replace("bytesRead += len(sizeBytes)", "bytesRead += sizeBytes") + helper + text[end:]
    modified = Path(tmp) / source.name
    modified.write_text(text)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def journal_payload_overlay(tmp):
    root = Path("hat/hatCache").resolve()
    inputs = {}
    for name, digest in (
        ("journal.go", "0bab40495f431fac562ad00fca574ff5d3bb1bb03e0ffb00f0ad52be8fda714c"),
        ("journal_segments.go", "d626f31e21fb00a42c13537d2d538385202de541649642502fbf5e0eb6a46e2f"),
        ("jrn001_scan_test.go", "dac878987bf6cec04ad5842d6636488091d932559275bcb1c0b1efcacd9e9636"),
        ("jrn002_payload_test.go", "69cd78f295038f54fbfe6e4bd8e1755e9cc22bc3f0ab407373a737d22decea67"),
    ):
        raw = (root / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise RuntimeError(f"review {name} against CP4303")
        inputs[name] = raw.decode()
    journal = inputs["journal.go"]
    start = journal.index("func scanCommandJournalEntriesWithEncryption(")
    body = journal.index("\n", start)
    signature = journal[start:body].replace("EntriesWithEncryption(path string,",
                                          "EntriesBuffered(path string, readBuffer *commandJournalReadBuffer,")
    journal = (journal[:body] + "\n\treturn scanCommandJournalEntriesBuffered(path, &commandJournalReadBuffer{}, encryption, visit)\n}\n\n"
               + signature + journal[body:].replace("\tvar readBuffer commandJournalReadBuffer\n", "", 1)
               .replace("readCommandJournalEntryBuffered(reader, &readBuffer)", "readCommandJournalEntryBuffered(reader, readBuffer)", 1))
    segments = inputs["journal_segments.go"]
    segments = segments.replace("\tfor fileIndex, filePath := range files {",
                                "\tvar scratch commandJournalReadBuffer\n\tfor fileIndex, filePath := range files {\n\t\tretain := false", 1)
    segments = segments.replace("scanCommandJournalEntriesWithEncryption(filePath, encryption, func(entry commandJournalEntry) error {",
                                "scanCommandJournalEntriesBuffered(filePath, &scratch, encryption, func(entry commandJournalEntry) error {\n"
                                "\t\t\tif len(entry.IdempotencyFingerprint) != 0 || entry.Outbox != nil || entry.Request.Values != nil || entry.Request.Pairs != nil {\n"
                                "\t\t\t\tretain = true\n\t\t\t}", 1)
    segments = segments.replace("\t\tif fileIndex < len(segments) {",
                                "\t\tif retain {\n\t\t\tscratch.payload = nil\n\t\t}\n\t\tif fileIndex < len(segments) {", 1)
    replacements = {}
    for name, text in (("journal.go", journal), ("journal_segments.go", segments)):
        modified = Path(tmp) / name
        modified.write_text(text)
        replacements[str(root / name)] = str(modified)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": replacements}))
    return f"-overlay={config}"


def journal_scan_overlay(tmp):
    source = Path("hat/hatCache/journal_segments.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("jrn001_scan_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "d626f31e21fb00a42c13537d2d538385202de541649642502fbf5e0eb6a46e2f"
            or hashlib.sha256(fixture).hexdigest() != "dac878987bf6cec04ad5842d6636488091d932559275bcb1c0b1efcacd9e9636"):
        raise RuntimeError("review journal scan inputs against CP4302")
    text = raw.decode()
    start = text.index("\tfiles := make([]string, 0, len(segments)+1)")
    end = text.index("\tvar previousSequence uint64", start)
    text = text[:start] + text[end:]
    text = text.replace("for fileIndex, filePath := range files {",
                        "for fileIndex := 0; fileIndex <= len(segments); fileIndex++ {\n"
                        "\t\tfilePath := path\n"
                        "\t\tif fileIndex < len(segments) {\n"
                        "\t\t\tfilePath = segments[fileIndex].path\n"
                        "\t\t}", 1)
    modified = Path(tmp) / source.name
    modified.write_text(text)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def subscription_overlay(tmp):
    source = Path("hat/hatSql/subscription.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("sub001_transfer_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "7604bdc3bacff5616a5c7440d160671e9942aeec7cb1d3ec7f4324db8954265e"
            or hashlib.sha256(fixture).hexdigest() != "13362565f8a5e5c5a21d015dca57732cfd3bb0118e079daf5b509c157741c985"):
        raise RuntimeError("review subscription inputs against CP4298")
    # Only the staged refresh owns its result. Keep the ordinary helper defensive.
    text = raw.decode()
    for old, new in (
        ("update.subscription.publishAt(update.result,", "update.subscription.publishOwnedAt(update.result,"),
        ("subscription.publishAt(result, 0, false)", "subscription.publishOwnedAt(cloneQueryResult(result), 0, false)"),
        ("func (subscription *QuerySubscription) publishAt(", "func (subscription *QuerySubscription) publishOwnedAt("),
        ("subscription.snapshot.Result = cloneQueryResult(result)", "subscription.snapshot.Result = result"),
    ):
        if text.count(old) != 1:
            raise RuntimeError("subscription publication path changed")
        text = text.replace(old, new)
    modified = Path(tmp) / source.name
    modified.write_text(text)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def compact_reader_overlay(tmp):
    source = Path("hat/hatPeer/compact_compression.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd132_read_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "33c05410b2543f1b24def6a5caf92d3e4924988f7df269b262e7b07190bbafd1"
            or hashlib.sha256(fixture).hexdigest() != "46d7c50fed2fd8465b02328fc1af958154b260342c9c0a9afb76895443f05e19"):
        raise RuntimeError("review compact reader against CP4310")
    text = raw.decode().replace('import (', 'import (\n\t"weak"', 1)
    text += """
type compactInflater struct {
    input bytes.Reader
    decoder gzip.Reader
}

var idleCompactInflater = make(chan weak.Pointer[compactInflater], 1)
"""
    acquire = """var state *compactInflater
    select {
    case idle := <-idleCompactInflater:
        state = idle.Value()
    default:
    }
    if state == nil {
        state = new(compactInflater)
    }
    source, reader := &state.input, &state.decoder
    source.Reset(payload)
    err := reader.Reset(source)"""
    # Never cache a failed decoder. Drop references to frame storage and
    # optional header data before publishing a successfully closed reader.
    release = """source.Reset(nil)
    reader.Header = gzip.Header{}
    select {
    case idleCompactInflater <- weak.Make(state):
    default:
    }
    return decoded, nil"""
    for old, new in (("source := bytes.NewReader(payload)\n\treader, err := gzip.NewReader(source)", acquire),
                     ("return decoded, nil", release)):
        if text.count(old) != 1:
            raise RuntimeError("unexpected compact gzip decoder")
        text = text.replace(old, new)
    # Check the actual slot, then restore the expired entry to exercise
    # fallback on the following public read. This is a runtime-specific gate.
    probe = """runtime.GC()
    select {
    case idle := <-idleCompactInflater:
        if idle.Value() != nil {
            t.Fatal("idle inflater still live after collection")
        }
        idleCompactInflater <- idle
    default:
        t.Fatal("missing idle inflater slot")
    }"""
    modified = Path(tmp) / source.name
    modified.write_text(text)
    check = Path(tmp) / "rpd132_read_test.go"
    check.write_text(fixture.decode().replace("runtime.GC()", probe))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {
        str(source): str(modified), str(source.with_name(check.name)): str(check),
    }}))
    return f"-overlay={config}"


def capture_header_overlay(tmp):
    source = Path("hat/hatCache/pebble_generation.go").resolve()
    raw = source.read_bytes()
    cases = source.with_name("rpd149_spool_test.go").read_bytes()
    fixture = source.with_name("rpd167_capture_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "c2845067a75711625b971c842f0ea32da36ed59cb9f41637a2c71aae7f7775cd"
            or hashlib.sha256(cases).hexdigest() != "69cd062f1da3e9c7a53e32bc353bcecfa47005011149e0d8f37407f84142bce5"
            or hashlib.sha256(fixture).hexdigest() != "77f33dd32c28154ccfa7b80aaa4696a83f4fec18cfa098827b6cd940abb0b65b"):
        raise RuntimeError("review spool capture inputs against CP4327")
    text = raw.decode()
    marker = "\tvar header [8]byte\n\tbinary.BigEndian.PutUint32(header[:4], uint32(len(key)))"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected spool header")
    guard = '''	header := spool.writer.AvailableBuffer()
	if cap(header) < 8 {
		// Preserve split writes and the original flush error boundary.
		header = make([]byte, 8)
	} else {
		header = header[:8]
	}
	binary.BigEndian.PutUint32(header[:4], uint32(len(key)))'''
    return write_position_overlay(tmp, source, text.replace(marker, guard))


def merge_overlay(tmp):
    source = Path("hat/hatCache/pebble_generation.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd150_merge_test.go").read_bytes()
    fallback = source.with_name("rpd150_fallback_test.go").read_bytes()
    if hashlib.sha256(fallback).hexdigest() != "c0dfea408e8aa44812fe48fde1982d4ee908d41c8cd09913588947117ffffce2":
        raise RuntimeError("review generation fallback fixture")
    if (hashlib.sha256(raw).hexdigest() != "c2845067a75711625b971c842f0ea32da36ed59cb9f41637a2c71aae7f7775cd"
            or hashlib.sha256(fixture).hexdigest() != "590f7db6917cd43382493ed6dea44c0adb9a862dd9833647f7534319ed13f697"):
        raise RuntimeError("review generation merge inputs")
    text = raw.decode()
    signature = "func (spool *pebbleRecordSpool) next() (string, []byte, bool, error) {"
    text = text.replace("key, data, ok, err := spool.next()",
                        "key, data, ok, err := spool.nextForMerge(replacementKeys[replacementIndex:])")
    text = text.replace(signature, signature + """
	return spool.nextForMerge(nil)
}

func (spool *pebbleRecordSpool) nextForMerge(pending []string) (string, []byte, bool, error) {""")
    text = text.replace("data := make([]byte, binary.BigEndian.Uint32(header[4:]))",
                        "size := binary.BigEndian.Uint32(header[4:])")
    text = text.replace("if _, err := io.ReadFull(spool.file, data); err != nil {", """
	key := string(keyBytes)
	if size > 64<<10 && len(pending) != 0 && pending[0] == key {
		// This exact record will be replaced. Consume the complete value
		// before publishing any replacement, preserving partial read errors.
		block := make([]byte, 64<<10)
		for left := size; left != 0; {
			n := min(left, uint32(len(block)))
			if _, err := io.ReadFull(spool.file, block[:n]); err != nil {
				if err == io.EOF && left != size {
					err = io.ErrUnexpectedEOF
				}
				return "", nil, false, err
			}
			left -= n
		}
		return key, nil, true, nil
	}
	data := make([]byte, size)
	if _, err := io.ReadFull(spool.file, data); err != nil {""")
    return write_position_overlay(tmp, source, text.replace("return string(keyBytes), data", "return key, data"))


def merge_check(race):
    samples = {}

    def inspect(arm, binary, env):
        settings = dict(env, GOMAXPROCS="1", RPD150_MERGE_BYTES="1")
        output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestRPD150MergeBytes$"],
                                         cwd=binary.parent, env=settings, text=True)
        rows = re.findall(r"merge4 (\d+) (\d+) (\d+)$", output, re.MULTILINE)
        if [int(row[0]) for row in rows] != [0, 65535, 65536, 65537, 131072, 1048576]:
            raise ValueError("incomplete merge profile")
        samples[arm] = {int(size): (int(total), int(count)) for size, total, count in rows}
        print(arm, samples[arm], flush=True)

    paired_binaries(MERGE_SAVE, merge_overlay, parity_only=True, race=race, inspect_binary=None if race else inspect)
    if not race:
        for size, (total, count) in samples["primary"].items():
            other, allocations = samples["bounded"][size]
            if other > total or allocations > count or (size > 65536 and other >= total):
                raise RuntimeError(f"failed merge resource check at {size}")


def spare_metadata_overlay(tmp):
    return metadata_overlay(tmp, spare=True)


def metadata_overlay(tmp, *, spare=False):
    root = Path("hat/hatCache").resolve()
    files = {
        "pebble_generation.go": "c2845067a75711625b971c842f0ea32da36ed59cb9f41637a2c71aae7f7775cd",
        "rpd149_spool_test.go": "69cd062f1da3e9c7a53e32bc353bcecfa47005011149e0d8f37407f84142bce5",
        "rpd150_keys_test.go": "005e4dcb8a6db40964d4bb8433bc7a9a2619d936b51d12fa9a5f9217d4ed5099",
    }
    replacements = {}
    local = "var header [8]byte\n\tvar scratch []byte\n\t"
    for name, digest in files.items():
        source = root / name
        raw = source.read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise RuntimeError("review replay inputs against CP4318")
        text = raw.decode()
        if name == "pebble_generation.go":
            text = text.replace("func (spool *pebbleRecordSpool) next()",
                                "func (spool *pebbleRecordSpool) next(header *[8]byte, scratch *[]byte)")
            text = text.replace("var header [8]byte\n\t_, err := io.ReadFull", "_, err := io.ReadFull")
            text = text.replace("keyBytes := make([]byte, binary.BigEndian.Uint32(header[:4]))", """size := binary.BigEndian.Uint32(header[:4])
	var keyBytes []byte
	if size > 256 {
		keyBytes = make([]byte, size)
	} else {
		if uint32(cap(*scratch)) < size {
			*scratch = make([]byte, size)
		}
		keyBytes = (*scratch)[:size]
	}""")
            if spare:
                # Start from nil so growth never copies the preceding key.
                text = text.replace('"sort"', '"slices"\n\t"sort"', 1)
                text = text.replace("*scratch = make([]byte, size)", """if size < 16 {
				*scratch = make([]byte, size)
			} else {
				grown := slices.Grow([]byte(nil), int(size))
				*scratch = grown[:0:min(cap(grown), 256)]
			}""")
            text = text.replace("replacementIndex := 0", local + "replacementIndex := 0")
        elif name == "rpd150_keys_test.go":
            # Each allocation sample starts cold. Keep the seed and the
            # truncated record on the same buffers within a replay.
            for marker in ("run := func() {", "for n := 8 + size + 3; n >= 0; n-- {",
                           "func TestRPD150KeyOwnership(t *testing.T) {"):
                if text.count(marker) != 1:
                    raise RuntimeError("review replay scratch lifetime against CP4436")
                text = text.replace(marker, marker + "\n\t" + local.rstrip())
        else:
            # The benchmark starts a fresh replay on every iteration.
            text = text.replace("spool := rpd149Spool(t)", local + "spool := rpd149Spool(t)")
            text = text.replace("var first []byte", local + "var first []byte")
        text = text.replace("spool.next()", "spool.next(&header, &scratch)")
        modified = Path(tmp) / name
        modified.write_text(text)
        replacements[str(source)] = str(modified)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": replacements}))
    return f"-overlay={config}"


def spool_overlay(tmp):
    source = Path("hat/hatCache/pebble_generation.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd149_spool_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "c2845067a75711625b971c842f0ea32da36ed59cb9f41637a2c71aae7f7775cd"
            or hashlib.sha256(fixture).hexdigest() != "69cd062f1da3e9c7a53e32bc353bcecfa47005011149e0d8f37407f84142bce5"):
        raise RuntimeError("review spool inputs against CP4316")
    # Reuse the exact reader tested with a simultaneous byte and error return.
    code = fixture.decode()
    reader = code[code.index("type rpd149Window struct"):code.index("type rpd149ErrorReader struct")]
    reader = reader.replace("rpd149Window", "pebbleReplayWindow")
    text = raw.decode().replace("type pebbleRecordSpool struct {",
                                "type pebbleRecordSpool struct {\n\treplay pebbleReplayWindow", 1)
    start = text.index("func (spool *pebbleRecordSpool) rewind()")
    end = text.index("func (spool *pebbleRecordSpool) remove()")
    body = text[start:end].replace("spool.writer = nil", """// No further writes after flushing the spool.
		spool.replay.window = spool.writer.AvailableBuffer()
		spool.writer = nil""")
    body = body.replace("_, err := spool.file.Seek", """spool.replay = pebbleReplayWindow{
		src: spool.file, window: spool.replay.window[:0],
	}
	_, err := spool.file.Seek""")
    if body.count("io.ReadFull(spool.file,") != 3:
        raise RuntimeError("unexpected spool reads")
    body = body.replace("io.ReadFull(spool.file,", "io.ReadFull(&spool.replay,")
    return write_position_overlay(tmp, source, text[:start] + reader + body + text[end:])


def import_passes(output, required):
    passed = re.findall(r"^\s*--- PASS: (\S+) ", output, re.MULTILINE)
    names = set(passed)
    prefix = "TestExecuteSQLRowBinaryInsert"
    if ("--- SKIP:" in output or len(names) != len(passed) or len(names) < 44
            or not required.issubset(names)
            or sum(n.startswith(prefix + "BufferedBoundaries/") for n in names) < 12
            or sum(n.startswith(prefix + "ConvertsEveryScalarType/") for n in names) < 17):
        raise RuntimeError("incomplete RowBinary import coverage")
    return names


def buffered_row_imports(race, spec, overlay_fn):
    fixture = Path("hat/hatCache/ch050_row_binary_import_test.go")
    required = set(re.findall(r"^func (Test\w+)\(", fixture.read_text(), re.MULTILINE))
    if len(required) < 14:
        raise RuntimeError("missing RowBinary import tests")
    required.add("TestMonitoringSQLRowBinaryImportFailsClosedForObjectGrant")
    pattern = "^(" + "|".join(sorted(required)) + ")$"
    with tempfile.TemporaryDirectory(prefix="rpd159-import-", dir="/tmp") as tmp:
        try:
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOWORK="off", GOFLAGS="")
            overlay = overlay_fn(tmp)
            for arm in ("primary", spec.candidate):
                args = ["go", "test", "-mod=readonly", "-count=1", "-v", "-run", pattern]
                if race:
                    args.append("-race")
                if arm == spec.candidate:
                    args.append(overlay)
                started = time.monotonic()
                try:
                    result = subprocess.run([*args, "./hat/hatCache"], env=env,
                                            stdout=subprocess.PIPE, text=True)
                    if result.returncode:
                        print(result.stdout[-3000:])
                        result.check_returncode()
                    names = import_passes(result.stdout, required)
                    if arm == "primary":
                        baseline = names
                    elif names != baseline:
                        raise RuntimeError("RowBinary import test sets differ")
                    print(f"{arm}: verified {len(names)} import checks", flush=True)
                finally:
                    print(f"{arm}: elapsed {time.monotonic() - started:.2f}s", flush=True)
        finally:
            print(f"cleanup_preview={tmp}")


def functional_lookup_overlay(tmp, *, indexed=False):
    source = Path("hat/hatDataStructure/functional_index.go").resolve()
    inputs = {
        source: "9ffe4ee0eb95a08ae93554ca57be1eee9d00a4e1eeed2b831f6fa0357152e90f",
        source.with_name("compact_posting.go"): "f3854dc7ff4d0feec418514899034e78078b237380f56ba2f302299ed323c2f7",
        source.with_name("tr023g_lookup_test.go"): "b4c7fe8547f16496878fd9ffcfcf9419fc70d5f3abb0c435f8b05784ac35aeeb",
    }
    raw = {path: path.read_bytes() for path in inputs}
    if any(hashlib.sha256(raw[path]).hexdigest() != digest for path, digest in inputs.items()):
        raise RuntimeError("review functional posting invariants against CP4397")
    text = raw[source].decode()
    # Readers hold RLock throughout. All reachable postings have live entries.
    for depth, key in ((2, "posting.first"), (1, "posting.first"), (1, "posting.rest.first"), (2, "id")):
        indent = "\t" * depth
        old = (f"{indent}if entry, ok := index.entries[{key}]; ok {{\n"
               f"{indent}\tdst = append(dst, entry.value)\n{indent}}}")
        if text.count(old) != 1:
            raise RuntimeError(f"unexpected lookup guard for {key}")
        text = text.replace(old, f"{indent}dst = append(dst, index.entries[{key}].value)")
    if indexed:
        # Keep the singleton append and its Go capacity growth unchanged.
        text = text.replace('"sync"', '"sync"\n\t"unsafe"')
        start = text.index("\tif cap(dst) < len(posting.rest.rest)+2 {")
        text = text[:start] + """	if unsafe.Sizeof(*new(T)) > 128 {
		n := len(posting.rest.rest) + 2
		if cap(dst) < n {
			dst = make([]T, n)
		} else {
			dst = dst[:n]
		}
		dst[0] = index.entries[posting.first].value
		dst[1] = index.entries[posting.rest.first].value
		for i := 2; i < len(dst); i++ {
			dst[i] = index.entries[posting.rest.rest[i-2]].value
		}
		return dst
	}
""" + text[start:]
    return write_position_overlay(tmp, source, text)


def delta_history_inputs():
    source = Path("hat/hatSql/row_binary_delta_codec.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd202_history_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "35a024e7b2416facb2e60d214fd835474d85c8169000e453f91e9920864521de"
            or hashlib.sha256(fixture).hexdigest() != "ecc83dd49a16efbbb4ab40e8e032d2489c3b88d3597ec79ed38b4fef4c19446b"):
        raise RuntimeError("review delta history inputs against CP4395")
    return source, raw.decode().split("func DecodeSQLRowBinaryDelta(", 1)


def delta_width_samples(output):
    rows = re.findall(r"width32 (\w+) (\d+) (\d+)$", output, re.MULTILINE)
    names = [f"w{width}{suffix}" for width in (4, 5, 32, 33, 128) for suffix in ("", "Double")]
    if [row[0] for row in rows] != [name for name in names for _ in range(5)]:
        raise ValueError("incomplete width samples")
    return {name: tuple(median(int(row[i]) for row in rows if row[0] == name) for i in (1, 2))
            for name in names}


def delta_width_ok(name, saved_bytes, saved_allocs):
    size, count = {"w128": (1152, 2), "w128Double": (128, 1)}.get(name, (0, 0))
    return saved_bytes >= 32 * size and saved_allocs >= 32 * count


def delta_widths(base, overlay):
    fixture = Path("hat/hatSql/rpd202_width_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "bb8f8f7d6b43cfcc7690ad89c812e370aedfe2545c8a4998677de8357eacc551":
        raise RuntimeError("review width samples")
    samples = {}

    def inspect(arm, binary, env):
        settings = dict(env, GOMAXPROCS="1", RPD202_WIDTH=base.candidate)
        output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestRPD202Width$"],
                                         cwd=binary.parent, env=settings, text=True)
        samples[arm] = delta_width_samples(output)

    paired_binaries(base, overlay, parity_only=True, inspect_binary=inspect)
    passed = True
    for name, (size, count) in samples["primary"].items():
        other, allocations = samples[base.candidate][name]
        ok = delta_width_ok(name, size-other, count-allocations)
        print("width32", name, size, other, count, allocations, ok)
        passed &= ok
    return passed


def fixed_delta(base, receipt):
    counts = {"wide": 65536, "one": 2097152, "batch": 8192, "nullable": 2048}
    return replace(base, quiet_core=True, core_intervals=12, duration="fixed",
                   iterations=tuple(counts[cell.removesuffix("Double")] for cell in base.cells),
                   receipt=receipt)


def delta_run(mode, *, decode):
    base, overlay = (RPD202D, delta_decode_overlay) if decode else (RPD202, delta_history_overlay)
    if mode == "widths":
        return delta_widths(base, overlay)
    if mode == "paired":
        raise RuntimeError("delta schedule 001 closed by CP4414 and CP4415")
    if mode == "paired-002":
        name = "rpd202d" if decode else "rpd202"
        spec = fixed_delta(base, Path(f"recovery-artifacts/{name}-002/controls.jsonl"))
        return paired_binaries(spec, overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown delta mode")
    return paired_binaries(base, overlay, True, mode == "race")


def delta_decode_overlay(tmp):
    source, (encoder, decoder) = delta_history_inputs()
    fixture = source.with_name("rpd202_decode_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "4fd5be4d8d0f42258885959899b047eeab2f898d82621255055eecaa1c8b47c2":
        raise RuntimeError("review delta decoder fixture against CP4396")
    # HSD2's zero initial delta works even after leading nulls. HSD1 never reads it.
    decoder = decoder.replace("\tpreviousDelta := make([]uint64, len(columns))\n\tseen := make([]bool, len(columns))",
                              "\tvar previousDelta []uint64\n\tif doubleDelta {\n"
                              "\t\tpreviousDelta = make([]uint64, len(columns))\n\t}")
    decoder = decoder.replace("\t\t\t\tseen[columnIndex] = true\n", "")
    decoder = decoder.replace("\t\t\t\tpreviousDelta[columnIndex] = valueDelta\n", "")
    decoder = decoder.replace("if doubleDelta && seen[columnIndex] {", "if doubleDelta {")
    decoder = decoder.replace("valueDelta += previousDelta[columnIndex]",
                              "valueDelta += previousDelta[columnIndex]\n\t\t\t\t\tpreviousDelta[columnIndex] = valueDelta")
    return write_position_overlay(tmp, source, encoder + "func DecodeSQLRowBinaryDelta(" + decoder)


def delta_history_overlay(tmp):
    source, (encoder, decoder) = delta_history_inputs()
    encoder = encoder.replace("\tpreviousDelta := make([]uint64, len(columns))\n\tseen := make([]bool, len(columns))",
                              "\tvar previousDelta []uint64\n\tif doubleDelta {\n"
                              "\t\tpreviousDelta = make([]uint64, len(columns))\n\t}")
    encoder = encoder.replace("\t\t\t\tseen[columnIndex] = true\n", "")
    encoder = encoder.replace("\t\t\t\tpreviousDelta[columnIndex] = delta\n", "")
    encoder = encoder.replace("encodedDelta -= previousDelta[columnIndex]",
                              "encodedDelta -= previousDelta[columnIndex]\n\t\t\t\t\tpreviousDelta[columnIndex] = delta")
    return write_position_overlay(tmp, source, encoder + "func DecodeSQLRowBinaryDelta(" + decoder)


def row_stream_source():
    source = Path("hat/hatSql/row_binary_stream.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd159_buffered_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "8bd0a5adb9adf8a26083281e2a86b95691b7e6996956c0d995c4261b9ff479a2"
            or hashlib.sha256(fixture).hexdigest() != "5e04d3468e987325a9e9193d9dc8454ff41b4c9100806b55961ae5c6e4983420"):
        raise RuntimeError("review RowBinary inputs against CP4322")
    return source, raw.decode()


def row_width_overlay(tmp):
    source, text = row_stream_source()
    fixture = source.with_name("rpd159_width_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "d485de9ff3d3d2ccde92942c418a00c1679a6bddfc918b7f4526f59d82ebdc6f":
        raise RuntimeError("review RowBinary width cases")
    direct = source.with_name("rpd159_direct_test.go").read_bytes()
    if hashlib.sha256(direct).hexdigest() != "594af3f8cea9ec46001bfc287307fd509ad2599ea363249e043e83768900b963":
        raise RuntimeError("review direct RowBinary read cases")
    scratch = """capacity := size
		// A 16-byte bufio.Reader can pass these slices directly to the source.
		if size >= 16 {
			capacity = 32
		}
		fixed := make([]byte, size, capacity)"""
    text = text.replace("var fixed [32]byte", scratch).replace("fixed[:size]", "fixed")
    return write_position_overlay(tmp, source, text)


def buffered_row_overlay(tmp):
    source, text = row_stream_source()
    fixed = "\t\tvar fixed [32]byte"
    string = "\t\tvalue := make([]byte, int(length))"
    if text.count(fixed) != 1 or text.count(string) != 1:
        raise RuntimeError("unexpected RowBinary decode sites")
    text = text.replace(fixed, '''		if reader.Buffered() >= size {
			data, _ := reader.Peek(size)
			value, _, err := decodeSQLRowBinaryValue(kind, data, 0, row, column)
			consumeBufferedValue(reader, size)
			return value, err
		}
''' + fixed)
    text = text.replace(string, '''		if kind == SQLRowBinaryString && length > 0 && length <= uint64(reader.Buffered()) {
			data, _ := reader.Peek(int(length))
			value := string(data)
			consumeBufferedValue(reader, int(length))
			return value, nil
		}
''' + string)
    text += '''
// The complete nonempty value is buffered. Keep UnreadByte working on
// caller-supplied readers just as it does after io.ReadFull.
func consumeBufferedValue(reader *bufio.Reader, size int) {
	if size > 1 {
		_, _ = reader.Discard(size - 1)
	}
	_, _ = reader.ReadByte()
}
'''
    return write_position_overlay(tmp, source, text)


def token_inputs():
    source = Path("hat/hatSql/text.go").resolve()
    inputs = {
        source: "b2d11704507dad1931047fd3689f1b778d9a62ea643bc65a50b9d0e4ede290e6",
        source.with_name("fts135_contains_test.go"): "4bf0fb4fcd51d132377f3731d3066dbb472fd9cd4dd0ec8ada54d511b04465fd",
        source.with_name("fts194_tokens_test.go"): "f8b49c0935172dd8effcc96202f8b7a9b83c7279cd5ea1ea189f969ce163884b",
    }
    data = {path: path.read_bytes() for path in inputs}
    for path, expected in inputs.items():
        if hashlib.sha256(data[path]).hexdigest() != expected:
            raise RuntimeError(f"review token compaction input: {path.name}")
    return source, data[source].decode()


def membership_inputs():
    source, text = token_inputs()
    fixture = source.with_name("fts031_membership_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "e845ac4ca451bc3d0699df06be7c1bdc70e115a07c5c4951deb296f703a7f2a4":
        raise RuntimeError("review FTS-031 membership inputs")
    old = "for _, token := range TextTokens(value) {\n\t\tvalueTokens[token] = struct{}{}\n\t}"
    if text.count(old) != 1:
        raise RuntimeError("unexpected CONTAINS value membership path")
    new = """for token := range strings.FieldsFuncSeq(strings.ToLower(value), func(character rune) bool {
        return !unicode.IsLetter(character) && !unicode.IsNumber(character)
    }) {
        valueTokens[token] = struct{}{}
    }"""
    return source, text, old, new


def membership_overlay(tmp):
    source, text, old, new = membership_inputs()
    return write_position_overlay(tmp, source, text.replace(old, new))


STREAM_CASES = FTS031.cells + tuple(f"terms{i}" for i in range(1, 17)) + ("fallback",)


SIZED_CASES = STREAM_CASES + ("cut15", "cut16", "cut17", "wide16", "wide64", "wide65",
                             "wide256", "wide1024", "duplicateQuery", "missingQuery", "onlySeparators")


def stream_samples(output, cases=STREAM_CASES):
    rows = re.findall(r"FTS031-bytes (\w+) (\d+) (\d+)$", output, re.MULTILINE)
    if tuple(cell for cell, _, _ in rows) != cases:
        raise ValueError("incomplete stream resource samples")
    return {cell: (int(size), int(count)) for cell, size, count in rows}


def stream_resources(sized=False):
    results = {}
    spec, overlay, cases = ((FTS031SIZED, sized_query_overlay, SIZED_CASES) if sized else
                            (FTS031STREAM, query_stream_overlay, STREAM_CASES))

    def inspect(arm, binary, env):
        settings = dict(env, GOMAXPROCS="1", FTS031_BYTES="1", FTS031_SIZED=str(int(sized)))
        output = subprocess.check_output([binary, "-test.v", "-test.cpu=1", "-test.run=^TestSQLStreamResources$"],
                                         cwd=binary.parent, env=settings, text=True)
        results[arm] = stream_samples(output, cases)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    failed = []
    for cell in cases:
        base, stream = results["primary"][cell], results[spec.candidate][cell]
        print("batch64", cell, *base, *stream)
        if any(b > a for a, b in zip(base, stream, strict=True)):
            failed.append(cell)
    if failed:
        raise RuntimeError(f"stream resource growth: {failed}")


def long_query_overlay(tmp):
    fixture = Path("hat/hatSql/fts031_long_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "58bb7e468248ad1bc5c1e1e7475a54a9098809d966704e8d10df98afa882fc5b":
        raise RuntimeError("review long SQL membership fixture")
    return sized_query_overlay(tmp)


def sized_query_overlay(tmp):
    return query_stream_overlay(tmp, sized=True)


def query_stream_overlay(tmp, sized=False):
    source, text, _, _ = membership_inputs()
    fixture = source.with_name("fts031_wide_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "3866d14053e79dd141a7af050c65b83d4908ebfbaa52268eaf81e1b86d2f6bbb":
        raise RuntimeError("review FTS-031 wide inputs against CP4441")
    marker = "func textContains(value, query string) bool {"
    allocation = "valueTokens := make(map[string]struct{})"
    if text.count(allocation) != 1:
        raise RuntimeError("unexpected SQL document set")
    text = text.replace("\t" + allocation + "\n", "")
    guard = """
	valueTokens := make(map[string]struct{})
	if len(query) <= 32 {
		return scanSQLTerms(valueTokens, query, true) && scanSQLTerms(valueTokens, value, false)
	}"""
    helper = """
func scanSQLTerms(terms map[string]struct{}, input string, build bool) bool {
	for token := range strings.FieldsFuncSeq(strings.ToLower(input), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	}) {
		if build {
			terms[token] = struct{}{}
		} else {
			delete(terms, token)
			if len(terms) == 0 {
				return true
			}
		}
	}
	return build && len(terms) != 0
}

"""
    if sized:
        fixture = source.with_name("fts031_sized_test.go").read_bytes()
        if hashlib.sha256(fixture).hexdigest() != "ebc98f9241cf9b8510921c7bd81bfa29ef8df5f5b624564a9f33debe917a6b81":
            raise RuntimeError("review sized query fixture")
        start, end = text.index(marker), text.index("func textContainsPrefix(")
        body = """
	var parts []string
	if len(query) > 16 {
		parts = strings.FieldsFunc(strings.ToLower(query), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		})
		if len(parts) == 0 {
			return false
		}
	}
	terms := make(map[string]struct{}, len(parts))
	if len(parts) > 0 {
		for _, term := range parts {
			terms[term] = struct{}{}
		}
	} else if !scanSQLTerms(terms, query, true) {
		return false
	}
	return scanSQLTerms(terms, value, false)
}

"""
        return write_position_overlay(tmp, source, text[:start] + marker + body + text[end:] + helper)
    return write_position_overlay(tmp, source, text.replace(marker, marker + guard) + helper)


def fill_membership_overlay(tmp):
    source, text, old, loop = membership_inputs()
    helper = "\nfunc fillSQLTextTerms(valueTokens map[string]struct{}, value string) {\n    " + loop + "\n}\n"
    return write_position_overlay(tmp, source, text.replace(old, "fillSQLTextTerms(valueTokens, value)") + helper)


def fixed_projections(base, name, count, overlay):
    spec = replace(base, quiet_core=True, core_intervals=12, wait_after_build=True,
                   duration="fixed", iterations=(count,) * len(base.cells),
                   receipt=Path(f"recovery-artifacts/{name}-002/controls.jsonl"))
    return paired_binaries(spec, overlay)


def membership_run(mode, *, fill):
    if mode in ("paired", "paired-002") and not fill:
        raise RuntimeError("inline membership superseded by separate scan in CP4416")
    if mode == "paired":
        raise RuntimeError("separate scan schedule 001 closed by CP4417")
    if mode == "paired-002":
        return fixed_projections(FTS031FILL, "fts031fill", 1024, fill_membership_overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown membership mode")
    spec, overlay = (FTS031FILL, fill_membership_overlay) if fill else (FTS031, membership_overlay)
    return paired_binaries(spec, overlay, True, mode == "race")


def token_compaction_overlay(tmp):
    source, text = token_inputs()
    # The write cursor never passes the read cursor. Preserve the old capacity
    # and zero the spare slots a caller can observe by reslicing.
    text = text.replace("tokens := make([]string, 0, len(parts))", "tokens := parts[:0:len(parts)]")
    text = text.replace("\treturn tokens\n", "\tclear(parts[len(tokens):])\n\treturn tokens\n")
    return write_position_overlay(tmp, source, text)


def counted_compaction_overlay(tmp):
    source, text = token_inputs()
    # A first occurrence writes at or behind its input position.
    for old, new in (
        ("tokens := make([]string, 0, len(parts))", "n := 0"),
        ("tokens = append(tokens, part)", "parts[n] = part\n\t\tn++"),
        ("\treturn tokens\n", "\tclear(parts[n:])\n\treturn parts[:n:len(parts)]\n"),
    ):
        if text.count(old) != 1:
            raise RuntimeError("unexpected TextTokens compaction path")
        text = text.replace(old, new)
    return write_position_overlay(tmp, source, text)


def token_memory_sample(output, cell):
    rows = re.findall(r"FTS194-memory (\w+) (\d+) (\d+) (\d+)$", output, re.MULTILINE)
    if len(rows) != 1 or rows[0][0] != cell:
        raise ValueError("missing or duplicate token profile")
    allocated, live, remaining = map(int, rows[0][1:])
    if live > allocated or remaining or (cell != "empty" and not live):
        raise ValueError("invalid token retention")
    return allocated, live


def token_memory_fits(primary, counted):
    return counted[0] <= primary[0] and counted[1] <= primary[1]


def token_memory():
    cells = FTS194COUNT.cells[:6] + ("alias", "fold")
    samples = {}

    def inspect(arm, binary, env):
        settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1", FTS194_MEMORY="1")
        for cell in cells:
            result = subprocess.run(
                [binary, "-test.v", "-test.cpu=1", f"-test.run=^TestTokenMemory$/^{cell}$"],
                cwd=binary.parent, env=settings, text=True, stdout=subprocess.PIPE)
            if result.returncode:
                raise RuntimeError(result.stdout)
            samples[arm, cell] = token_memory_sample(result.stdout, cell)
            print(arm, cell, "allocated/held", *samples[arm, cell], flush=True)

    paired_binaries(FTS194COUNT, counted_compaction_overlay, parity_only=True, inspect_binary=inspect)
    failed = [cell for cell in cells if not token_memory_fits(
        samples["primary", cell], samples[FTS194COUNT.candidate, cell])]
    if failed:
        raise RuntimeError(f"token memory increase: {failed}")
    return True


def compaction_run(mode, *, counted):
    if counted and mode == "memory":
        return token_memory()
    if mode in ("paired", "paired-002") and not counted:
        raise RuntimeError("append compaction superseded by counted writes in CP4410")
    if mode == "paired":
        raise RuntimeError("counted compaction schedule 001 closed by CP4418")
    if mode == "paired-002":
        spec = replace(FTS194COUNT, quiet_core=True, core_intervals=12,
                       duration="fixed", wait_after_build=True, core_windows=3,
                       iterations=(4194304, 1048576, 32768, 16384, 1048576, 4194304, 1024, 4096),
                       receipt=Path("recovery-artifacts/fts194count-002/controls.jsonl"))
        return paired_binaries(spec, counted_compaction_overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown compaction mode")
    spec, overlay = (FTS194COUNT, counted_compaction_overlay) if counted else (FTS194, token_compaction_overlay)
    return paired_binaries(spec, overlay, True, mode == "race")


def contains_overlay(tmp):
    source = Path("hat/hatSql/text.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts135_contains_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "b2d11704507dad1931047fd3689f1b778d9a62ea643bc65a50b9d0e4ede290e6"
            or hashlib.sha256(fixture).hexdigest() != "4bf0fb4fcd51d132377f3731d3066dbb472fd9cd4dd0ec8ada54d511b04465fd"):
        raise RuntimeError("review CONTAINS inputs against CP4320")
    text = raw.decode()
    marker = "\tvalueTokens := make(map[string]struct{})"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected CONTAINS membership scan")
    guard = '''	// TextTokens gives us a fresh slice of distinct terms. Order does
	// not matter after normalization, so remove matches by swapping.
	if len(queryTokens) >= 2 && len(queryTokens) <= 8 {
		for word := range strings.FieldsFuncSeq(strings.ToLower(value), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		}) {
			for i, term := range queryTokens {
				if word == term {
					last := len(queryTokens) - 1
					if last == 0 {
						return true
					}
					queryTokens[i] = queryTokens[last]
					queryTokens = queryTokens[:last]
					break
				}
			}
		}
		return false
	}
'''
    return write_position_overlay(tmp, source, text.replace(marker, guard + marker))


def suffix_regex_overlay(tmp):
    source = Path("hat/hatSql/regex.go").resolve()
    raw = source.read_bytes()
    runner = source.with_name("fts134_literal_test.go").read_bytes()
    fixture = source.with_name("fts146_suffix_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "baaa6d66a0e67a6b18e272b18ea2ad86b8495da5c98d7fb694c9bc60c69f093a"
            or hashlib.sha256(runner).hexdigest() != "1c3bf877dee9b9caa11e975582761277c0ce9f45d013e33bce55249f3e5c0349"
            or hashlib.sha256(fixture).hexdigest() != "6d0096384fa6ca685b2bf5d8cae65f278824293251062e02ba91be8003f9b302"):
        raise RuntimeError("review suffix inputs against CP4331")
    text = raw.decode().replace("import (", 'import (\n\t"strings"', 1)
    marker = "compiled.MatchString(text)"
    if text.count(marker) != 2:
        raise RuntimeError("unexpected suffix call sites")
    text = text.replace(marker, "matchSQLSuffix(compiled, pattern, text)")
    text += r'''
func matchSQLSuffix(compiled *regexp.Regexp, pattern, text string) bool {
	if len(pattern) > 1 && pattern[len(pattern)-1] == '$' {
		literal := pattern[:len(pattern)-1]
		// Go regexp treats invalid input bytes as the replacement character.
		if !strings.ContainsAny(literal, `\.+*?()|[]{}^$`) && !strings.ContainsRune(literal, '�') {
			return strings.HasSuffix(text, literal)
		}
	}
	return compiled.MatchString(text)
}
'''
    return write_position_overlay(tmp, source, text)


def literal_regex_overlay(tmp):
    source = Path("hat/hatSql/regex.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts134_literal_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "baaa6d66a0e67a6b18e272b18ea2ad86b8495da5c98d7fb694c9bc60c69f093a"
            or hashlib.sha256(fixture).hexdigest() != "1c3bf877dee9b9caa11e975582761277c0ce9f45d013e33bce55249f3e5c0349"):
        raise RuntimeError("review literal matching inputs against CP4315")
    text = raw.decode().replace("import (", 'import (\n\t"strings"', 1)
    marker = "compiled.MatchString(text)"
    if text.count(marker) != 2:
        raise RuntimeError("unexpected regex call sites")
    text = text.replace(marker, "matchSQLLiteral(compiled, pattern, text)")
    text += '''
func matchSQLLiteral(compiled *regexp.Regexp, pattern, text string) bool {
	// Anchored one-pass programs can also report a complete prefix.
	if prefix, complete := compiled.LiteralPrefix(); complete && prefix == pattern {
		return strings.Contains(text, prefix)
	}
	return compiled.MatchString(text)
}
'''
    return write_position_overlay(tmp, source, text)


def capture_overlay(tmp):
    source = Path("hat/hatSql/regex.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts133_capture_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "baaa6d66a0e67a6b18e272b18ea2ad86b8495da5c98d7fb694c9bc60c69f093a"
            or hashlib.sha256(fixture).hexdigest() != "806497baf763a8458fc5747b3863050b6593a0733049ec0e6445599a4c362636"):
        raise RuntimeError("review capture inputs against CP4314")
    text = raw.decode().replace("import (", 'import (\n\t"strings"', 1)
    marker = "\tmatch := compiled.FindStringSubmatch(text)"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected capture extraction")
    # Avoid padding compiled-out captures in counted repetitions.
    guard = '''	if compiled.NumSubexp() >= 2 && capture == 0 {
		loc := compiled.FindStringIndex(text)
		if loc == nil {
			return nil
		}
		return text[loc[0]:loc[1]]
	}
	if compiled.NumSubexp() >= 2 && capture > 0 && !strings.Contains(pattern, "{") {
		loc := compiled.FindStringSubmatchIndex(text)
		if loc == nil {
			return nil
		}
		if capture >= len(loc)/2 {
			return sqlEvalError{err: fmt.Errorf("REGEXP_EXTRACT capture group %d is unavailable", capture), token: expr.token}
		}
		start := loc[2*capture]
		if start < 0 {
			return ""
		}
		return text[start:loc[2*capture+1]]
	}
'''
    return write_position_overlay(tmp, source, text.replace(marker, guard + marker))


def like_inputs():
    source = Path("hat/hatSql/query.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts129_anchors_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "d5978fab3103d60994b0ed251a182152c5d03cd8db3b532c1dab343fc576c754"
            or hashlib.sha256(fixture).hexdigest() != "03b1a8e54738387de09c56f810afc2b4ac423bc030778a497bdc98e07232b974"):
        raise RuntimeError("review LIKE inputs against CP4312")
    text = raw.decode()
    start = text.index("func sqlLikeParts(")
    end = text.index("func sqlLikePrefix(", start)
    method = text[start:end]
    marker = "\tposition := 0\n"
    if method.count(marker) != 1:
        raise RuntimeError("unexpected LIKE scan")
    return source, text, start, end, method, marker


def interior_overlay(tmp):
    source, text, start, end, method, marker = like_inputs()
    fixture = source.with_name("fts153_interior_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "78db410836286e3e4b0b2a575252a8d4378efbf50e601d41ea83498c777526a0":
        raise RuntimeError("review changed multi-percent LIKE workload")
    # The last literal must fit after all earlier matches. Its rightmost
    # occurrence leaves the largest possible gap for the interior literals.
    bound = """\tif last := len(parts) - 1; last >= 2 && parts[last] != "" {
		position = len(parts[0])
		end := len(value) - len(parts[last])
		if position > end {
			return false
		}
		value = value[:end]
		parts = parts[1:last]
	}
"""
    return write_position_overlay(tmp, source, text[:start] + method.replace(marker, marker + bound) + text[end:])


def anchor_overlay(tmp):
    source, text, start, end, method, marker = like_inputs()
    # The prefix and suffix have already matched. A single percent
    # permits any gap, including an empty gap, but never overlapping bytes.
    guard = "\tif len(parts) == 2 {\n\t\treturn len(value) >= len(parts[0])+len(parts[1])\n\t}\n"
    return write_position_overlay(tmp, source, text[:start] + method.replace(marker, guard + marker) + text[end:])


def sql_phrase_inputs():
    source = Path("hat/hatSql/text_phrase.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts128_ordinals_test.go").read_bytes()
    runner = source.with_name("fts127_stream_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "42b3071d12dc39878e765e1293e84d8f6701c77bc40cfd378cb1387fcb8d8d6d"
            or hashlib.sha256(fixture).hexdigest() != "75f4af1e2afcc0295519380d22a196ebf6f0ff10b60606cafdf8e6d155a815bd"
            or hashlib.sha256(runner).hexdigest() != "645a9d22a4616c493eae57e2cd89ffafc07d687e2e27a80c1793a9e1ab4d700a"):
        raise RuntimeError("review SQL ordinal inputs against CP4309")
    return source, raw.decode()


def width_inputs():
    source, text = sql_phrase_inputs()
    fixture = source.with_name("fts195_width_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "d9bf1ee2ee933c1d2326ed2941984cf45cdca6329406349e0558b9f4dd767eef":
        raise RuntimeError("review minimum phrase width workloads")
    return source, text


def remaining_width_overlay(tmp):
    source, text = width_inputs()
    # Each later start has even fewer positions. Do not truncate the successor scan.
    loop = "for start, valueToken := range valueTokens {"
    if text.count(loop) != 1:
        raise RuntimeError("unexpected phrase start loop")
    guard = "\n\t\tif len(valueTokens)-start < len(queryTokens) {\n\t\t\treturn false\n\t\t}"
    return write_position_overlay(tmp, source, text.replace(loop, loop + guard))


def minimum_width_overlay(tmp):
    source, text = width_inputs()
    # Each successive query token consumes at least one more position.
    # Bound only the starting positions. A match can still use the full tail.
    text = text.replace("len(valueTokens) == 0 || len(queryTokens) == 0",
                        "len(queryTokens) == 0 || len(queryTokens) > len(valueTokens)")
    text = text.replace("for start, valueToken := range valueTokens {",
                        "starts := len(valueTokens) - len(queryTokens) + 1\n"
                        "\tfor start, valueToken := range valueTokens[:starts] {")
    return write_position_overlay(tmp, source, text)


def width_run(mode, *, remaining):
    if mode in ("paired", "paired-002") and not remaining:
        raise RuntimeError("sliced starts superseded by remaining width in CP4411")
    if mode == "paired":
        raise RuntimeError("remaining width schedule 001 closed by CP4420")
    if mode == "paired-002":
        return fixed_projections(FTS195LEFT, "fts195left", 256, remaining_width_overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown width mode")
    spec, overlay = (FTS195LEFT, remaining_width_overlay) if remaining else (FTS195, minimum_width_overlay)
    return paired_binaries(spec, overlay, True, mode == "race")


def phrase_overlay(tmp):
    source, text = sql_phrase_inputs()
    fixture = source.with_name("fts143_phrase_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "d6abd84a3f51d15d49b0160940a66fb1184ba150d7639db2178e5e06e9ff10a3":
        raise RuntimeError("review SQL phrase inputs against CP4325")
    marker = "\tvalueTokens := TextTokenPositions(value)\n\tqueryTokens := TextTokenPositions(query)"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected SQL phrase scan")
    guard = '''	queryTokens := TextTokenPositions(query)
	if maxGap == 0 && len(queryTokens) >= 3 && len(queryTokens) <= 32 {
		// Longest proper prefix that also ends at each query position.
		var prefix [32]int
		for i, j := 1, 0; i < len(queryTokens); i++ {
			for j > 0 && queryTokens[i].Token != queryTokens[j].Token {
				j = prefix[j-1]
			}
			if queryTokens[i].Token == queryTokens[j].Token {
				j++
			}
			prefix[i] = j
		}
		matched := 0
		for word := range strings.FieldsFuncSeq(strings.ToLower(value), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		}) {
			for matched > 0 && word != queryTokens[matched].Token {
				matched = prefix[matched-1]
			}
			if word == queryTokens[matched].Token {
				matched++
				if matched == len(queryTokens) {
					return true
				}
			}
		}
		return false
	}
	valueTokens := TextTokenPositions(value)'''
    return write_position_overlay(tmp, source, text.replace(marker, guard))


def ordinal_overlay(tmp):
    source, text = sql_phrase_inputs()
    # Share the exact normalized split with the exported position API.
    start = text.index("strings.FieldsFunc(")
    end = text.index("\n\tif len(parts)", start)
    helper = "\nfunc sqlPhraseParts(value string) []string {\n\treturn " + text[start:end] + "\n}\n"
    text = text[:start] + "sqlPhraseParts(value)" + text[end:] + helper
    for old, new in (
        ("valueTokens := TextTokenPositions(value)", "valueTokens := sqlPhraseParts(value)"),
        ("queryTokens := TextTokenPositions(query)", "queryTokens := sqlPhraseParts(query)"),
        ("valueToken.Token != queryTokens[0].Token", "valueToken != queryTokens[0]"),
        ("lastPosition := valueToken.Position", "lastPosition := start"),
        ("positionGap := valueTokens[valueIndex].Position", "positionGap := valueIndex"),
        ("valueTokens[valueIndex].Token == queryTokens[queryIndex].Token",
         "valueTokens[valueIndex] == queryTokens[queryIndex]"),
        ("lastPosition = valueTokens[valueIndex].Position", "lastPosition = valueIndex"),
    ):
        if text.count(old) != 1:
            raise RuntimeError("unexpected SQL phrase position path")
        text = text.replace(old, new)
    return write_position_overlay(tmp, source, text)


def stream_pair_overlay(tmp):
    source = Path("hat/hatSql/text_phrase.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts127_stream_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "42b3071d12dc39878e765e1293e84d8f6701c77bc40cfd378cb1387fcb8d8d6d"
            or hashlib.sha256(fixture).hexdigest() != "645a9d22a4616c493eae57e2cd89ffafc07d687e2e27a80c1793a9e1ab4d700a"):
        raise RuntimeError("review SQL token stream against CP4308")
    text = raw.decode()
    old = "valueTokens := TextTokenPositions(value)\n\tqueryTokens := TextTokenPositions(query)"
    if text.count(old) != 1:
        raise RuntimeError("unexpected SQL proximity path")
    new = """queryTokens := TextTokenPositions(query)
    if len(queryTokens) == 2 {
        // Check the second token before refreshing the first so repeated
        // query terms require two distinct positions.
        last, position := -1, 0
        for token := range strings.FieldsFuncSeq(strings.ToLower(value), func(r rune) bool {
            return !unicode.IsLetter(r) && !unicode.IsNumber(r)
        }) {
            if last >= 0 && position-last-1 <= maxGap && token == queryTokens[1].Token {
                return true
            }
            if token == queryTokens[0].Token {
                last = position
            }
            position++
        }
        return false
    }
    valueTokens := TextTokenPositions(value)"""
    return write_position_overlay(tmp, source, text.replace(old, new))


def position_inputs():
    source = Path("hat/hatSchema/text_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts122_positions_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "f52d4553e278d613546cafea58c087fdc5e76280c65cad9101313b31894a8f2e"
            or hashlib.sha256(fixture).hexdigest() != "43333afce45ddc2863fd353ba94380ad73e52fd534e3e9a95f3d8e30b96a2959"):
        raise RuntimeError("review positional inputs against CP4305")
    return source, raw.decode()


def repeat_overlay(tmp):
    source, text = position_inputs()
    fixture = source.with_name("fts142_repeat_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "ea289988b5e4687f5c8bed0f03f273482b5e1cbad889125e72a788101613e404":
        raise RuntimeError("review repeated-term inputs against CP4324")
    marker = "\tvar candidates []materializedTextPosting"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected posting selection")
    guard = '''	if len(queryPositions) > 1 {
		term := queryPositions[0].Token
		repeated := true
		for _, p := range queryPositions[1:] {
			if p.Token != term {
				repeated = false
				break
			}
		}
		if repeated {
			postings, ok := index.postings[term]
			if !ok {
				return nil
			}
			rows := make([]int, 0, len(postings))
			for _, posting := range postings {
				positions := posting.positions
				if len(positions) < len(queryPositions) {
					continue
				}
				// The greedy successor is the next occurrence of this term.
				run := 1
				for i := 1; i < len(positions); i++ {
					if positions[i]-positions[i-1]-1 > maxGap {
						run = 1
						continue
					}
					run++
					if run == len(queryPositions) {
						rows = append(rows, posting.row)
						break
					}
				}
			}
			return rows
		}
	}
'''
    return write_position_overlay(tmp, source, text.replace(marker, guard + marker))


def alignment_overlay(tmp):
    source, text = position_inputs()
    fixture = source.with_name("fts123_alignment_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "aebcd861d97bb12bd82fc347360434f6c74a3ed3396b2430b454d9192262de76":
        raise RuntimeError("review alignment fixture against CP4306")
    # After matching i consecutive positions, the next term at p
    # cannot align with a start below p-i. Never skip for positive gaps.
    loop = "for _, start := range positions[0] {"
    miss = "if next >= len(nextPositions) || nextPositions[next]-last-1 > maxGap {"
    if text.count(loop) != 1 or text.count(miss) != 1:
        raise RuntimeError("unexpected position loop")
    text = text.replace(loop, "starts := positions[0]\n\tfor len(starts) != 0 {\n"
                        "\t\tstart := starts[0]\n\t\tstarts = starts[1:]")
    text = text.replace(miss, miss + "\n\t\t\t\tif maxGap == 0 && next < len(nextPositions) && len(starts) > 0 {\n"
                        "\t\t\t\t\ttarget := nextPositions[next] - queryIndex\n"
                        "\t\t\t\t\tif starts[0] < target {\n"
                        "\t\t\t\t\t\tstarts = starts[sort.SearchInts(starts, target):]\n"
                        "\t\t\t\t\t}\n\t\t\t\t}")
    return write_position_overlay(tmp, source, text)


def position_overlay(tmp):
    source, text = position_inputs()
    # Later starts cannot lower any preceding greedy successor. A gap
    # miss alone is recoverable, so keep trying starts in that case.
    old = "if next >= len(nextPositions) || nextPositions[next]-last-1 > maxGap {"
    new = ("if next >= len(nextPositions) {\n\t\t\t\treturn false\n\t\t\t}\n"
           "\t\t\tif nextPositions[next]-last-1 > maxGap {")
    if text.count(old) != 1:
        raise RuntimeError("unexpected position check")
    return write_position_overlay(tmp, source, text.replace(old, new))


def write_position_overlay(tmp, source, text):
    modified = Path(tmp) / source.name
    modified.write_text(text)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def posting_union_inputs():
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    bitmap = source.with_name("roaring.go").read_bytes()
    fixture = source.with_name("fts147_window_test.go").read_bytes()
    capacity = source.with_name("fts147_capacity_test.go").read_bytes()
    if hashlib.sha256(capacity).hexdigest() != "e2702626b0bb0220ac8b10c6e9b5c4ff1b96ae00a31d262173c27a5471a6ab91":
        raise RuntimeError("review MatchAny capacity cases")
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(bitmap).hexdigest() != "c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112"
            or hashlib.sha256(fixture).hexdigest() != "81125a1b58a056a85b890e7b45358d654b24948d7a2d8160afa2d952595f770a"):
        raise RuntimeError("review MatchAny inputs against CP4333")
    marker = "\tunion := NewRoaringBitmap()"
    if raw.decode().count(marker) != 1:
        raise RuntimeError("unexpected MatchAny union")
    return source, raw, marker


def covering_inputs():
    source, raw, marker = posting_union_inputs()
    wide = source.with_name("fts207_wide_test.go").read_bytes()
    if hashlib.sha256(wide).hexdigest() != "105013d2827e3d938f41dff45cdf5c2baf4ce715ab6e99a748450df8acf30d28":
        raise RuntimeError("review wide MatchAny coverage")
    fixture = source.with_name("fts207_coverage_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "c7f44330ed4e9f939544f03bdf5a6ccdf1af6a8453c16d9a4037a907601facf9":
        raise RuntimeError("review MatchAny coverage transitions")
    return source, raw, marker


def fused_cover_overlay(tmp):
    source, raw, marker = covering_inputs()
    text = raw.decode()
    start = text.index("\ttermIDs := index.lookupTermIDsLocked(tokens)", text.index("func (index *TokenPostingsIndex) MatchAnyInto("))
    end = text.index(marker, start)
    lookup = '''	termIDs := make([]uint32, 0, len(tokens))
	for _, token := range tokens {
		termID, ok := index.termIDs[token]
		if !ok {
			continue
		}
		if index.termRefRows[termID] == uint64(len(index.rows)) {
			return appendTokenPostingRows(dst, index.postings[termID])
		}
		termIDs = append(termIDs, termID)
	}
	if len(termIDs) == 0 {
		return dst
	}
	if len(termIDs) == 1 {
		return appendTokenPostingRows(dst, index.postings[termIDs[0]])
	}
'''
    return write_position_overlay(tmp, source, text[:start] + lookup + text[end:])


def covering_posting_overlay(tmp):
    source, raw, marker = covering_inputs()
    guard = '''	for _, termID := range termIDs {
		if index.termRefRows[termID] == uint64(len(index.rows)) {
			return appendTokenPostingRows(dst, index.postings[termID])
		}
	}
'''
    return write_position_overlay(tmp, source, raw.decode().replace(marker, guard + marker))


def posting_window_overlay(tmp):
    source, raw, marker = posting_union_inputs()
    guard = '''	if len(termIDs) >= 3 && len(termIDs) <= 8 {
		if rows, ok := index.appendDenseWindowLocked(dst, termIDs); ok {
			return rows
		}
	}
'''
    text = raw.decode().replace(marker, guard + marker)
    text += '''
func (index *TokenPostingsIndex) appendDenseWindowLocked(dst []uint32, ids []uint32) ([]uint32, bool) {
	var postings [8]*[roaringBitmapBitmapWords]uint64
	var key uint16
	for i, id := range ids {
		cs := index.postings[id].containers
		if len(cs) != 1 || cs[0].bits == nil || (i != 0 && cs[0].key != key) {
			return dst, false
		}
		key, postings[i] = cs[0].key, cs[0].bits
	}
	window := func(i int) uint64 {
		word := postings[0][i]
		for _, p := range postings[1:len(ids)] {
			word |= p[i]
		}
		return word
	}
	var count uint64
	for i := range roaringBitmapBitmapWords {
		count += uint64(bits.OnesCount64(window(i)))
	}
	dst = growTokenPostingRows(dst, count)
	for i := range roaringBitmapBitmapWords {
		base := uint32(key)<<16 | uint32(i)<<6
		for word := window(i); word != 0; word &= word - 1 {
			dst = append(dst, base|uint32(bits.TrailingZeros64(word)))
		}
	}
	return dst, true
}
'''
    return write_position_overlay(tmp, source, text)


def required_posting_source():
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts208_required_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "b1909ec6e81b39711ce7864c267f67445545ecfb907acfdfc216d911ec3d7886"):
        raise RuntimeError("review universal required posting inputs")
    return source, raw


def required_ids_overlay(tmp):
    source, raw = required_posting_source()
    return write_position_overlay(tmp, source, posting_refs(source, raw.decode()))


def posting_refs(source, text):
    fixture = source.with_name("fts002_ids_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "22373a37873803539081061827f973fb26e485c9e9d1bc491279f391f9d876d5":
        raise RuntimeError("review private posting ID cases")
    # MatchAllInto holds the read lock until the synchronous visit finishes.
    text = text.replace("others := make([]RoaringBitmap", "others := make([]*RoaringBitmap", 1)
    text = text.replace("others = append(others, index.postings[termID])",
                        "others = append(others, &index.postings[termID])", 1)
    return text


def pruned_refs_overlay(tmp):
    source, raw = required_posting_source()
    return write_position_overlay(tmp, source, posting_refs(source, prune_required(raw.decode())))


def universal_required_overlay(tmp):
    source, raw = required_posting_source()
    return write_position_overlay(tmp, source, prune_required(raw.decode()))


def prune_required(text):
    start = text.index("\tcandidateIndex := 0")
    end = text.index("\tdst = growTokenPostingRows", start)
    selection = '''	candidateIndex := 0
	partial := 0
	for termIndex, termID := range termIDs {
		count := index.termRefRows[termID]
		if count < index.termRefRows[termIDs[candidateIndex]] {
			candidateIndex = termIndex
		}
		if count != uint64(len(index.rows)) {
			partial++
		}
	}
	candidate := index.postings[termIDs[candidateIndex]]
	// A partial seed consumes one slot. An all-universal query needs none.
	others := make([]RoaringBitmap, 0, max(0, partial-1))
	for termIndex, termID := range termIDs {
		if termIndex != candidateIndex && index.termRefRows[termID] != uint64(len(index.rows)) {
			others = append(others, index.postings[termID])
		}
	}
'''
    return text[:start] + selection + text[end:]


def required_posting_overlay(tmp):
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts114_required_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "d040e69d332322b45fbd81cbeb0d23b5634ce9b0c5a4ea994fa0b10835533c34"):
        raise RuntimeError("review required posting inputs against CP4290")
    lookup = ("\ttermIDs := index.lookupTermIDsLocked(tokens)\n"
              "\tif len(termIDs) != len(tokens) {\n\t\treturn dst\n\t}")
    if raw.decode().count(lookup) != 1:
        raise RuntimeError("missing unique MatchAllInto lookup")
    # MatchAnyInto still skips absent terms. MatchAllInto requires every term.
    required = ("\tfirst, ok := index.termIDs[tokens[0]]\n"
                "\tif !ok {\n\t\treturn dst\n\t}\n"
                "\ttermIDs := make([]uint32, len(tokens))\n"
                "\ttermIDs[0] = first\n"
                "\tfor i, token := range tokens[1:] {\n"
                "\t\tid, ok := index.termIDs[token]\n"
                "\t\tif !ok {\n\t\t\treturn dst\n\t\t}\n"
                "\t\ttermIDs[i+1] = id\n\t}")
    modified = Path(tmp) / source.name
    modified.write_text(raw.decode().replace(lookup, required))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def packing_source():
    source = Path("hat/hatCodec/bitpacked_numeric.go").resolve()
    inputs = {
        source: "317e2c8daa6815cfba5205bce4031b300b0a4a130d8f86f37640b5579b5ec57c",
        source.with_name("default_value_suppression.go"): "ced9d1108aa1dd469e047ebbf0ba09cb30dac844146cd667cea456eb7b214713",
        source.with_name("default_value_suppression_benchmark_test.go"): "0cbd0c523626f90167e208a67aaaf4ed864b7715ccf245262091cf1078045c57",
        source.with_name("rpd204_packing_test.go"): "279cca359b12abc399b528b3e5bf44dbce6c336acb3267a23645c5304ba2f825",
    }
    for path, expected in inputs.items():
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"review CP4467 packing input {path.name}")
    return source


def compact_width_source():
    source = packing_source().with_name("default_value_suppression.go")
    fixture = source.with_name("rpd203_width_test.go")
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != "6e24f2f09fd861af5998f384dd292e1725a89737ab493baed72bfcb4671dea0d":
        raise ValueError("review CP4469 width fixture")
    return source


def compact_plan_overlay(tmp):
    source = compact_width_source()
    fixture = source.with_name("rpd197_plan_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "f3f1fe7bdf0435b3ddbecbe91660974a1fac53be76e2a7b9cd11ad2eae30826d":
        raise ValueError("review compact plan boundaries")
    text = source.read_text()
    start = text.index("\n", text.index("func SelectCompactUint64Encoding("))
    choose = text.index("\trawBytes, rawOK :=", start)
    last = text.index("\t\tbestEncoding = CompactUint64EncodingDefaultSuppressed", choose)
    end = text.index("\n}", last)
    # Empty raw blocks have a one-byte count. The encoder rejects oversize
    # inputs before selection, while the public selector returns raw.
    plan = """
	choice, _ := compactUint64Plan(values)
	return choice
}

func compactUint64Plan(values []uint64) (CompactUint64Encoding, int) {
	if len(values) == 0 || uint64(len(values)) > maxCompactUint64Values {
		size, _ := compactUint64RawPayloadSize(len(values))
		return CompactUint64EncodingRaw, size
	}
""" + text[choose:last] + """		return CompactUint64EncodingDefaultSuppressed, suppressedBytes
	}
	return bestEncoding, bestBytes"""
    encode = text.index("\tchoice := SelectCompactUint64Encoding(values)", end)
    bound = text.index("\tif payloadSize >", encode)
    call = "\tchoice, payloadSize := compactUint64Plan(values)\n"
    return write_position_overlay(tmp, source, text[:start] + plan + text[end:encode] + call + text[bound:])


def width_count_overlay(tmp):
    source = compact_width_source()
    fixture = source.with_name("fts167_width_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "43d6fbf0b143dd5a9b815b77af29a1a500676079cf06451fa96d7410b940b3de":
        raise ValueError("review width and count cases")
    text = source.read_text()
    start = text.index("\trawBytes, rawOK :=")
    end = text.index("\n}", start)
    if "maxCompactUint64Values  = uint64(1 << 27)" not in text:
        raise ValueError("review compact size bounds")
    scan = """	maximum := uint64(0)
	zeros := 0
	for _, value := range values {
		if value > maximum {
			maximum = value
		}
		if value == 0 {
			zeros++
		}
	}
	// All formats share the count prefix. The checked count is at most
	// 2^27, so even a full-width payload plus its width fits in int32.
	count := uint64(len(values))
	bestBytes := count * 8
	bestEncoding := CompactUint64EncodingRaw
	packedBytes := 1 + (count*uint64(bits.Len64(maximum))+7)/8
	if packedBytes < bestBytes {
		bestBytes = packedBytes
		bestEncoding = CompactUint64EncodingBitPacked
	}
	if zeros >= minCompactDefaultValues {
		size, ok := compactUint64DefaultPayloadSize(values)
		prefix := (bits.Len64(count) + 6) / 7
		if ok && uint64(size-prefix) < bestBytes {
			return CompactUint64EncodingDefaultSuppressed
		}
	}
	return bestEncoding"""
    return write_position_overlay(tmp, source, text[:start] + scan + text[end:])


def check_suppression_cases(source):
    fixture = source.with_name("fts207_bound_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "216fbf1f58c1b8735686e7ea3f5ce14bd7037d553e85b5f2abc749f5519eafbe":
        raise ValueError("review compact bound workloads and allocation checks")


def suppressed_floor_overlay(tmp):
    source = compact_width_source()
    check_suppression_cases(source)
    fixture = source.with_name("fts207_floor_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "5c7835877c699e2f12d0897706153bc792612c123375348119e71c86f846b0a2":
        raise ValueError("review HCS1 floor cases")
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "ced9d1108aa1dd469e047ebbf0ba09cb30dac844146cd667cea456eb7b214713":
        raise ValueError("review HCS1 size helper and selector")
    text = raw.decode()
    start = text.index("\trawBytes, rawOK :=")
    end = text.index("\n}", start)
    # The checked nonempty count guarantees both sizes fit even on 32-bit hosts.
    text = text[:start] + """	bestBytes, _ := compactUint64RawPayloadSize(len(values))
	bestEncoding := CompactUint64EncodingRaw
	if packed, _ := compactUint64BitPackedPayloadSize(values); packed < bestBytes {
		bestBytes = packed
		bestEncoding = CompactUint64EncodingBitPacked
	}
	if _, smaller := compactUint64DefaultBelow(values, bestBytes); smaller {
		return CompactUint64EncodingDefaultSuppressed
	}
	return bestEncoding""" + text[end:]
    signature = "func compactUint64DefaultPayloadSize(values []uint64) (int, bool) {"
    text = text.replace(signature, signature + """
	return compactUint64DefaultBelow(values, int(^uint(0)>>1))
}

// MaxInt requests the exact encoder size. For a smaller selector
// limit only the boolean is used and the size may be an upper bound.
func compactUint64DefaultBelow(values []uint64, limit int) (int, bool) {""")
    scan = "\tdefaultCount := 0\n\tfor _, value := range values {"
    if text.count(scan) != 1:
        raise ValueError("review suppression zero count")
    text = text.replace(scan, "\tvar union uint64\n" + scan + "\n\t\tunion |= value")
    marker = "total += uint64((len(values) + 7) / 8)"
    text = text.replace(marker, marker + """
	// At most 2^27 values. Even 64-bit packing fits a signed 32-bit int.
	// A tie cannot beat the existing raw or packed choice.
	nonzero := len(values) - defaultCount
	// At least one value contains the highest bit of the union.
	// Charge its extra bytes once. An all-zero block has no such value.
	perValue := (bits.Len64(union) + 6) / 7
	if int(total)+nonzero+max(0, perValue-1) >= limit {
		return 0, false
	}
	// The maximum varint length is exact for all nonzeros below 128.
	// Even ten bytes per value plus bitmap and count fit in int32.
	upper := int(total) + perValue*nonzero
	if perValue <= 1 || (limit != int(^uint(0)>>1) && upper < limit) {
		return upper, true
	}""")
    start = text.index("func compactUint64DefaultBelow(")
    end = text.index("\n}", start)
    body = text[start:end].replace("return int(total), true", "return int(total), int(total) < limit")
    return write_position_overlay(tmp, source, text[:start] + body + text[end:])


def suppressed_bound_overlay(tmp):
    source = compact_width_source()
    check_suppression_cases(source)
    text = source.read_text()
    marker = "\tsuppressedBytes, suppressedOK := compactUint64DefaultPayloadSize(values)"
    if text.count(marker) != 1:
        raise ValueError("review compact selector")
    guard = """	// Nonempty packed blocks pay one width byte. An all-zero block
	// needs no payload, otherwise suppression needs at least one varint.
	prefix := (bits.Len(uint(len(values))) + 6) / 7
	if packedOK && packedBytes <= prefix+1+(len(values)+7)/8 {
		return CompactUint64EncodingBitPacked
	}
"""
    return write_position_overlay(tmp, source, text.replace(marker, guard + marker))


def suppressed_count_overlay(tmp):
    source = compact_width_source()
    fixture = source.with_name("fts207_count_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "1c5cb2c1d86393e49c9971cf01e91d3de229a29d09607b306d848b352f85c0ce":
        raise ValueError("review suppression threshold cases")
    text = source.read_text()
    marker = "defaultCount++"
    end = text.index(marker, text.index("func compactUint64DefaultPayloadSize(")) + len(marker)
    stop = "\n\t\t\tif defaultCount == minCompactDefaultValues {\n\t\t\t\tbreak\n\t\t\t}"
    return write_position_overlay(tmp, source, text[:end] + stop + text[end:])


def suppressed_size_overlay(tmp):
    source = compact_width_source()
    fixture = source.with_name("rpd147_size_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "edc28b1fe5f2c0e02f79eae4107245448cfb15dc495c7aeed4869142d9f2e202":
        raise ValueError("review suppressed size boundaries")
    text = source.read_text()
    marker = "valueBytes := binary.PutUvarint(scratch[:], value)"
    if text.count(marker) != 1:
        raise ValueError("unexpected suppressed size loop")
    # Zeroes have no varint in the suppressed payload and are skipped above.
    return write_position_overlay(tmp, source, text.replace(marker, "valueBytes := (bits.Len64(value) + 6) / 7"))


def compact_width_overlay(tmp):
    source = compact_width_source()
    text = source.read_text()
    start = text.index("\n", text.index("func compactUint64BitWidth("))
    end = text.index("\n}", start)
    # The highest set bit in the union is the highest set bit in the maximum.
    body = """
	var union uint64
	for _, value := range values {
		union |= value
	}
	return bits.Len64(union)"""
    return write_position_overlay(tmp, source, text[:start] + body + text[end:])


def decoder_source():
    source = packing_source()
    fixture = source.with_name("rpd205_decode_test.go")
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != "d4938b2f0622b2de082bdf23c24f3ae561fcf6644c9cca1bf32330e7dbdc69ff":
        raise ValueError("review CP4677 decoder fixture")
    return source


def zero_width_overlay(tmp, *, anchor, result):
    source = decoder_source()
    fixture = source.with_name("fts204_zero_test.go")
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != "2493ba6a5b725d7d550243e44e06e5c419ec43b7143f047e45bf2eaf576c3691":
        raise ValueError("review CP4478 zero-width fixture")
    text = source.read_text()
    if text.count(anchor) != 1:
        raise ValueError("unexpected zero-width insertion point")
    guard = "\n\tif width == 0 {\n\t\treturn " + result + ", nil\n\t}"
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + guard))


ZERO_WIDTH = {
    "fts204": (FTS204, partial(zero_width_overlay, anchor="values := make([]uint64, int(count))", result="values")),
    "rpd206": (RPD206, partial(zero_width_overlay, anchor="encoded[countBytes] = byte(width)", result="encoded")),
}


def suppressed_source():
    source = decoder_source().with_name("default_value_suppression.go")
    fixture = source.with_name("fts209_suppressed_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "d156283f5d205fa93e69769190b1af696dbf9e0a1df5a57d8b091bb6293fc745":
        raise ValueError("review suppressed decoder cases")
    return source


def terminal_overlay(tmp):
    source = suppressed_source()
    fixture = source.with_name("rpd147_terminal_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "9ee71c412c34cbf7d8c2d12bc4db50bbc06bc6060f8ee9bb9817abcae69212f6":
        raise ValueError("review CP4558 terminal cases")
    text = source.read_text()
    scratch = "\tvar scratch [binary.MaxVarintLen64]byte\n"
    start = text.index(scratch, text.index("func decodeCompactUint64DefaultSuppressed("))
    check = "value == 0 || binary.PutUvarint(scratch[:], value) != width"
    # After Uvarint succeeds, a zero final group is either zero or overlong.
    tail = text[start + len(scratch):]
    if tail.count(check) != 1:
        raise ValueError("review suppressed value validation")
    return write_position_overlay(tmp, source, text[:start] + tail.replace(check, "value>>uint(7*(width-1)) == 0"))


def suppressed_overlay(tmp):
    source = suppressed_source()
    text = source.read_text()
    start = text.index("\tfor index := uint64(0);", text.index("func decodeCompactUint64DefaultSuppressed("))
    body = text.index("\t\tvalue, width := binary.Uvarint", start)
    end = text.index("\n\t}\n", body)
    # Preserve the exact varint validation and the trailing-byte check.
    loop = """	for index := uint64(0); index < count; index++ {
		mask := payload[bitmapOffset+int(index/8)] >> uint(index&7)
		if mask == 0 {
			index |= 7
			continue
		}
		index += uint64(bits.TrailingZeros8(mask))
"""
    loop += text[body:end]
    return write_position_overlay(tmp, source, text[:start] + loop + text[end:])


def wide_decode_overlay(tmp):
    source = decoder_source()
    check_residual_cases(source)
    for name, digest in (
        ("rpd208_wide_test.go", "4f428c588d54b87226b8c085291253382c5e9b6eaf03692981cfac8a2d0f5c36"),
        ("rpd207_carry_test.go", "ebcef2edb0265385eb6533cdf4a53b432efcbe540706d2d0747d67030c387f83"),
    ):
        if hashlib.sha256(source.with_name(name).read_bytes()).hexdigest() != digest:
            raise ValueError("review wide decoding fixture")
    text = source.read_text()
    marker = "\tfor index := range values {"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric decoder loop")
    # Consume each byte once. Preserve high spill bits from the last byte.
    fast = """	if width > 8 && width < 64 && width != 16 && width != 32 {
		mask := uint64(1)<<width - 1
		var tail uint64
		var available uint
		at := 0
		for i := range values {
			value := tail
			var last uint64
			for available < uint(width) {
				last = uint64(payload[at])
				at++
				value |= last << available
				available += 8
			}
			values[i] = value & mask
			available -= uint(width)
			// The partial byte can straddle bit 64 of value.
			tail = last >> (8 - available)
		}
		return values, nil
	}
"""
    return write_position_overlay(tmp, source, text.replace(marker, fast + marker))


def residual_decode_overlay(tmp):
    source = decoder_source()
    fixture = source.with_name("rpd208_residual_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "9327baa2b11ffe49a15daab72c3b4798cdfea396ce26880ccc2c022768276c44":
        raise ValueError("review residual decoding fixture")
    check_residual_cases(source)
    text = source.read_text()
    marker = "\tfor index := range values {"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric decoder loop")
    # Keep absolute offsets for the tail and the unchanged wider widths.
    fast = """	start := 0
	if width > 0 && width < 8 {
		mask := uint64(1)<<width - 1
		for len(values)-start >= 8 {
			offset := start / 8 * width
			// Read exactly one group, most significant byte first.
			word := uint64(payload[offset+width-1])
			for i := width - 2; i >= 0; i-- {
				word = word<<8 | uint64(payload[offset+i])
			}
			for i := range 8 {
				values[start+i] = word & mask
				word >>= uint(width)
			}
			start += 8
		}
	}
	for index := start; index < len(values); index++ {"""
    return write_position_overlay(tmp, source, text.replace(marker, fast))


def aligned_decode_overlay(tmp, *, advance=False, shift=False):
    source = decoder_source()
    text = source.read_text()
    marker = "\tvalues := make([]uint64, int(count))\n"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric decoder layout")
    # The exact payload length has been checked before the allocation.
    fast = """	switch width {
	case 8:
		for i, v := range payload {
			values[i] = uint64(v)
		}
		return values, nil
	case 16:
		for i := range values {
			values[i] = uint64(binary.LittleEndian.Uint16(payload[i*2:]))
		}
		return values, nil
	case 32:
		for i := range values {
			values[i] = uint64(binary.LittleEndian.Uint32(payload[i*4:]))
		}
		return values, nil
	case 64:
		for i := range values {
			values[i] = binary.LittleEndian.Uint64(payload[i*8:])
		}
		return values, nil
	}
"""
    if shift:
        # Keep the original payload slice live and use only byte indices.
        fast = fast[:fast.index("\tcase 16:")]
        for size in range(2, 9):
            terms = [f"uint64(payload[i*{size}+{j}]) << {8*j}" for j in range(size)]
            fast += (f"\tcase {size*8}:\n\t\tfor i := range values {{\n"
                     "\t\t\tvalues[i] = " + " |\n\t\t\t\t".join(terms) +
                     "\n\t\t}\n\t\treturn values, nil\n")
        fast += "\t}\n"
    elif advance:
        for size in (2, 4, 8):
            offset = f"payload[i*{size}:]"
            line = next(line for line in fast.splitlines() if offset in line)
            fast = fast.replace(line, line.replace(offset, "payload") + f"\n\t\t\tpayload = payload[{size}:]")
    return write_position_overlay(tmp, source, text.replace(marker, marker + fast))


def shift_decode_overlay(tmp):
    return aligned_decode_overlay(tmp, shift=True)


def check_residual_cases(source):
    fixture = source.with_name("rpd207_residual_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "35749b975ddd0811e8ad6527d3d2e38a63a9cbd88b0237048867529175e245ae":
        raise ValueError("review residual packing fixture")


def direct_count_source():
    source = packing_source()
    check_residual_cases(source)
    fixture = source.with_name("rpd207_carry_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "ebcef2edb0265385eb6533cdf4a53b432efcbe540706d2d0747d67030c387f83":
        raise ValueError("review carry packing fixture")
    text = source.read_text()
    # Empty input already returned, so the count needs at least one group.
    text = text.replace("var scratch [binary.MaxVarintLen64]byte\n\tcountBytes := binary.PutUvarint(scratch[:], count)",
                        "countBytes := (bits.Len64(count) + 6) / 7", 1)
    text = text.replace("copy(encoded, scratch[:countBytes])", "binary.PutUvarint(encoded, count)", 1)
    return source, text


def direct_count_overlay(tmp):
    source, text = direct_count_source()
    return write_position_overlay(tmp, source, text)


def carry_packing_overlay(tmp):
    source, text = direct_count_source()
    marker = "\tpayload := encoded[countBytes+1:]\n"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric encoder layout")
    fast = """	if width > 8 && width < 64 && width != 16 && width != 32 {
		var word uint64
		var used uint
		offset := countBytes + 1
		for _, value := range values {
			word |= value << used
			used += uint(width)
			if used >= 64 {
				binary.LittleEndian.PutUint64(encoded[offset:], word)
				offset += 8
				used -= 64
				// Only the current value can extend past the completed word.
				word = value >> (uint(width) - used)
			}
		}
		for ; offset < len(encoded); offset++ {
			encoded[offset] = byte(word)
			word >>= 8
		}
		return encoded, nil
	}
"""
    return write_position_overlay(tmp, source, text.replace(marker, marker + fast))


def bool_packing_overlay(tmp):
    source = Path("hat/hatCodec/bool_bitmap.go").resolve()
    for path, expected in (
        (source, "d459979f81863d7ddab6fcef76348b6c3823a81709f2ede0253d40dc28c365bf"),
        (source.with_name("rpd207_bool_test.go"), "92ef93a51f9ca0213ff5df50e8950a57f5dc350e0dc806be03c585a557a4fb50"),
        (source.with_name("bool_bitmap_benchmark_test.go"), "70ce3709858de1d54cb63f288823dd43d997e414154f078afaa1405d0e8d90e6"),
    ):
        if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise ValueError(f"review bool packing input {path.name}")
    marker = "\t\tend := start + 8"
    # A complete byte has fixed bit positions. Leave the original padded tail intact.
    groups = """		if len(values)-start >= 8 {
			block := values[start : start+8]
			var packed byte
"""
    for bit in range(8):
        groups += f"\t\t\tif block[{bit}] {{ packed |= {1 << bit} }}\n"
    groups += """			frame[payloadOffset+byteIndex] = packed
			continue
		}
"""
    return write_position_overlay(tmp, source, source.read_text().replace(marker, groups + marker))


def residual_packing_overlay(tmp):
    source = packing_source()
    check_residual_cases(source)
    text = source.read_text()
    marker = "\tpayload := encoded[countBytes+1:]\n"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric encoder layout")
    # Eight values occupy exactly width bytes. The old cursor handles the tail.
    fast = """	if width > 0 && width < 8 {
		for len(values) >= 8 {
			block := values[:8]
			// The branch bounds width to 1..7, so every shift is below 64.
			w := uint(width) & 7
			lo := (block[0] | block[1]<<w) | (block[2] | block[3]<<w)<<(2*w)
			hi := (block[4] | block[5]<<w) | (block[6] | block[7]<<w)<<(2*w)
			word := lo | hi<<(4*w)
			for i := range width {
				payload[i] = byte(word)
				word >>= 8
			}
			payload = payload[width:]
			values = values[8:]
		}
	}
"""
    return write_position_overlay(tmp, source, text.replace(marker, marker + fast))


def aligned_packing_overlay(tmp, *, inline=False):
    source = packing_source()
    text = source.read_text()
    marker = "\tpayload := encoded[countBytes+1:]\n"
    if text.count(marker) != 1:
        raise ValueError("unexpected numeric encoder layout")
    # Only whole-word stores use byte offsets bounded by the checked output size.
    fast = """	switch width {
	case 8, 16, 32, 64:
		compactUint64EncodeBitPackedValues(payload, values, width)
		return encoded, nil
	}
"""
    if inline:
        fast = """	switch width {
	case 8:
		for i, v := range values {
			payload[i] = byte(v)
		}
		return encoded, nil
	case 16:
		for i, v := range values {
			binary.LittleEndian.PutUint16(payload[i*2:], uint16(v))
		}
		return encoded, nil
	case 24:
		for i, v := range values {
			binary.LittleEndian.PutUint16(payload[i*3:], uint16(v))
			payload[i*3+2] = byte(v >> 16)
		}
		return encoded, nil
	case 32:
		for i, v := range values {
			binary.LittleEndian.PutUint32(payload[i*4:], uint32(v))
		}
		return encoded, nil
	case 40:
		for i, v := range values {
			binary.LittleEndian.PutUint32(payload[i*5:], uint32(v))
			payload[i*5+4] = byte(v >> 32)
		}
		return encoded, nil
	case 48:
		for i, v := range values {
			binary.LittleEndian.PutUint32(payload[i*6:], uint32(v))
			binary.LittleEndian.PutUint16(payload[i*6+4:], uint16(v >> 32))
		}
		return encoded, nil
	case 56:
		for i, v := range values {
			binary.LittleEndian.PutUint32(payload[i*7:], uint32(v))
			binary.LittleEndian.PutUint16(payload[i*7+4:], uint16(v >> 32))
			payload[i*7+6] = byte(v >> 48)
		}
		return encoded, nil
	case 64:
		for i, v := range values {
			binary.LittleEndian.PutUint64(payload[i*8:], v)
		}
		return encoded, nil
	}
"""
    return write_position_overlay(tmp, source, text.replace(marker, marker + fast))


def inline_packing_overlay(tmp):
    return aligned_packing_overlay(tmp, inline=True)


def compact_stores_overlay(tmp):
    source = compact_width_source()
    fixture = source.with_name("rpd204_compact_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "05a7b178da1e2fabada064cd69c272df7722453b2bd772fcbaa7e4b9d7d13312":
        raise ValueError("review compact store cases")
    text = source.read_text()
    start = text.index("func compactUint64EncodeBitPackedValues(")
    fallback = text.index("\tdefault:", start)
    # Emit each whole-byte stride as exact little-endian stores, largest first.
    cases = []
    for stride in (3, 5, 6, 7):
        cases.extend([f"\tcase {8*stride}:", "\t\tfor i, v := range values {"])
        offset = 0
        for size in (4, 2, 1):
            if not stride & size:
                continue
            index = f"i*{stride}" + (f"+{offset}" if offset else "")
            value = f"v >> {8*offset}" if offset else "v"
            if size == 1:
                cases.append(f"\t\t\tdestination[{index}] = byte({value})")
            else:
                cases.append(f"\t\t\tbinary.LittleEndian.PutUint{8*size}(destination[{index}:], uint{8*size}({value}))")
            offset += size
        cases.append("\t\t}")
    return write_position_overlay(tmp, source, text[:fallback] + "\n".join(cases) + "\n" + text[fallback:])


def bloom_restore_overlay(tmp):
    source = Path("hat/hatDataStructure/bloom_filter.go").resolve()
    fixture = source.with_name("rpd197_restore_test.go")
    if hashlib.sha256(source.read_bytes()).hexdigest() != "d2ce75b34769802b362bfdc42b399a05087f439f73cd12f20df0087f526b01bd":
        raise ValueError("review changed Bloom restore source")
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != "62c7d1e9ef0dabbceb638c593092863155a4d21eebfecff6d7076161d8e575ba":
        raise ValueError("review changed Bloom restore fixture")
    text = source.read_text()
    start = text.index("\n", text.index("func ValidateBloomFilterSnapshot("))
    end = text.index("\n\treturn nil\n}", start)
    # Keep validation order, including the empty and noncanonical input cases.
    body = text[start:end].replace("return nil", "return nil, nil")
    body = body.replace("return errors.New", "return nil, errors.New").replace("return err\n", "return nil, err\n")
    text = (text[:start] + """
	_, err := decodeBloomSnapshot(snapshot)
	return err
}

func decodeBloomSnapshot(snapshot BloomFilterSnapshot) ([]byte, error) {""" +
            body + "\n\treturn data, nil" + text[end + len("\n\treturn nil"):])
    start = text.index("\tif err := ValidateBloomFilterSnapshot(snapshot)")
    end = text.index("\n\tif err != nil", start)
    text = text[:start] + "\traw, err := decodeBloomSnapshot(snapshot)" + text[end:]
    # Validation already rejects nonzero data with zero insertions.
    text = text.replace("(snapshot.Insertions == 0 && BloomFilterRawSetBits(raw) == 0)", "snapshot.Insertions == 0")
    return write_position_overlay(tmp, source, text)


def batch_observation_overlay(tmp):
    source = Path("hat/hatReplication/metrics.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("rpd186_batch_test.go").read_bytes()
    checks = source.with_name("metrics_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "06ff1a60fe36e8546afe0dc549fdd49cc6791a411af09bc80259d2d5bbfcfc03"
            or hashlib.sha256(fixture).hexdigest() != "252c0e333023824d68427282201c488705fd6b879f919361e0c4f114aa34a0c2"
            or hashlib.sha256(checks).hexdigest() != "f4479297c7ae52c700d0b7c9ffc7cbb1de69f3a8bc0d1463c19e09e73b4e793e"):
        raise RuntimeError("review batch metrics inputs against CP4343")
    text = raw.decode().replace('import (', 'import (\n\t"math/bits"', 1)
    text = text.replace("targetBatchItems   map[string]*hatMetrics.Histogram",
                        "targetBatchItems   map[string]*batchHistogram")
    text = text.replace("snapshotHistogramMap(metrics.targetBatchItems)", "snapshotBatches(metrics.targetBatchItems)")
    call = "metrics.targetHistogramLocked(&metrics.targetBatchItems, target, targetBatchItemsBuckets).Observe(float64(items))"
    if text.count(call) != 1:
        raise RuntimeError("missing batch observation")
    text = text.replace(call, """if metrics.targetBatchItems == nil {
		metrics.targetBatchItems = make(map[string]*batchHistogram)
	}
	h := metrics.targetBatchItems[target]
	if h == nil {
		h = new(batchHistogram)
		metrics.targetBatchItems[target] = h
	}
	h.count++
	h.sum += float64(items)
	switch {
	case items <= 1024:
		h.buckets[bits.Len(uint(items-1))]++
	case items <= 4096:
		h.buckets[11]++
	case items <= 16384:
		h.buckets[12]++
	}""")
    text += """
type batchHistogram struct {
	buckets [13]uint64
	count uint64
	sum float64
}

func snapshotBatches(source map[string]*batchHistogram) map[string]HistogramSnapshot {
	if len(source) == 0 { return nil }
	out := make(map[string]HistogramSnapshot, len(source))
	for target, h := range source {
		out[target] = HistogramSnapshot{
			Bounds: append([]float64(nil), targetBatchItemsBuckets...),
			Buckets: append([]uint64(nil), h.buckets[:]...),
			Count: h.count, Sum: h.sum,
		}
	}
	return out
}
"""
    return write_position_overlay(tmp, source, text)


def radius_overlay(tmp):
    source = Path("hat/hatSql/geospatial.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts179_radius_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "94e6cfd80991c10344bf1bcab39ee984b53f9ec366ee0d6a3042fefb64e261b3"
            or hashlib.sha256(fixture).hexdigest() != "58da746eaca58da8e900d77571946eb387229919c1c0ef978426f3dad819e1b5"):
        raise RuntimeError("review radius inputs against CP4376")
    text = raw.decode()
    # Derive the candidate from the unmodified oracle to preserve operation order.
    formula = text[text.index("latitude2 := right.Latitude"):text.index(", nil\n}", text.index("latitude2 := right.Latitude"))]
    formula = formula.replace("left.Longitude", "center.Longitude").replace("math.Cos(latitude1)", "centerCos")
    formula = formula.replace("return geoEarthRadiusMeters", "distance := geoEarthRadiusMeters")
    start = text.index("for _, id := range candidates {", text.index("func (index *GeoIndex) WithinRadius"))
    end = text.index("if distance <= radiusMeters", start)
    loop = r"""if len(candidates) == 0 {
		return ids, nil
	}
	latitude1 := center.Latitude * math.Pi / 180
	centerCos := math.Cos(latitude1)
	for _, id := range candidates {
		right := index.points[id]
		if err := right.validate(); err != nil {
			return nil, err
		}
		"""
    loop += formula.replace("\n", "\n\t") + "\n\t\t"
    return write_position_overlay(tmp, source, text[:start] + loop + text[end:])


def register_validation_overlay(tmp):
    source = Path("hat/hatDataStructure/hyperloglog.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts173_merge_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "a2c8df81120e2a86bfbe9766be12b1c372477733e7c1ced7f2df20ddc2492ead"
            or hashlib.sha256(fixture).hexdigest() != "a56ecf52f1968be805dc1285370ac3cbc313e7979d015be6af7315ce6db0362e"):
        raise RuntimeError("review register validation against CP4372")
    text = raw.decode().replace('"encoding/base64"', '"encoding/base64"\n\t"encoding/binary"')
    start = text.index("for _, rank := range hll.registers", text.index("func (hll HyperLogLog) validMergeState"))
    end = text.index("return nonZero <=", start)
    # A validated precision gives a power-of-two length of at least 16.
    loop = r"""const high = 0x8080808080808080
	const low = 0x7f7f7f7f7f7f7f7f
	bias := uint64(127-maxRank) * 0x0101010101010101
	for data := hll.registers; len(data) >= 8; data = data[8:] {
		word := binary.LittleEndian.Uint64(data)
		// Masking before addition prevents carries between byte lanes.
		if (word|((word&low)+bias))&high != 0 {
			return false
		}
		nonZero += uint64(mathbits.OnesCount64((word + low) & high))
	}
	"""
    return write_position_overlay(tmp, source, text[:start] + loop + text[end:])


def bucket_endpoint_overlay(tmp):
    source = Path("hat/hatDataStructure/time_series.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts160_boundaries_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "920f7fad69417b3ae31fb0339d56ca36745ef076efc6ae0ea680800a6fa60c24"
            or hashlib.sha256(fixture).hexdigest() != "169ebf5d74c17766745a57d7919d3d6c2d28e56ea1e6cb5502a2db0174a1c829"):
        raise RuntimeError("review bucket endpoints against CP4366")
    text = raw.decode()
    before = "for index := range buckets {\n\t\tbucketStart := start.Add(time.Duration(index) * interval)"
    emit = "buckets[index] = TimeSeriesBucket{Start: bucketStart, End: bucketEnd}"
    if text.count(before) != 1 or text.count(emit) != 1:
        raise RuntimeError("missing bucket initialization")
    text = text.replace(before, "bucketStart := start\n\tfor index := range buckets {")
    return write_position_overlay(tmp, source, text.replace(emit, emit + "\n\t\tbucketStart = bucketEnd"))


def single_token_overlay(tmp):
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts159_single_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "47a8551956a31ea81c915446088b05618301063f856b49ba1e52924a7ad45661"):
        raise RuntimeError("review single token inputs against CP4363")
    text = raw.decode()
    start = text.index("func tokenPostingsSingleToken(")
    end = text.index("func isTokenPostingsRune(", start)
    candidate = """func tokenPostingsSingleToken(text string) (string, bool) {
	start, end := -1, -1
	for offset, r := range text {
		if isTokenPostingsRune(r) {
			if end >= 0 {
				return "", false
			}
			if start < 0 {
				start = offset
			}
		} else if start >= 0 && end < 0 {
			end = offset
		}
	}
	if start < 0 {
		return "", false
	}
	if end < 0 {
		end = len(text)
	}
	return strings.ToLower(text[start:end]), true
}

"""
    return write_position_overlay(tmp, source, text[:start] + candidate + text[end:])


def token_classes_overlay(tmp):
    source = Path("hat/hatDataStructure/ch025_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts151_classes_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "324ba0eef678dedbf6ce1976e1c32e9086f652a1d2b8855a1aac3d72e00ca462"
            or hashlib.sha256(fixture).hexdigest() != "c3b4590beba9388f5145b1dd071d162e4ed781f57a032634e319249f184acd18"):
        raise RuntimeError("review token classifier inputs against CP4339")
    text = raw.decode()
    anchor = "func isTokenPostingsRune(runeValue rune) bool {"
    if text.count(anchor) != 1:
        raise RuntimeError("missing token classifier")
    table = """var tokenLatinClasses = func() [256]bool {
	var classes [256]bool
	for i := range classes {
		classes[i] = unicode.IsLetter(rune(i)) || unicode.IsDigit(rune(i))
	}
	return classes
}()

"""
    lookup = """
	if uint32(runeValue) < 256 {
		return tokenLatinClasses[runeValue]
	}"""
    return write_position_overlay(tmp, source, text.replace(anchor, table + anchor + lookup))


def ranked_positions_source():
    source = Path("hat/hatDataStructure/chu48_ranked_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts150_positions_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "9bdc65d04fae1cd83c49e21dad3d8f1658a006863e130a6d576e21a9374dc360"
            or hashlib.sha256(fixture).hexdigest() != "669a799acc934adcd1a59ff0ab24408c9e0e53ed9e10dfeb61b70263d06364ce"):
        raise RuntimeError("review ranked positions inputs against CP4505")
    return source, raw.decode()


def ranked_lookup_source():
    source, text = ranked_positions_source()
    fixture = source.with_name("fts150_links_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "5add04df422b23cc58c39bbaadb96ed6b5ecd83fdc1afefaa64a0a6dd8d91c93":
        raise ValueError("review ranked collision cases")
    return source, text


def ranked_byte_overlay(tmp):
    source, text = ranked_lookup_source()
    fixture = source.with_name("fts150_byte_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "f2789ec0eaa9c17461378c5f237e03bdec49555fdf24f7c37531962faaa064b3":
        raise ValueError("review ranked byte positions")
    text = text.replace("queryPositions := make(map[uint32]int, len(queryTokens))", """var queryPositions struct {
		slots []byte
		other map[uint32]uint32
	}
	if len(queryTokens) > 8 && len(index.termRefRows) <= 256 {
		queryPositions.slots = make([]byte, len(index.termRefRows))
	} else {
		queryPositions.other = make(map[uint32]uint32, len(queryTokens))
	}""")
    text = text.replace("queryPositions[termID] = len(terms)", """if queryPositions.slots != nil {
			queryPositions.slots[termID] = byte(len(terms))
		} else {
			queryPositions.other[termID] = uint32(len(terms))
		}""")
    scorer = "tokenPostingsBM25Score"
    start = text.index("func " + scorer + "(")
    direct = text[start:text.index("\n}", start)+2].replace(scorer, scorer + "Byte")
    direct = direct.replace("map[uint32]int", "*struct { slots []byte; other map[uint32]uint32 }")
    direct = direct.replace("queryIndex, exists := queryPositions[termID]", """var queryIndex uint32
		var exists bool
		if queryPositions.slots != nil {
			queryIndex = uint32(queryPositions.slots[termID])
			exists = terms[queryIndex].termID == termID
		} else {
			queryIndex, exists = queryPositions.other[termID]
		}""")
    text = text.replace("score := " + scorer + "(", "score := " + scorer + "Byte(")
    text = text.replace("terms, queryPositions, averageLength", "terms, &queryPositions, averageLength")
    return write_position_overlay(tmp, source, text + "\n" + direct + "\n")


def ranked_narrow_source():
    source, text = ranked_lookup_source()
    scorer = "tokenPostingsBM25Score"
    start = text.index("func " + scorer + "(")
    narrow = text[start:text.index("\n}", start)+2].replace(scorer, scorer + "Narrow")
    text = text.replace("make(map[uint32]int,", "make(map[uint32]uint32,")
    text = text.replace("queryPositions[termID] = len(terms)", "queryPositions[termID] = uint32(len(terms))")
    text = text.replace("score := " + scorer + "(", "score := " + scorer + "Narrow(")
    return source, text + "\n" + narrow.replace("map[uint32]int", "map[uint32]uint32") + "\n"


def check_delay_fixture(source):
    fixture = source.with_name("fts150_delay_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "37ba9715dc73ca04628290c27cc7a35e6457766eeebbe5f91800249d5e9329fa":
        raise ValueError("review CP4627 delayed allocation cases")


def ranked_cap_overlay(tmp, *, narrow=False):
    source, text = ranked_narrow_source() if narrow else ranked_lookup_source()
    check_delay_fixture(source)
    start = text.index("terms := make([]tokenPostingsRankTerm")
    end = text.index("documentCount :=", start)
    storage = text[start:end].replace("len(queryTokens)", "min(len(index.termIDs), len(queryTokens))")
    return write_position_overlay(tmp, source, text[:start] + storage + text[end:])


def ranked_delay_overlay(tmp):
    source, text = ranked_narrow_source()
    check_delay_fixture(source)
    start = text.index("terms := make([]tokenPostingsRankTerm")
    end = text.index("documentCount :=", start)
    text = text[:start] + """if len(queryTokens) > 8 {
		for len(queryTokens) > 0 {
			if _, ok := index.termIDs[queryTokens[0]]; ok { break }
			queryTokens = queryTokens[1:]
			queryFrequencies = queryFrequencies[1:]
		}
		if len(queryTokens) == 0 { return dst, nil }
	}
	size := min(len(index.termIDs), len(queryTokens))
	terms := make([]tokenPostingsRankTerm, 0, size)
	queryPositions := make(map[uint32]uint32, size)
	""" + text[end:]
    return write_position_overlay(tmp, source, text)


def ranked_map_overlay(tmp):
    source, text = ranked_narrow_source()
    return write_position_overlay(tmp, source, text)


def ranked_narrow_heap_source():
    source, text = ranked_narrow_source()
    if source != ranked_insertion_source():
        raise ValueError("ranked overlays require the same source")
    return source, text


def ranked_grow_overlay(tmp):
    source, text = ranked_narrow_heap_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(text))


def ranked_narrow_heap_overlay(tmp):
    source, text = ranked_narrow_heap_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(reserve_ranked_capacity(text)))


def ranked_links_overlay(tmp):
    source, text = ranked_lookup_source()
    text = text.replace("type tokenPostingsRankTerm struct {\n", "type tokenPostingsRankTerm struct {\n\thead, next uint16\n")
    # Each distinct resolved term has a unique uint32 ID, so even the
    # largest possible zero-based position fits in a uint32.
    text = text.replace("queryPositions := make(map[uint32]int, len(queryTokens))", """var queryPositions map[uint32]uint32
	if len(queryTokens) <= 8 || len(index.termRefRows) > 256 {
		queryPositions = make(map[uint32]uint32, len(queryTokens))
	}""")
    assign = "queryPositions[termID] = len(terms)"
    text = text.replace(assign, "if queryPositions != nil { queryPositions[termID] = uint32(len(terms)) }")
    anchor = "candidates := NewRoaringBitmap()"
    text = text.replace(anchor, """if queryPositions == nil {
		for i := range terms {
			bucket := terms[i].termID % uint32(len(terms))
			terms[i].next = terms[bucket].head
			terms[bucket].head = uint16(i+1)
		}
	}
	""" + anchor)
    scorer = "tokenPostingsBM25Score"
    start = text.index("func " + scorer + "(")
    linked = text[start:text.index("\n}", start)+2].replace(scorer, scorer + "Linked")
    linked = linked.replace("map[uint32]int", "map[uint32]uint32")
    linked = linked.replace("queryIndex, exists := queryPositions[termID]", """var queryIndex uint32
		var exists bool
		if queryPositions != nil {
			queryIndex, exists = queryPositions[termID]
		} else {
			for pos := terms[termID % uint32(len(terms))].head; pos != 0; pos = terms[pos-1].next {
				if terms[pos-1].termID == termID {
					queryIndex, exists = uint32(pos)-1, true
					break
				}
			}
		}""")
    text = text.replace("score := " + scorer + "(", "score := " + scorer + "Linked(")
    return write_position_overlay(tmp, source, text + "\n" + linked + "\n")


def ranked_positions_overlay(tmp):
    source, text = ranked_positions_source()
    scorer = "tokenPostingsBM25Score"
    start = text.index("func " + scorer + "(")
    # Leave the original function available to the exhaustive oracle.
    dense = text[start:text.index("\n}", start) + 2].replace(scorer, scorer + "Dense")
    dense = dense.replace("queryPositions map[uint32]int", "queryPositions *[256]uint16")
    dense = dense.replace("queryIndex, exists := queryPositions[termID]",
                          "queryIndex := int(queryPositions[termID]) - 1").replace("!exists ||", "queryIndex < 0 ||")
    text = text.replace("queryPositions := make(map[uint32]int, len(queryTokens))", """var slots [256]uint16
	useSlots := len(index.termRefRows) <= len(slots)
	var queryPositions map[uint32]int
	if !useSlots { queryPositions = make(map[uint32]int, len(queryTokens)) }""")
    assign = "queryPositions[termID] = len(terms)"
    text = text.replace(assign, "if useSlots { slots[termID] = uint16(len(terms)+1) } else { " + assign + " }")
    call = scorer + "(index.rows[row], document, terms, queryPositions, averageLength, k1, b)"
    if text.count("score := " + call) != 1 or "queryIndex < 0" not in dense:
        raise RuntimeError("missing scoring anchors")
    direct = call.replace(scorer, scorer + "Dense").replace("queryPositions", "&slots")
    text = text.replace("score := " + call, "var score float64\n\t\tif useSlots { score = " + direct +
                        " } else { score = " + call + " }")
    return write_position_overlay(tmp, source, text + "\n" + dense + "\n")


def phrase_pair_overlay(tmp):
    source = Path("hat/hatDataStructure/ch_u13_phrase_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts149_pairs_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "80207575a8f214114244efa56a2b70cbb6516d7eb2c29fc40b150b4e6d214816"
            or hashlib.sha256(fixture).hexdigest() != "08ceb1fa7494b5fd1bbbbca760c956a620568cc6aa42512ea11f47d02d33c51f"):
        raise RuntimeError("review phrase pair inputs against CP4335")
    text = raw.decode()
    add = "\tfor termIndex := 1; termIndex < len(sequence); termIndex++ {"
    key = "\t\tkey := tokenPhrasePairKey(sequence[termIndex-1], sequence[termIndex])"
    remove = "\tvar previous uint32\n\thasPrevious := false"
    drop = "\t\t\tindex.removePhrasePairLocked(row, tokenPhrasePairKey(previous, current))"
    for marker in (add, remove, key, drop):
        if text.count(marker) != 1:
            raise RuntimeError("missing or ambiguous phrase pair anchor")
    for marker in (add, remove):
        text = text.replace(marker, "\tvar recent recentPhrasePairs\n" + marker)
    text = text.replace(key, key + "\n\t\tif recent.repeated(key) { continue }")
    text = text.replace(drop, """			key := tokenPhrasePairKey(previous, current)
			if !recent.repeated(key) {
				index.removePhrasePairLocked(row, key)
			}""")
    text += """
type recentPhrasePairs struct {
	last, prior uint64
	seen int
}

func (r *recentPhrasePairs) repeated(key uint64) bool {
	duplicate := r.seen > 0 && r.last == key || r.seen > 1 && r.prior == key
	r.prior, r.last = r.last, key
	r.seen++
	return duplicate
}
"""
    return write_position_overlay(tmp, source, text)


def ranked_sparse_source():
    source = Path("hat/hatDataStructure/chu48_ranked_token_postings_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts148_sparse_test.go").read_bytes()
    bitmap = source.with_name("roaring.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "9bdc65d04fae1cd83c49e21dad3d8f1658a006863e130a6d576e21a9374dc360"
            or hashlib.sha256(fixture).hexdigest() != "eecc93453196dd96658285696d836f562e14ff7e3d2ea1ead676c61d7b7e84f1"
            or hashlib.sha256(bitmap).hexdigest() != "c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112"):
        raise RuntimeError("review ranked merge inputs against CP4334")
    return source, raw


def ranked_word_source():
    posting_union_inputs()
    source, raw = ranked_sparse_source()
    fixture = source.with_name("fts147_ranked_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "0b627a761a185477a6f088509f90fc7647893eabb876668e54d817327d716da2":
        raise ValueError("review CP4566 ranked word inputs")
    text = raw.decode().replace('"math"', '"math"\n\t"math/bits"')
    start = text.index("\tcandidates := NewRoaringBitmap()")
    end = text.index("\ttop := rankedTokenPostingsHeap{}", start)
    union = "".join("\t" + line for line in text[start:end].rstrip().splitlines(True))
    scoring, result = text[end:].split("\n\t})\n\n\tresults :=", 1)
    scoring = scoring.replace("visitTokenPostingRows(candidates, ", "scoreRow := ", 1)
    text = (text[:start] + scoring + "\n\t}\n\tif !index.visitRankedWords(terms, scoreRow) {\n"
            + union + "\n\t\tvisitTokenPostingRows(candidates, scoreRow)\n\t}\n\n\tresults :=" + result)
    return source, text


def ranked_find_overlay(tmp):
    return ranked_seed_overlay(tmp, find=True)


def ranked_blocks_overlay(tmp):
    source, _ = ranked_sparse_source()
    fixture = source.with_name("fts147_blocks_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "9d5c094563c119c24a9c664f7e04fa72b0103d3dae92a69915549969bfde26ba":
        raise ValueError("review CP4648 block workloads")
    return ranked_seed_overlay(tmp, blocks=True)


def ranked_pair_bound_overlay(tmp):
    return ranked_seed_overlay(tmp, sparse=True, pair_bound=True)


def ranked_sparse_seed_overlay(tmp):
    return ranked_seed_overlay(tmp, sparse=True)


def ranked_seed_overlay(tmp, *, find=False, blocks=False, sparse=False, pair_bound=False):
    source, raw = ranked_sparse_source()
    text = raw.decode()
    start = text.index("\tfor _, term := range terms {", text.index("candidates := NewRoaringBitmap()"))
    end = text.index("\n", start)
    loop = "\tfor _, term := range index.seedRanked(&candidates, terms) {"
    helper = """
// Copy only the dense payload. Complete setup before traversal or scoring.
//
//go:noinline
func (index *TokenPostingsIndex) seedRanked(out *RoaringBitmap, terms []tokenPostingsRankTerm) []tokenPostingsRankTerm {
	if len(terms) < 2 {
		return terms
	}
	cs := index.postings[terms[0].termID].containers
	if len(cs) != 1 || cs[0].bits == nil {
		return terms
	}
	words := *cs[0].bits
	out.containers = []roaringBitmapContainer{{key: cs[0].key, bits: &words, cardinality: cs[0].cardinality}}
	out.count = uint64(cs[0].cardinality)
	return terms[1:]
}
"""
    if sparse:
        helper = helper.replace("dense payload", "sparse payload")
        helper = helper[:helper.index("\tcs :=")] + """	cs := index.postings[terms[0].termID].containers
	if len(cs) != 1 || cs[0].bits != nil || len(cs[0].values) < 32 {
		return terms
	}
	n := len(cs[0].values)
	// The read lock keeps the row count stable. The array stops
	// growing once the next insertion promotes it to a bitmap.
	bound := min(len(index.rows), roaringBitmapArrayMaxSize+1)
""" + ("""	if bound > n+n/2 && len(terms) == 2 {
		// The second posting can add at most its cardinality.
		extra := index.postings[terms[1].termID].Count()
		if extra <= uint64(n/2) {
			bound = n + int(extra)
		}
	}
""" if pair_bound else "") + """\
	if bound < n || bound > n+n/2 {
		return terms
	}
	values := make([]uint16, n, bound)
	copy(values, cs[0].values)
	out.containers = []roaringBitmapContainer{{key: cs[0].key, values: values, cardinality: cs[0].cardinality}}
	out.count = uint64(cs[0].cardinality)
	return terms[1:]
}
"""
    elif blocks:
        helper = helper[:helper.index("\tcs :=")] + """	first := index.postings[terms[0].termID]
	if len(first.containers) < 2 {
		return terms
	}
	for i := range first.containers {
		c := &first.containers[i]
		if c.bits == nil || c.cardinality <= roaringBitmapArrayMaxSize {
			return terms
		}
	}
	out.containers = make([]roaringBitmapContainer, len(first.containers))
	for i := range first.containers {
		c := &first.containers[i]
		words := *c.bits
		out.containers[i] = roaringBitmapContainer{key: c.key, bits: &words, cardinality: c.cardinality}
	}
	out.count = first.count
	return terms[1:]
}
"""
    elif find:
        helper = helper[:helper.index("\tcs :=")] + """	var key uint16
	for i, term := range terms {
		cs := index.postings[term.termID].containers
		if len(cs) != 1 || (i != 0 && cs[0].key != key) {
			return terms
		}
		key = cs[0].key
		if cs[0].bits == nil {
			continue
		}
		words := *cs[0].bits
		count := cs[0].cardinality
		// All earlier terms have one sparse container with the same key.
		for _, earlier := range terms[:i] {
			for _, low := range index.postings[earlier.termID].containers[0].values {
				word, mask := roaringBitmapBit(low)
				if words[word]&mask == 0 {
					words[word] |= mask
					count++
				}
			}
		}
		out.containers = []roaringBitmapContainer{{key: key, bits: &words, cardinality: count}}
		out.count = uint64(count)
		return terms[i+1:]
	}
	return terms
}
"""
    return write_position_overlay(tmp, source, text[:start] + loop + text[end:] + helper)


def ranked_words_overlay(tmp):
    source, text = ranked_word_source()
    helper = """
func (index *TokenPostingsIndex) visitRankedWords(terms []tokenPostingsRankTerm, visit func(uint32) bool) bool {
	if len(terms) >= 2 && len(terms) <= 8 {
		var postings [8]*[roaringBitmapBitmapWords]uint64
		var key uint16
		for i, term := range terms {
			cs := index.postings[term.termID].containers
			if len(cs) != 1 || cs[0].bits == nil || (i != 0 && cs[0].key != key) {
				return false
			}
			key, postings[i] = cs[0].key, cs[0].bits
		}
		for i := range roaringBitmapBitmapWords {
			word := postings[0][i]
			for _, posting := range postings[1:len(terms)] {
				word |= posting[i]
			}
			base := uint32(key)<<16 | uint32(i)<<6
			for ; word != 0; word &= word - 1 {
				if !visit(base | uint32(bits.TrailingZeros64(word))) {
					return true
				}
			}
		}
		return true
	}
	return false
}
"""
    return write_position_overlay(tmp, source, text + helper)


def ranked_cursor_source():
    source, text = ranked_word_source()
    fixture = source.with_name("fts147_cursor_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "01cabefac3c07b16b2fb54cb8f23129c550d82dc9b32d3f21f19ffac4aacd60a":
        raise ValueError("review CP4568 cursor fixture")
    plan = source.with_name("fts147_cursor_plan_test.go").read_bytes()
    if hashlib.sha256(plan).hexdigest() != "5f8c3f8ecfc5d14ffcd71d33a582adfffce0f265ed45cd56cf8255d66bd68a58":
        raise ValueError("review CP4569 cursor workloads")
    return source, text


def ranked_group_overlay(tmp):
    source, text = ranked_cursor_source()
    fixture = source.with_name("fts147_group_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "b5fb04cd6d839679bb09586060a66ccdec78eaf77d4cb8733bd039bb89ef563a":
        raise ValueError("review CP4570 group fixture")
    plan = source.with_name("fts147_group_plan_test.go").read_bytes()
    if hashlib.sha256(plan).hexdigest() != "b260aef71536f54586211813dfe41c3a58031dec7c2d38bd26a91d7852853578":
        raise ValueError("review CP4571 grouped cursor workloads")
    helper = """
func (index *TokenPostingsIndex) visitRankedWords(terms []tokenPostingsRankTerm, visit func(uint32) bool) bool {
	if len(terms) < 2 || len(terms) > 8 {
		return false
	}
	// Keep dense inputs at the front and sparse cursors at the back.
	var inputs [8]*roaringBitmapContainer
	var offsets [8]uint16
	var key uint16
	dense, sparse := 0, len(inputs)
	for i, term := range terms {
		cs := index.postings[term.termID].containers
		if len(cs) != 1 || (i != 0 && cs[0].key != key) {
			return false
		}
		key = cs[0].key
		if cs[0].bits != nil {
			inputs[dense] = &cs[0]
			dense++
		} else {
			sparse--
			inputs[sparse] = &cs[0]
		}
	}
	if dense == 0 {
		return false
	}
	for i := range roaringBitmapBitmapWords {
		word := inputs[0].bits[i]
		for _, c := range inputs[1:dense] {
			word |= c.bits[i]
		}
		for j := sparse; j < len(inputs); j++ {
			values := inputs[j].values
			k := int(offsets[j])
			for k < len(values) && int(values[k]>>6) == i {
				word |= uint64(1) << (values[k] & 63)
				k++
			}
			// Sparse containers hold at most RoaringBitmapArrayMaxSize values.
			offsets[j] = uint16(k)
		}
		base := uint32(key)<<16 | uint32(i)<<6
		for ; word != 0; word &= word - 1 {
			if !visit(base | uint32(bits.TrailingZeros64(word))) {
				return true
			}
		}
	}
	return true
}
"""
    return write_position_overlay(tmp, source, text + helper)


def ranked_cursor_overlay(tmp):
    source, text = ranked_cursor_source()
    helper = """
func (index *TokenPostingsIndex) visitRankedWords(terms []tokenPostingsRankTerm, visit func(uint32) bool) bool {
	if len(terms) < 2 || len(terms) > 8 {
		return false
	}
	var postings [8]*[roaringBitmapBitmapWords]uint64
	var sparse []uint16
	var key uint16
	n := 0
	for i, term := range terms {
		cs := index.postings[term.termID].containers
		if len(cs) != 1 || (i != 0 && cs[0].key != key) {
			return false
		}
		key = cs[0].key
		if cs[0].bits != nil {
			postings[n] = cs[0].bits
			n++
		} else if sparse == nil && len(cs[0].values) > 0 {
			sparse = cs[0].values
		} else {
			return false
		}
	}
	// At most one sparse container, so at least one dense input remains.
	for i := range roaringBitmapBitmapWords {
		word := postings[0][i]
		for _, posting := range postings[1:n] {
			word |= posting[i]
		}
		for len(sparse) != 0 && int(sparse[0] >> 6) == i {
			word |= uint64(1) << (sparse[0] & 63)
			sparse = sparse[1:]
		}
		base := uint32(key)<<16 | uint32(i)<<6
		for ; word != 0; word &= word - 1 {
			if !visit(base | uint32(bits.TrailingZeros64(word))) {
				return true
			}
		}
	}
	return true
}
"""
    return write_position_overlay(tmp, source, text + helper)


def ranked_sparse_overlay(tmp):
    source, raw = ranked_sparse_source()
    before, anchor, rest = raw.decode().partition("\tcandidates := NewRoaringBitmap()\n")
    union, heap, after = rest.partition("\n\ttop := rankedTokenPostingsHeap{}")
    marker = "visitTokenPostingRows(candidates, "
    if not anchor or not heap or "candidates.Add(row)" not in union or after.count(marker) != 1:
        raise RuntimeError("missing ranked candidate traversal")
    text = before + heap + after.replace(marker, "index.visitRankedCandidatesLocked(terms, ")
    text += '''
func (index *TokenPostingsIndex) visitRankedCandidatesLocked(terms []tokenPostingsRankTerm, visit func(uint32) bool) {
	if len(terms) == 2 {
		a := index.postings[terms[0].termID].containers
		b := index.postings[terms[1].termID].containers
		if len(a) == 1 && len(b) == 1 && a[0].bits == nil && b[0].bits == nil {
			x, y := a[0].values, b[0].values
			left, right := uint32(a[0].key)<<16, uint32(b[0].key)<<16
			for len(x) > 0 && len(y) > 0 {
				p, q := left|uint32(x[0]), right|uint32(y[0])
				if !visit(min(p, q)) {
					return
				}
				if p <= q {
					x = x[1:]
				}
				if q <= p {
					y = y[1:]
				}
			}
			if len(y) > 0 {
				x, left = y, right
			}
			for _, low := range x {
				if !visit(left | uint32(low)) {
					return
				}
			}
			return
		}
	}
'''
    return write_position_overlay(tmp, source, text + anchor + union + "\tvisitTokenPostingRows(candidates, visit)\n}\n")


def ranked_insertion_source():
    source = Path("hat/hatDataStructure/chu48_ranked_token_postings_index.go").resolve()
    fixture = source.with_name("fts113_heap_test.go")
    if (hashlib.sha256(source.read_bytes()).hexdigest() != "9bdc65d04fae1cd83c49e21dad3d8f1658a006863e130a6d576e21a9374dc360"
            or hashlib.sha256(fixture.read_bytes()).hexdigest() != "4ca8bee93c3987fbcbd332964498de662ecac6d81a1a908f335804c7a0b6ac26"):
        raise ValueError("review CP4480 ranked inputs")
    # FTS113 builds its index with fts112Index in a separate fixture.
    corpus = source.with_name("fts112_ranked_test.go").read_bytes()
    if hashlib.sha256(corpus).hexdigest() != "a3bed685c46162e759d2404b4c4c614b46734f07c56d2cdb80f6639fbe534315":
        raise ValueError("review ranked corpus and coverage workloads")
    return source


def reserve_ranked_capacity(text):
    marker = "\ttop := rankedTokenPostingsHeap{}"
    if text.count(marker) != 1:
        raise ValueError("expected one ranked heap")
    # Extreme custom K1 can filter hits after the bitmap union.
    reserve = """
	if k1 == DefaultTokenPostingsRankK1 {
		top = make(rankedTokenPostingsHeap, 0, min(uint64(limit), candidates.Count()))
	}"""
    return text.replace(marker, marker + reserve)


def type_ranked_insertion(text):
    push = "\t\t\theap.Push(&top, candidate)"
    if text.count(push) != 1:
        raise ValueError("expected one initial ranked push")
    # Preserve the original child/parent comparison even for unordered scores.
    branch = """			i := len(top)
			top = append(top, candidate)
			for i > 0 {
				parent := (i - 1) / 2
				if !rankedTokenPostingsBetter(top[parent], candidate) {
					break
				}
				top[i] = top[parent]
				i = parent
			}
			top[i] = candidate"""
    return text.replace(push, branch)


def ranked_suffix_source(*, bounded=False):
    source = bounded_ranked_source() if bounded else ranked_insertion_source()
    text = source.read_text().replace('"sort"', '"slices"\n\t"sort"')
    anchor = "\tresults := make([]TokenPostingsRankedRow, top.Len())"
    if text.count(anchor) != 1:
        raise ValueError("review ranked result copy")
    # Keep combined trials on their original guard. CP4671 bounds the standalone sort.
    guard = "k1 <= math.MaxUint32" if bounded else "k1 == DefaultTokenPostingsRankK1"
    suffix = """	if %s {
		start := len(dst)
		dst = append(dst, top...)
		slices.SortFunc(dst[start:], func(a, b TokenPostingsRankedRow) int {
			if rankedTokenPostingsBetter(a, b) {
				return -1
			}
			if rankedTokenPostingsBetter(b, a) {
				return 1
			}
			return 0
		})
		return dst, nil
	}
"""
    return source, text.replace(anchor, (suffix % guard) + anchor)


def bounded_ranked_source():
    source = ranked_insertion_source()
    fixture = source.with_name("fts201_queue_test.go")
    if hashlib.sha256(fixture.read_bytes()).hexdigest() != "74a17aba52f5dbd8f4a785ebeb21b45ec83342583c2ad29edcc9a4775e902a8f":
        raise ValueError("review CP4671 custom K1 boundary cases")
    return source


def ranked_drain_source(*, narrow=False):
    source = bounded_ranked_source()
    if narrow:
        base, text = ranked_narrow_heap_source()
        if base != source:
            raise ValueError("inconsistent ranked drain source")
    else:
        text = source.read_text()
    anchor = "\tresults := make([]TokenPostingsRankedRow, top.Len())"
    if text.count(anchor) != 1:
        raise ValueError("review ranked result copy")
    # CP4671 bounds the BM25 intermediates well below float64 overflow.
    # Keep the original sort above this conservative cutoff, including NaNs.
    drain = """	if k1 <= math.MaxUint32 {
		top.drainRanked()
		return append(dst, top...), nil
	}
"""
    helper = """
// Move each worst row into the sorted suffix of the private heap.
func (top rankedTokenPostingsHeap) drainRanked() {
	for end := len(top) - 1; end > 0; end-- {
		last := top[end]
		top[end] = top[0]
		i := 0
		for child := 1; child < end; child = 2*i + 1 {
			if child+1 < end && top.Less(child+1, child) {
				child++
			}
			if !rankedTokenPostingsBetter(last, top[child]) {
				break
			}
			top[i] = top[child]
			i = child
		}
		top[i] = last
	}
}
"""
    return source, text.replace(anchor, drain + anchor) + helper


def ranked_drain_overlay(tmp):
    return write_position_overlay(tmp, *ranked_drain_source())


def ranked_suffix_overlay(tmp):
    return write_position_overlay(tmp, *ranked_suffix_source(bounded=True))


def ranked_typed_suffix_overlay(tmp):
    source, text = ranked_suffix_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(text))


def ranked_empty_growth_overlay(tmp):
    source = ranked_insertion_source()
    text = source.read_text().replace('"sort"', '"slices"\n\t"sort"')
    anchor = "heap.Init(&top)"
    if text.count(anchor) != 1:
        raise ValueError("review ranked heap initialization")
    # Bound the unsigned count before converting to int on 32-bit builds.
    grow = """
	if k1 == DefaultTokenPostingsRankK1 {
		top = slices.Grow(top, int(min(uint64(limit), candidates.Count())))
	}"""
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + grow))


def ranked_single_capacity_overlay(tmp):
    source = ranked_insertion_source()
    text = source.read_text()
    init = "\ttop := rankedTokenPostingsHeap{}\n"
    union = "\tcandidates := NewRoaringBitmap()\n"
    if text.count(init) != 1 or text.count(union) != 1:
        raise ValueError("review ranked single-term reservation")
    # One resolved term has an exact count under the existing read lock.
    reserve = """	if len(terms) == 1 && k1 == DefaultTokenPostingsRankK1 {
		top = make(rankedTokenPostingsHeap, 0, min(uint64(limit), index.termRefRows[terms[0].termID]))
	}
"""
    text = text.replace(init, "").replace(union, init + reserve + union)
    return write_position_overlay(tmp, source, text)


def initialize_ranked_capacity(text, *, bounded=False):
    anchor = "heap.Init(&top)"
    if text.count(anchor) != 1:
        raise ValueError("expected one ranked initializer")
    # Keep previous combination trials on their original default-only guard.
    condition = "k1 <= math.MaxUint32" if bounded else "k1 == DefaultTokenPostingsRankK1"
    helper = """
//go:noinline
func (top *rankedTokenPostingsHeap) initCapacity(k1 float64, limit int, count uint64) {
	if %s {
		*top = make(rankedTokenPostingsHeap, 0, min(uint64(limit), count))
	}
	heap.Init(top)
}
""" % condition
    dispatch = "top.initCapacity(k1, limit, candidates.Count())"
    return text.replace(anchor, dispatch) + helper


def ranked_init_overlay(tmp):
    source = bounded_ranked_source()
    return write_position_overlay(tmp, source, initialize_ranked_capacity(source.read_text(), bounded=True))


def ranked_typed_init_overlay(tmp):
    source = ranked_insertion_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(initialize_ranked_capacity(source.read_text())))


def ranked_init_suffix_overlay(tmp):
    source, text = ranked_suffix_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(initialize_ranked_capacity(text)))


def ranked_typed_init_map_overlay(tmp):
    source, text = ranked_narrow_heap_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(initialize_ranked_capacity(text)))


def ranked_capacity_overlay(tmp):
    source = ranked_insertion_source()
    return write_position_overlay(tmp, source, reserve_ranked_capacity(source.read_text()))


def ranked_incremental_overlay(tmp):
    source = ranked_insertion_source()
    return write_position_overlay(tmp, source, type_ranked_insertion(source.read_text()))


def ranked_first_overlay(tmp):
    source = ranked_insertion_source()
    text = type_ranked_insertion(source.read_text())
    marker = "\t\t\ti := len(top)"
    if text.count(marker) != 1:
        raise ValueError("expected one typed insertion")
    reserve = """
			if i == 0 && k1 == DefaultTokenPostingsRankK1 {
				top = make(rankedTokenPostingsHeap, 0, min(uint64(limit), candidates.Count()))
			}"""
    return write_position_overlay(tmp, source, text.replace(marker, marker + reserve))


def ranked_once_overlay(tmp):
    source = ranked_insertion_source()
    text = type_ranked_insertion(source.read_text())
    marker = "\ttop := rankedTokenPostingsHeap{}"
    if text.count(marker) != 1:
        raise ValueError("expected one ranked heap")
    init = """	var capacity uint64
	if k1 == DefaultTokenPostingsRankK1 {
		capacity = min(uint64(limit), candidates.Count())
	}
	top := make(rankedTokenPostingsHeap, 0, capacity)"""
    return write_position_overlay(tmp, source, text.replace(marker, init))


def ranked_repair_overlay(tmp):
    source = ranked_insertion_source()
    text = type_ranked_insertion(reserve_ranked_capacity(source.read_text()))
    # Init on an empty heap and upward repair from index zero are no-ops.
    # Keep Go's exact child selection even when scores are unordered.
    repair = """			for i := 0; ; {
				child := 2*i + 1
				if child >= len(top) {
					break
				}
				if right := child + 1; right < len(top) && top.Less(right, child) {
					child = right
				}
				if !top.Less(child, i) {
					break
				}
				top.Swap(i, child)
				i = child
			}"""
    for old, new in (('\t"container/heap"\n', ""), ("\theap.Init(&top)\n", ""),
                     ("\t\t\theap.Fix(&top, 0)", repair)):
        if text.count(old) != 1:
            raise ValueError("review ranked repair layout")
        text = text.replace(old, new)
    return write_position_overlay(tmp, source, text)


def ranked_combined_overlay(tmp):
    source = ranked_insertion_source()
    text = type_ranked_insertion(reserve_ranked_capacity(source.read_text()))
    return write_position_overlay(tmp, source, text)


def ranked_heap_overlay(tmp):
    source = bounded_ranked_source()
    text = type_ranked_insertion(source.read_text())
    marker = "\t\t\ttop = append(top, candidate)"
    if text.count(marker) != 1:
        raise ValueError("expected one typed ranked append")
    # Keep the typed sift outside CP4671's finite-score bound.
    bulk = """
			if k1 <= math.MaxUint32 {
				if len(top) == limit {
					heap.Init(&top)
				}
				return true
			}"""
    return write_position_overlay(tmp, source, text.replace(marker, marker + bulk))


def ranked_frequency_overlay(tmp):
    source = ranked_coverage_source()
    fixture = source.with_name("fts031_rank_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "7b20d3ba9cdde697e11dc48453110009d87f1204908f65c4bdf80c8b95bd5ef2":
        raise ValueError("review ranked frequency cases")
    text = source.read_text()
    # Keep document indexing and the exhaustive scoring reference independent.
    compact = text.index("\tfrequencies := make([]uint32, len(tokens))")
    end = text.index("func tokenPostingsDocumentLength", compact)
    helper = """func rankedQueryFrequencies(tokens []string) ([]string, []uint32) {
	sort.Strings(tokens)
	uniqueOnly := true
	for i := 1; i < len(tokens); i++ {
		if tokens[i] == tokens[i-1] {
			uniqueOnly = false
			break
		}
	}
	if uniqueOnly {
		return tokens, nil
	}
""" + text[compact:end]
    text = text.replace(":= tokenPostingsUniqueTokenFrequencies(tokens)", ":= rankedQueryFrequencies(tokens)")
    text = text.replace("\t\tterm := tokenPostingsRankTerm{", """		frequency := uint32(1)
		if queryFrequencies != nil {
			frequency = queryFrequencies[tokenIndex]
		}
		term := tokenPostingsRankTerm{""")
    text = text.replace("tokenPostingsBM25QueryWeight(queryFrequencies[tokenIndex])",
                        "tokenPostingsBM25QueryWeight(frequency)")
    start = text.index("func tokenPostingsUniqueTokenFrequencies")
    return write_position_overlay(tmp, source, text[:start] + helper + text[start:])


def ranked_coverage_source():
    source = ranked_insertion_source()
    fixture = source.with_name("fts207_rank_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "efd6e49ef5b100730aa5e4a294fcd1b9b31cef6a3ea24f6d04248a2118970fd8":
        raise ValueError("review ranked coverage cases")
    return source


def ranked_coverage_overlay(tmp):
    return ranked_union_overlay(tmp, """	if len(terms) > 1 {
		for _, term := range terms {
			if index.termRefRows[term.termID] == uint64(len(index.rows)) {
				candidates = index.postings[term.termID]
				break
			}
		}
	}
""")


def ranked_single_score_overlay(tmp):
    source = ranked_insertion_source()
    text = source.read_text()
    # Keep the original scorer for multi-term queries and the exhaustive reference.
    start = text.index("func tokenPostingsBM25Score(")
    helper = text[start:text.index("\n}", start) + 2].replace("tokenPostingsBM25Score", "rankedSingleScore")
    helper = helper.replace("terms []tokenPostingsRankTerm, queryPositions map[uint32]int", "term tokenPostingsRankTerm")
    helper = helper.replace("queryIndex, exists := queryPositions[termID]\n\t\tif !exists ||",
                            "if termID != term.termID ||").replace("\t\tterm := terms[queryIndex]\n", "")
    call = "tokenPostingsBM25Score(index.rows[row], document, terms, queryPositions, averageLength, k1, b)"
    branch = """var score float64
		if len(terms) == 1 {
			score = rankedSingleScore(index.rows[row], document, terms[0], averageLength, k1, b)
		} else {
			score = """ + call + """
		}"""
    text = text.replace("score := " + call, branch)
    return write_position_overlay(tmp, source, text + "\n" + helper + "\n")


def ranked_borrow_overlay(tmp, *, prepared=None):
    # The only resolved posting is already the union, even when sparse.
    return ranked_union_overlay(tmp, """	for _, term := range terms {
		if len(terms) == 1 || index.termRefRows[term.termID] == uint64(len(index.rows)) {
			candidates = index.postings[term.termID]
			break
		}
	}
""", prepared=prepared)


def ranked_ranges_overlay(tmp):
    source, _ = ranked_sparse_source()
    fixture = source.with_name("fts148_ranges_test.go").read_bytes()
    if hashlib.sha256(fixture).hexdigest() != "35a4888f15807f95cb7c29a4da6c0cdbd863ef3284d4ce2f4997000a9a7cda69":
        raise ValueError("review CP4565 ranked range workloads")
    helper = """
// Only the headers are private. Payloads stay read-only under the ranking lock.
func (index *TokenPostingsIndex) rankedRanges(terms []tokenPostingsRankTerm) RoaringBitmap {
	if len(terms) != 2 {
		return RoaringBitmap{}
	}
	a, b := index.postings[terms[0].termID], index.postings[terms[1].termID]
	left, right := a.containers, b.containers
	if len(left) == 0 || len(right) == 0 {
		return RoaringBitmap{}
	}
	if left[0].key > right[0].key {
		left, right = right, left
	}
	if left[len(left)-1].key >= right[0].key {
		return RoaringBitmap{}
	}
	headers := make([]roaringBitmapContainer, len(left)+len(right))
	copy(headers, left)
	copy(headers[len(left):], right)
	return RoaringBitmap{containers: headers, count: a.Count()+b.Count()}
}
"""
    return ranked_union_overlay(tmp, "\tcandidates = index.rankedRanges(terms)\n", helper)


def ranked_union_overlay(tmp, fast, helper="", *, prepared=None):
    source = ranked_coverage_source()
    text = (source.read_text() if prepared is None else prepared) + helper
    start = text.index("\tfor _, term := range terms {", text.index("candidates := NewRoaringBitmap()"))
    end = text.index("\n\ttop := rankedTokenPostingsHeap{}", start)
    fast += "\tif candidates.Count() == 0 {\n"
    fallback = "".join("\t" + line for line in text[start:end].splitlines(True))
    return write_position_overlay(tmp, source, text[:start] + fast + fallback + "\t}\n" + text[end:])


def ranked_posting_overlay(tmp):
    source = Path("hat/hatDataStructure/chu48_ranked_token_postings_index.go").resolve()
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "9bdc65d04fae1cd83c49e21dad3d8f1658a006863e130a6d576e21a9374dc360":
        raise RuntimeError("review ranked posting inputs against CP4287")
    before, anchor, rest = raw.decode().partition("\tcandidates := NewRoaringBitmap()\n")
    union, heap, after = rest.partition("\n\ttop := rankedTokenPostingsHeap{}")
    if not anchor or not heap or "candidates.Add(row)" not in union:
        raise RuntimeError("missing ranked union")
    # Reuse the immutable posting only under the caller's read lock.
    branch = ("\tif len(terms) == 1 {\n\t\tcandidates = index.postings[terms[0].termID]\n\t} else {\n"
              + "".join("\t" + line for line in union.splitlines(True)) + "\t}\n")
    modified = Path(tmp) / source.name
    modified.write_text(before + anchor + branch + heap + after)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def compact_prefix_overlay(tmp):
    root = Path("hat/hatCache").resolve()
    source = root / "journal_wire.go"
    raw = source.read_bytes()
    fixture = (root / "rpd102_compact_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "734b568c7d05cb71c34dd224ad7ca54770bd399a65c7d10a10666a7f5f745dbd"
            or hashlib.sha256(fixture).hexdigest() != "0104826fae4b85a93bd7f4b7ffb5880027746072473fa18d3138af4a35f9585d"):
        raise RuntimeError("review compact pull inputs against CP4285")
    # Keep the original decoder available to the parity oracle in both builds.
    anchor = "decodeCommandJournalTailCompactBinaryData(data)"
    _, marker, body = fixture.decode().partition("func rpd102Decode(")
    if not marker or raw.decode().count(anchor) != 1:
        raise RuntimeError("missing compact prefix decoder or unique pull call")
    modified = Path(tmp) / source.name
    modified.write_text(raw.decode().replace(anchor, "rpd102Prefix(data)") + "\nfunc rpd102Prefix(" + body)
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={config}"


def entry_cost(output, cell):
    rows = re.findall(r"entry-cost (\w+) (\d+) (\d+)$", output, re.MULTILINE)
    if (len(rows) != 1 or rows[0][0] != cell or
            output.count(f"--- PASS: TestRPD101Entry/{cell} ") != 1):
        raise ValueError(f"invalid entry profile for {cell}")
    return int(rows[0][1]), int(rows[0][2])


def compare_entry_costs():
    baseline = {}

    def inspect(arm, binary, env):
        settings = dict(env, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off", RPD101_ENTRY_COST="1")
        for cell in RPD101_ENTRY.cells:
            result = subprocess.run([binary, "-test.v", f"-test.run=^TestRPD101Entry$/^{cell}$"],
                                    cwd=binary.parent, env=settings, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f"{arm} {cell} profile failed: {result.stdout[-1000:]}")
            sample = entry_cost(result.stdout, cell)
            print(arm, cell, *sample, flush=True)
            if arm == RPD101_ENTRY.baseline:
                baseline[cell] = sample
            elif any(value > limit for value, limit in zip(sample, baseline[cell], strict=True)):
                raise RuntimeError(f"entry allocation growth on {cell}")

    return paired_binaries(RPD101_ENTRY, tail_snapshot_overlay, parity_only=True, inspect_binary=inspect)


def tail_snapshot_overlay(tmp):
    return tail_reservation_overlay(tmp, snapshot=True)


def tail_reservation_overlay(tmp, *, snapshot=False):
    root = Path("hat/hatCache").resolve()
    source = root / "journal_wire.go"
    helper = root / "testdata/rpd101_tail.go"
    target = root / helper.name
    raw = source.read_bytes()
    if (target.exists()
            or hashlib.sha256(raw).hexdigest() != "734b568c7d05cb71c34dd224ad7ca54770bd399a65c7d10a10666a7f5f745dbd"
            or hashlib.sha256(helper.read_bytes()).hexdigest() != "121def1d1d2ae5f03906bbbf7c0d519da4b181b3c063595b581609d72f0c5ff2"):
        raise RuntimeError("review tail inputs against CP4278 before timing")
    anchor = "\twriter := newBinaryFieldWriter(commandJournalTailBinaryMagic, initialCapacity)"
    guard = "\tinitialCapacity = rpd101Capacity(tail, initialCapacity)\n"
    text = raw.decode()
    replacements = {}
    if snapshot:
        codec = root / "journal_format.go"
        if hashlib.sha256(codec.read_bytes()).hexdigest() != "f0036f3aab1491eec76ac7a070cc6475c9ccd43449ecc772bfdf466b86b4a9d9":
            raise RuntimeError("review journal writer against CP4608")
        writer = "writeCommandJournalRequestDirectBinaryFields("
        signature = writer + "writer *binaryFieldWriter, request "
        body = codec.read_text().replace(signature + "CacheCommandRequest", signature + "*CacheCommandRequest")
        body = body.replace(writer + "writer, entry.Request,", writer + "writer, &entry.Request,")
        modified_codec = Path(tmp) / codec.name
        modified_codec.write_text(body)
        replacements[str(codec)] = str(modified_codec)
        text = text.replace(writer + "&writer, record.Request,", writer + "&writer, &record.Request,")
        text = text.replace("for _, record := range tail.Entries {",
                            "for i := range tail.Entries {\n\t\trecord := tail.Entries[i]", 1)
        guard = guard.replace("(tail,", "(&tail,")
        original = helper.read_text()
        helper = Path(tmp) / helper.name
        helper.write_text(original.replace("tail CommandJournalTail", "tail *CommandJournalTail"))
    if raw.decode().count(anchor) != 1:
        raise RuntimeError("expected one journal tail buffer allocation")
    modified = Path(tmp) / source.name
    modified.write_text(text.replace(anchor, guard + anchor, 1))
    config = Path(tmp) / "overlay.json"
    replacements.update({str(source): str(modified), str(target): str(helper)})
    config.write_text(json.dumps({"Replace": replacements}))
    return f"-overlay={config}"


def bitmap_membership_overlay(tmp):
    root = Path("hat/hatSql").resolve()
    source = root / "bitmap_aggregates.go"
    helper = root / "testdata/fts111_membership.go"
    target = root / helper.name
    raw = source.read_bytes()
    if (target.exists()
            or hashlib.sha256(raw).hexdigest() != "79aedf9750a68790bdec4df0d4e884ac3494f5a9e6155ac60d5a09703f8929e1"
            or hashlib.sha256(helper.read_bytes()).hexdigest() != "ac36fb2f00a2c303607b97679cac18a8f38fec44467e33108531af33f3f19b4a"
            or hashlib.sha256((root / "fts111_membership_test.go").read_bytes()).hexdigest() != "e958f214d139822ac843b61e0fafa826614ec6af6958fef366b498bde4305c11"
            or hashlib.sha256((root / "fts111_public_test.go").read_bytes()).hexdigest() != "09d960bebf4275dcbc02d673c5ad4bc2c05d5cfde267f3687ed758b1be20683c"):
        raise RuntimeError("review membership inputs against CP4666 before timing")
    before, case, body = raw.decode().partition('case "BITMAP_CONTAINS":')
    anchor = "\t\tbitmap, null, err := evalSQLBitmapArgument(expr.args[0], group, row)"
    if not case or body.count(anchor) != 1:
        raise RuntimeError("missing unique membership anchor")
    guard = ('\t\tif child := expr.args[0]; expr.args[1].kind == "literal" && child.kind == "func" && len(child.args) == 2 {\n'
             '\t\t\tswitch child.name {\n'
             '\t\t\tcase "BITMAP_AND", "BITMAP_OR", "BITMAP_XOR":\n'
             '\t\t\t\treturn fts111Contains(child, expr.args[1], group, row)\n'
             '\t\t\t}\n\t\t}\n')
    modified = Path(tmp) / source.name
    modified.write_text(before + case + body.replace(anchor, guard + anchor, 1))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified), str(target): str(helper)}}))
    return f"-overlay={config}"


def container_count_overlay(tmp):
    return bitmap_count_overlay(tmp, containers=True)


def multi_count_overlay(tmp):
    overlay = container_count_overlay(tmp)
    fixture = Path("hat/hatSql/fts110_multi_test.go")
    public = fixture.with_name("fts110_public_test.go")
    if (hashlib.sha256(fixture.read_bytes()).hexdigest() != "caa82a512e38715160b93d3b1e559c88524f4c083362eb75f740dee977ddc817"
            or hashlib.sha256(public.read_bytes()).hexdigest() != "c466a3372933b70e757f06e5bd49aa7714c2bd9c53ada122c5633a3abd494d98"):
        raise RuntimeError("review multi-container fixtures against CP4543")
    # Extend the hash-checked CP4541 helper only in the private overlay.
    # Each high key matches once. Bound the new nested visits at 4 x 4.
    helper = Path(tmp) / "fts110_count.go"
    source = helper.read_text()
    for old, new in (
            ("At most one side spans multiple containers.", "Both sides may have up to four containers."),
            ("count = fts110EqualKey", "count += fts110EqualKey"),
            ("return count == 0", "return count == 0 || right.bitmap.ContainerCount() > 1"),
            ("right.bitmap.ContainerCount() <= 1\n",
             "right.bitmap.ContainerCount() <= 1 ||\n"
             "\t\t(left.bitmap.ContainerCount() <= 4 && right.bitmap.ContainerCount() <= 4)\n")):
        if source.count(old) != 1:
            raise RuntimeError("review CP4541 overlay before extending it")
        source = source.replace(old, new)
    helper.write_text(source)
    return overlay


def bitmap_count_overlay(tmp, *, containers=False):
    root = Path("hat/hatSql").resolve()
    source = root / "bitmap_aggregates.go"
    helper = root / "testdata/fts110_count.go"
    target = root / helper.name
    raw = source.read_bytes()
    if (target.exists()
            or hashlib.sha256(raw).hexdigest() != "79aedf9750a68790bdec4df0d4e884ac3494f5a9e6155ac60d5a09703f8929e1"
            or hashlib.sha256(helper.read_bytes()).hexdigest() != "77851ef7df564482e77b841ef26ea7b374e139a341028a0cad4b871b550b832e"
            or hashlib.sha256((root / "fts110_copy_test.go").read_bytes()).hexdigest() != "b043e6f08fd255eeef7aa3d6d43d83b09a8b6c13c8c25391a5ba5b94ea101c0d"):
        raise RuntimeError("review count inputs against CP4665 before timing")
    if containers:
        extra = root / "testdata/fts110_containers.go"
        fixture = root / "fts110_containers_test.go"
        if ((root / extra.name).exists()
                or hashlib.sha256(extra.read_bytes()).hexdigest() != "d2361a0703f0bc72aba00e173b7333a803a4709f83169d0d3643fd732720859d"
                or hashlib.sha256(fixture.read_bytes()).hexdigest() != "92c07efe0652ab1ebd96be2bb853762a16d7df857c9f3a26276d171a42e7f660"):
            raise RuntimeError("review SQL container inputs against CP4541")
        # Reuse the checked operand evaluation and cardinality formulas.
        original = helper.read_text()
        prefix = original[original.index("func fts110Count"):original.index("\t\tvar common")]
        prefix = prefix.replace("left.bitmap.ContainerCount() == 1 && right.bitmap.ContainerCount() == 1",
                                "left.bitmap.ContainerCount() <= 1 || right.bitmap.ContainerCount() <= 1")
        formulas = original[original.index("\t\t\tsum :="):original.index("\n\t\t}\n\t}\n\treturn int64(sqlCombine")]
        fallback = original[original.rindex("\treturn int64(sqlCombine"):]
        helper = Path(tmp) / target.name
        helper.write_text(extra.read_text() + "\n" + prefix + "\t\tcommon := fts110Common(left, right)\n"
                          + formulas + "\n\t}\n" + fallback)
    anchor = "\t\tbitmap, null, err := evalSQLBitmapArgument(expr.args[0], group, row)"
    guard = ('\t\tif child := expr.args[0]; child.kind == "func" && len(child.args) == 2 {\n'
             '\t\t\tswitch child.name {\n'
             '\t\t\tcase "BITMAP_AND", "BITMAP_OR", "BITMAP_XOR":\n'
             '\t\t\t\treturn fts110Count(child, group, row)\n'
             '\t\t\t}\n\t\t}\n')
    modified = Path(tmp) / source.name
    modified.write_text(raw.decode().replace(anchor, guard + anchor, 1))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified), str(target): str(helper)}}))
    return f"-overlay={config}"


def unary_union_overlay(tmp):
    source = Path("hat/hatDataStructure/tr026_bitmap_index.go").resolve()
    inputs = {
        source: "ad6e72bb995c6565c0906c2a4661a372bd590b1f1c0bcc690c679e8c91de44a0",
        source.with_name("roaring.go"): "c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112",
        source.with_name("fts109_public_test.go"): "a59b4ec1b48aef2c848e9c4e3aff1d7766e5623b4879b5b88906494ed5173d81",
    }
    if any(hashlib.sha256(path.read_bytes()).hexdigest() != digest for path, digest in inputs.items()):
        raise RuntimeError("review unary union inputs against CP4555")
    anchor = ("func (index *BitmapIndex[K]) Union(keys ...K) RoaringBitmap {\n"
              "\tresult := NewRoaringBitmap()\n"
              "\tif index == nil || index.buckets == nil {\n\t\treturn result\n\t}\n")
    text = source.read_text()
    if text.count(anchor) != 1:
        raise RuntimeError("missing unique BitmapIndex.Union anchor")
    body = """	if len(keys) == 1 {
		if copied := index.cloneUnary(keys); copied.containers != nil {
			return copied
		}
	}
"""
    helper = """
func (index *BitmapIndex[K]) cloneUnary(keys []K) RoaringBitmap {
	src := index.buckets[keys[0]]
	for i := range src.containers {
		c := &src.containers[i]
		if c.bits != nil && c.cardinality <= roaringBitmapArrayMaxSize {
			return RoaringBitmap{}
		}
	}
	return CloneRoaringBitmap(src)
}
"""
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + body) + helper)


def disjoint_union_overlay(tmp):
    source = Path("hat/hatDataStructure/tr026_bitmap_index.go").resolve()
    inputs = {
        source: "ad6e72bb995c6565c0906c2a4661a372bd590b1f1c0bcc690c679e8c91de44a0",
        source.with_name("roaring.go"): "c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112",
        source.with_name("fts109_mixed_test.go"): "5273b2199090cc72741d6614d8e388bf8c2d0a7282bd14533a246781d3bc711d",
        source.with_name("fts109_disjoint_test.go"): "e28fc74f9aecc5ece07665b00fb0bee23a9e537f2b64ab26d3a12e41ca3ec1fa",
    }
    if any(hashlib.sha256(path.read_bytes()).hexdigest() != digest for path, digest in inputs.items()):
        raise RuntimeError("review disjoint union inputs against CP4552")
    anchor = ("func (index *BitmapIndex[K]) Union(keys ...K) RoaringBitmap {\n"
              "\tresult := NewRoaringBitmap()\n"
              "\tif index == nil || index.buckets == nil {\n\t\treturn result\n\t}\n")
    text = source.read_text()
    if text.count(anchor) != 1:
        raise RuntimeError("missing unique BitmapIndex.Union anchor")
    body = """	if len(keys) == 2 {
		if copied := index.copyDisjointRanges(keys); copied.containers != nil {
			return copied
		}
	}
"""
    helper = """
func (index *BitmapIndex[K]) copyDisjointRanges(keys []K) (out RoaringBitmap) {
	a, b := index.buckets[keys[0]].containers, index.buckets[keys[1]].containers
	if len(a) == 0 || len(b) == 0 {
		return out
	}
	if a[0].key > b[0].key {
		a, b = b, a
	}
	if a[len(a)-1].key >= b[0].key {
		return out
	}
	// A retained dense container can rebuild as sparse after deletion.
	for _, part := range [][]roaringBitmapContainer{a, b} {
		for i := range part {
			c := &part[i]
			if c.bits != nil && c.cardinality <= roaringBitmapArrayMaxSize {
				return out
			}
		}
	}
	out.containers = make([]roaringBitmapContainer, len(a)+len(b))
	copy(out.containers, a)
	copy(out.containers[len(a):], b)
	for i := range out.containers {
		c := &out.containers[i]
		if c.bits != nil {
			words := *c.bits
			c.bits = &words
		} else {
			c.values = append([]uint16(nil), c.values...)
		}
		out.count += uint64(c.cardinality)
	}
	return out
}
"""
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + body) + helper)


def mixed_union_overlay(tmp):
    source = Path("hat/hatDataStructure/tr026_bitmap_index.go").resolve()
    raw = source.read_bytes()
    fixture = source.with_name("fts109_mixed_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "ad6e72bb995c6565c0906c2a4661a372bd590b1f1c0bcc690c679e8c91de44a0"
            or hashlib.sha256(fixture).hexdigest() != "5273b2199090cc72741d6614d8e388bf8c2d0a7282bd14533a246781d3bc711d"):
        raise RuntimeError("review mixed union inputs against CP4552")
    anchor = "func (index *BitmapIndex[K]) Union(keys ...K) RoaringBitmap {\n"
    text = raw.decode()
    if text.count(anchor) != 1:
        raise RuntimeError("missing unique BitmapIndex.Union anchor")
    body = """	if index != nil && index.buckets != nil && len(keys) == 2 {
		a, b := index.buckets[keys[0]], index.buckets[keys[1]]
		if len(a.containers) == 1 && len(b.containers) == 1 {
			if a.containers[0].bits == nil {
				a, b = b, a
			}
			x, y := a.containers[0], b.containers[0]
			// A retained dense bucket below promotion can rebuild as sparse.
			if x.key == y.key && x.bits != nil && y.bits == nil && x.cardinality > roaringBitmapArrayMaxSize {
				result := CloneRoaringBitmap(a)
				for _, low := range y.values {
					if result.containers[0].add(low) {
						result.count++
					}
				}
				return result
			}
		}
	}
"""
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + body))


def dense_union_overlay(tmp):
    """Keep dense pair scratch out of the row replay caller."""
    root = Path("hat/hatDataStructure").resolve()
    source = root / "tr026_bitmap_index.go"
    raw = source.read_bytes()
    fixture = (root / "fts109_dense_union_test.go").read_bytes()
    if (hashlib.sha256(raw).hexdigest() != "ad6e72bb995c6565c0906c2a4661a372bd590b1f1c0bcc690c679e8c91de44a0"
            or hashlib.sha256(fixture).hexdigest() != "e5c96aaa358bcb99b39c1d21cb768f2d6ee8e7877b352e7a786b64522f02ee0c"):
        raise RuntimeError("review dense union inputs against CP4553 before timing")
    body = fixture.decode().split(" RoaringBitmap {\n", 1)[1].split("\treturn index.Union(keys...)", 1)[0]
    body = body.replace("x, y := a.containers[0], b.containers[0]", "x, y := &a.containers[0], &b.containers[0]")
    helper = ("\nfunc (index *BitmapIndex[K]) unionDensePair(keys []K) RoaringBitmap {\n"
              + body + "\treturn RoaringBitmap{}\n}\n")
    anchor = ("func (index *BitmapIndex[K]) Union(keys ...K) RoaringBitmap {\n"
              "\tresult := NewRoaringBitmap()\n"
              "\tif index == nil || index.buckets == nil {\n\t\treturn result\n\t}\n")
    dispatch = """	if len(keys) == 2 {
		if merged := index.unionDensePair(keys); merged.containers != nil {
			return merged
		}
	}
"""
    text = raw.decode()
    if text.count(anchor) != 1:
        raise RuntimeError("missing unique BitmapIndex.Union anchor")
    return write_position_overlay(tmp, source, text.replace(anchor, anchor + dispatch) + helper)


def dense_range_overlay(tmp):
    root = Path("hat/hatDataStructure").resolve()
    source = root / "roaring.go"
    helper = root / "testdata/fts104_range.go"
    target = root / helper.name
    raw = source.read_bytes()
    if (target.exists()
            or hashlib.sha256(raw).hexdigest() != "c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112"
            or hashlib.sha256(helper.read_bytes()).hexdigest() != "92d445736fdd3b7de1eaf0244469261a7db1fc3b72b0bc9d03cf2c22e7e614a3"):
        raise RuntimeError("review dense range inputs against CP4270 before timing")
    anchor = "\tadded := 0"
    guard = "\tif len(values) >= roaringBitmapArrayMaxSize && bitmap.fts104Build(value, values) { return len(values)+1 }\n"
    modified = Path(tmp) / source.name
    modified.write_text(raw.decode().replace(anchor, guard + anchor, 1))
    config = Path(tmp) / "overlay.json"
    config.write_text(json.dumps({"Replace": {str(source): str(modified), str(target): str(helper)}}))
    return f"-overlay={config}"


def segment_overlay(tmp):
    source = Path("hat/hatJournal/journal.go").resolve()
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != "03ff35f45a8c2d3426f9da31b8b87dcd299b98e5f20fe6e1d647fe2d436f5f88":
        raise RuntimeError("review segment descriptor changes before rebuilding")
    text = raw.decode()
    text = text[:text.index("type segment struct")] + text[text.index("// Segment identifies"):]
    # The public API returns a non-nil empty slice even when the directory is absent.
    start = text.index("\tout := make([]Segment, len(segments))")
    result = "\tif segments == nil {\n\t\treturn []Segment{}, nil\n\t}\n\treturn segments, nil"
    text = text[:start] + result + text[text.index("\n}", start):]
    text = text.replace("[]segment", "[]Segment").replace("segment{", "Segment{")
    text = text.replace("bounds segment,", "bounds Segment,")
    for field in ("path", "start", "end", "compression"):
        text = text.replace("." + field, "." + field.title())
        text = text.replace(field + ": ", field.title() + ": ")
    modified = Path(tmp) / source.name
    modified.write_text(text)
    overlay = Path(tmp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={overlay}"


def replay_resources(cell, left, right):
    # CP4261 requires 90% of the reserved slot bytes back on misses.
    slots = {"missingPrefix": 1000, "missingSpace": 10000, "atTail": 1000}.get(cell, 0)
    saved = median(row[0] for row in left) - median(row[0] for row in right)
    return (saved >= slots * 224 * 9 / 10
            and median(row[1] for row in right) <= median(row[1] for row in left))


def no_heap_growth(_cell, left, right):
    return all(median(row[i] for row in right) <= median(row[i] for row in left) for i in (0, 1))


def journal_sites(output, cell):
    totals = re.findall(r"journal-total (\S+) (\d+) (\d+)$", output, re.M)
    sites = {}
    for size, path in re.findall(r"journal-site (\d+) (.+)$", output, re.M):
        sites[path] = sites.get(path, 0) + int(size)
    if (output.count("--- PASS: TestJournalAllocationSites ") != 1 or len(totals) != 1
            or totals[0][:2] != (cell, "128") or not sites or sum(sites.values()) > int(totals[0][2])):
        raise ValueError(f"invalid journal profile for {cell}")
    return int(totals[0][2]), sites


def compare_journal_sites():
    profiles = {}

    def inspect(arm, binary, env):
        for cell in JRN003.cells:
            settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1",
                            GOGC="off", GOMEMLIMIT="off", JOURNAL_PROFILE=cell)
            result = subprocess.run([binary, "-test.v", "-test.run=^TestJournalAllocationSites$"],
                                    cwd=binary.parent, env=settings, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f"{arm} {cell} profile failed: {result.stdout[-1000:]}")
            total, sites = journal_sites(result.stdout, cell)
            print(arm, cell, "process", total, "untagged", total - sum(sites.values()), flush=True)
            if arm == JRN003.baseline:
                profiles[cell] = sites
                continue
            base = profiles[cell]
            for path in sorted(base.keys() | sites.keys()):
                delta = sites.get(path, 0) - base.get(path, 0)
                if delta:
                    print(cell, "delta", delta, path, flush=True)

    paired_binaries(replace(JRN003, candidate="unchanged"), journal_control_overlay,
                    parity_only=True, inspect_binary=inspect)


def journal_control_overlay(tmp):
    config = Path(tmp) / "unchanged.json"
    config.write_text(json.dumps({"Replace": {}}))
    return f"-overlay={config}"


def journal_batch_match(_cell, left, right):
    # Match the integer per-operation metrics reported by Go benchmarks.
    return len(left) == len(right) == 10 and all(
        (a // 64, x // 64) == (b // 64, y // 64)
        for (a, x), (b, y) in zip(left, right, strict=True))


def journal_resources(spec):
    if spec not in (JRN001, JRN003):
        raise ValueError("expected direct iteration or fixed record size")

    def check(cell, left, right):
        size, count = JOURNAL_SAVINGS[spec.benchmark] if cell in ("many", "late") else (0, 0)
        return all(a - b >= size and x - y >= count
                   for (a, x), (b, y) in zip(left, right, strict=True))

    return check


def segment_resources(cell, left, right):
    count = max(0, int(cell))
    saved = median(row[0] for row in left) - median(row[0] for row in right)
    fewer = median(row[1] for row in left) - median(row[1] for row in right)
    return saved >= count * 48 * 0.9 and fewer >= int(count > 0)


def range_resources(cell, left, right):
    dense = cell in FTS104_TARGETS
    saved = median(row[0] for row in left) - median(row[0] for row in right)
    fewer = median(row[1] for row in left) - median(row[1] for row in right)
    return saved >= (1 if dense else 0) and fewer >= (14 if dense else 0)


def cost_samples(output, cell, label, test):
    rows = re.findall(rf"{label}-cost (\S+) (\d+) (\d+) (\d+)$", output, re.MULTILINE)
    if (output.count(f"--- PASS: {test} ") != 1 or len(rows) != 10
            or any(name != cell or int(index) != i for i, (name, index, _, _) in enumerate(rows))):
        raise ValueError(f"invalid {label} costs for {cell}")
    return [(int(size), int(count)) for _, _, size, count in rows]


def compare_costs(spec, overlay, variable, label, test, resources, *, inspect_binary=None):
    samples = {}

    def inspect(arm, binary, env):
        if inspect_binary is not None:
            inspect_binary(arm, binary, env)
        for cell in spec.cells:
            settings = dict(env, GOMAXPROCS="1", GOGC="off", GOMEMLIMIT="off")
            settings[variable] = cell
            result = subprocess.run([binary, "-test.v", f"-test.run=^{test}$"],
                                    cwd=binary.parent, env=settings, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f"{arm} {cell} profile failed: {result.stdout[-1000:]}")
            rows = cost_samples(result.stdout, cell, label, test)
            samples[arm, cell] = rows
            print(arm, cell, *(f"{size}/{count}" for size, count in rows), flush=True)

    paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    arms = tuple(CALL_VARIANTS) if spec.benchmark == "BenchmarkFTS087Call" else (spec.candidate,)
    failed = [(arm, cell) for arm in arms for cell in spec.cells
              if not resources(cell, samples[spec.baseline, cell], samples[arm, cell])]
    if failed:
        raise RuntimeError(f"{label} heap gate failed: {failed}")


def replay_overlay(tmp):
    source = Path("hat/hatCache/journal_segments.go").resolve()
    text = source.read_text()
    start = text.index("func readCommandJournalKeyTailSetWithEncryption(")
    end = text.index("\n}", start)
    body = text[start:end]
    reserve = "\t\ttail.Entries = make([]CommandJournalRecord, 0, limit)\n"
    append = "\t\ttail.Entries = append(tail.Entries,"
    if body.count(reserve) != 1 or body.count(append) != 1 or body.index(reserve) > body.index(append):
        raise RuntimeError("unexpected filtered replay layout")
    lazy = "\t\tif limit > 0 && len(tail.Entries) == 0 {\n\t" + reserve + "\t\t}\n"
    modified = Path(tmp) / source.name
    modified.write_text(text[:start] + body.replace(reserve, "").replace(append, lazy + append) + text[end:])
    overlay = Path(tmp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={overlay}"


def audit_overlay(tmp):
    source = Path("hat/hatAudit/audit.go").resolve()
    text = source.read_text()
    marker = "if logger.writer != nil {"
    if text.count(marker) != 1:
        raise RuntimeError("unexpected audit writer layout")
    modified = Path(tmp) / "audit.go"
    modified.write_text(text.replace(marker, marker + """
        if len(logger.sinks) == 0 { return json.NewEncoder(logger.writer).Encode(event) }"""))
    overlay = Path(tmp) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(source): str(modified)}}))
    return f"-overlay={overlay}"


def trigram_four_overlay(tmp):
    return trigram_overlay(tmp, packed=True)


def trigram_overlay(tmp, *, packed=False):
    root = Path("hat/hatSql").resolve()
    source = root / "query.go"
    target = root / "fts082_reuse.go"
    text = source.read_text()
    signature = "func sqlColumnarStringNGramMaterialize("
    call = "filters[segmentIndex].MayContainSubstring(literal)"
    if target.exists() or text.count(signature) != 1 or text.count(call) != 1:
        raise RuntimeError("unexpected trigram layout")
    pos = text.index("\n", text.index(signature))
    if not text[:pos].endswith("{") or text.index(call) < pos:
        raise RuntimeError("unexpected trigram materializer")
    modified = Path(tmp) / "query.go"
    modified.write_text(text[:pos] + "\n\tvar probes fts082Probes" +
                        text[pos:].replace(call, "probes.mayContain(&filters[segmentIndex], literal)"))
    overlay = Path(tmp) / "overlay.json"
    helper = "fts082_four.go" if packed else target.name
    files = {str(source): str(modified), str(target): str(root / "testdata" / helper)}
    if packed:
        test = root / "fts082_four_test.go"
        if test.exists():
            raise RuntimeError("unexpected packed probe test")
        files[str(test)] = str(root / "testdata" / test.name)
    overlay.write_text(json.dumps({"Replace": files}))
    return f"-overlay={overlay}"


def audit_run(parity_only=False):
    return paired_binaries(RPD061, audit_overlay, parity_only)


def compact_run(mode):
    if mode == "paired":
        raise RuntimeError("RPD-132 timing closed by CP4311 after retained heap regression")
    return paired_binaries(RPD132, compact_reader_overlay, True, mode == "race", heap=mode == "heap")


def compact_heap_sample(output, mode):
    lines = [line for line in output.splitlines() if "RPD132-heap " in line]
    match = re.fullmatch(r".*RPD132-heap (cold|concurrent) startup=(\d+) held=(\d+) released=(\d+)",
                         lines[0]) if len(lines) == 1 else None
    if (not match or match[1] != mode or int(match[2]) == 0
            or int(match[3]) < 12288 * (8 if mode == "concurrent" else 1)
            or "--- PASS: TestCompactReadRetainedHeap " not in output):
        raise ValueError("missing or invalid compact heap observation")
    return tuple(map(int, match.groups()[1:]))


def compact_heap_passes(pairs):
    return len(pairs) == 8 and all(all(y <= x for x, y in zip(a, b, strict=True)) for a, b in pairs)


def compact_heap(commands, tmp, env):
    # One process per observation. Never collect timing under heap profiling.
    passed = True
    for mode in ("cold", "concurrent"):
        settings = dict(env, RPD132_HEAP=mode, GOMAXPROCS="4", GODEBUG="memprofilerate=1")
        pairs = []
        for step in range(8):
            observations = {}
            order = ("primary", RPD132.candidate)
            for arm in (order if step % 2 == 0 else order[::-1]):
                result = subprocess.run([commands[arm], "-test.v", "-test.cpu=4",
                                         "-test.run=^TestCompactReadRetainedHeap$"],
                                        cwd=tmp, env=settings, text=True, stdout=subprocess.PIPE)
                if result.returncode:
                    print(result.stdout)
                    result.check_returncode()
                observations[arm] = compact_heap_sample(result.stdout, mode)
            pairs.append(tuple(observations[arm] for arm in order))
        print(mode, "primary/candidate startup,held,released", pairs, flush=True)
        if not compact_heap_passes(pairs):
            print(mode, "retained heap regression", flush=True)
            passed = False
    return passed


def busy_fraction(cpu, before, after):
    if cpu not in before or cpu not in after:
        raise ValueError("missing CPU counters")
    total = after[cpu][0] - before[cpu][0]
    idle = after[cpu][1] - before[cpu][1]
    if total <= 0 or not 0 <= idle <= total:
        raise ValueError("invalid CPU counters")
    return (total - idle) / total


def rank_cores(topology, samples, intervals=3):
    if intervals not in (3, 12) or len(samples) != intervals + 1:
        raise RuntimeError("incomplete core observation window")
    choices = []
    for cpu, threads in topology.items():
        if cpu not in threads:
            continue
        try:
            loads = [busy_fraction(thread, a, b) for thread in threads
                     for a, b in zip(samples, samples[1:])]
        except ValueError:
            continue
        if max(loads) <= 0.05:
            choices.append((max(loads), sum(loads) / len(loads), cpu))
    if not choices:
        raise RuntimeError("no physical core below the activity ceiling")
    peak, mean, cpu = min(choices)
    siblings = tuple(thread for thread in topology[cpu] if thread != cpu)
    return cpu, siblings, {"peak": peak, "mean": mean}


def select_quiet_core(intervals=3, *, windows=1):
    topology = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings")
        mask = int(path.read_text().strip().replace(",", ""), 16)
        topology[cpu] = tuple(i for i in range(mask.bit_length()) if mask & (1 << i))
    stops = []
    for _ in range(windows):
        samples = [read_proc_stat_cpu_times()]
        for interval in range(1, intervals + 1):
            time.sleep(0.5)
            try:
                check_host()
            except RunnableSpike as spike:
                if windows == 1:
                    raise
                stops.append([interval, spike.runnable])
                break
            samples.append(read_proc_stat_cpu_times())
        else:
            cpu, siblings, usage = rank_cores(topology, samples, intervals)
            if windows > 1:
                usage["runnable_stops"] = stops
            return cpu, siblings, usage
    raise RuntimeError(f"host gate closed after {windows} windows: {stops}")


SIBLING_BUSY_LIMIT = 0.05


def sibling_monitor(siblings, check):
    before = read_proc_stat_cpu_times()

    def sample():
        nonlocal before
        host_sample = check()
        after = read_proc_stat_cpu_times()
        peak = max((busy_fraction(cpu, before, after) for cpu in siblings), default=0)
        if peak > SIBLING_BUSY_LIMIT:
            raise RuntimeError(f"sibling activity above 5%: {peak:.6f}")
        before = after
        return dict(host_sample, sibling_busy=peak)

    return sample


def subscription_run(mode):
    if mode == "paired":
        raise RuntimeError("SUB001 schedule 001 closed by CP4374")
    if mode == "paired-002":
        spec = replace(SUB001, quiet_core=True, core_intervals=12, duration="fixed",
                       iterations=(1024, 1024, 131072, 16384, 16384, 16384, 16384, 2097152),
                       receipt=Path("recovery-artifacts/sub001-002/controls.jsonl"))
        return paired_binaries(spec, subscription_overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown subscription mode")
    return paired_binaries(SUB001, subscription_overlay, True, mode == "race")


def search_run(base, overlay, mode):
    if mode == "paired":
        raise RuntimeError(f"{base.benchmark} schedule 001 closed before CP4400")
    if base == FTS135:
        if mode not in ("parity", "race", "paired-002"):
            raise ValueError("unknown CONTAINS mode")
        spec = replace(base, required=base.required + ("FTS135Preparation",),
                       receipt=Path("recovery-artifacts/fts135-002/controls.jsonl"),
                       duration="fixed", quiet_core=True, core_intervals=12, wait_after_build=True,
                       iterations=(2048, 256, 256, 256, 2048, 2048, 256, 8192))
        if mode == "paired-002":
            return paired_binaries(spec, overlay)
        return paired_binaries(spec, overlay, True, mode == "race")
    classes = base == FTS151
    if classes:
        callers = ("FTS159Boundaries", "CHU13PhrasePostingsIndexMatchesContiguousNormalizedTokens",
                   "CHU48RankedTokenPostingsIndexScoreOrder")
        base = replace(base, required=base.required + callers,
                       test_pattern=base.test_pattern.replace("FTS151", "FTS151|FTS159Boundaries|"
                                                             "CHU13PhrasePostingsIndex|CHU48RankedTokenPostingsIndex"))
    if mode == "paired-002":
        directory = base.receipt.parent
        if not directory.name.endswith("-001"):
            raise ValueError("expected a schedule 001 base")
        receipt = directory.with_name(directory.name[:-3] + "002") / base.receipt.name
        spec = replace(base, duration="500ms", quiet_core=True, core_intervals=12, receipt=receipt)
        if base == FTS147:
            counts = {"single": 65536, "sparse": 1048576}
            spec = replace(spec, duration="fixed", wait_after_build=True,
                           iterations=tuple(counts.get(cell, 4096) for cell in base.cells))
        elif classes:
            counts = {"short": 8388608, "latin": 131072, "unicode": 131072, "broken": 262144}
            spec = replace(spec, duration="fixed", wait_after_build=True,
                           iterations=tuple(counts.get(cell, 524288) for cell in base.cells))
        return paired_binaries(spec, overlay)
    if mode not in ("parity", "race"):
        raise ValueError("unknown search mode")
    return paired_binaries(base, overlay, True, mode == "race")


def bloom_run(mode):
    if mode == "paired":
        raise RuntimeError("RPD-197 schedule 001 closed by CP4350")
    if mode == "paired-002":
        spec = replace(RPD197, duration="1s", quiet_core=True,
                       receipt=Path("recovery-artifacts/rpd197-002/controls.jsonl"))
        return paired_binaries(spec, bloom_restore_overlay)
    return paired_binaries(RPD197, bloom_restore_overlay, True, mode == "race")


def capture_header_run(mode):
    if mode == "paired":
        raise RuntimeError("RPD-167 timing closed by CP4327 after two constructor heap mismatches")
    if mode == "paired-002":
        spec = replace(RPD167, duration="500ms",
                       receipt=Path("recovery-artifacts/rpd167-002/controls.jsonl"))
        return paired_binaries(spec, capture_header_overlay)
    return paired_binaries(RPD167, capture_header_overlay, True, mode == "race", heap=mode == "heap")


def spool_run(mode):
    if mode == "paired":
        raise RuntimeError("RPD-149 timing closed by CP4317 after spool buffer retention regression")
    return paired_binaries(RPD149, spool_overlay, True, mode == "race", heap=mode == "heap")


def spool_sample(output):
    lines = [line for line in output.splitlines() if "RPD149-heap " in line]
    match = re.fullmatch(r".*RPD149-heap capture=(\d+) ingest=(\d+) released=(\d+) buffers=(\d+),(\d+),(\d+)",
                         lines[0]) if len(lines) == 1 else None
    if not match or "--- PASS: TestPebbleSpoolHeap " not in output:
        raise ValueError("missing spool heap observation")
    values = tuple(map(int, match.groups()))
    capture, ingest, released, initial, held, final = values
    if (initial != 4 * 65536 or capture <= initial or ingest <= held or released < final
            or any(n > initial or n % 65536 for n in (held, final))):
        raise ValueError("invalid spool buffer counts")
    return values


def replay_key_sample(output, shape):
    lines = [line for line in output.splitlines() if "RPD150-profile " in line]
    match = re.fullmatch(rf".*RPD150-profile {re.escape(shape)} allocated=(\d+) held=(\d+) released=(\d+)",
                         lines[0]) if len(lines) == 1 else None
    if not match:
        raise ValueError("missing or duplicate key profile")
    allocated, held, released = map(int, match.groups())
    if not 0 < held <= allocated or released:
        raise ValueError("invalid replay allocation or retention")
    return allocated, held, released


def replay_key_profiles():
    results = {}

    def inspect(arm, binary, env):
        settings = dict(env, GODEBUG="memprofilerate=1", GOMAXPROCS="1", RPD150_PROFILE="keys")
        for shape in ("ascending", "descending", "crossing"):
            output = subprocess.check_output(
                [binary, "-test.v", "-test.cpu=1", "-test.run=^TestRPD150VariableKeys$/^" + shape + "$"],
                env=settings, cwd=binary.parent, text=True)
            sample = replay_key_sample(output, shape)
            print(arm, shape, "allocated/held/released", *sample, flush=True)
            if results.setdefault((arm, shape), sample) != sample:
                raise RuntimeError("unchanged replay profile drift")

    for spec, overlay in ((RPD150, metadata_overlay), (RPD150SPARE, spare_metadata_overlay)):
        paired_binaries(spec, overlay, parity_only=True, inspect_binary=inspect)
    for shape in ("ascending", "descending", "crossing"):
        primary, exact, spare = (results[arm, shape] for arm in ("primary", "metadata", "spare"))
        if any(not c <= b <= a for a, b, c in zip(primary, exact, spare, strict=True)):
            raise RuntimeError(f"replay memory regression on {shape}")
    if results["spare", "ascending"][0] >= results["metadata", "ascending"][0]:
        raise RuntimeError("no byte savings on growing keys")


def spool_heap(commands, tmp, env, spec=RPD149):
    settings = dict(env, RPD149_HEAP="concurrent", GOMAXPROCS="4", GODEBUG="memprofilerate=1")
    pairs = []
    order = ("primary", spec.candidate)
    for step in range(8):
        observations = {}
        for arm in (order if step % 2 == 0 else order[::-1]):
            result = subprocess.run([commands[arm], "-test.v", "-test.cpu=4",
                                     "-test.run=^TestPebbleSpoolHeap$", "-test.timeout=90s"],
                                    cwd=tmp, env=settings, text=True, stdout=subprocess.PIPE)
            if result.returncode:
                print(result.stdout)
                result.check_returncode()
            observations[arm] = spool_sample(result.stdout)
        pairs.append(tuple(observations[arm] for arm in order))
        print("spool pair", step + 1, pairs[-1], flush=True)
    if not compact_heap_passes(pairs):
        print(spec.candidate, "spool heap gate failed", flush=True)
        return False
    return True


CONFIGURED_CACHE_BENCHMARKS = frozenset((
    "BenchmarkParquetCombined",
    "BenchmarkParquetBlock",
    "BenchmarkParquetText",
    "BenchmarkArrowReserve",
    "BenchmarkSQLScope",
    "BenchmarkSQLLateralScope",
    "BenchmarkSQLRecursiveScope",
    "BenchmarkSQLRecursiveSeed",
    "BenchmarkSQLRecursiveMapped",
    "BenchmarkSQLTypedHit",
    "BenchmarkSQLParallelProjection",
    *SQL_GROUP_BENCHMARKS,
    "BenchmarkCombinedCSV",
    "BenchmarkRegisterLookup",
    CSV_SNAPSHOT.benchmark,
    FTS147SPARSE.benchmark, FTS147BOUND.benchmark,
    FTS150DELAY.benchmark,
    FTS147BLOCKS.benchmark, *JOURNAL_SAVINGS,
    "BenchmarkFTS087Call",
    RPD101.benchmark, RPD101_ENTRY.benchmark, RPD066.benchmark, RPD061.benchmark, SEGMENTS.benchmark,
    SQL_COMPOSITE.benchmark,
    SQL_POSTING.benchmark, SQL_POSITION.benchmark, SQL_UNION.benchmark,
    FTS081.benchmark, FTS082.benchmark, FTS104.benchmark, FTS109MIXED.benchmark, FTS109DISJOINT.benchmark, FTS109UNARY.benchmark,
    FTS110.benchmark, FTS111.benchmark,
    RPD207BOOL.benchmark,
    PREFIX_SCAN.benchmark, RPD159.benchmark,
    FTS207FLOOR.benchmark, FTS207BOUND.benchmark, RPD203.benchmark, RPD204.benchmark, RPD204COMPACT.benchmark, RPD207.benchmark, RPD207CARRY.benchmark, RPD208.benchmark, RPD208WIDE.benchmark, FTS209.benchmark, RPD147TERMINAL.benchmark, RPD205.benchmark, FTS204.benchmark,
    "BenchmarkCHU13Scratch", "BenchmarkCHU13QueryPlan", "BenchmarkCHU13MissPlan", "BenchmarkCHU13EdgePlan",
    RPD149.benchmark, RPD167.benchmark, KEY_PRIMARY.benchmark, MERGE_SAVE.benchmark,
    FTS114.benchmark, FTS208.benchmark, FTS147.benchmark, FTS147RANK.benchmark, FTS148.benchmark, FTS149.benchmark, FTS151.benchmark, FTS159.benchmark,
    FTS112.benchmark, FTS113.benchmark, FTS150.benchmark, FTS148PLAN.benchmark, FTS147PLAN.benchmark, FTS147GROUPPLAN.benchmark,
    FTS122.benchmark, FTS123.benchmark, FTS142.benchmark,
    TR023G.benchmark, FTS194.benchmark, FTS195.benchmark, RPD202.benchmark, RPD202D.benchmark,
    FTS127.benchmark, FTS128.benchmark, FTS129.benchmark, FTS133.benchmark,
    FTS031.benchmark, FTS031LONG.benchmark, FTS134.benchmark, FTS135.benchmark, FTS143.benchmark, FTS146.benchmark,
    FTS153.benchmark, FTS160.benchmark, FTS173.benchmark, FTS179.benchmark,
    SUB001.benchmark, BITMAP.benchmark, TR31.benchmark, IP_JSON.benchmark, ENTRIES.benchmark,
))


def build_cache(spec, private):
    if spec.benchmark not in CONFIGURED_CACHE_BENCHMARKS:
        return private
    try:
        path = Path(subprocess.check_output(["go", "env", "GOCACHE"], text=True).strip())
        if path.is_absolute() and path.is_dir() and os.access(path, os.W_OK | os.X_OK):
            return str(path)
    except (OSError, subprocess.CalledProcessError):
        pass
    return private


def screened_cpu(spec, metadata):
    options = {"windows": spec.core_windows} if spec.core_windows > 1 else {}
    cpu, siblings, usage = select_quiet_core(spec.core_intervals, **options)
    metadata.update(core_intervals=spec.core_intervals, siblings=siblings,
                    selection=usage, duration=spec.duration)
    if spec.iterations:
        metadata["iterations"] = dict(zip(spec.cells, spec.iterations, strict=True))
    return cpu, "physical-core-peak"


def ranked_preflight():
    """Check current conditions only. Never substitute this for the postbuild screen."""
    for path in (FTS205.receipt, FTS205.receipt.with_name("comparison.jsonl")):
        if path.exists():
            raise FileExistsError(path)
    info = dict(initial=check_host())
    cpu, method = screened_cpu(FTS205, info)
    return dict(info, cpu=cpu, method=method)


def check_sql_growth_timing(spec):
    for plan, checkpoint in ((SQL_PARTS, "CP4599"), (SQL_ROW, "CP4600")):
        if (spec.benchmark, spec.candidate) == (plan.benchmark, plan.candidate):
            raise RuntimeError(f"{checkpoint} closed {plan.candidate} timing for posting growth stack regression")


def check_journal_timing(spec):
    if (spec.benchmark, spec.candidate) == (JRN004.benchmark, JRN004.candidate):
        raise RuntimeError("CP4625 closed JRN004 physical timing for 8 B scan frame growth")
    if (spec.benchmark, spec.candidate) == (JRN002.benchmark, JRN002.candidate):
        raise RuntimeError("CP4621 closed JRN002 shared timing for 40 B segmented scan stack growth")


def check_call_timing(spec, overlay):
    if spec in CALL_DIRECT.values() and overlay is call_direct_overlay:
        return
    if spec.benchmark == "BenchmarkFTS087Call" and spec.candidate in ("prepared", "bound", "combined"):
        raise RuntimeError(f"CP4619 closed CALL {spec.candidate} timing for suggestion stack growth")


def paired_binaries(spec, overlay, parity_only=False, race=False, heap=False, *, inspect_binary=None):
    if inspect_binary is not None and (not parity_only or race or heap):
        raise ValueError("binary inspection requires ordinary parity builds")
    if heap and (spec not in (RPD132, RPD149, RPD150, RPD167) or not parity_only or race):
        raise ValueError("heap checks require isolated non-race builds")
    if race and not parity_only:
        raise ValueError("race builds cannot be timed")
    metadata = {}
    if not parity_only:
        for plan, expected, checkpoint in ((FTS147SPARSE, ranked_sparse_seed_overlay, "CP5025"),
                                           (FTS147BOUND, ranked_pair_bound_overlay, "CP5031")):
            if spec.benchmark != plan.benchmark and spec.candidate != plan.candidate:
                continue
            if spec != plan or overlay is not expected:
                raise ValueError(f"{checkpoint} requires the registered sparse seed schedule and overlay")
            from sql_secondary_controls import require_fts205
            if require_fts205()["status"] not in ("finished", "rejected"):
                raise RuntimeError(f"incomplete FTS-205 evidence cannot unlock {checkpoint}")
        # A missing or renamed receipt cannot reopen a rejected layout.
        if spec.benchmark == TR023G.benchmark and (
                replace(spec, receipt=TR023G_FIXED.receipt) != TR023G_FIXED
                or spec.receipt == TR023G.receipt or overlay is not functional_lookup_overlay):
            raise RuntimeError("CP4423 closed TR-23 schedule 001. Use tr023g-paired-002 for direct reads.")
        check_sql_growth_timing(spec)
        check_journal_timing(spec)
        check_call_timing(spec, overlay)
        layout = (spec.benchmark, spec.candidate)
        if layout == (FTS082.benchmark, "reuse"):
            raise RuntimeError("CP4615 closed FTS-082 eight-probe timing for 32 B materializer stack growth")
        if layout == (RPD101.benchmark, RPD101.candidate):
            raise RuntimeError("CP4607 closed RPD-101 reserved timing for 16 B writer stack growth")
        if spec.benchmark == RPD101.benchmark and spec.candidate in ("tailPointer", "tailIndexed"):
            raise RuntimeError("CP4608 closed RPD-101 layouts 002 and 003 for writer stack growth")
        if layout == (RPD102.benchmark, RPD102.candidate):
            raise RuntimeError("CP4606 closed RPD-102 prefix timing for 360 B decoder stack growth")
        if any(layout == (plan.benchmark, plan.candidate) for plan in RETIRED_SQL_PLANS):
            raise RuntimeError("CP4589 closed SQL index schedule 001 layouts for ready-path frame growth")
        if spec.candidate == "deferIDs" or (spec.candidate == "firstID" and spec.benchmark != "BenchmarkCHU13MissPlan"):
            raise RuntimeError("CP4575 closed in-loop allocation and requires independent phrase miss controls")
        if spec.candidate == "queryBytes" or (spec.candidate == "queryBound" and spec.benchmark != "BenchmarkCHU13QueryPlan"):
            raise RuntimeError("CP4573 closed the spilling buffer and requires separate read controls")
        if layout == (FTS147PLAN.benchmark, FTS147PLAN.candidate):
            raise RuntimeError("CP4571 closed single-cursor timing after distinctPair byte growth")
        if layout == (FTS147GROUP.benchmark, FTS147GROUP.candidate):
            raise RuntimeError("CP4570 requires independent multi-cursor controls")
        if layout == (FTS147CURSOR.benchmark, FTS147CURSOR.candidate):
            raise RuntimeError("CP4568 requires separate ranked cursor qualification")
        if layout == (FTS147RANK.benchmark, FTS147RANK.candidate):
            raise RuntimeError("CP4566 closed ranked word timing after mixed fallback byte growth")
        if layout == (FTS148RANGES.benchmark, FTS148RANGES.candidate):
            raise RuntimeError("CP4564 requires separate controls for disjoint ranges")
        if layout == (FTS112COVER.benchmark, FTS112COVER.candidate):
            raise RuntimeError("CP4563 requires independent single and covering posting timings first")
        if layout == (FTS205INITSUFFIX.benchmark, FTS205INITSUFFIX.candidate):
            raise RuntimeError("CP4561 requires independent insertion, initialization and suffix timing first")
        if any(layout == (trial.benchmark, trial.candidate) for trial in (FTS205INIT, FTS205INITMAP)):
            raise RuntimeError("CP4560 requires independent component timings first")
        for retired, replacement in ((RPD204, "rpd204inline-paired"), (RPD205, "rpd205shift-paired")):
            if layout == (retired.benchmark, retired.candidate):
                raise RuntimeError(f"{spec.candidate} timing closed after CP4473 frame growth. "
                                   f"Use make {replacement} after host recovery.")
        if layout == (FTS109MIXED.benchmark, FTS109MIXED.candidate):
            raise RuntimeError("mixed union timing closed by CP4548 after inconsistent fallback allocations")
        if layout == (FTS205SUFFIX.benchmark, FTS205SUFFIX.candidate):
            raise RuntimeError("CP4540 requires independent insertion and suffix timing first")
        for retired, checkpoint in ((FTS205FIRST, "CP4486"), (FTS205ONCE, "CP4486"),
                                    (FTS205REPAIR, "CP4487"), (FTS206SINGLE, "CP4527"),
                                    (FTS206GROW, "CP4538")):
            if layout == (retired.benchmark, retired.candidate):
                raise RuntimeError(f"{spec.candidate} timing closed by {checkpoint} after frame growth")
        if layout == (FTS206.benchmark, FTS206.candidate):
            raise RuntimeError("FTS-206 reservation timing closed by CP4523 after frame growth")
        if layout == (FTS205BOTH.benchmark, FTS205BOTH.candidate):
            raise RuntimeError("combined ranked heap timing closed after CP4485 frame growth")
        if layout == (FTS150.benchmark, FTS150.candidate):
            raise RuntimeError("FTS-150 fixed table timing closed by CP4503 after frame growth")
        if layout == (RPD159.benchmark, RPD159.candidate):
            raise RuntimeError("RPD-159 buffered timing closed by CP4508 after frame growth")
        for path in (spec.receipt, spec.receipt.with_name("comparison.jsonl")):
            if path.exists():
                raise FileExistsError(path)
        metadata.update(initial=check_host(), head=primary(), benchmark=spec.benchmark,
                        go=subprocess.check_output(["go", "version"], text=True).strip())
    with tempfile.TemporaryDirectory(prefix=spec.receipt.parent.name + "-", dir="/tmp") as tmp:
        try:
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOCACHE=tmp + "/cache",
                       GOWORK="off", GOFLAGS="")
            if spec.benchmark == FTS135.benchmark and spec.iterations:
                env.update(HATRIE_FTS135_002="1", GOGC="100")
            if spec.benchmark in (FTS207FLOOR.benchmark, FTS207BOUND.benchmark, RPD203.benchmark, RPD204.benchmark, RPD204COMPACT.benchmark, RPD207.benchmark, RPD207BOOL.benchmark,
                                  RPD207CARRY.benchmark, RPD208.benchmark, RPD208WIDE.benchmark,
                                  FTS209.benchmark, RPD147TERMINAL.benchmark, RPD205.benchmark, FTS204.benchmark):
                env["GOGC"] = "100"
            if spec.benchmark == PREFIX_SCAN.benchmark:
                env.update(SQL_PREFIX_PAIRED="1", SQL_PREFIX_BYTES="0", GOGC="100")
            if spec.benchmark == "BenchmarkRegisterLookup":
                env.pop("HATRIE_REGISTER_COST", None)
                env["GOGC"] = "100"
            if spec.benchmark in ("BenchmarkParquetText", "BenchmarkParquetBlock", "BenchmarkParquetCombined"):
                env.pop("HATRIE_PARQUET_BLOCK_COST", None)
                env.pop("HATRIE_PARQUET_TEXT", None)
                env.pop("HATRIE_PARQUET_WIRE_ONLY", None)
                env["GOGC"] = "100"
            if spec.benchmark in ("BenchmarkSQLScope", "BenchmarkSQLLateralScope",
                                  "BenchmarkSQLRecursiveScope", "BenchmarkSQLRecursiveSeed",
                                  "BenchmarkSQLRecursiveMapped", "BenchmarkSQLTypedHit", "BenchmarkSQLParallelProjection",
                                  *SQL_GROUP_BENCHMARKS):
                if spec.benchmark in SQL_GROUP_BENCHMARKS:
                    env.pop("SQL_GROUP_QUERY_PROFILE", None)
                    env.pop("SQL_ORDERED_KEY_KIND", None)
                env.pop("SQL_SCOPE_HEAP", None)
                env.pop("SQL76_SCREEN", None)
                env["GOGC"] = "100"
            if spec.benchmark == "BenchmarkArrowReserve":
                env.pop("HATRIE_ARROW_BATCH_COST", None)
                env.pop("HATRIE_ARROW_WIRE_ONLY", None)
                env["GOGC"] = "100"
            cache = build_cache(spec, env["GOCACHE"])
            compile_env = dict(env, GOCACHE=cache)
            if spec.benchmark in CONFIGURED_CACHE_BENCHMARKS:
                metadata["build_cache"] = "private" if cache == env["GOCACHE"] else "configured"
                print(f"build cache: {metadata['build_cache']}", flush=True)
            commands = {}
            ranked_checks = {}
            # Share the build cache across all parity checks.
            # A timed schedule always has exactly one selected candidate.
            arms = (spec.candidate,)
            if parity_only and spec.benchmark == "BenchmarkFTS087Call":
                arms = tuple(CALL_VARIANTS)
            if spec.benchmark == "BenchmarkParquetCombined" and inspect_binary is not None:
                arms = {"forward": ("direct", "forward"),
                        "ordinal": ("ordinal",),
                        "combined": ("direct", "block", "combined"),
                        "forwardBlocks": ("forward", "block", "forwardBlocks")}[spec.candidate]
            if spec.benchmark == KEY_PRIMARY.benchmark:
                metadata.update(baseline=spec.baseline, candidate=spec.candidate)
            for arm in (spec.baseline, *arms):
                binary = Path(tmp) / (arm + ".test")
                flags = []
                if arm == spec.baseline and arm != "primary":
                    if spec.benchmark != KEY_PRIMARY.benchmark or arm != "metadata":
                        raise ValueError("unsupported comparison baseline")
                    flags.append(metadata_overlay(tmp))
                elif arm != "primary":
                    if spec.benchmark in ("BenchmarkFTS087Call", "BenchmarkParquetCombined"):
                        flags.append(overlay(tmp, arm))
                    else:
                        flags.append(overlay(tmp))
                if race:
                    flags.append("-race")
                started = time.monotonic()
                try:
                    subprocess.run(["go", "test", "-mod=readonly", *flags, "-c", "-o", binary,
                                    spec.package], check=True, env=compile_env)
                finally:
                    elapsed = time.monotonic() - started
                    metadata[arm + "_compile_seconds"] = elapsed
                    print(f"{arm}: compilation elapsed {elapsed:.2f}s", flush=True)
                args = [binary, "-test.v", "-test.cpu=1"]
                if race and spec in (RPD132, RPD186):
                    args = [binary, "-test.v", "-test.cpu=4", "-test.parallel=8"]
                if spec.test_pattern:
                    args.append("-test.run=" + spec.test_pattern)
                check_env = env
                if spec.benchmark == RPD066.benchmark:
                    check_env = dict(env, RPD066_FIXTURE_ARM=arm)
                try:
                    checks = subprocess.check_output(args, cwd=tmp, env=check_env, text=True)
                except subprocess.CalledProcessError as error:
                    print(error.output)
                    raise
                verify_checks(checks, spec)
                if not race and (spec.benchmark, spec.candidate) == (FTS205.benchmark, FTS205.candidate):
                    ranked_checks[arm] = checks
                    if arm == spec.candidate:
                        verify_ranked_allocations(ranked_checks[spec.baseline], checks)
                if spec == FTS082FOUR and arm == spec.candidate and "--- PASS: TestFTS082Packed " not in checks:
                    raise RuntimeError("missing packed probe parity")
                if spec in (FTS109MIXED, FTS109DISJOINT) and parity_only and not race:
                    label = "mixed-union " if spec == FTS109MIXED else "disjoint-union "
                    for line in checks.splitlines():
                        if label in line and "allocs=" in line:
                            print(arm, line.strip())
                if spec in (FTS110CONTAINERS, FTS110MULTI) and parity_only and not race:
                    for line in checks.splitlines():
                        if ("containers " in line or "multi " in line) and "allocs=" in line:
                            print(arm, line.strip())
                if spec.benchmark == RPD207BOOL.benchmark and not race:
                    verify_bool_allocations(checks)
                if spec == FTS167WIDTH and parity_only and not race:
                    for line in checks.splitlines():
                        if "varintBytes=" in line:
                            print(arm, line.strip())
                if spec.benchmark in (FTS112.benchmark, FTS113.benchmark, FTS114.benchmark, FTS208.benchmark, RPD207.benchmark, RPD207CARRY.benchmark, RPD208.benchmark, RPD208WIDE.benchmark, FTS209.benchmark, RPD147TERMINAL.benchmark, FTS147.benchmark, FTS147RANK.benchmark, FTS147PLAN.benchmark, FTS147GROUPPLAN.benchmark, FTS148.benchmark, FTS149.benchmark, FTS150.benchmark, FTS151.benchmark, FTS159.benchmark, FTS160.benchmark, FTS122.benchmark,
                                      FTS123.benchmark, FTS142.benchmark, FTS127.benchmark, FTS128.benchmark, FTS143.benchmark, FTS129.benchmark, FTS153.benchmark,
                                      FTS031.benchmark, FTS031LONG.benchmark, FTS133.benchmark, FTS134.benchmark, FTS135.benchmark, FTS146.benchmark, RPD159.benchmark,
                                      RPD132.benchmark, RPD149.benchmark, RPD167.benchmark, RPD186.benchmark, RPD197.benchmark, SUB001.benchmark,
                                      FTS147BLOCKS.benchmark, "BenchmarkCHU13Scratch", TR023G.benchmark, FTS194.benchmark, FTS195.benchmark, RPD202.benchmark, RPD202D.benchmark,
                                      FTS150DELAY.benchmark, *JOURNAL_SAVINGS) and parity_only and not race:
                    label = spec.parity_prefix[:6] + " "
                    for line in checks.splitlines():
                        if (label in line or "fts194_destination_test.go:" in line) and "allocs=" in line:
                            print(arm, line.strip())
                names = subprocess.check_output([binary, "-test.list=^" + spec.benchmark + "$"],
                                                cwd=tmp, env=env, text=True)
                if spec.benchmark not in names.splitlines():
                    raise RuntimeError(f"missing {spec.benchmark}")
                with binary.open("rb") as stream:
                    metadata[arm + "_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
                commands[arm] = binary
                if inspect_binary is not None:
                    inspect_binary(arm, binary, env)
                print(f"{arm}: verified {len(spec.cells)} workloads and {len(spec.required)} extra checks")
            if (spec.benchmark in ("BenchmarkParquetText", "BenchmarkParquetBlock", "BenchmarkParquetCombined")
                    and not race and inspect_binary is None):
                from external_parquet_text import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark in ("BenchmarkSQLScope", "BenchmarkSQLLateralScope") and not race:
                from sql_subquery_scope import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark in ("BenchmarkSQLRecursiveScope", "BenchmarkSQLRecursiveSeed",
                                  "BenchmarkSQLRecursiveMapped") and not race:
                from sql_recursive_scope import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark in SQL_GROUP_BENCHMARKS and not race:
                from sql_group_field import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark == "BenchmarkSQLParallelProjection" and not race:
                from sql_parallel_projection import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark == "BenchmarkSQLTypedHit" and not race:
                from sql_typed_hit import verify_pair
                verify_pair(commands, env, spec=spec)
            if spec.benchmark == "BenchmarkArrowReserve" and not race and inspect_binary is None:
                from external_arrow_reserve import verify_pair
                verify_pair(commands, env)
            if heap:
                if spec in (RPD149, RPD150, RPD167):
                    return spool_heap(commands, tmp, env, spec)
                return compact_heap(commands, tmp, env)
            if parity_only:
                return True
            if primary() != metadata["head"]:
                raise RuntimeError("source changed during paired build")
            if spec.wait_after_build:
                metadata["postbuild"] = postbuild_ready_samples()
                if primary() != metadata["head"]:
                    raise RuntimeError("source changed before benchmark warmup")
            check = check_host
            if spec.quiet_core:
                cpu, method = screened_cpu(spec, metadata)
                check = sibling_monitor(metadata["siblings"], check_host)
            else:
                cpu, method = pin_to_least_busy_cpu()
            if cpu is None:
                raise RuntimeError("no CPU available for pinning")
            metadata.update(cpu=cpu, method=method, prewarm=check_host())
            env["GOMAXPROCS"] = "1"

            def measure(name):
                binary, cell = audit_arm(name, commands)
                args = ["taskset", "-c", str(cpu), binary, "-test.run=^$",
                        f"-test.bench={selector(spec, cell)}", "-test.cpu=1", "-test.benchmem",
                        f"-test.benchtime={spec.benchtime(cell)}", "-test.count=1"]
                return parse(subprocess.check_output(args, cwd=tmp, env=env, text=True), cell, spec)

            return json_schedule(spec.receipt, measure, check, metadata, spec)
        finally:
            print(f"cleanup_preview={tmp}")


CONTAINS_BATCHES = dict(early=64, late=8, absent=8, eight=8, nine=64, single32=64, single256=8, unicode=64)
REGEX_BATCHES = {f"{plan.candidate}_{cell}": 256 for plan in (FTS134, FTS146) for cell in plan.cells}


def check_warm_batches(outputs, batches):
    expected = [(cell, pair, pause, count) for cell, count in batches.items()
                for pair in range(1, 9) for pause in (pair % 2 == 0, pair % 2 != 0)]
    if len(outputs) != 2:
        raise ValueError("expected two fresh processes")
    totals = {}
    for output in outputs:
        rows = re.findall(r"(\w+) pair=(\d+) paused=(true|false) queries=(\d+) bytes=(\d+) allocs=(\d+) cycles=(\d+)$",
                          output, re.MULTILINE)
        if [(c, int(p), mode == "true", int(n)) for c, p, mode, n, *_ in rows] != expected:
            raise ValueError("unexpected allocation batch sequence")
        for cell, _, mode, _, size, count, cycles in rows:
            if mode == "true" and int(cycles):
                raise ValueError("collection during paused batch")
            if mode == "false":
                totals.setdefault(cell, set()).add((int(size), int(count)))
    for cell, values in totals.items():
        if len(values) != 1:
            raise ValueError(f"variable warmed totals for {cell}")


def check_regex_collections(outputs):
    expected = [(cell, pair, arm, queries) for cell, queries in REGEX_BATCHES.items()
                for pair in range(1, 9) for arm in ("AB" if pair % 2 else "BA")]
    if len(outputs) != 2:
        raise ValueError("expected two fresh regex processes")
    totals = {cell: set() for cell in REGEX_BATCHES}
    for output in outputs:
        rows = re.findall(r"(\w+) pair=(\d+) arm=([AB]) queries=(\d+) bytes=(\d+) allocs=(\d+) cycles=(\d+)$",
                          output, re.MULTILINE)
        if [(c, int(p), arm, int(n)) for c, p, arm, n, *_ in rows] != expected:
            raise ValueError("unexpected regex collection sequence")
        for cell, _, _, _, size, count, cycles in rows:
            if int(cycles) != 8:
                raise ValueError(f"unexpected collection count for {cell}")
            totals[cell].add((int(size), int(count)))
    unstable = [cell for cell, values in totals.items() if len(values) != 1]
    if unstable:
        raise ValueError(f"variable regex totals for {unstable}")


def sql_batches(contains, sites=False, warm=False, ledger=False, isolate=False, pool=False, scheduled=False):
    """Inspect primary allocations without running either timing schedule."""
    kind = "Contains" if contains else "Regex"
    name = "TestSQLContainsAllocationSites" if sites else f"TestSQL{kind}AllocationBatches"
    if ledger:
        name = "TestSQLContainsAllocationLedger"
    if pool:
        name = "TestSQLRegexPoolSites"
    with tempfile.TemporaryDirectory(prefix=f"sql-{kind.lower()}-batches-", dir="/tmp") as tmp:
        try:
            env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOWORK="off", GOFLAGS="")
            env["HATRIE_CONTAINS_ISOLATE"] = "1" if isolate else "0"
            if not contains:
                env["HATRIE_REGEX_COMBINED"] = "1" if warm and isolate else "0"
                env["HATRIE_REGEX_SCHEDULED"] = "1" if scheduled else "0"
                if warm:
                    env["GOGC"] = "100"
            if pool:
                env["HATRIE_REGEX_POOL"] = "1"
            elif ledger:
                env["HATRIE_CONTAINS_LEDGER"] = "1"
            else:
                env["HATRIE_CONTAINS_SITES" if sites else f"HATRIE_{kind.upper()}_BATCHES"] = "1"
            env["HATRIE_CONTAINS_WARM"] = "1" if warm else "0"
            flags = ["-memprofilerate=1"] if sites or ledger or pool else []
            outputs = []
            for _ in range(2 if warm else 1):
                started = time.monotonic()
                try:
                    output = subprocess.check_output(
                        ["go", "test", "-mod=readonly", "-count=1", "-cpu=1", "-v",
                         *flags, "-run", "^" + name + "$", "./hat/hatSql"],
                        env=env, text=True, stderr=subprocess.STDOUT)
                finally:
                    print(f"process elapsed {time.monotonic()-started:.2f}s", flush=True)
                print(output, flush=True)
                if "--- PASS: " + name + " " not in output or warm and "resolver warmup complete" not in output:
                    raise RuntimeError(f"missing {kind} allocation batches")
                if isolate and "isolated default timer" not in output:
                    raise RuntimeError("timer isolation unverified")
                outputs.append(output)
            if scheduled:
                check_regex_collections(outputs)
            elif warm:
                check_warm_batches(outputs, CONTAINS_BATCHES if contains else REGEX_BATCHES)
        except subprocess.CalledProcessError as error:
            print(error.output)
            raise
        finally:
            print(f"cleanup_preview={tmp}")


def run(spec=FTS073, *, parity_only=False):
    if spec.benchmark == CSV_SNAPSHOT.benchmark and not parity_only:
        from sql_secondary_controls import require_fts205
        require_fts205()
        comparison = spec.receipt.with_name("comparison.jsonl")
        if comparison.exists():
            raise FileExistsError(comparison)
    if spec.benchmark == FTS081.benchmark and spec != FTS081BYTE and not parity_only:
        raise RuntimeError("CP4617 closed FTS-081 integer rows for 64 B combined stack growth")
    if spec == TR31 and not parity_only:
        raise RuntimeError("TR-31 scalar schedule 001 closed by CP4387")
    if spec == BITMAP and not parity_only:
        raise RuntimeError("SQL bitmap JSON schedule 002 closed by CP4383")
    if spec == IP_JSON:
        raise RuntimeError("CH-34 IP JSON schedule 001 closed by CP4381")
    if spec == ENTRIES:
        raise RuntimeError("monitoring entries JSON schedule 001 closed by CP4380")
    if not parity_only:
        if spec.receipt.exists():
            raise FileExistsError(spec.receipt)
        initial = check_host()
        head = primary()
    with tempfile.TemporaryDirectory(prefix=spec.receipt.parent.name + "-aa-", dir="/tmp") as tmp:
        binary = Path(tmp) / "benchmark.test"
        env = dict(os.environ, TMPDIR=tmp, GOTMPDIR=tmp, GOCACHE=tmp + "/cache",
                   GOWORK="off", GOFLAGS="")
        try:
            flags = [parser_overlay(tmp, spec)] if spec in (FTS081, FTS081BYTE) else []
            cache = build_cache(spec, env["GOCACHE"])
            compile_env = dict(env, GOCACHE=cache)
            started = time.monotonic()
            try:
                subprocess.run(["go", "test", "-mod=readonly", *flags, "-c", "-o", binary, spec.package],
                               check=True, env=compile_env)
            finally:
                elapsed = time.monotonic() - started
                mode = "private" if cache == env["GOCACHE"] else "configured"
                if spec.benchmark in CONFIGURED_CACHE_BENCHMARKS:
                    print(f"compilation elapsed {elapsed:.2f}s, cache: {mode}", flush=True)
            if not parity_only and primary() != head:
                raise RuntimeError("source changed during build")
            selection = {}
            if spec.quiet_core and not parity_only:
                cpu, method = screened_cpu(spec, selection)
            else:
                cpu, method = pin_to_least_busy_cpu()
            if cpu is None:
                raise RuntimeError("no CPU available for pinning")
            env["GOMAXPROCS"] = "1"
            command = ["taskset", "-c", str(cpu), binary]
            check_env = env.copy()
            if spec.benchmark == CSV_SNAPSHOT.benchmark:
                # CP4699 isolates allocation counters only in the check process.
                check_env["GOGC"] = "off"
                env.pop("GOGC", None)
                env.pop(spec.allocation_env, None)
            if spec.allocation_env:
                check_env[spec.allocation_env] = "1"
            test_pattern = spec.test_pattern or "^" + spec.test
            checks = subprocess.check_output(
                command + [f"-test.run={test_pattern}", "-test.v"],
                cwd=tmp, env=check_env, text=True)
            verify_checks(checks, spec)
            if parity_only:
                print(f"verified {len(spec.cells)} workloads and {len(spec.required)} required checks")
                return True
            with binary.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()

            def measure(cell):
                args = ["-test.run=^$", f"-test.bench={selector(spec, cell)}",
                        "-test.cpu=1", "-test.benchmem", f"-test.benchtime={spec.duration}", "-test.count=1"]
                output = subprocess.check_output(command + args, cwd=tmp, env=env, text=True)
                return parse(output, cell, spec)

            metadata = dict(
                benchmark=spec.benchmark,
                head=head, cpu=cpu, method=method, initial=initial, sha256=digest,
                go=subprocess.check_output(["go", "version"], text=True).strip())
            if spec.benchmark in CONFIGURED_CACHE_BENCHMARKS:
                metadata.update(build_cache=mode, compile_seconds=elapsed)
            check = check_host
            if spec.quiet_core:
                if primary() != head:
                    raise RuntimeError("source changed during parity")
                metadata.update(selection, prewarm=check_host())
                check = sibling_monitor(metadata["siblings"], check_host)
            scheduler = json_schedule if spec.candidate else schedule
            return scheduler(spec.receipt, measure, check, metadata, spec)
        finally:
            print(f"cleanup_preview={tmp}")


def verify_ranked_allocations(primary, typed):
    """CP4480 eliminates one interface box per initial heap insertion."""
    pushes = {"large": 4096, "all": 8194, "exact": 65, "replace": 100,
              "one": 1, "repeated": 10, "custom": 100, "miss": 0}

    def counts(output):
        rows = re.findall(r"\bFTS113 (\w+) allocs=(\S+)$", output, re.M)
        if (len(rows) != len(pushes) or {name for name, _ in rows} != set(pushes)
                or any(not value.isdecimal() for _, value in rows)):
            raise ValueError("invalid FTS-205 allocation evidence")
        return {name: int(value) for name, value in rows}

    before, after = counts(primary), counts(typed)
    for cell, expected in pushes.items():
        saved = before[cell] - after[cell]
        if saved != expected:
            raise ValueError(f"FTS-205 {cell}: expected {expected} fewer allocations, observed {saved}")


def verify_bool_allocations(output):
    counts = re.findall(r"bool (\w+) allocs=(\S+)", output)
    if sorted(counts) != sorted((cell, "1") for cell in RPD207BOOL.cells):
        raise ValueError("expected one bool frame allocation per workload")


def verify_checks(output, spec=FTS073):
    required = list(spec.required)
    cases = spec.cells
    if spec.benchmark == CSV_IMPORT.benchmark:
        cases = ("empty", "header", "trim", "duplicate", "parseFirst", "nameLast",
                 "badName", "lateWidth", "blank", "escaped", "16", "8192")
    required.extend(spec.parity_prefix + cell for cell in cases)
    for name in required:
        if f"--- PASS: {spec.test}{name} " not in output:
            raise RuntimeError(f"missing parity check: {name}")


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(allow_abbrev=False)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--rpd102", choices=("parity", "race", "paired"))
    group.add_argument("--rpd101", choices=("parity", "race", "paired"))
    group.add_argument("--rpd101-snapshot", choices=("parity", "race", "paired"))
    group.add_argument("--rpd101-entry", choices=("costs", "race", "paired"))
    group.add_argument("--rpd167", choices=("parity", "race", "paired", "paired-002", "heap"))
    group.add_argument("--rpd150", choices=("parity", "race", "paired", "heap", "keys"))
    group.add_argument("--rpd150spare", choices=("parity", "race"))
    group.add_argument("--rpd150merge", choices=("bytes", "race", "paired"))
    group.add_argument("--rpd150keys", choices=("parity", "race", "primary", "exact"))
    group.add_argument("--rpd149", choices=("parity", "race", "paired", "heap"))
    group.add_argument("--rpd132", choices=("parity", "race", "paired", "heap"))
    group.add_argument("--fts114", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts208", choices=("parity", "race", "paired"))
    group.add_argument("--fts002ids", choices=("parity", "race", "paired"))
    group.add_argument("--fts208refs", choices=("parity", "race", "paired"))
    group.add_argument("--fts207", choices=("parity", "race", "paired"))
    group.add_argument("--fts147", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--rpd186", choices=("parity", "race", "paired"))
    for key in ZERO_WIDTH:
        group.add_argument("--" + key, choices=("parity", "race", "paired"))
    group.add_argument("--rpd205", choices=("parity", "race", "paired"))
    group.add_argument("--rpd205shift", choices=("parity", "race", "paired"))
    group.add_argument("--rpd197plan", choices=("parity", "race", "paired"))
    group.add_argument("--fts167width", choices=("parity", "race", "paired"))
    group.add_argument("--fts207floor", choices=("parity", "race", "paired"))
    group.add_argument("--fts207bound", choices=("parity", "race", "paired"))
    group.add_argument("--fts207count", choices=("parity", "race", "paired"))
    group.add_argument("--rpd147size", choices=("parity", "race", "paired"))
    group.add_argument("--rpd203", choices=("parity", "race", "paired"))
    group.add_argument("--rpd204", choices=("parity", "race", "paired"))
    group.add_argument("--fts209", choices=("parity", "race", "paired"))
    group.add_argument("--rpd147terminal", choices=("parity", "race", "paired"))
    group.add_argument("--rpd208wide", choices=("parity", "race", "paired"))
    group.add_argument("--rpd208", choices=("parity", "race", "paired"))
    group.add_argument("--rpd207", choices=("parity", "race", "paired"))
    group.add_argument("--rpd207bool", choices=("parity", "race", "paired"))
    group.add_argument("--rpd147header", choices=("parity", "race", "paired"))
    group.add_argument("--rpd207carry", choices=("parity", "race", "paired"))
    group.add_argument("--rpd204inline", choices=("parity", "race", "paired"))
    group.add_argument("--rpd204compact", choices=("parity", "race", "paired"))
    group.add_argument("--rpd197", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts151", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts159", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts179", choices=("parity", "race", "paired"))
    group.add_argument("--fts173", choices=("parity", "race", "paired"))
    group.add_argument("--fts160", choices=("parity", "race", "paired"))
    group.add_argument("--fts150byte", choices=("parity", "race", "paired"))
    group.add_argument("--fts150links", choices=("parity", "race", "paired"))
    group.add_argument("--fts150cap", choices=("parity", "race", "paired"))
    group.add_argument("--fts150delay", choices=("parity", "race", "paired"))
    group.add_argument("--fts150map", choices=("parity", "race", "paired"))
    group.add_argument("--fts150", choices=("parity", "race", "paired"))
    group.add_argument("--fts149", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts147group", choices=("parity", "race", "paired"))
    group.add_argument("--fts147seed", choices=("parity", "race", "paired"))
    group.add_argument("--fts147find", choices=("parity", "race", "paired"))
    group.add_argument("--fts147blocks", choices=("parity", "race", "paired"))
    group.add_argument("--fts147cursor", choices=("parity", "race", "paired"))
    group.add_argument("--fts147rank", choices=("parity", "race"))
    group.add_argument("--fts148ranges", choices=("parity", "race", "paired"))
    group.add_argument("--fts148", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts122", choices=("parity", "race", "paired"))
    group.add_argument("--fts142", choices=("parity", "race", "paired"))
    group.add_argument("--fts123", choices=("parity", "race", "paired"))
    group.add_argument("--fts127", choices=("parity", "race", "paired"))
    group.add_argument("--fts143", choices=("parity", "race", "paired"))
    group.add_argument("--fts128", choices=("parity", "race", "paired"))
    group.add_argument("--rpd202", choices=("parity", "race", "widths", "paired", "paired-002"))
    group.add_argument("--rpd202d", choices=("parity", "race", "widths", "paired", "paired-002"))
    group.add_argument("--rpd159width", choices=("parity", "race", "paired", "imports", "importrace"))
    group.add_argument("--rpd159", choices=("parity", "race", "paired", "imports", "importrace"))
    group.add_argument("--fts195", choices=("parity", "race", "paired"))
    group.add_argument("--fts195left", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--tr023g", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts031", choices=("parity", "race", "paired"))
    group.add_argument("--fts031stream", choices=("race", "paired", "bytes"))
    group.add_argument("--fts031sized", choices=("race", "bytes", "paired"))
    group.add_argument("--fts031long", choices=("parity", "race", "paired"))
    group.add_argument("--fts031fill", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts194", choices=("parity", "race", "paired"))
    group.add_argument("--fts194count", choices=("parity", "race", "paired", "paired-002", "memory"))
    group.add_argument("--fts135", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--fts134", choices=("parity", "race", "paired"))
    group.add_argument("--fts146", choices=("parity", "race", "paired"))
    group.add_argument("--fts133", choices=("parity", "race", "paired"))
    group.add_argument("--fts129", choices=("parity", "race", "paired"))
    group.add_argument("--fts153", choices=("parity", "race", "paired"))
    group.add_argument("--sub001", choices=("parity", "race", "paired", "paired-002"))
    group.add_argument("--journal-sites", action="store_true")
    group.add_argument("--journal-batch-control", action="store_true")
    group.add_argument("--journal-costs", choices=("direct", "fixed"))
    group.add_argument("--jrn001", choices=("parity", "race", "paired"))
    group.add_argument("--jrn002", choices=("parity", "race", "paired"))
    group.add_argument("--journal-plain-race", action="store_true")
    group.add_argument("--jrn003", choices=("parity", "race", "paired"))
    group.add_argument("--fts205grow", choices=("parity", "race"))
    group.add_argument("--fts205init", choices=("parity", "race"))
    group.add_argument("--fts205initmap", choices=("parity", "race"))
    group.add_argument("--fts205map", choices=("parity", "race"))
    group.add_argument("--fts205both", choices=("parity", "race", "paired"))
    group.add_argument("--fts206", choices=("parity", "race", "paired"))
    group.add_argument("--fts206init", choices=("parity", "race", "paired"))
    group.add_argument("--fts206single", choices=("parity", "race"))
    group.add_argument("--fts201", choices=("parity", "race", "paired"))
    group.add_argument("--fts194suffix", choices=("parity", "race", "paired"))
    group.add_argument("--fts205initsuffix", choices=("parity", "race"))
    group.add_argument("--fts205suffix", choices=("parity", "race"))
    group.add_argument("--fts205-preflight", action="store_true")
    group.add_argument("--fts205", choices=("parity", "race", "paired"))
    group.add_argument("--fts113", choices=("parity", "race", "paired"))
    group.add_argument("--fts112score", choices=("parity", "race", "paired"))
    group.add_argument("--fts112cover", choices=("parity", "race"))
    group.add_argument("--fts207rank", choices=("parity", "race", "paired"))
    group.add_argument("--fts031rank", choices=("parity", "race", "paired"))
    group.add_argument("--fts112", choices=("parity", "race", "paired"))
    group.add_argument("--fts111", choices=("parity", "race", "paired"))
    group.add_argument("--fts110", choices=("parity", "race", "paired"))
    group.add_argument("--fts110multi", choices=("parity", "race", "paired"))
    group.add_argument("--fts110containers", choices=("parity", "race", "paired"))
    group.add_argument("--fts109unary", choices=("parity", "race", "paired"))
    group.add_argument("--fts109disjoint", choices=("parity", "race", "paired"))
    group.add_argument("--fts109mixed", choices=("parity", "race", "paired"))
    group.add_argument("--fts109", choices=("parity", "race", "paired"))
    group.add_argument("--fts104", choices=("parity", "race", "paired", "costs"))
    group.add_argument("--segments", choices=("parity", "race", "paired", "costs"))
    group.add_argument("--call-direct", choices=(*CALL_DIRECT, "race"))
    group.add_argument("--call", choices=CALL_VARIANTS)
    group.add_argument("--call-parity", action="store_true")
    group.add_argument("--call-race", action="store_true")
    group.add_argument("--rpd066", action="store_true")
    group.add_argument("--rpd066-costs", action="store_true")
    group.add_argument("--rpd066-parity", action="store_true")
    group.add_argument("--rpd066-race", action="store_true")
    group.add_argument("--fts082-four", choices=("race", "paired"))
    group.add_argument("--fts082", action="store_true")
    group.add_argument("--fts082-parity", action="store_true")
    group.add_argument("--fts082-race", action="store_true")
    group.add_argument("--rpd061-costs", action="store_true")
    group.add_argument("--rpd061-parity", action="store_true")
    group.add_argument("--rpd061", action="store_true")
    group.add_argument("--fts081-byte-race", action="store_true")
    group.add_argument("--fts081-byte", dest="spec", action="store_const", const=FTS081BYTE)
    group.add_argument("--fts081-parity", action="store_true")
    group.add_argument("--fts081", dest="spec", action="store_const", const=FTS081)
    for key, protocol in SCREENED.items():
        group.add_argument("--" + key, dest="spec", action="store_const", const=protocol)
    group.add_argument("--tr31", dest="spec", action="store_const", const=TR31)
    group.add_argument("--regex-batches", action="store_true")
    group.add_argument("--regex-combined", action="store_true")
    group.add_argument("--regex-pool", action="store_true")
    group.add_argument("--regex-scheduled", action="store_true")
    group.add_argument("--contains-batches", action="store_true")
    group.add_argument("--contains-sites", action="store_true")
    group.add_argument("--contains-ledger", action="store_true")
    group.add_argument("--contains-isolated", action="store_true")
    group.add_argument("--contains-combined", action="store_true")
    group.add_argument("--contains-warm", action="store_true")
    group.add_argument("--tr31-parity", action="store_true")
    group.add_argument("--bitmap-json", dest="spec", action="store_const", const=BITMAP)
    group.add_argument("--bitmap-json-parity", action="store_true")
    group.add_argument("--ip-json", dest="spec", action="store_const", const=IP_JSON)
    group.add_argument("--entries-json", dest="spec", action="store_const", const=ENTRIES)
    group.add_argument("--csv-export", dest="spec", action="store_const", const=CSV_EXPORT)
    group.add_argument("--csv-snapshot", dest="spec", action="store_const", const=CSV_SNAPSHOT)
    group.add_argument("--csv-snapshot-parity", action="store_true")
    group.add_argument("--csv-import", dest="spec", action="store_const", const=CSV_IMPORT)
    group.add_argument("--json-import", dest="spec", action="store_const", const=JSON_IMPORT)
    group.add_argument("--ch031-path", dest="spec", action="store_const", const=CH031_PATH)
    group.add_argument("--json-export", dest="spec", action="store_const", const=JSON_EXPORT)
    args = parser.parse_args()
    try:
        if args.csv_snapshot_parity:
            raise SystemExit(0 if run(CSV_SNAPSHOT, parity_only=True) else 1)
        if args.regex_pool:
            sql_batches(False, isolate=True, pool=True)
            raise SystemExit(0)
        if args.regex_combined or args.regex_scheduled:
            sql_batches(False, warm=True, isolate=True, scheduled=args.regex_scheduled)
            raise SystemExit(0)
        if args.contains_isolated or args.contains_combined:
            sql_batches(True, ledger=args.contains_isolated, warm=args.contains_combined, isolate=True)
            raise SystemExit(0)
        if args.regex_batches or args.contains_batches or args.contains_sites or args.contains_warm or args.contains_ledger:
            sql_batches(not args.regex_batches, args.contains_sites, args.contains_warm, args.contains_ledger)
            raise SystemExit(0)
        if args.tr31_parity:
            raise SystemExit(0 if run(TR31, parity_only=True) else 1)
        if args.bitmap_json_parity:
            raise SystemExit(0 if run(BITMAP, parity_only=True) else 1)
        if args.rpd102:
            ok = paired_binaries(RPD102, compact_prefix_overlay, args.rpd102 != "paired", args.rpd102 == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd167:
            ok = capture_header_run(args.rpd167)
            raise SystemExit(0 if ok else 1)
        if args.rpd150keys:
            mode = args.rpd150keys
            spec = KEY_EXACT if mode == "exact" else KEY_PRIMARY
            ok = paired_binaries(spec, spare_metadata_overlay, mode in ("parity", "race"), mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd150merge:
            if args.rpd150merge == "paired":
                raise SystemExit(0 if paired_binaries(MERGE_SAVE, merge_overlay) else 1)
            merge_check(args.rpd150merge == "race")
            raise SystemExit(0)
        if args.rpd150spare:
            ok = paired_binaries(RPD150SPARE, spare_metadata_overlay, True, args.rpd150spare == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd150:
            if args.rpd150 == "keys":
                replay_key_profiles()
                raise SystemExit(0)
            ok = paired_binaries(RPD150, metadata_overlay, args.rpd150 != "paired", args.rpd150 == "race",
                                 heap=args.rpd150 == "heap")
            raise SystemExit(0 if ok else 1)
        if args.rpd149:
            ok = spool_run(args.rpd149)
            raise SystemExit(0 if ok else 1)
        if args.rpd132:
            ok = compact_run(args.rpd132)
            raise SystemExit(0 if ok else 1)
        if args.rpd101_entry:
            if args.rpd101_entry == "costs":
                ok = compare_entry_costs()
            else:
                ok = paired_binaries(RPD101_ENTRY, tail_snapshot_overlay, parity_only=args.rpd101_entry == "race",
                                     race=args.rpd101_entry == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd101_snapshot:
            ok = paired_binaries(RPD101_SNAPSHOT, tail_snapshot_overlay, parity_only=args.rpd101_snapshot != "paired",
                                 race=args.rpd101_snapshot == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd101:
            ok = paired_binaries(RPD101, tail_reservation_overlay, args.rpd101 != "paired", args.rpd101 == "race")
            raise SystemExit(0 if ok else 1)
        if args.journal_sites:
            compare_journal_sites()
            raise SystemExit(0)
        if args.journal_batch_control:
            compare_costs(replace(JRN003, candidate="unchanged"), journal_control_overlay,
                          "JOURNAL_SCAN_BATCH", "journal64", "TestJournalScanBatches", journal_batch_match)
            raise SystemExit(0)
        if args.journal_costs:
            spec, overlay = ((JRN001, journal_scan_overlay) if args.journal_costs == "direct"
                             else (JRN003, journal_size_overlay))
            compare_costs(spec, overlay, "JOURNAL_SCAN_COST", "journal", "TestJournalScanCosts",
                          journal_resources(spec))
            raise SystemExit(0)
        if args.journal_plain_race:
            ok = paired_binaries(replace(JRN004, candidate="plain"), journal_plain_overlay,
                                 parity_only=True, race=True)
            raise SystemExit(0 if ok else 1)
        if args.jrn003:
            ok = paired_binaries(JRN003, journal_size_overlay, args.jrn003 != "paired", args.jrn003 == "race")
            raise SystemExit(0 if ok else 1)
        if args.jrn002:
            ok = paired_binaries(JRN002, journal_payload_overlay, args.jrn002 != "paired", args.jrn002 == "race")
            raise SystemExit(0 if ok else 1)
        if args.jrn001:
            ok = paired_binaries(JRN001, journal_scan_overlay, args.jrn001 != "paired", args.jrn001 == "race")
            raise SystemExit(0 if ok else 1)
        if args.sub001:
            ok = subscription_run(args.sub001)
            raise SystemExit(0 if ok else 1)
        if args.rpd202d or args.rpd202:
            ok = delta_run(args.rpd202d or args.rpd202, decode=bool(args.rpd202d))
            raise SystemExit(0 if ok else 1)
        if args.rpd159 or args.rpd159width:
            mode = args.rpd159 or args.rpd159width
            spec, overlay = (RPD159, buffered_row_overlay) if args.rpd159 else (RPD159WIDTH, row_width_overlay)
            if mode in ("imports", "importrace"):
                buffered_row_imports(mode == "importrace", spec, overlay)
                raise SystemExit(0)
            ok = paired_binaries(spec, overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts195 or args.fts195left:
            ok = width_run(args.fts195left or args.fts195, remaining=bool(args.fts195left))
            raise SystemExit(0 if ok else 1)
        if args.tr023g:
            plan = TR023G if args.tr023g == "paired" else TR023G_FIXED
            ok = paired_binaries(plan, functional_lookup_overlay,
                                 parity_only=args.tr023g in ("parity", "race"), race=args.tr023g == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts031long:
            ok = paired_binaries(FTS031LONG, long_query_overlay,
                                 parity_only=args.fts031long != "paired", race=args.fts031long == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts031sized:
            if args.fts031sized == "bytes":
                stream_resources(sized=True)
                raise SystemExit(0)
            race = args.fts031sized == "race"
            ok = paired_binaries(FTS031SIZED, sized_query_overlay, parity_only=race, race=race)
            raise SystemExit(0 if ok else 1)
        if args.fts031stream:
            if args.fts031stream == "bytes":
                stream_resources()
                raise SystemExit(0)
            race = args.fts031stream == "race"
            ok = paired_binaries(FTS031STREAM, query_stream_overlay, parity_only=race, race=race)
            raise SystemExit(0 if ok else 1)
        if args.fts031 or args.fts031fill:
            ok = membership_run(args.fts031fill or args.fts031, fill=bool(args.fts031fill))
            raise SystemExit(0 if ok else 1)
        if args.fts194 or args.fts194count:
            ok = compaction_run(args.fts194count or args.fts194, counted=bool(args.fts194count))
            raise SystemExit(0 if ok else 1)
        if args.fts135:
            ok = search_run(FTS135, contains_overlay, args.fts135)
            raise SystemExit(0 if ok else 1)
        if args.fts146:
            ok = paired_binaries(FTS146, suffix_regex_overlay, args.fts146 != "paired", args.fts146 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts134:
            ok = paired_binaries(FTS134, literal_regex_overlay, args.fts134 != "paired", args.fts134 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts133:
            ok = paired_binaries(FTS133, capture_overlay, args.fts133 != "paired", args.fts133 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts153:
            ok = paired_binaries(FTS153, interior_overlay, args.fts153 != "paired", args.fts153 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts129:
            ok = paired_binaries(FTS129, anchor_overlay, args.fts129 != "paired", args.fts129 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts143:
            ok = paired_binaries(FTS143, phrase_overlay, args.fts143 != "paired", args.fts143 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts128:
            ok = paired_binaries(FTS128, ordinal_overlay, args.fts128 != "paired", args.fts128 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts127:
            ok = paired_binaries(FTS127, stream_pair_overlay, args.fts127 != "paired", args.fts127 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts142:
            ok = paired_binaries(FTS142, repeat_overlay, args.fts142 != "paired", args.fts142 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts123:
            ok = paired_binaries(FTS123, alignment_overlay, args.fts123 != "paired", args.fts123 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts122:
            ok = paired_binaries(FTS122, position_overlay, args.fts122 != "paired", args.fts122 == "race")
            raise SystemExit(0 if ok else 1)
        for key, (spec, overlay) in ZERO_WIDTH.items():
            mode = getattr(args, key)
            if mode:
                ok = paired_binaries(spec, overlay, mode != "paired", mode == "race")
                raise SystemExit(0 if ok else 1)
        if args.rpd205shift:
            mode = args.rpd205shift
            ok = paired_binaries(RPD205SHIFT, shift_decode_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd205:
            ok = paired_binaries(RPD205, aligned_decode_overlay, args.rpd205 != "paired", args.rpd205 == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd197plan:
            mode = args.rpd197plan
            ok = paired_binaries(RPD197PLAN, compact_plan_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts167width:
            mode = args.fts167width
            ok = paired_binaries(FTS167WIDTH, width_count_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts207floor:
            mode = args.fts207floor
            ok = paired_binaries(FTS207FLOOR, suppressed_floor_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts207bound:
            mode = args.fts207bound
            ok = paired_binaries(FTS207BOUND, suppressed_bound_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts207count:
            mode = args.fts207count
            ok = paired_binaries(FTS207COUNT, suppressed_count_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd147size:
            mode = args.rpd147size
            ok = paired_binaries(RPD147SIZE, suppressed_size_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd203:
            ok = paired_binaries(RPD203, compact_width_overlay, args.rpd203 != "paired", args.rpd203 == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd147terminal:
            mode = args.rpd147terminal
            ok = paired_binaries(RPD147TERMINAL, terminal_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts209:
            mode = args.fts209
            ok = paired_binaries(FTS209, suppressed_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd208wide:
            mode = args.rpd208wide
            ok = paired_binaries(RPD208WIDE, wide_decode_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd208:
            mode = args.rpd208
            ok = paired_binaries(RPD208, residual_decode_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd147header:
            mode = args.rpd147header
            ok = paired_binaries(RPD147HEADER, direct_count_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd207carry:
            mode = args.rpd207carry
            ok = paired_binaries(RPD207CARRY, carry_packing_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd207bool:
            mode = args.rpd207bool
            ok = paired_binaries(RPD207BOOL, bool_packing_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd207:
            mode = args.rpd207
            ok = paired_binaries(RPD207, residual_packing_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd204compact:
            mode = args.rpd204compact
            ok = paired_binaries(RPD204COMPACT, compact_stores_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd204inline:
            mode = args.rpd204inline
            ok = paired_binaries(RPD204INLINE, inline_packing_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd204:
            ok = paired_binaries(RPD204, aligned_packing_overlay, args.rpd204 != "paired", args.rpd204 == "race")
            raise SystemExit(0 if ok else 1)
        if args.rpd197:
            ok = bloom_run(args.rpd197)
            raise SystemExit(0 if ok else 1)
        if args.rpd186:
            ok = paired_binaries(RPD186, batch_observation_overlay, args.rpd186 != "paired", args.rpd186 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts179:
            ok = paired_binaries(FTS179, radius_overlay, args.fts179 != "paired", args.fts179 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts173:
            ok = paired_binaries(FTS173, register_validation_overlay, args.fts173 != "paired", args.fts173 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts160:
            ok = paired_binaries(FTS160, bucket_endpoint_overlay, args.fts160 != "paired", args.fts160 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts159:
            ok = search_run(FTS159, single_token_overlay, args.fts159)
            raise SystemExit(0 if ok else 1)
        if args.fts151:
            ok = search_run(FTS151, token_classes_overlay, args.fts151)
            raise SystemExit(0 if ok else 1)
        if args.fts150byte:
            mode = args.fts150byte
            ok = paired_binaries(FTS150BYTE, ranked_byte_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts150cap:
            mode = args.fts150cap
            ok = paired_binaries(FTS150CAP, ranked_cap_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts150delay:
            mode = args.fts150delay
            ok = paired_binaries(FTS150DELAY, ranked_delay_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts150links or args.fts150map:
            mode = args.fts150links or args.fts150map
            spec, overlay = (FTS150LINKS, ranked_links_overlay) if args.fts150links else (FTS150MAP, ranked_map_overlay)
            ok = paired_binaries(spec, overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts150:
            ok = paired_binaries(FTS150, ranked_positions_overlay, args.fts150 != "paired", args.fts150 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts149:
            ok = search_run(FTS149, phrase_pair_overlay, args.fts149)
            raise SystemExit(0 if ok else 1)
        if args.fts147blocks:
            mode = args.fts147blocks
            ok = paired_binaries(FTS147BLOCKS, ranked_blocks_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147find:
            mode = args.fts147find
            ok = paired_binaries(FTS147FIND, ranked_find_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147seed:
            mode = args.fts147seed
            ok = paired_binaries(FTS147SEED, ranked_seed_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147group:
            mode = args.fts147group
            ok = paired_binaries(FTS147GROUPPLAN, ranked_group_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147cursor:
            mode = args.fts147cursor
            ok = paired_binaries(FTS147PLAN, ranked_cursor_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147rank:
            ok = paired_binaries(FTS147RANK, ranked_words_overlay, True, args.fts147rank == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts148ranges:
            mode = args.fts148ranges
            ok = paired_binaries(FTS148PLAN, ranked_ranges_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts148:
            ok = search_run(FTS148, ranked_sparse_overlay, args.fts148)
            raise SystemExit(0 if ok else 1)
        if args.fts208refs:
            mode = args.fts208refs
            ok = paired_binaries(FTS208REFS, pruned_refs_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts002ids:
            mode = args.fts002ids
            ok = paired_binaries(FTS002IDS, required_ids_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts208:
            ok = paired_binaries(FTS208, universal_required_overlay, args.fts208 != "paired", args.fts208 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts207:
            ok = paired_binaries(FTS207, covering_posting_overlay, args.fts207 != "paired", args.fts207 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts147:
            ok = search_run(FTS147, posting_window_overlay, args.fts147)
            raise SystemExit(0 if ok else 1)
        if args.fts114:
            ok = search_run(FTS114, required_posting_overlay, args.fts114)
            raise SystemExit(0 if ok else 1)
        if args.fts205init or args.fts205initmap:
            spec, overlay = ((FTS205INIT, ranked_typed_init_overlay) if args.fts205init else
                             (FTS205INITMAP, ranked_typed_init_map_overlay))
            ok = paired_binaries(spec, overlay, True, (args.fts205init or args.fts205initmap) == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205grow:
            ok = paired_binaries(FTS205GROW, ranked_grow_overlay, True, args.fts205grow == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205map:
            ok = paired_binaries(FTS205MAP, ranked_narrow_heap_overlay, True, args.fts205map == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205both:
            mode = args.fts205both
            ok = paired_binaries(FTS205BOTH, ranked_combined_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205initsuffix:
            ok = paired_binaries(FTS205INITSUFFIX, ranked_init_suffix_overlay, True, args.fts205initsuffix == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205suffix:
            ok = paired_binaries(FTS205SUFFIX, ranked_typed_suffix_overlay, True, args.fts205suffix == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts201:
            mode = args.fts201
            ok = paired_binaries(FTS201, ranked_drain_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts194suffix:
            mode = args.fts194suffix
            ok = paired_binaries(FTS194SUFFIX, ranked_suffix_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts206init:
            mode = args.fts206init
            ok = paired_binaries(FTS206INIT, ranked_init_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts206single:
            ok = paired_binaries(FTS206SINGLE, ranked_single_capacity_overlay, True, args.fts206single == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts206:
            ok = paired_binaries(FTS206, ranked_capacity_overlay, args.fts206 != "paired", args.fts206 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts205_preflight:
            print(json.dumps(ranked_preflight()))
            raise SystemExit(0)
        if args.fts205:
            ok = paired_binaries(FTS205, ranked_incremental_overlay, args.fts205 != "paired", args.fts205 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts113:
            ok = paired_binaries(FTS113, ranked_heap_overlay, args.fts113 != "paired", args.fts113 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts031rank:
            mode = args.fts031rank
            ok = paired_binaries(FTS031RANK, ranked_frequency_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts112score:
            mode = args.fts112score
            ok = paired_binaries(FTS112SCORE, ranked_single_score_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts112cover:
            ok = paired_binaries(FTS112COVER, ranked_borrow_overlay, True, args.fts112cover == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts207rank:
            mode = args.fts207rank
            ok = paired_binaries(FTS207RANK, ranked_coverage_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts112:
            ok = paired_binaries(FTS112, ranked_posting_overlay, args.fts112 != "paired", args.fts112 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts111:
            ok = paired_binaries(FTS111, bitmap_membership_overlay, args.fts111 != "paired", args.fts111 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts110multi:
            mode = args.fts110multi
            ok = paired_binaries(FTS110MULTI, multi_count_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts110containers:
            mode = args.fts110containers
            ok = paired_binaries(FTS110CONTAINERS, container_count_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts110:
            ok = paired_binaries(FTS110, bitmap_count_overlay, args.fts110 != "paired", args.fts110 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts109unary:
            mode = args.fts109unary
            ok = paired_binaries(FTS109UNARY, unary_union_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts109disjoint:
            mode = args.fts109disjoint
            ok = paired_binaries(FTS109DISJOINT, disjoint_union_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts109mixed:
            mode = args.fts109mixed
            ok = paired_binaries(FTS109MIXED, mixed_union_overlay, mode != "paired", mode == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts109:
            ok = paired_binaries(FTS109, dense_union_overlay, args.fts109 != "paired", args.fts109 == "race")
            raise SystemExit(0 if ok else 1)
        if args.fts104 == "costs":
            compare_costs(FTS104, dense_range_overlay, "FTS104_COST", "range", "TestFTS104Costs", range_resources)
            raise SystemExit(0)
        if args.fts104:
            ok = paired_binaries(FTS104, dense_range_overlay, args.fts104 != "paired", args.fts104 == "race")
            raise SystemExit(0 if ok else 1)
        if args.segments == "costs":
            compare_costs(SEGMENTS, segment_overlay, "SEGMENT_COST", "segment", "TestSegmentCosts", segment_resources)
            raise SystemExit(0)
        if args.segments:
            ok = paired_binaries(SEGMENTS, segment_overlay, args.segments != "paired", args.segments == "race")
            raise SystemExit(0 if ok else 1)
        if args.call_direct:
            race = args.call_direct == "race"
            spec = CALL_DIRECT["prepared" if race else args.call_direct]
            ok = paired_binaries(spec, call_direct_overlay, parity_only=race, race=race)
            raise SystemExit(0 if ok else 1)
        if args.call or args.call_parity or args.call_race:
            spec = CALL_VARIANTS[args.call or "prepared"]
            ok = paired_binaries(spec, call_overlay, not args.call, args.call_race)
            raise SystemExit(0 if ok else 1)
        if args.rpd066_costs:
            compare_costs(RPD066, replay_overlay, "RPD066_COST", "replay", "TestRPD066Costs", replay_resources)
            raise SystemExit(0)
        if args.rpd066 or args.rpd066_parity or args.rpd066_race:
            ok = paired_binaries(RPD066, replay_overlay, not args.rpd066, args.rpd066_race)
            raise SystemExit(0 if ok else 1)
        if args.fts082_four:
            race = args.fts082_four == "race"
            ok = paired_binaries(FTS082FOUR, trigram_four_overlay, parity_only=race, race=race)
            raise SystemExit(0 if ok else 1)
        if args.fts082 or args.fts082_parity or args.fts082_race:
            ok = paired_binaries(FTS082, trigram_overlay, not args.fts082, args.fts082_race)
            raise SystemExit(0 if ok else 1)
        if args.rpd061_costs:
            compare_costs(RPD061, audit_overlay, "RPD061_COST", "audit", "TestRPD061Costs", no_heap_growth)
            raise SystemExit(0)
        if args.rpd061 or args.rpd061_parity:
            raise SystemExit(0 if audit_run(args.rpd061_parity) else 1)
        if args.fts081_byte_race:
            raise SystemExit(0 if parser_parity(spec=FTS081BYTE, race=True) else 1)
        if args.fts081_parity:
            raise SystemExit(0 if parser_parity() else 1)
        raise SystemExit(0 if run(args.spec or FTS073) else 1)
    except (RuntimeError, FileExistsError) as error:
        raise SystemExit(str(error))
