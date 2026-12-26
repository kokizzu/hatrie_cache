# Verify pending test fixtures independently of production edits.
.PHONY: test-fts087-call
test-fts087-call:
	bash scripts/test_primary_fixtures.sh fts087

.PHONY: test-call-variants race-call-variants
test-call-variants:
	python3 -B scripts/fts073_controls.py --call-parity

race-call-variants:
	python3 -B scripts/fts073_controls.py --call-race

.PHONY: benchmark-call-prepared benchmark-call-bound benchmark-call-combined
benchmark-call-prepared benchmark-call-bound benchmark-call-combined:
	python3 -B scripts/fts073_controls.py --call $(patsubst benchmark-call-%,%,$@)

# Journal tail encoding
.PHONY: inspect-rpd101-tail
inspect-rpd101-tail:
	bash scripts/test_primary_fixtures.sh rpd101

.PHONY: test-rpd101-tail race-rpd101-tail benchmark-rpd101-tail-paired
test-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 parity

race-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 race

benchmark-rpd101-tail-paired:
	python3 -B scripts/fts073_controls.py --rpd101 paired

# Journal producer retry semantics
.PHONY: inspect-producer-order
inspect-producer-order:
	bash scripts/test_primary_fixtures.sh producer-order

# Roaring posting construction
.PHONY: inspect-fts110-count
inspect-fts110-count:
	bash scripts/test_primary_fixtures.sh fts110

.PHONY: test-fts110-count race-fts110-count benchmark-fts110-count-paired
test-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 parity

race-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 race

benchmark-fts110-count-paired:
	python3 -B scripts/fts073_controls.py --fts110 paired

.PHONY: inspect-fts109-union
inspect-fts109-union:
	bash scripts/test_primary_fixtures.sh fts109

.PHONY: test-fts109-union race-fts109-union benchmark-fts109-union-paired
test-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 parity

race-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 race

benchmark-fts109-union-paired:
	python3 -B scripts/fts073_controls.py --fts109 paired

.PHONY: inspect-fts104-range
inspect-fts104-range:
	bash scripts/test_primary_fixtures.sh fts104

.PHONY: test-fts104-range race-fts104-range benchmark-fts104-range-paired
test-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 parity

race-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 race

benchmark-fts104-range-paired:
	python3 -B scripts/fts073_controls.py --fts104 paired

# Ranked posting normalization
.PHONY: inspect-fts093-length
inspect-fts093-length:
	python3 -B scripts/inspect_fts093_length.py

# Portable journal segment descriptor ownership
.PHONY: test-segment-list race-segment-list benchmark-segment-list-paired
test-segment-list:
	python3 -B scripts/fts073_controls.py --segments parity

race-segment-list:
	python3 -B scripts/fts073_controls.py --segments race

benchmark-segment-list-paired:
	python3 -B scripts/fts073_controls.py --segments paired

.PHONY: test-rpd066-replay race-rpd066-replay
test-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066

race-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066-race

.PHONY: test-rpd066-public race-rpd066-public benchmark-rpd066-public-paired
test-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-parity

race-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-race

benchmark-rpd066-public-paired:
	python3 -B scripts/fts073_controls.py --rpd066

.PHONY: test-fts082-probes
test-fts082-probes:
	bash scripts/test_primary_fixtures.sh fts082

.PHONY: test-fts082-public-primary
test-fts082-public-primary:
	bash scripts/test_primary_fixtures.sh fts082-public

.PHONY: test-fts082-public race-fts082-public benchmark-fts082-public-paired
test-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-parity

race-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-race

benchmark-fts082-public-paired:
	python3 -B scripts/fts073_controls.py --fts082

.PHONY: test-rpd061-audit race-rpd061-audit
test-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061

race-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061-race

.PHONY: test-rpd061-paired benchmark-rpd061-paired
test-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061-parity

benchmark-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061

.PHONY: test-fts081-parser
test-fts081-parser:
	python3 -B scripts/fts073_controls.py --fts081-parity

.PHONY: test-fts081-primary
test-fts081-primary:
	bash scripts/test_primary_fixtures.sh fts081

.PHONY: test-sql-json-export race-sql-json-export
test-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export

race-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export-race

.PHONY: test-ch031-materialize-path
test-ch031-materialize-path:
	bash scripts/test_primary_fixtures.sh ch031-path

.PHONY: test-sql-json-import-recovery race-sql-json-import-recovery
test-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import

race-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import-race

.PHONY: test-sql-csv-import-recovery
test-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import

.PHONY: race-sql-csv-import-recovery
race-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import-race

.PHONY: test-sql-csv-export-primary
test-sql-csv-export-primary:
	bash scripts/test_primary_fixtures.sh csv-export

.PHONY: test-monitoring-entries-json-primary
test-monitoring-entries-json-primary:
	bash scripts/test_primary_fixtures.sh entries-json

.PHONY: test-sql-ip-json-primary
test-sql-ip-json-primary:
	bash scripts/test_primary_fixtures.sh ip-json

.PHONY: test-sql-fill-clone-primary
test-sql-fill-clone-primary:
	bash scripts/test_primary_fixtures.sh fill-clone

.PHONY: test-sql-bitmap-json-primary
test-sql-bitmap-json-primary:
	bash scripts/test_primary_fixtures.sh bitmap-json

.PHONY: test-tr31-primary-fixtures
test-tr31-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tr31

.PHONY: test-optimization-primary-fixtures
test-optimization-primary-fixtures:
	bash scripts/test_primary_fixtures.sh

.PHONY: test-tt011-primary-fixtures
test-tt011-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt011

.PHONY: test-tt024-primary-fixtures
test-tt024-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt024

.PHONY: test-ch048-primary-fixtures
test-ch048-primary-fixtures:
	bash scripts/test_primary_fixtures.sh ch048

.PHONY: test-limit-by-primary-fixtures
test-limit-by-primary-fixtures:
	bash scripts/test_primary_fixtures.sh limit-by

.PHONY: test-fts073-primary-fixtures
test-fts073-primary-fixtures:
	bash scripts/test_primary_fixtures.sh fts073

# SQL and monitoring benchmark controls and gated comparisons.
.PHONY: benchmark-fts081-parser-paired
benchmark-fts081-parser-paired:
	python3 -B scripts/fts073_controls.py --fts081

.PHONY: benchmark-sql-json-export-paired
benchmark-sql-json-export-paired:
	python3 -B scripts/fts073_controls.py --json-export

.PHONY: benchmark-ch031-materialize-path-paired
benchmark-ch031-materialize-path-paired:
	python3 -B scripts/fts073_controls.py --ch031-path

.PHONY: benchmark-sql-json-import-paired
benchmark-sql-json-import-paired:
	python3 -B scripts/fts073_controls.py --json-import

.PHONY: benchmark-sql-csv-import-paired
benchmark-sql-csv-import-paired:
	python3 -B scripts/fts073_controls.py --csv-import

.PHONY: benchmark-sql-csv-export-paired
benchmark-sql-csv-export-paired:
	python3 -B scripts/fts073_controls.py --csv-export

.PHONY: benchmark-monitoring-entries-json-paired
benchmark-monitoring-entries-json-paired:
	python3 -B scripts/fts073_controls.py --entries-json

.PHONY: benchmark-sql-ip-json-paired
benchmark-sql-ip-json-paired:
	python3 -B scripts/fts073_controls.py --ip-json

.PHONY: benchmark-sql-bitmap-json-paired
benchmark-sql-bitmap-json-paired:
	python3 -B scripts/fts073_controls.py --bitmap-json

.PHONY: benchmark-tr31-scalar-controls
benchmark-tr31-scalar-controls:
	python3 -B scripts/fts073_controls.py --tr31

.PHONY: test-fts073-controls benchmark-fts073-controls
test-fts073-controls:
	python3 -B -m unittest discover -s scripts -p 'test_fts073_controls.py' -v

benchmark-fts073-controls:
	python3 -B scripts/fts073_controls.py

.PHONY: benchmark-command-response-size-aa
benchmark-command-response-size-aa:
	GOMAXPROCS=1 \
	GO_TEST_MODE=bench \
	GO_TEST_COUNT=8 \
	GO_TEST_PACKAGE=./hat/hatCommand \
	GO_TEST_BENCH=BenchmarkCommandResponseMarshalSizeAABaseline \
	GO_TEST_BENCHTIME=200ms \
	GO_TEST_EVIDENCE_DIR=recovery-artifacts/wire-response-marshal-aa-20261205 \
	GO_TEST_SCRATCH_PREFIX=hatrie-go-response-marshal. \
	GO_TEST_TARGET='make benchmark-command-response-size-aa' \
	GO_TEST_LABEL='Command response marshal size-pass A/A calibration' \
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_c015_isolated.py

.PHONY: optimization-review-command-response-size-aa
optimization-review-command-response-size-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_wire_response_aa_report.py

.PHONY: test-mz025-active-count
test-mz025-active-count:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestTypedTableAggregateArrangementsActiveCountTracksLeases$$' \
		--evidence recovery-artifacts/mz025-active-count-20261205

.PHONY: benchmark-mz025-active-count-long-aa
.PHONY: optimization-checkpoint-view
optimization-checkpoint-view:
	python3 scripts/optimization_checkpoint_view.py

.PHONY: test-optimization-go-test-runner
OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG ?= recovery-artifacts/optimization-go-test-runner-20261208/test.log
test-optimization-go-test-runner:
	@mkdir -p $(dir $(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG))
	@python3 -B -m unittest discover -s scripts -p 'test_optimization_go_test_runner.py' -v > '$(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG)' 2>&1; status=$$?; cat '$(OPTIMIZATION_GO_TEST_RUNNER_TEST_LOG)'; exit $$status

OPTIMIZATION_SEARCH_TERM ?= TypedTableSortedArrangement
export OPTIMIZATION_SEARCH_TERM

.PHONY: optimization-search-history
optimization-search-history:
	python3 scripts/optimization_checkpoint_view.py --search "$$OPTIMIZATION_SEARCH_TERM"

.PHONY: optimization-roaring-snapshot-single-decode-fixture-syntax test-roaring-snapshot-single-decode-characterization benchmark-roaring-snapshot-single-decode-calibration test-roaring-snapshot-single-decode-process-cpu-gates benchmark-roaring-snapshot-single-decode-process-cpu-calibration
optimization-roaring-snapshot-single-decode-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_internal_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_calibration_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatDataStructure/roaring_snapshot_single_decode_process_cpu_linux_test.go

test-roaring-snapshot-single-decode-characterization: optimization-roaring-snapshot-single-decode-fixture-syntax
	@python3 -B scripts/optimization_go_test_runner.py --mode test --package ./hat/hatDataStructure --run '^TestRoaring(BitmapSnapshotRestore(Characterization|PreservesValidationErrors|SingleDecodeParity)|SnapshotRestoreCalibrationWorkloadShapes)$$' --verbose --evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

benchmark-roaring-snapshot-single-decode-calibration: optimization-roaring-snapshot-single-decode-fixture-syntax
	HATRIE_ROARING_SNAPSHOT_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestRoaringBitmapSnapshotRestoreCalibration$$' \
		--benchtime 200ms \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

test-roaring-snapshot-single-decode-process-cpu-gates: optimization-roaring-snapshot-single-decode-fixture-syntax
	@python3 -B scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestRoaringSnapshotRestoreProcessCPU(Accounting|CalibrationGates)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

benchmark-roaring-snapshot-single-decode-process-cpu-calibration: optimization-roaring-snapshot-single-decode-fixture-syntax
	HATRIE_ROARING_SNAPSHOT_PROCESS_CPU=1 PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestRoaringBitmapSnapshotRestoreProcessCPUCalibration$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/roaring-snapshot-single-decode-20261208

# Snapshot serialization and compression compatibility checks.
.PHONY: test-snapshot-gzip-compatibility test-snapshot-gzip-compatibility-race
test-snapshot-gzip-compatibility:
	sh ./scripts/test-snapshot-gzip-compatibility.sh

test-snapshot-gzip-compatibility-race:
	SNAPSHOT_GZIP_TEST_MODE=race sh ./scripts/test-snapshot-gzip-compatibility.sh

.PHONY: benchmark-snapshot-gzip-parallel-candidate
benchmark-snapshot-gzip-parallel-candidate:
	bash ./scripts/benchmark-snapshot-gzip-parallel-candidate.sh

.PHONY: verify-snapshot-gzip-parallel-candidate-script-syntax
verify-snapshot-gzip-parallel-candidate-script-syntax:
	bash -n scripts/benchmark-snapshot-gzip-parallel-candidate.sh
	bash -n scripts/test-snapshot-gzip-compatibility.sh

OPTIMIZATION_STAGE_PATCH_PATH ?=
OPTIMIZATION_STAGE_PATCH_PLAN ?= /tmp/hatrie-optimization-stage-patch-cleanup.plan
.PHONY: optimization-stage-patch-cleanup-preview optimization-stage-patch-cleanup-apply
optimization-stage-patch-cleanup-preview:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_stage_patch_cleanup.py plan --path '$(OPTIMIZATION_STAGE_PATCH_PATH)' --plan '$(OPTIMIZATION_STAGE_PATCH_PLAN)'

optimization-stage-patch-cleanup-apply:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_stage_patch_cleanup.py apply --path '$(OPTIMIZATION_STAGE_PATCH_PATH)' --plan '$(OPTIMIZATION_STAGE_PATCH_PLAN)'

.PHONY: optimization-candidate-diff
optimization-candidate-diff:
	python3 scripts/optimization_candidate_diff.py

.PHONY: stage-mz025-active-count
stage-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py

.PHONY: commit-mz025-active-count
commit-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py commit

.PHONY: push-mz025-active-count
push-mz025-active-count:
	python3 scripts/optimization_stage_mz025_active_count.py push

.PHONY: stage-mz025-progress
stage-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py stage-progress

.PHONY: commit-mz025-progress
commit-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py commit-progress

.PHONY: push-mz025-progress
push-mz025-progress:
	python3 scripts/optimization_stage_mz025_active_count.py push-progress

benchmark-mz025-active-count-long-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatSql \
		--bench '^BenchmarkTypedTableAggregateArrangementsActiveCount$$' \
		--benchtime 1s \
		--count 8 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/mz025-active-count-long-window-20261206

# RPD-011 remote-part cache eviction characterization
.PHONY: test-rpd011-remote-part-cache-eviction-parity
test-rpd011-remote-part-cache-eviction-parity:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_rpd011_test.py

.PHONY: test-rpd011-benchmark-harness benchmark-rpd011-remote-part-cache-aa benchmark-rpd011-remote-part-cache-aa-002
test-rpd011-benchmark-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_optimization_rpd011_benchmark.py' -v

benchmark-rpd011-remote-part-cache-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_rpd011_benchmark.py

benchmark-rpd011-remote-part-cache-aa-002:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_rpd011_benchmark.py --schedule 002

# CH-038 bitmap set-operation paired correctness/performance gates.
.PHONY: test-ch038-bitmap-setops-parity test-ch038-bitmap-setops-benchmark-harness benchmark-ch038-bitmap-setops-paired benchmark-ch038-bitmap-setops-paired-002
test-ch038-bitmap-setops-parity:
	bash scripts/test_ch038_bitmap_setops_parity.sh

test-ch038-bitmap-setops-benchmark-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch038_bitmap_setops_paired_benchmark.py' -v

benchmark-ch038-bitmap-setops-paired:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch038_bitmap_setops_paired_benchmark.py --schedule 001

benchmark-ch038-bitmap-setops-paired-002:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch038_bitmap_setops_paired_benchmark.py --schedule 002
