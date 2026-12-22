# CH048_NULL_FEATURE_TARGETS_BEGIN
.PHONY: test-ch048-null
test-ch048-null:
	bash scripts/test-ch048-null.sh

.PHONY: format-ch048-null
format-ch048-null:
	bash scripts/format-ch048-null.sh

.PHONY: test-ch048-null-package
test-ch048-null-package:
	bash scripts/test-ch048-null-package.sh

.PHONY: race-ch048-null
race-ch048-null:
	bash scripts/race-ch048-null.sh

.PHONY: vet-ch048-null
vet-ch048-null:
	bash scripts/vet-ch048-null.sh

.PHONY: verify-ch048-null-docs
verify-ch048-null-docs:
	bash scripts/verify-ch048-null-docs.sh

.PHONY: review-ch048-null
review-ch048-null:
	bash scripts/review-ch048-null.sh

.PHONY: stage-ch048-null
stage-ch048-null:
	bash scripts/stage-ch048-null.sh

.PHONY: commit-ch048-null
commit-ch048-null:
	bash scripts/commit-ch048-null.sh

.PHONY: push-ch048-null
push-ch048-null:
	bash scripts/push-ch048-null.sh
# CH048_NULL_FEATURE_TARGETS_END
# CH048_NUMERIC_IN_FEATURE_TARGETS_BEGIN
.PHONY: test-ch048-numeric-in-package
test-ch048-numeric-in-package:
	bash scripts/test-ch048-numeric-in-package.sh

.PHONY: race-ch048-numeric-in
race-ch048-numeric-in:
	bash scripts/race-ch048-numeric-in.sh

.PHONY: vet-ch048-numeric-in
vet-ch048-numeric-in:
	bash scripts/vet-ch048-numeric-in.sh

.PHONY: verify-ch048-numeric-in-docs
verify-ch048-numeric-in-docs:
	bash scripts/verify-ch048-numeric-in-docs.sh

.PHONY: review-ch048-numeric-in
review-ch048-numeric-in:
	bash scripts/review-ch048-numeric-in.sh

.PHONY: stage-ch048-numeric-in
stage-ch048-numeric-in:
	bash scripts/stage-ch048-numeric-in.sh

.PHONY: commit-ch048-numeric-in
commit-ch048-numeric-in:
	bash scripts/commit-ch048-numeric-in.sh

.PHONY: push-ch048-numeric-in
push-ch048-numeric-in:
	bash scripts/push-ch048-numeric-in.sh
# CH048_NUMERIC_IN_FEATURE_TARGETS_END
# CH038_OR_NULL_COLUMNAR_FEATURE_TARGETS_BEGIN
.PHONY: test-ch038-or-null-columnar
test-ch038-or-null-columnar:
	bash scripts/test-ch038-or-null-columnar.sh

.PHONY: test-ch038-or-null-columnar-package
test-ch038-or-null-columnar-package:
	bash scripts/test-ch038-or-null-columnar-package.sh

.PHONY: benchmark-ch038-or-null-columnar
benchmark-ch038-or-null-columnar:
	bash scripts/benchmark-ch038-or-null-columnar.sh

.PHONY: format-ch038-or-null-columnar
format-ch038-or-null-columnar:
	bash scripts/format-ch038-or-null-columnar.sh

.PHONY: race-ch038-or-null-columnar
race-ch038-or-null-columnar:
	bash scripts/race-ch038-or-null-columnar.sh

.PHONY: vet-ch038-or-null-columnar
vet-ch038-or-null-columnar:
	bash scripts/vet-ch038-or-null-columnar.sh

.PHONY: verify-ch038-or-null-columnar-docs
verify-ch038-or-null-columnar-docs:
	bash scripts/verify-ch038-or-null-columnar-docs.sh

.PHONY: review-ch038-or-null-columnar
review-ch038-or-null-columnar:
	bash scripts/review-ch038-or-null-columnar.sh

.PHONY: stage-ch038-or-null-columnar
stage-ch038-or-null-columnar:
	bash scripts/stage-ch038-or-null-columnar.sh

.PHONY: commit-ch038-or-null-columnar
commit-ch038-or-null-columnar:
	bash scripts/commit-ch038-or-null-columnar.sh

.PHONY: push-ch038-or-null-columnar
push-ch038-or-null-columnar:
	bash scripts/push-ch038-or-null-columnar.sh
# CH038_OR_NULL_COLUMNAR_FEATURE_TARGETS_END
# CH037_COLUMNAR_ARRAY_JOIN_FEATURE_TARGETS_BEGIN
.PHONY: test-ch037-columnar-array-join
test-ch037-columnar-array-join:
	bash scripts/test-ch037-columnar-array-join.sh

.PHONY: benchmark-ch037-columnar-array-join
benchmark-ch037-columnar-array-join:
	bash scripts/benchmark-ch037-columnar-array-join.sh

.PHONY: format-ch037-columnar-array-join
format-ch037-columnar-array-join:
	bash scripts/format-ch037-columnar-array-join.sh

.PHONY: test-ch037-columnar-array-join-package
test-ch037-columnar-array-join-package:
	bash scripts/test-ch037-columnar-array-join-package.sh

.PHONY: race-ch037-columnar-array-join
race-ch037-columnar-array-join:
	bash scripts/race-ch037-columnar-array-join.sh

.PHONY: vet-ch037-columnar-array-join
vet-ch037-columnar-array-join:
	bash scripts/vet-ch037-columnar-array-join.sh

.PHONY: verify-ch037-columnar-array-join-docs
verify-ch037-columnar-array-join-docs:
	bash scripts/verify-ch037-columnar-array-join-docs.sh

.PHONY: review-ch037-columnar-array-join
review-ch037-columnar-array-join:
	bash scripts/review-ch037-columnar-array-join.sh

.PHONY: stage-ch037-columnar-array-join
stage-ch037-columnar-array-join:
	bash scripts/stage-ch037-columnar-array-join.sh

.PHONY: commit-ch037-columnar-array-join
commit-ch037-columnar-array-join:
	bash scripts/commit-ch037-columnar-array-join.sh

.PHONY: push-ch037-columnar-array-join
push-ch037-columnar-array-join:
	bash scripts/push-ch037-columnar-array-join.sh

.PHONY: optimization-ch037-columnar-nested-array-join-fixture-syntax test-ch037-columnar-nested-array-join-candidate-parity
optimization-ch037-columnar-nested-array-join-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch037_columnar_nested_array_join_candidate_test.go

test-ch037-columnar-nested-array-join-candidate-parity: optimization-ch037-columnar-nested-array-join-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH037ColumnarNestedArrayJoinCandidate' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/ch037-columnar-nested-array-join-20261207

# CH037_COLUMNAR_ARRAY_JOIN_FEATURE_TARGETS_END
# MZ009_VALIDITY_PARTITION_PRUNING_FEATURE_TARGETS_BEGIN
.PHONY: test-mz009-validity-partition-pruning
test-mz009-validity-partition-pruning:
	bash scripts/test-mz009-validity-partition-pruning.sh

.PHONY: benchmark-mz009-validity-partition-pruning
benchmark-mz009-validity-partition-pruning:
	bash scripts/benchmark-mz009-validity-partition-pruning.sh





.PHONY: format-mz009-validity-partition-pruning
format-mz009-validity-partition-pruning:
	bash scripts/format-mz009-validity-partition-pruning.sh

.PHONY: test-mz009-validity-partition-pruning-package
test-mz009-validity-partition-pruning-package:
	bash scripts/test-mz009-validity-partition-pruning-package.sh

.PHONY: race-mz009-validity-partition-pruning
race-mz009-validity-partition-pruning:
	bash scripts/race-mz009-validity-partition-pruning.sh

.PHONY: vet-mz009-validity-partition-pruning
vet-mz009-validity-partition-pruning:
	bash scripts/vet-mz009-validity-partition-pruning.sh

.PHONY: verify-mz009-validity-partition-pruning-docs
verify-mz009-validity-partition-pruning-docs:
	bash scripts/verify-mz009-validity-partition-pruning-docs.sh

.PHONY: review-mz009-validity-partition-pruning
review-mz009-validity-partition-pruning:
	bash scripts/review-mz009-validity-partition-pruning.sh

.PHONY: stage-mz009-validity-partition-pruning
stage-mz009-validity-partition-pruning:
	bash scripts/stage-mz009-validity-partition-pruning.sh

.PHONY: commit-mz009-validity-partition-pruning
commit-mz009-validity-partition-pruning:
	bash scripts/commit-mz009-validity-partition-pruning.sh

.PHONY: push-mz009-validity-partition-pruning
push-mz009-validity-partition-pruning:
	bash scripts/push-mz009-validity-partition-pruning.sh

.PHONY: optimization-m052aa-join-frame-fixture-syntax
optimization-m052aa-join-frame-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py --fixture hat/hatSql/m052aa_auto_native_join_test.go

.PHONY: test-m052aa-join-frame-parity
test-m052aa-join-frame-parity: optimization-m052aa-join-frame-fixture-syntax
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='^TestM052AA(ReusableJoinFrameMatchesMergeSQLRows|NativeJoinReusableFrameMatchesFallback)$$' \
	GO_TEST_TARGET='make test-m052aa-join-frame-parity' \
	GO_TEST_LABEL='M052aa reusable join frame parity' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/m052aa-join-frame-reuse-20261206' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-m052aa-join-frame.' \
	python3 scripts/test_c015_isolated.py

.PHONY: test-m052aa-join-frame-aa-controller
test-m052aa-join-frame-aa-controller:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_m052aa_join_frame_aa.py

.PHONY: optimization-m052aa-join-frame-aa-fixture-syntax
optimization-m052aa-join-frame-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py --fixture hat/hatSql/m052aa_join_frame_calibration_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py --fixture hat/hatSql/m052aa_join_frame_calibration_helpers_test.go

.PHONY: test-m052aa-join-frame-aa-harness
test-m052aa-join-frame-aa-harness: optimization-m052aa-join-frame-aa-fixture-syntax
	python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestM052AA(ReusableJoinFrameMatchesMergeSQLRows|NativeJoinReusableFrameMatchesFallback|JoinFramePinnedHarness.*)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/m052aa-join-frame-reuse-20261219

.PHONY: benchmark-m052aa-join-frame-pinned-aa
benchmark-m052aa-join-frame-pinned-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/m052aa_join_frame_aa.py

.PHONY: test-m052ae-left-paired-control
test-m052ae-left-paired-control:
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='^TestM052AELeftPairedControl' \
	GO_TEST_TARGET='make test-m052ae-left-paired-control' \
	GO_TEST_LABEL='M052ae paired LEFT control harness' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/m052ae-left-paired-aa-20261218' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-m052ae-left.' \
	python3 scripts/test_c015_isolated.py

.PHONY: test-m052ae-left-paired-aa-controller
test-m052ae-left-paired-aa-controller:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_m052ae_left_paired_aa.py

.PHONY: test-m052ae-left-paired-aa-harness
test-m052ae-left-paired-aa-harness: test-m052ae-left-paired-aa-controller
	GO_TEST_PACKAGE=./hat/hatSql \
	GO_TEST_RUN='^TestM052AELeftPairedAA' \
	GO_TEST_TARGET='make test-m052ae-left-paired-aa-harness' \
	GO_TEST_LABEL='M052ae paired LEFT A/A runner harness' \
	GO_TEST_EVIDENCE_DIR='recovery-artifacts/m052ae-left-paired-aa-20261223-s003' \
	GO_TEST_SCRATCH_PREFIX='hatrie-go-test-m052ae-left.' \
	python3 scripts/test_c015_isolated.py

.PHONY: benchmark-m052ae-left-paired-aa
benchmark-m052ae-left-paired-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/m052ae_left_paired_aa.py
