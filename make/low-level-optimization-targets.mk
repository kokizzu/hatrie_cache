.PHONY: format-hash-key-fastpath test-hash-key-fastpath test-hash-key-fastpath-package benchmark-hash-key-baseline benchmark-hash-key-fastpath race-hash-key-fastpath
format-hash-key-fastpath:
	bash scripts/format-hash-key-fastpath.sh

test-hash-key-fastpath:
	bash scripts/test-hash-key-fastpath.sh

test-hash-key-fastpath-package:
	bash scripts/test-hash-package.sh

benchmark-hash-key-baseline:
	bash scripts/benchmark-hash-key-baseline.sh

benchmark-hash-key-fastpath:
	bash scripts/benchmark-hash-key-fastpath.sh

race-hash-key-fastpath:
	bash scripts/race-hash-key-fastpath.sh

.PHONY: stage-hash-key-fastpath commit-hash-key-fastpath push-hash-key-fastpath
stage-hash-key-fastpath:
	bash scripts/deliver-hash-key-fastpath.sh stage

commit-hash-key-fastpath:
	bash scripts/deliver-hash-key-fastpath.sh commit

push-hash-key-fastpath:
	bash scripts/deliver-hash-key-fastpath.sh push

.PHONY: format-rate-limiter-allow-n test-rate-limiter-allow-n test-rate-limiter-package benchmark-rate-limiter-single-baseline benchmark-rate-limiter-single benchmark-rate-limiter-allow-n-baseline benchmark-rate-limiter-allow-n race-rate-limiter-allow-n
format-rate-limiter-allow-n:
	bash scripts/format-rate-limiter-allow-n.sh

test-rate-limiter-allow-n:
	bash scripts/test-rate-limiter-allow-n.sh

test-rate-limiter-package:
	bash scripts/test-rate-limiter-package.sh

benchmark-rate-limiter-single-baseline:
	bash scripts/benchmark-rate-limiter-single-baseline.sh

benchmark-rate-limiter-single:
	bash scripts/benchmark-rate-limiter-single.sh

benchmark-rate-limiter-allow-n-baseline:
	bash scripts/benchmark-rate-limiter-allow-n-baseline.sh

benchmark-rate-limiter-allow-n:
	bash scripts/benchmark-rate-limiter-allow-n.sh

race-rate-limiter-allow-n:
	bash scripts/race-rate-limiter-allow-n.sh

.PHONY: stage-rate-limiter-allow-n commit-rate-limiter-allow-n push-rate-limiter-allow-n
stage-rate-limiter-allow-n:
	bash scripts/deliver-rate-limiter-allow-n.sh stage

commit-rate-limiter-allow-n:
	bash scripts/deliver-rate-limiter-allow-n.sh commit

push-rate-limiter-allow-n:
	bash scripts/deliver-rate-limiter-allow-n.sh push

.PHONY: format-http-stream-reuse test-http-stream-reuse test-http-stream-package benchmark-http-stream-reuse-baseline benchmark-http-stream-reuse race-http-stream-reuse
format-http-stream-reuse:
	bash scripts/format-http-stream-reuse.sh

test-http-stream-reuse:
	bash scripts/test-http-stream-reuse.sh

test-http-stream-package:
	bash scripts/test-http-stream-package.sh

benchmark-http-stream-reuse-baseline:
	bash scripts/benchmark-http-stream-reuse-baseline.sh

benchmark-http-stream-reuse:
	bash scripts/benchmark-http-stream-reuse.sh

race-http-stream-reuse:
	bash scripts/race-http-stream-reuse.sh

.PHONY: stage-http-stream-reuse commit-http-stream-reuse push-http-stream-reuse
stage-http-stream-reuse:
	bash scripts/deliver-http-stream-reuse.sh stage

commit-http-stream-reuse:
	bash scripts/deliver-http-stream-reuse.sh commit

push-http-stream-reuse:
	bash scripts/deliver-http-stream-reuse.sh push

# HyperLogLog snapshot restore parity coverage.
.PHONY: optimization-hll-snapshot-restore-fixture-syntax test-hll-snapshot-restore-parity test-hll-snapshot-restore-package
optimization-hll-snapshot-restore-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/hyperloglog_snapshot_restore_candidate_test.go

test-hll-snapshot-restore-parity: optimization-hll-snapshot-restore-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestHyperLogLogSnapshotRestoreCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/hll-snapshot-restore-20261207

test-hll-snapshot-restore-package: optimization-hll-snapshot-restore-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '.' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/hll-snapshot-restore-20261207

# OrderedIndex rekey calibration uses the retained parity helper and a pinned, longer-window A/A.
.PHONY: optimization-ordered-index-rekey-calibration-fixture-syntax test-ordered-index-rekey-calibration-timer-smoke test-ordered-index-rekey-pinned-calibration
optimization-ordered-index-rekey-calibration-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ordered_index_rekey_calibration_test.go

test-ordered-index-rekey-calibration-timer-smoke: optimization-ordered-index-rekey-calibration-fixture-syntax
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestOrderedIndexRekeyCalibrationTimerSmoke$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ordered-index-rekey-single-shift-20261206; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ordered-index-rekey-pinned-calibration: test-ordered-index-rekey-calibration-timer-smoke
	@$(MAKE) -s test-ordered-index-rekey-parity; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestOrderedIndexRekeyPinnedCalibration$$' \
		--benchtime 2s \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ordered-index-rekey-single-shift-20261206; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

# TupleMultikeyIndex.Set small-key scratch experiment: exact parity first, then gated A/A.
.PHONY: optimization-tuple-multikey-set-scratch-fixture-syntax test-tuple-multikey-set-scratch-parity test-tuple-multikey-set-scratch-package benchmark-tuple-multikey-set-scratch-candidate-aa benchmark-tuple-multikey-set-scratch-production-aa
optimization-tuple-multikey-set-scratch-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/tuple_multikey_set_scratch_candidate_test.go

test-tuple-multikey-set-scratch-parity: optimization-tuple-multikey-set-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTupleMultikeyIndexSmallScratchCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tuple-multikey-set-small-scratch-20261208

test-tuple-multikey-set-scratch-package: optimization-tuple-multikey-set-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '.' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tuple-multikey-set-small-scratch-20261208

benchmark-tuple-multikey-set-scratch-candidate-aa: optimization-tuple-multikey-set-scratch-fixture-syntax
	HATRIE_TUPLE_MULTIKEY_SCRATCH_CANDIDATE_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTupleMultikeySetSmallScratchCandidateAA$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tuple-multikey-set-small-scratch-20261208

benchmark-tuple-multikey-set-scratch-production-aa: optimization-tuple-multikey-set-scratch-fixture-syntax
	HATRIE_TUPLE_MULTIKEY_SCRATCH_PRODUCTION_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTupleMultikeySetSmallScratchProductionAA$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tuple-multikey-set-small-scratch-20261208
