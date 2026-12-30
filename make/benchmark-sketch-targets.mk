# Sketch and filter benchmark coverage

.PHONY: test-cms-row-inputs benchmark-cms-row-restore
benchmark-cms-row-restore:
	bash scripts/test_primary_fixtures.sh cms-row-cpu

test-cms-row-inputs:
	bash scripts/test_primary_fixtures.sh cms-row-inputs

.PHONY: test-cms-row-pairs test-cms-row-safety
test-cms-row-safety:
	bash scripts/test_primary_fixtures.sh cms-row-safety

test-cms-row-pairs:
	bash scripts/test_primary_fixtures.sh cms-row-pairs

.PHONY: test-cms-decode-heap
test-cms-decode-heap:
	bash scripts/test_primary_fixtures.sh cms-decode

.PHONY: test-hll-payload-inputs benchmark-hll-payload
benchmark-hll-payload:
	bash scripts/test_primary_fixtures.sh hll-payload-cpu

test-hll-payload-inputs:
	bash scripts/test_primary_fixtures.sh hll-payload-inputs

.PHONY: test-hll-payload-heap test-hll-payload-safety
test-hll-payload-safety:
	bash scripts/test_primary_fixtures.sh hll-payload-safety

test-hll-payload-heap:
	bash scripts/test_primary_fixtures.sh hll-payload

.PHONY: test-tdigest-payload-inputs benchmark-tdigest-payload
benchmark-tdigest-payload:
	bash scripts/test_primary_fixtures.sh tdigest-cpu

test-tdigest-payload-inputs:
	bash scripts/test_primary_fixtures.sh tdigest-inputs

.PHONY: test-tdigest-payload-heap test-tdigest-payload-safety
test-tdigest-payload-safety:
	bash scripts/test_primary_fixtures.sh tdigest-safety

test-tdigest-payload-heap:
	bash scripts/test_primary_fixtures.sh tdigest-payload

.PHONY: test-tdigest-decode-heap
test-tdigest-decode-heap:
	bash scripts/test_primary_fixtures.sh tdigest-decode

.PHONY: test-quantile-class-accounting test-quantile-cache-classes
test-quantile-class-accounting:
	python3 -B -m unittest discover -s scripts -p 'test_quantile_memory.py'

test-quantile-cache-classes: test-quantile-class-accounting
	bash scripts/test_primary_fixtures.sh quantile-classes

.PHONY: test-quantile-size-consumers
test-quantile-size-consumers:
	bash scripts/test_primary_fixtures.sh quantile-consumers

.PHONY: test-quantile-reachability
test-quantile-reachability:
	bash scripts/test_primary_fixtures.sh quantile-reach

.PHONY: test-quantile-cache-memory
test-quantile-cache-memory:
	bash scripts/test_primary_fixtures.sh quantile-memory

.PHONY: benchmark-quantile-size
benchmark-quantile-size:
	bash scripts/test_primary_fixtures.sh quantile-cpu

.PHONY: test-quantile-size-inputs
test-quantile-size-inputs:
	bash scripts/test_primary_fixtures.sh quantile-inputs

.PHONY: test-quantile-size-heap
test-quantile-size-heap:
	bash scripts/test_primary_fixtures.sh quantile-heap

.PHONY: test-quantile-size-race-vet
test-quantile-size-race-vet:
	bash scripts/test_primary_fixtures.sh quantile-size

.PHONY: test-tdigest-strict-right-tail-aa-harness test-tdigest-strict-right-tail-aa
test-tdigest-strict-right-tail-aa-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/tdigest_strict_right_tail_aa_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTDigestStrictRightTailAAHarness$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tdigest-strict-right-tail-20261210

test-tdigest-strict-right-tail-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/tdigest_strict_right_tail_aa_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTDigestStrictRightTailAA$$' \
		--benchtime 2s \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/tdigest-strict-right-tail-20261210

.PHONY: test-tdigest-strict-right-tail-parity
test-tdigest-strict-right-tail-parity:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/tdigest_strict_right_tail_candidate_test.go
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestTDigestStrictRightTailParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/tdigest-strict-right-tail-20261210

bench-quantile-batch:
	QUANTILE_BATCH_PATH_BENCH='$(QUANTILE_BATCH_PATH_BENCH)' QUANTILE_BATCH_ALTERNATING_BENCH='$(QUANTILE_BATCH_ALTERNATING_BENCH)' QUANTILE_BATCH_ALTERNATING_BENCHTIME='$(QUANTILE_BATCH_ALTERNATING_BENCHTIME)' QUANTILE_BATCH_CONTROL_BENCH='$(QUANTILE_BATCH_CONTROL_BENCH)' QUANTILE_BATCH_CONTROL_BENCHTIME='$(QUANTILE_BATCH_CONTROL_BENCHTIME)' QUANTILE_BATCH_BASELINE_BINARY='$(QUANTILE_BATCH_BASELINE_BINARY)' QUANTILE_BATCH_CANDIDATE_BINARY='$(QUANTILE_BATCH_CANDIDATE_BINARY)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-quantile-batch.sh

bench-roaring-batch:
	ROARING_BATCH_PATH_BENCH='$(ROARING_BATCH_PATH_BENCH)' ROARING_BATCH_ALTERNATING_BENCH='$(ROARING_BATCH_ALTERNATING_BENCH)' ROARING_BATCH_ALTERNATING_BENCHTIME='$(ROARING_BATCH_ALTERNATING_BENCHTIME)' ROARING_BATCH_CONTROL_BENCH='$(ROARING_BATCH_CONTROL_BENCH)' ROARING_BATCH_CONTROL_BENCHTIME='$(ROARING_BATCH_CONTROL_BENCHTIME)' ROARING_BATCH_BASELINE_BINARY='$(ROARING_BATCH_BASELINE_BINARY)' ROARING_BATCH_CANDIDATE_BINARY='$(ROARING_BATCH_CANDIDATE_BINARY)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-roaring-batch.sh

bench-topk-scalar:
	TOP_K_SCALAR_BENCH='$(TOP_K_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-topk-scalar.sh

bench-bloom-scalar:
	BLOOM_SCALAR_BENCH='$(BLOOM_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-bloom-scalar.sh

bench-cuckoo-scalar:
	CUCKOO_SCALAR_BENCH='$(CUCKOO_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-cuckoo-scalar.sh

bench-hll-scalar:
	HLL_SCALAR_BENCH='$(HLL_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-hll-scalar.sh

bench-cms-scalar:
	CMS_SCALAR_BENCH='$(CMS_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-cms-scalar.sh

bench-set-scalar-generic:
	SET_SCALAR_GENERIC_BENCH='$(SET_SCALAR_GENERIC_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-set-scalar-generic.sh

bench-priority-queue-scalar:
	PRIORITY_QUEUE_SCALAR_BENCH='$(PRIORITY_QUEUE_SCALAR_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-priority-queue-scalar.sh
