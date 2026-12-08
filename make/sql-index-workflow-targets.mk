# sql-index-workflow-targets
.PHONY: test-sql-expression-index
test-sql-expression-index:
	sh ./scripts/test-sql-expression-index.sh
.PHONY: benchmark-sql-expression-index
benchmark-sql-expression-index:
	sh ./scripts/benchmark-sql-expression-index.sh
.PHONY: test-race-sql-expression-index
test-race-sql-expression-index:
	sh ./scripts/test-race-sql-expression-index.sh
.PHONY: verify-sql-expression-index
verify-sql-expression-index:
	sh ./scripts/verify-sql-expression-index.sh
.PHONY: deliver-sql-expression-index-plan verify-sql-expression-index-delivery deliver-sql-expression-index unstage-sql-expression-index check-sql-expression-index-stage
deliver-sql-expression-index-plan:
	sh ./scripts/deliver-sql-expression-index.sh plan
verify-sql-expression-index-delivery:
	sh ./scripts/deliver-sql-expression-index.sh verify
deliver-sql-expression-index:
	sh ./scripts/deliver-sql-expression-index.sh apply
unstage-sql-expression-index:
	sh ./scripts/deliver-sql-expression-index.sh unstage
check-sql-expression-index-stage:
	sh ./scripts/deliver-sql-expression-index.sh check-stage
.PHONY: test-race-sql-index-in
test-race-sql-index-in:
	sh ./scripts/test-race-sql-index-in.sh

.PHONY: verify-sql-index-in
verify-sql-index-in:
	sh ./scripts/verify-sql-index-in.sh
.PHONY: test-sql-index-in
test-sql-index-in:
	sh ./scripts/test-sql-index-in.sh
.PHONY: benchmark-sql-index-in
benchmark-sql-index-in:
	sh ./scripts/benchmark-sql-index-in.sh
.PHONY: deliver-sql-index-in-plan verify-sql-index-in-delivery deliver-sql-index-in check-sql-index-in-stage
deliver-sql-index-in-plan:
	sh ./scripts/deliver-sql-index-in.sh plan
verify-sql-index-in-delivery:
	sh ./scripts/deliver-sql-index-in.sh verify
deliver-sql-index-in:
	sh ./scripts/deliver-sql-index-in.sh apply
check-sql-index-in-stage:
	sh ./scripts/deliver-sql-index-in.sh check-stage

.PHONY: optimization-sql-bitmap-string-dictionary-syntax
optimization-sql-bitmap-string-dictionary-syntax:
	python3 -B scripts/optimization_fixture_syntax.py --fixture hat/hatCache/sql_bitmap_string_dictionary_test.go

.PHONY: test-sql-bitmap-string-dictionary-original-red
test-sql-bitmap-string-dictionary-original-red:
	python3 -B scripts/optimization_test_run.py --expect red --package ./hat/hatCache --run '^TestSQLJSONBitmapStringDictionaryBuildAllocationBudget$$' --log recovery-artifacts/sql-bitmap-string-dictionary-current-20261209/baseline-allocation-red.log --expected-failure 'string bitmap build allocations ='

.PHONY: test-sql-bitmap-string-dictionary-original-contracts
test-sql-bitmap-string-dictionary-original-contracts:
	python3 -B scripts/optimization_test_run.py --expect pass --package ./hat/hatCache --run '^TestSQLJSONBitmapStringDictionary(Contracts|RetainedHeap)$$' --log recovery-artifacts/sql-bitmap-string-dictionary-current-20261209/baseline-contracts.log

.PHONY: test-sql-bitmap-string-dictionary-paired-metric-spreads
test-sql-bitmap-string-dictionary-paired-metric-spreads:
	python3 -B scripts/optimization_go_test_runner.py --mode test --package ./hat/hatCache --run '^TestSQLJSONBitmapStringDictionaryPairedMetricSpreads$$' --verbose --evidence recovery-artifacts/sql-bitmap-string-dictionary-current-20261209

.PHONY: test-sql-bitmap-string-dictionary-original-retained
test-sql-bitmap-string-dictionary-original-retained:
	python3 -B scripts/optimization_go_test_runner.py --mode test --package ./hat/hatCache --run '^TestSQLJSONBitmapStringDictionaryRetainedHeap$$' --verbose --evidence recovery-artifacts/sql-bitmap-string-dictionary-current-20261209

.PHONY: benchmark-sql-bitmap-string-dictionary-paired
benchmark-sql-bitmap-string-dictionary-paired:
	python3 -B scripts/optimization_go_test_runner.py --mode benchmark --package ./hat/hatCache --bench '^BenchmarkSQLJSONBitmapStringDictionaryPaired$$' --benchtime 1x --count 1 --gomaxprocs 2 --pin-one-cpu --evidence recovery-artifacts/sql-bitmap-string-dictionary-current-20261209
