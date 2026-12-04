.PHONY: branch-review-restore-wire-values-test optimization-cmd-proto-values-fixture-syntax optimization-replay-harness-syntax optimization-review-command-wire-values optimization-tmp-current-status summarize-command-wire-values-benchmarks optimization-normalize-benchmark-logs optimization-publish-values-plan optimization-publish-values-stage optimization-publish-values-review optimization-publish-values-commit optimization-publish-values-push test-command-wire-values-expected-red test-command-wire-values-parity-baseline benchmark-command-wire-values-baseline test-command-wire-values-candidate race-command-wire-values-candidate test-command-wire-package-candidate vet-command-wire-package-candidate benchmark-command-wire-values-candidate

branch-review-restore-wire-values-test:
	python3 scripts/branch_review_restore_wire_values_test.py

optimization-cmd-proto-values-fixture-syntax: branch-review-restore-wire-values-test
	python3 scripts/optimization_fixture_syntax.py

optimization-tmp-current-status:
	python3 scripts/optimization_tmp_status.py

optimization-replay-harness-syntax:
	python3 scripts/optimization_harness_syntax.py

optimization-review-command-wire-values:
	python3 scripts/optimization_wire_values_review.py

summarize-command-wire-values-benchmarks:
	python3 scripts/optimization_summarize_values_benchmarks.py

optimization-normalize-benchmark-logs:
	python3 scripts/optimization_normalize_benchmark_logs.py

optimization-publish-values-plan:
	python3 scripts/optimization_publish_values.py plan

optimization-publish-values-stage:
	python3 scripts/optimization_publish_values.py stage

optimization-publish-values-review:
	python3 scripts/optimization_publish_values.py review

optimization-publish-values-commit:
	python3 scripts/optimization_publish_values.py commit

optimization-publish-values-push:
	python3 scripts/optimization_publish_values.py push

test-command-wire-values-expected-red: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_expected_red.py

test-command-wire-values-parity-baseline: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --package ./hat/hatCommand --run '^(TestPooledCommandRequestValuesParityAndErrorRecovery|TestCommandRequestBodyProtobufValuesErrorRecovery)$$' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-parity.log

benchmark-command-wire-values-baseline: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --mode benchmark --package ./hat/hatCommand --run '^$$' --bench '^BenchmarkCommandRequestBodyProtobufValues$$' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/baseline-benchmark.log

test-command-wire-values-candidate: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --package ./hat/hatCommand --run '^(TestFillCacheCommandRequestProtoReusesBoundedValuesBacking|TestReleaseCommandRequestProtoRetainsBoundedValuesAndClearsReferences|TestPooledCommandRequestValuesParityAndErrorRecovery|TestCommandRequestBodyProtobufValuesErrorRecovery)$$' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-contract.log

race-command-wire-values-candidate: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --mode race --package ./hat/hatCommand --run '^(TestFillCacheCommandRequestProtoReusesBoundedValuesBacking|TestReleaseCommandRequestProtoRetainsBoundedValuesAndClearsReferences|TestPooledCommandRequestValuesParityAndErrorRecovery|TestCommandRequestBodyProtobufValuesErrorRecovery)$$' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-race.log

test-command-wire-package-candidate: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --package ./hat/hatCommand --run '.' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-package.log

vet-command-wire-package-candidate: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --mode vet --package ./hat/hatCommand --run '.' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-vet.log

benchmark-command-wire-values-candidate: optimization-replay-harness-syntax optimization-cmd-proto-values-fixture-syntax
	python3 scripts/optimization_test_run.py --expect pass --mode benchmark --package ./hat/hatCommand --run '^$$' --bench '^BenchmarkCommandRequestBodyProtobufValues$$' --log recovery-artifacts/cmd-proto-values-reuse-upstream-20261204/candidate-benchmark.log
