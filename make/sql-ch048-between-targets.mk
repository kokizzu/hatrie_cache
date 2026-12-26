.PHONY: benchmark-ch048-between
benchmark-ch048-between:
	bash scripts/benchmark-ch048-between.sh

.PHONY: test-ch048-closed-schedule
test-ch048-closed-schedule:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch048_closed_schedule.py' -v; \
		test_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$test_status -ne 0 ]; then exit $$test_status; fi; \
		exit $$audit_status

.PHONY: test-ch048-between
test-ch048-between:
	bash scripts/test-ch048-between.sh

.PHONY: test-ch048-between-thread-cpu-controller
test-ch048-between-thread-cpu-controller:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch048_between_thread_cpu.py' -v; \
		test_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$test_status -ne 0 ]; then exit $$test_status; fi; \
		exit $$audit_status

.PHONY: optimization-ch048-between-thread-cpu-fixture-syntax test-ch048-between-thread-cpu-go-harness
optimization-ch048-between-thread-cpu-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch048_dynamic_between_thread_cpu_linux_test.go

test-ch048-between-thread-cpu-go-harness: optimization-ch048-between-thread-cpu-fixture-syntax
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH048DynamicBetweenThreadCPU(Accounting|ScheduleAndHostGate|ControlAndCandidateGates|RejectsRowFallback)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch048-dynamic-numeric-between-thread-cpu-20261221; \
		go_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$go_status -ne 0 ]; then exit $$go_status; fi; \
		exit $$audit_status

.PHONY: benchmark-ch048-between-thread-cpu
benchmark-ch048-between-thread-cpu:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark_ch048_thread_cpu.py

.PHONY: format-ch048-between
format-ch048-between:
	bash scripts/format-ch048-between.sh

.PHONY: test-ch048-between-package race-ch048-between vet-ch048-between verify-ch048-between-docs review-ch048-between stage-ch048-between commit-ch048-between push-ch048-between
test-ch048-between-package:
	bash scripts/test-ch048-between-package.sh
race-ch048-between:
	bash scripts/race-ch048-between.sh
vet-ch048-between:
	bash scripts/vet-ch048-between.sh
verify-ch048-between-docs:
	bash scripts/verify-ch048-between-docs.sh
review-ch048-between:
	bash scripts/review-ch048-between.sh
stage-ch048-between:
	bash scripts/stage-ch048-between.sh
commit-ch048-between:
	bash scripts/commit-ch048-between.sh
push-ch048-between:
	bash scripts/push-ch048-between.sh
