.PHONY: test-ch030-dynamic-map-exists-baseline
test-ch030-dynamic-map-exists-baseline:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030' \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261213

.PHONY: test-ch030-dynamic-map-exists-parity
test-ch030-dynamic-map-exists-parity:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsCandidate' \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261213

.PHONY: optimization-ch030-dynamic-map-exists-aa-fixture-syntax test-ch030-dynamic-map-exists-aa-gate test-ch030-dynamic-map-exists-aa-harness benchmark-ch030-dynamic-map-exists-aa test-ch030-dynamic-map-exists-aa-v3-gate test-ch030-dynamic-map-exists-aa-v3-go test-ch030-dynamic-map-exists-aa-host-cpu-limit benchmark-ch030-dynamic-map-exists-aa-v3 test-ch030-dynamic-map-exists-aa-v4-gate test-ch030-dynamic-map-exists-aa-v4-go test-ch030-dynamic-map-exists-aa-v4-harness benchmark-ch030-dynamic-map-exists-aa-v4
optimization-ch030-dynamic-map-exists-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch030_dynamic_map_exists_aa_test.go

test-ch030-dynamic-map-exists-aa-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v3-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa_v3.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v4-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa_v4.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v4-go:
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAAV4(Schedule|OptInGate)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261217-v4; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v4-harness: optimization-ch030-dynamic-map-exists-aa-fixture-syntax test-ch030-dynamic-map-exists-aa-v4-gate test-ch030-dynamic-map-exists-aa-v4-go

test-ch030-dynamic-map-exists-aa-v3-go:
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAAV3(Schedule|BlockMeans)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261217-v3; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-host-cpu-limit:
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAAHostCPULimit' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261217-v4-cpu-gate; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-harness: optimization-ch030-dynamic-map-exists-aa-fixture-syntax test-ch030-dynamic-map-exists-aa-gate
	HATRIE_CH030_DYNAMIC_MAP_EXISTS_AA_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAA(HostGateParsing|ResourcesEqual|Setup)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261215-v2

benchmark-ch030-dynamic-map-exists-aa: optimization-ch030-dynamic-map-exists-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa.py

benchmark-ch030-dynamic-map-exists-aa-v3: optimization-ch030-dynamic-map-exists-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa_v3.py

# Run test-ch030-dynamic-map-exists-aa-v4-harness before this registered one-shot.
benchmark-ch030-dynamic-map-exists-aa-v4: optimization-ch030-dynamic-map-exists-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa_v4.py

.PHONY: optimization-ch030-dynamic-map-exists-aa-v5-fixture-syntax test-ch030-dynamic-map-exists-aa-v5-go test-ch030-dynamic-map-exists-aa-v5-gate test-ch030-dynamic-map-exists-aa-v5-harness benchmark-ch030-dynamic-map-exists-aa-v5
optimization-ch030-dynamic-map-exists-aa-v5-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch030_dynamic_map_exists_aa_v5_test.go

test-ch030-dynamic-map-exists-aa-v5-go:
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAAV5(FixedResourceArm|ResourcesEqual|CompleteExecutorParity|Schedule|OptInGate|BlockMeans|Median|CandidateResourcesNoWorse|TimedArm)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261217-v5; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v5-harness: optimization-ch030-dynamic-map-exists-aa-v5-fixture-syntax test-ch030-dynamic-map-exists-aa-v5-gate test-ch030-dynamic-map-exists-aa-v5-go

# The v5 schedule is one-shot; its harness is a prerequisite to enforce preregistration.
benchmark-ch030-dynamic-map-exists-aa-v5: test-ch030-dynamic-map-exists-aa-v5-harness
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa_v5.py

test-ch030-dynamic-map-exists-aa-v5-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa_v5.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

.PHONY: test-ch030-dynamic-map-exists-aa-v6-go
test-ch030-dynamic-map-exists-aa-v6-go:
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH030DynamicMapExistsAAV6' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch030-dynamic-map-exists-20261218-v6; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

.PHONY: optimization-ch030-dynamic-map-exists-aa-v6-fixture-syntax test-ch030-dynamic-map-exists-aa-v6-gate test-ch030-dynamic-map-exists-aa-v6-harness benchmark-ch030-dynamic-map-exists-aa-v6
optimization-ch030-dynamic-map-exists-aa-v6-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch030_dynamic_map_exists_aa_v6_test.go

test-ch030-dynamic-map-exists-aa-v6-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch030_dynamic_map_exists_aa_v6.py' -v; \
		status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit=$$?; \
		if [ $$status -ne 0 ]; then exit $$status; fi; \
		exit $$audit

test-ch030-dynamic-map-exists-aa-v6-harness: optimization-ch030-dynamic-map-exists-aa-v6-fixture-syntax test-ch030-dynamic-map-exists-aa-v6-gate test-ch030-dynamic-map-exists-aa-v6-go

# The v6 schedule is one-shot; validation is required before its receipt can be consumed.
benchmark-ch030-dynamic-map-exists-aa-v6: test-ch030-dynamic-map-exists-aa-v6-harness
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch030_dynamic_map_exists_aa_v6.py

.PHONY: test-ch037-nested-map-array-join-paired-aa-gate
test-ch037-nested-map-array-join-paired-aa-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch037_nested_map_array_join_paired_aa.py' -v

.PHONY: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax test-ch037-nested-map-array-join-paired-aa-harness benchmark-ch037-nested-map-array-join-paired-aa
optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch037_nested_map_array_join_paired_aa_test.go

test-ch037-nested-map-array-join-paired-aa-harness: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax test-ch037-nested-map-array-join-paired-aa-gate
	HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH037(ArrayJoin.*|NestedMapArrayJoinPairedAA(HostGateParsing|ResourceEquality|Spread|ResourceStability|Setup))$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/ch037-nested-map-array-join-paired-aa-20261214

benchmark-ch037-nested-map-array-join-paired-aa: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch037_nested_map_array_join_paired_aa.py

.PHONY: test-ch037-nested-map-array-join-paired-aa-v3-gate test-ch037-nested-map-array-join-paired-aa-v3-go-harness test-ch037-nested-map-array-join-paired-aa-v3-harness benchmark-ch037-nested-map-array-join-paired-aa-v3
test-ch037-nested-map-array-join-paired-aa-v3-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch037_nested_map_array_join_paired_aa_v3.py' -v

test-ch037-nested-map-array-join-paired-aa-v3-go-harness: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax
	HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_V3_SETUP=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatSql \
		--run '^TestCH037NestedMapArrayJoinPairedAAV3(FixedResourceArm.*|HostCPUCount|Setup)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch037-nested-map-array-join-paired-aa-v3-20261217

test-ch037-nested-map-array-join-paired-aa-v3-harness: test-ch037-nested-map-array-join-paired-aa-v3-gate test-ch037-nested-map-array-join-paired-aa-v3-go-harness

benchmark-ch037-nested-map-array-join-paired-aa-v3: optimization-ch037-nested-map-array-join-paired-aa-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch037_nested_map_array_join_paired_aa_v3.py
