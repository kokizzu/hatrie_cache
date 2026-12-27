.PHONY: optimization-chu13-two-token-fixture-syntax test-chu13-two-token-phrase-parity
optimization-chu13-two-token-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_two_token_phrase_candidate_test.go

test-chu13-two-token-phrase-parity: optimization-chu13-two-token-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13TwoTokenPhrasePostingCandidateParity$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-two-token-fastpath-20261206

.PHONY: test-chu48-ranked-output-reuse-identical-aa-contract
test-chu48-ranked-output-reuse-identical-aa-contract: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU48RankedOutputReuseIdenticalAAArmsShareCallable$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261216-identical-aa

.PHONY: benchmark-chu48-ranked-output-reuse-identical-aa
benchmark-chu48-ranked-output-reuse-identical-aa: optimization-chu48-ranked-output-reuse-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatDataStructure \
		--bench '^BenchmarkCHU48RankedOutputReuseAAIdenticalControl$$' \
		--benchtime 2s \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu48-ranked-output-reuse-20261216-identical-aa

.PHONY: optimization-chu48-wand-fixture-syntax test-chu48-wand-parity
optimization-chu48-wand-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/chu48_wand_candidate_test.go

test-chu48-wand-parity: optimization-chu48-wand-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU48WANDCandidate(Parity|RandomizedLifecycleParity)$$' \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu48-bm25-wand-20261206

.PHONY: benchmark-chu48-wand-expanded-aa
benchmark-chu48-wand-expanded-aa: optimization-chu48-wand-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode benchmark \
		--package ./hat/hatDataStructure \
		--bench '^BenchmarkCHU48WANDAAExpandedControl$$' \
		--benchtime 1s \
		--count 1 \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu48-bm25-wand-20261206

.PHONY: optimization-hash-index-lookup-fixture-syntax test-hash-index-lookup-capacity-parity
optimization-hash-index-lookup-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/hash_index_lookup_capacity_candidate_test.go

test-hash-index-lookup-capacity-parity: optimization-hash-index-lookup-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestHashIndexLookupCapacityCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/hash-index-lookup-into-20261207

.PHONY: optimization-bloom-fused-fnv-fixture-syntax test-bloom-fused-fnv-parity benchmark-bloom-fused-fnv-aa
optimization-bloom-fused-fnv-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/bloom_fused_fnv_candidate_test.go

test-bloom-fused-fnv-parity: optimization-bloom-fused-fnv-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestBloomFusedFNVPairCandidate(MatchesReferenceHashes|PreservesByteBloomBehavior)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/bloom-fused-fnv-dual-hash-20261207

benchmark-bloom-fused-fnv-aa: optimization-bloom-fused-fnv-fixture-syntax
	HATRIE_BLOOM_FNV_AA=1 PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestBloomFusedFNVCurrentSourceAA$$' \
		--benchtime 500ms \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/bloom-fused-fnv-dual-hash-20261207

.PHONY: test-chu13-pinned
# MatchAll and MatchAny host checks require the runner's pre-pin CPU count.
test-chu13-pinned:
	python3 -B scripts/optimization_go_test_runner.py --mode test --package ./hat/hatDataStructure \
		--run '^TestCHU13' --cpu 1 --gomaxprocs 1 --pin-one-cpu --verbose \
		--evidence recovery-artifacts/chu13-pinned

.PHONY: optimization-chu13-matchall-stack-scratch-fixture-syntax test-chu13-matchall-stack-scratch-parity
optimization-chu13-matchall-stack-scratch-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_matchall_stack_scratch_candidate_test.go

test-chu13-matchall-stack-scratch-parity: optimization-chu13-matchall-stack-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAllStackScratchCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-matchall-stack-scratch-20261208

test-chu13-matchall-pinned-host-gate: optimization-chu13-matchall-stack-scratch-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAllPinnedHostGateCPULimit$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu13-matchall-stack-scratch-20261208

.PHONY: optimization-chu13-matchany-pairwise-union-fixture-syntax test-chu13-matchany-pairwise-union-parity
optimization-chu13-matchany-pairwise-union-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch_u13_matchany_pairwise_union_candidate_test.go

test-chu13-matchany-pairwise-union-parity: optimization-chu13-matchany-pairwise-union-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAnyPairwiseUnionCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/chu13-matchany-pairwise-union-20261208

.PHONY: test-chu13-matchany-pinned-host-gate
test-chu13-matchany-pinned-host-gate: optimization-chu13-matchany-pairwise-union-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCHU13MatchAnyPinnedHostGateCPULimit$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/chu13-matchany-pairwise-union-20261208

.PHONY: optimization-ch025-matchany-density-fixture-syntax test-ch025-matchany-density-parity
optimization-ch025-matchany-density-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch025_matchany_density_candidate_test.go

test-ch025-matchany-density-parity: optimization-ch025-matchany-density-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestCH025MatchAnyDensityCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--evidence recovery-artifacts/ch025-matchany-density-20261222

.PHONY: test-ch025-matchany-density-aa-controller
test-ch025-matchany-density-aa-controller:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch025_matchany_density_aa.py' -v; \
		test_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$test_status -ne 0 ]; then exit $$test_status; fi; \
		exit $$audit_status

.PHONY: benchmark-ch025-matchany-density-aa
benchmark-ch025-matchany-density-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/benchmark_ch025_matchany_density_aa.py

.PHONY: optimization-ch025-matchany-density-aa-fixture-syntax test-ch025-matchany-density-aa-go-harness
optimization-ch025-matchany-density-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/ch025_matchany_density_aa_linux_test.go

test-ch025-matchany-density-aa-go-harness: optimization-ch025-matchany-density-aa-fixture-syntax
	@PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^(TestCH025MatchAnyDensityAAThreadCPUAccounting|TestCH025MatchAnyDensityAAThreadCPUReadsPinnedThread|TestCH025MatchAnyDensityAAScheduleAndHostGate|TestCH025MatchAnyDensityAAHostCPUCountFromController|TestCH025MatchAnyDensityAAControlGates)$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--pin-one-cpu \
		--verbose \
		--evidence recovery-artifacts/ch025-matchany-density-20261222; \
		go_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$go_status -ne 0 ]; then exit $$go_status; fi; \
		exit $$audit_status
