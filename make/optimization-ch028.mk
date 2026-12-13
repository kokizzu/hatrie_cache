# CH-028 max_threads small-source worker-envelope workflow.
CH028_AA_ROUND ?= 1

.PHONY: test-ch028-source-envelope-parity test-ch028-small-source-wrap-aa-gate \
	optimization-ch028-small-source-wrap-aa-fixture-syntax \
	test-ch028-small-source-wrap-aa-harness benchmark-ch028-small-source-wrap-aa
test-ch028-source-envelope-parity:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch028_small_source_wrap_aa.py --setup

test-ch028-small-source-wrap-aa-gate:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch028_small_source_wrap_aa.py' -v; \
		test_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$test_status -ne 0 ]; then exit $$test_status; fi; \
		exit $$audit_status

optimization-ch028-small-source-wrap-aa-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/optimization_fixture_syntax.py \
		--fixture hat/hatSql/ch028_small_source_wrap_aa_test.go

test-ch028-small-source-wrap-aa-harness: optimization-ch028-small-source-wrap-aa-fixture-syntax \
	test-ch028-small-source-wrap-aa-gate test-ch028-source-envelope-parity

benchmark-ch028-small-source-wrap-aa: optimization-ch028-small-source-wrap-aa-fixture-syntax \
	test-ch028-small-source-wrap-aa-gate
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch028_small_source_wrap_aa.py \
		--round $(CH028_AA_ROUND)
