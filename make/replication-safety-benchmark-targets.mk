benchmark-t203:
	bash ./scripts/benchmark-t203.sh

benchmark-t201:
	bash ./scripts/benchmark-t201.sh

.PHONY: test-ch019-replica-repair-benchmark-harness
test-ch019-replica-repair-benchmark-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_ch019_replica_repair_benchmark.py
