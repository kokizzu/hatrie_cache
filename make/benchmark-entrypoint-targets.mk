# Benchmark entry points

bench:
	go test -run '^$$' -bench='$(BENCH)' -benchmem

.PHONY: bench-sql
bench-sql:
	SQL_BENCH_ROWS='$(SQL_BENCH_ROWS)' SQL_BENCH_ITERATIONS='$(SQL_BENCH_ITERATIONS)' BENCHMARK_ARTIFACT_DIR='$(BENCHMARK_ARTIFACT_DIR)' ./scripts/benchmark-sql.sh

bench-serialization:
	SERIALIZATION_BENCH='$(SERIALIZATION_BENCH)' BENCHTIME='$(BENCHTIME)' COUNT='$(COUNT)' ./scripts/benchmark-serialization.sh
