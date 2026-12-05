.PHONY: optimization-inspect-command-wire

optimization-inspect-command-wire:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term commandWireFormatFromAccept \
		--source-term parseCommandWireAccept \
		--term commandWireFormatFromAccept \
		--term parseCommandWireAccept
.PHONY: optimization-review-mz028-small-batch
optimization-review-mz028-small-batch:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source hat/hatSql/typed_table_aggregate_dictionary.go \
		--history BENCHMARK.md \
		--source-term compactOrderedGroups \
		--term compactOrderedGroups \
		--term 'MZ-028 small-batch'

.PHONY: optimization-review-current-checkpoint
optimization-review-current-checkpoint:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source GOAL_PROGRESS.md \
		--history BENCHMARK.md \
		--source-term CP2868 \
		--source-term CP2869 \
		--term 'MZ-028 candidate'
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source TMP_TEST_CLEANUP_20261010.md \
		--history BENCHMARK.md \
		--source-term 'MZ-028 small-batch current-source parity' \
		--term 'MZ-028'
