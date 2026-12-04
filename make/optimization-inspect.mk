.PHONY: optimization-inspect-command-wire

optimization-inspect-command-wire:
	python3 scripts/optimization_source_report.py \
		--source hat/hatCommand/wire.go \
		--history BENCHMARK.md \
		--source-term commandWireFormatFromAccept \
		--source-term parseCommandWireAccept \
		--term commandWireFormatFromAccept \
		--term parseCommandWireAccept
