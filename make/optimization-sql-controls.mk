# SQL and monitoring benchmark controls and gated comparisons.
.PHONY: benchmark-fts081-byte-paired
benchmark-fts081-byte-paired:
	python3 -B scripts/fts073_controls.py --fts081-byte

.PHONY: benchmark-fts081-parser-paired
benchmark-fts081-parser-paired:
	python3 -B scripts/fts073_controls.py --fts081

.PHONY: benchmark-sql-json-export-paired
benchmark-sql-json-export-paired:
	python3 -B scripts/fts073_controls.py --json-export

.PHONY: benchmark-ch031-materialize-path-paired
benchmark-ch031-materialize-path-paired:
	python3 -B scripts/fts073_controls.py --ch031-path

.PHONY: benchmark-sql-json-import-paired
benchmark-sql-json-import-paired:
	python3 -B scripts/fts073_controls.py --json-import

.PHONY: benchmark-sql-csv-import-paired
benchmark-sql-csv-import-paired:
	python3 -B scripts/fts073_controls.py --csv-import

.PHONY: test-sql-csv-snapshot-controls benchmark-sql-csv-snapshot-paired
test-sql-csv-snapshot-controls:
	python3 -B scripts/fts073_controls.py --csv-snapshot-parity

benchmark-sql-csv-snapshot-paired:
	python3 -B scripts/fts073_controls.py --csv-snapshot

.PHONY: benchmark-sql-csv-export-paired
benchmark-sql-csv-export-paired:
	python3 -B scripts/fts073_controls.py --csv-export

.PHONY: benchmark-entries-json-002 benchmark-ip-json-002 benchmark-bitmap-json-003 benchmark-tr31-scalar-002
benchmark-entries-json-002 benchmark-ip-json-002 benchmark-bitmap-json-003 benchmark-tr31-scalar-002:
	python3 -B scripts/fts073_controls.py --$(patsubst benchmark-%,%,$@)

.PHONY: benchmark-monitoring-entries-json-paired
benchmark-monitoring-entries-json-paired:
	python3 -B scripts/fts073_controls.py --entries-json

.PHONY: benchmark-sql-ip-json-paired
benchmark-sql-ip-json-paired:
	python3 -B scripts/fts073_controls.py --ip-json

.PHONY: test-sql-bitmap-json-parity
test-sql-bitmap-json-parity:
	python3 -B scripts/fts073_controls.py --bitmap-json-parity

.PHONY: benchmark-sql-bitmap-json-paired
benchmark-sql-bitmap-json-paired:
	python3 -B scripts/fts073_controls.py --bitmap-json

.PHONY: test-tr31-scalar-parity
test-tr31-scalar-parity:
	python3 -B scripts/fts073_controls.py --tr31-parity

.PHONY: benchmark-tr31-scalar-controls
benchmark-tr31-scalar-controls:
	python3 -B scripts/fts073_controls.py --tr31

.PHONY: test-fts073-controls benchmark-fts073-controls
test-fts073-controls:
	python3 -B -m unittest discover -s scripts -p 'test_fts073_controls.py' -v

benchmark-fts073-controls:
	python3 -B scripts/fts073_controls.py

# Subscription refresh and delivery
.PHONY: inspect-sub001-storage
inspect-sub001-storage:
	python3 -B scripts/bloom_restore_frames.py --subscription-storage

.PHONY: sub001-parity sub001-race sub001-paired sub001-paired-002
sub001-parity sub001-race sub001-paired sub001-paired-002:
	python3 -B scripts/fts073_controls.py --sub001 $(patsubst sub001-%,%,$@)
