# Verify pending test fixtures independently of production edits.
.PHONY: test-fts087-call
test-fts087-call:
	bash scripts/test_primary_fixtures.sh fts087

.PHONY: test-call-variants race-call-variants
test-call-variants:
	python3 -B scripts/fts073_controls.py --call-parity

race-call-variants:
	python3 -B scripts/fts073_controls.py --call-race

.PHONY: benchmark-call-prepared benchmark-call-bound benchmark-call-combined
benchmark-call-prepared benchmark-call-bound benchmark-call-combined:
	python3 -B scripts/fts073_controls.py --call $(patsubst benchmark-call-%,%,$@)

# Pebble generation capture and replay
.PHONY: test-rpd167-profile rpd167-profile
test-rpd167-profile:
	python3 -B -m unittest discover -s scripts -p 'test_rpd167_profile.py' -v

rpd167-profile:
	python3 -B scripts/rpd167_profile.py

.PHONY: rpd167-fixed-profile
rpd167-fixed-profile:
	python3 -B scripts/rpd167_profile.py --fixed

.PHONY: rpd167-parity rpd167-race rpd167-heap rpd167-paired
rpd167-parity rpd167-race rpd167-heap rpd167-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: rpd167-paired-002
rpd167-paired-002:
	python3 -B scripts/fts073_controls.py --rpd167 paired-002

.PHONY: rpd149-parity rpd149-race rpd149-heap rpd149-paired
.PHONY: rpd150-parity rpd150-race rpd150-heap rpd150-paired
rpd149-parity rpd149-race rpd149-heap rpd149-paired rpd150-parity rpd150-race rpd150-heap rpd150-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Replication metrics
.PHONY: rpd186-parity rpd186-race rpd186-paired
rpd186-parity rpd186-race rpd186-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Compact peer payload decoding
.PHONY: rpd132-parity rpd132-race rpd132-heap rpd132-paired
rpd132-parity rpd132-race rpd132-heap rpd132-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Journal tail encoding
.PHONY: test-rpd102-pull race-rpd102-pull benchmark-rpd102-pull-paired
test-rpd102-pull:
	python3 -B scripts/fts073_controls.py --rpd102 parity

race-rpd102-pull:
	python3 -B scripts/fts073_controls.py --rpd102 race

benchmark-rpd102-pull-paired:
	python3 -B scripts/fts073_controls.py --rpd102 paired

# Segmented journal scans
.PHONY: jrn001-parity jrn001-race jrn001-paired
jrn001-parity jrn001-race jrn001-paired:
	python3 -B scripts/fts073_controls.py --jrn001 $(patsubst jrn001-%,%,$@)

.PHONY: jrn002-parity jrn002-race jrn002-paired
jrn002-parity jrn002-race jrn002-paired:
	python3 -B scripts/fts073_controls.py --jrn002 $(patsubst jrn002-%,%,$@)

.PHONY: jrn003-parity jrn003-race jrn003-paired
jrn003-parity jrn003-race jrn003-paired:
	python3 -B scripts/fts073_controls.py --jrn003 $(patsubst jrn003-%,%,$@)

.PHONY: inspect-rpd101-tail
inspect-rpd101-tail:
	bash scripts/test_primary_fixtures.sh rpd101

.PHONY: test-rpd101-tail race-rpd101-tail benchmark-rpd101-tail-paired
test-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 parity

race-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 race

benchmark-rpd101-tail-paired:
	python3 -B scripts/fts073_controls.py --rpd101 paired

# Journal producer retry semantics
.PHONY: inspect-producer-order
inspect-producer-order:
	bash scripts/test_primary_fixtures.sh producer-order

# Ranked and bitmap postings
.PHONY: fts151-parity fts151-race fts151-paired
fts151-parity fts151-race fts151-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts150-parity fts150-race fts150-paired
fts150-parity fts150-race fts150-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts149-parity fts149-race fts149-paired
fts149-parity fts149-race fts149-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts148-parity fts148-race fts148-paired
fts148-parity fts148-race fts148-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts147-parity fts147-race fts147-paired
fts147-parity fts147-race fts147-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts112-parity fts112-race fts112-paired fts113-parity fts113-race fts113-paired fts114-parity fts114-race fts114-paired
fts112-parity fts112-race fts112-paired fts113-parity fts113-race fts113-paired fts114-parity fts114-race fts114-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL RowBinary stream decoding
.PHONY: rpd159-parity rpd159-race rpd159-paired rpd159-imports rpd159-importrace
rpd159-parity rpd159-race rpd159-paired rpd159-imports rpd159-importrace:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL token membership
.PHONY: fts135-parity fts135-race fts135-paired
fts135-parity fts135-race fts135-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL regular expression predicates
.PHONY: fts146-parity fts146-race fts146-paired
fts146-parity fts146-race fts146-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts134-parity fts134-race fts134-paired
fts134-parity fts134-race fts134-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL regular expression extraction
.PHONY: fts133-parity fts133-race fts133-paired
fts133-parity fts133-race fts133-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL LIKE wildcard matching
.PHONY: fts129-parity fts129-race fts129-paired
fts129-parity fts129-race fts129-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL phrase and proximity evaluation
.PHONY: fts127-parity fts127-race fts127-paired fts128-parity fts128-race fts128-paired fts143-parity fts143-race fts143-paired
fts127-parity fts127-race fts127-paired fts128-parity fts128-race fts128-paired fts143-parity fts143-race fts143-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Materialized text index phrase and proximity lookup
.PHONY: fts122-parity fts122-race fts122-paired fts123-parity fts123-race fts123-paired fts142-parity fts142-race fts142-paired
fts122-parity fts122-race fts122-paired fts123-parity fts123-race fts123-paired fts142-parity fts142-race fts142-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: inspect-fts111-membership
inspect-fts111-membership:
	bash scripts/test_primary_fixtures.sh fts111

.PHONY: test-fts111-membership race-fts111-membership benchmark-fts111-membership-paired
test-fts111-membership:
	python3 -B scripts/fts073_controls.py --fts111 parity

race-fts111-membership:
	python3 -B scripts/fts073_controls.py --fts111 race

benchmark-fts111-membership-paired:
	python3 -B scripts/fts073_controls.py --fts111 paired

.PHONY: inspect-fts110-count
inspect-fts110-count:
	bash scripts/test_primary_fixtures.sh fts110

.PHONY: test-fts110-count race-fts110-count benchmark-fts110-count-paired
test-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 parity

race-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 race

benchmark-fts110-count-paired:
	python3 -B scripts/fts073_controls.py --fts110 paired

.PHONY: inspect-fts109-union
inspect-fts109-union:
	bash scripts/test_primary_fixtures.sh fts109

.PHONY: test-fts109-union race-fts109-union benchmark-fts109-union-paired
test-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 parity

race-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 race

benchmark-fts109-union-paired:
	python3 -B scripts/fts073_controls.py --fts109 paired

.PHONY: inspect-fts104-range
inspect-fts104-range:
	bash scripts/test_primary_fixtures.sh fts104

.PHONY: test-fts104-range race-fts104-range benchmark-fts104-range-paired
test-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 parity

race-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 race

benchmark-fts104-range-paired:
	python3 -B scripts/fts073_controls.py --fts104 paired

# Ranked posting normalization
.PHONY: inspect-fts093-length
inspect-fts093-length:
	python3 -B scripts/inspect_fts093_length.py

# Portable journal segment descriptor ownership
.PHONY: test-segment-list race-segment-list benchmark-segment-list-paired
test-segment-list:
	python3 -B scripts/fts073_controls.py --segments parity

race-segment-list:
	python3 -B scripts/fts073_controls.py --segments race

benchmark-segment-list-paired:
	python3 -B scripts/fts073_controls.py --segments paired

.PHONY: test-rpd066-replay race-rpd066-replay
test-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066

race-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066-race

.PHONY: test-rpd066-public race-rpd066-public benchmark-rpd066-public-paired
test-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-parity

race-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-race

benchmark-rpd066-public-paired:
	python3 -B scripts/fts073_controls.py --rpd066

.PHONY: test-fts082-probes
test-fts082-probes:
	bash scripts/test_primary_fixtures.sh fts082

.PHONY: test-fts082-public-primary
test-fts082-public-primary:
	bash scripts/test_primary_fixtures.sh fts082-public

.PHONY: test-fts082-public race-fts082-public benchmark-fts082-public-paired
test-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-parity

race-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-race

benchmark-fts082-public-paired:
	python3 -B scripts/fts073_controls.py --fts082

.PHONY: test-rpd061-audit race-rpd061-audit
test-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061

race-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061-race

.PHONY: test-rpd061-paired benchmark-rpd061-paired
test-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061-parity

benchmark-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061

.PHONY: test-fts081-parser
test-fts081-parser:
	python3 -B scripts/fts073_controls.py --fts081-parity

.PHONY: test-fts081-primary
test-fts081-primary:
	bash scripts/test_primary_fixtures.sh fts081

.PHONY: test-sql-json-export race-sql-json-export
test-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export

race-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export-race

.PHONY: test-ch031-materialize-path
test-ch031-materialize-path:
	bash scripts/test_primary_fixtures.sh ch031-path

.PHONY: test-sql-json-import-recovery race-sql-json-import-recovery
test-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import

race-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import-race

.PHONY: test-sql-csv-import-recovery
test-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import

.PHONY: race-sql-csv-import-recovery
race-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import-race

.PHONY: test-sql-csv-export-primary
test-sql-csv-export-primary:
	bash scripts/test_primary_fixtures.sh csv-export

.PHONY: test-monitoring-entries-json-primary
test-monitoring-entries-json-primary:
	bash scripts/test_primary_fixtures.sh entries-json

.PHONY: test-sql-ip-json-primary
test-sql-ip-json-primary:
	bash scripts/test_primary_fixtures.sh ip-json

.PHONY: test-sql-fill-clone-primary
test-sql-fill-clone-primary:
	bash scripts/test_primary_fixtures.sh fill-clone

.PHONY: test-sql-bitmap-json-primary
test-sql-bitmap-json-primary:
	bash scripts/test_primary_fixtures.sh bitmap-json

.PHONY: test-tr31-primary-fixtures
test-tr31-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tr31

.PHONY: test-optimization-primary-fixtures
test-optimization-primary-fixtures:
	bash scripts/test_primary_fixtures.sh

.PHONY: test-tt011-primary-fixtures
test-tt011-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt011

.PHONY: test-tt024-primary-fixtures
test-tt024-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt024

.PHONY: test-ch048-primary-fixtures
test-ch048-primary-fixtures:
	bash scripts/test_primary_fixtures.sh ch048

.PHONY: test-limit-by-primary-fixtures
test-limit-by-primary-fixtures:
	bash scripts/test_primary_fixtures.sh limit-by

.PHONY: test-fts073-primary-fixtures
test-fts073-primary-fixtures:
	bash scripts/test_primary_fixtures.sh fts073

include make/optimization-sql-controls.mk
