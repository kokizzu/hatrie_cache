test-sql-typed-table:
	sh ./scripts/test-sql-typed-table.sh

.PHONY: benchmark-sql-typed-table-adaptive-segments
benchmark-sql-typed-table-adaptive-segments:
	sh ./scripts/benchmark-sql-typed-table-adaptive-segments.sh

.PHONY: deliver-sql-typed-table-adaptive-segments
deliver-sql-typed-table-adaptive-segments:
	sh ./scripts/deliver-sql-typed-table-adaptive-segments.sh plan

.PHONY: verify-sql-typed-table-adaptive-segments-delivery
verify-sql-typed-table-adaptive-segments-delivery:
	sh ./scripts/deliver-sql-typed-table-adaptive-segments.sh verify

.PHONY: apply-sql-typed-table-adaptive-segments-delivery
apply-sql-typed-table-adaptive-segments-delivery:
	sh ./scripts/deliver-sql-typed-table-adaptive-segments.sh apply

.PHONY: unstage-sql-typed-table-adaptive-segments-delivery
unstage-sql-typed-table-adaptive-segments-delivery:
	sh ./scripts/deliver-sql-typed-table-adaptive-segments.sh unstage

.PHONY: benchmark-sql-typed-table-join
benchmark-sql-typed-table-join:
	sh ./scripts/benchmark-sql-typed-table-join.sh

.PHONY: benchmark-sql-typed-table-join-coalescing
benchmark-sql-typed-table-join-coalescing:
	sh ./scripts/benchmark-sql-typed-table-join-coalescing.sh

.PHONY: deliver-sql-typed-table-join-arrangements
deliver-sql-typed-table-join-arrangements:
	sh ./scripts/deliver-sql-typed-table-join-arrangements.sh plan

.PHONY: verify-sql-typed-table-join-arrangements-delivery
verify-sql-typed-table-join-arrangements-delivery:
	sh ./scripts/deliver-sql-typed-table-join-arrangements.sh verify

.PHONY: apply-sql-typed-table-join-arrangements-delivery
apply-sql-typed-table-join-arrangements-delivery:
	sh ./scripts/deliver-sql-typed-table-join-arrangements.sh apply

.PHONY: unstage-sql-typed-table-join-arrangements-delivery
unstage-sql-typed-table-join-arrangements-delivery:
	sh ./scripts/deliver-sql-typed-table-join-arrangements.sh unstage

format-sql-typed-table:
	sh ./scripts/format-sql-typed-table.sh

benchmark-sql-typed-table:
	sh ./scripts/benchmark-sql-typed-table.sh

test-race-sql-typed-table:
	sh ./scripts/test-race-sql-typed-table.sh

inspect-readme-sql-docs:
	sh ./scripts/inspect-readme-sql-docs.sh

verify-sql-typed-table-docs:
	sh ./scripts/verify-sql-typed-table-docs.sh

audit-sql-typed-table-security:
	sh ./scripts/audit-sql-typed-table-security.sh

inspect-sql-typed-table-delivery:
	sh ./scripts/inspect-sql-typed-table-delivery.sh

deliver-sql-typed-table:
	sh ./scripts/deliver-sql-typed-table.sh

.PHONY: test-typed-table-aggregate-key
test-typed-table-aggregate-key:
	bash scripts/test-typed-table-aggregate-key.sh

.PHONY: format-typed-table-aggregate-key
format-typed-table-aggregate-key:
	bash scripts/format-typed-table-aggregate-key.sh

.PHONY: verify-typed-table-aggregate-key
verify-typed-table-aggregate-key:
	bash scripts/verify-typed-table-aggregate-key.sh

.PHONY: test-race-typed-table-aggregate-key
test-race-typed-table-aggregate-key:
	bash scripts/test-race-typed-table-aggregate-key.sh

.PHONY: commit-typed-table-aggregate-key
commit-typed-table-aggregate-key:
	bash scripts/deliver-typed-table-aggregate-key.sh commit

.PHONY: push-typed-table-aggregate-key
push-typed-table-aggregate-key:
	bash scripts/deliver-typed-table-aggregate-key.sh push

.PHONY: test-mvcc-snapshot-harness test-mvcc-snapshot-overlay test-mvcc-snapshot-race benchmark-mvcc-snapshot-overlay
test-mvcc-snapshot-harness:
	python3 -B -m unittest discover -s scripts -p 'test_mvcc_snapshot_overlay.py'

test-mvcc-snapshot-overlay:
	python3 -B scripts/mvcc_snapshot_overlay.py parity

test-mvcc-snapshot-race:
	python3 -B scripts/mvcc_snapshot_overlay.py race

benchmark-mvcc-snapshot-overlay:
	python3 -B scripts/mvcc_snapshot_overlay.py benchmark

test-sql-typed-table-mvcc:
	bash scripts/test-sql-typed-table-mvcc.sh

format-sql-typed-table-mvcc:
	bash scripts/format-sql-typed-table-mvcc.sh

benchmark-sql-typed-table-mvcc:
	bash scripts/benchmark-sql-typed-table-mvcc.sh

test-race-sql-typed-table-mvcc:
	bash scripts/test-race-sql-typed-table-mvcc.sh

deliver-sql-typed-table-mvcc:
	bash scripts/deliver-sql-typed-table-mvcc.sh apply

check-sql-typed-table-mvcc-stage:
	bash scripts/deliver-sql-typed-table-mvcc.sh check
