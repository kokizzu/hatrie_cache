audit-sql-improvements:
	sh ./scripts/audit-sql-improvements.sh

audit-query-performance-goal:
	sh ./scripts/audit-query-performance-goal.sh

audit-query-performance-details:
	sh ./scripts/audit-query-performance-goal.sh details

audit-query-performance-indexes:
	sh ./scripts/audit-query-performance-goal.sh indexes

audit-query-performance-planner:
	sh ./scripts/audit-query-performance-goal.sh planner

audit-query-performance-bitmap:
	sh ./scripts/audit-query-performance-goal.sh bitmap

audit-query-performance-covering:
	sh ./scripts/audit-query-performance-goal.sh covering

audit-query-performance-covering-inspect:
	sh ./scripts/audit-query-performance-goal.sh covering-inspect

audit-query-performance-maintenance-inspect:
	sh ./scripts/audit-query-performance-goal.sh maintenance-inspect

audit-query-performance-spill-inspect:
	sh ./scripts/audit-query-performance-goal.sh spill-inspect

audit-query-performance-spill-codec-inspect:
	sh ./scripts/audit-query-performance-goal.sh spill-codec-inspect

audit-query-performance-spill-run-inspect:
	sh ./scripts/audit-query-performance-goal.sh spill-run-inspect

audit-query-performance-bloom-inspect:
	sh ./scripts/audit-query-performance-goal.sh bloom-inspect

audit-query-performance-columnar-inspect:
	sh ./scripts/audit-query-performance-goal.sh columnar-inspect

audit-query-performance-columnar-seams:
	sh ./scripts/audit-query-performance-goal.sh columnar-seams

audit-query-performance-columnar-contracts:
	sh ./scripts/audit-query-performance-goal.sh columnar-contracts

audit-query-performance-columnar-tests:
	sh ./scripts/audit-query-performance-goal.sh columnar-tests

audit-time-partition-state:
	sh ./scripts/audit-query-performance-goal.sh time-partition-state

audit-query-performance-columnar-implementation-seams:
	sh ./scripts/audit-query-performance-goal.sh columnar-implementation-seams

audit-query-performance-columnar-ast:
	sh ./scripts/audit-query-performance-goal.sh columnar-ast

audit-query-performance-columnar-build-failure:
	sh ./scripts/audit-query-performance-goal.sh columnar-build-failure

audit-query-performance-columnar-benchmark-fixture:
	sh ./scripts/audit-query-performance-goal.sh columnar-benchmark-fixture
