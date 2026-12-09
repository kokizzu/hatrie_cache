audit-persisted-compression:
	sh ./scripts/audit-query-performance-goal.sh persisted-compression

audit-persisted-compression-storage-seams:
	sh ./scripts/audit-query-performance-goal.sh persisted-compression-storage-seams

audit-partition-pruning:
	sh ./scripts/audit-query-performance-goal.sh partition-pruning

audit-hot-key-skew:
	sh ./scripts/audit-query-performance-goal.sh hot-key-skew

audit-aggregate-skew:
	sh ./scripts/audit-query-performance-goal.sh aggregate-skew

audit-time-partitioning:
	sh ./scripts/audit-query-performance-goal.sh time-partitioning

audit-mixed-workload-benchmarks:
	sh ./scripts/audit-query-performance-goal.sh mixed-workload-benchmarks
