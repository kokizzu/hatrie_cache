benchmark-mz011-sink:
	bash scripts/benchmark-mz011-sink.sh
test-mz011-sink:
	bash scripts/test-mz011-sink.sh
format-mz011-sink:
	bash scripts/format-mz011-sink.sh
test-race-mz011-sink:
	bash scripts/test-race-mz011-sink.sh
test-mz011-broad:
	bash scripts/test-mz011-broad.sh
verify-mz011-docs:
	bash scripts/verify-mz011-docs.sh
review-mz011:
	bash scripts/review-mz011.sh
status-mz011:
	bash scripts/status-mz011.sh
commit-mz011:
	bash scripts/commit-mz011.sh
push-mz011:
	bash scripts/push-mz011.sh
benchmark-mz012-sink:
	bash scripts/benchmark-mz012-sink.sh
test-mz012-sink:
	bash scripts/test-mz012-sink.sh
format-mz012-sink:
	bash scripts/format-mz012-sink.sh
test-race-mz012-sink:
	bash scripts/test-race-mz012-sink.sh
test-mz012-broad:
	bash scripts/test-mz012-broad.sh
verify-mz012-docs:
	bash scripts/verify-mz012-docs.sh
review-mz012:
	bash scripts/review-mz012.sh
status-mz012:
	bash scripts/status-mz012.sh
commit-mz012:
	bash scripts/commit-mz012.sh
push-mz012:
	bash scripts/push-mz012.sh
benchmark-mz013-source:
	bash scripts/benchmark-mz013-source.sh
test-mz013-source:
	bash scripts/test-mz013-source.sh
format-mz013-source:
	bash scripts/format-mz013-source.sh
test-race-mz013-source:
	bash scripts/test-race-mz013-source.sh
test-mz013-broad:
	bash scripts/test-mz013-broad.sh
verify-mz013-docs:
	bash scripts/verify-mz013-docs.sh
review-mz013:
	bash scripts/review-mz013.sh
status-mz013:
	bash scripts/status-mz013.sh
commit-mz013:
	bash scripts/commit-mz013.sh
push-mz013:
	bash scripts/push-mz013.sh
benchmark-mz014-upsert:
	bash scripts/benchmark-mz014-upsert.sh
test-mz014-upsert:
	bash scripts/test-mz014-upsert.sh
format-mz014-upsert:
	bash scripts/format-mz014-upsert.sh
test-race-mz014-upsert:
	bash scripts/test-race-mz014-upsert.sh
test-mz014-broad:
	bash scripts/test-mz014-broad.sh
verify-mz014-docs:
	bash scripts/verify-mz014-docs.sh
review-mz014:
	bash scripts/review-mz014.sh
status-mz014:
	bash scripts/status-mz014.sh
commit-mz014:
	bash scripts/commit-mz014.sh
push-mz014:
	bash scripts/push-mz014.sh

benchmark-mz015-cdc:
	bash scripts/benchmark-mz015-cdc.sh
format-mz015-cdc:
	bash scripts/format-mz015-cdc.sh
test-mz015-cdc:
	bash scripts/test-mz015-cdc.sh
test-race-mz015-cdc:
	bash scripts/test-race-mz015-cdc.sh
test-mz015-broad:
	bash scripts/test-mz015-broad.sh
verify-mz015-docs:
	bash scripts/verify-mz015-docs.sh
review-mz015:
	bash scripts/review-mz015.sh
status-mz015:
	bash scripts/status-mz015.sh
commit-mz015:
	bash scripts/commit-mz015.sh
push-mz015:
	bash scripts/push-mz015.sh

benchmark-mz017-restore-workers:
	MZ017_RESTORE_KEYS='$(MZ017_RESTORE_KEYS)' MZ017_RESTORE_PARTITIONS='$(MZ017_RESTORE_PARTITIONS)' MZ017_RESTORE_CPUS='$(MZ017_RESTORE_CPUS)' BENCHTIME='$(BENCHTIME)' COUNT='3' BENCHMARK_ARTIFACT_DIR='$(BENCHMARK_ARTIFACT_DIR)' bash scripts/benchmark-mz017-restore-workers.sh

test-mz017-restore-workers:
	bash scripts/test-mz017-restore-workers.sh

format-mz017-restore-workers:
	bash scripts/format-mz017-restore-workers.sh

test-race-mz017-restore-workers:
	bash scripts/test-race-mz017-restore-workers.sh

test-mz017-broad:
	bash scripts/test-mz017-broad.sh

verify-mz017-docs:
	bash scripts/verify-mz017-docs.sh

review-mz017:
	bash scripts/review-mz017.sh

status-mz017:
	bash scripts/status-mz017.sh

commit-mz017:
	bash scripts/commit-mz017.sh

push-mz017:
	bash scripts/push-mz017.sh
