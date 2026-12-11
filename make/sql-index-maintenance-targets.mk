verify-sql-improvement-goal:
	sh ./scripts/verify-sql-improvement-goal.sh

inspect-sql-index-freshness:
	sh ./scripts/inspect-sql-index-freshness.sh

test-sql-columnar-layout-cache:
	sh ./scripts/test-sql-columnar-layout-cache.sh

benchmark-sql-columnar-layout-cache:
	sh ./scripts/benchmark-sql-columnar-layout-cache.sh

deliver-sql-columnar-layout-cache:
	sh ./scripts/deliver-sql-columnar-layout-cache.sh

test-sql-job-scheduler:
	sh ./scripts/test-sql-job-scheduler.sh

deliver-sql-job-scheduler:
	sh ./scripts/deliver-sql-job-scheduler.sh

test-sql-alert-rules:
	sh ./scripts/test-sql-alert-rules.sh

deliver-sql-alert-rules:
	sh ./scripts/deliver-sql-alert-rules.sh

test-sql-refresh-scheduler:
	sh ./scripts/test-sql-refresh-scheduler.sh

deliver-sql-refresh-scheduler:
	sh ./scripts/deliver-sql-refresh-scheduler.sh

test-sql-retention:
	sh ./scripts/test-sql-retention.sh

deliver-sql-retention:
	sh ./scripts/deliver-sql-retention.sh

test-sql-index-advisor:
	sh ./scripts/test-sql-index-advisor.sh
test-sql-index-progress:
	sh ./scripts/test-sql-index-progress.sh
test-sql-index-checkpoint:
	sh ./scripts/test-sql-index-checkpoint.sh
format-sql-index-checkpoint:
	sh ./scripts/format-sql-index-checkpoint.sh
review-sql-index-checkpoint:
	sh ./scripts/review-sql-index-checkpoint.sh
test-race-sql-index-checkpoint:
	sh ./scripts/test-race-sql-index-checkpoint.sh
benchmark-sql-index-checkpoint:
	sh ./scripts/benchmark-sql-index-checkpoint.sh
vet-sql-index-checkpoint:
	sh ./scripts/vet-sql-index-checkpoint.sh
commit-sql-index-checkpoint:
	sh ./scripts/commit-sql-index-checkpoint.sh
push-sql-index-checkpoint:
	sh ./scripts/push-sql-index-checkpoint.sh
format-sql-index-progress:
	sh ./scripts/format-sql-index-progress.sh
benchmark-sql-index-progress:
	sh ./scripts/benchmark-sql-index-progress.sh
test-sql-index-worker:
	sh ./scripts/test-sql-index-worker.sh
format-sql-index-worker:
	sh ./scripts/format-sql-index-worker.sh
benchmark-sql-index-worker:
	sh ./scripts/benchmark-sql-index-worker.sh
test-sql-covering-advisor:
	sh ./scripts/test-sql-covering-advisor.sh
format-sql-covering-advisor:
	sh ./scripts/format-sql-covering-advisor.sh
benchmark-sql-covering-advisor:
	sh ./scripts/benchmark-sql-covering-advisor.sh

test-sql-index-usage:
	sh ./scripts/test-sql-index-usage.sh

deliver-sql-index-intelligence:
	sh ./scripts/deliver-sql-index-intelligence.sh

test-sql-maintenance-window:
	sh ./scripts/test-sql-maintenance-window.sh

deliver-sql-maintenance-window:
	sh ./scripts/deliver-sql-maintenance-window.sh

test-sql-index-maintenance:
	sh ./scripts/test-sql-index-maintenance.sh

format-sql-index-maintenance:
	sh ./scripts/format-sql-index-maintenance.sh

review-sql-index-maintenance:
	sh ./scripts/review-sql-index-maintenance.sh

commit-sql-index-maintenance:
	sh ./scripts/commit-sql-index-maintenance.sh

test-sql-covering-indexes:
	sh ./scripts/test-sql-covering-indexes.sh

format-sql-covering-indexes:
	sh ./scripts/format-sql-covering-indexes.sh

review-sql-covering-indexes:
	sh ./scripts/review-sql-covering-indexes.sh

commit-sql-covering-indexes:
	sh ./scripts/commit-sql-covering-indexes.sh
