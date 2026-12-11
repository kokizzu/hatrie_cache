.PHONY: test-sql-constant-folding
test-sql-constant-folding:
	sh ./scripts/test-sql-constant-folding.sh

.PHONY: benchmark-sql-constant-folding
benchmark-sql-constant-folding:
	sh ./scripts/benchmark-sql-constant-folding.sh

.PHONY: format-sql-constant-folding
format-sql-constant-folding:
	sh ./scripts/format-sql-constant-folding.sh

.PHONY: test-race-sql-constant-folding
test-race-sql-constant-folding:
	sh ./scripts/test-race-sql-constant-folding.sh

.PHONY: vet-sql-constant-folding
vet-sql-constant-folding:
	sh ./scripts/vet-sql-constant-folding.sh

.PHONY: stage-sql-constant-folding
stage-sql-constant-folding:
	sh ./scripts/commit-sql-constant-folding.sh stage

.PHONY: commit-sql-constant-folding
commit-sql-constant-folding:
	sh ./scripts/commit-sql-constant-folding.sh commit

.PHONY: push-sql-constant-folding
push-sql-constant-folding:
	sh ./scripts/commit-sql-constant-folding.sh push
