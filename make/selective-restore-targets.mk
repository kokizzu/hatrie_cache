# C224 selective partition restore

.PHONY: test-selective-restore-c224 benchmark-selective-restore-c224 test-selective-restore-package-c224 race-selective-restore-c224 test-selective-restore-cli-c224 vet-selective-restore-c224 format-selective-restore-c224 check-selective-restore-c224 test-ch023-selective-restore-aa-harness benchmark-ch023-selective-restore-aa

test-selective-restore-c224:
	bash ./scripts/run-selective-restore-c224.sh

benchmark-selective-restore-c224:
	bash ./scripts/run-selective-restore-c224.sh benchmark

test-selective-restore-package-c224:
	bash ./scripts/run-selective-restore-c224.sh package

race-selective-restore-c224:
	bash ./scripts/run-selective-restore-c224.sh race

test-selective-restore-cli-c224:
	bash ./scripts/run-selective-restore-c224.sh cli

vet-selective-restore-c224:
	bash ./scripts/run-selective-restore-c224.sh vet

format-selective-restore-c224:
	bash ./scripts/format-selective-restore-c224.sh

check-selective-restore-c224:
	bash ./scripts/check-selective-restore-c224.sh

test-ch023-selective-restore-aa-harness:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/test_selective_restore_ch023_benchmark.py

benchmark-ch023-selective-restore-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/selective_restore_ch023_benchmark.py

# C225 checkpoint-only journal selective restore

.PHONY: stage-selective-journal-c225 commit-selective-journal-c225 push-selective-journal-c225

stage-selective-journal-c225:
	bash ./scripts/stage-selective-journal-c225.sh

commit-selective-journal-c225:
	bash ./scripts/commit-selective-journal-c225.sh

push-selective-journal-c225:
	bash ./scripts/push-selective-journal-c225.sh

# C226 partition-scoped journal tail restore

.PHONY: stage-journal-tail-c226 commit-journal-tail-c226 push-journal-tail-c226

stage-journal-tail-c226:
	bash ./scripts/stage-journal-tail-c226.sh

commit-journal-tail-c226:
	bash ./scripts/commit-journal-tail-c226.sh

push-journal-tail-c226:
	bash ./scripts/push-journal-tail-c226.sh
