.PHONY: benchmark-selective-backup
benchmark-selective-backup:
	bash scripts/benchmark-selective-backup.sh

.PHONY: test-selective-backup
test-selective-backup:
	bash scripts/test-selective-backup.sh

.PHONY: format-selective-backup
format-selective-backup:
	bash scripts/format-selective-backup.sh

.PHONY: test-race-selective-backup
test-race-selective-backup:
	bash scripts/test-race-selective-backup.sh

.PHONY: test-selective-backup-broad
test-selective-backup-broad:
	bash scripts/test-selective-backup-broad.sh

.PHONY: vet-selective-backup
vet-selective-backup:
	bash scripts/vet-selective-backup.sh

.PHONY: verify-selective-backup
verify-selective-backup:
	bash scripts/verify-selective-backup.sh

.PHONY: review-selective-backup
review-selective-backup:
	bash scripts/review-selective-backup.sh

.PHONY: commit-selective-backup
commit-selective-backup:
	bash scripts/commit-selective-backup.sh

.PHONY: push-selective-backup
push-selective-backup:
	bash scripts/push-selective-backup.sh

.PHONY: test-restore-resume
test-restore-resume:
	bash scripts/test-restore-resume.sh

.PHONY: format-restore-resume
format-restore-resume:
	bash scripts/format-restore-resume.sh

.PHONY: benchmark-restore-resume
benchmark-restore-resume:
	bash scripts/benchmark-restore-resume.sh

.PHONY: test-restore-resume-cli
test-restore-resume-cli:
	bash scripts/test-restore-resume-cli.sh

.PHONY: test-race-restore-resume
test-race-restore-resume:
	bash scripts/test-race-restore-resume.sh

.PHONY: test-restore-resume-broad
test-restore-resume-broad:
	bash scripts/test-restore-resume-broad.sh

.PHONY: vet-restore-resume
vet-restore-resume:
	bash scripts/vet-restore-resume.sh

.PHONY: review-restore-resume
review-restore-resume:
	bash scripts/review-restore-resume.sh

.PHONY: verify-restore-resume
verify-restore-resume:
	bash scripts/verify-restore-resume.sh

.PHONY: commit-restore-resume
commit-restore-resume:
	bash scripts/commit-restore-resume.sh

.PHONY: push-restore-resume
push-restore-resume:
	bash scripts/push-restore-resume.sh
