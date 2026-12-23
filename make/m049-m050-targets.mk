.PHONY: format-m049 test-m049 benchmark-m049-baseline benchmark-m049
format-m049:
	bash ./scripts/format-m049.sh
test-m049:
	bash ./scripts/test-m049.sh
benchmark-m049-baseline:
	bash ./scripts/benchmark-m049-baseline.sh
benchmark-m049:
	bash ./scripts/benchmark-m049.sh

.PHONY: test-m049-package race-m049 vet-m049 verify-m049
test-m049-package:
	bash ./scripts/test-m049-package.sh
race-m049:
	bash ./scripts/race-m049.sh
vet-m049:
	bash ./scripts/vet-m049.sh
verify-m049:
	bash ./scripts/verify-m049.sh

.PHONY: commit-m049 push-m049
commit-m049:
	bash ./scripts/commit-m049.sh
push-m049:
	bash ./scripts/push-m049.sh

.PHONY: format-m050 test-m050 benchmark-m050-baseline benchmark-m050
format-m050:
	bash ./scripts/format-m050.sh
test-m050:
	bash ./scripts/test-m050.sh
benchmark-m050-baseline:
	bash ./scripts/benchmark-m050-baseline.sh
benchmark-m050:
	bash ./scripts/benchmark-m050.sh

.PHONY: test-m050-package race-m050 vet-m050 verify-m050
test-m050-package:
	bash ./scripts/test-m050-package.sh
race-m050:
	bash ./scripts/race-m050.sh
vet-m050:
	bash ./scripts/vet-m050.sh
verify-m050:
	bash ./scripts/verify-m050.sh

.PHONY: commit-m050 push-m050
commit-m050:
	bash ./scripts/commit-m050.sh
push-m050:
	bash ./scripts/push-m050.sh

.PHONY: audit-hatrie-build-tmp
audit-hatrie-build-tmp:
	bash ./scripts/audit-hatrie-build-tmp.sh

.PHONY: cleanup-hatrie-build-tmp-preview cleanup-hatrie-build-tmp cleanup-hatrie-build-tmp-verify
cleanup-hatrie-build-tmp-preview:
	bash ./scripts/cleanup-hatrie-build-tmp.sh preview
cleanup-hatrie-build-tmp:
	bash ./scripts/cleanup-hatrie-build-tmp.sh apply
cleanup-hatrie-build-tmp-verify:
	bash ./scripts/cleanup-hatrie-build-tmp.sh verify

.PHONY: commit-m050-followup push-m050-followup
commit-m050-followup:
	bash ./scripts/commit-m050-followup.sh
push-m050-followup:
	bash ./scripts/push-m050-followup.sh

.PHONY: commit-m050-baseline-fix push-m050-baseline-fix
commit-m050-baseline-fix:
	bash ./scripts/commit-m050-baseline-fix.sh
push-m050-baseline-fix:
	bash ./scripts/push-m050-baseline-fix.sh
