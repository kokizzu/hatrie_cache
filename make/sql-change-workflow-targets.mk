# CHU11 targets
.PHONY: test-chu11-c251
test-chu11-c251:
	@bash ./scripts/test-chu11-c251.sh

.PHONY: test-chu11-clean-c251
test-chu11-clean-c251:
	@bash ./scripts/test-chu11-clean-c251.sh

.PHONY: benchmark-chu11-before-c251
benchmark-chu11-before-c251:
	@bash ./scripts/benchmark-chu11-before-c251.sh

.PHONY: benchmark-chu11-c251
benchmark-chu11-c251:
	@bash ./scripts/benchmark-chu11-c251.sh

.PHONY: format-chu11-c251
format-chu11-c251:
	@bash ./scripts/format-chu11-c251.sh

.PHONY: test-chu11-package-clean-c251
test-chu11-package-clean-c251:
	@bash ./scripts/test-chu11-package-clean-c251.sh

.PHONY: race-chu11-clean-c251
race-chu11-clean-c251:
	@bash ./scripts/race-chu11-clean-c251.sh

.PHONY: vet-chu11-clean-c251
vet-chu11-clean-c251:
	@bash ./scripts/vet-chu11-clean-c251.sh

.PHONY: verify-chu11-docs-c251
verify-chu11-docs-c251:
	@bash ./scripts/verify-chu11-docs-c251.sh

.PHONY: review-chu11-c251
review-chu11-c251:
	@bash ./scripts/review-chu11-c251.sh

.PHONY: stage-chu11-c251
stage-chu11-c251:
	@bash ./scripts/stage-chu11-c251.sh

.PHONY: commit-chu11-c251
commit-chu11-c251:
	@bash ./scripts/commit-chu11-c251.sh

.PHONY: push-chu11-c251
push-chu11-c251:
	@bash ./scripts/push-chu11-c251.sh
# End CHU11 targets
# CHU15 red/green targets
.PHONY: test-chu15-c255
test-chu15-c255:
	@bash ./scripts/test-chu15-c255.sh
# End CHU15 red/green targets
# CHU15 benchmark targets
.PHONY: benchmark-chu15-before-c255 benchmark-chu15-c255
benchmark-chu15-before-c255:
	@bash ./scripts/benchmark-chu15-before-c255.sh
benchmark-chu15-c255:
	@bash ./scripts/benchmark-chu15-c255.sh
# End CHU15 benchmark targets
# CHU15 verification targets
.PHONY: test-chu15-package-clean-c255 race-chu15-clean-c255 vet-chu15-clean-c255 verify-chu15-docs-c255
test-chu15-package-clean-c255:
	@bash ./scripts/test-chu15-package-clean-c255.sh
race-chu15-clean-c255:
	@bash ./scripts/race-chu15-clean-c255.sh
vet-chu15-clean-c255:
	@bash ./scripts/vet-chu15-clean-c255.sh
verify-chu15-docs-c255:
	@bash ./scripts/verify-chu15-docs-c255.sh
# End CHU15 verification targets
# CHU15 delivery targets
.PHONY: stage-chu15-c255 commit-chu15-c255 push-chu15-c255
stage-chu15-c255:
	@bash ./scripts/stage-chu15-c255.sh
commit-chu15-c255:
	@bash ./scripts/commit-chu15-c255.sh
push-chu15-c255:
	@bash ./scripts/push-chu15-c255.sh
# End CHU15 delivery targets
# CHU18 red/green target
.PHONY: test-chu18-c259
test-chu18-c259:
	@bash ./scripts/test-chu18-c259.sh
# End CHU18 red/green target
# CHU18 format target
.PHONY: format-chu18-c259
format-chu18-c259:
	@bash ./scripts/format-chu18-c259.sh
# End CHU18 format target
# CHU18 baseline benchmark target
.PHONY: benchmark-before-chu18-c259
benchmark-before-chu18-c259:
	@bash ./scripts/benchmark-before-chu18-c259.sh
# End CHU18 baseline benchmark target
# CHU18 benchmark target
.PHONY: benchmark-chu18-c259
benchmark-chu18-c259:
	@bash ./scripts/benchmark-chu18-c259.sh
# End CHU18 benchmark target
# CHU18 package verification targets
.PHONY: test-chu18-package-clean-c259 race-chu18-clean-c259 vet-chu18-clean-c259 verify-chu18-docs-c259
test-chu18-package-clean-c259:
	@bash ./scripts/test-chu18-package-clean-c259.sh
race-chu18-clean-c259:
	@bash ./scripts/race-chu18-clean-c259.sh
vet-chu18-clean-c259:
	@bash ./scripts/vet-chu18-clean-c259.sh
verify-chu18-docs-c259:
	@bash ./scripts/verify-chu18-docs-c259.sh
# End CHU18 package verification targets
# CHU18 delivery targets
.PHONY: review-chu18-c259 stage-chu18-c259 commit-chu18-c259 push-chu18-c259
review-chu18-c259:
	@bash ./scripts/review-chu18-c259.sh
stage-chu18-c259:
	@bash ./scripts/stage-chu18-c259.sh
commit-chu18-c259:
	@bash ./scripts/commit-chu18-c259.sh
push-chu18-c259:
	@bash ./scripts/push-chu18-c259.sh
# End CHU18 delivery targets
