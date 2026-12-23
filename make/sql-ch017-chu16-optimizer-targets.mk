.PHONY: inspect-ch017-source
test-ch017-projection-advisor:
	sh ./scripts/test-ch017-projection-advisor.sh

test-chu16-adaptive-dictionary:
	sh ./scripts/test-chu16-adaptive-dictionary.sh

benchmark-ch017-projection-advisor:
	sh ./scripts/benchmark-ch017-projection-advisor.sh

benchmark-chu16-adaptive-dictionary:
	sh ./scripts/benchmark-chu16-adaptive-dictionary.sh

format-chu16-adaptive-dictionary:
	sh ./scripts/format-chu16-adaptive-dictionary.sh

test-chu16-package:
	sh ./scripts/test-chu16-package.sh

race-chu16-adaptive-dictionary:
	sh ./scripts/race-chu16-adaptive-dictionary.sh

vet-chu16-adaptive-dictionary:
	sh ./scripts/vet-chu16-adaptive-dictionary.sh

review-chu16-adaptive-dictionary:
	sh ./scripts/review-chu16-adaptive-dictionary.sh

stage-chu16-adaptive-dictionary:
	sh ./scripts/stage-chu16-adaptive-dictionary.sh

commit-chu16-adaptive-dictionary:
	sh ./scripts/commit-chu16-adaptive-dictionary.sh

push-chu16-adaptive-dictionary:
	sh ./scripts/push-chu16-adaptive-dictionary.sh

delivery-chu16-adaptive-dictionary:
	sh ./scripts/delivery-chu16-adaptive-dictionary.sh

.PHONY: format-chu16-runtime-demotion
format-chu16-runtime-demotion:
	sh ./scripts/format-chu16-runtime-demotion.sh

.PHONY: test-chu16-runtime-demotion
test-chu16-runtime-demotion:
	sh ./scripts/test-chu16-runtime-demotion.sh

.PHONY: race-chu16-runtime-demotion
race-chu16-runtime-demotion:
	sh ./scripts/race-chu16-runtime-demotion.sh

.PHONY: vet-chu16-runtime-demotion
vet-chu16-runtime-demotion:
	sh ./scripts/vet-chu16-runtime-demotion.sh

.PHONY: benchmark-chu16-runtime-demotion
benchmark-chu16-runtime-demotion:
	sh ./scripts/benchmark-chu16-runtime-demotion.sh

.PHONY: verify-chu16-runtime-demotion
verify-chu16-runtime-demotion:
	sh ./scripts/verify-chu16-runtime-demotion.sh

format-ch017-projection-advisor:
	sh ./scripts/format-ch017-projection-advisor.sh

test-ch017-package:
	sh ./scripts/test-ch017-package.sh

race-ch017-projection-advisor:
	sh ./scripts/race-ch017-projection-advisor.sh

vet-ch017-projection-advisor:
	sh ./scripts/vet-ch017-projection-advisor.sh

review-ch017-projection-advisor:
	sh ./scripts/review-ch017-projection-advisor.sh

stage-ch017-projection-advisor:
	sh ./scripts/stage-ch017-projection-advisor.sh

commit-ch017-projection-advisor:
	sh ./scripts/commit-ch017-projection-advisor.sh

commit-ch017-delivery-fix:
	sh ./scripts/commit-ch017-delivery-fix.sh

push-ch017-projection-advisor:
	sh ./scripts/push-ch017-projection-advisor.sh

delivery-ch017-projection-advisor:
	sh ./scripts/delivery-ch017-projection-advisor.sh
