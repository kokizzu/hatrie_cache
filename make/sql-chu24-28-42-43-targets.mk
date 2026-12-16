.PHONY: test-chu42
test-chu42:
	sh scripts/test-chu42.sh

.PHONY: test-chu42-package
test-chu42-package:
	sh scripts/test-chu42-package.sh

.PHONY: benchmark-chu42
benchmark-chu42:
	sh scripts/benchmark-chu42.sh

.PHONY: format-chu42
format-chu42:
	sh scripts/format-chu42.sh

.PHONY: race-chu42
race-chu42:
	sh scripts/race-chu42.sh

.PHONY: vet-chu42
vet-chu42:
	sh scripts/vet-chu42.sh

.PHONY: commit-chu42
commit-chu42:
	sh scripts/commit-chu42.sh

.PHONY: test-chu43
test-chu43:
	sh scripts/test-chu43.sh

.PHONY: format-chu43
format-chu43:
	sh scripts/format-chu43.sh

.PHONY: benchmark-chu43
benchmark-chu43:
	sh scripts/benchmark-chu43.sh

.PHONY: test-chu43-package
test-chu43-package:
	sh scripts/test-chu43-package.sh

.PHONY: race-chu43
race-chu43:
	sh scripts/race-chu43.sh

.PHONY: vet-chu43
vet-chu43:
	sh scripts/vet-chu43.sh

.PHONY: commit-chu43
commit-chu43:
	sh scripts/commit-chu43.sh

.PHONY: test-chu24
test-chu24:
	bash ./scripts/test-chu24.sh

.PHONY: format-chu24
format-chu24:
	bash ./scripts/format-chu24.sh

.PHONY: benchmark-chu24
benchmark-chu24:
	bash ./scripts/benchmark-chu24.sh

.PHONY: test-chu24-package
test-chu24-package:
	bash ./scripts/test-chu24-package.sh

.PHONY: race-chu24
race-chu24:
	bash ./scripts/race-chu24.sh

.PHONY: vet-chu24
vet-chu24:
	bash ./scripts/vet-chu24.sh

.PHONY: commit-chu24
commit-chu24:
	bash ./scripts/commit-chu24.sh

.PHONY: format-chu26 test-chu26 test-chu26-package benchmark-chu26 race-chu26 vet-chu26 commit-chu26
format-chu26:
	bash ./scripts/format-chu26.sh

test-chu26:
	bash ./scripts/test-chu26.sh

test-chu26-package:
	bash ./scripts/test-chu26-package.sh

benchmark-chu26:
	bash ./scripts/benchmark-chu26.sh

race-chu26:
	bash ./scripts/race-chu26.sh

vet-chu26:
	bash ./scripts/vet-chu26.sh

commit-chu26:
	bash ./scripts/commit-chu26.sh

.PHONY: format-chu28 test-chu28 test-chu28-package benchmark-chu28 race-chu28 vet-chu28 commit-chu28
format-chu28:
	bash ./scripts/format-chu28.sh

test-chu28:
	bash ./scripts/test-chu28.sh

test-chu28-package:
	bash ./scripts/test-chu28-package.sh

benchmark-chu28:
	bash ./scripts/benchmark-chu28.sh

race-chu28:
	bash ./scripts/race-chu28.sh

vet-chu28:
	bash ./scripts/vet-chu28.sh

commit-chu28:
	bash ./scripts/commit-chu28.sh
