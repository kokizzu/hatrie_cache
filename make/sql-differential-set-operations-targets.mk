.PHONY: benchmark-differential-except
benchmark-differential-except:
	bash ./scripts/benchmark-differential-except.sh

.PHONY: test-differential-except
test-differential-except:
	bash ./scripts/test-differential-except.sh

.PHONY: format-differential-except
format-differential-except:
	bash ./scripts/format-differential-except.sh

.PHONY: verify-differential-except
verify-differential-except:
	bash ./scripts/verify-differential-except.sh

.PHONY: commit-differential-except
commit-differential-except:
	bash ./scripts/commit-differential-except.sh

.PHONY: benchmark-differential-intersect
benchmark-differential-intersect:
	bash ./scripts/benchmark-differential-intersect.sh

.PHONY: test-differential-intersect
test-differential-intersect:
	bash ./scripts/test-differential-intersect.sh

.PHONY: format-differential-intersect
format-differential-intersect:
	bash ./scripts/format-differential-intersect.sh

.PHONY: verify-differential-intersect
verify-differential-intersect:
	bash ./scripts/verify-differential-intersect.sh

.PHONY: commit-differential-intersect
commit-differential-intersect:
	bash ./scripts/commit-differential-intersect.sh

.PHONY: benchmark-sql-set-operation-all
benchmark-sql-set-operation-all:
	bash ./scripts/benchmark-sql-set-operation-all.sh

.PHONY: commit-sql-set-operation-all
commit-sql-set-operation-all:
	bash ./scripts/commit-sql-set-operation-all.sh

.PHONY: benchmark-differential-group-min-max
benchmark-differential-group-min-max:
	bash ./scripts/benchmark-differential-group-min-max.sh

.PHONY: test-differential-group-min-max
test-differential-group-min-max:
	bash ./scripts/test-differential-group-min-max.sh

.PHONY: format-differential-group-min-max
format-differential-group-min-max:
	bash ./scripts/format-differential-group-min-max.sh

.PHONY: verify-differential-group-min-max
verify-differential-group-min-max:
	bash ./scripts/verify-differential-group-min-max.sh

.PHONY: commit-differential-group-min-max
commit-differential-group-min-max:
	bash ./scripts/commit-differential-group-min-max.sh
