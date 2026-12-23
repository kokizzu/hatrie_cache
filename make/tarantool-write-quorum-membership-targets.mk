.PHONY: baseline-tu10-write-quorum
baseline-tu10-write-quorum:
	bash scripts/benchmark-tu10-write-quorum.sh baseline

.PHONY: benchmark-tu10-write-quorum
benchmark-tu10-write-quorum:
	bash scripts/benchmark-tu10-write-quorum.sh candidate

.PHONY: benchmark-generic-write-quorum
benchmark-generic-write-quorum:
	bash scripts/benchmark-tu10-write-quorum.sh generic

.PHONY: baseline-tu13-membership
baseline-tu13-membership:
	bash scripts/benchmark-tu13-membership.sh baseline

.PHONY: benchmark-tu13-membership
benchmark-tu13-membership:
	bash scripts/benchmark-tu13-membership.sh candidate
