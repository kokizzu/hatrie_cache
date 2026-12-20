include make/mz-incremental-aggregation-targets.mk

.PHONY: test-mz030-incremental-join benchmark-mz030-incremental-join format-mz030-incremental-join race-mz030-incremental-join vet-mz030-incremental-join review-mz030-incremental-join verify-mz030-incremental-join commit-mz030-incremental-join push-mz030-incremental-join
test-mz030-incremental-join:
	@bash scripts/test-mz030-incremental-join.sh
benchmark-mz030-incremental-join:
	@bash scripts/benchmark-mz030-incremental-join.sh
format-mz030-incremental-join:
	@bash scripts/format-mz030-incremental-join.sh
race-mz030-incremental-join:
	@bash scripts/race-mz030-incremental-join.sh
vet-mz030-incremental-join:
	@bash scripts/vet-mz030-incremental-join.sh
review-mz030-incremental-join:
	@bash scripts/review-mz030-incremental-join.sh
verify-mz030-incremental-join:
	@bash scripts/verify-mz030-incremental-join.sh

commit-mz030-incremental-join:
	@bash scripts/commit-mz030-incremental-join.sh

push-mz030-incremental-join:
	@bash scripts/push-mz030-incremental-join.sh

.PHONY: test-mz029-incremental-interval-join benchmark-mz029-incremental-interval-join format-mz029-incremental-interval-join race-mz029-incremental-interval-join vet-mz029-incremental-interval-join review-mz029-incremental-interval-join verify-mz029-incremental-interval-join commit-mz029-incremental-interval-join push-mz029-incremental-interval-join
test-mz029-incremental-interval-join:
	@bash scripts/test-mz029-incremental-interval-join.sh
benchmark-mz029-incremental-interval-join:
	@bash scripts/benchmark-mz029-incremental-interval-join.sh

format-mz029-incremental-interval-join:
	@bash scripts/format-mz029-incremental-interval-join.sh

race-mz029-incremental-interval-join:
	@bash scripts/race-mz029-incremental-interval-join.sh

vet-mz029-incremental-interval-join:
	@bash scripts/vet-mz029-incremental-interval-join.sh

review-mz029-incremental-interval-join:
	@bash scripts/review-mz029-incremental-interval-join.sh

verify-mz029-incremental-interval-join:
	@bash scripts/verify-mz029-incremental-interval-join.sh

commit-mz029-incremental-interval-join:
	@bash scripts/commit-mz029-incremental-interval-join.sh

push-mz029-incremental-interval-join:
	@bash scripts/push-mz029-incremental-interval-join.sh

.PHONY: test-mz029-spillable-arrangement benchmark-mz029-spillable-arrangement format-mz029-spillable-arrangement race-mz029-spillable-arrangement vet-mz029-spillable-arrangement review-mz029-spillable-arrangement verify-mz029-spillable-arrangement commit-mz029-spillable-arrangement push-mz029-spillable-arrangement
test-mz029-spillable-arrangement:
	@bash scripts/test-mz029-spillable-arrangement.sh
benchmark-mz029-spillable-arrangement:
	@bash scripts/benchmark-mz029-spillable-arrangement.sh

format-mz029-spillable-arrangement:
	@bash scripts/format-mz029-spillable-arrangement.sh

race-mz029-spillable-arrangement:
	@bash scripts/race-mz029-spillable-arrangement.sh

vet-mz029-spillable-arrangement:
	@bash scripts/vet-mz029-spillable-arrangement.sh

review-mz029-spillable-arrangement:
	@bash scripts/review-mz029-spillable-arrangement.sh

verify-mz029-spillable-arrangement:
	@bash scripts/verify-mz029-spillable-arrangement.sh

commit-mz029-spillable-arrangement:
	@bash scripts/commit-mz029-spillable-arrangement.sh

push-mz029-spillable-arrangement:
	@bash scripts/push-mz029-spillable-arrangement.sh

.PHONY: test-mz031-skew-aware-join-exchange benchmark-mz031-skew-aware-join-exchange format-mz031-skew-aware-join-exchange race-mz031-skew-aware-join-exchange vet-mz031-skew-aware-join-exchange review-mz031-skew-aware-join-exchange verify-mz031-skew-aware-join-exchange commit-mz031-skew-aware-join-exchange push-mz031-skew-aware-join-exchange
test-mz031-skew-aware-join-exchange:
	@bash scripts/test-mz031-skew-aware-join-exchange.sh
benchmark-mz031-skew-aware-join-exchange:
	@bash scripts/benchmark-mz031-skew-aware-join-exchange.sh

format-mz031-skew-aware-join-exchange:
	@bash scripts/format-mz031-skew-aware-join-exchange.sh

race-mz031-skew-aware-join-exchange:
	@bash scripts/race-mz031-skew-aware-join-exchange.sh

vet-mz031-skew-aware-join-exchange:
	@bash scripts/vet-mz031-skew-aware-join-exchange.sh

review-mz031-skew-aware-join-exchange:
	@bash scripts/review-mz031-skew-aware-join-exchange.sh

verify-mz031-skew-aware-join-exchange:
	@bash scripts/verify-mz031-skew-aware-join-exchange.sh

commit-mz031-skew-aware-join-exchange:
	@bash scripts/commit-mz031-skew-aware-join-exchange.sh

push-mz031-skew-aware-join-exchange:
	@bash scripts/push-mz031-skew-aware-join-exchange.sh

.PHONY: inspect-authoritative-next-idea
inspect-authoritative-next-idea:
	@bash scripts/inspect-authoritative-next-idea.sh

.PHONY: inspect-mz032-c203
inspect-mz032-c203:
	@bash scripts/inspect-mz032-c203.sh

.PHONY: test-mz032-late-data-reclock
test-mz032-late-data-reclock:
	@bash scripts/test-mz032-late-data-reclock.sh

.PHONY: benchmark-mz032-late-data-reclock
benchmark-mz032-late-data-reclock:
	@bash scripts/benchmark-mz032-late-data-reclock.sh

.PHONY: format-mz032-late-data-reclock race-mz032-late-data-reclock vet-mz032-late-data-reclock review-mz032-late-data-reclock verify-mz032-late-data-reclock commit-mz032-late-data-reclock push-mz032-late-data-reclock
format-mz032-late-data-reclock:
	@bash scripts/format-mz032-late-data-reclock.sh

race-mz032-late-data-reclock:
	@bash scripts/race-mz032-late-data-reclock.sh

vet-mz032-late-data-reclock:
	@bash scripts/vet-mz032-late-data-reclock.sh

review-mz032-late-data-reclock:
	@bash scripts/review-mz032-late-data-reclock.sh

verify-mz032-late-data-reclock:
	@bash scripts/verify-mz032-late-data-reclock.sh

commit-mz032-late-data-reclock:
	@bash scripts/commit-mz032-late-data-reclock.sh

push-mz032-late-data-reclock:
	@bash scripts/push-mz032-late-data-reclock.sh

.PHONY: inspect-mz033-c203
inspect-mz033-c203:
	@bash scripts/inspect-mz033-c203.sh

.PHONY: test-mz034-c203 benchmark-mz034-c203 format-mz034-c203 race-mz034-c203 vet-mz034-c203 review-mz034-c203 verify-mz034-c203 commit-mz034-c203 push-mz034-c203
test-mz034-c203:
	@bash scripts/test-mz034-c203.sh

benchmark-mz034-c203:
	@bash scripts/benchmark-mz034-c203.sh

format-mz034-c203:
	@bash scripts/format-mz034-c203.sh

race-mz034-c203:
	@bash scripts/race-mz034-c203.sh

vet-mz034-c203:
	@bash scripts/vet-mz034-c203.sh

review-mz034-c203:
	@bash scripts/review-mz034-c203.sh

verify-mz034-c203:
	@bash scripts/verify-mz034-c203.sh

commit-mz034-c203:
	@bash scripts/commit-mz034-c203.sh

push-mz034-c203:
	@bash scripts/push-mz034-c203.sh

.PHONY: test-mz033-timestamp-oracle
test-mz033-timestamp-oracle:
	@bash scripts/test-mz033-timestamp-oracle.sh

.PHONY: benchmark-mz033-timestamp-oracle
benchmark-mz033-timestamp-oracle:
	@bash scripts/benchmark-mz033-timestamp-oracle.sh

.PHONY: format-mz033-timestamp-oracle race-mz033-timestamp-oracle vet-mz033-timestamp-oracle review-mz033-timestamp-oracle verify-mz033-timestamp-oracle commit-mz033-timestamp-oracle push-mz033-timestamp-oracle
format-mz033-timestamp-oracle:
	@bash scripts/format-mz033-timestamp-oracle.sh

race-mz033-timestamp-oracle:
	@bash scripts/race-mz033-timestamp-oracle.sh

vet-mz033-timestamp-oracle:
	@bash scripts/vet-mz033-timestamp-oracle.sh

review-mz033-timestamp-oracle:
	@bash scripts/review-mz033-timestamp-oracle.sh

verify-mz033-timestamp-oracle:
	@bash scripts/verify-mz033-timestamp-oracle.sh

commit-mz033-timestamp-oracle:
	@bash scripts/commit-mz033-timestamp-oracle.sh

push-mz033-timestamp-oracle:
	@bash scripts/push-mz033-timestamp-oracle.sh

.PHONY: inspect-mz034-c203
inspect-mz034-c203:
	@bash scripts/inspect-mz034-c203.sh
