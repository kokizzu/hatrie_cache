# TT-048 priority visibility queue targets
.PHONY: format-tt048-c296
format-tt048-c296:
	@bash scripts/format-tt048-c296.sh
.PHONY: test-race-tt048-c296
test-race-tt048-c296:
	@bash scripts/test-race-tt048-c296.sh
.PHONY: benchmark-tt048-c296
benchmark-tt048-c296:
	@bash scripts/benchmark-tt048-c296.sh
.PHONY: vet-tt048-c296
vet-tt048-c296:
	@bash scripts/vet-tt048-c296.sh
.PHONY: review-tt048-c300
review-tt048-c300:
	@bash scripts/review-tt048-c300.sh
.PHONY: stage-tt048-c300
stage-tt048-c300:
	@bash scripts/stage-tt048-c300.sh
.PHONY: inspect-staged-tt048-c300
inspect-staged-tt048-c300:
	@bash scripts/inspect-staged-tt048-c300.sh
.PHONY: commit-tt048-c300
commit-tt048-c300:
	@bash scripts/commit-tt048-c300.sh
.PHONY: push-tt048-c300
push-tt048-c300:
	@bash scripts/push-tt048-c300.sh

.PHONY: optimization-priority-visibility-acktoken-fixture-syntax test-priority-visibility-acktoken-parity
optimization-priority-visibility-acktoken-fixture-syntax:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_fixture_syntax.py \
		--fixture hat/hatDataStructure/priority_visibility_queue_acktoken_candidate_test.go

test-priority-visibility-acktoken-parity: optimization-priority-visibility-acktoken-fixture-syntax
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_go_test_runner.py \
		--mode test \
		--package ./hat/hatDataStructure \
		--run '^TestPriorityVisibilityQueueAckTokenFusedLookupCandidateParity$$' \
		--cpu 1 \
		--gomaxprocs 1 \
		--verbose \
		--evidence recovery-artifacts/priority-visibility-acktoken-20261207

.PHONY: test-ch014-c302
test-ch014-c302:
	@bash scripts/test-ch014-c302.sh

.PHONY: format-ch014-c302
format-ch014-c302:
	@bash scripts/format-ch014-c302.sh

.PHONY: test-race-ch014-c302
test-race-ch014-c302:
	@bash scripts/test-race-ch014-c302.sh

.PHONY: vet-ch014-c302
vet-ch014-c302:
	@bash scripts/vet-ch014-c302.sh

.PHONY: benchmark-ch014-c302
benchmark-ch014-c302:
	@bash scripts/benchmark-ch014-c302.sh

.PHONY: review-ch014-c303
review-ch014-c303:
	@bash scripts/review-ch014-c303.sh

.PHONY: stage-ch014-c303
stage-ch014-c303:
	@bash scripts/stage-ch014-c303.sh

.PHONY: inspect-staged-ch014-c303
inspect-staged-ch014-c303:
	@bash scripts/inspect-staged-ch014-c303.sh

.PHONY: commit-ch014-c303
commit-ch014-c303:
	@bash scripts/commit-ch014-c303.sh

.PHONY: push-ch014-c303
push-ch014-c303:
	@bash scripts/push-ch014-c303.sh

.PHONY: format-mz020-c305
format-mz020-c305:
	@bash scripts/format-mz020-c305.sh

.PHONY: test-mz020-c305
test-mz020-c305:
	@bash scripts/test-mz020-c305.sh

.PHONY: test-race-mz020-c305
test-race-mz020-c305:
	@bash scripts/test-race-mz020-c305.sh

.PHONY: vet-mz020-c305
vet-mz020-c305:
	@bash scripts/vet-mz020-c305.sh

.PHONY: benchmark-mz020-c305
benchmark-mz020-c305:
	@bash scripts/benchmark-mz020-c305.sh

.PHONY: review-mz020-c307
review-mz020-c307:
	@bash scripts/review-mz020-c307.sh

.PHONY: stage-mz020-c307
stage-mz020-c307:
	@bash scripts/stage-mz020-c307.sh

.PHONY: inspect-staged-mz020-c307
inspect-staged-mz020-c307:
	@bash scripts/inspect-staged-mz020-c307.sh

.PHONY: commit-mz020-c307
commit-mz020-c307:
	@bash scripts/commit-mz020-c307.sh

.PHONY: push-mz020-c307
push-mz020-c307:
	@bash scripts/push-mz020-c307.sh

.PHONY: format-tt045-c309 test-tt045-c309 test-race-tt045-c309 vet-tt045-c309 benchmark-tt045-c309

format-tt045-c309:
	bash ./scripts/format-tt045-c309.sh

test-tt045-c309:
	bash ./scripts/test-tt045-c309.sh

test-race-tt045-c309:
	bash ./scripts/test-race-tt045-c309.sh

vet-tt045-c309:
	bash ./scripts/vet-tt045-c309.sh

benchmark-tt045-c309:
	bash ./scripts/benchmark-tt045-c309.sh

.PHONY: review-tt045-c310 stage-tt045-c310 inspect-staged-tt045-c310 commit-tt045-c310 push-tt045-c310

review-tt045-c310:
	bash ./scripts/review-tt045-c310.sh

stage-tt045-c310:
	bash ./scripts/stage-tt045-c310.sh

inspect-staged-tt045-c310:
	bash ./scripts/inspect-staged-tt045-c310.sh

commit-tt045-c310:
	bash ./scripts/commit-tt045-c310.sh

push-tt045-c310:
	bash ./scripts/push-tt045-c310.sh

.PHONY: format-ch031-automatic-json-subcolumns
format-ch031-automatic-json-subcolumns:
	bash ./scripts/format-ch031-automatic-json-subcolumns.sh
.PHONY: review-ch031-automatic-json-subcolumns
review-ch031-automatic-json-subcolumns:
	bash ./scripts/review-ch031-automatic-json-subcolumns.sh
.PHONY: stage-ch031-automatic-json-subcolumns
stage-ch031-automatic-json-subcolumns:
	bash ./scripts/stage-ch031-automatic-json-subcolumns.sh
.PHONY: test-ch031-automatic-json-subcolumns
test-ch031-automatic-json-subcolumns:
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh test
.PHONY: verify-ch031-automatic-json-subcolumns
verify-ch031-automatic-json-subcolumns:
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh verify
.PHONY: benchmark-ch031-automatic-json-subcolumns
benchmark-ch031-automatic-json-subcolumns:
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh benchmark

.PHONY: test-ch031-promoted-batch-contract benchmark-ch031-promoted-batch-aa
test-ch031-promoted-batch-contract:
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh promoted-contract

benchmark-ch031-promoted-batch-aa:
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh promoted-aa

.PHONY: test-ch031-promoted-batch-control-v2
test-ch031-promoted-batch-control-v2:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_ch031_promoted_batch_control_v2.py
	bash ./scripts/run-ch031-automatic-json-subcolumns.sh promoted-control-v2-smoke

.PHONY: benchmark-ch031-promoted-batch-control-v2
benchmark-ch031-promoted-batch-control-v2:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/ch031_promoted_batch_control_v2.py --mode benchmark

.PHONY: commit-ch031-automatic-json-subcolumns
commit-ch031-automatic-json-subcolumns:
	bash ./scripts/deliver-ch031-automatic-json-subcolumns.sh commit
.PHONY: push-ch031-automatic-json-subcolumns
push-ch031-automatic-json-subcolumns:
	bash ./scripts/deliver-ch031-automatic-json-subcolumns.sh push
.PHONY: test-mz007-frontier-backpressure
test-mz007-frontier-backpressure:
	bash ./scripts/test-mz007-frontier-backpressure.sh
.PHONY: race-mz007-frontier-backpressure
race-mz007-frontier-backpressure:
	bash ./scripts/race-mz007-frontier-backpressure.sh
.PHONY: vet-mz007-frontier-backpressure
vet-mz007-frontier-backpressure:
	bash ./scripts/vet-mz007-frontier-backpressure.sh
.PHONY: format-mz007-frontier-backpressure
format-mz007-frontier-backpressure:
	bash ./scripts/format-mz007-frontier-backpressure.sh
.PHONY: benchmark-mz007-frontier-backpressure
benchmark-mz007-frontier-backpressure:
	bash ./scripts/benchmark-mz007-frontier-backpressure.sh
.PHONY: verify-mz007-frontier-backpressure
verify-mz007-frontier-backpressure:
	bash ./scripts/verify-mz007-frontier-backpressure.sh
.PHONY: review-mz007-frontier-backpressure
review-mz007-frontier-backpressure:
	bash ./scripts/review-mz007-frontier-backpressure.sh
.PHONY: stage-mz007-frontier-backpressure
stage-mz007-frontier-backpressure:
	bash ./scripts/stage-mz007-frontier-backpressure.sh
.PHONY: commit-mz007-frontier-backpressure
commit-mz007-frontier-backpressure:
	bash ./scripts/commit-mz007-frontier-backpressure.sh
.PHONY: push-mz007-frontier-backpressure
push-mz007-frontier-backpressure:
	bash ./scripts/push-mz007-frontier-backpressure.sh
.PHONY: format-ch018-projection-refresh-status
format-ch018-projection-refresh-status:
	bash ./scripts/format-ch018-projection-refresh-status-permanent.sh
.PHONY: test-ch018-projection-refresh-status
test-ch018-projection-refresh-status:
	bash ./scripts/test-ch018-projection-refresh-status.sh
.PHONY: test-race-ch018-projection-refresh-status
test-race-ch018-projection-refresh-status:
	bash ./scripts/test-race-ch018-projection-refresh-status.sh
.PHONY: vet-ch018-projection-refresh-status
vet-ch018-projection-refresh-status:
	bash ./scripts/vet-ch018-projection-refresh-status.sh
.PHONY: verify-ch018-projection-refresh-status
verify-ch018-projection-refresh-status:
	bash ./scripts/verify-ch018-projection-refresh-status.sh
.PHONY: benchmark-ch018-projection-refresh-status
benchmark-ch018-projection-refresh-status:
	bash ./scripts/benchmark-ch018-projection-refresh-status.sh
.PHONY: review-ch018-projection-refresh-status
review-ch018-projection-refresh-status:
	bash ./scripts/review-ch018-projection-refresh-status.sh
.PHONY: stage-ch018-projection-refresh-status
stage-ch018-projection-refresh-status:
	bash ./scripts/stage-ch018-projection-refresh-status.sh
.PHONY: commit-ch018-projection-refresh-status
commit-ch018-projection-refresh-status:
	bash ./scripts/commit-ch018-projection-refresh-status.sh
.PHONY: push-ch018-projection-refresh-status
push-ch018-projection-refresh-status:
	bash ./scripts/push-ch018-projection-refresh-status.sh

test-ch048-red:
	bash ./scripts/test-ch048-red.sh

test-ch048:
	@sh ./scripts/test-ch048.sh test

test-ch048-package:
	@sh ./scripts/test-ch048.sh package

format-ch048:
	@sh ./scripts/test-ch048.sh format

benchmark-ch048:
	@sh ./scripts/test-ch048.sh benchmark

race-ch048:
	@sh ./scripts/test-ch048.sh race

vet-ch048:
	@sh ./scripts/test-ch048.sh vet

verify-ch048:
	bash ./scripts/verify-ch048.sh full

deliver-ch048:
	bash ./scripts/deliver-ch048.sh stage

status-ch048:
	bash ./scripts/deliver-ch048.sh status

review-ch048:
	bash ./scripts/deliver-ch048.sh review

commit-ch048:
	@sh ./scripts/commit-ch048.sh

push-ch048:
	@sh ./scripts/push-ch048.sh

test-mz049-red:
	bash ./scripts/test-mz049-red.sh

benchmark-mz049-before:
	bash ./scripts/benchmark-mz049-before.sh

benchmark-mz049:
	bash ./scripts/benchmark-mz049.sh

format-mz049:
	bash ./scripts/format-mz049.sh

test-mz049:
	bash ./scripts/test-mz049.sh

race-mz049:
	bash ./scripts/verify-mz049.sh race

vet-mz049:
	bash ./scripts/verify-mz049.sh vet

verify-mz049:
	bash ./scripts/verify-mz049.sh full

deliver-mz049:
	bash ./scripts/deliver-mz049.sh stage

status-mz049:
	bash ./scripts/deliver-mz049.sh status

review-mz049:
	bash ./scripts/deliver-mz049.sh review

commit-mz049:
	bash ./scripts/deliver-mz049.sh commit

push-mz049:
	bash ./scripts/deliver-mz049.sh push

.PHONY: format-mz040-c203
format-mz040-c203:
	bash ./scripts/format-mz040-c203.sh

.PHONY: test-mz040-red-c203
test-mz040-red-c203:
	bash ./scripts/test-mz040-red-c203.sh

.PHONY: test-mz040-c203
test-mz040-c203:
	bash ./scripts/test-mz040-c203.sh

.PHONY: race-mz040-c203
race-mz040-c203:
	bash ./scripts/race-mz040-c203.sh

.PHONY: vet-mz040-c203
vet-mz040-c203:
	bash ./scripts/vet-mz040-c203.sh

.PHONY: benchmark-mz040-before-c203
benchmark-mz040-before-c203:
	bash ./scripts/benchmark-mz040-before-c203.sh

.PHONY: benchmark-mz040-c203
benchmark-mz040-c203:
	bash ./scripts/benchmark-mz040-c203.sh

.PHONY: verify-mz040-c203
verify-mz040-c203:
	bash ./scripts/verify-mz040-c203.sh

.PHONY: stage-mz040-c203
stage-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh stage

.PHONY: commit-mz040-c203
commit-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh commit

.PHONY: push-mz040-c203
push-mz040-c203:
	bash ./scripts/deliver-mz040-c203.sh push

.PHONY: format-chu13-c203
format-chu13-c203:
	bash ./scripts/format-chu13-c203.sh

.PHONY: test-chu13-red-c203
test-chu13-red-c203:
	bash ./scripts/test-chu13-red-c203.sh

.PHONY: test-chu13-c203
test-chu13-c203:
	bash ./scripts/test-chu13-c203.sh

.PHONY: race-chu13-c203
race-chu13-c203:
	bash ./scripts/race-chu13-c203.sh

.PHONY: vet-chu13-c203
vet-chu13-c203:
	bash ./scripts/vet-chu13-c203.sh

.PHONY: benchmark-chu13-before-c203
benchmark-chu13-before-c203:
	bash ./scripts/benchmark-chu13-before-c203.sh

.PHONY: benchmark-chu13-c203
benchmark-chu13-c203:
	bash ./scripts/benchmark-chu13-c203.sh

.PHONY: full-test-chu13-c203
full-test-chu13-c203:
	bash ./scripts/full-test-chu13-c203.sh

.PHONY: deliver-chu13-c203
deliver-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh all

.PHONY: stage-chu13-c203
stage-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh stage

.PHONY: commit-chu13-c203
commit-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh commit

.PHONY: push-chu13-c203
push-chu13-c203:
	bash ./scripts/deliver-chu13-c203.sh push
.PHONY: format-chu49-c203
format-chu49-c203:
	sh scripts/format-chu49-c203.sh
.PHONY: benchmark-chu49-c203
benchmark-chu49-c203:
	sh scripts/benchmark-chu49-c203.sh

test-chu49-c203:
	sh scripts/test-chu49-c203.sh

race-chu49-c203:
	sh scripts/race-chu49-c203.sh

vet-chu49-c203:
	sh scripts/vet-chu49-c203.sh

stage-chu49-c203:
	sh scripts/stage-chu49-c203.sh

commit-chu49-c203:
	sh scripts/commit-chu49-c203.sh

push-chu49-c203:
	sh scripts/push-chu49-c203.sh
test-chu50-red-c203:
	sh scripts/test-chu50-red-c203.sh

format-chu50-c203:
	sh scripts/format-chu50-c203.sh

test-chu50-c203:
	sh scripts/test-chu50-c203.sh

prepare-chu50-benchmark-baseline-c203:
	sh scripts/prepare-chu50-benchmark-baseline-c203.sh

sync-chu50-benchmark-baseline-c203:
	sh scripts/sync-chu50-benchmark-baseline-c203.sh

benchmark-chu50-before-c203:
	sh scripts/benchmark-chu50-c203.sh before

benchmark-chu50-c203:
	sh scripts/benchmark-chu50-c203.sh after

race-chu50-c203:
	sh scripts/race-chu50-c203.sh

vet-chu50-c203:
	sh scripts/vet-chu50-c203.sh

verify-chu50-docs-c203:
	sh scripts/verify-chu50-docs-c203.sh

check-chu50-c203:
	sh scripts/check-chu50-c203.sh

stage-chu50-c203:
	sh scripts/stage-chu50-c203.sh

commit-chu50-c203:
	sh scripts/commit-chu50-c203.sh

push-chu50-c203:
	sh scripts/push-chu50-c203.sh
test-chg01:
	sh scripts/test-chg01.sh

test-chg01-package:
	sh scripts/test-chg01-package.sh

test-chg01-all:
	sh scripts/test-chg01-all.sh

format-chg01:
	sh scripts/format-chg01.sh

race-chg01:
	sh scripts/race-chg01.sh

vet-chg01:
	sh scripts/vet-chg01.sh

verify-chg01-docs:
	sh scripts/verify-chg01-docs.sh

check-chg01:
	sh scripts/check-chg01.sh

stage-chg01:
	sh scripts/stage-chg01.sh

commit-chg01:
	sh scripts/commit-chg01.sh

push-chg01:
	sh scripts/push-chg01.sh

benchmark-chg01:
	sh scripts/benchmark-chg01.sh

prepare-chg01-benchmark-baseline:
	sh scripts/prepare-chg01-benchmark-baseline.sh

benchmark-chg01-before:
	sh scripts/benchmark-chg01-before.sh

benchmark-chg01-after:
	sh scripts/benchmark-chg01-after.sh

print-chg01-benchmark:
	sh scripts/print-chg01-benchmark.sh
format-chg02:
	sh scripts/format-chg02.sh

test-chg02:
	sh scripts/test-chg02.sh

benchmark-chg02:
	sh scripts/benchmark-chg02.sh
.PHONY: test-chg02-package
test-chg02-package:
	sh scripts/test-chg02-package.sh

.PHONY: race-chg02
race-chg02:
	sh scripts/race-chg02.sh

.PHONY: vet-chg02
vet-chg02:
	sh scripts/vet-chg02.sh

.PHONY: benchmark-chg02-save
benchmark-chg02-save:
	sh scripts/benchmark-chg02-save.sh
.PHONY: verify-chg02
verify-chg02:
	sh scripts/verify-chg02.sh

.PHONY: stage-chg02
stage-chg02:
	sh scripts/stage-chg02.sh

.PHONY: commit-chg02
commit-chg02:
	sh scripts/commit-chg02.sh

.PHONY: push-chg02
push-chg02:
	sh scripts/push-chg02.sh
.PHONY: test-chu03-async-ack
test-chu03-async-ack:
	sh scripts/test-chu03-async-ack.sh

.PHONY: format-chu03-async-ack
format-chu03-async-ack:
	sh scripts/format-chu03-async-ack.sh

.PHONY: test-chu03-async-ack-package
test-chu03-async-ack-package:
	sh scripts/test-chu03-async-ack-package.sh

.PHONY: race-chu03-async-ack
race-chu03-async-ack:
	sh scripts/race-chu03-async-ack.sh

.PHONY: vet-chu03-async-ack
vet-chu03-async-ack:
	sh scripts/vet-chu03-async-ack.sh

.PHONY: inspect-async-benchmark
inspect-async-benchmark:
	sh scripts/inspect-async-benchmark.sh

.PHONY: benchmark-chu03-async-ack
benchmark-chu03-async-ack:
	sh scripts/benchmark-chu03-async-ack.sh

.PHONY: stage-chu03-async-ack
stage-chu03-async-ack:
	sh scripts/stage-chu03-async-ack.sh

.PHONY: commit-chu03-async-ack
commit-chu03-async-ack:
	sh scripts/commit-chu03-async-ack.sh

.PHONY: push-chu03-async-ack
push-chu03-async-ack:
	sh scripts/push-chu03-async-ack.sh
test-chu04-c204:
	sh scripts/test-chu04-c204.sh

benchmark-chu04-c204:
	sh scripts/benchmark-chu04-c204.sh

format-chu04-c204:
	sh scripts/format-chu04-c204.sh

test-chu04-c204-package:
	sh scripts/test-chu04-c204-package.sh

race-chu04-c204:
	sh scripts/race-chu04-c204.sh

vet-chu04-c204:
	sh scripts/vet-chu04-c204.sh

stage-chu04-c204:
	sh scripts/stage-chu04-c204.sh

commit-chu04-c204:
	sh scripts/commit-chu04-c204.sh

push-chu04-c204:
	sh scripts/push-chu04-c204.sh
format-chu05-c205:
	sh scripts/format-chu05-c205.sh

test-chu05-c205-package:
	sh scripts/test-chu05-c205-package.sh

race-chu05-c205:
	sh scripts/race-chu05-c205.sh

vet-chu05-c205:
	sh scripts/vet-chu05-c205.sh

benchmark-chu05-c205:
	sh scripts/benchmark-chu05-c205.sh

audit-chu05-c205:
	sh scripts/audit-chu05-c205.sh

stage-chu05-c205:
	sh scripts/stage-chu05-c205.sh

commit-chu05-c205:
	sh scripts/commit-chu05-c205.sh

push-chu05-c205:
	sh scripts/push-chu05-c205.sh

diagnose-chu05-test:
	sh scripts/diagnose-chu05-test.sh

test-chu05-c205:
	sh scripts/test-chu05-c205.sh
test-c227-group-merge:
	sh scripts/test-c227-group-merge.sh

benchmark-c227-group-merge:
	sh scripts/benchmark-c227-group-merge.sh

format-c227-group-merge:
	sh scripts/format-c227-group-merge.sh

test-c227-group-merge-package:
	sh scripts/test-c227-group-merge-package.sh

test-c227-all:
	sh scripts/test-c227-all.sh

race-c227-group-merge:
	sh scripts/race-c227-group-merge.sh

vet-c227-group-merge:
	sh scripts/vet-c227-group-merge.sh

verify-c227-group-merge:
	sh scripts/verify-c227-group-merge.sh

status-c227-group-merge:
	sh scripts/status-c227-group-merge.sh

stage-c227-group-merge:
	sh scripts/stage-c227-group-merge.sh

commit-c227-group-merge:
	sh scripts/commit-c227-group-merge.sh

push-c227-group-merge:
	sh scripts/push-c227-group-merge.sh
test-chu08-join-overflow:
	sh scripts/test-chu08-join-overflow.sh

format-chu08-join-overflow:
	sh scripts/format-chu08-join-overflow.sh

benchmark-chu08-join-overflow:
	sh scripts/benchmark-chu08-join-overflow.sh

test-chu08-join-overflow-package:
	sh scripts/test-chu08-join-overflow-package.sh

race-chu08-join-overflow:
	sh scripts/race-chu08-join-overflow.sh

vet-chu08-join-overflow:
	sh scripts/vet-chu08-join-overflow.sh

verify-chu08-join-overflow:
	sh scripts/verify-chu08-join-overflow.sh

status-chu08-join-overflow:
	sh scripts/status-chu08-join-overflow.sh

review-chu08-join-overflow:
	sh scripts/review-chu08-join-overflow.sh

review-staged-chu08-join-overflow:
	sh scripts/review-staged-chu08-join-overflow.sh

stage-chu08-join-overflow:
	sh scripts/stage-chu08-join-overflow.sh

commit-chu08-join-overflow:
	sh scripts/commit-chu08-join-overflow.sh

push-chu08-join-overflow:
	sh scripts/push-chu08-join-overflow.sh
test-chu22:
	sh scripts/test-chu22.sh

benchmark-chu22:
	sh scripts/benchmark-chu22.sh
format-chu22:
	sh scripts/format-chu22.sh

test-chu22-package:
	sh scripts/test-chu22-package.sh

test-chu22-all:
	sh scripts/test-chu22-all.sh

race-chu22:
	sh scripts/race-chu22.sh

vet-chu22:
	sh scripts/vet-chu22.sh

review-chu22:
	sh scripts/review-chu22.sh

stage-chu22:
	sh scripts/stage-chu22.sh

commit-chu22:
	sh scripts/commit-chu22.sh

push-chu22:
	sh scripts/push-chu22.sh
test-chu23:
	sh scripts/test-chu23.sh

benchmark-chu23:
	sh scripts/benchmark-chu23.sh

format-chu23:
	sh scripts/format-chu23.sh
benchmark-chu23-baseline:
	sh scripts/benchmark-chu23-baseline.sh
test-chu23-package:
	sh scripts/test-chu23-package.sh

test-race-chu23:
	sh scripts/test-race-chu23.sh

vet-chu23:
	sh scripts/vet-chu23.sh

test-chu23-all:
	sh scripts/test-chu23-all.sh

verify-chu23-docs:
	sh scripts/verify-chu23-docs.sh

review-chu23:
	sh scripts/review-chu23.sh

stage-chu23:
	sh scripts/stage-chu23.sh

commit-chu23:
	sh scripts/commit-chu23.sh

push-chu23:
	sh scripts/push-chu23.sh
test-mu01:
	sh scripts/test-mu01.sh

test-mu01-verbose:
	sh scripts/test-mu01-verbose.sh

format-mu01:
	sh scripts/format-mu01.sh

benchmark-mu01:
	sh scripts/benchmark-mu01.sh

test-mu01-package:
	sh scripts/test-mu01-package.sh

test-race-mu01:
	sh scripts/test-race-mu01.sh

vet-mu01:
	sh scripts/vet-mu01.sh

verify-mu01-docs:
	sh scripts/verify-mu01-docs.sh

test-mu01-all:
	sh scripts/test-mu01-all.sh

review-mu01:
	sh scripts/review-mu01.sh

stage-mu01:
	sh scripts/stage-mu01.sh

commit-mu01:
	sh scripts/commit-mu01.sh

push-mu01:
	sh scripts/push-mu01.sh
.PHONY: inspect-t-u44
inspect-t-u44:
	sh scripts/inspect-t-u44.sh
.PHONY: test-chu38
test-chu38:
	sh scripts/test-chu38.sh
.PHONY: format-chu38
format-chu38:
	sh scripts/format-chu38.sh
.PHONY: test-chu38-package race-chu38 vet-chu38 benchmark-chu38
test-chu38-package:
	sh scripts/test-chu38-package.sh
race-chu38:
	sh scripts/test-race-chu38.sh
vet-chu38:
	sh scripts/vet-chu38.sh
benchmark-chu38:
	sh scripts/benchmark-chu38.sh
.PHONY: verify-chu38-docs verify-chu38
verify-chu38-docs:
	sh scripts/verify-chu38-docs.sh
verify-chu38:
	sh scripts/verify-chu38.sh
test-mz023:
	sh scripts/test-mz023.sh

format-mz023:
	sh scripts/format-mz023.sh

benchmark-mz023-baseline:
	sh scripts/benchmark-mz023-baseline.sh

benchmark-mz023:
	sh scripts/benchmark-mz023.sh

verify-mz023:
	sh scripts/verify-mz023.sh

stage-mz023:
	sh scripts/stage-mz023.sh

commit-mz023:
	sh scripts/commit-mz023.sh

push-mz023:
	sh scripts/push-mz023.sh
benchmark-mz030-baseline:
	sh scripts/benchmark-mz030-baseline.sh

test-mz030:
	sh scripts/test-mz030.sh

format-mz030:
	sh scripts/format-mz030.sh

benchmark-mz030:
	sh scripts/benchmark-mz030.sh

verify-mz030:
	sh scripts/verify-mz030.sh

stage-mz030:
	sh scripts/stage-mz030.sh

commit-mz030:
	sh scripts/commit-mz030.sh

push-mz030:
	sh scripts/push-mz030.sh





test-mz031:
	sh scripts/test-mz031.sh

benchmark-mz031:
	sh scripts/benchmark-mz031.sh


benchmark-mz031-once:
	sh scripts/benchmark-mz031-once.sh

format-mz031:
	sh scripts/format-mz031.sh

verify-mz031:
	sh scripts/verify-mz031.sh

stage-mz031:
	sh scripts/stage-mz031.sh

commit-mz031:
	sh scripts/commit-mz031.sh

push-mz031:
	sh scripts/push-mz031.sh



benchmark-mz031-baseline:
	sh scripts/benchmark-mz031-baseline.sh
benchmark-mz032-baseline:
	sh scripts/benchmark-mz032-baseline.sh

test-mz032:
	sh scripts/test-mz032.sh

format-mz032:
	sh scripts/format-mz032.sh

benchmark-mz032:
	sh scripts/benchmark-mz032.sh

verify-mz032:
	sh scripts/verify-mz032.sh

stage-mz032:
	sh scripts/stage-mz032.sh

review-mz032-staged:
	sh scripts/review-mz032-staged.sh

commit-mz032:
	sh scripts/commit-mz032.sh

push-mz032:
	sh scripts/push-mz032.sh
benchmark-mz033-baseline:
	sh scripts/benchmark-mz033-baseline.sh

test-mz033:
	sh scripts/test-mz033.sh

benchmark-mz033:
	sh scripts/benchmark-mz033.sh

verify-mz033:
	sh scripts/verify-mz033.sh

.PHONY: stage-mz033 review-mz033-staged commit-mz033 push-mz033
stage-mz033:
	sh scripts/stage-mz033.sh

review-mz033-staged:
	sh scripts/review-mz033-staged.sh

commit-mz033:
	sh scripts/commit-mz033.sh

push-mz033:
	sh scripts/push-mz033.sh

test-ch11:
	sh scripts/test-ch11.sh

format-ch11:
	sh scripts/format-ch11.sh

check-mz033-benchmark-process:
	sh scripts/check-mz033-benchmark-process.sh

inspect-mz033:
	sh scripts/inspect-mz033.sh
.PHONY: benchmark-ch11
benchmark-ch11:
	sh ./scripts/benchmark-ch11.sh
.PHONY: verify-ch11
verify-ch11:
	sh ./scripts/verify-ch11.sh
.PHONY: review-ch11
review-ch11:
	sh ./scripts/review-ch11.sh
.PHONY: stage-ch11
stage-ch11:
	sh ./scripts/stage-ch11.sh

.PHONY: review-ch11-staged
review-ch11-staged:
	sh ./scripts/review-ch11-staged.sh

.PHONY: commit-ch11
commit-ch11:
	sh ./scripts/commit-ch11.sh

.PHONY: push-ch11
push-ch11:
	sh ./scripts/push-ch11.sh
.PHONY: test-ch14
test-ch14:
	sh ./scripts/test-ch14.sh
.PHONY: benchmark-ch14
benchmark-ch14:
	sh ./scripts/benchmark-ch14.sh
.PHONY: format-ch14
format-ch14:
	sh ./scripts/format-ch14.sh
.PHONY: verify-ch14
verify-ch14:
	sh ./scripts/verify-ch14.sh
.PHONY: review-ch14
review-ch14:
	sh ./scripts/review-ch14.sh

.PHONY: stage-ch14
stage-ch14:
	sh ./scripts/stage-ch14.sh

.PHONY: review-ch14-staged
review-ch14-staged:
	sh ./scripts/review-ch14-staged.sh

.PHONY: commit-ch14
commit-ch14:
	sh ./scripts/commit-ch14.sh

.PHONY: push-ch14
push-ch14:
	sh ./scripts/push-ch14.sh
stage-ch048:
	@sh ./scripts/stage-ch048.sh
test-tt023:
	@sh ./scripts/test-tt023.sh test

test-tt023-package:
	@sh ./scripts/test-tt023.sh package

benchmark-tt023-legacy:
	@sh ./scripts/test-tt023.sh benchmark-legacy

benchmark-tt023:
	@sh ./scripts/test-tt023.sh benchmark

race-tt023:
	@sh ./scripts/test-tt023.sh race

vet-tt023:
	@sh ./scripts/test-tt023.sh vet

format-tt023:
	@sh ./scripts/test-tt023.sh format

stage-tt023:
	@sh ./scripts/deliver-tt023.sh stage

commit-tt023:
	@sh ./scripts/deliver-tt023.sh commit

push-tt023:
	@sh ./scripts/deliver-tt023.sh push

verify-tt023-scope:
	@sh ./scripts/deliver-tt023.sh verify
test-ch044:
	@sh ./scripts/test-ch044.sh

benchmark-ch044:
	@sh ./scripts/benchmark-ch044.sh

format-ch044:
	@sh ./scripts/format-ch044.sh

test-ch044-package:
	@sh ./scripts/test-ch044-package.sh

race-ch044:
	@sh ./scripts/race-ch044.sh

vet-ch044:
	@sh ./scripts/vet-ch044.sh

review-ch044:
	@sh ./scripts/review-ch044.sh

stage-ch044:
	@sh ./scripts/deliver-ch044.sh stage

commit-ch044:
	@sh ./scripts/deliver-ch044.sh commit

push-ch044:
	@sh ./scripts/deliver-ch044.sh push

verify-ch044:
	@sh ./scripts/deliver-ch044.sh verify
.PHONY: test-ch036-aggregate-or-null benchmark-ch036-aggregate-or-null-before
test-ch036-aggregate-or-null:
	sh ./scripts/test-ch036-aggregate-or-null.sh

benchmark-ch036-aggregate-or-null-before:
	sh ./scripts/benchmark-ch036-aggregate-or-null-before.sh

.PHONY: format-ch036-aggregate-or-null
format-ch036-aggregate-or-null:
	sh ./scripts/format-ch036-aggregate-or-null.sh

.PHONY: test-ch036-aggregate-or-null-package race-ch036-aggregate-or-null vet-ch036-aggregate-or-null benchmark-ch036-aggregate-or-null
test-ch036-aggregate-or-null-package:
	sh ./scripts/test-ch036-aggregate-or-null-package.sh

race-ch036-aggregate-or-null:
	sh ./scripts/race-ch036-aggregate-or-null.sh

vet-ch036-aggregate-or-null:
	sh ./scripts/vet-ch036-aggregate-or-null.sh

benchmark-ch036-aggregate-or-null:
	sh ./scripts/benchmark-ch036-aggregate-or-null.sh

.PHONY: review-ch036-aggregate-or-null
review-ch036-aggregate-or-null:
	sh ./scripts/review-ch036-aggregate-or-null.sh

.PHONY: stage-ch036-aggregate-or-null commit-ch036-aggregate-or-null push-ch036-aggregate-or-null verify-ch036-aggregate-or-null
stage-ch036-aggregate-or-null:
	sh ./scripts/deliver-ch036-aggregate-or-null.sh stage

commit-ch036-aggregate-or-null:
	sh ./scripts/deliver-ch036-aggregate-or-null.sh commit

push-ch036-aggregate-or-null:
	sh ./scripts/deliver-ch036-aggregate-or-null.sh push

verify-ch036-aggregate-or-null:
	sh ./scripts/deliver-ch036-aggregate-or-null.sh verify
.PHONY: test-ch015-storage-tier-movement benchmark-ch015-storage-tier-movement-before
test-ch015-storage-tier-movement:
	sh ./scripts/test-ch015-storage-tier-movement.sh

benchmark-ch015-storage-tier-movement-before:
	sh ./scripts/benchmark-ch015-storage-tier-movement-before.sh

.PHONY: format-ch015-storage-tier-movement test-ch015-storage-tier-movement-package race-ch015-storage-tier-movement vet-ch015-storage-tier-movement benchmark-ch015-storage-tier-movement
format-ch015-storage-tier-movement:
	sh ./scripts/format-ch015-storage-tier-movement.sh

test-ch015-storage-tier-movement-package:
	sh ./scripts/test-ch015-storage-tier-movement-package.sh

race-ch015-storage-tier-movement:
	sh ./scripts/race-ch015-storage-tier-movement.sh

vet-ch015-storage-tier-movement:
	sh ./scripts/vet-ch015-storage-tier-movement.sh

benchmark-ch015-storage-tier-movement:
	sh ./scripts/benchmark-ch015-storage-tier-movement.sh

.PHONY: review-ch015-storage-tier-movement stage-ch015-storage-tier-movement commit-ch015-storage-tier-movement push-ch015-storage-tier-movement verify-ch015-storage-tier-movement
review-ch015-storage-tier-movement:
	sh ./scripts/review-ch015-storage-tier-movement.sh

stage-ch015-storage-tier-movement:
	sh ./scripts/deliver-ch015-storage-tier-movement.sh stage

commit-ch015-storage-tier-movement:
	sh ./scripts/deliver-ch015-storage-tier-movement.sh commit

push-ch015-storage-tier-movement:
	sh ./scripts/deliver-ch015-storage-tier-movement.sh push

verify-ch015-storage-tier-movement:
	sh ./scripts/deliver-ch015-storage-tier-movement.sh verify
.PHONY: test-tr050-replication-byte-backpressure
test-tr050-replication-byte-backpressure:
	sh ./scripts/test-tr050-replication-byte-backpressure.sh

.PHONY: format-tr050-replication-byte-backpressure
format-tr050-replication-byte-backpressure:
	sh ./scripts/format-tr050-replication-byte-backpressure.sh

.PHONY: test-tr050-replication-package
test-tr050-replication-package:
	sh ./scripts/test-tr050-replication-package.sh

.PHONY: benchmark-tr050-replication-byte-backpressure
benchmark-tr050-replication-byte-backpressure:
	sh ./scripts/benchmark-tr050-replication-byte-backpressure.sh

.PHONY: race-tr050-replication-byte-backpressure
race-tr050-replication-byte-backpressure:
	sh ./scripts/race-tr050-replication-byte-backpressure.sh

.PHONY: vet-tr050-replication-byte-backpressure
vet-tr050-replication-byte-backpressure:
	sh ./scripts/vet-tr050-replication-byte-backpressure.sh

.PHONY: review-tr050-replication-byte-backpressure
review-tr050-replication-byte-backpressure:
	sh ./scripts/review-tr050-replication-byte-backpressure.sh

.PHONY: stage-tr050-replication-byte-backpressure
stage-tr050-replication-byte-backpressure:
	sh ./scripts/stage-tr050-replication-byte-backpressure.sh

.PHONY: commit-tr050-replication-byte-backpressure
commit-tr050-replication-byte-backpressure:
	sh ./scripts/commit-tr050-replication-byte-backpressure.sh

.PHONY: push-tr050-replication-byte-backpressure
push-tr050-replication-byte-backpressure:
	sh ./scripts/push-tr050-replication-byte-backpressure.sh

.PHONY: verify-delivery-tr050-replication-byte-backpressure
verify-delivery-tr050-replication-byte-backpressure:
	sh ./scripts/verify-delivery-tr050-replication-byte-backpressure.sh

.PHONY: inspect-next-candidates
inspect-next-candidates:
	sh ./scripts/inspect-next-candidates.sh

.PHONY: format-mz01-durable-arrangement
format-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh format

.PHONY: test-mz01-durable-arrangement
test-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh test

.PHONY: benchmark-mz01-durable-arrangement-baseline
benchmark-mz01-durable-arrangement-baseline:
	bash ./scripts/run-mz01-durable-arrangement.sh benchmark-baseline

.PHONY: benchmark-mz01-durable-arrangement
benchmark-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh benchmark

.PHONY: race-mz01-durable-arrangement
race-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh race

.PHONY: vet-mz01-durable-arrangement
vet-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh vet

.PHONY: package-mz01-durable-arrangement
package-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh package

.PHONY: review-mz01-durable-arrangement
review-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh review

.PHONY: stage-mz01-durable-arrangement
stage-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh stage

.PHONY: commit-mz01-durable-arrangement
commit-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh commit

.PHONY: push-mz01-durable-arrangement
push-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh push

.PHONY: status-mz01-durable-arrangement
status-mz01-durable-arrangement:
	bash ./scripts/run-mz01-durable-arrangement.sh status

.PHONY: test-mz41-recursive-differential
test-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh test

.PHONY: race-mz41-recursive-differential
race-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh race

.PHONY: benchmark-mz41-recursive-differential
benchmark-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh benchmark

.PHONY: vet-mz41-recursive-differential
vet-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh vet

.PHONY: review-mz41-recursive-differential
review-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh review

.PHONY: stage-mz41-recursive-differential
stage-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh stage

.PHONY: commit-mz41-recursive-differential
commit-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh commit

.PHONY: push-mz41-recursive-differential
push-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh push

.PHONY: status-mz41-recursive-differential
status-mz41-recursive-differential:
	bash ./scripts/run-mz41-recursive-differential.sh status

.PHONY: test-tr013-compaction-debt
test-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh test

.PHONY: format-tr013-compaction-debt
format-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh format

.PHONY: race-tr013-compaction-debt
race-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh race

.PHONY: benchmark-tr013-compaction-debt
benchmark-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh benchmark

.PHONY: vet-tr013-compaction-debt
vet-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh vet

.PHONY: package-tr013-compaction-debt
package-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh package

.PHONY: review-tr013-compaction-debt
review-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh review

.PHONY: stage-tr013-compaction-debt
stage-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh stage

.PHONY: commit-tr013-compaction-debt
commit-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh commit

.PHONY: push-tr013-compaction-debt
push-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh push

.PHONY: status-tr013-compaction-debt
status-tr013-compaction-debt:
	bash ./scripts/run-tr013-compaction-debt.sh status

.PHONY: test-tr01-leader-lease
test-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh test

.PHONY: format-tr01-leader-lease
format-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh format

.PHONY: race-tr01-leader-lease
race-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh race

.PHONY: benchmark-tr01-leader-lease
benchmark-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh benchmark

.PHONY: vet-tr01-leader-lease
vet-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh vet

.PHONY: package-tr01-leader-lease
package-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh package

.PHONY: review-tr01-leader-lease
review-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh review

.PHONY: stage-tr01-leader-lease
stage-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh stage

.PHONY: commit-tr01-leader-lease
commit-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh commit

.PHONY: push-tr01-leader-lease
push-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh push

.PHONY: status-tr01-leader-lease
status-tr01-leader-lease:
	bash ./scripts/run-tr01-leader-lease.sh status

.PHONY: test-chu27-priority
test-chu27-priority:
	bash ./scripts/run-chu27-priority.sh test

.PHONY: format-chu27-priority
format-chu27-priority:
	bash ./scripts/run-chu27-priority.sh format

.PHONY: benchmark-chu27-priority-baseline
benchmark-chu27-priority-baseline:
	bash ./scripts/run-chu27-priority.sh baseline

.PHONY: benchmark-chu27-priority
benchmark-chu27-priority:
	bash ./scripts/run-chu27-priority.sh benchmark

.PHONY: race-chu27-priority
race-chu27-priority:
	bash ./scripts/run-chu27-priority.sh race

.PHONY: vet-chu27-priority
vet-chu27-priority:
	bash ./scripts/run-chu27-priority.sh vet

.PHONY: test-chu27-package
test-chu27-package:
	bash ./scripts/run-chu27-priority.sh package

.PHONY: race-chu27-package
race-chu27-package:
	bash ./scripts/run-chu27-priority.sh race-package

.PHONY: status-chu27-priority
status-chu27-priority:
	bash ./scripts/run-chu27-priority.sh status

.PHONY: stage-chu27-priority
stage-chu27-priority:
	bash ./scripts/run-chu27-priority.sh stage

.PHONY: commit-chu27-priority
commit-chu27-priority:
	bash ./scripts/run-chu27-priority.sh commit

.PHONY: push-chu27-priority
push-chu27-priority:
	bash ./scripts/run-chu27-priority.sh push

.PHONY: docs-chu27-priority
docs-chu27-priority:
	bash ./scripts/run-chu27-priority.sh docs

.PHONY: check-chu27-priority
check-chu27-priority:
	bash ./scripts/run-chu27-priority.sh check


test-tr008-journal-encryption:
	sh ./scripts/test-tr008-journal-encryption.sh

.PHONY: format-tr008-journal-encryption
format-tr008-journal-encryption:
	sh ./scripts/format-tr008-journal-encryption.sh

.PHONY: benchmark-tr008-journal-encryption
benchmark-tr008-journal-encryption:
	sh ./scripts/benchmark-tr008-journal-encryption.sh

.PHONY: test-tr008-package
test-tr008-package:
	sh ./scripts/test-tr008-package.sh

.PHONY: race-tr008-journal-encryption
race-tr008-journal-encryption:
	sh ./scripts/race-tr008-journal-encryption.sh

.PHONY: vet-tr008-journal-encryption
vet-tr008-journal-encryption:
	sh ./scripts/vet-tr008-journal-encryption.sh

.PHONY: review-tr008-journal-encryption
review-tr008-journal-encryption:
	sh ./scripts/review-tr008-journal-encryption.sh

.PHONY: status-tr008-journal-encryption
status-tr008-journal-encryption:
	sh ./scripts/status-tr008-journal-encryption.sh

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

.PHONY: stage-tr008-journal-encryption
stage-tr008-journal-encryption:
	sh ./scripts/stage-tr008-journal-encryption.sh

.PHONY: commit-tr008-journal-encryption
commit-tr008-journal-encryption:
	sh ./scripts/commit-tr008-journal-encryption.sh
test-chu40-dependency-invalidation:
	sh ./scripts/test-chu40-dependency-invalidation.sh

benchmark-chu40-dependency-invalidation:
	sh ./scripts/benchmark-chu40-dependency-invalidation.sh

format-chu40-dependency-invalidation:
	sh ./scripts/format-chu40-dependency-invalidation.sh

race-chu40-dependency-invalidation:
	sh ./scripts/race-chu40-dependency-invalidation.sh

vet-chu40-dependency-invalidation:
	sh ./scripts/vet-chu40-dependency-invalidation.sh

review-chu40-dependency-invalidation:
	sh ./scripts/review-chu40-dependency-invalidation.sh

stage-chu40-dependency-invalidation:
	sh ./scripts/stage-chu40-dependency-invalidation.sh

commit-chu40-dependency-invalidation:
	sh ./scripts/commit-chu40-dependency-invalidation.sh

push-chu40-dependency-invalidation:
	sh ./scripts/push-chu40-dependency-invalidation.sh

delivery-chu40-dependency-invalidation: format-chu40-dependency-invalidation test-chu40-dependency-invalidation benchmark-chu40-dependency-invalidation race-chu40-dependency-invalidation vet-chu40-dependency-invalidation review-chu40-dependency-invalidation stage-chu40-dependency-invalidation commit-chu40-dependency-invalidation push-chu40-dependency-invalidation

test-chu25-query-spill-quota:
	sh ./scripts/test-chu25-query-spill-quota.sh

benchmark-chu25-query-spill-quota:
	sh ./scripts/benchmark-chu25-query-spill-quota.sh

format-chu25-query-spill-quota:
	sh ./scripts/format-chu25-query-spill-quota.sh

race-chu25-query-spill-quota:
	sh ./scripts/race-chu25-query-spill-quota.sh

vet-chu25-query-spill-quota:
	sh ./scripts/vet-chu25-query-spill-quota.sh

review-chu25-query-spill-quota:
	sh ./scripts/review-chu25-query-spill-quota.sh

stage-chu25-query-spill-quota:
	sh ./scripts/stage-chu25-query-spill-quota.sh

commit-chu25-query-spill-quota:
	sh ./scripts/commit-chu25-query-spill-quota.sh

push-chu25-query-spill-quota:
	sh ./scripts/push-chu25-query-spill-quota.sh

delivery-chu25-query-spill-quota: format-chu25-query-spill-quota test-chu25-query-spill-quota benchmark-chu25-query-spill-quota race-chu25-query-spill-quota vet-chu25-query-spill-quota review-chu25-query-spill-quota stage-chu25-query-spill-quota commit-chu25-query-spill-quota push-chu25-query-spill-quota
test-mz42-dataflow-graph:
	sh ./scripts/test-mz42-dataflow-graph.sh
format-mz42-dataflow-graph:
	sh ./scripts/format-mz42-dataflow-graph.sh
benchmark-mz42-dataflow-graph:
	sh ./scripts/benchmark-mz42-dataflow-graph.sh
race-mz42-dataflow-graph:
	sh ./scripts/race-mz42-dataflow-graph.sh
test-mz42-package:
	sh ./scripts/test-mz42-package.sh

vet-mz42-dataflow-graph:
	sh ./scripts/vet-mz42-dataflow-graph.sh
review-mz42-dataflow-graph:
	sh ./scripts/review-mz42-dataflow-graph.sh

stage-mz42-dataflow-graph:
	sh ./scripts/stage-mz42-dataflow-graph.sh

commit-mz42-dataflow-graph:
	sh ./scripts/commit-mz42-dataflow-graph.sh

push-mz42-dataflow-graph:
	sh ./scripts/push-mz42-dataflow-graph.sh
review-mu020-secret-resources:
	bash ./scripts/review-mu020-secret-resources.sh

stage-mu020-secret-resources:
	bash ./scripts/stage-mu020-secret-resources.sh

commit-mu020-secret-resources:
	bash ./scripts/commit-mu020-secret-resources.sh

push-mu020-secret-resources:
	bash ./scripts/push-mu020-secret-resources.sh
benchmark-mu021-role-catalog-baseline:
	bash ./scripts/benchmark-mu021-role-catalog-baseline.sh
test-mu021-role-catalog:
	bash ./scripts/test-mu021-role-catalog.sh
format-mu021-role-catalog:
	bash ./scripts/format-mu021-role-catalog.sh
benchmark-mu021-role-catalog:
	bash ./scripts/benchmark-mu021-role-catalog.sh
test-mu021-package:
	bash ./scripts/test-mu021-package.sh

race-mu021-role-catalog:
	bash ./scripts/race-mu021-role-catalog.sh

vet-mu021-role-catalog:
	bash ./scripts/vet-mu021-role-catalog.sh

review-mu021-role-catalog:
	bash ./scripts/review-mu021-role-catalog.sh

stage-mu021-role-catalog:
	bash ./scripts/stage-mu021-role-catalog.sh

commit-mu021-role-catalog:
	bash ./scripts/commit-mu021-role-catalog.sh

push-mu021-role-catalog:
	bash ./scripts/push-mu021-role-catalog.sh
verify-mu021-role-catalog:
	bash ./scripts/verify-mu021-role-catalog.sh
benchmark-mu022-retry-journal-baseline:
	bash ./scripts/benchmark-mu022-retry-journal-baseline.sh
test-mu022-retry-journal:
	bash ./scripts/test-mu022-retry-journal.sh
format-mu022-retry-journal:
	bash ./scripts/format-mu022-retry-journal.sh
benchmark-mu022-retry-journal:
	bash ./scripts/benchmark-mu022-retry-journal.sh
test-mu022-package:
	bash ./scripts/test-mu022-package.sh
race-mu022-retry-journal:
	bash ./scripts/race-mu022-retry-journal.sh
vet-mu022-retry-journal:
	bash ./scripts/vet-mu022-retry-journal.sh
verify-mu022-retry-journal:
	bash ./scripts/verify-mu022-retry-journal.sh
review-mu022-retry-journal:
	bash ./scripts/review-mu022-retry-journal.sh
stage-mu022-retry-journal:
	bash ./scripts/stage-mu022-retry-journal.sh
commit-mu022-retry-journal:
	bash ./scripts/commit-mu022-retry-journal.sh
push-mu022-retry-journal:
	bash ./scripts/push-mu022-retry-journal.sh
test-mu023-cluster-admission:
	bash ./scripts/test-mu023-cluster-admission.sh
benchmark-mu023-cluster-admission-baseline:
	bash ./scripts/benchmark-mu023-cluster-admission-baseline.sh
format-mu023-cluster-admission:
	bash ./scripts/format-mu023-cluster-admission.sh
benchmark-mu023-cluster-admission:
	bash ./scripts/benchmark-mu023-cluster-admission.sh
race-mu023-cluster-admission:
	bash ./scripts/race-mu023-cluster-admission.sh
vet-mu023-cluster-admission:
	bash ./scripts/vet-mu023-cluster-admission.sh
test-mu023-package:
	bash ./scripts/test-mu023-package.sh
verify-mu023-cluster-admission:
	bash ./scripts/verify-mu023-cluster-admission.sh
review-mu023-cluster-admission:
	bash ./scripts/review-mu023-cluster-admission.sh
stage-mu023-cluster-admission:
	bash ./scripts/stage-mu023-cluster-admission.sh
commit-mu023-cluster-admission:
	bash ./scripts/commit-mu023-cluster-admission.sh
push-mu023-cluster-admission:
	bash ./scripts/push-mu023-cluster-admission.sh
test-mu024-workload-priority:
	bash ./scripts/test-mu024-workload-priority.sh
format-mu024-workload-priority:
	bash ./scripts/format-mu024-workload-priority.sh
benchmark-mu024-workload-priority-baseline:
	bash ./scripts/benchmark-mu024-workload-priority-baseline.sh
benchmark-mu024-workload-priority:
	bash ./scripts/benchmark-mu024-workload-priority.sh
race-mu024-workload-priority:
	bash ./scripts/race-mu024-workload-priority.sh
vet-mu024-workload-priority:
	bash ./scripts/vet-mu024-workload-priority.sh
test-mu024-package:
	bash ./scripts/test-mu024-package.sh
verify-mu024-workload-priority:
	bash ./scripts/verify-mu024-workload-priority.sh
review-mu024-workload-priority:
	bash ./scripts/review-mu024-workload-priority.sh
stage-mu024-workload-priority:
	bash ./scripts/stage-mu024-workload-priority.sh
commit-mu024-workload-priority:
	bash ./scripts/commit-mu024-workload-priority.sh
push-mu024-workload-priority:
	bash ./scripts/push-mu024-workload-priority.sh
verify-mu025-query-history:
	bash ./scripts/verify-mu025-query-history.sh
review-mu025-query-history:
	bash ./scripts/review-mu025-query-history.sh
stage-mu025-query-history:
	bash ./scripts/stage-mu025-query-history.sh
commit-mu025-query-history:
	bash ./scripts/commit-mu025-query-history.sh
push-mu025-query-history:
	bash ./scripts/push-mu025-query-history.sh
test-mu026-unified-metrics:
	bash ./scripts/test-mu026-unified-metrics.sh

format-mu026-unified-metrics:
	bash ./scripts/format-mu026-unified-metrics.sh

test-mu026-package:
	bash ./scripts/test-mu026-package.sh

race-mu026-unified-metrics:
	bash ./scripts/race-mu026-unified-metrics.sh

vet-mu026-unified-metrics:
	bash ./scripts/vet-mu026-unified-metrics.sh

benchmark-mu026-unified-metrics-baseline:
	bash ./scripts/benchmark-mu026-unified-metrics.sh baseline

benchmark-mu026-unified-metrics:
	bash ./scripts/benchmark-mu026-unified-metrics.sh current

verify-mu026-unified-metrics:
	bash ./scripts/verify-mu026-unified-metrics.sh

review-mu026-unified-metrics:
	bash ./scripts/review-mu026-unified-metrics.sh

stage-mu026-unified-metrics:
	bash ./scripts/stage-mu026-unified-metrics.sh

commit-mu026-unified-metrics:
	bash ./scripts/commit-mu026-unified-metrics.sh

push-mu026-unified-metrics:
	bash ./scripts/push-mu026-unified-metrics.sh

verify-all:
	bash ./scripts/verify-all-local.sh

test-mu027-logical-publication:
	bash ./scripts/test-mu027-logical-publication.sh

format-mu027-logical-publication:
	bash ./scripts/format-mu027-logical-publication.sh

test-mu027-package:
	bash ./scripts/test-mu027-package.sh

race-mu027-logical-publication:
	bash ./scripts/race-mu027-logical-publication.sh

vet-mu027-logical-publication:
	bash ./scripts/vet-mu027-logical-publication.sh

verify-mu027-logical-publication:
	bash ./scripts/verify-mu027-logical-publication.sh

review-mu027-logical-publication:
	bash ./scripts/review-mu027-logical-publication.sh

stage-mu027-logical-publication:
	bash ./scripts/stage-mu027-logical-publication.sh

commit-mu027-logical-publication:
	bash ./scripts/commit-mu027-logical-publication.sh

push-mu027-logical-publication:
	bash ./scripts/push-mu027-logical-publication.sh

test-mu028-monotonicity:
	bash ./scripts/test-mu028-monotonicity.sh

format-mu028-monotonicity:
	bash ./scripts/format-mu028-monotonicity.sh

test-mu028-package:
	bash ./scripts/test-mu028-package.sh

race-mu028-monotonicity:
	bash ./scripts/race-mu028-monotonicity.sh

vet-mu028-monotonicity:
	bash ./scripts/vet-mu028-monotonicity.sh

verify-mu028-monotonicity:
	bash ./scripts/verify-mu028-monotonicity.sh

review-mu028-monotonicity:
	bash ./scripts/review-mu028-monotonicity.sh

stage-mu028-monotonicity:
	bash ./scripts/stage-mu028-monotonicity.sh

commit-mu028-monotonicity:
	bash ./scripts/commit-mu028-monotonicity.sh

push-mu028-monotonicity:
	bash ./scripts/push-mu028-monotonicity.sh

test-mu031-retractable-aggregate:
	bash ./scripts/test-mu031-retractable-aggregate.sh

test-mu032-function-capabilities:
	bash ./scripts/test-mu032-function-capabilities.sh

format-mu032-function-capabilities:
	bash ./scripts/format-mu032-function-capabilities.sh

benchmark-mu032-function-capabilities-baseline:
	bash ./scripts/benchmark-mu032-function-capabilities-baseline.sh

benchmark-mu032-function-capabilities:
	bash ./scripts/benchmark-mu032-function-capabilities.sh

test-mu032-package:
	bash ./scripts/test-mu032-package.sh

race-mu032-function-capabilities:
	bash ./scripts/race-mu032-function-capabilities.sh

vet-mu032-function-capabilities:
	bash ./scripts/vet-mu032-function-capabilities.sh

verify-mu032-function-capabilities:
	bash ./scripts/verify-mu032-function-capabilities.sh

review-mu032-function-capabilities:
	bash ./scripts/review-mu032-function-capabilities.sh

stage-mu032-function-capabilities:
	bash ./scripts/stage-mu032-function-capabilities.sh

commit-mu032-function-capabilities:
	bash ./scripts/commit-mu032-function-capabilities.sh

push-mu032-function-capabilities:
	bash ./scripts/push-mu032-function-capabilities.sh

format-mu031-retractable-aggregate:
	bash ./scripts/format-mu031-retractable-aggregate.sh

benchmark-mu031-retractable-aggregate-baseline:
	bash ./scripts/benchmark-mu031-retractable-aggregate-baseline.sh

benchmark-mu031-retractable-aggregate:
	bash ./scripts/benchmark-mu031-retractable-aggregate.sh

test-mu031-package:
	bash ./scripts/test-mu031-package.sh

race-mu031-retractable-aggregate:
	bash ./scripts/race-mu031-retractable-aggregate.sh

vet-mu031-retractable-aggregate:
	bash ./scripts/vet-mu031-retractable-aggregate.sh

verify-mu031-retractable-aggregate:
	bash ./scripts/verify-mu031-retractable-aggregate.sh

review-mu031-retractable-aggregate:
	bash ./scripts/review-mu031-retractable-aggregate.sh

stage-mu031-retractable-aggregate:
	bash ./scripts/stage-mu031-retractable-aggregate.sh

commit-mu031-retractable-aggregate:
	bash ./scripts/commit-mu031-retractable-aggregate.sh

push-mu031-retractable-aggregate:
	bash ./scripts/push-mu031-retractable-aggregate.sh

benchmark-mu028-monotonicity-baseline:
	bash ./scripts/benchmark-mu028-monotonicity.sh baseline

benchmark-mu028-monotonicity:
	bash ./scripts/benchmark-mu028-monotonicity.sh current

benchmark-mu027-logical-publication-baseline:
	bash ./scripts/benchmark-mu027-logical-publication.sh baseline

benchmark-mu027-logical-publication:
	bash ./scripts/benchmark-mu027-logical-publication.sh current
.PHONY: test-ch004-final
test-ch004-final:
	bash ./scripts/test-ch004-final.sh

.PHONY: benchmark-ch004-final-baseline
benchmark-ch004-final-baseline:
	bash ./scripts/benchmark-ch004-final-baseline.sh

.PHONY: benchmark-ch004-final
benchmark-ch004-final:
	bash ./scripts/benchmark-ch004-final.sh

.PHONY: benchmark-ch004-final-rows
benchmark-ch004-final-rows:
	bash ./scripts/benchmark-ch004-final-rows.sh

.PHONY: format-ch004-final
format-ch004-final:
	bash ./scripts/format-ch004-final.sh

.PHONY: test-ch004-package-final
test-ch004-package-final:
	bash ./scripts/test-ch004-package.sh

.PHONY: test-ch004-all
test-ch004-all:
	bash ./scripts/test-ch004-all.sh

.PHONY: race-ch004-final
race-ch004-final:
	bash ./scripts/race-ch004-final.sh

.PHONY: vet-ch004-final
vet-ch004-final:
	bash ./scripts/vet-ch004-final.sh

.PHONY: review-ch004-final
review-ch004-final:
	bash ./scripts/review-ch004-final.sh

.PHONY: stage-ch004-final
stage-ch004-final:
	bash ./scripts/stage-ch004-final.sh

.PHONY: commit-ch004-final
commit-ch004-final:
	bash ./scripts/commit-ch004-final.sh

.PHONY: push-ch004-final
push-ch004-final:
	bash ./scripts/push-ch004-final.sh

.PHONY: test-ch005-patch-snapshot
test-ch005-patch-snapshot:
	bash ./scripts/test-ch005-patch-snapshot.sh

.PHONY: format-ch005-patch
format-ch005-patch:
	bash ./scripts/format-ch005-patch.sh

.PHONY: benchmark-ch005-patch-snapshot
benchmark-ch005-patch-snapshot:
	bash ./scripts/benchmark-ch005-patch-snapshot.sh
.PHONY: review-ch005-snapshot
review-ch005-snapshot:
	bash ./scripts/review-ch005-snapshot.sh

.PHONY: stage-ch005-patch
stage-ch005-patch:
	bash ./scripts/stage-ch005-patch.sh

.PHONY: commit-ch005-patch
commit-ch005-patch:
	bash ./scripts/commit-ch005-patch.sh

.PHONY: push-ch005-patch
push-ch005-patch:
	bash ./scripts/push-ch005-patch.sh

.PHONY: benchmark-ch006-durable-queue-baseline
benchmark-ch006-durable-queue-baseline:
	bash ./scripts/benchmark-ch006-durable-queue-baseline.sh

.PHONY: test-ch006-durable-queue
test-ch006-durable-queue:
	bash ./scripts/test-ch006-durable-queue.sh

.PHONY: format-ch006-durable-queue
format-ch006-durable-queue:
	bash ./scripts/format-ch006-durable-queue.sh

.PHONY: benchmark-ch006-durable-queue
benchmark-ch006-durable-queue:
	bash ./scripts/benchmark-ch006-durable-queue.sh

.PHONY: review-ch006-durable-queue
review-ch006-durable-queue:
	bash ./scripts/review-ch006-durable-queue.sh

.PHONY: stage-ch006-durable-queue
stage-ch006-durable-queue:
	bash ./scripts/stage-ch006-durable-queue.sh

.PHONY: commit-ch006-durable-queue
commit-ch006-durable-queue:
	bash ./scripts/commit-ch006-durable-queue.sh

.PHONY: push-ch006-durable-queue
push-ch006-durable-queue:
	bash ./scripts/push-ch006-durable-queue.sh

.PHONY: benchmark-ch008-column-ttl
benchmark-ch008-column-ttl:
	bash ./scripts/benchmark-ch008-column-ttl.sh

.PHONY: test-ch008-column-ttl
test-ch008-column-ttl:
	bash ./scripts/test-ch008-column-ttl.sh

.PHONY: format-ch008-column-ttl
format-ch008-column-ttl:
	bash ./scripts/format-ch008-column-ttl.sh

.PHONY: format-ch008-column-ttl-snapshot
format-ch008-column-ttl-snapshot:
	bash ./scripts/format-ch008-column-ttl-snapshot.sh

.PHONY: format-ch008-scheduler
format-ch008-scheduler:
	bash ./scripts/format-ch008-scheduler.sh

.PHONY: review-ch008
review-ch008:
	bash ./scripts/review-ch008.sh

.PHONY: stage-ch008-column-ttl
stage-ch008-column-ttl:
	bash ./scripts/stage-ch008-column-ttl.sh

.PHONY: commit-ch008-column-ttl
commit-ch008-column-ttl:
	bash ./scripts/commit-ch008-column-ttl.sh

.PHONY: push-ch008-column-ttl
push-ch008-column-ttl:
	bash ./scripts/push-ch008-column-ttl.sh

.PHONY: test-ch009-ttl-rollup
test-ch009-ttl-rollup:
	bash ./scripts/test-ch009-ttl-rollup.sh

.PHONY: format-ch009-ttl-rollup
format-ch009-ttl-rollup:
	bash ./scripts/format-ch009-ttl-rollup.sh

.PHONY: benchmark-ch009-ttl-rollup
benchmark-ch009-ttl-rollup:
	bash ./scripts/benchmark-ch009-ttl-rollup.sh

.PHONY: review-ch009
review-ch009:
	bash ./scripts/review-ch009.sh

.PHONY: stage-ch009-ttl-rollup
stage-ch009-ttl-rollup:
	bash ./scripts/stage-ch009-ttl-rollup.sh

.PHONY: commit-ch009-ttl-rollup
commit-ch009-ttl-rollup:
	bash ./scripts/commit-ch009-ttl-rollup.sh

.PHONY: push-ch009-ttl-rollup
push-ch009-ttl-rollup:
	bash ./scripts/push-ch009-ttl-rollup.sh

.PHONY: format-ch010-materialized-default
format-ch010-materialized-default:
	bash ./scripts/format-ch010-materialized-default.sh

.PHONY: benchmark-ch010-materialized-default
benchmark-ch010-materialized-default:
	bash ./scripts/benchmark-ch010-materialized-default.sh

.PHONY: test-ch010-materialized-default
test-ch010-materialized-default:
	bash ./scripts/test-ch010-materialized-default.sh

.PHONY: review-ch010
review-ch010:
	bash ./scripts/review-ch010.sh

.PHONY: stage-ch010-materialized-default
stage-ch010-materialized-default:
	bash ./scripts/stage-ch010-materialized-default.sh

.PHONY: commit-ch010-materialized-default
commit-ch010-materialized-default:
	bash ./scripts/commit-ch010-materialized-default.sh

.PHONY: push-ch010-materialized-default
push-ch010-materialized-default:
	bash ./scripts/push-ch010-materialized-default.sh

.PHONY: test-ch011-projection-ddl
test-ch011-projection-ddl:
	bash ./scripts/test-ch011-projection-ddl.sh

.PHONY: format-ch011-projection-ddl
format-ch011-projection-ddl:
	bash ./scripts/format-ch011-projection-ddl.sh

.PHONY: benchmark-ch011-projection-ddl
benchmark-ch011-projection-ddl:
	bash ./scripts/benchmark-ch011-projection-ddl.sh

.PHONY: review-ch011
review-ch011:
	bash ./scripts/review-ch011.sh

.PHONY: stage-ch011-projection-ddl
stage-ch011-projection-ddl:
	bash ./scripts/stage-ch011-projection-ddl.sh

.PHONY: commit-ch011-projection-ddl
commit-ch011-projection-ddl:
	bash ./scripts/commit-ch011-projection-ddl.sh

.PHONY: push-ch011-projection-ddl
push-ch011-projection-ddl:
	bash ./scripts/push-ch011-projection-ddl.sh

.PHONY: test-ch012-projection-advisor-cost
test-ch012-projection-advisor-cost:
	bash ./scripts/test-ch012-projection-advisor-cost.sh

.PHONY: format-ch012-projection-advisor-cost
format-ch012-projection-advisor-cost:
	bash ./scripts/format-ch012-projection-advisor-cost.sh

.PHONY: benchmark-ch012-projection-advisor-cost
benchmark-ch012-projection-advisor-cost:
	bash ./scripts/benchmark-ch012-projection-advisor-cost.sh

.PHONY: review-ch012
review-ch012:
	bash ./scripts/review-ch012.sh

.PHONY: stage-ch012-projection-advisor-cost
stage-ch012-projection-advisor-cost:
	bash ./scripts/stage-ch012-projection-advisor-cost.sh

.PHONY: commit-ch012-projection-advisor-cost
commit-ch012-projection-advisor-cost:
	bash ./scripts/commit-ch012-projection-advisor-cost.sh

.PHONY: push-ch012-projection-advisor-cost
push-ch012-projection-advisor-cost:
	bash ./scripts/push-ch012-projection-advisor-cost.sh

.PHONY: test-mz024-arrangement-selection
test-mz024-arrangement-selection:
	bash ./scripts/test-mz024-arrangement-selection.sh

.PHONY: test-tt049-row-locks
test-tt049-row-locks:
	bash ./scripts/test-tt049-row-locks.sh

.PHONY: format-tt049-row-locks
format-tt049-row-locks:
	bash ./scripts/format-tt049-row-locks.sh

.PHONY: benchmark-tt049-row-locks
benchmark-tt049-row-locks:
	bash ./scripts/benchmark-tt049-row-locks.sh

.PHONY: test-tt049-package
test-tt049-package:
	bash ./scripts/test-tt049-package.sh

.PHONY: race-tt049-row-locks
race-tt049-row-locks:
	bash ./scripts/race-tt049-row-locks.sh

.PHONY: vet-tt049-row-locks
vet-tt049-row-locks:
	bash ./scripts/vet-tt049-row-locks.sh

.PHONY: review-tt049
review-tt049:
	bash ./scripts/review-tt049.sh

.PHONY: test-tr037-deadlock-detection
test-tr037-deadlock-detection:
	bash ./scripts/test-tr037-deadlock-detection.sh

.PHONY: format-tr037-deadlock-detection
format-tr037-deadlock-detection:
	bash ./scripts/format-tr037-deadlock-detection.sh

.PHONY: benchmark-tr037-deadlock-detection
benchmark-tr037-deadlock-detection:
	bash ./scripts/benchmark-tr037-deadlock-detection.sh

.PHONY: race-tr037-deadlock-detection
race-tr037-deadlock-detection:
	bash ./scripts/race-tr037-deadlock-detection.sh

.PHONY: vet-tr037-deadlock-detection
vet-tr037-deadlock-detection:
	bash ./scripts/vet-tr037-deadlock-detection.sh

.PHONY: test-tr037-package
test-tr037-package:
	bash ./scripts/test-tr037-package.sh

.PHONY: review-tr037
review-tr037:
	bash ./scripts/review-tr037.sh

.PHONY: test-tr022-index-rebuild-verification
test-tr022-index-rebuild-verification:
	bash ./scripts/test-tr022-index-rebuild-verification.sh

.PHONY: format-tr022-index-rebuild-verification
format-tr022-index-rebuild-verification:
	bash ./scripts/format-tr022-index-rebuild-verification.sh

.PHONY: benchmark-tr022-index-rebuild-verification
benchmark-tr022-index-rebuild-verification:
	bash ./scripts/benchmark-tr022-index-rebuild-verification.sh

.PHONY: test-tr022-package
test-tr022-package:
	bash ./scripts/test-tr022-package.sh

.PHONY: race-tr022-index-rebuild-verification
race-tr022-index-rebuild-verification:
	bash ./scripts/race-tr022-index-rebuild-verification.sh

.PHONY: vet-tr022-index-rebuild-verification
vet-tr022-index-rebuild-verification:
	bash ./scripts/vet-tr022-index-rebuild-verification.sh

.PHONY: review-tr022
review-tr022:
	bash ./scripts/review-tr022.sh

.PHONY: inspect-mz035-context
.PHONY: test-mz035-arrangement-locality
test-mz035-arrangement-locality:
	bash ./scripts/test-mz035-arrangement-locality.sh

.PHONY: format-mz035-arrangement-locality
format-mz035-arrangement-locality:
	bash ./scripts/format-mz035-arrangement-locality.sh

.PHONY: benchmark-mz035-arrangement-locality
benchmark-mz035-arrangement-locality:
	bash ./scripts/benchmark-mz035-arrangement-locality.sh

test-mz035-package:
	bash ./scripts/test-mz035-package.sh

race-mz035-arrangement-locality:
	bash ./scripts/race-mz035-arrangement-locality.sh

vet-mz035-arrangement-locality:
	bash ./scripts/vet-mz035-arrangement-locality.sh

review-mz035:
	bash ./scripts/review-mz035.sh

stage-mz035:
	bash ./scripts/stage-mz035.sh

commit-mz035:
	bash ./scripts/commit-mz035.sh

push-mz035:
	bash ./scripts/push-mz035.sh

test-mz046-schema-migration-barrier:
	bash ./scripts/test-mz046-schema-migration-barrier.sh

format-mz046-schema-migration-barrier:
	bash ./scripts/format-mz046-schema-migration-barrier.sh

benchmark-mz046-schema-migration-barrier:
	bash ./scripts/benchmark-mz046-schema-migration-barrier.sh

test-mz046-package:
	bash ./scripts/test-mz046-package.sh

race-mz046-schema-migration-barrier:
	bash ./scripts/race-mz046-schema-migration-barrier.sh

vet-mz046-schema-migration-barrier:
	bash ./scripts/vet-mz046-schema-migration-barrier.sh

review-mz046:
	bash ./scripts/review-mz046.sh

stage-mz046:
	bash ./scripts/stage-mz046.sh

commit-mz046:
	bash ./scripts/commit-mz046.sh

push-mz046:
	bash ./scripts/push-mz046.sh

test-mz009-timestamp-domain-lease:
	bash ./scripts/test-mz009-timestamp-domain-lease.sh

format-mz009-timestamp-domain-lease:
	bash ./scripts/format-mz009-timestamp-domain-lease.sh

benchmark-mz009-timestamp-domain-lease:
	bash ./scripts/benchmark-mz009-timestamp-domain-lease.sh

test-mz009-package:
	bash ./scripts/test-mz009-package.sh

race-mz009-timestamp-domain-lease:
	bash ./scripts/race-mz009-timestamp-domain-lease.sh

vet-mz009-timestamp-domain-lease:
	bash ./scripts/vet-mz009-timestamp-domain-lease.sh

review-mz009:
	bash ./scripts/review-mz009.sh

stage-mz009:
	bash ./scripts/stage-mz009.sh

commit-mz009:
	bash ./scripts/commit-mz009.sh

push-mz009:
	bash ./scripts/push-mz009.sh






.PHONY: stage-tr022-index-rebuild-verification
stage-tr022-index-rebuild-verification:
	bash ./scripts/stage-tr022-index-rebuild-verification.sh

.PHONY: commit-tr022-index-rebuild-verification
commit-tr022-index-rebuild-verification:
	bash ./scripts/commit-tr022-index-rebuild-verification.sh

.PHONY: push-tr022-index-rebuild-verification
push-tr022-index-rebuild-verification:
	bash ./scripts/push-tr022-index-rebuild-verification.sh







.PHONY: stage-tr037-deadlock-detection
stage-tr037-deadlock-detection:
	bash ./scripts/stage-tr037-deadlock-detection.sh

.PHONY: commit-tr037-deadlock-detection
commit-tr037-deadlock-detection:
	bash ./scripts/commit-tr037-deadlock-detection.sh

.PHONY: push-tr037-deadlock-detection
push-tr037-deadlock-detection:
	bash ./scripts/push-tr037-deadlock-detection.sh





.PHONY: stage-tt049-row-locks
stage-tt049-row-locks:
	bash ./scripts/stage-tt049-row-locks.sh

.PHONY: commit-tt049-row-locks
commit-tt049-row-locks:
	bash ./scripts/commit-tt049-row-locks.sh

.PHONY: push-tt049-row-locks
push-tt049-row-locks:
	bash ./scripts/push-tt049-row-locks.sh

.PHONY: format-mz024-arrangement-selection
format-mz024-arrangement-selection:
	bash ./scripts/format-mz024-arrangement-selection.sh

.PHONY: benchmark-mz024-arrangement-selection
benchmark-mz024-arrangement-selection:
	bash ./scripts/benchmark-mz024-arrangement-selection.sh

.PHONY: test-mz024-package
test-mz024-package:
	bash ./scripts/test-mz024-package.sh

.PHONY: race-mz024-arrangement-selection
race-mz024-arrangement-selection:
	bash ./scripts/race-mz024-arrangement-selection.sh

.PHONY: vet-mz024-arrangement-selection
vet-mz024-arrangement-selection:
	bash ./scripts/vet-mz024-arrangement-selection.sh

.PHONY: review-mz024
review-mz024:
	bash ./scripts/review-mz024.sh

.PHONY: stage-mz024-arrangement-selection
stage-mz024-arrangement-selection:
	bash ./scripts/stage-mz024-arrangement-selection.sh

.PHONY: commit-mz024-arrangement-selection
commit-mz024-arrangement-selection:
	bash ./scripts/commit-mz024-arrangement-selection.sh

.PHONY: push-mz024-arrangement-selection
push-mz024-arrangement-selection:
	bash ./scripts/push-mz024-arrangement-selection.sh
.PHONY: test-mz047-timeline-recovery
test-mz047-timeline-recovery:
	bash ./scripts/test-mz047-timeline-recovery.sh
.PHONY: format-mz047-timeline-recovery
format-mz047-timeline-recovery:
	bash ./scripts/format-mz047-timeline-recovery.sh

.PHONY: benchmark-mz047-timeline-recovery
benchmark-mz047-timeline-recovery:
	bash ./scripts/benchmark-mz047-timeline-recovery.sh

.PHONY: test-mz047-package
test-mz047-package:
	bash ./scripts/test-mz047-package.sh

.PHONY: race-mz047-timeline-recovery
race-mz047-timeline-recovery:
	bash ./scripts/race-mz047-timeline-recovery.sh

.PHONY: vet-mz047-timeline-recovery
vet-mz047-timeline-recovery:
	bash ./scripts/vet-mz047-timeline-recovery.sh
.PHONY: review-mz047
review-mz047:
	bash ./scripts/review-mz047.sh

.PHONY: stage-mz047
stage-mz047:
	bash ./scripts/stage-mz047.sh

.PHONY: commit-mz047
commit-mz047:
	bash ./scripts/commit-mz047.sh

.PHONY: push-mz047
push-mz047:
	bash ./scripts/push-mz047.sh
.PHONY: test-mz048-space-catalog-manifest
test-mz048-space-catalog-manifest:
	bash ./scripts/test-mz048-space-catalog-manifest.sh
.PHONY: format-mz048-space-catalog-manifest
format-mz048-space-catalog-manifest:
	bash ./scripts/format-mz048-space-catalog-manifest.sh
.PHONY: benchmark-mz048-space-catalog-manifest
benchmark-mz048-space-catalog-manifest:
	bash ./scripts/benchmark-mz048-space-catalog-manifest.sh

.PHONY: test-mz048-package
test-mz048-package:
	bash ./scripts/test-mz048-package.sh

.PHONY: race-mz048-space-catalog-manifest
race-mz048-space-catalog-manifest:
	bash ./scripts/race-mz048-space-catalog-manifest.sh

.PHONY: vet-mz048-space-catalog-manifest
vet-mz048-space-catalog-manifest:
	bash ./scripts/vet-mz048-space-catalog-manifest.sh
.PHONY: review-mz048
review-mz048:
	bash ./scripts/review-mz048.sh

.PHONY: stage-mz048
stage-mz048:
	bash ./scripts/stage-mz048.sh

.PHONY: commit-mz048
commit-mz048:
	bash ./scripts/commit-mz048.sh

.PHONY: push-mz048
push-mz048:
	bash ./scripts/push-mz048.sh
.PHONY: test-mz010-snapshot-cutover
test-mz010-snapshot-cutover:
	bash ./scripts/test-mz010-snapshot-cutover.sh
.PHONY: format-mz010-snapshot-cutover
format-mz010-snapshot-cutover:
	bash ./scripts/format-mz010-snapshot-cutover.sh
.PHONY: benchmark-mz010-snapshot-cutover
benchmark-mz010-snapshot-cutover:
	bash ./scripts/benchmark-mz010-snapshot-cutover.sh

.PHONY: test-mz010-package
test-mz010-package:
	bash ./scripts/test-mz010-package.sh

.PHONY: race-mz010-snapshot-cutover
race-mz010-snapshot-cutover:
	bash ./scripts/race-mz010-snapshot-cutover.sh

.PHONY: vet-mz010-snapshot-cutover
vet-mz010-snapshot-cutover:
	bash ./scripts/vet-mz010-snapshot-cutover.sh

.PHONY: review-mz010-snapshot-cutover stage-mz010-snapshot-cutover commit-mz010-snapshot-cutover push-mz010-snapshot-cutover
review-mz010-snapshot-cutover:
	bash ./scripts/review-mz010-snapshot-cutover.sh

stage-mz010-snapshot-cutover:
	bash ./scripts/stage-mz010-snapshot-cutover.sh

commit-mz010-snapshot-cutover:
	bash ./scripts/commit-mz010-snapshot-cutover.sh

push-mz010-snapshot-cutover:
	bash ./scripts/push-mz010-snapshot-cutover.sh
.PHONY: test-mz012-consumer-group-fence
test-mz012-consumer-group-fence:
	@bash ./scripts/test-mz012-consumer-group-fence.sh
.PHONY: benchmark-mz012-baseline
benchmark-mz012-baseline:
	@bash ./scripts/benchmark-mz012-baseline.sh
.PHONY: format-mz012-consumer-group-fence
format-mz012-consumer-group-fence:
	@bash ./scripts/format-mz012-consumer-group-fence.sh
.PHONY: benchmark-mz012-consumer-group-fence
benchmark-mz012-consumer-group-fence:
	@bash ./scripts/benchmark-mz012-consumer-group-fence.sh
.PHONY: race-mz012-consumer-group-fence test-mz012-package vet-mz012-consumer-group-fence
race-mz012-consumer-group-fence:
	@bash ./scripts/race-mz012-consumer-group-fence.sh
test-mz012-package:
	@bash ./scripts/test-mz012-package.sh
vet-mz012-consumer-group-fence:
	@bash ./scripts/vet-mz012-consumer-group-fence.sh
.PHONY: verify-mz012-consumer-group-fence-docs
verify-mz012-consumer-group-fence-docs:
	@bash ./scripts/verify-mz012-docs.sh
.PHONY: test-mz012-all review-mz012-consumer-group-fence stage-mz012-consumer-group-fence commit-mz012-consumer-group-fence push-mz012-consumer-group-fence
test-mz012-all:
	@bash ./scripts/test-mz012-all.sh
review-mz012-consumer-group-fence:
	@bash ./scripts/review-mz012-consumer-group-fence.sh
stage-mz012-consumer-group-fence:
	@bash ./scripts/stage-mz012-consumer-group-fence.sh
commit-mz012-consumer-group-fence:
	@bash ./scripts/commit-mz012-consumer-group-fence.sh
push-mz012-consumer-group-fence:
	@bash ./scripts/push-mz012-consumer-group-fence.sh
.PHONY: test-tr003-replica-promotion-barrier
test-tr003-replica-promotion-barrier:
	@bash ./scripts/test-tr003-replica-promotion-barrier.sh
.PHONY: benchmark-tr003-baseline
benchmark-tr003-baseline:
	@bash ./scripts/benchmark-tr003-baseline.sh
.PHONY: format-tr003-replica-promotion-barrier
format-tr003-replica-promotion-barrier:
	@bash ./scripts/format-tr003-replica-promotion-barrier.sh
.PHONY: benchmark-tr003-replica-promotion-barrier
benchmark-tr003-replica-promotion-barrier:
	@bash ./scripts/benchmark-tr003-replica-promotion-barrier.sh
.PHONY: verify-tr003-replica-promotion-barrier-docs
verify-tr003-replica-promotion-barrier-docs:
	@bash ./scripts/verify-tr003-docs.sh
.PHONY: test-tr003-package race-tr003-replica-promotion-barrier vet-tr003-replica-promotion-barrier
test-tr003-package:
	@bash ./scripts/test-tr003-package.sh
race-tr003-replica-promotion-barrier:
	@bash ./scripts/race-tr003-replica-promotion-barrier.sh
vet-tr003-replica-promotion-barrier:
	@bash ./scripts/vet-tr003-replica-promotion-barrier.sh

.PHONY: review-tr003-replica-promotion-barrier stage-tr003-replica-promotion-barrier commit-tr003-replica-promotion-barrier push-tr003-replica-promotion-barrier
review-tr003-replica-promotion-barrier:
	@bash ./scripts/review-tr003-replica-promotion-barrier.sh
stage-tr003-replica-promotion-barrier:
	@bash ./scripts/stage-tr003-replica-promotion-barrier.sh
commit-tr003-replica-promotion-barrier:
	@bash ./scripts/commit-tr003-replica-promotion-barrier.sh
push-tr003-replica-promotion-barrier:
	@bash ./scripts/push-tr003-replica-promotion-barrier.sh
test-tr020-versioned-tuple:
	sh ./scripts/test-tr020-versioned-tuple.sh

benchmark-tr020-baseline:
	sh ./scripts/benchmark-tr020-baseline.sh

format-tr020-versioned-tuple:
	sh ./scripts/format-tr020-versioned-tuple.sh

benchmark-tr020-versioned-tuple:
	sh ./scripts/benchmark-tr020-versioned-tuple.sh

test-tr020-package:
	sh ./scripts/test-tr020-package.sh

race-tr020-versioned-tuple:
	sh ./scripts/race-tr020-versioned-tuple.sh

vet-tr020-versioned-tuple:
	sh ./scripts/vet-tr020-versioned-tuple.sh

verify-tr020-versioned-tuple-docs:
	sh ./scripts/verify-tr020-versioned-tuple-docs.sh

review-tr020-versioned-tuple:
	sh ./scripts/review-tr020-versioned-tuple.sh

stage-tr020-versioned-tuple:
	sh ./scripts/stage-tr020-versioned-tuple.sh

commit-tr020-versioned-tuple:
	sh ./scripts/commit-tr020-versioned-tuple.sh

push-tr020-versioned-tuple:
	sh ./scripts/push-tr020-versioned-tuple.sh

test-tr049-queue-partition-ownership:
	sh ./scripts/test-tr049-queue-partition-ownership.sh

benchmark-tr049-baseline:
	sh ./scripts/benchmark-tr049-baseline.sh

format-tr049-queue-partition-ownership:
	sh ./scripts/format-tr049-queue-partition-ownership.sh

benchmark-tr049-queue-partition-ownership:
	sh ./scripts/benchmark-tr049-queue-partition-ownership.sh

test-tr049-package:
	sh ./scripts/test-tr049-package.sh

race-tr049-queue-partition-ownership:
	sh ./scripts/race-tr049-queue-partition-ownership.sh

vet-tr049-queue-partition-ownership:
	sh ./scripts/vet-tr049-queue-partition-ownership.sh

verify-tr049-queue-partition-ownership-docs:
	sh ./scripts/verify-tr049-queue-partition-ownership-docs.sh

review-tr049-queue-partition-ownership:
	sh ./scripts/review-tr049-queue-partition-ownership.sh

stage-tr049-queue-partition-ownership:
	sh ./scripts/stage-tr049-queue-partition-ownership.sh

commit-tr049-queue-partition-ownership:
	sh ./scripts/commit-tr049-queue-partition-ownership.sh

push-tr049-queue-partition-ownership:
	sh ./scripts/push-tr049-queue-partition-ownership.sh

test-tr046-schema-discovery:
	bash ./scripts/test-tr046-schema-discovery.sh

benchmark-tr046-baseline:
	bash ./scripts/benchmark-tr046-baseline.sh

benchmark-tr046-schema-discovery:
	bash ./scripts/benchmark-tr046-schema-discovery.sh

format-tr046-schema-discovery:
	bash ./scripts/format-tr046-schema-discovery.sh

test-tr046-package:
	bash ./scripts/test-tr046-package.sh

race-tr046-schema-discovery:
	bash ./scripts/race-tr046-schema-discovery.sh

vet-tr046-schema-discovery:
	bash ./scripts/vet-tr046-schema-discovery.sh

verify-tr046-schema-discovery-docs:
	bash ./scripts/verify-tr046-schema-discovery-docs.sh

review-tr046-schema-discovery:
	bash ./scripts/review-tr046-schema-discovery.sh

stage-tr046-schema-discovery:
	bash ./scripts/stage-tr046-schema-discovery.sh

commit-tr046-schema-discovery:
	bash ./scripts/commit-tr046-schema-discovery.sh

push-tr046-schema-discovery:
	bash ./scripts/push-tr046-schema-discovery.sh


test-ch020-parallel-replica-read:
	bash ./scripts/test-ch020-parallel-replica-read.sh

benchmark-ch020-baseline:
	bash ./scripts/benchmark-ch020-baseline.sh

benchmark-ch020-parallel-replica-read:
	bash ./scripts/benchmark-ch020-parallel-replica-read.sh

format-ch020-parallel-replica-read:
	bash ./scripts/format-ch020-parallel-replica-read.sh

test-ch020-package:
	bash ./scripts/test-ch020-package.sh

race-ch020-parallel-replica-read:
	bash ./scripts/race-ch020-parallel-replica-read.sh

vet-ch020-parallel-replica-read:
	bash ./scripts/vet-ch020-parallel-replica-read.sh

verify-ch020-parallel-replica-read-docs:
	bash ./scripts/verify-ch020-parallel-replica-read-docs.sh

review-ch020-parallel-replica-read:
	bash ./scripts/review-ch020-parallel-replica-read.sh

stage-ch020-parallel-replica-read:
	bash ./scripts/stage-ch020-parallel-replica-read.sh

commit-ch020-parallel-replica-read:
	bash ./scripts/commit-ch020-parallel-replica-read.sh

push-ch020-parallel-replica-read:
	bash ./scripts/push-ch020-parallel-replica-read.sh

test-ch043-asof-join:
	bash ./scripts/test-ch043-asof-join.sh
benchmark-ch043-baseline:
	bash ./scripts/benchmark-ch043-baseline.sh

benchmark-ch043-asof-join:
	bash ./scripts/benchmark-ch043-asof-join.sh
format-ch043-asof-join:
	bash ./scripts/format-ch043-asof-join.sh

test-ch043-package:
	bash ./scripts/test-ch043-package.sh

race-ch043-asof-join:
	bash ./scripts/race-ch043-asof-join.sh

vet-ch043-asof-join:
	bash ./scripts/vet-ch043-asof-join.sh

verify-ch043-asof-join-docs:
	bash ./scripts/verify-ch043-asof-join-docs.sh

review-ch043-asof-join:
	bash ./scripts/review-ch043-asof-join.sh

stage-ch043-asof-join:
	bash ./scripts/stage-ch043-asof-join.sh

commit-ch043-asof-join:
	bash ./scripts/commit-ch043-asof-join.sh

push-ch043-asof-join:
	bash ./scripts/push-ch043-asof-join.sh
test-ch044-interval-join:
	sh ./scripts/test-ch044-interval-join.sh

benchmark-ch044-interval-join:
	sh ./scripts/benchmark-ch044-interval-join.sh

race-ch044-interval-join:
	sh ./scripts/race-ch044-interval-join.sh

vet-ch044-interval-join:
	sh ./scripts/vet-ch044-interval-join.sh

verify-ch044-interval-join-docs:
	sh ./scripts/verify-ch044-interval-join-docs.sh

review-ch044-interval-join:
	sh ./scripts/review-ch044-interval-join.sh

stage-ch044-interval-join:
	sh ./scripts/stage-ch044-interval-join.sh

commit-ch044-interval-join:
	sh ./scripts/commit-ch044-interval-join.sh

push-ch044-interval-join:
	sh ./scripts/push-ch044-interval-join.sh

test-ch047-remote-table-function:
	sh ./scripts/test-ch047-remote-table-function.sh

format-ch047-remote-table-function:
	sh ./scripts/format-ch047-remote-table-function.sh

benchmark-ch047-remote-table-function:
	sh ./scripts/benchmark-ch047-remote-table-function.sh

race-ch047-remote-table-function:
	sh ./scripts/race-ch047-remote-table-function.sh

vet-ch047-remote-table-function:
	sh ./scripts/vet-ch047-remote-table-function.sh

verify-ch047-remote-table-function-docs:
	sh ./scripts/verify-ch047-remote-table-function-docs.sh

review-ch047-remote-table-function:
	sh ./scripts/review-ch047-remote-table-function.sh

stage-ch047-remote-table-function:
	sh ./scripts/stage-ch047-remote-table-function.sh

commit-ch047-remote-table-function:
	sh ./scripts/commit-ch047-remote-table-function.sh

push-ch047-remote-table-function:
	sh ./scripts/push-ch047-remote-table-function.sh







format-ch044-interval-join:
	sh ./scripts/format-ch044-interval-join.sh
format-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh format

verify-tr027-spatial-index-docs:
	bash ./scripts/test-tr027-spatial-index.sh verify-docs

review-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh review

stage-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh stage

commit-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh commit

push-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh push

test-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh test

benchmark-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh benchmark

race-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh race

vet-tr027-spatial-index:
	bash ./scripts/test-tr027-spatial-index.sh vet
format-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh format

test-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh test

benchmark-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh benchmark

race-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh race

vet-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh vet

test-ch046-kafka-table-source-package:
	bash ./scripts/test-ch046-kafka-table-source.sh package

verify-ch046-kafka-table-source-docs:
	bash ./scripts/verify-ch046-kafka-table-source-docs.sh

audit-next-ideas:
	bash ./scripts/audit-next-ideas.sh

format-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh format

test-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh test

benchmark-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh benchmark

race-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh race

vet-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh vet

test-mz019-kafka-source-lifecycle-package:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh package

verify-mz019-kafka-source-lifecycle-docs:
	bash ./scripts/verify-mz019-kafka-source-lifecycle-docs.sh

stage-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh stage

commit-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh commit

push-mz019-kafka-source-lifecycle:
	bash ./scripts/test-mz019-kafka-source-lifecycle.sh push

format-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh format

test-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh test

benchmark-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh benchmark

race-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh race

vet-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh vet

test-mz016-kafka-source-checkpoint-package:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh package

verify-mz016-kafka-source-checkpoint-docs:
	bash ./scripts/verify-mz016-kafka-source-checkpoint-docs.sh

stage-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh stage

commit-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh commit

push-mz016-kafka-source-checkpoint:
	bash ./scripts/test-mz016-kafka-source-checkpoint.sh push

format-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh format

test-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh test

benchmark-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh benchmark

race-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh race

vet-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh vet

test-mz013-debezium-kafka-package:
	bash ./scripts/test-mz013-debezium-kafka.sh package

verify-mz013-debezium-kafka-docs:
	bash ./scripts/verify-mz013-debezium-kafka-docs.sh

stage-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh stage

commit-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh commit

push-mz013-debezium-kafka:
	bash ./scripts/test-mz013-debezium-kafka.sh push

format-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh format

test-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh test

benchmark-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh benchmark

race-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh race

vet-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh vet

test-mz014-avro-schema-registry-package:
	bash ./scripts/test-mz014-avro-schema-registry.sh package

verify-mz014-avro-schema-registry-docs:
	bash ./scripts/verify-mz014-avro-schema-registry-docs.sh

stage-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh stage

commit-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh commit

push-mz014-avro-schema-registry:
	bash ./scripts/test-mz014-avro-schema-registry.sh push

format-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh format

test-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh test

benchmark-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh benchmark

race-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh race

vet-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh vet

test-mz015-protobuf-schema-registry-package:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh package

verify-mz015-protobuf-schema-registry-docs:
	bash ./scripts/verify-mz015-protobuf-schema-registry-docs.sh

stage-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh stage

commit-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh commit

push-mz015-protobuf-schema-registry:
	bash ./scripts/test-mz015-protobuf-schema-registry.sh push

stage-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh stage

commit-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh commit

push-ch046-kafka-table-source:
	bash ./scripts/test-ch046-kafka-table-source.sh push
.PHONY: test-mz020-two-phase-sink
test-mz020-two-phase-sink:
	@bash ./scripts/test-mz020-two-phase-sink.sh
.PHONY: format-mz020-two-phase-sink
format-mz020-two-phase-sink:
	@bash ./scripts/format-mz020-two-phase-sink.sh
.PHONY: benchmark-mz020-two-phase-sink
benchmark-mz020-two-phase-sink:
	@bash ./scripts/benchmark-mz020-two-phase-sink.sh
.PHONY: verify-mz020-two-phase-sink-docs
verify-mz020-two-phase-sink-docs:
	@bash ./scripts/verify-mz020-two-phase-sink-docs.sh
.PHONY: race-mz020-two-phase-sink
race-mz020-two-phase-sink:
	@bash ./scripts/race-mz020-two-phase-sink.sh

.PHONY: vet-mz020-two-phase-sink
vet-mz020-two-phase-sink:
	@bash ./scripts/vet-mz020-two-phase-sink.sh

.PHONY: test-mz020-two-phase-sink-package
test-mz020-two-phase-sink-package:
	@bash ./scripts/test-mz020-two-phase-sink-package.sh

.PHONY: stage-mz020-two-phase-sink
stage-mz020-two-phase-sink:
	@bash ./scripts/stage-mz020-two-phase-sink.sh

.PHONY: commit-mz020-two-phase-sink
commit-mz020-two-phase-sink:
	@bash ./scripts/commit-mz020-two-phase-sink.sh

.PHONY: push-mz020-two-phase-sink
push-mz020-two-phase-sink:
	@bash ./scripts/push-mz020-two-phase-sink.sh
.PHONY: test-mz021-sink-idempotency
test-mz021-sink-idempotency:
	@bash ./scripts/test-mz021-sink-idempotency.sh
.PHONY: format-mz021-sink-idempotency
format-mz021-sink-idempotency:
	@bash ./scripts/format-mz021-sink-idempotency.sh

.PHONY: benchmark-mz021-sink-idempotency
benchmark-mz021-sink-idempotency:
	@bash ./scripts/benchmark-mz021-sink-idempotency.sh
.PHONY: verify-mz021-sink-idempotency-docs
verify-mz021-sink-idempotency-docs:
	@bash ./scripts/verify-mz021-sink-idempotency-docs.sh
.PHONY: test-mz021-sink-idempotency-package
test-mz021-sink-idempotency-package:
	@bash ./scripts/test-mz021-sink-idempotency-package.sh

.PHONY: race-mz021-sink-idempotency
race-mz021-sink-idempotency:
	@bash ./scripts/race-mz021-sink-idempotency.sh

.PHONY: vet-mz021-sink-idempotency
vet-mz021-sink-idempotency:
	@bash ./scripts/vet-mz021-sink-idempotency.sh

.PHONY: stage-mz021-sink-idempotency
stage-mz021-sink-idempotency:
	@bash ./scripts/stage-mz021-sink-idempotency.sh

.PHONY: commit-mz021-sink-idempotency
commit-mz021-sink-idempotency:
	@bash ./scripts/commit-mz021-sink-idempotency.sh

.PHONY: push-mz021-sink-idempotency
push-mz021-sink-idempotency:
	@bash ./scripts/push-mz021-sink-idempotency.sh
.PHONY: test-mz028-temporal-arrangement
test-mz028-temporal-arrangement:
	@bash ./scripts/test-mz028-temporal-arrangement.sh
.PHONY: benchmark-mz028-temporal-arrangement
benchmark-mz028-temporal-arrangement:
	@bash ./scripts/benchmark-mz028-temporal-arrangement.sh

.PHONY: test-mz028-temporal-arrangement-package
test-mz028-temporal-arrangement-package:
	@bash ./scripts/test-mz028-temporal-arrangement-package.sh

.PHONY: race-mz028-temporal-arrangement
race-mz028-temporal-arrangement:
	@bash ./scripts/race-mz028-temporal-arrangement.sh

.PHONY: vet-mz028-temporal-arrangement
vet-mz028-temporal-arrangement:
	@bash ./scripts/vet-mz028-temporal-arrangement.sh

.PHONY: verify-mz028-temporal-arrangement-docs
verify-mz028-temporal-arrangement-docs:
	@bash ./scripts/verify-mz028-temporal-arrangement-docs.sh

.PHONY: stage-mz028-temporal-arrangement
stage-mz028-temporal-arrangement:
	@bash ./scripts/stage-mz028-temporal-arrangement.sh

.PHONY: commit-mz028-temporal-arrangement
commit-mz028-temporal-arrangement:
	@bash ./scripts/commit-mz028-temporal-arrangement.sh

.PHONY: push-mz028-temporal-arrangement
push-mz028-temporal-arrangement:
	@bash ./scripts/push-mz028-temporal-arrangement.sh
.PHONY: format-mz028-temporal-arrangement
format-mz028-temporal-arrangement:
	@bash ./scripts/format-mz028-temporal-arrangement.sh
.PHONY: test-mz005-sealed-run
test-mz005-sealed-run:
	@bash ./scripts/test-mz005-sealed-run.sh

.PHONY: format-mz005-sealed-run
format-mz005-sealed-run:
	@bash ./scripts/format-mz005-sealed-run.sh

.PHONY: benchmark-mz005-sealed-run
benchmark-mz005-sealed-run:
	@bash ./scripts/benchmark-mz005-sealed-run.sh

.PHONY: verify-mz005-sealed-run-docs
verify-mz005-sealed-run-docs:
	@bash ./scripts/verify-mz005-sealed-run-docs.sh

.PHONY: test-mz005-sealed-run-package
test-mz005-sealed-run-package:
	@bash ./scripts/test-mz005-sealed-run-package.sh

.PHONY: race-mz005-sealed-run
race-mz005-sealed-run:
	@bash ./scripts/race-mz005-sealed-run.sh

.PHONY: vet-mz005-sealed-run
vet-mz005-sealed-run:
	@bash ./scripts/vet-mz005-sealed-run.sh

.PHONY: stage-mz005-sealed-run
stage-mz005-sealed-run:
	@bash ./scripts/stage-mz005-sealed-run.sh

.PHONY: commit-mz005-sealed-run
commit-mz005-sealed-run:
	@bash ./scripts/commit-mz005-sealed-run.sh

.PHONY: push-mz005-sealed-run
push-mz005-sealed-run:
	@bash ./scripts/push-mz005-sealed-run.sh

.PHONY: test-ch045-global-broadcast
test-ch045-global-broadcast:
	@bash ./scripts/test-ch045-global-broadcast.sh

.PHONY: format-ch045-global-broadcast
format-ch045-global-broadcast:
	@bash ./scripts/format-ch045-global-broadcast.sh

.PHONY: format-ch045-global-broadcast-benchmark
format-ch045-global-broadcast-benchmark:
	@bash ./scripts/format-ch045-global-broadcast-benchmark.sh

.PHONY: benchmark-ch045-global-broadcast
benchmark-ch045-global-broadcast:
	@bash ./scripts/benchmark-ch045-global-broadcast.sh

.PHONY: verify-ch045-global-broadcast-docs
verify-ch045-global-broadcast-docs:
	@bash ./scripts/verify-ch045-global-broadcast-docs.sh

.PHONY: test-ch045-global-broadcast-package
test-ch045-global-broadcast-package:
	@bash ./scripts/test-ch045-global-broadcast-package.sh

.PHONY: race-ch045-global-broadcast
race-ch045-global-broadcast:
	@bash ./scripts/race-ch045-global-broadcast.sh

.PHONY: vet-ch045-global-broadcast
vet-ch045-global-broadcast:
	@bash ./scripts/vet-ch045-global-broadcast.sh

.PHONY: stage-ch045-global-broadcast
stage-ch045-global-broadcast:
	@bash ./scripts/stage-ch045-global-broadcast.sh

.PHONY: commit-ch045-global-broadcast
commit-ch045-global-broadcast:
	@bash ./scripts/commit-ch045-global-broadcast.sh

.PHONY: push-ch045-global-broadcast
push-ch045-global-broadcast:
	@bash ./scripts/push-ch045-global-broadcast.sh

.PHONY: test-mz036-dataflow-placement
test-mz036-dataflow-placement:
	@bash ./scripts/test-mz036-dataflow-placement.sh

.PHONY: format-mz036-dataflow-placement
format-mz036-dataflow-placement:
	@bash ./scripts/format-mz036-dataflow-placement.sh

.PHONY: format-mz036-dataflow-placement-benchmark
format-mz036-dataflow-placement-benchmark:
	@bash ./scripts/format-mz036-dataflow-placement-benchmark.sh

.PHONY: benchmark-mz036-dataflow-placement
benchmark-mz036-dataflow-placement:
	@bash ./scripts/benchmark-mz036-dataflow-placement.sh

.PHONY: verify-mz036-dataflow-placement-docs
verify-mz036-dataflow-placement-docs:
	@bash ./scripts/verify-mz036-dataflow-placement-docs.sh

.PHONY: test-mz036-dataflow-placement-package
test-mz036-dataflow-placement-package:
	@bash ./scripts/test-mz036-dataflow-placement-package.sh

.PHONY: race-mz036-dataflow-placement
race-mz036-dataflow-placement:
	@bash ./scripts/race-mz036-dataflow-placement.sh

.PHONY: vet-mz036-dataflow-placement
vet-mz036-dataflow-placement:
	@bash ./scripts/vet-mz036-dataflow-placement.sh

.PHONY: stage-mz036-dataflow-placement
stage-mz036-dataflow-placement:
	@bash ./scripts/stage-mz036-dataflow-placement.sh

.PHONY: commit-mz036-dataflow-placement
commit-mz036-dataflow-placement:
	@bash ./scripts/commit-mz036-dataflow-placement.sh

.PHONY: push-mz036-dataflow-placement
push-mz036-dataflow-placement:
	@bash ./scripts/push-mz036-dataflow-placement.sh

.PHONY: test-mz038-resizable-pipeline
test-mz038-resizable-pipeline:
	@bash ./scripts/test-mz038-resizable-pipeline.sh

.PHONY: format-mz038-resizable-pipeline
format-mz038-resizable-pipeline:
	@bash ./scripts/format-mz038-resizable-pipeline.sh

.PHONY: format-mz038-resizable-pipeline-benchmark
format-mz038-resizable-pipeline-benchmark:
	@bash ./scripts/format-mz038-resizable-pipeline-benchmark.sh

.PHONY: benchmark-mz038-resizable-pipeline
benchmark-mz038-resizable-pipeline:
	@bash ./scripts/benchmark-mz038-resizable-pipeline.sh

.PHONY: verify-mz038-resizable-pipeline-docs
verify-mz038-resizable-pipeline-docs:
	@bash ./scripts/verify-mz038-resizable-pipeline-docs.sh

.PHONY: test-mz038-resizable-pipeline-package
test-mz038-resizable-pipeline-package:
	@bash ./scripts/test-mz038-resizable-pipeline-package.sh

.PHONY: race-mz038-resizable-pipeline
race-mz038-resizable-pipeline:
	@bash ./scripts/race-mz038-resizable-pipeline.sh

.PHONY: vet-mz038-resizable-pipeline
vet-mz038-resizable-pipeline:
	@bash ./scripts/vet-mz038-resizable-pipeline.sh

.PHONY: stage-mz038-resizable-pipeline
stage-mz038-resizable-pipeline:
	@bash ./scripts/stage-mz038-resizable-pipeline.sh

.PHONY: commit-mz038-resizable-pipeline
commit-mz038-resizable-pipeline:
	@bash ./scripts/commit-mz038-resizable-pipeline.sh

.PHONY: push-mz038-resizable-pipeline
push-mz038-resizable-pipeline:
	@bash ./scripts/push-mz038-resizable-pipeline.sh

.PHONY: test-tr028-keyset-token
test-tr028-keyset-token:
	bash ./scripts/test-tr028-keyset-token.sh

.PHONY: format-tr028-keyset-token
format-tr028-keyset-token:
	bash ./scripts/format-tr028-keyset-token.sh

.PHONY: benchmark-tr028-keyset-token
benchmark-tr028-keyset-token:
	bash ./scripts/benchmark-tr028-keyset-token.sh

.PHONY: test-tr028-keyset-package
test-tr028-keyset-package:
	bash ./scripts/test-tr028-keyset-package.sh

.PHONY: race-tr028-keyset-token
race-tr028-keyset-token:
	bash ./scripts/race-tr028-keyset-token.sh

.PHONY: vet-tr028-keyset-token
vet-tr028-keyset-token:
	bash ./scripts/vet-tr028-keyset-token.sh

.PHONY: verify-tr028-docs
verify-tr028-docs:
	bash ./scripts/verify-tr028-docs.sh

.PHONY: status-tr028-keyset-token
status-tr028-keyset-token:
	bash ./scripts/status-tr028-keyset-token.sh

.PHONY: stage-tr028-keyset-token
stage-tr028-keyset-token:
	bash ./scripts/stage-tr028-keyset-token.sh

.PHONY: commit-tr028-keyset-token
commit-tr028-keyset-token:
	bash ./scripts/commit-tr028-keyset-token.sh

.PHONY: push-tr028-keyset-token
push-tr028-keyset-token:
	bash ./scripts/push-tr028-keyset-token.sh
.PHONY: test-tr045-peer
test-tr045-peer:
	bash ./scripts/test-tr045-peer.sh

.PHONY: format-tr045-peer
format-tr045-peer:
	bash ./scripts/format-tr045-peer.sh

.PHONY: benchmark-tr045-peer
benchmark-tr045-peer:
	bash ./scripts/benchmark-tr045-peer.sh

.PHONY: test-tr045-package
test-tr045-package:
	bash ./scripts/test-tr045-package.sh

.PHONY: race-tr045-peer
race-tr045-peer:
	bash ./scripts/race-tr045-peer.sh

.PHONY: vet-tr045-peer
vet-tr045-peer:
	bash ./scripts/vet-tr045-peer.sh

.PHONY: verify-tr045-docs
verify-tr045-docs:
	bash ./scripts/verify-tr045-docs.sh

.PHONY: stage-tr045-peer
stage-tr045-peer:
	bash ./scripts/stage-tr045-peer.sh

.PHONY: commit-tr045-peer
commit-tr045-peer:
	bash ./scripts/commit-tr045-peer.sh

.PHONY: push-tr045-peer
push-tr045-peer:
	bash ./scripts/push-tr045-peer.sh

verify-t042-rejection:
	bash ./scripts/verify-t042-rejection.sh

stage-t042-evaluation:
	bash ./scripts/stage-t042-evaluation.sh

commit-t042-evaluation:
	bash ./scripts/commit-t042-evaluation.sh

push-t042-evaluation:
	bash ./scripts/push-t042-evaluation.sh

test-m032-distributed-frontier:
	bash ./scripts/test-m032-distributed-frontier.sh

test-m032-sql-package:
	bash ./scripts/test-m032-sql-package.sh

benchmark-m032-distributed-frontier:
	bash ./scripts/benchmark-m032-distributed-frontier.sh

format-m032-distributed-frontier:
	bash ./scripts/format-m032-distributed-frontier.sh

race-m032-distributed-frontier:
	bash ./scripts/race-m032-distributed-frontier.sh

vet-m032-distributed-frontier:
	bash ./scripts/vet-m032-distributed-frontier.sh

verify-m032-distributed-frontier:
	bash ./scripts/verify-m032-distributed-frontier.sh

stage-m032-distributed-frontier:
	bash ./scripts/stage-m032-distributed-frontier.sh

commit-m032-distributed-frontier:
	bash ./scripts/commit-m032-distributed-frontier.sh

push-m032-distributed-frontier:
	bash ./scripts/push-m032-distributed-frontier.sh

benchmark-tr021-secondary-index-baseline:
	bash ./scripts/benchmark-tr021-secondary-index-baseline.sh

test-tr021-online-secondary-index:
	bash ./scripts/test-tr021-online-secondary-index.sh

benchmark-tr021-online-secondary-index:
	bash ./scripts/benchmark-tr021-online-secondary-index.sh

format-tr021-online-secondary-index:
	bash ./scripts/format-tr021-online-secondary-index.sh

race-tr021-online-secondary-index:
	bash ./scripts/race-tr021-online-secondary-index.sh

test-tr021-sql-package:
	bash ./scripts/test-tr021-sql-package.sh

vet-tr021-online-secondary-index:
	bash ./scripts/vet-tr021-online-secondary-index.sh

verify-tr021-online-secondary-index:
	bash ./scripts/verify-tr021-online-secondary-index.sh

stage-tr021-online-secondary-index:
	bash ./scripts/stage-tr021-online-secondary-index.sh

commit-tr021-online-secondary-index:
	bash ./scripts/commit-tr021-online-secondary-index.sh

push-tr021-online-secondary-index:
	bash ./scripts/push-tr021-online-secondary-index.sh
.PHONY: test-tr024-covering-index benchmark-tr024-covering-index-baseline format-tr024-covering-index benchmark-tr024-covering-index race-tr024-covering-index test-tr024-sql-package vet-tr024-covering-index verify-tr024-covering-index stage-tr024-covering-index commit-tr024-covering-index push-tr024-covering-index
test-tr024-covering-index:
	bash ./scripts/test-tr024-covering-index.sh
benchmark-tr024-covering-index-baseline:
	bash ./scripts/benchmark-tr024-covering-index-baseline.sh
format-tr024-covering-index:
	bash ./scripts/format-tr024-covering-index.sh
benchmark-tr024-covering-index:
	bash ./scripts/benchmark-tr024-covering-index.sh
race-tr024-covering-index:
	bash ./scripts/race-tr024-covering-index.sh
test-tr024-sql-package:
	bash ./scripts/test-tr024-sql-package.sh
vet-tr024-covering-index:
	bash ./scripts/vet-tr024-covering-index.sh
verify-tr024-covering-index:
	bash ./scripts/verify-tr024-covering-index.sh
stage-tr024-covering-index:
	bash ./scripts/stage-tr024-covering-index.sh
commit-tr024-covering-index:
	bash ./scripts/commit-tr024-covering-index.sh
push-tr024-covering-index:
	bash ./scripts/push-tr024-covering-index.sh
 .PHONY: audit-inspiration-gaps
 audit-inspiration-gaps:
	bash ./scripts/audit-inspiration-gaps.sh

 .PHONY: audit-inspiration-rows
 audit-inspiration-rows:
	bash ./scripts/audit-inspiration-gaps.sh rows

 .PHONY: audit-materialize-ideas
 audit-materialize-ideas:
	bash ./scripts/audit-inspiration-gaps.sh materialize

 .PHONY: audit-tarantool-ideas
 audit-tarantool-ideas:
	bash ./scripts/audit-inspiration-gaps.sh tarantool

 .PHONY: audit-explain-path
 audit-explain-path:
	bash ./scripts/audit-inspiration-gaps.sh explain

 .PHONY: audit-explain-doc
 audit-explain-doc:
	bash ./scripts/audit-inspiration-gaps.sh explain-doc

 .PHONY: audit-explain-core
 audit-explain-core:
	bash ./scripts/audit-inspiration-gaps.sh explain-core

 .PHONY: audit-explain-type
 audit-explain-type:
	bash ./scripts/audit-inspiration-gaps.sh explain-type

 .PHONY: audit-explain-implementation
 audit-explain-implementation:
	bash ./scripts/audit-inspiration-gaps.sh explain-implementation

 .PHONY: audit-arrangement-cost
 audit-arrangement-cost:
	bash ./scripts/audit-inspiration-gaps.sh arrangement-cost

 .PHONY: audit-explain-parser
 audit-explain-parser:
	bash ./scripts/audit-inspiration-gaps.sh explain-parser

 .PHONY: audit-explain-symbols
 audit-explain-symbols:
	bash ./scripts/audit-inspiration-gaps.sh explain-symbols

 .PHONY: audit-explain-parser-core
 audit-explain-parser-core:
	bash ./scripts/audit-inspiration-gaps.sh explain-parser-core

 .PHONY: audit-explain-branch
 audit-explain-branch:
	bash ./scripts/audit-inspiration-gaps.sh explain-branch

 .PHONY: audit-explain-function
 audit-explain-function:
	bash ./scripts/audit-inspiration-gaps.sh explain-function

 .PHONY: audit-explain-merge
 audit-explain-merge:
	bash ./scripts/audit-inspiration-gaps.sh explain-merge

 .PHONY: audit-query-struct
 audit-query-struct:
	bash ./scripts/audit-inspiration-gaps.sh query-struct

 .PHONY: audit-benchmark-tail
 audit-benchmark-tail:
	bash ./scripts/audit-inspiration-gaps.sh benchmark-tail

 .PHONY: audit-adopted-mz044
 audit-adopted-mz044:
	bash ./scripts/audit-inspiration-gaps.sh adopted-mz044

 .PHONY: audit-adopted-head
 audit-adopted-head:
	bash ./scripts/audit-inspiration-gaps.sh adopted-head

 .PHONY: format-mz044-costed-explain test-mz044-costed-explain benchmark-mz044-costed-explain baseline-mz044-costed-explain race-mz044-costed-explain vet-mz044-costed-explain test-mz044-package race-mz044-package status-mz044-costed-explain stage-mz044-costed-explain commit-mz044-costed-explain push-mz044-costed-explain check-mz044-costed-explain docs-mz044-costed-explain
 format-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh format
 test-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh test
 benchmark-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh benchmark
 baseline-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh baseline
 race-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh race
 vet-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh vet
 test-mz044-package:
	bash ./scripts/run-mz044-costed-explain.sh package
 race-mz044-package:
	bash ./scripts/run-mz044-costed-explain.sh race-package
 status-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh status
 stage-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh stage
 commit-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh commit
 push-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh push
 check-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh check
 docs-mz044-costed-explain:
	bash ./scripts/run-mz044-costed-explain.sh docs
test-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh test

format-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh format

status-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh status

benchmark-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh benchmark

baseline-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh baseline

race-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh race

vet-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh vet

test-mz010-sql-subscription-package:

	@bash scripts/run-mz010-sql-subscription.sh package

stage-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh stage

commit-mz010-sql-subscription:

	@bash scripts/run-mz010-sql-subscription.sh commit

push-mz010-sql-subscription:
	@bash scripts/run-mz010-sql-subscription.sh push

.PHONY: format-tr007
format-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh format

.PHONY: test-tr007
test-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh test

.PHONY: baseline-tr007
baseline-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh baseline

.PHONY: benchmark-tr007
benchmark-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh benchmark

.PHONY: race-tr007
race-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh race

.PHONY: vet-tr007
vet-tr007:
	@bash scripts/run-tr007-adaptive-group-commit.sh vet

.PHONY: test-tr007-package
test-tr007-package:
	@bash scripts/run-tr007-adaptive-group-commit.sh package
status-tr007:
	bash ./scripts/run-tr007-adaptive-group-commit.sh status

stage-tr007:
	bash ./scripts/run-tr007-adaptive-group-commit.sh stage

commit-tr007:
	bash ./scripts/run-tr007-adaptive-group-commit.sh commit

push-tr007:
	bash ./scripts/run-tr007-adaptive-group-commit.sh push
format-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh format

test-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh test

baseline-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh baseline

benchmark-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh benchmark

race-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh race

vet-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh vet

test-m033-package:
	bash ./scripts/run-m033-timestamp-oracle.sh package

status-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh status

stage-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh stage

commit-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh commit

push-m033:
	bash ./scripts/run-m033-timestamp-oracle.sh push

format-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh format

test-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh test

test-tu37-applier-throttle-cache:
	bash ./scripts/run-tu37-applier-throttle.sh cache-test

baseline-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh baseline

benchmark-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh benchmark

race-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh race

race-tu37-applier-throttle-cache:
	bash ./scripts/run-tu37-applier-throttle.sh cache-race

vet-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh vet

vet-tu37-applier-throttle-cache:
	bash ./scripts/run-tu37-applier-throttle.sh cache-vet

test-tu37-applier-throttle-package:
	bash ./scripts/run-tu37-applier-throttle.sh package

test-tu37-applier-throttle-cache-package:
	bash ./scripts/run-tu37-applier-throttle.sh cache-package

stage-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh stage

commit-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh commit

push-tu37-applier-throttle:
	bash ./scripts/run-tu37-applier-throttle.sh push
.PHONY: format-tu36-backup-rotation test-tu36-backup-rotation baseline-tu36-backup-rotation benchmark-tu36-backup-rotation
.PHONY: race-tu36-backup-rotation vet-tu36-backup-rotation package-tu36-backup-rotation root-tu36-backup-rotation review-tu36-backup-rotation
.PHONY: stage-tu36-backup-rotation commit-tu36-backup-rotation push-tu36-backup-rotation status-tu36-backup-rotation
format-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh format
test-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh test
baseline-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh baseline
benchmark-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh benchmark
race-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh race
vet-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh vet
package-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh package
root-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh root
review-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh review
stage-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh stage
commit-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh commit
push-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh push
status-tu36-backup-rotation:
	bash ./scripts/run-tu36-backup-rotation.sh status
.PHONY: format-tr023-functional-index test-tr023-functional-index benchmark-tr023-functional-index race-tr023-functional-index vet-tr023-functional-index package-tr023-functional-index full-test-tr023-functional-index review-tr023-functional-index stage-tr023-functional-index commit-tr023-functional-index push-tr023-functional-index status-tr023-functional-index
format-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh format

test-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh test

benchmark-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh benchmark

race-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh race

vet-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh vet

package-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh package

full-test-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh full-test

review-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh review

stage-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh stage

commit-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh commit

push-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh push

status-tr023-functional-index:
	bash ./scripts/run-tr023-functional-index.sh status

.PHONY: format-tr030-index-stats test-tr030-index-stats benchmark-tr030-index-stats race-tr030-index-stats vet-tr030-index-stats package-tr030-index-stats review-tr030-index-stats stage-tr030-index-stats commit-tr030-index-stats push-tr030-index-stats status-tr030-index-stats
format-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh format

test-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh test

benchmark-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh benchmark

race-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh race

vet-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh vet

package-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh package

review-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh review

stage-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh stage

commit-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh commit

push-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh push



status-tr030-index-stats:
	bash ./scripts/run-tr030-index-stats.sh status
.PHONY: test-tr31-focused
test-tr31-focused:
	sh ./scripts/test-tr31-focused.sh
.PHONY: format-tr31
format-tr31:
	sh ./scripts/format-tr31.sh
.PHONY: benchmark-tr31
benchmark-tr31:
	sh ./scripts/benchmark-tr31.sh

.PHONY: test-tr034-savepoint race-tr034-savepoint vet-tr034-savepoint format-tr034-savepoint benchmark-tr034-savepoint
test-tr034-savepoint:
	bash scripts/test-tr034-savepoint.sh

race-tr034-savepoint:
	bash scripts/race-tr034-savepoint.sh

vet-tr034-savepoint:
	bash scripts/vet-tr034-savepoint.sh

format-tr034-savepoint:
	bash scripts/format-tr034-savepoint.sh

benchmark-tr034-savepoint:
	bash scripts/benchmark-tr034-savepoint.sh

.PHONY: test-c206
test-c206:
	sh scripts/test-c206.sh

.PHONY: benchmark-c206
benchmark-c206:
	sh scripts/benchmark-c206.sh

.PHONY: race-c206
race-c206:
	sh scripts/race-c206.sh

.PHONY: vet-c206
vet-c206:
	sh scripts/vet-c206.sh

.PHONY: format-c206
format-c206:
	sh scripts/format-c206.sh

.PHONY: commit-c206
commit-c206:
	sh scripts/commit-c206.sh

.PHONY: race-c207
race-c207:
	sh scripts/race-c207.sh

.PHONY: vet-c207
vet-c207:
	sh scripts/vet-c207.sh

.PHONY: commit-c207
commit-c207:
	sh scripts/commit-c207.sh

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

.PHONY: inspect-test-tmp
inspect-test-tmp:
	bash ./scripts/inspect-test-tmp.sh

.PHONY: cleanup-hatrie-tmp-audit-preview cleanup-hatrie-tmp-audit-apply
cleanup-hatrie-tmp-audit-preview:
	bash ./scripts/cleanup-hatrie-tmp.sh preview

cleanup-hatrie-tmp-audit-apply:
	bash ./scripts/cleanup-hatrie-tmp.sh apply

.PHONY: test-chu31 benchmark-chu31 format-chu31 test-chu31-package race-chu31 vet-chu31
test-chu31:
	bash ./scripts/test-chu31.sh

benchmark-chu31:
	bash ./scripts/benchmark-chu31.sh

format-chu31:
	bash ./scripts/format-chu31.sh

test-chu31-package:
	bash ./scripts/test-chu31-package.sh

race-chu31:
	bash ./scripts/race-chu31.sh

vet-chu31:
	bash ./scripts/vet-chu31.sh

.PHONY: test-chu32 benchmark-chu32 format-chu32 test-chu32-package race-chu32 vet-chu32
test-chu32:
	bash ./scripts/test-chu32.sh

benchmark-chu32:
	bash ./scripts/benchmark-chu32.sh

format-chu32:
	bash ./scripts/format-chu32.sh

test-chu32-package:
	bash ./scripts/test-chu32-package.sh

race-chu32:
	bash ./scripts/race-chu32.sh

vet-chu32:
	bash ./scripts/vet-chu32.sh

.PHONY: format-chu33
format-chu33:
	bash ./scripts/format-chu33.sh

.PHONY: test-chu33
test-chu33:
	bash ./scripts/test-chu33.sh

.PHONY: benchmark-chu33
benchmark-chu33:
	bash ./scripts/benchmark-chu33.sh

.PHONY: test-chu33-package
test-chu33-package:
	bash ./scripts/test-chu33-package.sh

.PHONY: race-chu33
race-chu33:
	bash ./scripts/race-chu33.sh

.PHONY: vet-chu33
vet-chu33:
	bash ./scripts/vet-chu33.sh

.PHONY: verify-chu33
verify-chu33:
	bash ./scripts/verify-chu33.sh

.PHONY: test-chu34
test-chu34:
	bash ./scripts/test-chu34.sh

.PHONY: benchmark-chu34
benchmark-chu34:
	bash ./scripts/benchmark-chu34.sh

.PHONY: format-chu34
format-chu34:
	bash ./scripts/format-chu34.sh

.PHONY: test-chu34-package
test-chu34-package:
	bash ./scripts/test-chu34-package.sh

.PHONY: race-chu34
race-chu34:
	bash ./scripts/race-chu34.sh

.PHONY: vet-chu34
vet-chu34:
	bash ./scripts/vet-chu34.sh

.PHONY: verify-chu34
verify-chu34:
	bash ./scripts/verify-chu34.sh

.PHONY: commit-chu34 push-chu34
commit-chu34:
	bash ./scripts/commit-chu34.sh

push-chu34:
	bash ./scripts/push-chu34.sh

.PHONY: test-chu35 test-chu35-package benchmark-chu35-baseline benchmark-chu35 format-chu35 race-chu35 vet-chu35 verify-chu35
test-chu35:
	bash ./scripts/test-chu35.sh

test-chu35-package:
	bash ./scripts/test-chu35-package.sh

benchmark-chu35-baseline:
	bash ./scripts/benchmark-chu35-baseline.sh

benchmark-chu35:
	bash ./scripts/benchmark-chu35.sh

format-chu35:
	bash ./scripts/format-chu35.sh

race-chu35:
	bash ./scripts/race-chu35.sh

vet-chu35:
	bash ./scripts/vet-chu35.sh

verify-chu35:
	bash ./scripts/verify-chu35.sh

.PHONY: commit-chu35 push-chu35
commit-chu35:
	bash ./scripts/commit-chu35.sh

push-chu35:
	bash ./scripts/push-chu35.sh

.PHONY: test-chu36
test-chu36:
	bash ./scripts/test-chu36.sh

.PHONY: benchmark-chu36
benchmark-chu36:
	bash ./scripts/benchmark-chu36.sh

.PHONY: format-chu36
format-chu36:
	bash ./scripts/format-chu36.sh

.PHONY: test-chu36-package
test-chu36-package:
	bash ./scripts/test-chu36-package.sh

.PHONY: race-chu36
race-chu36:
	bash ./scripts/race-chu36.sh

.PHONY: vet-chu36
vet-chu36:
	bash ./scripts/vet-chu36.sh

.PHONY: verify-chu36
verify-chu36:
	bash ./scripts/verify-chu36.sh

.PHONY: commit-chu36
commit-chu36:
	bash ./scripts/commit-chu36.sh

.PHONY: push-chu36
push-chu36:
	bash ./scripts/push-chu36.sh

.PHONY: test-chu37
test-chu37:
	bash ./scripts/test-chu37.sh

.PHONY: benchmark-chu37
benchmark-chu37:
	bash ./scripts/benchmark-chu37.sh

.PHONY: format-chu37
format-chu37:
	bash ./scripts/format-chu37.sh

.PHONY: test-chu37-package
test-chu37-package:
	bash ./scripts/test-chu37-package.sh

.PHONY: race-chu37
race-chu37:
	bash ./scripts/race-chu37.sh

.PHONY: vet-chu37
vet-chu37:
	bash ./scripts/vet-chu37.sh

.PHONY: verify-chu37
verify-chu37:
	bash ./scripts/verify-chu37.sh

.PHONY: commit-chu37
commit-chu37:
	bash ./scripts/commit-chu37.sh

.PHONY: push-chu37
push-chu37:
	bash ./scripts/push-chu37.sh

.PHONY: format-chu41 test-chu41 benchmark-chu41 test-chu41-package race-chu41 vet-chu41 verify-chu41 commit-chu41 push-chu41

format-chu41:
	bash ./scripts/format-chu41.sh

test-chu41:
	bash ./scripts/test-chu41.sh

benchmark-chu41:
	bash ./scripts/benchmark-chu41.sh

test-chu41-package:
	bash ./scripts/test-chu41-package.sh

race-chu41:
	bash ./scripts/race-chu41.sh

vet-chu41:
	bash ./scripts/vet-chu41.sh

verify-chu41:
	bash ./scripts/verify-chu41.sh

commit-chu41:
	bash ./scripts/commit-chu41.sh

push-chu41:
	bash ./scripts/push-chu41.sh

.PHONY: test-chu44 benchmark-chu44
test-chu44:
	bash ./scripts/test-chu44.sh
benchmark-chu44:
	bash ./scripts/benchmark-chu44.sh

.PHONY: format-chu44
format-chu44:
	bash ./scripts/format-chu44.sh

.PHONY: test-chu44-package
test-chu44-package:
	bash ./scripts/test-chu44-package.sh

.PHONY: race-chu44
race-chu44:
	bash ./scripts/race-chu44.sh

.PHONY: vet-chu44
vet-chu44:
	bash ./scripts/vet-chu44.sh

.PHONY: verify-chu44
verify-chu44:
	bash ./scripts/verify-chu44.sh

.PHONY: commit-chu44 push-chu44
commit-chu44:
	bash ./scripts/commit-chu44.sh
push-chu44:
	bash ./scripts/push-chu44.sh

.PHONY: format-chu39 test-chu39 benchmark-chu39
format-chu39:
	bash ./scripts/format-chu39.sh

test-chu39:
	bash ./scripts/test-chu39.sh

benchmark-chu39:
	bash ./scripts/benchmark-chu39.sh

test-chu39-package:
	bash ./scripts/test-chu39-package.sh

race-chu39:
	bash ./scripts/race-chu39.sh

vet-chu39:
	bash ./scripts/vet-chu39.sh

verify-chu39:
	bash ./scripts/verify-chu39.sh

.PHONY: commit-chu39 push-chu39
commit-chu39:
	bash ./scripts/commit-chu39.sh

push-chu39:
	bash ./scripts/push-chu39.sh
