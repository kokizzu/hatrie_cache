# BEGIN safe test temporary cleanup
.PHONY: cleanup-test-tmp-preview cleanup-test-tmp cleanup-hatrie-tmp-audit-preview cleanup-hatrie-tmp commit-cleanup-tooling push-cleanup-tooling
cleanup-test-tmp-preview:
	bash ./scripts/cleanup-test-tmp.sh preview
cleanup-test-tmp:
	bash ./scripts/cleanup-test-tmp.sh apply
cleanup-hatrie-tmp-audit-preview:
	bash ./scripts/cleanup-test-tmp.sh preview
cleanup-hatrie-tmp:
	bash ./scripts/cleanup-test-tmp.sh apply
commit-cleanup-tooling:
	bash ./scripts/commit-cleanup-tooling.sh
push-cleanup-tooling:
	bash ./scripts/push-cleanup-tooling.sh
# END safe test temporary cleanup

.PHONY: test
test:
	bash ./scripts/test-all.sh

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

.PHONY: format-m052
format-m052:
	@bash scripts/format-m052.sh

.PHONY: test-m052
test-m052:
	@bash scripts/test-m052.sh

.PHONY: benchmark-m052
benchmark-m052:
	@bash scripts/benchmark-m052.sh

.PHONY: format-m090a test-m090a race-m090a vet-m090a benchmark-m090a verify-m090a
format-m090a:
	@bash scripts/format-m090a.sh

test-m090a:
	@bash scripts/test-m090a.sh

race-m090a:
	@bash scripts/race-m090a.sh

vet-m090a:
	@bash scripts/vet-m090a.sh

benchmark-m090a:
	@bash scripts/benchmark-m090a.sh

verify-m090a:
	@bash scripts/verify-m090a.sh

.PHONY: format-m090b test-m090b race-m090b vet-m090b benchmark-m090b verify-m090b
format-m090b:
	@bash scripts/format-m090b.sh

test-m090b:
	@bash scripts/test-m090b.sh

race-m090b:
	@bash scripts/race-m090b.sh

vet-m090b:
	@bash scripts/vet-m090b.sh

benchmark-m090b:
	@bash scripts/benchmark-m090b.sh

verify-m090b:
	@bash scripts/verify-m090b.sh

.PHONY: verify-m052
verify-m052:
	@bash scripts/verify-m052.sh

.PHONY: format-m053
format-m053:
	@bash scripts/format-m053.sh

.PHONY: test-m053
test-m053:
	@bash scripts/test-m053.sh

.PHONY: benchmark-m053
benchmark-m053:
	@bash scripts/benchmark-m053.sh

.PHONY: benchmark-m053-baseline
benchmark-m053-baseline:
	@bash scripts/benchmark-m053-baseline.sh

.PHONY: verify-m053
verify-m053:
	@bash scripts/verify-m053.sh

.PHONY: test-m054 format-m054 benchmark-m054 benchmark-m054-baseline verify-m054
test-m054:
	@bash scripts/test-m054.sh

format-m054:
	@bash scripts/format-m054.sh

benchmark-m054:
	@bash scripts/benchmark-m054.sh

benchmark-m054-baseline:
	@bash scripts/benchmark-m054-baseline.sh

verify-m054:
	@bash scripts/verify-m054.sh

tmp-hatrie-plan:
	bash scripts/cleanup-hatrie-tmp-safe.sh plan

tmp-hatrie-clean:
	bash scripts/cleanup-hatrie-tmp-safe.sh apply

tmp-hatrie-plan:
	bash scripts/cleanup-hatrie-tmp-safe.sh plan

tmp-hatrie-clean:
	bash scripts/cleanup-hatrie-tmp-safe.sh apply

tmp-hatrie-plan:
	bash scripts/cleanup-hatrie-tmp-safe.sh plan

tmp-hatrie-clean:
	bash scripts/cleanup-hatrie-tmp-safe.sh apply

benchmark-m055-baseline:
	sh scripts/benchmark-m055-baseline.sh

test-m055:
	sh scripts/test-m055.sh

format-m055:
	sh scripts/format-m055.sh

benchmark-m055:
	sh scripts/benchmark-m055.sh

verify-m055:
	sh scripts/verify-m055.sh

test:
	sh scripts/test-all.sh

test-all:
	sh scripts/test-all.sh

format-mu06:
	sh scripts/format-mu06.sh


test-mu06:
	sh scripts/test-mu06.sh


benchmark-mu06-baseline:
	sh scripts/benchmark-mu06-baseline.sh


benchmark-mu06:
	sh scripts/benchmark-mu06.sh


verify-mu06:
	sh scripts/verify-mu06.sh

test-mu07:
	sh scripts/test-mu07.sh


format-mu07:
	gofmt -w hat/hatSql/differential_dataflow.go hat/hatSql/m_u07_dataflow_policy_test.go hat/hatSql/m_u07_dataflow_policy_benchmark_test.go


benchmark-mu07-baseline:
	sh scripts/benchmark-mu07-baseline.sh


benchmark-mu07:
	sh scripts/benchmark-mu07.sh


verify-mu07:
	sh scripts/verify-mu07.sh

benchmark-mu08-baseline:
	sh scripts/benchmark-mu08-baseline.sh


test-mu08:
	sh scripts/test-mu08.sh


format-mu08:
	gofmt -w hat/hatSql/differential_temporal_join.go hat/hatSql/m_u08_temporal_join_compaction_test.go hat/hatSql/m_u08_temporal_join_compaction_benchmark_test.go


benchmark-mu08:
	sh scripts/benchmark-mu08.sh


verify-mu08:
	sh scripts/verify-mu08.sh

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

tmp-hatrie-audit:
	bash scripts/audit-hatrie-tmp.sh
tmp-hatrie-audit-contents:
	bash scripts/audit-go-temp-contents.sh
tmp-go-test-plan:
	bash scripts/cleanup-go-test-tmp.sh preview
tmp-go-test-clean:
	bash scripts/cleanup-go-test-tmp.sh apply
verify-tmp-cleanup:
	bash scripts/test-tmp-cleanup.sh

.PHONY: audit-hatrie-tmp-names
audit-hatrie-tmp-names:
	@bash scripts/audit-hatrie-tmp-names.sh




test-mu09:
	sh scripts/test-mu09.sh
format-mu09:
	gofmt -w hat/hatPipeline/durable_frontier_snapshot.go hat/hatPipeline/m_u09_durable_frontier_snapshot_test.go hat/hatPipeline/m_u09_durable_frontier_snapshot_benchmark_test.go
benchmark-mu09-baseline:
	bash scripts/benchmark-mu09-baseline.sh
benchmark-mu09:
	bash scripts/benchmark-mu09.sh
verify-mu09:
	bash scripts/verify-mu09.sh

tmp-hatrie-audit-top-contents:
	bash scripts/audit-hatrie-top-contents.sh
tmp-hatrie-empty-plan:
	bash scripts/cleanup-hatrie-empty-tmp.sh preview
tmp-hatrie-empty-clean:
	bash scripts/cleanup-hatrie-empty-tmp.sh apply

test-mu10:
	sh scripts/test-mu10.sh
format-mu10:
	gofmt -w hat/hatSql/differential_temporal_join.go hat/hatSql/differential_temporal_join_adaptive_compaction.go hat/hatSql/m_u10_adaptive_compaction_test.go hat/hatSql/m_u10_adaptive_compaction_benchmark_test.go
benchmark-mu10-baseline:
	bash scripts/benchmark-mu10-baseline.sh
benchmark-mu10:
	bash scripts/benchmark-mu10.sh
benchmark-mu10-cancellable:
	bash scripts/benchmark-mu10-cancellable.sh
verify-mu10:
	bash scripts/verify-mu10.sh

test-mu11:
	bash scripts/test-mu11.sh

benchmark-mu11-baseline:
	bash scripts/benchmark-mu11-baseline.sh

benchmark-mu11:
	bash scripts/benchmark-mu11.sh

format-mu11:
	bash scripts/format-mu11.sh

verify-mu11:
	bash scripts/verify-mu11.sh

test-mu12:
	bash scripts/test-mu12.sh

benchmark-mu12-baseline:
	bash scripts/benchmark-mu12-baseline.sh

benchmark-mu12:
	bash scripts/benchmark-mu12.sh

format-mu12:
	bash scripts/format-mu12.sh

verify-mu12:
	bash scripts/verify-mu12.sh

test-mu37:
	bash scripts/test-mu37.sh

benchmark-mu37-baseline:
	bash scripts/benchmark-mu37-baseline.sh

benchmark-mu37:
	bash scripts/benchmark-mu37.sh

format-mu37:
	bash scripts/format-mu37.sh

verify-mu37:
	bash scripts/verify-mu37.sh

test-mu41:
	bash scripts/test-mu41.sh

benchmark-mu41-baseline:
	bash scripts/benchmark-mu41-baseline.sh

benchmark-mu41:
	bash scripts/benchmark-mu41.sh

format-mu41:
	bash scripts/format-mu41.sh

verify-mu41:
	bash scripts/verify-mu41.sh

test-mu44:
	@bash scripts/test-mu44.sh

benchmark-mu44-baseline:
	@bash scripts/benchmark-mu44-baseline.sh

benchmark-mu44:
	@bash scripts/benchmark-mu44.sh

format-mu44:
	@bash scripts/format-mu44.sh

verify-mu44:
	@bash scripts/verify-mu44.sh


format-mu46:
	@bash scripts/format-mu46.sh

test-mu46:
	@bash scripts/test-mu46.sh

benchmark-mu46-baseline:
	@bash scripts/benchmark-mu46-baseline.sh

benchmark-mu46:
	@bash scripts/benchmark-mu46.sh

measure-mu46-payload:
	@bash scripts/measure-mu46-payload.sh

verify-mu46:
	@bash scripts/verify-mu46.sh


test-mu42:
	@bash scripts/test-mu42.sh

format-mu42:
	@bash scripts/format-mu42.sh

benchmark-mu42-baseline:
	@bash scripts/benchmark-mu42-baseline.sh

benchmark-mu42:
	@bash scripts/benchmark-mu42.sh

verify-mu42:
	@bash scripts/verify-mu42.sh

test-mu43:
	@bash scripts/test-mu43.sh

format-mu43:
	@bash scripts/format-mu43.sh

benchmark-mu43-baseline:
	@bash scripts/benchmark-mu43-baseline.sh

benchmark-mu43:
	@bash scripts/benchmark-mu43.sh

verify-mu43:
	@bash scripts/verify-mu43.sh


test-mu45:
	@bash scripts/test-mu45.sh


benchmark-mu45-baseline:
	@bash scripts/benchmark-mu45-baseline.sh


benchmark-mu45:
	@bash scripts/benchmark-mu45.sh


format-mu45:
	@bash scripts/format-mu45.sh


verify-mu45:
	@bash scripts/verify-mu45.sh


test-mu48:
	 scripts/test-mu48.sh


benchmark-mu48-baseline:
	 scripts/benchmark-mu48-baseline.sh


benchmark-mu48:
	 scripts/benchmark-mu48.sh


format-mu48:
	 scripts/format-mu48.sh


verify-mu48:
	 scripts/verify-mu48.sh


test-mu47:
	@bash scripts/test-mu47.sh

format-mu47:
	@bash scripts/format-mu47.sh

benchmark-mu47-baseline:
	@bash scripts/benchmark-mu47-baseline.sh

benchmark-mu47:
	@bash scripts/benchmark-mu47.sh

measure-mu47-payload:
	@bash scripts/measure-mu47-payload.sh

verify-mu47:
	@bash scripts/verify-mu47.sh

test-tu03:
	bash scripts/test-tu03.sh

format-tu03:
	bash scripts/format-tu03.sh

benchmark-tu03:
	bash scripts/benchmark-tu03.sh

verify-tu03:
	bash scripts/verify-tu03.sh

test-mu24:
	bash scripts/test-mu24.sh

format-mu24:
	bash scripts/format-mu24.sh

test-race-mu24:
	bash scripts/test-race-mu24.sh

benchmark-mu24:
	bash scripts/benchmark-mu24.sh

vet-mu24:
	bash scripts/vet-mu24.sh

verify-mu24:
	bash scripts/verify-mu24.sh

test-chu25:
	bash scripts/test-chu25.sh

format-chu25:
	bash scripts/format-chu25.sh

test-race-chu25:
	bash scripts/test-race-chu25.sh

vet-chu25:
	bash scripts/vet-chu25.sh

benchmark-chu25:
	bash scripts/benchmark-chu25.sh

verify-chu25:
	bash scripts/verify-chu25.sh

test-tu42-token:
	bash scripts/test-tu42-token.sh

format-tu42-token:
	bash scripts/format-tu42-token.sh

test-race-tu42-token:
	bash scripts/test-race-tu42-token.sh

vet-tu42-token:
	bash scripts/vet-tu42-token.sh

benchmark-tu42-token:
	bash scripts/benchmark-tu42-token.sh

verify-tu42-token:
	bash scripts/verify-tu42-token.sh

test-tu46-index-stats:
	bash scripts/test-tu46-index-stats.sh

format-tu46-index-stats:
	bash scripts/format-tu46-index-stats.sh

test-race-tu46-index-stats:
	bash scripts/test-race-tu46-index-stats.sh

vet-tu46-index-stats:
	bash scripts/vet-tu46-index-stats.sh

benchmark-tu46-index-stats:
	bash scripts/benchmark-tu46-index-stats.sh

verify-tu46-index-stats:
	bash scripts/verify-tu46-index-stats.sh

test-chu17-membership:
	bash scripts/test-chu17-membership.sh

format-chu17-membership:
	bash scripts/format-chu17-membership.sh

test-race-chu17-membership:
	bash scripts/test-race-chu17-membership.sh

vet-chu17-membership:
	bash scripts/vet-chu17-membership.sh

benchmark-chu17-membership:
	bash scripts/benchmark-chu17-membership.sh

verify-chu17-membership:
	bash scripts/verify-chu17-membership.sh

test-chu18-primary-pruning:
	bash scripts/test-chu18-primary-pruning.sh

format-chu18-primary-pruning:
	bash scripts/format-chu18-primary-pruning.sh

test-race-chu18-primary-pruning:
	bash scripts/test-race-chu18-primary-pruning.sh

vet-chu18-primary-pruning:
	bash scripts/vet-chu18-primary-pruning.sh

benchmark-chu18-primary-pruning:
	bash scripts/benchmark-chu18-primary-pruning.sh

verify-chu18-primary-pruning:
	bash scripts/verify-chu18-primary-pruning.sh

test-tu44-memory-stats:
	bash scripts/test-tu44-memory-stats.sh

format-tu44-memory-stats:
	bash scripts/format-tu44-memory-stats.sh

race-tu44-memory-stats:
	bash scripts/race-tu44-memory-stats.sh

vet-tu44-memory-stats:
	bash scripts/vet-tu44-memory-stats.sh

benchmark-tu44-memory-stats:
	bash scripts/benchmark-tu44-memory-stats.sh

verify-tu44-memory-stats:
	bash scripts/verify-tu44-memory-stats.sh

test-chu01-async-dedup:
	bash scripts/test-chu01-async-dedup.sh

benchmark-chu01-baseline:
	bash scripts/benchmark-chu01-baseline.sh

format-chu01-async-dedup:
	bash scripts/format-chu01-async-dedup.sh

race-chu01-async-dedup:
	bash scripts/race-chu01-async-dedup.sh

vet-chu01-async-dedup:
	bash scripts/vet-chu01-async-dedup.sh

benchmark-chu01-async-dedup:
	bash scripts/benchmark-chu01-async-dedup.sh

benchmark-chu01-memory:
	bash scripts/benchmark-chu01-memory.sh

benchmark-chu01-default-after:
	bash scripts/benchmark-chu01-default-after.sh

verify-chu01-async-dedup:
	bash scripts/verify-chu01-async-dedup.sh
test-chu03-aggregate-registry:
	bash scripts/test-chu03-aggregate-registry.sh

format-chu03-aggregate-registry:
	bash scripts/format-chu03-aggregate-registry.sh

benchmark-chu03-aggregate-registry:
	bash scripts/benchmark-chu03-aggregate-registry.sh

race-chu03-aggregate-registry:
	bash scripts/race-chu03-aggregate-registry.sh

vet-chu03-aggregate-registry:
	bash scripts/vet-chu03-aggregate-registry.sh

verify-chu03-aggregate-registry:
	bash scripts/verify-chu03-aggregate-registry.sh
.PHONY: test-chu06-persistent-delete-bitmap format-chu06-persistent-delete-bitmap benchmark-chu06-persistent-delete-bitmap race-chu06-persistent-delete-bitmap vet-chu06-persistent-delete-bitmap verify-chu06-persistent-delete-bitmap
test-chu06-persistent-delete-bitmap:
	bash scripts/test-chu06-persistent-delete-bitmap.sh
format-chu06-persistent-delete-bitmap:
	bash scripts/format-chu06-persistent-delete-bitmap.sh
benchmark-chu06-persistent-delete-bitmap:
	bash scripts/benchmark-chu06-persistent-delete-bitmap.sh
race-chu06-persistent-delete-bitmap:
	bash scripts/race-chu06-persistent-delete-bitmap.sh
vet-chu06-persistent-delete-bitmap:
	bash scripts/vet-chu06-persistent-delete-bitmap.sh
verify-chu06-persistent-delete-bitmap:
	bash scripts/verify-chu06-persistent-delete-bitmap.sh
.PHONY: benchmark-tu19-tuple-journal
benchmark-tu19-tuple-journal:
	bash ./scripts/benchmark-tu19-tuple-journal.sh
benchmark-tu23:
	bash scripts/benchmark-tu23.sh

.PHONY: benchmark-tu17-before
benchmark-tu17-before:
	bash scripts/benchmark-tu17-before.sh

.PHONY: test-tu17
test-tu17:
	bash scripts/test-tu17.sh

.PHONY: benchmark-tu17
benchmark-tu17:
	bash scripts/benchmark-tu17.sh

.PHONY: verify-tu17
verify-tu17:
	bash scripts/verify-tu17.sh

.PHONY: format-tu17
format-tu17:
	bash scripts/format-tu17.sh

.PHONY: benchmark-tu18-before
benchmark-tu18-before:
	bash scripts/benchmark-tu18-before.sh

.PHONY: test-tu18
test-tu18:
	bash scripts/test-tu18.sh

.PHONY: benchmark-tu18
benchmark-tu18:
	bash scripts/benchmark-tu18.sh

.PHONY: format-tu18
format-tu18:
	bash scripts/format-tu18.sh

.PHONY: verify-tu18
verify-tu18:
	bash scripts/verify-tu18.sh

.PHONY: commit-tu18
commit-tu18:
	bash scripts/commit-tu18.sh

.PHONY: push-tu18
push-tu18:
	bash scripts/push-tu18.sh

.PHONY: test-tu21
test-tu21:
	bash scripts/test-tu21.sh

.PHONY: format-tu21
format-tu21:
	bash scripts/format-tu21.sh

.PHONY: benchmark-tu21
benchmark-tu21:
	bash scripts/benchmark-tu21.sh

.PHONY: test-tu20
test-tu20:
	bash scripts/test-tu20.sh

.PHONY: benchmark-tu20-before
benchmark-tu20-before:
	bash scripts/benchmark-tu20-before.sh

.PHONY: format-tu20
format-tu20:
	bash scripts/format-tu20.sh

.PHONY: benchmark-tu20
benchmark-tu20:
	bash scripts/benchmark-tu20.sh

.PHONY: verify-tu20
verify-tu20:
	bash scripts/verify-tu20.sh

.PHONY: commit-tu20
commit-tu20:
	bash scripts/commit-tu20.sh

.PHONY: push-tu20
push-tu20:
	bash scripts/push-tu20.sh

.PHONY: test-tu24
test-tu24:
	bash scripts/test-tu24.sh

.PHONY: format-tu24
format-tu24:
	bash scripts/format-tu24.sh

.PHONY: benchmark-tu24
benchmark-tu24:
	bash scripts/benchmark-tu24.sh

.PHONY: verify-tu24
verify-tu24:
	bash scripts/verify-tu24.sh

.PHONY: commit-tu24
commit-tu24:
	bash scripts/commit-tu24.sh

.PHONY: push-tu24
push-tu24:
	bash scripts/push-tu24.sh

.PHONY: verify-tu21
verify-tu21:
	bash scripts/verify-tu21.sh

.PHONY: commit-tu21
commit-tu21:
	bash scripts/commit-tu21.sh

.PHONY: push-tu21
push-tu21:
	bash scripts/push-tu21.sh

.PHONY: commit-tu17
commit-tu17:
	bash scripts/commit-tu17.sh

.PHONY: push-tu17
push-tu17:
	bash scripts/push-tu17.sh

verify-tu23:
	bash scripts/verify-tu23.sh
benchmark-tu27:
	bash scripts/benchmark-tu27.sh

verify-tu27:
	bash scripts/verify-tu27.sh

benchmark-tu29:
	bash scripts/benchmark-tu29.sh

verify-tu29:
	bash scripts/verify-tu29.sh

benchmark-tu34:
	bash scripts/benchmark-tu34.sh

verify-tu34:
	bash scripts/verify-tu34.sh
.PHONY: test-tu30
test-tu30:
	bash scripts/test-tu30.sh
.PHONY: benchmark-tu30 race-tu30 vet-tu30 format-tu30
benchmark-tu30:
	bash scripts/benchmark-tu30.sh
race-tu30:
	bash scripts/race-tu30.sh
vet-tu30:
	bash scripts/vet-tu30.sh
format-tu30:
	bash scripts/format-tu30.sh
.PHONY: review-tu30 stage-tu30 commit-tu30 push-tu30
review-tu30:
	bash scripts/review-tu30.sh
stage-tu30:
	bash scripts/stage-tu30.sh
commit-tu30:
	bash scripts/commit-tu30.sh
push-tu30:
	bash scripts/push-tu30.sh
.PHONY: test-tu31
test-tu31:
	bash scripts/test-tu31.sh

.PHONY: format-tu31
format-tu31:
	bash scripts/format-tu31.sh

.PHONY: race-tu31
race-tu31:
	bash scripts/race-tu31.sh

.PHONY: vet-tu31
vet-tu31:
	bash scripts/vet-tu31.sh

.PHONY: review-tu31
review-tu31:
	bash scripts/review-tu31.sh


.PHONY: stage-tu31
stage-tu31:
	bash scripts/stage-tu31.sh

.PHONY: commit-tu31
commit-tu31:
	bash scripts/commit-tu31.sh

.PHONY: push-tu31
push-tu31:
	bash scripts/push-tu31.sh


.PHONY: benchmark-tu31
benchmark-tu31:
	bash scripts/benchmark-tu31.sh

.PHONY: test-tu32
test-tu32:
	bash scripts/test-tu32.sh

.PHONY: format-tu32
format-tu32:
	bash scripts/format-tu32.sh

.PHONY: race-tu32
race-tu32:
	bash scripts/race-tu32.sh

.PHONY: vet-tu32
vet-tu32:
	bash scripts/vet-tu32.sh

.PHONY: benchmark-tu32
benchmark-tu32:
	bash scripts/benchmark-tu32.sh

.PHONY: review-tu32
review-tu32:
	bash scripts/review-tu32.sh

.PHONY: stage-tu32
stage-tu32:
	bash scripts/stage-tu32.sh

.PHONY: commit-tu32
commit-tu32:
	bash scripts/commit-tu32.sh

.PHONY: push-tu32
push-tu32:
	bash scripts/push-tu32.sh


.PHONY: inspect-tu31
inspect-tu31:
	bash scripts/inspect-tu31-files.sh


.PHONY: format-chg42-tracker
format-chg42-tracker:
	bash scripts/format-chg42-tracker.sh

.PHONY: test-chg42-tracker
test-chg42-tracker:
	bash scripts/test-chg42-tracker.sh

.PHONY: test-chg42-package
test-chg42-package:
	bash scripts/test-chg42-package.sh

.PHONY: benchmark-chg42
benchmark-chg42:
	bash scripts/benchmark-chg42.sh

.PHONY: test-chg42-full
test-chg42-full:
	bash scripts/test-chg42-full.sh

.PHONY: race-chg42
race-chg42:
	bash scripts/race-chg42.sh

.PHONY: vet-chg42
vet-chg42:
	bash scripts/vet-chg42.sh
.PHONY: commit-chg42 push-chg42
commit-chg42:
	bash scripts/commit-chg42.sh

push-chg42:
	bash scripts/push-chg42.sh
.PHONY: benchmark-tu39-baseline
benchmark-tu39-baseline:
	bash scripts/benchmark-tu39-baseline.sh
.PHONY: format-tu39
format-tu39:
	bash scripts/format-tu39.sh

.PHONY: test-tu39
test-tu39:
	bash scripts/test-tu39.sh

.PHONY: test-tu39-package
test-tu39-package:
	bash scripts/test-tu39-package.sh

.PHONY: race-tu39
race-tu39:
	bash scripts/race-tu39.sh

.PHONY: vet-tu39
vet-tu39:
	bash scripts/vet-tu39.sh

.PHONY: benchmark-tu39
benchmark-tu39:
	bash scripts/benchmark-tu39.sh


.PHONY: commit-tu39
commit-tu39:
	bash scripts/commit-tu39.sh

.PHONY: push-tu39
push-tu39:
	bash scripts/push-tu39.sh
.PHONY: benchmark-tu28-lifecycle
benchmark-tu28-lifecycle:
	bash scripts/benchmark-tu28-lifecycle.sh

.PHONY: test-tu28-lifecycle
test-tu28-lifecycle:
	bash scripts/test-tu28-lifecycle.sh

.PHONY: format-tu28-lifecycle
format-tu28-lifecycle:
	bash scripts/format-tu28-lifecycle.sh

.PHONY: test-tu28-package
test-tu28-package:
	bash scripts/test-tu28-package.sh

.PHONY: race-tu28-lifecycle
race-tu28-lifecycle:
	bash scripts/race-tu28-lifecycle.sh

.PHONY: vet-tu28-lifecycle
vet-tu28-lifecycle:
	bash scripts/vet-tu28-lifecycle.sh

.PHONY: verify-tu28
verify-tu28:
	bash scripts/verify-tu28.sh

.PHONY: commit-tu28
commit-tu28:
	bash scripts/commit-tu28.sh

.PHONY: push-tu28
push-tu28:
	bash scripts/push-tu28.sh

.PHONY: test-tu16-package
test-tu16-package:
	bash scripts/test-tu16-package.sh

.PHONY: format-tu16
format-tu16:
	bash scripts/format-tu16.sh

.PHONY: test-tu22
test-tu22:
	bash scripts/test-tu22.sh

.PHONY: benchmark-tu22
benchmark-tu22:
	bash scripts/benchmark-tu22.sh

.PHONY: format-tu22
format-tu22:
	bash scripts/format-tu22.sh

.PHONY: race-tu22
race-tu22:
	bash scripts/race-tu22.sh

.PHONY: vet-tu22
vet-tu22:
	bash scripts/vet-tu22.sh

.PHONY: verify-tu22
verify-tu22:
	bash scripts/verify-tu22.sh

.PHONY: commit-tu22
commit-tu22:
	bash scripts/commit-tu22.sh

.PHONY: push-tu22
push-tu22:
	bash scripts/push-tu22.sh

.PHONY: race-tu16
race-tu16:
	bash scripts/race-tu16.sh

.PHONY: vet-tu16
vet-tu16:
	bash scripts/vet-tu16.sh

.PHONY: verify-tu16
verify-tu16:
	bash scripts/verify-tu16.sh

.PHONY: commit-tu16
commit-tu16:
	bash scripts/commit-tu16.sh

.PHONY: push-tu16
push-tu16:
	bash scripts/push-tu16.sh

.PHONY: benchmark-tu16
benchmark-tu16:
	bash scripts/benchmark-tu16.sh

.PHONY: test-tu16-memtx
test-tu16-memtx:
	bash scripts/test-tu16-memtx.sh
.PHONY: test-tu25
test-tu25:
	bash scripts/test-tu25.sh
.PHONY: inspect-tu25-rtree-api
inspect-tu25-rtree-api:
	bash scripts/inspect-tu25-rtree-api.sh
.PHONY: format-tu25
format-tu25:
	bash scripts/format-tu25.sh
.PHONY: prepare-tu25-baseline
prepare-tu25-baseline:
	bash scripts/prepare-tu25-baseline.sh
.PHONY: benchmark-tu25
benchmark-tu25:
	bash scripts/benchmark-tu25.sh
.PHONY: race-tu25
race-tu25:
	bash scripts/race-tu25.sh

.PHONY: test-tu25-package
test-tu25-package:
	bash scripts/test-tu25-package.sh

.PHONY: vet-tu25
vet-tu25:
	bash scripts/vet-tu25.sh
.PHONY: inspect-tu25-docs
inspect-tu25-docs:
	bash scripts/inspect-tu25-docs.sh
.PHONY: check-tu25-benchmark
check-tu25-benchmark:
	bash scripts/check-tu25-benchmark.sh
.PHONY: benchmark-tu25-rebuild
benchmark-tu25-rebuild:
	bash scripts/benchmark-tu25-rebuild.sh
.PHONY: verify-tu25
verify-tu25:
	bash scripts/verify-tu25.sh
.PHONY: stage-tu25
stage-tu25:
	bash scripts/stage-tu25.sh
.PHONY: commit-tu25
commit-tu25:
	bash scripts/commit-tu25.sh

.PHONY: push-tu25
push-tu25:
	bash scripts/push-tu25.sh
.PHONY: test-tu26
test-tu26:
	bash scripts/test-tu26.sh
.PHONY: format-tu26
format-tu26:
	bash scripts/format-tu26.sh

.PHONY: benchmark-tu26
benchmark-tu26:
	bash scripts/benchmark-tu26.sh

.PHONY: test-tu26-package
test-tu26-package:
	bash scripts/test-tu26-package.sh

.PHONY: race-tu26
race-tu26:
	bash scripts/race-tu26.sh

.PHONY: vet-tu26
vet-tu26:
	bash scripts/vet-tu26.sh

.PHONY: verify-tu26
verify-tu26:
	bash scripts/verify-tu26.sh

.PHONY: review-tu26
review-tu26:
	bash scripts/review-tu26.sh

.PHONY: stage-tu26
stage-tu26:
	bash scripts/stage-tu26.sh

.PHONY: commit-tu26
commit-tu26:
	bash scripts/commit-tu26.sh

.PHONY: push-tu26
push-tu26:
	bash scripts/push-tu26.sh
.PHONY: test-m065w-mutable-range-window
test-m065w-mutable-range-window:
	bash ./scripts/test-m065w-mutable-range-window.sh

.PHONY: benchmark-m065w-mutable-range-window
benchmark-m065w-mutable-range-window:
	bash ./scripts/benchmark-m065w-mutable-range-window.sh

.PHONY: format-m065w-mutable-range-window
format-m065w-mutable-range-window:
	bash ./scripts/format-m065w-mutable-range-window.sh

.PHONY: verify-m065w-mutable-range-window
verify-m065w-mutable-range-window:
	bash ./scripts/verify-m065w-mutable-range-window.sh

.PHONY: review-m065w-mutable-range-window
review-m065w-mutable-range-window:
	bash ./scripts/review-m065w-mutable-range-window.sh

.PHONY: stage-m065w-mutable-range-window
stage-m065w-mutable-range-window:
	bash ./scripts/stage-m065w-mutable-range-window.sh

.PHONY: commit-m065w-mutable-range-window
commit-m065w-mutable-range-window:
	bash ./scripts/commit-m065w-mutable-range-window.sh

.PHONY: push-m065w-mutable-range-window
push-m065w-mutable-range-window:
	bash ./scripts/push-m065w-mutable-range-window.sh

.PHONY: test-m065ab-mutable-range-sum-batch
test-m065ab-mutable-range-sum-batch:
	bash ./scripts/test-m065ab-mutable-range-sum-batch.sh

.PHONY: benchmark-m065ab-mutable-range-sum-batch
benchmark-m065ab-mutable-range-sum-batch:
	bash ./scripts/benchmark-m065ab-mutable-range-sum-batch.sh

.PHONY: format-m065ab-mutable-range-sum-batch
format-m065ab-mutable-range-sum-batch:
	bash ./scripts/format-m065ab-mutable-range-sum-batch.sh

.PHONY: verify-m065ab-mutable-range-sum-batch
verify-m065ab-mutable-range-sum-batch:
	bash ./scripts/verify-m065ab-mutable-range-sum-batch.sh

.PHONY: review-m065ab-mutable-range-sum-batch
review-m065ab-mutable-range-sum-batch:
	bash ./scripts/review-m065ab-mutable-range-sum-batch.sh

.PHONY: stage-m065ab-mutable-range-sum-batch
stage-m065ab-mutable-range-sum-batch:
	bash ./scripts/stage-m065ab-mutable-range-sum-batch.sh

.PHONY: commit-m065ab-mutable-range-sum-batch
commit-m065ab-mutable-range-sum-batch:
	bash ./scripts/commit-m065ab-mutable-range-sum-batch.sh

.PHONY: push-m065ab-mutable-range-sum-batch
push-m065ab-mutable-range-sum-batch:
	bash ./scripts/push-m065ab-mutable-range-sum-batch.sh

.PHONY: test-m065ad-mutable-range-nth-value-batch
test-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/test-m065ad-mutable-range-nth-value-batch.sh

.PHONY: format-m065ad-mutable-range-nth-value-batch
format-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/format-m065ad-mutable-range-nth-value-batch.sh

.PHONY: benchmark-m065ad-mutable-range-nth-value-batch
benchmark-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/benchmark-m065ad-mutable-range-nth-value-batch.sh

.PHONY: verify-m065ad-mutable-range-nth-value-batch
verify-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/verify-m065ad-mutable-range-nth-value-batch.sh

.PHONY: review-m065ad-mutable-range-nth-value-batch
review-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/review-m065ad-mutable-range-nth-value-batch.sh

.PHONY: stage-m065ad-mutable-range-nth-value-batch
stage-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/stage-m065ad-mutable-range-nth-value-batch.sh

.PHONY: commit-m065ad-mutable-range-nth-value-batch
commit-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/commit-m065ad-mutable-range-nth-value-batch.sh

.PHONY: push-m065ad-mutable-range-nth-value-batch
push-m065ad-mutable-range-nth-value-batch:
	bash ./scripts/push-m065ad-mutable-range-nth-value-batch.sh

.PHONY: test-m065ae-mutable-range-extrema-batch
test-m065ae-mutable-range-extrema-batch:
	bash ./scripts/test-m065ae-mutable-range-extrema-batch.sh

.PHONY: format-m065ae-mutable-range-extrema-batch
format-m065ae-mutable-range-extrema-batch:
	bash ./scripts/format-m065ae-mutable-range-extrema-batch.sh

.PHONY: benchmark-m065ae-mutable-range-extrema-batch
benchmark-m065ae-mutable-range-extrema-batch:
	bash ./scripts/benchmark-m065ae-mutable-range-extrema-batch.sh

.PHONY: verify-m065ae-mutable-range-extrema-batch
verify-m065ae-mutable-range-extrema-batch:
	bash ./scripts/verify-m065ae-mutable-range-extrema-batch.sh

.PHONY: review-m065ae-mutable-range-extrema-batch
review-m065ae-mutable-range-extrema-batch:
	bash ./scripts/review-m065ae-mutable-range-extrema-batch.sh

.PHONY: stage-m065ae-mutable-range-extrema-batch
stage-m065ae-mutable-range-extrema-batch:
	bash ./scripts/stage-m065ae-mutable-range-extrema-batch.sh

.PHONY: commit-m065ae-mutable-range-extrema-batch
commit-m065ae-mutable-range-extrema-batch:
	bash ./scripts/commit-m065ae-mutable-range-extrema-batch.sh

.PHONY: push-m065ae-mutable-range-extrema-batch
push-m065ae-mutable-range-extrema-batch:
	bash ./scripts/push-m065ae-mutable-range-extrema-batch.sh

.PHONY: test-m065af-mutable-range-aggregate-batch
test-m065af-mutable-range-aggregate-batch:
	bash ./scripts/test-m065af-mutable-range-aggregate-batch.sh

.PHONY: format-m065af-mutable-range-aggregate-batch
format-m065af-mutable-range-aggregate-batch:
	bash ./scripts/format-m065af-mutable-range-aggregate-batch.sh

.PHONY: benchmark-m065af-mutable-range-aggregate-batch
benchmark-m065af-mutable-range-aggregate-batch:
	bash ./scripts/benchmark-m065af-mutable-range-aggregate-batch.sh

.PHONY: verify-m065af-mutable-range-aggregate-batch
verify-m065af-mutable-range-aggregate-batch:
	bash ./scripts/verify-m065af-mutable-range-aggregate-batch.sh

.PHONY: review-m065af-mutable-range-aggregate-batch
review-m065af-mutable-range-aggregate-batch:
	bash ./scripts/review-m065af-mutable-range-aggregate-batch.sh

.PHONY: stage-m065af-mutable-range-aggregate-batch
stage-m065af-mutable-range-aggregate-batch:
	bash ./scripts/stage-m065af-mutable-range-aggregate-batch.sh

.PHONY: commit-m065af-mutable-range-aggregate-batch
commit-m065af-mutable-range-aggregate-batch:
	bash ./scripts/commit-m065af-mutable-range-aggregate-batch.sh

.PHONY: push-m065af-mutable-range-aggregate-batch
push-m065af-mutable-range-aggregate-batch:
	bash ./scripts/push-m065af-mutable-range-aggregate-batch.sh

.PHONY: test-m065ac-mutable-range-boundary-batch
test-m065ac-mutable-range-boundary-batch:
	bash ./scripts/test-m065ac-mutable-range-boundary-batch.sh

.PHONY: format-m065ac-mutable-range-boundary-batch
format-m065ac-mutable-range-boundary-batch:
	bash ./scripts/format-m065ac-mutable-range-boundary-batch.sh

.PHONY: benchmark-m065ac-mutable-range-boundary-batch
benchmark-m065ac-mutable-range-boundary-batch:
	bash ./scripts/benchmark-m065ac-mutable-range-boundary-batch.sh

.PHONY: verify-m065ac-mutable-range-boundary-batch
verify-m065ac-mutable-range-boundary-batch:
	bash ./scripts/verify-m065ac-mutable-range-boundary-batch.sh

.PHONY: review-m065ac-mutable-range-boundary-batch
review-m065ac-mutable-range-boundary-batch:
	bash ./scripts/review-m065ac-mutable-range-boundary-batch.sh

.PHONY: stage-m065ac-mutable-range-boundary-batch
stage-m065ac-mutable-range-boundary-batch:
	bash ./scripts/stage-m065ac-mutable-range-boundary-batch.sh

.PHONY: commit-m065ac-mutable-range-boundary-batch
commit-m065ac-mutable-range-boundary-batch:
	bash ./scripts/commit-m065ac-mutable-range-boundary-batch.sh

.PHONY: push-m065ac-mutable-range-boundary-batch
push-m065ac-mutable-range-boundary-batch:
	bash ./scripts/push-m065ac-mutable-range-boundary-batch.sh
.PHONY: test-m065x-mutable-range-boundary
test-m065x-mutable-range-boundary:
	bash ./scripts/test-m065x-mutable-range-boundary.sh
.PHONY: format-m065x-mutable-range-boundary
format-m065x-mutable-range-boundary:
	bash ./scripts/format-m065x-mutable-range-boundary.sh
.PHONY: benchmark-m065x-mutable-range-boundary
benchmark-m065x-mutable-range-boundary:
	bash ./scripts/benchmark-m065x-mutable-range-boundary.sh
.PHONY: review-m065x-mutable-range-boundary
review-m065x-mutable-range-boundary:
	bash ./scripts/review-m065x-mutable-range-boundary.sh

.PHONY: stage-m065x-mutable-range-boundary
stage-m065x-mutable-range-boundary:
	bash ./scripts/stage-m065x-mutable-range-boundary.sh

.PHONY: commit-m065x-mutable-range-boundary
commit-m065x-mutable-range-boundary:
	bash ./scripts/commit-m065x-mutable-range-boundary.sh

.PHONY: push-m065x-mutable-range-boundary
push-m065x-mutable-range-boundary:
	bash ./scripts/push-m065x-mutable-range-boundary.sh
.PHONY: verify-m065x-mutable-range-boundary
verify-m065x-mutable-range-boundary:
	bash ./scripts/verify-m065x-mutable-range-boundary.sh
.PHONY: test-m065y-mutable-range-nth-value
test-m065y-mutable-range-nth-value:
	bash ./scripts/test-m065y-mutable-range-nth-value.sh
.PHONY: format-m065y-mutable-range-nth-value
format-m065y-mutable-range-nth-value:
	bash ./scripts/format-m065y-mutable-range-nth-value.sh
.PHONY: benchmark-m065y-mutable-range-nth-value
benchmark-m065y-mutable-range-nth-value:
	bash ./scripts/benchmark-m065y-mutable-range-nth-value.sh
.PHONY: verify-m065y-mutable-range-nth-value
verify-m065y-mutable-range-nth-value:
	bash ./scripts/verify-m065y-mutable-range-nth-value.sh
.PHONY: review-m065y-mutable-range-nth-value
review-m065y-mutable-range-nth-value:
	bash ./scripts/review-m065y-mutable-range-nth-value.sh

.PHONY: stage-m065y-mutable-range-nth-value
stage-m065y-mutable-range-nth-value:
	bash ./scripts/stage-m065y-mutable-range-nth-value.sh

.PHONY: commit-m065y-mutable-range-nth-value
commit-m065y-mutable-range-nth-value:
	bash ./scripts/commit-m065y-mutable-range-nth-value.sh

.PHONY: push-m065y-mutable-range-nth-value
push-m065y-mutable-range-nth-value:
	bash ./scripts/push-m065y-mutable-range-nth-value.sh
.PHONY: test-tu33-function-grants
test-tu33-function-grants:
	bash scripts/test-tu33-function-grants.sh

.PHONY: format-tu33-function-grants
format-tu33-function-grants:
	bash scripts/format-tu33-function-grants.sh

.PHONY: benchmark-tu33-baseline
benchmark-tu33-baseline:
	bash scripts/benchmark-tu33-baseline.sh

.PHONY: benchmark-tu33-function-grants
benchmark-tu33-function-grants:
	bash scripts/benchmark-tu33-function-grants.sh

.PHONY: test-tu33-package
test-tu33-package:
	bash scripts/test-tu33-package.sh

.PHONY: race-tu33-function-grants
race-tu33-function-grants:
	bash scripts/race-tu33-function-grants.sh

.PHONY: vet-tu33-function-grants
vet-tu33-function-grants:
	bash scripts/vet-tu33-function-grants.sh

.PHONY: review-tu33-function-grants
review-tu33-function-grants:
	bash scripts/review-tu33-function-grants.sh

.PHONY: stage-tu33-function-grants
stage-tu33-function-grants:
	bash scripts/stage-tu33-function-grants.sh

.PHONY: commit-tu33-function-grants
commit-tu33-function-grants:
	bash scripts/commit-tu33-function-grants.sh

.PHONY: push-tu33-function-grants
push-tu33-function-grants:
	bash scripts/push-tu33-function-grants.sh

.PHONY: audit-hatrie-tmp
audit-hatrie-tmp:
	bash scripts/audit-hatrie-tmp.sh

.PHONY: format-t047-cluster-write-commit test-t047-cluster-write-commit test-t047-replication-package benchmark-t047-cluster-write-commit race-t047-cluster-write-commit vet-t047-cluster-write-commit review-t047 stage-t047 commit-t047 push-t047

format-t047-cluster-write-commit:
	bash scripts/format-t047-cluster-write-commit.sh

test-t047-cluster-write-commit:
	bash scripts/test-t047-cluster-write-commit.sh

test-t047-replication-package:
	bash scripts/test-t047-replication-package.sh

benchmark-t047-cluster-write-commit:
	bash scripts/benchmark-t047-cluster-write-commit.sh

race-t047-cluster-write-commit:
	bash scripts/race-t047-cluster-write-commit.sh

vet-t047-cluster-write-commit:
	bash scripts/vet-t047-cluster-write-commit.sh

review-t047:
	bash scripts/review-t047.sh

stage-t047:
	bash scripts/stage-t047.sh

commit-t047:
	bash scripts/commit-t047.sh

push-t047:
	bash scripts/push-t047.sh

.PHONY: test-tt025-online-uniqueness
test-tt025-online-uniqueness:
	bash scripts/test-tt025-online-uniqueness.sh

.PHONY: benchmark-tt025-online-uniqueness
benchmark-tt025-online-uniqueness:
	bash scripts/benchmark-tt025-online-uniqueness.sh

.PHONY: format-tt025-online-uniqueness
format-tt025-online-uniqueness:
	bash scripts/format-tt025-online-uniqueness.sh

.PHONY: race-tt025-online-uniqueness
race-tt025-online-uniqueness:
	bash scripts/race-tt025-online-uniqueness.sh

.PHONY: test-tt025-package
test-tt025-package:
	bash scripts/test-tt025-package.sh

.PHONY: verify-tt025-online-uniqueness
verify-tt025-online-uniqueness:
	bash scripts/verify-tt025-online-uniqueness.sh

.PHONY: stage-tt025-online-uniqueness
stage-tt025-online-uniqueness:
	bash scripts/stage-tt025-online-uniqueness.sh

.PHONY: commit-tt025-online-uniqueness
commit-tt025-online-uniqueness:
	bash scripts/commit-tt025-online-uniqueness.sh

.PHONY: push-tt025-online-uniqueness
push-tt025-online-uniqueness:
	bash scripts/push-tt025-online-uniqueness.sh

.PHONY: format-c245
format-c245:
	bash scripts/format-c245.sh

.PHONY: test-c245
test-c245:
	bash scripts/test-c245.sh


.PHONY: race-c245
race-c245:
	bash scripts/race-c245.sh

.PHONY: benchmark-c245
benchmark-c245:
	bash scripts/benchmark-c245.sh

.PHONY: stage-c245-filesystem-cache-admission
stage-c245-filesystem-cache-admission:
	bash scripts/stage-c245-filesystem-cache-admission.sh

.PHONY: commit-c245-filesystem-cache-admission
commit-c245-filesystem-cache-admission:
	bash scripts/commit-c245-filesystem-cache-admission.sh

.PHONY: push-c245-filesystem-cache-admission
push-c245-filesystem-cache-admission:
	bash scripts/push-c245-filesystem-cache-admission.sh

.PHONY: format-c246
format-c246:
	bash scripts/format-c246.sh

.PHONY: test-c246
test-c246:
	bash scripts/test-c246.sh

.PHONY: race-c246
race-c246:
	bash scripts/race-c246.sh

.PHONY: benchmark-c246
benchmark-c246:
	bash scripts/benchmark-c246.sh

.PHONY: format-tt018
format-tt018:
	bash scripts/format-tt018.sh

.PHONY: test-tt018
test-tt018:
	bash scripts/test-tt018.sh

.PHONY: race-tt018
race-tt018:
	bash scripts/race-tt018.sh

.PHONY: benchmark-tt018
benchmark-tt018:
	bash scripts/benchmark-tt018.sh

.PHONY: stage-tt018-page-index-residency
stage-tt018-page-index-residency:
	bash scripts/stage-tt018-page-index-residency.sh

.PHONY: commit-tt018-page-index-residency
commit-tt018-page-index-residency:
	bash scripts/commit-tt018-page-index-residency.sh

.PHONY: push-tt018-page-index-residency
push-tt018-page-index-residency:
	bash scripts/push-tt018-page-index-residency.sh




.PHONY: stage-c246-tt021-packed-rtree
stage-c246-tt021-packed-rtree:
	bash scripts/stage-c246-tt021-packed-rtree.sh

.PHONY: commit-c246-tt021-packed-rtree
commit-c246-tt021-packed-rtree:
	bash scripts/commit-c246-tt021-packed-rtree.sh

.PHONY: push-c246-tt021-packed-rtree
push-c246-tt021-packed-rtree:
	bash scripts/push-c246-tt021-packed-rtree.sh





.PHONY: inspect-c245-docs
inspect-c245-docs:
	bash scripts/inspect-c245-docs.sh

.PHONY: stage-c243-remote-part-cache
stage-c243-remote-part-cache:
	bash scripts/stage-c243-remote-part-cache.sh

.PHONY: commit-c243-remote-part-cache
commit-c243-remote-part-cache:
	bash scripts/commit-c243-remote-part-cache.sh

.PHONY: push-c243-remote-part-cache
push-c243-remote-part-cache:
	bash scripts/push-c243-remote-part-cache.sh

test-c247-delta-codec:
	bash scripts/test-c247-delta-codec.sh

format-c247-delta-codec:
	bash scripts/format-c247-delta-codec.sh

benchmark-c247-delta-codec:
	bash scripts/benchmark-c247-delta-codec.sh

test-c247-delta-codec-package:
	bash scripts/test-c247-delta-codec-package.sh

race-c247-delta-codec:
	bash scripts/race-c247-delta-codec.sh

vet-c247-delta-codec:
	bash scripts/vet-c247-delta-codec.sh

review-c247-gorilla-codec:
	bash scripts/review-c247-gorilla-codec.sh

stage-c247-gorilla-codec:
	bash scripts/stage-c247-gorilla-codec.sh

commit-c247-gorilla-codec:
	bash scripts/commit-c247-gorilla-codec.sh

push-c247-gorilla-codec:
	bash scripts/push-c247-gorilla-codec.sh

review-c247-delta-codec:
	bash scripts/review-c247-delta-codec.sh

stage-c247-delta-codec:
	bash scripts/stage-c247-delta-codec.sh

commit-c247-delta-codec:
	bash scripts/commit-c247-delta-codec.sh

push-c247-delta-codec:
	bash scripts/push-c247-delta-codec.sh

test-c247-gorilla-codec:
	bash scripts/test-c247-gorilla-codec.sh

format-c249-offset-inspection:
	bash scripts/format-c249-offset-inspection.sh

benchmark-c249-offset-inspection:
	bash scripts/benchmark-c249-offset-inspection.sh

test-c249-offset-inspection:
	bash scripts/test-c249-offset-inspection.sh

inspect-c249-scope:
	bash scripts/inspect-c249-scope.sh

inspect-c250-scope:
	bash scripts/inspect-c250-scope.sh

review-c250-async-dedup:
	bash scripts/review-c250-async-dedup.sh

stage-c250-async-dedup:
	bash scripts/stage-c250-async-dedup.sh

commit-c250-async-dedup:
	bash scripts/commit-c250-async-dedup.sh

push-c250-async-dedup:
	bash scripts/push-c250-async-dedup.sh

inspect-c248-scope:
	bash scripts/inspect-c248-scope.sh

review-c248-json-subcolumns:
	bash scripts/review-c248-json-subcolumns.sh

stage-c248-json-subcolumns:
	bash scripts/stage-c248-json-subcolumns.sh

commit-c248-json-subcolumns:
	bash scripts/commit-c248-json-subcolumns.sh

push-c248-json-subcolumns:
	bash scripts/push-c248-json-subcolumns.sh

inspect-c246-scope:
	bash scripts/inspect-c246-scope.sh

test-c246-ttl-recompression:
	bash scripts/test-c246-ttl-recompression.sh

format-c246-ttl-recompression:
	bash scripts/format-c246-ttl-recompression.sh

race-c246-ttl-recompression:
	bash scripts/race-c246-ttl-recompression.sh

vet-c246-ttl-recompression:
	bash scripts/vet-c246-ttl-recompression.sh

benchmark-c246-ttl-recompression:
	bash scripts/benchmark-c246-ttl-recompression.sh

review-c246-ttl-recompression:
	bash scripts/review-c246-ttl-recompression.sh

stage-c246-ttl-recompression:
	bash scripts/stage-c246-ttl-recompression.sh

commit-c246-ttl-recompression:
	bash scripts/commit-c246-ttl-recompression.sh

push-c246-ttl-recompression:
	bash scripts/push-c246-ttl-recompression.sh

inspect-c245-scope:
	bash scripts/inspect-c245-scope.sh

test-c245-vertical-ttl-delete:
	bash scripts/test-c245-vertical-ttl-delete.sh

format-c245-vertical-ttl-delete:
	bash scripts/format-c245-vertical-ttl-delete.sh

race-c245-vertical-ttl-delete:
	bash scripts/race-c245-vertical-ttl-delete.sh

vet-c245-vertical-ttl-delete:
	bash scripts/vet-c245-vertical-ttl-delete.sh

benchmark-c245-vertical-ttl-delete:
	bash scripts/benchmark-c245-vertical-ttl-delete.sh

review-c245-vertical-ttl-delete:
	bash scripts/review-c245-vertical-ttl-delete.sh

stage-c245-vertical-ttl-delete:
	bash scripts/stage-c245-vertical-ttl-delete.sh

commit-c245-vertical-ttl-delete:
	bash scripts/commit-c245-vertical-ttl-delete.sh

push-c245-vertical-ttl-delete:
	bash scripts/push-c245-vertical-ttl-delete.sh

.PHONY: test-c242-parallel-restore
test-c242-parallel-restore:
	bash scripts/test-c242-parallel-restore.sh

.PHONY: format-c242-parallel-restore
format-c242-parallel-restore:
	bash scripts/format-c242-parallel-restore.sh

.PHONY: benchmark-c242-parallel-restore
benchmark-c242-parallel-restore:
	bash scripts/benchmark-c242-parallel-restore.sh

.PHONY: benchmark-c242-parallel-restore-long
benchmark-c242-parallel-restore-long:
	BENCHTIME=3s bash scripts/benchmark-c242-parallel-restore.sh

.PHONY: race-c242-parallel-restore
race-c242-parallel-restore:
	bash scripts/race-c242-parallel-restore.sh

.PHONY: vet-c242-parallel-restore
vet-c242-parallel-restore:
	bash scripts/vet-c242-parallel-restore.sh

.PHONY: test-c242-cli
test-c242-cli:
	bash scripts/test-c242-cli.sh

.PHONY: review-c242-parallel-restore
review-c242-parallel-restore:
	bash scripts/review-c242-parallel-restore.sh

.PHONY: test-c242-package
test-c242-package:
	bash scripts/test-c242-package.sh

.PHONY: stage-c242-parallel-restore
stage-c242-parallel-restore:
	bash scripts/stage-c242-parallel-restore.sh

.PHONY: commit-c242-parallel-restore
commit-c242-parallel-restore:
	bash scripts/commit-c242-parallel-restore.sh

.PHONY: push-c242-parallel-restore
push-c242-parallel-restore:
	bash scripts/push-c242-parallel-restore.sh

.PHONY: benchmark-c243-isolated
benchmark-c243-isolated:
	bash scripts/benchmark-c243-isolated.sh

.PHONY: test-c243-isolated
test-c243-isolated:
	bash scripts/test-c243-isolated.sh

.PHONY: format-c243-isolated
format-c243-isolated:
	bash scripts/format-c243-isolated.sh

test-c249-offset-inspection-package:
	bash scripts/test-c249-offset-inspection-package.sh

race-c249-offset-inspection:
	bash scripts/race-c249-offset-inspection.sh

vet-c249-offset-inspection:
	bash scripts/vet-c249-offset-inspection.sh

review-c249-offset-inspection:
	bash scripts/review-c249-offset-inspection.sh

stage-c249-offset-inspection:
	bash scripts/stage-c249-offset-inspection.sh

commit-c249-offset-inspection:
	bash scripts/commit-c249-offset-inspection.sh

push-c249-offset-inspection:
	bash scripts/push-c249-offset-inspection.sh

benchmark-c247-gorilla-codec:
	bash scripts/benchmark-c247-gorilla-codec.sh

race-c247-gorilla-codec:
	bash scripts/race-c247-gorilla-codec.sh




cleanup-hatrie-tmp-metadata:
	bash scripts/audit-hatrie-tmp.sh clean-metadata

cleanup-hatrie-tmp-after-test:
	bash ./scripts/cleanup-hatrie-build-tmp.sh verify
	bash ./scripts/cleanup-hatrie-tmp-safe.sh plan
	bash ./scripts/cleanup-hatrie-tmp-safe.sh apply
	bash ./scripts/audit-hatrie-tmp.sh clean-metadata
.PHONY: test-hatrie-tmp-cleanup
test-hatrie-tmp-cleanup:
	bash scripts/test-hatrie-tmp-cleanup.sh
.PHONY: stage-hatrie-tmp-cleanup
stage-hatrie-tmp-cleanup:
	bash scripts/stage-hatrie-tmp-cleanup.sh

.PHONY: commit-hatrie-tmp-cleanup
commit-hatrie-tmp-cleanup:
	bash scripts/commit-hatrie-tmp-cleanup.sh

.PHONY: push-hatrie-tmp-cleanup
push-hatrie-tmp-cleanup:
	bash scripts/push-hatrie-tmp-cleanup.sh
.PHONY: review-hatrie-tmp-cleanup
review-hatrie-tmp-cleanup:
	bash scripts/review-hatrie-tmp-cleanup.sh
.PHONY: inspect-inspiration-status
inspect-inspiration-status:
	bash scripts/inspect-inspiration-status.sh
.PHONY: inspect-tu14-vshard
inspect-tu14-vshard:
	bash scripts/inspect-tu14-vshard.sh
.PHONY: test-tu14-vshard
test-tu14-vshard:
	bash scripts/test-tu14-vshard.sh

benchmark-tu14-vshard:
	bash scripts/benchmark-tu14-vshard.sh

inspect-tu14-implementation:
	bash scripts/inspect-tu14-implementation.sh

format-tu14-vshard:
	bash scripts/format-tu14-vshard.sh

test-tu14-vshard-package:
	bash scripts/test-tu14-vshard-package.sh

race-tu14-vshard:
	bash scripts/race-tu14-vshard.sh

vet-tu14-vshard:
	bash scripts/vet-tu14-vshard.sh

stage-tu14-vshard:
	bash scripts/stage-tu14-vshard.sh

review-tu14-vshard:
	bash scripts/review-tu14-vshard.sh

commit-tu14-vshard:
	bash scripts/commit-tu14-vshard.sh

push-tu14-vshard:
	bash scripts/push-tu14-vshard.sh

test-tu04-runtime:
	bash scripts/test-tu04-runtime.sh

test-tu53-frontier:
	bash scripts/test-tu53-frontier.sh

test-tu54-sparse-index:
	bash scripts/test-tu54-sparse-index.sh

test-tu55-zone-map:
	bash scripts/test-tu55-zone-map.sh

format-tu55-zone-map:
	bash scripts/format-tu55-zone-map.sh

test-tu55-zone-map-package:
	bash scripts/test-tu55-zone-map-package.sh


race-tu55-zone-map:
	bash scripts/race-tu55-zone-map.sh

vet-tu55-zone-map:
	bash scripts/vet-tu55-zone-map.sh

benchmark-tu55-zone-map:
	bash scripts/benchmark-tu55-zone-map.sh

stage-tu55-zone-map:
	bash scripts/stage-tu55-zone-map.sh

review-tu55-zone-map:
	bash scripts/review-tu55-zone-map.sh

commit-tu55-zone-map:
	bash scripts/commit-tu55-zone-map.sh

push-tu55-zone-map:
	bash scripts/push-tu55-zone-map.sh

format-tu54-sparse-index:
	bash scripts/format-tu54-sparse-index.sh

test-tu54-sparse-index-package:
	bash scripts/test-tu54-sparse-index-package.sh

race-tu54-sparse-index:
	bash scripts/race-tu54-sparse-index.sh

vet-tu54-sparse-index:
	bash scripts/vet-tu54-sparse-index.sh

benchmark-tu54-sparse-index:
	bash scripts/benchmark-tu54-sparse-index.sh

stage-tu54-sparse-index:
	bash scripts/stage-tu54-sparse-index.sh

review-tu54-sparse-index:
	bash scripts/review-tu54-sparse-index.sh

commit-tu54-sparse-index:
	bash scripts/commit-tu54-sparse-index.sh

push-tu54-sparse-index:
	bash scripts/push-tu54-sparse-index.sh

format-tu53-frontier:
	bash scripts/format-tu53-frontier.sh

test-tu53-frontier-package:
	bash scripts/test-tu53-frontier-package.sh

race-tu53-frontier:
	bash scripts/race-tu53-frontier.sh

vet-tu53-frontier:
	bash scripts/vet-tu53-frontier.sh

benchmark-tu53-frontier:
	bash scripts/benchmark-tu53-frontier.sh

stage-tu53-frontier:
	bash scripts/stage-tu53-frontier.sh

review-tu53-frontier:
	bash scripts/review-tu53-frontier.sh

commit-tu53-frontier:
	bash scripts/commit-tu53-frontier.sh

push-tu53-frontier:
	bash scripts/push-tu53-frontier.sh

format-tu04-runtime:
	bash scripts/format-tu04-runtime.sh

test-tu04-runtime-package:
	bash scripts/test-tu04-runtime-package.sh

race-tu04-runtime:
	bash scripts/race-tu04-runtime.sh

vet-tu04-runtime:
	bash scripts/vet-tu04-runtime.sh

benchmark-tu04-runtime:
	bash scripts/benchmark-tu04-runtime.sh

stage-tu04-runtime:
	bash scripts/stage-tu04-runtime.sh

review-tu04-runtime:
	bash scripts/review-tu04-runtime.sh

commit-tu04-runtime:
	bash scripts/commit-tu04-runtime.sh

push-tu04-runtime:
	bash scripts/push-tu04-runtime.sh
audit-hatrie-tmp:
	bash scripts/audit-hatrie-tmp.sh
test-c244-isolated:
	bash scripts/test-c244-isolated.sh
format-c244-isolated:
	bash scripts/format-c244-isolated.sh
benchmark-c244-isolated:
	bash scripts/benchmark-c244-isolated.sh
stage-c244-local-cache-reuse:
	bash scripts/stage-c244-local-cache-reuse.sh

commit-c244-local-cache-reuse:
	bash scripts/commit-c244-local-cache-reuse.sh

push-c244-local-cache-reuse:
	bash scripts/push-c244-local-cache-reuse.sh
.PHONY: test-mz049-snapshot-export
test-mz049-snapshot-export:
	bash scripts/test-mz049-snapshot-export.sh
.PHONY: format-mz049-snapshot-export
format-mz049-snapshot-export:
	bash scripts/format-mz049-snapshot-export.sh
.PHONY: benchmark-mz049-snapshot-export
benchmark-mz049-snapshot-export:
	bash scripts/benchmark-mz049-snapshot-export.sh
.PHONY: race-mz049-snapshot-export
race-mz049-snapshot-export:
	bash scripts/race-mz049-snapshot-export.sh
.PHONY: verify-mz049-snapshot-export
verify-mz049-snapshot-export:
	bash scripts/verify-mz049-snapshot-export.sh

.PHONY: stage-mz049-snapshot-export
stage-mz049-snapshot-export:
	bash scripts/stage-mz049-snapshot-export.sh

.PHONY: commit-mz049-snapshot-export
commit-mz049-snapshot-export:
	bash scripts/commit-mz049-snapshot-export.sh

.PHONY: push-mz049-snapshot-export
push-mz049-snapshot-export:
	bash scripts/push-mz049-snapshot-export.sh


.PHONY: benchmark-tt037-audit-redaction
benchmark-tt037-audit-redaction:
	bash scripts/benchmark-tt037-audit-redaction.sh

.PHONY: test-tt037-audit-redaction
test-tt037-audit-redaction:
	bash scripts/test-tt037-audit-redaction.sh

.PHONY: format-tt037-audit-redaction
format-tt037-audit-redaction:
	bash scripts/format-tt037-audit-redaction.sh

.PHONY: race-tt037-audit-redaction
race-tt037-audit-redaction:
	bash scripts/race-tt037-audit-redaction.sh

.PHONY: verify-tt037-audit-redaction
verify-tt037-audit-redaction:
	bash scripts/verify-tt037-audit-redaction.sh
.PHONY: stage-tt037-audit-redaction
stage-tt037-audit-redaction:
	@bash scripts/stage-tt037-audit-redaction.sh

.PHONY: commit-tt037-audit-redaction
commit-tt037-audit-redaction:
	@bash scripts/commit-tt037-audit-redaction.sh

.PHONY: push-tt037-audit-redaction
push-tt037-audit-redaction:
	@bash scripts/push-tt037-audit-redaction.sh
.PHONY: inspect-inspiration-backlog
inspect-inspiration-backlog:
	@bash scripts/inspect-inspiration-backlog.sh

.PHONY: stage-mz050-timeline-branch
stage-mz050-timeline-branch:
	@bash scripts/stage-mz050-timeline-branch.sh

.PHONY: commit-mz050-timeline-branch
commit-mz050-timeline-branch:
	@bash scripts/commit-mz050-timeline-branch.sh

.PHONY: push-mz050-timeline-branch
push-mz050-timeline-branch:
	@bash scripts/push-mz050-timeline-branch.sh

.PHONY: inspect-open-inspiration-ideas
inspect-open-inspiration-ideas:
	@bash scripts/inspect-inspiration-backlog.sh open

.PHONY: benchmark-mz050-timeline-branch
benchmark-mz050-timeline-branch:
	@bash scripts/benchmark-mz050-timeline-branch.sh

.PHONY: test-mz050-timeline-branch
test-mz050-timeline-branch:
	@bash scripts/test-mz050-timeline-branch.sh

.PHONY: format-mz050-timeline-branch
format-mz050-timeline-branch:
	@bash scripts/format-mz050-timeline-branch.sh

.PHONY: race-mz050-timeline-branch
race-mz050-timeline-branch:
	@bash scripts/race-mz050-timeline-branch.sh

.PHONY: verify-mz050-timeline-branch
verify-mz050-timeline-branch:
	@bash scripts/verify-mz050-timeline-branch.sh
benchmark-mz046-frontier-cancellation-baseline:
	bash ./scripts/run-mz046-frontier-cancellation-benchmark.sh baseline
test-mz046-frontier-cancellation:
	bash ./scripts/test-mz046-frontier-cancellation.sh
benchmark-mz046-frontier-cancellation:
	bash ./scripts/run-mz046-frontier-cancellation-benchmark.sh final
format-mz046-frontier-cancellation:
	bash ./scripts/format-mz046-frontier-cancellation.sh

race-mz046-frontier-cancellation:
	bash ./scripts/race-mz046-frontier-cancellation.sh
verify-mz046-frontier-cancellation:
	bash ./scripts/verify-mz046-frontier-cancellation.sh
review-mz046-frontier-cancellation:
	bash ./scripts/review-mz046-frontier-cancellation.sh

stage-mz046-frontier-cancellation:
	bash ./scripts/stage-mz046-frontier-cancellation.sh

commit-mz046-frontier-cancellation:
	bash ./scripts/commit-mz046-frontier-cancellation.sh

push-mz046-frontier-cancellation:
	bash ./scripts/push-mz046-frontier-cancellation.sh
benchmark-mz047-session-routing-baseline:
	bash ./scripts/benchmark-mz047-session-routing-baseline.sh
test-mz047-session-routing:
	bash ./scripts/test-mz047-session-routing.sh
format-mz047-session-routing:
	bash ./scripts/format-mz047-session-routing.sh

benchmark-mz047-session-routing:
	bash ./scripts/run-mz047-session-routing-benchmark.sh final
race-mz047-session-routing:
	bash ./scripts/race-mz047-session-routing.sh

verify-mz047-session-routing:
	bash ./scripts/verify-mz047-session-routing.sh
review-mz047-session-routing:
	bash ./scripts/review-mz047-session-routing.sh

stage-mz047-session-routing:
	bash ./scripts/stage-mz047-session-routing.sh

commit-mz047-session-routing:
	bash ./scripts/commit-mz047-session-routing.sh

push-mz047-session-routing:
	bash ./scripts/push-mz047-session-routing.sh
.PHONY: benchmark-mz048-secret-rotation-baseline
benchmark-mz048-secret-rotation-baseline:
	bash ./scripts/benchmark-mz048-secret-rotation-baseline.sh

.PHONY: test-mz048-secret-rotation
test-mz048-secret-rotation:
	bash ./scripts/test-mz048-secret-rotation.sh

.PHONY: benchmark-mz048-secret-rotation
benchmark-mz048-secret-rotation:
	bash ./scripts/benchmark-mz048-secret-rotation.sh

.PHONY: benchmark-mz048-secret-rotation-inplace
benchmark-mz048-secret-rotation-inplace:
	bash ./scripts/run-mz048-secret-rotation-benchmark.sh inplace

.PHONY: format-mz048-secret-rotation
format-mz048-secret-rotation:
	bash ./scripts/format-mz048-secret-rotation.sh

.PHONY: race-mz048-secret-rotation
race-mz048-secret-rotation:
	bash ./scripts/race-mz048-secret-rotation.sh

.PHONY: verify-mz048-secret-rotation
verify-mz048-secret-rotation:
	bash ./scripts/verify-mz048-secret-rotation.sh

.PHONY: review-mz048-secret-rotation
review-mz048-secret-rotation:
	bash ./scripts/review-mz048-secret-rotation.sh

.PHONY: stage-mz048-secret-rotation
stage-mz048-secret-rotation:
	bash ./scripts/stage-mz048-secret-rotation.sh

.PHONY: commit-mz048-secret-rotation
commit-mz048-secret-rotation:
	bash ./scripts/commit-mz048-secret-rotation.sh

.PHONY: push-mz048-secret-rotation
push-mz048-secret-rotation:
	bash ./scripts/push-mz048-secret-rotation.sh

.PHONY: cleanup-go-build-preview
cleanup-go-build-preview:
	bash ./scripts/cleanup-go-build-preview.sh

.PHONY: cleanup-go-build
cleanup-go-build:
	bash ./scripts/cleanup-go-build.sh

.PHONY: test-cleanup-go-build
test-cleanup-go-build:
	bash ./scripts/test-cleanup-go-build.sh

.PHONY: review-cleanup-go-build
review-cleanup-go-build:
	bash ./scripts/review-cleanup-go-build.sh

.PHONY: stage-cleanup-go-build
stage-cleanup-go-build:
	bash ./scripts/stage-cleanup-go-build.sh

.PHONY: commit-cleanup-go-build
commit-cleanup-go-build:
	bash ./scripts/commit-cleanup-go-build.sh

.PHONY: push-cleanup-go-build
push-cleanup-go-build:
	bash ./scripts/push-cleanup-go-build.sh

.PHONY: benchmark-tt003-route-cache-baseline
benchmark-tt003-route-cache-baseline:
	bash ./scripts/benchmark-tt003-route-cache-baseline.sh

.PHONY: test-tt003-route-cache
test-tt003-route-cache:
	bash ./scripts/test-tt003-route-cache.sh

.PHONY: benchmark-tt003-route-cache
benchmark-tt003-route-cache:
	bash ./scripts/benchmark-tt003-route-cache.sh

.PHONY: format-tt003-route-cache
format-tt003-route-cache:
	bash ./scripts/format-tt003-route-cache.sh

.PHONY: race-tt003-route-cache
race-tt003-route-cache:
	bash ./scripts/race-tt003-route-cache.sh

.PHONY: verify-tt003-route-cache
verify-tt003-route-cache:
	bash ./scripts/verify-tt003-route-cache.sh

.PHONY: review-tt003-route-cache
review-tt003-route-cache:
	bash ./scripts/review-tt003-route-cache.sh

.PHONY: stage-tt003-route-cache
stage-tt003-route-cache:
	bash ./scripts/stage-tt003-route-cache.sh

.PHONY: commit-tt003-route-cache
commit-tt003-route-cache:
	bash ./scripts/commit-tt003-route-cache.sh

.PHONY: push-tt003-route-cache
push-tt003-route-cache:
	bash ./scripts/push-tt003-route-cache.sh
benchmark-ch014b-mutation-dependency-graph-baseline:
	bash ./scripts/benchmark-ch014b-mutation-dependency-graph-baseline.sh

test-ch014b-mutation-dependency-graph:
	bash ./scripts/test-ch014b-mutation-dependency-graph.sh

benchmark-ch014b-mutation-dependency-graph:
	bash ./scripts/benchmark-ch014b-mutation-dependency-graph.sh

format-ch014b-mutation-dependency-graph:
	bash ./scripts/format-ch014b-mutation-dependency-graph.sh

race-ch014b-mutation-dependency-graph:
	bash ./scripts/race-ch014b-mutation-dependency-graph.sh

verify-ch014b-mutation-dependency-graph:
	bash ./scripts/verify-ch014b-mutation-dependency-graph.sh
review-ch014b-mutation-dependency-graph:
	bash ./scripts/review-ch014b-mutation-dependency-graph.sh

stage-ch014b-mutation-dependency-graph:
	bash ./scripts/stage-ch014b-mutation-dependency-graph.sh

commit-ch014b-mutation-dependency-graph:
	bash ./scripts/commit-ch014b-mutation-dependency-graph.sh

push-ch014b-mutation-dependency-graph:
	bash ./scripts/push-ch014b-mutation-dependency-graph.sh

.PHONY: test-tt035-request-deadlines
test-tt035-request-deadlines:
	bash ./scripts/test-tt035-request-deadlines.sh

format-tt035-request-deadlines:
	bash ./scripts/format-tt035-request-deadlines.sh

benchmark-tt035-request-deadlines:
	bash ./scripts/benchmark-tt035-request-deadlines.sh

race-tt035-request-deadlines:
	bash ./scripts/race-tt035-request-deadlines.sh

review-tt035-request-deadlines:
	bash ./scripts/review-tt035-request-deadlines.sh

stage-tt035-request-deadlines:
	bash ./scripts/stage-tt035-request-deadlines.sh

commit-tt035-request-deadlines:
	bash ./scripts/commit-tt035-request-deadlines.sh

push-tt035-request-deadlines:
	bash ./scripts/push-tt035-request-deadlines.sh
.PHONY: test-ch045-map-subcolumns
test-ch045-map-subcolumns:
	bash scripts/test-ch045-map-subcolumns.sh
.PHONY: test-ch045-map-subcolumns-package
test-ch045-map-subcolumns-package:
	bash scripts/test-ch045-map-subcolumns-package.sh
.PHONY: race-ch045-map-subcolumns
race-ch045-map-subcolumns:
	bash scripts/race-ch045-map-subcolumns.sh
.PHONY: benchmark-ch045-map-subcolumns
benchmark-ch045-map-subcolumns:
	bash scripts/benchmark-ch045-map-subcolumns.sh
.PHONY: benchmark-ch045-map-subcolumns-nested
benchmark-ch045-map-subcolumns-nested:
	bash scripts/benchmark-ch045-map-subcolumns-nested.sh
.PHONY: format-ch045-map-subcolumns
format-ch045-map-subcolumns:
	bash scripts/format-ch045-map-subcolumns.sh
.PHONY: benchmark-ch045-map-subcolumns-top-level
benchmark-ch045-map-subcolumns-top-level:
	bash scripts/benchmark-ch045-map-subcolumns-top-level.sh
.PHONY: verify-ch045-map-subcolumns
verify-ch045-map-subcolumns:
	bash scripts/verify-ch045-map-subcolumns.sh
.PHONY: review-ch045-map-subcolumns
review-ch045-map-subcolumns:
	bash scripts/review-ch045-map-subcolumns.sh

.PHONY: verify-ledger-corrections
verify-ledger-corrections:
	bash scripts/verify-ledger-corrections.sh

.PHONY: stage-ledger-corrections
stage-ledger-corrections:
	bash scripts/stage-ledger-corrections.sh

.PHONY: commit-ledger-corrections
commit-ledger-corrections:
	bash scripts/commit-ledger-corrections.sh

.PHONY: push-ledger-corrections
push-ledger-corrections:
	bash scripts/push-ledger-corrections.sh

.PHONY: list-open-inspiration-ideas
.PHONY: inspect-ch046-wire-protocol
test-ch046-native-wire-protocol:
	bash scripts/ch046-native-wire-protocol.sh test

race-ch046-native-wire-protocol:
	bash scripts/ch046-native-wire-protocol.sh race

test-ch046-native-wire-protocol-package:
	bash scripts/ch046-native-wire-protocol.sh package

test-ch046-native-wire-protocol-cache-package:
	bash scripts/ch046-native-wire-protocol.sh cache-package

test-ch046-native-wire-protocol-size:
	bash scripts/ch046-native-wire-protocol.sh size

benchmark-ch046-native-wire-protocol:
	bash scripts/ch046-native-wire-protocol.sh benchmark

benchmark-ch046-native-wire-protocol-baseline:
	bash scripts/ch046-native-wire-protocol.sh baseline

format-ch046-native-wire-protocol:
	bash scripts/ch046-native-wire-protocol.sh format

verify-ch046-native-wire-protocol:
	bash scripts/verify-ch046-native-wire-protocol.sh

stage-ch046-native-wire-protocol:
	bash scripts/stage-ch046-native-wire-protocol.sh

commit-ch046-native-wire-protocol:
	bash scripts/commit-ch046-native-wire-protocol.sh

push-ch046-native-wire-protocol:
	bash scripts/push-ch046-native-wire-protocol.sh

.PHONY: test-mz028-adaptive-arrangement
test-mz028-adaptive-arrangement:
	bash scripts/mz028-adaptive-arrangement.sh test

.PHONY: race-mz028-adaptive-arrangement
race-mz028-adaptive-arrangement:
	bash scripts/mz028-adaptive-arrangement.sh race

.PHONY: test-mz028-adaptive-arrangement-aggregate
test-mz028-adaptive-arrangement-aggregate:
	bash scripts/mz028-adaptive-arrangement.sh aggregate

.PHONY: test-mz028-adaptive-arrangement-package
test-mz028-adaptive-arrangement-package:
	bash scripts/mz028-adaptive-arrangement.sh package

.PHONY: benchmark-mz028-adaptive-arrangement
benchmark-mz028-adaptive-arrangement:
	bash scripts/mz028-adaptive-arrangement.sh benchmark

.PHONY: format-mz028-adaptive-arrangement
format-mz028-adaptive-arrangement:
	bash scripts/mz028-adaptive-arrangement.sh format

.PHONY: verify-mz028-adaptive-arrangement
verify-mz028-adaptive-arrangement:
	bash scripts/verify-mz028-adaptive-arrangement.sh

.PHONY: stage-mz028-adaptive-arrangement
stage-mz028-adaptive-arrangement:
	bash scripts/stage-mz028-adaptive-arrangement.sh

.PHONY: commit-mz028-adaptive-arrangement
commit-mz028-adaptive-arrangement:
	bash scripts/commit-mz028-adaptive-arrangement.sh

.PHONY: push-mz028-adaptive-arrangement
push-mz028-adaptive-arrangement:
	bash scripts/push-mz028-adaptive-arrangement.sh





.PHONY: stage-ch045-map-subcolumns
stage-ch045-map-subcolumns:
	bash scripts/stage-ch045-map-subcolumns.sh
.PHONY: commit-ch045-map-subcolumns
commit-ch045-map-subcolumns:
	bash scripts/commit-ch045-map-subcolumns.sh
.PHONY: push-ch045-map-subcolumns
push-ch045-map-subcolumns:
	bash scripts/push-ch045-map-subcolumns.sh
benchmark-ch047-csv:
	@bash scripts/benchmark-ch047-csv.sh

test-ch047-csv:
	@bash scripts/test-ch047-csv.sh

format-ch047-csv:
	@bash scripts/format-ch047-csv.sh

race-ch047-csv:
	@bash scripts/race-ch047-csv.sh

stage-ch047-csv-parallel:
	@bash scripts/stage-ch047-csv-parallel.sh

commit-ch047-csv-parallel:
	@bash scripts/commit-ch047-csv-parallel.sh

push-ch047-csv-parallel:
	@bash scripts/push-ch047-csv-parallel.sh


format-ch024-part-catalog:
	@bash scripts/format-ch024-part-catalog.sh

test-ch024-part-catalog:
	@bash scripts/test-ch024-part-catalog.sh

test-ch024-package:
	@bash scripts/test-ch024-package.sh

benchmark-ch024-part-catalog:
	@bash scripts/benchmark-ch024-part-catalog.sh

race-ch024-part-catalog:
	@bash scripts/race-ch024-part-catalog.sh

stage-ch024-part-catalog:
	@bash scripts/stage-ch024-part-catalog.sh

commit-ch024-part-catalog:
	@bash scripts/commit-ch024-part-catalog.sh

push-ch024-part-catalog:
	@bash scripts/push-ch024-part-catalog.sh

inspect-ch019-replication:
	@bash scripts/inspect-ch019-replication.sh
.PHONY: format-ch019-replica-repair test-ch019-replica-repair test-ch019-replication-package benchmark-ch019-replica-repair race-ch019-replica-repair review-ch019 stage-ch019 commit-ch019 push-ch019

format-ch019-replica-repair:
	bash ./scripts/format-ch019-replica-repair.sh

test-ch019-replica-repair:
	bash ./scripts/test-ch019-replica-repair.sh

test-ch019-replication-package:
	bash ./scripts/test-ch019-replication-package.sh

benchmark-ch019-replica-repair:
	bash ./scripts/benchmark-ch019-replica-repair.sh

race-ch019-replica-repair:
	bash ./scripts/race-ch019-replica-repair.sh

review-ch019:
	bash ./scripts/review-ch019.sh

stage-ch019:
	bash ./scripts/stage-ch019.sh

commit-ch019:
	bash ./scripts/commit-ch019.sh

push-ch019:
	bash ./scripts/push-ch019.sh
.PHONY: test-c154-checkpoint
test-c154-checkpoint:
	bash scripts/test-c154-checkpoint.sh
.PHONY: format-c154-checkpoint
format-c154-checkpoint:
	bash scripts/format-c154-checkpoint.sh
.PHONY: benchmark-c154-checkpoint
benchmark-c154-checkpoint:
	bash scripts/benchmark-c154-checkpoint.sh

.PHONY: test-c154-schema-package
test-c154-schema-package:
	bash scripts/test-c154-schema-package.sh

.PHONY: race-c154-checkpoint
race-c154-checkpoint:
	bash scripts/race-c154-checkpoint.sh

.PHONY: vet-c154-checkpoint
vet-c154-checkpoint:
	bash scripts/vet-c154-checkpoint.sh

.PHONY: stage-c154-checkpoint
stage-c154-checkpoint:
	bash scripts/stage-c154-checkpoint.sh

.PHONY: commit-c154-checkpoint
commit-c154-checkpoint:
	bash scripts/commit-c154-checkpoint.sh

.PHONY: push-c154-checkpoint
push-c154-checkpoint:
	bash scripts/push-c154-checkpoint.sh
.PHONY: test-ch026-compaction-selector
test-ch026-compaction-selector:
	bash scripts/test-ch026-compaction-selector.sh

.PHONY: format-ch026-compaction-selector
format-ch026-compaction-selector:
	bash scripts/format-ch026-compaction-selector.sh

.PHONY: benchmark-ch026-compaction-selector
benchmark-ch026-compaction-selector:
	bash scripts/benchmark-ch026-compaction-selector.sh

.PHONY: test-ch026-compaction-package
test-ch026-compaction-package:
	bash scripts/test-ch026-compaction-package.sh

.PHONY: race-ch026-compaction-selector
race-ch026-compaction-selector:
	bash scripts/race-ch026-compaction-selector.sh

.PHONY: vet-ch026-compaction-selector
vet-ch026-compaction-selector:
	bash scripts/vet-ch026-compaction-selector.sh

.PHONY: stage-ch026-compaction-selector
stage-ch026-compaction-selector:
	bash scripts/stage-ch026-compaction-selector.sh

.PHONY: commit-ch026-compaction-selector
commit-ch026-compaction-selector:
	bash scripts/commit-ch026-compaction-selector.sh

.PHONY: push-ch026-compaction-selector
push-ch026-compaction-selector:
	bash scripts/push-ch026-compaction-selector.sh

.PHONY: test-ch042-storage-sample
test-ch042-storage-sample:
	bash scripts/test-ch042-storage-sample.sh

.PHONY: format-ch042-storage-sample
format-ch042-storage-sample:
	bash scripts/format-ch042-storage-sample.sh

.PHONY: benchmark-ch042-storage-sample-before
benchmark-ch042-storage-sample-before:
	bash scripts/benchmark-ch042-storage-sample-before.sh

.PHONY: benchmark-ch042-storage-sample
benchmark-ch042-storage-sample:
	bash scripts/benchmark-ch042-storage-sample.sh

.PHONY: test-ch042-sql-package
test-ch042-sql-package:
	bash scripts/test-ch042-sql-package.sh

.PHONY: race-ch042-storage-sample
race-ch042-storage-sample:
	bash scripts/race-ch042-storage-sample.sh

.PHONY: vet-ch042-storage-sample
vet-ch042-storage-sample:
	bash scripts/vet-ch042-storage-sample.sh

.PHONY: test-ch042-sampling-compat
test-ch042-sampling-compat:
	bash scripts/test-ch042-sampling-compat.sh

.PHONY: stage-ch042-storage-sample
stage-ch042-storage-sample:
	bash scripts/stage-ch042-storage-sample.sh

.PHONY: commit-ch042-storage-sample
commit-ch042-storage-sample:
	bash scripts/commit-ch042-storage-sample.sh

.PHONY: push-ch042-storage-sample
push-ch042-storage-sample:
	bash scripts/push-ch042-storage-sample.sh
.PHONY: test-ch037-left-array-join
test-ch037-left-array-join:
	bash scripts/test-ch037-left-array-join.sh

.PHONY: format-ch037-left-array-join
format-ch037-left-array-join:
	bash scripts/format-ch037-left-array-join.sh

.PHONY: benchmark-ch037-left-array-join-before
benchmark-ch037-left-array-join-before:
	bash scripts/benchmark-ch037-left-array-join-before.sh

.PHONY: benchmark-ch037-left-array-join
benchmark-ch037-left-array-join:
	bash scripts/benchmark-ch037-left-array-join.sh

.PHONY: test-ch037-sql-package
test-ch037-sql-package:
	bash scripts/test-ch037-sql-package.sh

.PHONY: race-ch037-left-array-join
race-ch037-left-array-join:
	bash scripts/race-ch037-left-array-join.sh

.PHONY: vet-ch037-left-array-join
vet-ch037-left-array-join:
	bash scripts/vet-ch037-left-array-join.sh

.PHONY: stage-ch037-left-array-join
stage-ch037-left-array-join:
	bash scripts/stage-ch037-left-array-join.sh

.PHONY: commit-ch037-left-array-join
commit-ch037-left-array-join:
	bash scripts/commit-ch037-left-array-join.sh

.PHONY: push-ch037-left-array-join
push-ch037-left-array-join:
	bash scripts/push-ch037-left-array-join.sh
test-tt028-upsert:
	bash scripts/test-tt028-upsert.sh

benchmark-tt028-before:
	bash scripts/benchmark-tt028-before.sh

format-tt028-upsert:
	bash scripts/format-tt028-upsert.sh

benchmark-tt028-upsert:
	bash scripts/benchmark-tt028-upsert.sh

test-tt028-package:
	bash scripts/test-tt028-package.sh

race-tt028-upsert:
	bash scripts/race-tt028-upsert.sh

vet-tt028-upsert:
	bash scripts/vet-tt028-upsert.sh

review-tt028-upsert:
	bash scripts/review-tt028-upsert.sh

stage-tt028-upsert:
	bash scripts/stage-tt028-upsert.sh

commit-tt028-upsert:
	bash scripts/commit-tt028-upsert.sh

push-tt028-upsert:
	bash scripts/push-tt028-upsert.sh

inspect-open-ideas:
	bash scripts/inspect-open-ideas.sh OPEN


test-ch046-compression:
	bash scripts/test-ch046-compression.sh

benchmark-ch046-before:
	bash scripts/benchmark-ch046-before.sh

test-tt021-mutable:
	bash scripts/test-tt021-mutable.sh

format-tt021-mutable:
	bash scripts/format-tt021-mutable.sh

benchmark-tt021-mutable-before:
	bash scripts/benchmark-tt021-mutable-before.sh

benchmark-tt021-mutable:
	bash scripts/benchmark-tt021-mutable.sh

test-tt021-package:
	bash scripts/test-tt021-package.sh

test-tt021-parent-package:
	bash scripts/test-tt021-parent-package.sh

race-tt021-mutable:
	bash scripts/race-tt021-mutable.sh

vet-tt021-mutable:
	bash scripts/vet-tt021-mutable.sh

review-tt021-mutable:
	bash scripts/review-tt021-mutable.sh

stage-tt021-mutable:
	bash scripts/stage-tt021-mutable.sh

commit-tt021-mutable:
	bash scripts/commit-tt021-mutable.sh

push-tt021-mutable:
	bash scripts/push-tt021-mutable.sh

.PHONY: format-ch046-compression

format-ch046-compression:
	bash scripts/format-ch046-compression.sh

.PHONY: benchmark-ch046-after

benchmark-ch046-after:
	bash scripts/benchmark-ch046-after.sh

.PHONY: test-ch046-package race-ch046-compression vet-ch046-compression review-ch046-compression stage-ch046-compression commit-ch046-compression push-ch046-compression

.PHONY: inspect-mz026

.PHONY: inspect-mz026-tail

.PHONY: inspect-mz026-dictionary

.PHONY: inspect-mz026-probe

.PHONY: inspect-mz026-bench

.PHONY: test-mz026-adaptive-red benchmark-mz026-before

.PHONY: format-mz026-adaptive

format-mz026-adaptive:
	bash scripts/format-mz026-adaptive.sh

test-mz026-adaptive:
	bash scripts/test-mz026-adaptive.sh

test-mz026-package:
	bash scripts/test-mz026-package.sh

race-mz026-adaptive:
	bash scripts/race-mz026-adaptive.sh

vet-mz026-adaptive:
	bash scripts/vet-mz026-adaptive.sh

review-mz026-adaptive:
	bash scripts/review-mz026-adaptive.sh

status-mz026-adaptive:
	bash scripts/status-mz026-adaptive.sh

stage-mz026-adaptive:
	bash scripts/stage-mz026-adaptive.sh

commit-mz026-adaptive:
	bash scripts/commit-mz026-adaptive.sh

push-mz026-adaptive:
	bash scripts/push-mz026-adaptive.sh

benchmark-mz026-before:
	bash scripts/benchmark-mz026-before.sh



race-ch046-compression:
	bash scripts/race-ch046-compression.sh

vet-ch046-compression:
	bash scripts/vet-ch046-compression.sh

review-ch046-compression:
	bash scripts/review-ch046-compression.sh

stage-ch046-compression:
	bash scripts/stage-ch046-compression.sh

commit-ch046-compression:
	bash scripts/commit-ch046-compression.sh

push-ch046-compression:
	bash scripts/push-ch046-compression.sh
benchmark-mz026-adaptive:
	bash scripts/benchmark-mz026-after.sh
.PHONY: test-chg34-mutation-control
test-chg34-mutation-control:
	bash scripts/test-chg34-mutation-control.sh
.PHONY: format-chg34-mutation-control test-chg34-mutation-control-package race-chg34-mutation-control vet-chg34-mutation-control bench-chg34-mutation-control
format-chg34-mutation-control:
	bash scripts/format-chg34-mutation-control.sh

test-chg34-mutation-control-package:
	bash scripts/test-chg34-mutation-control-package.sh

race-chg34-mutation-control:
	bash scripts/race-chg34-mutation-control.sh

vet-chg34-mutation-control:
	bash scripts/vet-chg34-mutation-control.sh

bench-chg34-mutation-control:
	bash scripts/bench-chg34-mutation-control.sh
.PHONY: commit-chg34-mutation-control push-chg34-mutation-control
commit-chg34-mutation-control:
	bash scripts/commit-chg34-mutation-control.sh

push-chg34-mutation-control:
	bash scripts/push-chg34-mutation-control.sh
.PHONY: benchmark-chg44

benchmark-chg44:
	bash ./scripts/benchmark-chg44.sh

.PHONY: benchmark-chg44-exporter

benchmark-chg44-exporter:
	bash ./scripts/benchmark-chg44-exporter.sh
.PHONY: test-chg44-exporter

test-chg44-exporter:
	bash ./scripts/test-chg44-exporter.sh

.PHONY: test-chg44-package race-chg44 vet-chg44

test-chg44-package:
	bash ./scripts/test-chg44-package.sh

race-chg44:
	bash ./scripts/race-chg44.sh

vet-chg44:
	bash ./scripts/vet-chg44.sh

.PHONY: format-chg44

format-chg44:
	bash ./scripts/format-chg44.sh
.PHONY: verify-chg44-docs
verify-chg44-docs:
	bash ./scripts/verify-chg44-docs.sh
.PHONY: commit-chg44 push-chg44

commit-chg44:
	bash ./scripts/commit-chg44.sh

push-chg44:
	bash ./scripts/push-chg44.sh
.PHONY: test-chg45
test-chg45:
	bash ./scripts/test-chg45.sh

.PHONY: benchmark-chg45-baseline
benchmark-chg45-baseline:
	bash ./scripts/benchmark-chg45-baseline.sh

.PHONY: benchmark-chg45
benchmark-chg45:
	bash ./scripts/benchmark-chg45.sh

.PHONY: format-chg45
format-chg45:
	bash ./scripts/format-chg45.sh

.PHONY: test-chg45-related race-chg45 vet-chg45
test-chg45-related:
	bash ./scripts/test-chg45-related.sh

race-chg45:
	bash ./scripts/race-chg45.sh

vet-chg45:
	bash ./scripts/vet-chg45.sh

.PHONY: verify-chg45-docs
verify-chg45-docs:
	bash ./scripts/verify-chg45-docs.sh

.PHONY: test-chg45-package
test-chg45-package:
	bash ./scripts/test-chg45-package.sh

.PHONY: commit-chg45 push-chg45
commit-chg45:
	bash ./scripts/commit-chg45.sh

push-chg45:
	bash ./scripts/push-chg45.sh
.PHONY: test-c238

test-c238:
	@bash scripts/test-c238.sh
.PHONY: format-c238

format-c238:
	@bash scripts/format-c238.sh
.PHONY: test-c238-related test-c238-package race-c238 vet-c238 verify-c238-docs benchmark-c238 commit-c238 push-c238

test-c238-related:
	@bash scripts/test-c238-related.sh

test-c238-package:
	@bash scripts/test-c238-package.sh

race-c238:
	@bash scripts/race-c238.sh

vet-c238:
	@bash scripts/vet-c238.sh

verify-c238-docs:
	@bash scripts/verify-c238-docs.sh

benchmark-c238:
	@bash scripts/benchmark-c238.sh

commit-c238:
	@bash scripts/commit-c238.sh

push-c238:
	@bash scripts/push-c238.sh
.PHONY: benchmark-c239

benchmark-c239:
	@bash scripts/benchmark-c239.sh

.PHONY: test-c239-package

test-c239-package:
	@bash scripts/test-c239-package.sh

.PHONY: race-c239

race-c239:
	@bash scripts/race-c239.sh

.PHONY: vet-c239

vet-c239:
	@bash scripts/vet-c239.sh

.PHONY: verify-c239-docs

verify-c239-docs:
	@bash scripts/verify-c239-docs.sh

.PHONY: commit-c239

commit-c239:
	@bash scripts/commit-c239.sh

.PHONY: push-c239

push-c239:
	@bash scripts/push-c239.sh
.PHONY: test-c239

test-c239:
	@bash scripts/test-c239.sh
.PHONY: format-c239

format-c239:
	@bash scripts/format-c239.sh
.PHONY: show-c240-context

show-c240-context:
	@bash scripts/show-c240-context.sh

.PHONY: show-c240-focus

show-c240-focus:
	@bash scripts/show-c240-focus.sh
.PHONY: test-c240
test-c240:
	@bash scripts/test-c240.sh
.PHONY: format-c240
format-c240:
	@bash scripts/format-c240.sh
.PHONY: benchmark-c240
benchmark-c240:
	@bash scripts/benchmark-c240.sh
.PHONY: verify-c240-docs
verify-c240-docs:
	@bash scripts/verify-c240-docs.sh
.PHONY: test-c240-package
test-c240-package:
	@bash scripts/test-c240-package.sh

.PHONY: race-c240
race-c240:
	@bash scripts/race-c240.sh

.PHONY: vet-c240
vet-c240:
	@bash scripts/vet-c240.sh

.PHONY: status-c240
status-c240:
	@bash scripts/status-c240.sh
.PHONY: commit-c240
commit-c240:
	@bash scripts/commit-c240.sh
.PHONY: push-c240
push-c240:
	@bash scripts/push-c240.sh
.PHONY: test-c241
test-c241:
	@bash scripts/test-c241.sh

.PHONY: format-c241
format-c241:
	@bash scripts/format-c241.sh

.PHONY: benchmark-c241
benchmark-c241:
	@bash scripts/benchmark-c241.sh

.PHONY: test-c241-package
test-c241-package:
	@bash scripts/test-c241-package.sh

.PHONY: race-c241
race-c241:
	@bash scripts/race-c241.sh

.PHONY: vet-c241
vet-c241:
	@bash scripts/vet-c241.sh

.PHONY: verify-c241-docs
verify-c241-docs:
	@bash scripts/verify-c241-docs.sh

.PHONY: status-c241
status-c241:
	@bash scripts/status-c241.sh

.PHONY: commit-c241
commit-c241:
	@bash scripts/commit-c241.sh

.PHONY: push-c241
push-c241:
	@bash scripts/push-c241.sh
.PHONY: benchmark-c235
benchmark-c235:
	@bash scripts/benchmark-c235.sh

.PHONY: test-c235
test-c235:
	@bash scripts/test-c235.sh
.PHONY: format-c235
format-c235:
	@bash scripts/verify-c235.sh format
.PHONY: test-c235-package
test-c235-package:
	@bash scripts/verify-c235.sh package
.PHONY: race-c235
race-c235:
	@bash scripts/verify-c235.sh race
.PHONY: vet-c235
vet-c235:
	@bash scripts/verify-c235.sh vet
.PHONY: docs-c235
docs-c235:
	@bash scripts/verify-c235.sh docs
.PHONY: status-c235
status-c235:
	@bash scripts/status-c235.sh
.PHONY: commit-c235
commit-c235:
	@bash scripts/commit-c235.sh
.PHONY: push-c235
push-c235:
	@bash scripts/push-c235.sh
.PHONY: test-c237
test-c237:
	@bash scripts/run-c237.sh test

.PHONY: benchmark-c237
benchmark-c237:
	@bash scripts/run-c237.sh benchmark

.PHONY: format-c237
format-c237:
	@bash scripts/run-c237.sh format

.PHONY: test-c237-package
test-c237-package:
	@bash scripts/run-c237.sh test-package

.PHONY: race-c237
race-c237:
	@bash scripts/run-c237.sh race

.PHONY: vet-c237
vet-c237:
	@bash scripts/run-c237.sh vet

.PHONY: docs-c237
docs-c237:
	@bash scripts/run-c237.sh docs

.PHONY: status-c237
status-c237:
	@bash scripts/run-c237.sh status

.PHONY: commit-c237
commit-c237:
	@bash scripts/run-c237.sh commit

.PHONY: push-c237
push-c237:
	@bash scripts/run-c237.sh push
.PHONY: test-chu14
test-chu14:
	bash ./scripts/test-chu14.sh test

.PHONY: benchmark-chu14
benchmark-chu14:
	bash ./scripts/test-chu14.sh benchmark

.PHONY: format-chu14
format-chu14:
	bash ./scripts/format-chu14.sh

.PHONY: verify-chu14
verify-chu14:
	bash ./scripts/test-chu14.sh verify

.PHONY: test-chu14-package
test-chu14-package:
	bash ./scripts/test-chu14.sh package

.PHONY: commit-chu14
commit-chu14:
	bash ./scripts/commit-chu14.sh

.PHONY: push-chu14
push-chu14:
	bash ./scripts/push-chu14.sh
.PHONY: test-mu034
test-mu034:
	bash ./scripts/test-mu034.sh

.PHONY: test-mu034-package
test-mu034-package:
	bash ./scripts/test-mu034-package.sh

.PHONY: test-mu034-repo
test-mu034-repo:
	bash ./scripts/test-mu034-repo.sh

.PHONY: format-mu034
format-mu034:
	bash ./scripts/format-mu034.sh

.PHONY: benchmark-mu034
benchmark-mu034:
	bash ./scripts/benchmark-mu034.sh

.PHONY: race-mu034
race-mu034:
	bash ./scripts/race-mu034.sh

.PHONY: vet-mu034
vet-mu034:
	bash ./scripts/vet-mu034.sh


.PHONY: commit-mu034
commit-mu034:
	bash ./scripts/commit-mu034.sh

.PHONY: push-mu034
push-mu034:
	bash ./scripts/push-mu034.sh
.PHONY: test-mu035
test-mu035:
	bash scripts/test-mu035.sh

.PHONY: format-mu035
format-mu035:
	bash scripts/format-mu035.sh

.PHONY: race-mu035
race-mu035:
	bash scripts/race-mu035.sh

.PHONY: vet-mu035
vet-mu035:
	bash scripts/vet-mu035.sh

.PHONY: benchmark-mu035
benchmark-mu035:
	bash scripts/benchmark-mu035.sh

.PHONY: test-mu035-package
test-mu035-package:
	bash scripts/test-mu035-package.sh

.PHONY: commit-mu035
commit-mu035:
	bash scripts/commit-mu035.sh

.PHONY: push-mu035
push-mu035:
	bash scripts/push-mu035.sh
.PHONY: test-mu036
test-mu036:
	bash scripts/test-mu036.sh

.PHONY: format-mu036
format-mu036:
	bash scripts/format-mu036.sh

.PHONY: benchmark-mu036
benchmark-mu036:
	bash scripts/benchmark-mu036.sh

.PHONY: race-mu036
race-mu036:
	bash scripts/race-mu036.sh

.PHONY: vet-mu036
vet-mu036:
	bash scripts/vet-mu036.sh

.PHONY: test-mu036-package
test-mu036-package:
	bash scripts/test-mu036-package.sh

.PHONY: commit-mu036
commit-mu036:
	bash scripts/commit-mu036.sh

.PHONY: push-mu036
push-mu036:
	bash scripts/push-mu036.sh
test-m038:
	@bash scripts/test-m038.sh
format-m038:
	@bash scripts/format-m038.sh
test-m038-package:
	@bash scripts/test-m038-package.sh

race-m038:
	@bash scripts/race-m038.sh

vet-m038:
	@bash scripts/vet-m038.sh
benchmark-m038:
	@bash scripts/benchmark-m038.sh

commit-m038:
	@bash scripts/commit-m038.sh
test-m039:
	@bash scripts/test-m039.sh

format-m039:
	@bash scripts/format-m039.sh

benchmark-m039:
	@bash scripts/benchmark-m039.sh

test-m039-package:
	@bash scripts/test-m039-package.sh

race-m039:
	@bash scripts/race-m039.sh

vet-m039:
	@bash scripts/vet-m039.sh

commit-m039:
	@bash scripts/commit-m039.sh
.PHONY: format-m040
format-m040:
	bash scripts/format-m040.sh

.PHONY: test-m040
test-m040:
	bash scripts/test-m040.sh

.PHONY: benchmark-m040
benchmark-m040:
	bash scripts/benchmark-m040.sh

.PHONY: race-m040
race-m040:
	bash scripts/race-m040.sh

.PHONY: vet-m040
vet-m040:
	bash scripts/vet-m040.sh

.PHONY: commit-m040
commit-m040:
	bash scripts/commit-m040.sh

.PHONY: push-m040
push-m040:
	bash scripts/push-m040.sh
.PHONY: inspect-m041
.PHONY: test-m041-mu05
test-m041-mu05:
	bash ./scripts/test-m041-mu05.sh

.PHONY: format-m041
format-m041:
	bash ./scripts/format-m041.sh

.PHONY: benchmark-m041-mu05
benchmark-m041-mu05:
	bash ./scripts/benchmark-m041-mu05.sh

.PHONY: status-m041
status-m041:
	bash ./scripts/status-m041.sh

.PHONY: test-m041-package
test-m041-package:
	bash ./scripts/test-m041-package.sh

.PHONY: test-m041-all
test-m041-all:
	bash ./scripts/test-m041-all.sh

.PHONY: race-m041-mu05
race-m041-mu05:
	bash ./scripts/race-m041-mu05.sh

.PHONY: vet-m041-mu05
vet-m041-mu05:
	bash ./scripts/vet-m041-mu05.sh

.PHONY: commit-m041
commit-m041:
	bash ./scripts/commit-m041.sh

.PHONY: push-m041
push-m041:
	bash ./scripts/push-m041.sh
format-tu05-m042:
	bash ./scripts/format-tu05-m042.sh

test-tu05-m042:
	bash ./scripts/test-tu05-m042.sh

benchmark-tu05-m042-baseline:
	bash ./scripts/benchmark-tu05-m042-baseline.sh

benchmark-tu05-m042:
	bash ./scripts/benchmark-tu05-m042.sh

test-tu05-package-m042:
	bash ./scripts/test-tu05-package-m042.sh

race-tu05-m042:
	bash ./scripts/race-tu05-m042.sh

vet-tu05-m042:
	bash ./scripts/vet-tu05-m042.sh

status-tu05-m042:
	bash ./scripts/status-tu05-m042.sh

commit-tu05-m042:
	bash ./scripts/commit-tu05-m042.sh

push-tu05-m042:
	bash ./scripts/push-tu05-m042.sh
format-mu031-m043:
	bash ./scripts/format-mu031-m043.sh

test-mu031-m043:
	bash ./scripts/test-mu031-m043.sh

benchmark-mu031-m043-baseline:
	bash ./scripts/benchmark-mu031-m043-baseline.sh

benchmark-mu031-m043:
	bash ./scripts/benchmark-mu031-m043.sh
.PHONY: test-mu031-package-m043
test-mu031-package-m043:
	bash ./scripts/test-mu031-package-m043.sh

.PHONY: race-mu031-m043
race-mu031-m043:
	bash ./scripts/race-mu031-m043.sh

.PHONY: vet-mu031-m043
vet-mu031-m043:
	bash ./scripts/vet-mu031-m043.sh

.PHONY: test-all-mu031-m043
test-all-mu031-m043:
	bash ./scripts/test-all-mu031-m043.sh

.PHONY: commit-mu031-m043
commit-mu031-m043:
	bash ./scripts/commit-mu031-m043.sh

.PHONY: push-mu031-m043
push-mu031-m043:
	bash ./scripts/push-mu031-m043.sh
.PHONY: test-chu14-runtime-filter
test-chu14-runtime-filter:
	bash ./scripts/test-chu14-runtime-filter.sh

.PHONY: benchmark-chu14-runtime-filter
benchmark-chu14-runtime-filter:
	bash ./scripts/benchmark-chu14-runtime-filter.sh

.PHONY: format-chu14-runtime-filter
format-chu14-runtime-filter:
	bash ./scripts/format-chu14-runtime-filter.sh

.PHONY: test-chu14-sql-package
test-chu14-sql-package:
	bash ./scripts/test-chu14-sql-package.sh

.PHONY: race-chu14-sql-package
race-chu14-sql-package:
	bash ./scripts/race-chu14-sql-package.sh

.PHONY: vet-chu14-sql-package
vet-chu14-sql-package:
	bash ./scripts/vet-chu14-sql-package.sh

.PHONY: stage-chu14-runtime-filter
stage-chu14-runtime-filter:
	bash ./scripts/stage-chu14-runtime-filter.sh

.PHONY: commit-chu14-runtime-filter
commit-chu14-runtime-filter:
	bash ./scripts/commit-chu14-runtime-filter.sh

.PHONY: push-chu14-runtime-filter
push-chu14-runtime-filter:
	bash ./scripts/push-chu14-runtime-filter.sh
.PHONY: test-m045-udf-fastpath
test-m045-udf-fastpath:
	bash ./scripts/test-m045-udf-fastpath.sh

.PHONY: benchmark-m045-udf-fastpath
benchmark-m045-udf-fastpath:
	bash ./scripts/benchmark-m045-udf-fastpath.sh

.PHONY: race-m045-udf-fastpath
race-m045-udf-fastpath:
	bash ./scripts/race-m045-udf-fastpath.sh

.PHONY: vet-m045-udf-fastpath
vet-m045-udf-fastpath:
	bash ./scripts/vet-m045-udf-fastpath.sh

.PHONY: verify-m045-udf-fastpath
verify-m045-udf-fastpath:
	bash ./scripts/verify-m045-udf-fastpath.sh

.PHONY: stage-m045
stage-m045:
	bash ./scripts/deliver-m045.sh stage

.PHONY: commit-m045
commit-m045:
	bash ./scripts/deliver-m045.sh commit

.PHONY: push-m045
push-m045:
	bash ./scripts/deliver-m045.sh push
.PHONY: verify-m046-docs
verify-m046-docs:
	bash ./scripts/verify-m046-docs.sh

.PHONY: deliver-m046
deliver-m046:
	bash ./scripts/deliver-m046.sh
.PHONY: test-m046-json-topn
test-m046-json-topn:
	bash ./scripts/test-m046-json-topn.sh

.PHONY: benchmark-m046-json-topn
benchmark-m046-json-topn:
	bash ./scripts/benchmark-m046-json-topn.sh

.PHONY: test-m046-json-regression
test-m046-json-regression:
	bash ./scripts/test-m046-json-regression.sh

.PHONY: race-m046-json-topn
race-m046-json-topn:
	bash ./scripts/race-m046-json-topn.sh

.PHONY: vet-m046-json-topn
vet-m046-json-topn:
	bash ./scripts/vet-m046-json-topn.sh

.PHONY: test-m046-package
test-m046-package:
	bash ./scripts/test-m046-package.sh
.PHONY: format-m047
format-m047:
	bash ./scripts/format-m047.sh

.PHONY: test-m047
test-m047:
	bash ./scripts/test-m047.sh

.PHONY: benchmark-m047
benchmark-m047:
	bash ./scripts/benchmark-m047.sh

.PHONY: test-m047-package
test-m047-package:
	bash ./scripts/test-m047-package.sh

.PHONY: race-m047
race-m047:
	bash ./scripts/race-m047.sh

.PHONY: vet-m047
vet-m047:
	bash ./scripts/vet-m047.sh

.PHONY: verify-m047-docs
verify-m047-docs:
	bash ./scripts/verify-m047-docs.sh

.PHONY: verify-m047-diff
verify-m047-diff:
	bash ./scripts/verify-m047-diff.sh

.PHONY: deliver-m047
deliver-m047:
	bash ./scripts/deliver-m047.sh
.PHONY: benchmark-m048-baseline
benchmark-m048-baseline:
	bash scripts/benchmark-m048-baseline.sh

.PHONY: test-m048-codec
test-m048-codec:
	bash scripts/test-m048-codec.sh

.PHONY: benchmark-m048-codec
benchmark-m048-codec:
	bash scripts/benchmark-m048-codec.sh
.PHONY: format-m048
format-m048:
	bash scripts/format-m048.sh

.PHONY: test-m048-package
test-m048-package:
	bash scripts/test-m048-package.sh

.PHONY: race-m048
race-m048:
	bash scripts/race-m048.sh

.PHONY: vet-m048
vet-m048:
	bash scripts/vet-m048.sh

.PHONY: verify-m048-docs
verify-m048-docs:
	bash scripts/verify-m048-docs.sh

.PHONY: diffcheck-m048
diffcheck-m048:
	bash scripts/diffcheck-m048.sh

.PHONY: deliver-m048
deliver-m048:
	bash scripts/deliver-m048.sh

.PHONY: show-m048-targets
show-m048-targets:
	bash scripts/show-m048-targets.sh
.PHONY: test-m049-compiled-cache
test-m049-compiled-cache:
	bash scripts/test-m049-compiled-cache.sh
.PHONY: benchmark-m049-compiled-cache
benchmark-m049-compiled-cache:
	bash scripts/benchmark-m049-compiled-cache.sh
.PHONY: format-m049-compiled-cache
format-m049-compiled-cache:
	bash scripts/format-m049-compiled-cache.sh

.PHONY: test-m049-sql-package
test-m049-sql-package:
	bash scripts/test-m049-sql-package.sh

.PHONY: race-m049-sql-package
race-m049-sql-package:
	bash scripts/race-m049-sql-package.sh

.PHONY: vet-m049-sql-package
vet-m049-sql-package:
	bash scripts/vet-m049-sql-package.sh

.PHONY: verify-m049-docs
verify-m049-docs:
	bash scripts/verify-m049-docs.sh

.PHONY: test-m049-all
test-m049-all:
	bash scripts/test-m049-all.sh

.PHONY: diffcheck-m049
diffcheck-m049:
	bash scripts/diffcheck-m049.sh

.PHONY: deliver-m049
deliver-m049:
	bash scripts/deliver-m049.sh
.PHONY: inspect-open-ideas

inspect-open-ideas:
	bash scripts/inspect-open-ideas.sh

list-next-benchmarks:
	bash scripts/list-next-benchmarks.sh

test-next-ch041:
	bash scripts/test-ch041-grouping-plan.sh

benchmark-next-ch041-before:
	bash scripts/benchmark-ch041-before.sh

benchmark-next-ch041-after:
	bash scripts/benchmark-ch041-after.sh

audit-next-engine-idea:
	bash scripts/audit-next-engine-idea.sh


test-mz028-batched-merge:
	bash scripts/test-mz028-batched-merge.sh

benchmark-mz028-batched-merge:
	bash scripts/benchmark-mz028-batched-merge.sh

test-mz028-adaptive-arrangement:
	bash scripts/test-mz028-adaptive-arrangement.sh

format-mz028-adaptive-arrangement:
	bash scripts/format-mz028-adaptive-arrangement.sh

test-mz028-package:
	bash scripts/test-mz028-package.sh

race-mz028-adaptive-arrangement:
	bash scripts/race-mz028-adaptive-arrangement.sh

vet-mz028-adaptive-arrangement:
	bash scripts/vet-mz028-adaptive-arrangement.sh

review-mz028-adaptive-arrangement:
	bash scripts/review-mz028-adaptive-arrangement.sh

stage-mz028-adaptive-arrangement:
	bash scripts/stage-mz028-adaptive-arrangement.sh

commit-mz028-adaptive-arrangement:
	bash scripts/commit-mz028-adaptive-arrangement.sh

push-mz028-adaptive-arrangement:
	bash scripts/push-mz028-adaptive-arrangement.sh
.PHONY: test-c213-topk

test-c213-topk:
	bash scripts/test-c213-topk.sh
.PHONY: benchmark-c213-topk

benchmark-c213-topk:
	bash scripts/benchmark-c213-topk.sh

.PHONY: test-mz037-package race-c213-topk vet-mz037-package

test-mz037-package:
	bash scripts/test-mz037-package.sh

race-c213-topk:
	bash scripts/race-c213-topk.sh

vet-mz037-package:
	bash scripts/vet-mz037-package.sh

.PHONY: verify-mz037-topk

verify-mz037-topk:
	bash scripts/verify-mz037-topk.sh

.PHONY: deliver-mz037-topk

deliver-mz037-topk:
	bash scripts/deliver-mz037-topk.sh

.PHONY: test-mz040
test-mz040:
	bash scripts/test-mz040.sh

.PHONY: benchmark-mz040
benchmark-mz040:
	bash scripts/benchmark-mz040.sh

.PHONY: format-mz040
format-mz040:
	bash scripts/format-mz040.sh

.PHONY: test-mz040-package
test-mz040-package:
	bash scripts/test-mz040-package.sh

.PHONY: race-mz040
race-mz040:
	bash scripts/race-mz040.sh

.PHONY: vet-mz040
vet-mz040:
	bash scripts/vet-mz040.sh

.PHONY: deliver-mz040
deliver-mz040:
	bash scripts/deliver-mz040.sh
.PHONY: test-mz038
test-mz038:
	bash scripts/test-mz038.sh

.PHONY: benchmark-mz038
benchmark-mz038:
	bash scripts/benchmark-mz038.sh

.PHONY: format-mz038
format-mz038:
	bash scripts/format-mz038.sh

.PHONY: test-mz038-package
test-mz038-package:
	bash scripts/test-mz038-package.sh

.PHONY: race-mz038
race-mz038:
	bash scripts/race-mz038.sh

.PHONY: vet-mz038
vet-mz038:
	bash scripts/vet-mz038.sh

.PHONY: deliver-mz038
deliver-mz038:
	bash scripts/deliver-mz038.sh
.PHONY: test-t047-participant
test-t047-participant:
	bash scripts/test-t047-participant.sh
.PHONY: format-t047-participant
format-t047-participant:
	bash scripts/format-t047-participant.sh
.PHONY: benchmark-t047-participant
benchmark-t047-participant:
	bash scripts/benchmark-t047-participant.sh
.PHONY: race-t047-participant
race-t047-participant:
	bash scripts/race-t047-participant.sh

.PHONY: vet-t047-participant
vet-t047-participant:
	bash scripts/vet-t047-participant.sh
.PHONY: test-t047-package

test-t047-package:
	bash scripts/test-t047-package.sh
.PHONY: verify-t047-participant-docs

verify-t047-participant-docs:
	bash scripts/verify-t047-participant-docs.sh
.PHONY: stage-t047-participant

stage-t047-participant:
	bash scripts/stage-t047-participant.sh

.PHONY: commit-t047-participant

commit-t047-participant:
	bash scripts/commit-t047-participant.sh

.PHONY: push-t047-participant

push-t047-participant:
	bash scripts/push-t047-participant.sh
.PHONY: test-m052-plan-view

test-m052-plan-view:
	bash scripts/test-m052-plan-view.sh
.PHONY: format-m052-plan-view

format-m052-plan-view:
	bash scripts/format-m052-plan-view.sh

.PHONY: benchmark-m052-plan-view

benchmark-m052-plan-view:
	bash scripts/benchmark-m052-plan-view.sh
.PHONY: test-m052-plan-view-package
test-m052-plan-view-package:
	bash ./scripts/test-m052-plan-view-package.sh

.PHONY: race-m052-plan-view
race-m052-plan-view:
	bash ./scripts/race-m052-plan-view.sh

.PHONY: vet-m052-plan-view
vet-m052-plan-view:
	bash ./scripts/vet-m052-plan-view.sh
.PHONY: review-m052-plan-view
review-m052-plan-view:
	bash ./scripts/review-m052-plan-view.sh

.PHONY: stage-m052-plan-view
stage-m052-plan-view:
	bash ./scripts/stage-m052-plan-view.sh

.PHONY: commit-m052-plan-view
commit-m052-plan-view:
	bash ./scripts/commit-m052-plan-view.sh

.PHONY: push-m052-plan-view
push-m052-plan-view:
	bash ./scripts/push-m052-plan-view.sh
.PHONY: test-mz010-statement
test-mz010-statement:
	bash ./scripts/test-mz010-statement.sh
.PHONY: format-mz010-statement
format-mz010-statement:
	bash ./scripts/format-mz010-statement.sh

.PHONY: test-mz010-statement-package
test-mz010-statement-package:
	bash ./scripts/test-mz010-statement-package.sh

.PHONY: race-mz010-statement
race-mz010-statement:
	bash ./scripts/race-mz010-statement.sh

.PHONY: vet-mz010-statement
vet-mz010-statement:
	bash ./scripts/vet-mz010-statement.sh

.PHONY: review-mz010-statement
review-mz010-statement:
	bash ./scripts/review-mz010-statement.sh

.PHONY: stage-mz010-statement
stage-mz010-statement:
	bash ./scripts/stage-mz010-statement.sh

.PHONY: commit-mz010-statement
commit-mz010-statement:
	bash ./scripts/commit-mz010-statement.sh

.PHONY: push-mz010-statement
push-mz010-statement:
	bash ./scripts/push-mz010-statement.sh
.PHONY: benchmark-mz010-statement
benchmark-mz010-statement:
	bash ./scripts/benchmark-mz010-statement.sh
.PHONY: inspect-catalog-mz010
	bash ./scripts/inspect-catalog-mz010.sh
benchmark-ch046-dictionary-before:
	bash scripts/benchmark-ch046-dictionary-before.sh

test-ch046-dictionary:
	bash scripts/test-ch046-dictionary.sh

format-ch046-dictionary:
	bash scripts/format-ch046-dictionary.sh



benchmark-ch046-dictionary-after:
	bash scripts/benchmark-ch046-dictionary-after.sh

test-ch046-package:
	bash scripts/test-ch046-package.sh

race-ch046-dictionary:
	bash scripts/race-ch046-dictionary.sh

vet-ch046-dictionary:
	bash scripts/vet-ch046-dictionary.sh

test-ch046-all:
	bash scripts/test-ch046-all.sh

test-ch046-cache:
	bash scripts/test-ch046-cache.sh

stage-ch046-dictionary:
	bash scripts/stage-ch046-dictionary.sh

commit-ch046-dictionary:
	bash scripts/commit-ch046-dictionary.sh

push-ch046-dictionary:
	bash scripts/push-ch046-dictionary.sh

.PHONY: test-mz009-validity-index test-mz009-validity-index-package benchmark-mz009-validity-baseline benchmark-mz009-validity-index race-mz009-validity-index vet-mz009-validity-index

test-mz009-validity-index:
	bash scripts/test-mz009-validity-index.sh

test-mz009-validity-index-package:
	bash scripts/test-mz009-validity-index-package.sh

benchmark-mz009-validity-baseline:
	bash scripts/benchmark-mz009-validity-baseline.sh

benchmark-mz009-validity-index:
	bash scripts/benchmark-mz009-validity-index.sh

race-mz009-validity-index:
	bash scripts/race-mz009-validity-index.sh

vet-mz009-validity-index:
	bash scripts/vet-mz009-validity-index.sh

.PHONY: review-mz009-validity-index

review-mz009-validity-index:
	bash scripts/review-mz009-validity-index.sh

.PHONY: commit-mz009-validity-index push-mz009-validity-index

commit-mz009-validity-index:
	bash scripts/commit-mz009-validity-index.sh

push-mz009-validity-index:
	bash scripts/push-mz009-validity-index.sh




.PHONY: format-mz009-validity-index

format-mz009-validity-index:
	bash scripts/format-mz009-validity-index.sh
.PHONY: test-mz010-subscription-envelope
test-mz010-subscription-envelope:
	bash scripts/test-mz010-subscription-envelope.sh
.PHONY: format-mz010-subscription-envelope
format-mz010-subscription-envelope:
	bash scripts/format-mz010-subscription-envelope.sh
.PHONY: benchmark-mz010-subscription-envelope
benchmark-mz010-subscription-envelope:
	bash scripts/benchmark-mz010-subscription-envelope.sh
.PHONY: race-mz010-subscription-envelope
race-mz010-subscription-envelope:
	bash scripts/race-mz010-subscription-envelope.sh

.PHONY: vet-mz010-subscription-envelope
vet-mz010-subscription-envelope:
	bash scripts/vet-mz010-subscription-envelope.sh

.PHONY: review-mz010-subscription-envelope
review-mz010-subscription-envelope:
	bash scripts/review-mz010-subscription-envelope.sh

.PHONY: commit-mz010-subscription-envelope
commit-mz010-subscription-envelope:
	bash scripts/commit-mz010-subscription-envelope.sh

.PHONY: push-mz010-subscription-envelope
push-mz010-subscription-envelope:
	bash scripts/push-mz010-subscription-envelope.sh
.PHONY: test-mz010-subscription-envelope-package
test-mz010-subscription-envelope-package:
	bash scripts/test-mz010-subscription-envelope-package.sh
.PHONY: test-ch037-nested-array-join
test-ch037-nested-array-join:
	bash scripts/test-ch037-nested-array-join.sh
.PHONY: format-ch037-nested-array-join
format-ch037-nested-array-join:
	bash scripts/format-ch037-nested-array-join.sh
.PHONY: benchmark-ch037-array-join
benchmark-ch037-array-join:
	bash scripts/benchmark-ch037-array-join.sh
.PHONY: test-ch037-nested-array-join-package
test-ch037-nested-array-join-package:
	bash scripts/test-ch037-nested-array-join-package.sh

.PHONY: race-ch037-nested-array-join
race-ch037-nested-array-join:
	bash scripts/race-ch037-nested-array-join.sh

.PHONY: vet-ch037-nested-array-join
vet-ch037-nested-array-join:
	bash scripts/vet-ch037-nested-array-join.sh

.PHONY: review-ch037-nested-array-join
review-ch037-nested-array-join:
	bash scripts/review-ch037-nested-array-join.sh

.PHONY: commit-ch037-nested-array-join
commit-ch037-nested-array-join:
	bash scripts/commit-ch037-nested-array-join.sh

.PHONY: push-ch037-nested-array-join
push-ch037-nested-array-join:
	bash scripts/push-ch037-nested-array-join.sh
.PHONY: inspect-next14-rtree
inspect-next14-rtree:
	bash scripts/inspect-next14-rtree.sh
.PHONY: test-ch041-grouping-plan
test-ch041-grouping-plan:
	bash scripts/test-ch041-grouping-plan.sh

.PHONY: format-ch041-grouping-plan
format-ch041-grouping-plan:
	bash scripts/format-ch041-grouping-plan.sh

.PHONY: benchmark-ch041-grouping-plan
benchmark-ch041-grouping-plan:
	bash scripts/benchmark-ch041-grouping-plan.sh

.PHONY: benchmark-ch041-grouping-plan-comparison
benchmark-ch041-grouping-plan-comparison:
	bash scripts/benchmark-ch041-grouping-plan-comparison.sh

.PHONY: race-ch041-grouping-plan
race-ch041-grouping-plan:
	bash scripts/race-ch041-grouping-plan.sh

.PHONY: vet-ch041-grouping-plan
vet-ch041-grouping-plan:
	bash scripts/vet-ch041-grouping-plan.sh

.PHONY: review-ch041-grouping-plan
review-ch041-grouping-plan:
	bash scripts/review-ch041-grouping-plan.sh

.PHONY: commit-ch041-grouping-plan
commit-ch041-grouping-plan:
	bash scripts/commit-ch041-grouping-plan.sh

.PHONY: push-ch041-grouping-plan
push-ch041-grouping-plan:
	bash scripts/push-ch041-grouping-plan.sh
# Temporary MZ-045 arrangement reuse inspection.
.PHONY: inspect-next17-arrangement-reuse
test-ch042-columnar-dictionary-group:
	bash scripts/test-ch042-columnar-dictionary-group.sh

benchmark-ch042-columnar-dictionary-group:
	bash scripts/benchmark-ch042-columnar-dictionary-group.sh

format-ch042-columnar-dictionary-group:
	bash scripts/format-ch042-columnar-dictionary-group.sh

test-ch042-columnar-dictionary-group-package:
	bash scripts/test-ch042-columnar-dictionary-group-package.sh

race-ch042-columnar-dictionary-group:
	bash scripts/race-ch042-columnar-dictionary-group.sh

vet-ch042-columnar-dictionary-group:
	bash scripts/vet-ch042-columnar-dictionary-group.sh

review-ch042-columnar-dictionary-group:
	bash scripts/review-ch042-columnar-dictionary-group.sh

stage-ch042-columnar-dictionary-group:
	bash scripts/stage-ch042-columnar-dictionary-group.sh

commit-ch042-columnar-dictionary-group:
	bash scripts/commit-ch042-columnar-dictionary-group.sh

push-ch042-columnar-dictionary-group:
	bash scripts/push-ch042-columnar-dictionary-group.sh
.PHONY: test-ch005-adaptive-delete-bitmap
test-ch005-adaptive-delete-bitmap:
	bash scripts/test-ch005-adaptive-delete-bitmap.sh

.PHONY: test-ch005-data-structure
test-ch005-data-structure:
	bash scripts/test-ch005-data-structure.sh

.PHONY: inspect-mz029-spill

.PHONY: test-mz029-persisted-index
test-mz029-persisted-index:
	bash scripts/test-mz029-persisted-index.sh

review-mz029-persisted-index:
	bash scripts/review-mz029-persisted-index.sh

stage-mz029-persisted-index:
	bash scripts/stage-mz029-persisted-index.sh

commit-mz029-persisted-index:
	bash scripts/commit-mz029-persisted-index.sh

push-mz029-persisted-index:
	bash scripts/push-mz029-persisted-index.sh

.PHONY: benchmark-mz029-persisted-index
benchmark-mz029-persisted-index:
	bash scripts/benchmark-mz029-persisted-index.sh

.PHONY: format-mz029-persisted-index
format-mz029-persisted-index:
	bash scripts/format-mz029-persisted-index.sh

.PHONY: benchmark-ch005-adaptive-delete-bitmap
benchmark-ch005-adaptive-delete-bitmap:
	bash scripts/benchmark-ch005-adaptive-delete-bitmap.sh

.PHONY: format-ch005-adaptive-delete-bitmap
format-ch005-adaptive-delete-bitmap:
	bash scripts/format-ch005-adaptive-delete-bitmap.sh

.PHONY: race-ch005-adaptive-delete-bitmap
race-ch005-adaptive-delete-bitmap:
	bash scripts/race-ch005-adaptive-delete-bitmap.sh

.PHONY: vet-ch005-adaptive-delete-bitmap
vet-ch005-adaptive-delete-bitmap:
	bash scripts/vet-ch005-adaptive-delete-bitmap.sh

.PHONY: benchmark-ch005-delete-bitmap-package
benchmark-ch005-delete-bitmap-package:
	bash scripts/benchmark-ch005-delete-bitmap-package.sh

.PHONY: review-ch005-adaptive-delete-bitmap
review-ch005-adaptive-delete-bitmap:
	bash scripts/review-ch005-adaptive-delete-bitmap.sh

.PHONY: stage-ch005-adaptive-delete-bitmap
stage-ch005-adaptive-delete-bitmap:
	bash scripts/stage-ch005-adaptive-delete-bitmap.sh

.PHONY: commit-ch005-adaptive-delete-bitmap
commit-ch005-adaptive-delete-bitmap:
	bash scripts/commit-ch005-adaptive-delete-bitmap.sh

.PHONY: push-ch005-adaptive-delete-bitmap
push-ch005-adaptive-delete-bitmap:
	bash scripts/push-ch005-adaptive-delete-bitmap.sh
.PHONY: test-tt024-text-index
.PHONY: test-tt024-text-union test-tt024-text-union-package format-tt024-text-union benchmark-tt024-text-union race-tt024-text-union vet-tt024-text-union

test-tt024-text-union:
	bash scripts/test-tt024-text-union.sh

test-tt024-text-union-package:
	bash scripts/test-tt024-text-union-package.sh

format-tt024-text-union:
	bash scripts/format-tt024-text-union.sh

benchmark-tt024-text-union:
	bash scripts/benchmark-tt024-text-union.sh

race-tt024-text-union:
	bash scripts/race-tt024-text-union.sh

vet-tt024-text-union:
	bash scripts/vet-tt024-text-union.sh

.PHONY: stage-tt024-text-union commit-tt024-text-union push-tt024-text-union

stage-tt024-text-union:
	bash scripts/stage-tt024-text-union.sh

commit-tt024-text-union:
	bash scripts/commit-tt024-text-union.sh

push-tt024-text-union:
	bash scripts/push-tt024-text-union.sh

test-tt024-text-index:
	bash scripts/test-tt024-text-index.sh

.PHONY: format-tt024-text-index
format-tt024-text-index:
	bash scripts/format-tt024-text-index.sh

.PHONY: benchmark-tt024-text-index
benchmark-tt024-text-index:
	bash scripts/benchmark-tt024-text-index.sh

.PHONY: verify-tt024-text-index
verify-tt024-text-index:
	bash scripts/verify-tt024-text-index.sh

.PHONY: verify-tt024-dependencies
verify-tt024-dependencies:
	bash scripts/verify-tt024-dependencies.sh

.PHONY: commit-tt024-text-index
commit-tt024-text-index:
	bash scripts/commit-tt024-text-index.sh

.PHONY: push-tt024-text-index
push-tt024-text-index:
	bash scripts/push-tt024-text-index.sh
.PHONY: test-tt021-materialized-spatial-index
test-tt021-materialized-spatial-index:
	bash scripts/test-tt021-materialized-spatial-index.sh
.PHONY: format-tt021-materialized-spatial-index
format-tt021-materialized-spatial-index:
	bash scripts/format-tt021-materialized-spatial-index.sh
.PHONY: benchmark-tt021-materialized-spatial-index
benchmark-tt021-materialized-spatial-index:
	bash scripts/benchmark-tt021-materialized-spatial-index.sh
.PHONY: race-tt021-materialized-spatial-index
race-tt021-materialized-spatial-index:
	bash scripts/race-tt021-materialized-spatial-index.sh

.PHONY: vet-tt021-materialized-spatial-index
vet-tt021-materialized-spatial-index:
	bash scripts/vet-tt021-materialized-spatial-index.sh
.PHONY: status-tt021-materialized-spatial-index
status-tt021-materialized-spatial-index:
	bash scripts/status-tt021-materialized-spatial-index.sh

.PHONY: stage-tt021-materialized-spatial-index
stage-tt021-materialized-spatial-index:
	bash scripts/stage-tt021-materialized-spatial-index.sh

.PHONY: commit-tt021-materialized-spatial-index
commit-tt021-materialized-spatial-index:
	bash scripts/commit-tt021-materialized-spatial-index.sh

.PHONY: push-tt021-materialized-spatial-index
push-tt021-materialized-spatial-index:
	bash scripts/push-tt021-materialized-spatial-index.sh
.PHONY: test-mz038-sorted-arrangement-range
test-mz038-sorted-arrangement-range:
	@bash scripts/test-mz038-sorted-arrangement-range.sh

.PHONY: test-package-mz038-sorted-arrangement-range
test-package-mz038-sorted-arrangement-range:
	@bash scripts/test-package-mz038-sorted-arrangement-range.sh

.PHONY: stage-mz038-sorted-arrangement-range
stage-mz038-sorted-arrangement-range:
	@bash scripts/stage-mz038-sorted-arrangement-range.sh

.PHONY: commit-mz038-sorted-arrangement-range
commit-mz038-sorted-arrangement-range:
	@bash scripts/commit-mz038-sorted-arrangement-range.sh

.PHONY: push-mz038-sorted-arrangement-range
push-mz038-sorted-arrangement-range:
	@bash scripts/push-mz038-sorted-arrangement-range.sh

.PHONY: status-mz038-sorted-arrangement-range
status-mz038-sorted-arrangement-range:
	@bash scripts/status-mz038-sorted-arrangement-range.sh
.PHONY: benchmark-mz038-sorted-arrangement-range
benchmark-mz038-sorted-arrangement-range:
	@bash scripts/benchmark-mz038-sorted-arrangement-range.sh

.PHONY: format-mz038-sorted-arrangement-range
format-mz038-sorted-arrangement-range:
	@bash scripts/format-mz038-sorted-arrangement-range.sh

.PHONY: race-mz038-sorted-arrangement-range
race-mz038-sorted-arrangement-range:
	@bash scripts/race-mz038-sorted-arrangement-range.sh

.PHONY: vet-mz038-sorted-arrangement-range
vet-mz038-sorted-arrangement-range:
	@bash scripts/vet-mz038-sorted-arrangement-range.sh
.PHONY: stage-t042-parallel-replay-rejection
stage-t042-parallel-replay-rejection:
	@bash scripts/stage-t042-parallel-replay-rejection.sh

.PHONY: commit-t042-parallel-replay-rejection
commit-t042-parallel-replay-rejection:
	@bash scripts/commit-t042-parallel-replay-rejection.sh

.PHONY: push-t042-parallel-replay-rejection
push-t042-parallel-replay-rejection:
	@bash scripts/push-t042-parallel-replay-rejection.sh
.PHONY: test-mz038-sorted-arrangement-cursor
test-mz038-sorted-arrangement-cursor:
	@bash scripts/test-mz038-sorted-arrangement-cursor.sh
.PHONY: format-mz038-sorted-arrangement-cursor
format-mz038-sorted-arrangement-cursor:
	@bash scripts/format-mz038-sorted-arrangement-cursor.sh
.PHONY: benchmark-mz038-sorted-arrangement-cursor
benchmark-mz038-sorted-arrangement-cursor:
	@bash scripts/benchmark-mz038-sorted-arrangement-cursor.sh
.PHONY: verify-mz038-sorted-arrangement-cursor
verify-mz038-sorted-arrangement-cursor:
	@bash scripts/verify-mz038-sorted-arrangement-cursor.sh
.PHONY: test-mz038-sorted-arrangement-package
test-mz038-sorted-arrangement-package:
	@bash scripts/test-mz038-sorted-arrangement-package.sh
.PHONY: stage-mz038-sorted-arrangement-cursor
stage-mz038-sorted-arrangement-cursor:
	@bash scripts/stage-mz038-sorted-arrangement-cursor.sh

.PHONY: commit-mz038-sorted-arrangement-cursor
commit-mz038-sorted-arrangement-cursor:
	@bash scripts/commit-mz038-sorted-arrangement-cursor.sh

.PHONY: push-mz038-sorted-arrangement-cursor
push-mz038-sorted-arrangement-cursor:
	@bash scripts/push-mz038-sorted-arrangement-cursor.sh
.PHONY: format-tt024-text-persistence
format-tt024-text-persistence:
	@bash scripts/format-tt024-text-persistence.sh

.PHONY: test-tt021-spatial-persistence
test-tt021-spatial-persistence:
	@bash scripts/test-tt021-spatial-persistence.sh

.PHONY: format-tt021-spatial-persistence
format-tt021-spatial-persistence:
	@bash scripts/format-tt021-spatial-persistence.sh



.PHONY: stage-tt024-text-persistence
stage-tt024-text-persistence:
	@bash scripts/stage-tt024-text-persistence.sh
.PHONY: verify-tt021-spatial-persistence
verify-tt021-spatial-persistence:
	@bash scripts/verify-tt021-spatial-persistence.sh
.PHONY: stage-tt021-spatial-persistence
stage-tt021-spatial-persistence:
	@bash scripts/stage-tt021-spatial-persistence.sh

.PHONY: commit-tt021-spatial-persistence
commit-tt021-spatial-persistence:
	@bash scripts/commit-tt021-spatial-persistence.sh

.PHONY: push-tt021-spatial-persistence
push-tt021-spatial-persistence:
	@bash scripts/push-tt021-spatial-persistence.sh
.PHONY: format-mz025-arrangement-sharing
format-mz025-arrangement-sharing:
	@bash scripts/format-mz025-arrangement-sharing.sh

.PHONY: test-mz025-arrangement-sharing
test-mz025-arrangement-sharing:
	@bash scripts/test-mz025-arrangement-sharing.sh

.PHONY: benchmark-mz025-arrangement-sharing
benchmark-mz025-arrangement-sharing:
	@bash scripts/benchmark-mz025-arrangement-sharing.sh

.PHONY: verify-mz025-arrangement-sharing
verify-mz025-arrangement-sharing:
	@bash scripts/verify-mz025-arrangement-sharing.sh

.PHONY: stage-mz025-arrangement-sharing
stage-mz025-arrangement-sharing:
	@bash scripts/stage-mz025-arrangement-sharing.sh

.PHONY: commit-mz025-arrangement-sharing
commit-mz025-arrangement-sharing:
	@bash scripts/commit-mz025-arrangement-sharing.sh

.PHONY: push-mz025-arrangement-sharing
push-mz025-arrangement-sharing:
	@bash scripts/push-mz025-arrangement-sharing.sh

.PHONY: format-mz045-arrangement-cache
format-mz045-arrangement-cache:
	@bash scripts/format-mz045-arrangement-cache.sh

.PHONY: test-mz045-arrangement-cache
test-mz045-arrangement-cache:
	@bash scripts/test-mz045-arrangement-cache.sh

.PHONY: benchmark-mz045-arrangement-cache
benchmark-mz045-arrangement-cache:
	@bash scripts/benchmark-mz045-arrangement-cache.sh
.PHONY: verify-mz045-arrangement-cache
verify-mz045-arrangement-cache:
	@bash scripts/verify-mz045-arrangement-cache.sh

.PHONY: stage-mz045-arrangement-cache
stage-mz045-arrangement-cache:
	@bash scripts/stage-mz045-arrangement-cache.sh

.PHONY: commit-mz045-arrangement-cache
commit-mz045-arrangement-cache:
	@bash scripts/commit-mz045-arrangement-cache.sh

.PHONY: push-mz045-arrangement-cache
push-mz045-arrangement-cache:
	@bash scripts/push-mz045-arrangement-cache.sh
.PHONY: test-tt027-generated-columns
test-tt027-generated-columns:
	@bash scripts/test-tt027-generated-columns.sh

.PHONY: format-tt027-generated-columns
format-tt027-generated-columns:
	@bash scripts/format-tt027-generated-columns.sh

.PHONY: benchmark-tt027-generated-columns
benchmark-tt027-generated-columns:
	@bash scripts/benchmark-tt027-generated-columns.sh

.PHONY: verify-tt027-generated-columns
verify-tt027-generated-columns:
	@bash scripts/verify-tt027-generated-columns.sh

.PHONY: stage-tt027-generated-columns
stage-tt027-generated-columns:
	@bash scripts/stage-tt027-generated-columns.sh

.PHONY: commit-tt027-generated-columns
commit-tt027-generated-columns:
	@bash scripts/commit-tt027-generated-columns.sh

.PHONY: push-tt027-generated-columns
push-tt027-generated-columns:
	@bash scripts/push-tt027-generated-columns.sh

.PHONY: benchmark-mz002-snapshot-frontier
benchmark-mz002-snapshot-frontier:
	@bash scripts/benchmark-mz002-snapshot-frontier.sh

.PHONY: test-mz002-snapshot-frontier
test-mz002-snapshot-frontier:
	@bash scripts/test-mz002-snapshot-frontier.sh

.PHONY: format-mz002-snapshot-frontier
format-mz002-snapshot-frontier:
	@bash scripts/format-mz002-snapshot-frontier.sh

.PHONY: verify-mz002-snapshot-frontier
verify-mz002-snapshot-frontier:
	@bash scripts/verify-mz002-snapshot-frontier.sh

.PHONY: stage-mz002-snapshot-frontier
stage-mz002-snapshot-frontier:
	@bash scripts/stage-mz002-snapshot-frontier.sh

.PHONY: commit-mz002-snapshot-frontier
commit-mz002-snapshot-frontier:
	@bash scripts/commit-mz002-snapshot-frontier.sh

.PHONY: push-mz002-snapshot-frontier
push-mz002-snapshot-frontier:
	@bash scripts/push-mz002-snapshot-frontier.sh

.PHONY: benchmark-tt033-tenant-quota
benchmark-tt033-tenant-quota:
	@bash scripts/benchmark-tt033-tenant-quota.sh

.PHONY: format-tt033-tenant-quota
format-tt033-tenant-quota:
	@bash scripts/format-tt033-tenant-quota.sh

.PHONY: test-tt033-tenant-quota
test-tt033-tenant-quota:
	@bash scripts/test-tt033-tenant-quota.sh
.PHONY: verify-tt033-tenant-quota
verify-tt033-tenant-quota:
	@bash scripts/verify-tt033-tenant-quota.sh
.PHONY: show-hatrie-audit-plan
show-hatrie-audit-plan:
	@bash scripts/show-hatrie-audit-plan.sh
.PHONY: stage-tt033-tenant-quota
stage-tt033-tenant-quota:
	@bash scripts/stage-tt033-tenant-quota.sh

.PHONY: commit-tt033-tenant-quota
commit-tt033-tenant-quota:
	@bash scripts/commit-tt033-tenant-quota.sh

.PHONY: push-tt033-tenant-quota
push-tt033-tenant-quota:
	@bash scripts/push-tt033-tenant-quota.sh
.PHONY: test-tt029-before-trigger
test-tt029-before-trigger:
	@bash scripts/test-tt029-before-trigger.sh
.PHONY: benchmark-tt029-before-trigger
benchmark-tt029-before-trigger:
	@bash scripts/benchmark-tt029-before-trigger.sh
.PHONY: format-tt029-before-trigger
format-tt029-before-trigger:
	@bash scripts/format-tt029-before-trigger.sh
.PHONY: verify-tt029-before-trigger
verify-tt029-before-trigger:
	@bash scripts/verify-tt029-before-trigger.sh
.PHONY: stage-tt029-before-trigger
stage-tt029-before-trigger:
	@bash scripts/stage-tt029-before-trigger.sh

.PHONY: commit-tt029-before-trigger
commit-tt029-before-trigger:
	@bash scripts/commit-tt029-before-trigger.sh

.PHONY: push-tt029-before-trigger
push-tt029-before-trigger:
	@bash scripts/push-tt029-before-trigger.sh
.PHONY: test-tt013-range-cache
test-tt013-range-cache:
	@bash scripts/test-tt013-range-cache.sh

.PHONY: benchmark-tt013-range-cache
benchmark-tt013-range-cache:
	@bash scripts/benchmark-tt013-range-cache.sh
.PHONY: format-tt013-range-cache
format-tt013-range-cache:
	@bash scripts/format-tt013-range-cache.sh
.PHONY: benchmark-tt013-range-cache-baseline
benchmark-tt013-range-cache-baseline:
	@bash scripts/benchmark-tt013-range-cache-baseline.sh

.PHONY: verify-tt013-range-cache
verify-tt013-range-cache:
	@bash scripts/verify-tt013-range-cache.sh
.PHONY: stage-tt013-range-cache
stage-tt013-range-cache:
	@bash scripts/stage-tt013-range-cache.sh

.PHONY: commit-tt013-range-cache
commit-tt013-range-cache:
	@bash scripts/commit-tt013-range-cache.sh

.PHONY: push-tt013-range-cache
push-tt013-range-cache:
	@bash scripts/push-tt013-range-cache.sh
.PHONY: test-mz006-antichain
test-mz006-antichain:
	@bash scripts/test-mz006-antichain.sh
.PHONY: benchmark-mz006-antichain-baseline
benchmark-mz006-antichain-baseline:
	@bash scripts/benchmark-mz006-antichain-baseline.sh
.PHONY: benchmark-mz006-antichain
benchmark-mz006-antichain:
	@bash scripts/benchmark-mz006-antichain.sh
.PHONY: format-mz006-antichain
format-mz006-antichain:
	@bash scripts/format-mz006-antichain.sh

.PHONY: verify-mz006-antichain
verify-mz006-antichain:
	@bash scripts/verify-mz006-antichain.sh
.PHONY: stage-mz006-antichain
stage-mz006-antichain:
	@bash scripts/stage-mz006-antichain.sh

.PHONY: commit-mz006-antichain
commit-mz006-antichain:
	@bash scripts/commit-mz006-antichain.sh

.PHONY: push-mz006-antichain
push-mz006-antichain:
	@bash scripts/push-mz006-antichain.sh
.PHONY: test-mz003-snapshot-progress
test-mz003-snapshot-progress:
	@bash scripts/test-mz003-snapshot-progress.sh
.PHONY: benchmark-mz003-snapshot-progress-baseline
benchmark-mz003-snapshot-progress-baseline:
	@bash scripts/benchmark-mz003-snapshot-progress-baseline.sh
.PHONY: format-mz003-snapshot-progress
format-mz003-snapshot-progress:
	@bash scripts/format-mz003-snapshot-progress.sh
.PHONY: benchmark-mz003-snapshot-progress
benchmark-mz003-snapshot-progress:
	@bash scripts/benchmark-mz003-snapshot-progress.sh
.PHONY: verify-mz003-snapshot-progress
verify-mz003-snapshot-progress:
	@bash scripts/verify-mz003-snapshot-progress.sh
.PHONY: stage-mz003-snapshot-progress
stage-mz003-snapshot-progress:
	@bash scripts/stage-mz003-snapshot-progress.sh

.PHONY: commit-mz003-snapshot-progress
commit-mz003-snapshot-progress:
	@bash scripts/commit-mz003-snapshot-progress.sh

.PHONY: push-mz003-snapshot-progress
push-mz003-snapshot-progress:
	@bash scripts/push-mz003-snapshot-progress.sh
.PHONY: test-ch030-execution-steps
test-ch030-execution-steps:
	@bash scripts/test-ch030-execution-steps.sh
.PHONY: benchmark-ch030-execution-steps-baseline
benchmark-ch030-execution-steps-baseline:
	@bash scripts/benchmark-ch030-execution-steps-baseline.sh

.PHONY: benchmark-ch030-execution-steps
benchmark-ch030-execution-steps:
	@bash scripts/benchmark-ch030-execution-steps.sh
.PHONY: format-ch030-execution-steps
format-ch030-execution-steps:
	@bash scripts/format-ch030-execution-steps.sh
.PHONY: verify-ch030-execution-steps
verify-ch030-execution-steps:
	@bash scripts/verify-ch030-execution-steps.sh
.PHONY: stage-ch030-execution-steps
stage-ch030-execution-steps:
	@bash scripts/stage-ch030-execution-steps.sh

.PHONY: commit-ch030-execution-steps
commit-ch030-execution-steps:
	@bash scripts/commit-ch030-execution-steps.sh

.PHONY: push-ch030-execution-steps
push-ch030-execution-steps:
	@bash scripts/push-ch030-execution-steps.sh
.PHONY: benchmark-ch021-tiered-read
benchmark-ch021-tiered-read:
	@bash scripts/benchmark-ch021-tiered-read.sh
.PHONY: test-ch021-tiered-read test-ch021-package
test-ch021-tiered-read:
	@bash scripts/test-ch021-tiered-read.sh

test-ch021-package:
	@bash scripts/test-ch021-package.sh
.PHONY: format-ch021-tiered-read
format-ch021-tiered-read:
	@bash scripts/format-ch021-tiered-read.sh
.PHONY: race-ch021-tiered-read vet-ch021-tiered-read
race-ch021-tiered-read:
	@bash scripts/race-ch021-tiered-read.sh

vet-ch021-tiered-read:
	@bash scripts/vet-ch021-tiered-read.sh
.PHONY: stage-ch021-tiered-read commit-ch021-tiered-read push-ch021-tiered-read
stage-ch021-tiered-read:
	@bash scripts/stage-ch021-tiered-read.sh

commit-ch021-tiered-read:
	@bash scripts/commit-ch021-tiered-read.sh

push-ch021-tiered-read:
	@bash scripts/push-ch021-tiered-read.sh
.PHONY: benchmark-ch020-registry test-ch020-registry format-ch020-registry
benchmark-ch020-registry:
	@bash scripts/benchmark-ch020-registry.sh

test-ch020-registry:
	@bash scripts/test-ch020-registry.sh

format-ch020-registry:
	@bash scripts/format-ch020-registry.sh
.PHONY: race-ch020-registry vet-ch020-registry

race-ch020-registry:
	bash ./scripts/race-ch020-registry.sh

vet-ch020-registry:
	bash ./scripts/vet-ch020-registry.sh
.PHONY: stage-ch020-registry commit-ch020-registry push-ch020-registry

stage-ch020-registry:
	bash ./scripts/stage-ch020-registry.sh

commit-ch020-registry:
	bash ./scripts/commit-ch020-registry.sh

push-ch020-registry:
	bash ./scripts/push-ch020-registry.sh
.PHONY: benchmark-ch025-priority-baseline

benchmark-ch025-priority-baseline:
	bash ./scripts/benchmark-ch025-priority-baseline.sh
.PHONY: benchmark-ch025-priority

benchmark-ch025-priority:
	bash ./scripts/benchmark-ch025-priority.sh
.PHONY: test-ch025-priority

test-ch025-priority:
	bash ./scripts/test-ch025-priority.sh
.PHONY: format-ch025-priority

format-ch025-priority:
	bash ./scripts/format-ch025-priority.sh
.PHONY: race-ch025-priority test-ch025-package vet-ch025-priority

race-ch025-priority:
	bash ./scripts/race-ch025-priority.sh

test-ch025-package:
	bash ./scripts/test-ch025-package.sh

vet-ch025-priority:
	bash ./scripts/vet-ch025-priority.sh
.PHONY: stage-ch025-priority commit-ch025-priority push-ch025-priority

stage-ch025-priority:
	bash ./scripts/stage-ch025-priority.sh

commit-ch025-priority:
	bash ./scripts/commit-ch025-priority.sh

push-ch025-priority:
	bash ./scripts/push-ch025-priority.sh

.PHONY: test-ch005-delete-bitmap
test-ch005-delete-bitmap:
	bash ./scripts/test-ch005-delete-bitmap.sh
.PHONY: benchmark-ch005-delete-bitmap-baseline
benchmark-ch005-delete-bitmap-baseline:
	bash ./scripts/benchmark-ch005-delete-bitmap-baseline.sh
.PHONY: format-ch005-delete-bitmap
format-ch005-delete-bitmap:
	bash ./scripts/format-ch005-delete-bitmap.sh
.PHONY: test-ch005-delete-bitmap-package
test-ch005-delete-bitmap-package:
	bash ./scripts/test-ch005-delete-bitmap-package.sh
.PHONY: benchmark-ch005-delete-bitmap
benchmark-ch005-delete-bitmap:
	bash ./scripts/benchmark-ch005-delete-bitmap.sh
.PHONY: race-ch005-delete-bitmap
race-ch005-delete-bitmap:
	bash ./scripts/race-ch005-delete-bitmap.sh
.PHONY: vet-ch005-delete-bitmap
vet-ch005-delete-bitmap:
	bash ./scripts/vet-ch005-delete-bitmap.sh
.PHONY: stage-ch005-delete-bitmap
stage-ch005-delete-bitmap:
	bash ./scripts/stage-ch005-delete-bitmap.sh
.PHONY: commit-ch005-delete-bitmap
commit-ch005-delete-bitmap:
	bash ./scripts/commit-ch005-delete-bitmap.sh
.PHONY: push-ch005-delete-bitmap
push-ch005-delete-bitmap:
	bash ./scripts/push-ch005-delete-bitmap.sh
.PHONY: test-ch006-durable-queue-package
test-ch006-durable-queue-package:
	bash ./scripts/test-ch006-durable-queue-package.sh

.PHONY: race-ch006-durable-queue
race-ch006-durable-queue:
	bash ./scripts/race-ch006-durable-queue.sh

.PHONY: vet-ch006-durable-queue
vet-ch006-durable-queue:
	bash ./scripts/vet-ch006-durable-queue.sh
.PHONY: audit-hatrie-tmp-deep clean-hatrie-tmp-deep
audit-hatrie-tmp-deep:
	bash ./scripts/audit-hatrie-tmp-deep.sh preview

clean-hatrie-tmp-deep:
	bash ./scripts/audit-hatrie-tmp-deep.sh apply
.PHONY: remove-local-hatrie-plan
remove-local-hatrie-plan:
	bash ./scripts/remove-local-hatrie-plan.sh
.PHONY: format-mz003-resume-checkpoint
format-mz003-resume-checkpoint:
	bash ./scripts/format-mz003-resume-checkpoint.sh
.PHONY: benchmark-mz003-resume-checkpoint
benchmark-mz003-resume-checkpoint:
	bash ./scripts/benchmark-mz003-resume-checkpoint.sh
.PHONY: stage-mz003-resume-checkpoint
stage-mz003-resume-checkpoint:
	bash ./scripts/stage-mz003-resume-checkpoint.sh

.PHONY: commit-mz003-resume-checkpoint
commit-mz003-resume-checkpoint:
	bash ./scripts/commit-mz003-resume-checkpoint.sh

.PHONY: push-mz003-resume-checkpoint
push-mz003-resume-checkpoint:
	bash ./scripts/push-mz003-resume-checkpoint.sh
.PHONY: test-mz004-compaction-policy
test-mz004-compaction-policy:
	bash ./scripts/test-mz004-compaction-policy.sh
.PHONY: benchmark-mz004-compaction-policy
benchmark-mz004-compaction-policy:
	bash ./scripts/benchmark-mz004-compaction-policy.sh
.PHONY: format-mz004-compaction-policy
format-mz004-compaction-policy:
	bash ./scripts/format-mz004-compaction-policy.sh
.PHONY: test-mz004-compaction-policy-package
test-mz004-compaction-policy-package:
	bash ./scripts/test-mz004-compaction-policy-package.sh

.PHONY: race-mz004-compaction-policy
race-mz004-compaction-policy:
	bash ./scripts/race-mz004-compaction-policy.sh

.PHONY: vet-mz004-compaction-policy
vet-mz004-compaction-policy:
	bash ./scripts/vet-mz004-compaction-policy.sh

.PHONY: stage-mz004-compaction-policy
stage-mz004-compaction-policy:
	bash ./scripts/stage-mz004-compaction-policy.sh

.PHONY: commit-mz004-compaction-policy
commit-mz004-compaction-policy:
	bash ./scripts/commit-mz004-compaction-policy.sh

.PHONY: push-mz004-compaction-policy
push-mz004-compaction-policy:
	bash ./scripts/push-mz004-compaction-policy.sh
.PHONY: test-mz004-repository
test-mz004-repository:
	bash ./scripts/test-mz004-repository.sh

.PHONY: test-ch011-projection-persistence
test-ch011-projection-persistence:
	bash ./scripts/test-ch011-projection-persistence.sh

.PHONY: benchmark-ch011-projection-persistence
benchmark-ch011-projection-persistence:
	bash ./scripts/benchmark-ch011-projection-persistence.sh

.PHONY: benchmark-ch011-projection-query
benchmark-ch011-projection-query:
	bash ./scripts/benchmark-ch011-projection-query.sh

.PHONY: benchmark-ch011-projection-store
benchmark-ch011-projection-store:
	bash ./scripts/benchmark-ch011-projection-store.sh

.PHONY: format-ch011-projection-persistence
format-ch011-projection-persistence:
	bash ./scripts/format-ch011-projection-persistence.sh

.PHONY: test-ch011-projection-persistence-package
test-ch011-projection-persistence-package:
	bash ./scripts/test-ch011-projection-persistence-package.sh

.PHONY: race-ch011-projection-persistence
race-ch011-projection-persistence:
	bash ./scripts/race-ch011-projection-persistence.sh

.PHONY: vet-ch011-projection-persistence
vet-ch011-projection-persistence:
	bash ./scripts/vet-ch011-projection-persistence.sh

.PHONY: stage-ch011-projection-persistence
stage-ch011-projection-persistence:
	bash ./scripts/stage-ch011-projection-persistence.sh

.PHONY: commit-ch011-projection-persistence
commit-ch011-projection-persistence:
	bash ./scripts/commit-ch011-projection-persistence.sh

.PHONY: push-ch011-projection-persistence
push-ch011-projection-persistence:
	bash ./scripts/push-ch011-projection-persistence.sh
.PHONY: test-ch048-dictionary test-ch048-dictionary-package format-ch048-dictionary benchmark-ch048-dictionary race-ch048-dictionary vet-ch048-dictionary stage-ch048-dictionary commit-ch048-dictionary push-ch048-dictionary

test-ch048-dictionary:
	bash scripts/test-ch048-dictionary.sh

test-ch048-dictionary-package:
	bash scripts/test-ch048-dictionary-package.sh

format-ch048-dictionary:
	bash scripts/format-ch048-dictionary.sh

benchmark-ch048-dictionary:
	bash scripts/benchmark-ch048-dictionary.sh

race-ch048-dictionary:
	bash scripts/race-ch048-dictionary.sh

vet-ch048-dictionary:
	bash scripts/vet-ch048-dictionary.sh


stage-ch048-dictionary:
	bash scripts/stage-ch048-dictionary.sh

commit-ch048-dictionary:
	bash scripts/commit-ch048-dictionary.sh

push-ch048-dictionary:
	bash scripts/push-ch048-dictionary.sh

.PHONY: test-m052-union-native
test-m052-union-native:
	bash ./scripts/test-m052-union-native.sh

.PHONY: benchmark-m052-union-native
benchmark-m052-union-native:
	bash ./scripts/benchmark-m052-union-native.sh

.PHONY: verify-go-temp-cache
verify-go-temp-cache:
	bash ./scripts/verify-go-temp-cache.sh

.PHONY: format-m052-union-native
format-m052-union-native:
	bash ./scripts/format-m052-union-native.sh

.PHONY: stage-m052-union-native
stage-m052-union-native:
	bash ./scripts/stage-m052-union-native.sh

.PHONY: commit-m052-union-native
commit-m052-union-native:
	bash ./scripts/commit-m052-union-native.sh

.PHONY: push-m052-union-native
push-m052-union-native:
	bash ./scripts/push-m052-union-native.sh

.PHONY: audit-tmp-hatrie-builds
audit-tmp-hatrie-builds:
	bash ./scripts/audit-tmp-hatrie-builds.sh preview

.PHONY: cleanup-tmp-hatrie-builds
cleanup-tmp-hatrie-builds:
	bash ./scripts/audit-tmp-hatrie-builds.sh clean

.PHONY: stage-tmp-hatrie-cleanup
stage-tmp-hatrie-cleanup:
	bash ./scripts/stage-tmp-hatrie-cleanup.sh

.PHONY: commit-tmp-hatrie-cleanup
commit-tmp-hatrie-cleanup:
	bash ./scripts/commit-tmp-hatrie-cleanup.sh

.PHONY: push-tmp-hatrie-cleanup
push-tmp-hatrie-cleanup:
	bash ./scripts/push-tmp-hatrie-cleanup.sh

.PHONY: test-mz010-subscription-keyring
test-mz010-subscription-keyring:
	bash ./scripts/test-mz010-subscription-keyring.sh

.PHONY: benchmark-mz010-subscription-keyring
benchmark-mz010-subscription-keyring:
	bash ./scripts/benchmark-mz010-subscription-keyring.sh

.PHONY: format-mz010-subscription-keyring
format-mz010-subscription-keyring:
	bash ./scripts/format-mz010-subscription-keyring.sh

.PHONY: race-mz010-subscription-keyring
race-mz010-subscription-keyring:
	bash ./scripts/race-mz010-subscription-keyring.sh

.PHONY: vet-mz010-subscription-keyring
vet-mz010-subscription-keyring:
	bash ./scripts/vet-mz010-subscription-keyring.sh

.PHONY: stage-mz010-subscription-keyring
stage-mz010-subscription-keyring:
	bash ./scripts/stage-mz010-subscription-keyring.sh

.PHONY: commit-mz010-subscription-keyring
commit-mz010-subscription-keyring:
	bash ./scripts/commit-mz010-subscription-keyring.sh

.PHONY: push-mz010-subscription-keyring
push-mz010-subscription-keyring:
	bash ./scripts/push-mz010-subscription-keyring.sh

.PHONY: test-ch012-projection-advisor-persistence benchmark-ch012-projection-advisor-persistence format-ch012-projection-advisor-persistence race-ch012-projection-advisor-persistence vet-ch012-projection-advisor-persistence measure-ch012-projection-advisor-persistence stage-ch012-projection-advisor-persistence commit-ch012-projection-advisor-persistence push-ch012-projection-advisor-persistence
test-ch012-projection-advisor-persistence:
	bash ./scripts/test-ch012-projection-advisor-persistence.sh
benchmark-ch012-projection-advisor-persistence:
	bash ./scripts/benchmark-ch012-projection-advisor-persistence.sh
format-ch012-projection-advisor-persistence:
	bash ./scripts/format-ch012-projection-advisor-persistence.sh
race-ch012-projection-advisor-persistence:
	bash ./scripts/race-ch012-projection-advisor-persistence.sh
vet-ch012-projection-advisor-persistence:
	bash ./scripts/vet-ch012-projection-advisor-persistence.sh
measure-ch012-projection-advisor-persistence:
	bash ./scripts/measure-ch012-projection-advisor-persistence.sh
stage-ch012-projection-advisor-persistence:
	bash ./scripts/stage-ch012-projection-advisor-persistence.sh
commit-ch012-projection-advisor-persistence:
	bash ./scripts/commit-ch012-projection-advisor-persistence.sh
push-ch012-projection-advisor-persistence:
	bash ./scripts/push-ch012-projection-advisor-persistence.sh

.PHONY: stage-ledger-corrections commit-ledger-corrections push-ledger-corrections
stage-ledger-corrections:
	bash ./scripts/stage-ledger-corrections.sh
commit-ledger-corrections:
	bash ./scripts/commit-ledger-corrections.sh
push-ledger-corrections:
	bash ./scripts/push-ledger-corrections.sh
.PHONY: test-mz010-subscription-transport benchmark-mz010-subscription-transport format-mz010-subscription-transport race-mz010-subscription-transport vet-mz010-subscription-transport stage-mz010-subscription-transport commit-mz010-subscription-transport push-mz010-subscription-transport
test-mz010-subscription-transport:
	bash ./scripts/test-mz010-subscription-transport.sh
benchmark-mz010-subscription-transport:
	bash ./scripts/benchmark-mz010-subscription-transport.sh
format-mz010-subscription-transport:
	bash ./scripts/format-mz010-subscription-transport.sh
race-mz010-subscription-transport:
	bash ./scripts/race-mz010-subscription-transport.sh
vet-mz010-subscription-transport:
	bash ./scripts/vet-mz010-subscription-transport.sh
stage-mz010-subscription-transport:
	bash ./scripts/stage-mz010-subscription-transport.sh
commit-mz010-subscription-transport:
	bash ./scripts/commit-mz010-subscription-transport.sh
push-mz010-subscription-transport:
	bash ./scripts/push-mz010-subscription-transport.sh

.PHONY: clean-hatrie-tmp-metadata stage-clean-hatrie-tmp-metadata commit-clean-hatrie-tmp-metadata push-clean-hatrie-tmp-metadata
clean-hatrie-tmp-metadata:
	bash ./scripts/audit-hatrie-tmp.sh clean-metadata
stage-clean-hatrie-tmp-metadata:
	bash ./scripts/stage-clean-hatrie-tmp-metadata.sh
commit-clean-hatrie-tmp-metadata:
	bash ./scripts/commit-clean-hatrie-tmp-metadata.sh
push-clean-hatrie-tmp-metadata:
	bash ./scripts/push-clean-hatrie-tmp-metadata.sh

.PHONY: test-tt024-text-index-catalog benchmark-tt024-text-index-catalog format-tt024-text-index-catalog race-tt024-text-index-catalog vet-tt024-text-index-catalog
test-tt024-text-index-catalog:
	bash ./scripts/test-tt024-text-index-catalog.sh
benchmark-tt024-text-index-catalog:
	bash ./scripts/benchmark-tt024-text-index-catalog.sh
format-tt024-text-index-catalog:
	bash ./scripts/format-tt024-text-index-catalog.sh
race-tt024-text-index-catalog:
	bash ./scripts/race-tt024-text-index-catalog.sh
vet-tt024-text-index-catalog:
	bash ./scripts/vet-tt024-text-index-catalog.sh
stage-tt024-text-index-catalog:
	bash ./scripts/stage-tt024-text-index-catalog.sh
commit-tt024-text-index-catalog:
	bash ./scripts/commit-tt024-text-index-catalog.sh
push-tt024-text-index-catalog:
	bash ./scripts/push-tt024-text-index-catalog.sh

.PHONY: stage-hatrie-tmp-metadata-plan-fix commit-hatrie-tmp-metadata-plan-fix push-hatrie-tmp-metadata-plan-fix
stage-hatrie-tmp-metadata-plan-fix:
	bash ./scripts/stage-hatrie-tmp-metadata-plan-fix.sh
commit-hatrie-tmp-metadata-plan-fix:
	bash ./scripts/commit-hatrie-tmp-metadata-plan-fix.sh
push-hatrie-tmp-metadata-plan-fix:
	bash ./scripts/push-hatrie-tmp-metadata-plan-fix.sh

.PHONY: test-ch041-one-pass
test-ch041-one-pass:
	bash ./scripts/test-ch041-one-pass.sh

.PHONY: format-ch041-one-pass
format-ch041-one-pass:
	bash ./scripts/format-ch041-one-pass.sh

.PHONY: test-ch041-one-pass-results
test-ch041-one-pass-results:
	bash ./scripts/test-ch041-one-pass-results.sh

.PHONY: benchmark-ch041-one-pass
benchmark-ch041-one-pass:
	bash ./scripts/benchmark-ch041-one-pass.sh

.PHONY: stage-ch041-one-pass
stage-ch041-one-pass:
	bash ./scripts/stage-ch041-one-pass.sh

.PHONY: commit-ch041-one-pass
commit-ch041-one-pass:
	bash ./scripts/commit-ch041-one-pass.sh

.PHONY: push-ch041-one-pass
push-ch041-one-pass:
	bash ./scripts/push-ch041-one-pass.sh

benchmark-mz035-multiset-before:
	bash ./scripts/benchmark-mz035-multiset-before.sh

benchmark-mz035-multiset-after:
	bash ./scripts/benchmark-mz035-multiset-after.sh

race-mz035-multiset:
	bash ./scripts/race-mz035-multiset.sh

vet-mz035-multiset:
	bash ./scripts/vet-mz035-multiset.sh

test-mz035-multiset:
	bash ./scripts/test-mz035-multiset.sh

format-mz035-multiset:
	bash ./scripts/format-mz035-multiset.sh

stage-mz035-multiset:
	bash ./scripts/stage-mz035-multiset.sh

commit-mz035-multiset:
	bash ./scripts/commit-mz035-multiset.sh

push-mz035-multiset:
	bash ./scripts/push-mz035-multiset.sh
.PHONY: test-tt030-transactional-ddl format-tt030-transactional-ddl benchmark-tt030-transactional-ddl test-tt030-package race-tt030 test-tt030-consumers
test-tt030-transactional-ddl:
	bash ./scripts/test-tt030-transactional-ddl.sh
format-tt030-transactional-ddl:
	bash ./scripts/format-tt030-transactional-ddl.sh
benchmark-tt030-transactional-ddl:
	bash ./scripts/benchmark-tt030-transactional-ddl.sh
test-tt030-package:
	bash ./scripts/test-tt030-package.sh
race-tt030:
	bash ./scripts/race-tt030.sh
test-tt030-consumers:
	bash ./scripts/test-tt030-consumers.sh
.PHONY: benchmark-ch005-compact-patch
benchmark-ch005-compact-patch:
	bash ./scripts/benchmark-ch005-compact-patch.sh
.PHONY: test-ch005-compact-patch
test-ch005-compact-patch:
	bash ./scripts/test-ch005-compact-patch.sh
.PHONY: format-ch005-compact-patch
format-ch005-compact-patch:
	bash ./scripts/format-ch005-compact-patch.sh
.PHONY: test-ch005-compact-package race-ch005-compact-patch test-ch005-compact-hat
test-ch005-compact-package:
	bash ./scripts/test-ch005-compact-package.sh
race-ch005-compact-patch:
	bash ./scripts/race-ch005-compact-patch.sh
test-ch005-compact-hat:
	bash ./scripts/test-ch005-compact-hat.sh
.PHONY: benchmark-mz001-baseline
benchmark-mz001-baseline:
	bash ./scripts/benchmark-mz001-baseline.sh
.PHONY: benchmark-mz001-persist-shard
benchmark-mz001-persist-shard:
	bash ./scripts/benchmark-mz001-persist-shard.sh
.PHONY: test-mz001-persist-shard
test-mz001-persist-shard:
	bash ./scripts/test-mz001-persist-shard.sh
.PHONY: format-mz001-persist-shard
format-mz001-persist-shard:
	bash ./scripts/format-mz001-persist-shard.sh
.PHONY: test-mz001-persist-package
test-mz001-persist-package:
	bash ./scripts/test-mz001-persist-package.sh
.PHONY: race-mz001-persist-shard
race-mz001-persist-shard:
	bash ./scripts/race-mz001-persist-shard.sh
.PHONY: benchmark-tt008-chain
benchmark-tt008-chain:
	bash ./scripts/benchmark-tt008-chain.sh
.PHONY: test-tt012-space-store
test-tt012-space-store:
	bash ./scripts/test-tt012-space-store.sh
.PHONY: format-tt012-space-store
format-tt012-space-store:
	bash ./scripts/format-tt012-space-store.sh
.PHONY: benchmark-tt012-space-store
benchmark-tt012-space-store:
	bash ./scripts/benchmark-tt012-space-store.sh
.PHONY: race-tt012-space-store
race-tt012-space-store:
	bash ./scripts/race-tt012-space-store.sh

.PHONY: vet-tt012-space-store
vet-tt012-space-store:
	bash ./scripts/vet-tt012-space-store.sh
.PHONY: test-tt007-snapshot-wal-join
test-tt007-snapshot-wal-join:
	bash ./scripts/test-tt007-snapshot-wal-join.sh

.PHONY: format-tt007-snapshot-wal-join
format-tt007-snapshot-wal-join:
	bash ./scripts/format-tt007-snapshot-wal-join.sh

.PHONY: benchmark-tt007-snapshot-wal-join
benchmark-tt007-snapshot-wal-join:
	bash ./scripts/benchmark-tt007-snapshot-wal-join.sh

.PHONY: race-tt007-snapshot-wal-join
race-tt007-snapshot-wal-join:
	bash ./scripts/race-tt007-snapshot-wal-join.sh

.PHONY: vet-tt007-snapshot-wal-join
vet-tt007-snapshot-wal-join:
	bash ./scripts/vet-tt007-snapshot-wal-join.sh
.PHONY: test-tt034-task-cancellation
test-tt034-task-cancellation:
	bash ./scripts/test-tt034-task-cancellation.sh

.PHONY: benchmark-tt034-task-cancellation
benchmark-tt034-task-cancellation:
	bash ./scripts/benchmark-tt034-task-cancellation.sh

.PHONY: format-tt034-task-cancellation
format-tt034-task-cancellation:
	bash ./scripts/format-tt034-task-cancellation.sh

.PHONY: race-tt034-task-cancellation
race-tt034-task-cancellation:
	bash ./scripts/race-tt034-task-cancellation.sh

.PHONY: vet-tt034-task-cancellation
vet-tt034-task-cancellation:
	bash ./scripts/vet-tt034-task-cancellation.sh

.PHONY: format-ch002-physical-part-pruning
format-ch002-physical-part-pruning:
	bash ./scripts/format-ch002-physical-part-pruning.sh

.PHONY: test-ch002-physical-part-pruning
test-ch002-physical-part-pruning:
	bash ./scripts/test-ch002-physical-part-pruning.sh

.PHONY: benchmark-ch002-physical-part-pruning
benchmark-ch002-physical-part-pruning:
	bash ./scripts/benchmark-ch002-physical-part-pruning.sh

.PHONY: race-ch002-physical-part-pruning
race-ch002-physical-part-pruning:
	bash ./scripts/race-ch002-physical-part-pruning.sh

.PHONY: vet-ch002-physical-part-pruning
vet-ch002-physical-part-pruning:
	bash ./scripts/vet-ch002-physical-part-pruning.sh
.PHONY: test-mz023-index-placement
test-mz023-index-placement:
	bash ./scripts/test-mz023-index-placement.sh
.PHONY: test-mz023-package
test-mz023-package:
	bash ./scripts/test-mz023-package.sh
.PHONY: compile-mz023-all
compile-mz023-all:
	bash ./scripts/compile-mz023-all.sh
.PHONY: format-mz023-index-placement
format-mz023-index-placement:
	bash ./scripts/format-mz023-index-placement.sh
.PHONY: benchmark-mz023-index-placement
benchmark-mz023-index-placement:
	bash ./scripts/benchmark-mz023-index-placement.sh
.PHONY: race-mz023-index-placement
race-mz023-index-placement:
	bash ./scripts/race-mz023-index-placement.sh
.PHONY: vet-mz023-index-placement
vet-mz023-index-placement:
	bash ./scripts/vet-mz023-index-placement.sh
.PHONY: commit-mz023-index-placement
commit-mz023-index-placement:
	bash ./scripts/commit-mz023-index-placement.sh
.PHONY: push-mz023-index-placement
push-mz023-index-placement:
	bash ./scripts/push-mz023-index-placement.sh

.PHONY: test-tt001-automatic-rebalance
test-tt001-automatic-rebalance:
	bash ./scripts/test-tt001-automatic-rebalance.sh

.PHONY: format-tt001-automatic-rebalance
format-tt001-automatic-rebalance:
	bash ./scripts/format-tt001-automatic-rebalance.sh

.PHONY: benchmark-tt001-automatic-rebalance
benchmark-tt001-automatic-rebalance:
	bash ./scripts/benchmark-tt001-automatic-rebalance.sh

.PHONY: test-tt001-package
test-tt001-package:
	bash ./scripts/test-tt001-package.sh

.PHONY: race-tt001-automatic-rebalance
race-tt001-automatic-rebalance:
	bash ./scripts/race-tt001-automatic-rebalance.sh

.PHONY: vet-tt001-automatic-rebalance
vet-tt001-automatic-rebalance:
	bash ./scripts/vet-tt001-automatic-rebalance.sh

.PHONY: compile-tt001-all
compile-tt001-all:
	bash ./scripts/compile-tt001-all.sh

.PHONY: commit-tt001-automatic-rebalance
commit-tt001-automatic-rebalance:
	bash ./scripts/commit-tt001-automatic-rebalance.sh

.PHONY: push-tt001-automatic-rebalance
push-tt001-automatic-rebalance:
	bash ./scripts/push-tt001-automatic-rebalance.sh

.PHONY: test-tt005-raft-configuration
test-tt005-raft-configuration:
	bash ./scripts/test-tt005-raft-configuration.sh

.PHONY: format-tt005-raft-configuration
format-tt005-raft-configuration:
	bash ./scripts/format-tt005-raft-configuration.sh

.PHONY: benchmark-tt005-raft-configuration
benchmark-tt005-raft-configuration:
	bash ./scripts/benchmark-tt005-raft-configuration.sh

.PHONY: test-tt005-package
test-tt005-package:
	bash ./scripts/test-tt005-package.sh

.PHONY: race-tt005-raft-configuration
race-tt005-raft-configuration:
	bash ./scripts/race-tt005-raft-configuration.sh

.PHONY: vet-tt005-raft-configuration
vet-tt005-raft-configuration:
	bash ./scripts/vet-tt005-raft-configuration.sh

.PHONY: compile-tt005-all
compile-tt005-all:
	bash ./scripts/compile-tt005-all.sh

.PHONY: commit-tt005-raft-configuration
commit-tt005-raft-configuration:
	bash ./scripts/commit-tt005-raft-configuration.sh

.PHONY: push-tt005-raft-configuration
push-tt005-raft-configuration:
	bash ./scripts/push-tt005-raft-configuration.sh
.PHONY: test-tt006-hot-standby
test-tt006-hot-standby:
	bash ./scripts/test-tt006-hot-standby.sh

.PHONY: format-tt006-hot-standby
format-tt006-hot-standby:
	bash ./scripts/format-tt006-hot-standby.sh

.PHONY: benchmark-tt006-hot-standby
benchmark-tt006-hot-standby:
	bash ./scripts/benchmark-tt006-hot-standby.sh

.PHONY: test-tt006-package
test-tt006-package:
	bash ./scripts/test-tt006-package.sh

.PHONY: race-tt006-hot-standby
race-tt006-hot-standby:
	bash ./scripts/race-tt006-hot-standby.sh

.PHONY: vet-tt006-hot-standby
vet-tt006-hot-standby:
	bash ./scripts/vet-tt006-hot-standby.sh

.PHONY: compile-tt006-all
compile-tt006-all:
	bash ./scripts/compile-tt006-all.sh

.PHONY: commit-tt006-hot-standby
commit-tt006-hot-standby:
	bash ./scripts/commit-tt006-hot-standby.sh

.PHONY: push-tt006-hot-standby
push-tt006-hot-standby:
	bash ./scripts/push-tt006-hot-standby.sh

.PHONY: test-mz021-replica-hot-handoff format-mz021-replica-hot-handoff benchmark-mz021-replica-hot-handoff test-mz021-package race-mz021-replica-hot-handoff vet-mz021-replica-hot-handoff verify-mz021-docs commit-mz021-replica-hot-handoff push-mz021-replica-hot-handoff

test-mz021-replica-hot-handoff:

	bash ./scripts/test-mz021-replica-hot-handoff.sh

format-mz021-replica-hot-handoff:

	bash ./scripts/format-mz021-replica-hot-handoff.sh

benchmark-mz021-replica-hot-handoff:

	bash ./scripts/benchmark-mz021-replica-hot-handoff.sh

test-mz021-package:

	bash ./scripts/test-mz021-package.sh

race-mz021-replica-hot-handoff:

	bash ./scripts/race-mz021-replica-hot-handoff.sh

vet-mz021-replica-hot-handoff:

	bash ./scripts/vet-mz021-replica-hot-handoff.sh

verify-mz021-docs:

	bash ./scripts/verify-mz021-docs.sh

commit-mz021-replica-hot-handoff:

	bash ./scripts/commit-mz021-replica-hot-handoff.sh

push-mz021-replica-hot-handoff:

	bash ./scripts/push-mz021-replica-hot-handoff.sh

test-ch041-grouping-id:

	bash ./scripts/test-ch041-grouping-id.sh

benchmark-ch041-grouping-id:

	bash ./scripts/benchmark-ch041-grouping-id.sh

format-ch041-grouping-id:

	bash ./scripts/format-ch041-grouping-id.sh

test-ch041-grouping-id-package:

	bash ./scripts/test-ch041-grouping-id-package.sh

race-ch041-grouping-id:

	bash ./scripts/race-ch041-grouping-id.sh

vet-ch041-grouping-id:

	bash ./scripts/vet-ch041-grouping-id.sh

stage-ch041-grouping-id:

	bash ./scripts/stage-ch041-grouping-id.sh

commit-ch041-grouping-id:

	bash ./scripts/commit-ch041-grouping-id.sh

push-ch041-grouping-id:

	bash ./scripts/push-ch041-grouping-id.sh

benchmark-t047-reconcile-baseline:

	bash scripts/benchmark-t047-reconcile-baseline.sh

test-t047-reconcile:

	bash scripts/test-t047-reconcile.sh

format-t047-reconcile:

	bash scripts/format-t047-reconcile.sh

benchmark-t047-reconcile:

	bash scripts/benchmark-t047-reconcile.sh

test-t047-reconcile-package:

	bash scripts/test-t047-reconcile-package.sh

race-t047-reconcile:

	bash scripts/race-t047-reconcile.sh

vet-t047-reconcile:

	bash scripts/vet-t047-reconcile.sh

stage-t047-reconcile:

	bash scripts/stage-t047-reconcile.sh

commit-t047-reconcile:

	bash scripts/commit-t047-reconcile.sh

push-t047-reconcile:

	bash scripts/push-t047-reconcile.sh

test-c153c-ownership-snapshot:

	bash scripts/test-c153c-ownership-snapshot.sh

benchmark-c153c-ownership-baseline:

	bash scripts/benchmark-c153c-ownership-baseline.sh

format-c153c-ownership-snapshot:

	bash scripts/format-c153c-ownership-snapshot.sh

benchmark-c153c-ownership-snapshot:

	bash scripts/benchmark-c153c-ownership-snapshot.sh

test-c153c-ownership-package:

	bash scripts/test-c153c-ownership-package.sh

race-c153c-ownership-snapshot:

	bash scripts/race-c153c-ownership-snapshot.sh

vet-c153c-ownership-snapshot:

	bash scripts/vet-c153c-ownership-snapshot.sh

stage-c153c-ownership-snapshot:

	bash scripts/stage-c153c-ownership-snapshot.sh

commit-c153c-ownership-snapshot:

	bash scripts/commit-c153c-ownership-snapshot.sh

push-c153c-ownership-snapshot:

	bash scripts/push-c153c-ownership-snapshot.sh
.PHONY: test-c154f-schema-barrier-snapshot benchmark-c154f-schema-barrier-baseline format-c154f-schema-barrier-snapshot benchmark-c154f-schema-barrier-snapshot test-c154f-schema-barrier-package race-c154f-schema-barrier-snapshot vet-c154f-schema-barrier-snapshot stage-c154f-schema-barrier-snapshot commit-c154f-schema-barrier-snapshot push-c154f-schema-barrier-snapshot
test-c154f-schema-barrier-snapshot:
	bash scripts/test-c154f-schema-barrier-snapshot.sh

benchmark-c154f-schema-barrier-baseline:
	bash scripts/benchmark-c154f-schema-barrier-baseline.sh

format-c154f-schema-barrier-snapshot:
	bash scripts/format-c154f-schema-barrier-snapshot.sh

benchmark-c154f-schema-barrier-snapshot:
	bash scripts/benchmark-c154f-schema-barrier-snapshot.sh

test-c154f-schema-barrier-package:
	bash scripts/test-c154f-schema-barrier-package.sh

race-c154f-schema-barrier-snapshot:
	bash scripts/race-c154f-schema-barrier-snapshot.sh

vet-c154f-schema-barrier-snapshot:
	bash scripts/vet-c154f-schema-barrier-snapshot.sh

stage-c154f-schema-barrier-snapshot:
	bash scripts/stage-c154f-schema-barrier-snapshot.sh

commit-c154f-schema-barrier-snapshot:
	bash scripts/commit-c154f-schema-barrier-snapshot.sh

push-c154f-schema-barrier-snapshot:
	bash scripts/push-c154f-schema-barrier-snapshot.sh

.PHONY: test-m052aa-native-join test-m052aa-native-join-package race-m052aa-native-join vet-m052aa-native-join benchmark-m052aa-native-join-baseline benchmark-m052aa-native-join
format-m052aa-native-join:
	bash scripts/format-m052aa-native-join.sh
test-m052aa-native-join:
	bash scripts/test-m052aa-native-join.sh
test-m052aa-native-join-package:
	bash scripts/test-m052aa-native-join-package.sh
race-m052aa-native-join:
	bash scripts/race-m052aa-native-join.sh
vet-m052aa-native-join:
	bash scripts/vet-m052aa-native-join.sh
benchmark-m052aa-native-join-baseline:
	bash scripts/benchmark-m052aa-native-join-baseline.sh
benchmark-m052aa-native-join:
	bash scripts/benchmark-m052aa-native-join.sh
stage-m052aa-native-join-plan:
	bash scripts/stage-m052aa-native-join.sh plan
stage-m052aa-native-join-rollback:
	bash scripts/stage-m052aa-native-join.sh rollback
stage-m052aa-native-join:
	bash scripts/stage-m052aa-native-join.sh apply
commit-m052aa-native-join:
	bash scripts/commit-m052aa-native-join.sh
push-m052aa-native-join:
	bash scripts/push-m052aa-native-join.sh

.PHONY: format-m052ad-conditional-aggregate
format-m052ad-conditional-aggregate:
	bash scripts/format-m052ad-conditional-aggregate.sh

.PHONY: test-m052ad-conditional-aggregate
test-m052ad-conditional-aggregate:
	bash scripts/test-m052ad-conditional-aggregate.sh

.PHONY: benchmark-m052ad-conditional-aggregate
benchmark-m052ad-conditional-aggregate:
	bash scripts/benchmark-m052ad-conditional-aggregate.sh

.PHONY: test-m052ad-package
test-m052ad-package:
	bash scripts/test-m052ad-package.sh

.PHONY: race-m052ad-package
race-m052ad-package:
	bash scripts/race-m052ad-package.sh

.PHONY: vet-m052ad-package
vet-m052ad-package:
	bash scripts/vet-m052ad-package.sh

.PHONY: stage-m052ad-conditional-aggregate
stage-m052ad-conditional-aggregate:
	bash scripts/stage-m052ad-conditional-aggregate.sh

.PHONY: commit-m052ad-conditional-aggregate
commit-m052ad-conditional-aggregate:
	bash scripts/commit-m052ad-conditional-aggregate.sh

.PHONY: push-m052ad-conditional-aggregate
push-m052ad-conditional-aggregate:
	bash scripts/push-m052ad-conditional-aggregate.sh

.PHONY: format-m090c-projected-source
format-m090c-projected-source:
	sh scripts/format-m090c-projected-source.sh

.PHONY: test-m090c-projected-source
test-m090c-projected-source:
	sh scripts/test-m090c-projected-source.sh

.PHONY: benchmark-m090c-projected-source
benchmark-m090c-projected-source:
	sh scripts/benchmark-m090c-projected-source.sh

.PHONY: test-m090c-package
test-m090c-package:
	sh scripts/test-m090c-package.sh

.PHONY: race-m090c-package
race-m090c-package:
	sh scripts/race-m090c-package.sh

.PHONY: vet-m090c-package
vet-m090c-package:
	sh scripts/vet-m090c-package.sh

.PHONY: stage-m090c-projected-source
stage-m090c-projected-source:
	sh scripts/stage-m090c-projected-source.sh

.PHONY: commit-m090c-projected-source
commit-m090c-projected-source:
	sh scripts/commit-m090c-projected-source.sh

.PHONY: push-m090c-projected-source
push-m090c-projected-source:
	sh scripts/push-m090c-projected-source.sh

.PHONY: test-c153d-ownership-auth format-c153d-ownership-auth benchmark-c153d-ownership-auth test-c153d-package race-c153d-package vet-c153d-package stage-c153d-ownership-auth commit-c153d-ownership-auth push-c153d-ownership-auth
test-c153d-ownership-auth:
	sh scripts/test-c153d-ownership-auth.sh

format-c153d-ownership-auth:
	sh scripts/format-c153d-ownership-auth.sh

benchmark-c153d-ownership-auth:
	sh scripts/benchmark-c153d-ownership-auth.sh

test-c153d-package:
	sh scripts/test-c153d-package.sh

race-c153d-package:
	sh scripts/race-c153d-package.sh

vet-c153d-package:
	sh scripts/vet-c153d-package.sh

stage-c153d-ownership-auth:
	sh scripts/stage-c153d-ownership-auth.sh

commit-c153d-ownership-auth:
	sh scripts/commit-c153d-ownership-auth.sh

push-c153d-ownership-auth:
	sh scripts/push-c153d-ownership-auth.sh

.PHONY: format-tu47-participant-store
format-tu47-participant-store:
	sh scripts/format-tu47-participant-store.sh

.PHONY: test-tu47-participant-store
test-tu47-participant-store:
	sh scripts/test-tu47-participant-store.sh

.PHONY: benchmark-tu47-participant-store
benchmark-tu47-participant-store:
	sh scripts/benchmark-tu47-participant-store.sh

.PHONY: test-tu47-package
test-tu47-package:
	sh scripts/test-tu47-package.sh

.PHONY: race-tu47-package
race-tu47-package:
	sh scripts/race-tu47-package.sh

.PHONY: vet-tu47-package
vet-tu47-package:
	sh scripts/vet-tu47-package.sh

.PHONY: stage-tu47-participant-store
stage-tu47-participant-store:
	sh scripts/stage-tu47-participant-store.sh

.PHONY: commit-tu47-participant-store
commit-tu47-participant-store:
	sh scripts/commit-tu47-participant-store.sh

.PHONY: push-tu47-participant-store
push-tu47-participant-store:
	sh scripts/push-tu47-participant-store.sh

.PHONY: benchmark-c153e-wire
benchmark-c153e-wire:
	sh scripts/benchmark-c153e-wire.sh

.PHONY: test-c153e-wire
test-c153e-wire:
	sh scripts/test-c153e-wire.sh

.PHONY: format-c153e-wire
format-c153e-wire:
	sh scripts/format-c153e-wire.sh

.PHONY: test-c153e-package
test-c153e-package:
	sh scripts/test-c153e-package.sh

.PHONY: race-c153e-package
race-c153e-package:
	sh scripts/race-c153e-package.sh

.PHONY: vet-c153e-package
vet-c153e-package:
	sh scripts/vet-c153e-package.sh

.PHONY: stage-c153e-wire
stage-c153e-wire:
	sh scripts/stage-c153e-wire.sh

.PHONY: commit-c153e-wire
commit-c153e-wire:
	sh scripts/commit-c153e-wire.sh

.PHONY: push-c153e-wire
push-c153e-wire:
	sh scripts/push-c153e-wire.sh

.PHONY: benchmark-c153f-baseline
benchmark-c153f-baseline:
	bash scripts/benchmark-c153f-baseline.sh
.PHONY: test-c153f-collector
test-c153f-collector:
	bash scripts/test-c153f-collector.sh
.PHONY: benchmark-c153f-collector
benchmark-c153f-collector:
	bash scripts/benchmark-c153f-collector.sh
.PHONY: format-c153f-collector
format-c153f-collector:
	bash scripts/format-c153f-collector.sh

.PHONY: race-c153f-collector
race-c153f-collector:
	bash scripts/race-c153f-collector.sh

.PHONY: vet-c153f-collector
vet-c153f-collector:
	bash scripts/vet-c153f-collector.sh

.PHONY: test-c153f-package
test-c153f-package:
	bash scripts/test-c153f-package.sh
.PHONY: stage-c153f-collector
stage-c153f-collector:
	bash scripts/stage-c153f-collector.sh

.PHONY: benchmark-ch048-between
benchmark-ch048-between:
	bash scripts/benchmark-ch048-between.sh

.PHONY: test-ch048-closed-schedule
test-ch048-closed-schedule:
	@PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s scripts -p 'test_ch048_closed_schedule.py' -v; \
		test_status=$$?; \
		$(MAKE) -s optimization-tmp-current-status; \
		audit_status=$$?; \
		if [ $$test_status -ne 0 ]; then exit $$test_status; fi; \
		exit $$audit_status

.PHONY: test-ch048-between
test-ch048-between:
	bash scripts/test-ch048-between.sh

.PHONY: format-ch048-between
format-ch048-between:
	bash scripts/format-ch048-between.sh

.PHONY: test-ch048-between-package race-ch048-between vet-ch048-between verify-ch048-between-docs review-ch048-between stage-ch048-between commit-ch048-between push-ch048-between
test-ch048-between-package:
	bash scripts/test-ch048-between-package.sh
race-ch048-between:
	bash scripts/race-ch048-between.sh
vet-ch048-between:
	bash scripts/vet-ch048-between.sh
verify-ch048-between-docs:
	bash scripts/verify-ch048-between-docs.sh
review-ch048-between:
	bash scripts/review-ch048-between.sh
stage-ch048-between:
	bash scripts/stage-ch048-between.sh
commit-ch048-between:
	bash scripts/commit-ch048-between.sh
push-ch048-between:
	bash scripts/push-ch048-between.sh

include make/sql-feature-targets.mk
