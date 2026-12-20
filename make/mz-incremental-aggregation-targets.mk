.PHONY: test-mz037-incremental-top-k benchmark-mz037-incremental-top-k format-mz037-incremental-top-k race-mz037-incremental-top-k vet-mz037-incremental-top-k review-mz037-incremental-top-k verify-mz037-incremental-top-k
test-mz037-incremental-top-k:
	@bash scripts/test-mz037-incremental-top-k.sh
benchmark-mz037-incremental-top-k:
	@bash scripts/benchmark-mz037-incremental-top-k.sh
format-mz037-incremental-top-k:
	@bash scripts/format-mz037-incremental-top-k.sh
race-mz037-incremental-top-k:
	@bash scripts/race-mz037-incremental-top-k.sh
vet-mz037-incremental-top-k:
	@bash scripts/vet-mz037-incremental-top-k.sh
review-mz037-incremental-top-k:
	@bash scripts/review-mz037-incremental-top-k.sh
verify-mz037-incremental-top-k:
	@bash scripts/verify-mz037-incremental-top-k.sh
commit-mz037-incremental-top-k:
	@bash scripts/commit-mz037-incremental-top-k.sh
push-mz037-incremental-top-k:
	@bash scripts/push-mz037-incremental-top-k.sh

.PHONY: test-mz039-incremental-distinct benchmark-mz039-incremental-distinct format-mz039-incremental-distinct race-mz039-incremental-distinct vet-mz039-incremental-distinct review-mz039-incremental-distinct verify-mz039-incremental-distinct
test-mz039-incremental-distinct:
	@bash scripts/test-mz039-incremental-distinct.sh
benchmark-mz039-incremental-distinct:
	@bash scripts/benchmark-mz039-incremental-distinct.sh
format-mz039-incremental-distinct:
	@bash scripts/format-mz039-incremental-distinct.sh
race-mz039-incremental-distinct:
	@bash scripts/race-mz039-incremental-distinct.sh
vet-mz039-incremental-distinct:
	@bash scripts/vet-mz039-incremental-distinct.sh
review-mz039-incremental-distinct:
	@bash scripts/review-mz039-incremental-distinct.sh
verify-mz039-incremental-distinct:
	@bash scripts/verify-mz039-incremental-distinct.sh
commit-mz039-incremental-distinct:
	@bash scripts/commit-mz039-incremental-distinct.sh
push-mz039-incremental-distinct:
	@bash scripts/push-mz039-incremental-distinct.sh

.PHONY: test-mz040-incremental-percentile benchmark-mz040-incremental-percentile format-mz040-incremental-percentile race-mz040-incremental-percentile vet-mz040-incremental-percentile review-mz040-incremental-percentile verify-mz040-incremental-percentile commit-mz040-incremental-percentile push-mz040-incremental-percentile
test-mz040-incremental-percentile:
	@bash scripts/test-mz040-incremental-percentile.sh
benchmark-mz040-incremental-percentile:
	@bash scripts/benchmark-mz040-incremental-percentile.sh
format-mz040-incremental-percentile:
	@bash scripts/format-mz040-incremental-percentile.sh
race-mz040-incremental-percentile:
	@bash scripts/race-mz040-incremental-percentile.sh
vet-mz040-incremental-percentile:
	@bash scripts/vet-mz040-incremental-percentile.sh
review-mz040-incremental-percentile:
	@bash scripts/review-mz040-incremental-percentile.sh
verify-mz040-incremental-percentile:
	@bash scripts/verify-mz040-incremental-percentile.sh
commit-mz040-incremental-percentile:
	@bash scripts/commit-mz040-incremental-percentile.sh
push-mz040-incremental-percentile:
	@bash scripts/push-mz040-incremental-percentile.sh
