.PHONY: optimization-publication-review optimization-publication-register
.PHONY: optimization-publication-stage optimization-publication-verify
.PHONY: optimization-publication-commit optimization-publication-push
optimization-publication-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py review

optimization-publication-register:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py register

optimization-publication-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py stage

optimization-publication-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py verify

optimization-publication-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py commit

optimization-publication-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py push

.PHONY: ch045-map-validation-publish-review ch045-map-validation-publish-stage
.PHONY: ch045-map-validation-publish-commit ch045-map-validation-publish-push
ch045-map-validation-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_ch045_map_validation.py review

ch045-map-validation-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_ch045_map_validation.py stage

ch045-map-validation-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_ch045_map_validation.py commit

ch045-map-validation-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_ch045_map_validation.py push

.PHONY: tr026-bitmap-intersection-publish-review tr026-bitmap-intersection-publish-stage
.PHONY: tr026-bitmap-intersection-publish-commit tr026-bitmap-intersection-publish-push
tr026-bitmap-intersection-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_tr026_bitmap_intersection.py review

tr026-bitmap-intersection-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_tr026_bitmap_intersection.py stage

tr026-bitmap-intersection-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_tr026_bitmap_intersection.py commit

tr026-bitmap-intersection-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/publish_tr026_bitmap_intersection.py push

.PHONY: optimization-review-publication-workflow
optimization-review-publication-workflow:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/optimization_publication.py \
		--history BENCHMARK.md \
		--source-term 'def stage' \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/optimization_publication.py \
		--history BENCHMARK.md \
		--source-term 'def review' \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source scripts/optimization_publication.py \
		--history BENCHMARK.md \
		--source-term 'def verify_staged' \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source make/resume-state.mk \
		--history BENCHMARK.md \
		--tail 100 \
		--term __no_match__
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_source_report.py \
		--source make/optimization-inspect.mk \
		--history BENCHMARK.md \
		--tail 12 \
		--term __no_match__
