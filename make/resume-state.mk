.PHONY: resume-state-checkpoint

resume-state-checkpoint:
	python3 scripts/resume_state_checkpoint.py

include make/optimization.mk
include make/optimization-inspect.mk
include make/optimization-candidate-review.mk
include make/optimization-ch028.mk
include make/tt024-text-prefix-optimization.mk
include make/optimization-publication.mk
include make/maintenance.mk
include make/modularization-maintenance.mk
.PHONY: test-frontier-read-hold-safe-since-baseline benchmark-frontier-read-hold-safe-since-baseline
test-frontier-read-hold-safe-since-baseline:
	bash ./scripts/test-frontier-read-hold-safe-since-baseline.sh

benchmark-frontier-read-hold-safe-since-baseline:
	bash ./scripts/benchmark-frontier-read-hold-safe-since-baseline.sh

.PHONY: optimization-safesince-publish-review optimization-safesince-publish-register optimization-safesince-publish-stage optimization-safesince-publish-verify optimization-safesince-publish-commit optimization-safesince-publish-push
optimization-safesince-publish-review:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py review

optimization-safesince-publish-register:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py register

optimization-safesince-publish-stage:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py stage

optimization-safesince-publish-verify:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py verify

optimization-safesince-publish-commit:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py commit

optimization-safesince-publish-push:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/optimization_publication.py push

.PHONY: test-optimization-publication
test-optimization-publication:
	PYTHONDONTWRITEBYTECODE=1 python3 scripts/test_optimization_publication.py
