release-build:
	sh ./scripts/release-build.sh

.PHONY: verify-release-reproducibility
verify-release-reproducibility:
	sh ./scripts/verify-release-reproducibility.sh

review-release-reproducibility:
	sh ./scripts/review-release-reproducibility.sh

commit-release-reproducibility:
	sh ./scripts/commit-release-reproducibility.sh

release-sbom:
	sh ./scripts/release-sbom.sh

verify-vulnerabilities:
	sh ./scripts/verify-vulnerabilities.sh

review-toolchain-security:
	sh ./scripts/review-toolchain-security.sh

commit-toolchain-security:
	sh ./scripts/commit-toolchain-security.sh

verify-long-running:
	sh ./scripts/verify-long-running.sh

format-release-tooling:
	sh ./scripts/format-release-tooling.sh

commit-release-ci:
	sh ./scripts/commit-release-ci.sh

push-release-ci:
	sh ./scripts/push-release-ci.sh
