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
