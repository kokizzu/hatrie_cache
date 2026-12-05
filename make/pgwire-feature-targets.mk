# pgwire-feature-targets
.PHONY: format-pgwire-buffer-reuse test-pgwire-buffer-reuse test-pgwire-package benchmark-pgwire-buffer-baseline benchmark-pgwire-buffer-reuse race-pgwire-buffer-reuse
format-pgwire-buffer-reuse:
	bash scripts/format-pgwire-buffer-reuse.sh
test-pgwire-buffer-reuse:
	bash scripts/test-pgwire-buffer-reuse.sh
test-pgwire-package:
	bash scripts/test-pgwire-package.sh
benchmark-pgwire-buffer-baseline:
	bash scripts/benchmark-pgwire-buffer-baseline.sh
benchmark-pgwire-buffer-reuse:
	bash scripts/benchmark-pgwire-buffer-reuse.sh
race-pgwire-buffer-reuse:
	bash scripts/race-pgwire-buffer-reuse.sh

.PHONY: stage-pgwire-buffer-reuse commit-pgwire-buffer-reuse push-pgwire-buffer-reuse
stage-pgwire-buffer-reuse:
	bash scripts/deliver-pgwire-buffer-reuse.sh stage
commit-pgwire-buffer-reuse:
	bash scripts/deliver-pgwire-buffer-reuse.sh commit
push-pgwire-buffer-reuse:
	bash scripts/deliver-pgwire-buffer-reuse.sh push

.PHONY: format-pgwire-response-buffer test-pgwire-response-buffer benchmark-pgwire-response-buffer-baseline benchmark-pgwire-response-buffer race-pgwire-response-buffer
format-pgwire-response-buffer:
	bash scripts/format-pgwire-response-buffer.sh
test-pgwire-response-buffer:
	bash scripts/test-pgwire-response-buffer.sh
benchmark-pgwire-response-buffer-baseline:
	bash scripts/benchmark-pgwire-response-buffer-baseline.sh
benchmark-pgwire-response-buffer:
	bash scripts/benchmark-pgwire-response-buffer.sh
race-pgwire-response-buffer:
	bash scripts/race-pgwire-response-buffer.sh

.PHONY: stage-pgwire-response-buffer commit-pgwire-response-buffer push-pgwire-response-buffer
stage-pgwire-response-buffer:
	bash scripts/deliver-pgwire-response-buffer.sh stage
commit-pgwire-response-buffer:
	bash scripts/deliver-pgwire-response-buffer.sh commit
push-pgwire-response-buffer:
	bash scripts/deliver-pgwire-response-buffer.sh push

.PHONY: format-pgwire-row-encoding test-pgwire-row-encoding benchmark-pgwire-row-encoding-baseline benchmark-pgwire-row-encoding race-pgwire-row-encoding
format-pgwire-row-encoding:
	bash scripts/format-pgwire-row-encoding.sh
test-pgwire-row-encoding:
	bash scripts/test-pgwire-row-encoding.sh
benchmark-pgwire-row-encoding-baseline:
	bash scripts/benchmark-pgwire-row-encoding-baseline.sh
benchmark-pgwire-row-encoding:
	bash scripts/benchmark-pgwire-row-encoding.sh
race-pgwire-row-encoding:
	bash scripts/race-pgwire-row-encoding.sh

.PHONY: stage-pgwire-row-encoding commit-pgwire-row-encoding push-pgwire-row-encoding
stage-pgwire-row-encoding:
	bash scripts/deliver-pgwire-row-encoding.sh stage
commit-pgwire-row-encoding:
	bash scripts/deliver-pgwire-row-encoding.sh commit
push-pgwire-row-encoding:
	bash scripts/deliver-pgwire-row-encoding.sh push

.PHONY: format-pgwire-row-description test-pgwire-row-description benchmark-pgwire-row-description-baseline benchmark-pgwire-row-description race-pgwire-row-description
format-pgwire-row-description:
	bash scripts/format-pgwire-row-description.sh
test-pgwire-row-description:
	bash scripts/test-pgwire-row-description.sh
benchmark-pgwire-row-description-baseline:
	bash scripts/benchmark-pgwire-row-description-baseline.sh
benchmark-pgwire-row-description:
	bash scripts/benchmark-pgwire-row-description.sh
race-pgwire-row-description:
	bash scripts/race-pgwire-row-description.sh

.PHONY: stage-pgwire-row-description commit-pgwire-row-description push-pgwire-row-description
stage-pgwire-row-description:
	bash scripts/deliver-pgwire-row-description.sh stage
commit-pgwire-row-description:
	bash scripts/deliver-pgwire-row-description.sh commit
push-pgwire-row-description:
	bash scripts/deliver-pgwire-row-description.sh push

.PHONY: format-pgwire-scalar-message test-pgwire-scalar-message benchmark-pgwire-scalar-message-baseline benchmark-pgwire-scalar-message race-pgwire-scalar-message
format-pgwire-scalar-message:
	bash scripts/format-pgwire-scalar-message.sh
test-pgwire-scalar-message:
	bash scripts/test-pgwire-scalar-message.sh
benchmark-pgwire-scalar-message-baseline:
	bash scripts/benchmark-pgwire-scalar-message-baseline.sh
benchmark-pgwire-scalar-message:
	bash scripts/benchmark-pgwire-scalar-message.sh
race-pgwire-scalar-message:
	bash scripts/race-pgwire-scalar-message.sh

.PHONY: stage-pgwire-scalar-message commit-pgwire-scalar-message push-pgwire-scalar-message
stage-pgwire-scalar-message:
	bash scripts/deliver-pgwire-scalar-message.sh stage
commit-pgwire-scalar-message:
	bash scripts/deliver-pgwire-scalar-message.sh commit
push-pgwire-scalar-message:
	bash scripts/deliver-pgwire-scalar-message.sh push

.PHONY: format-pgwire-fixed-message test-pgwire-fixed-message benchmark-pgwire-fixed-message-baseline benchmark-pgwire-fixed-message race-pgwire-fixed-message
format-pgwire-fixed-message:
	bash scripts/format-pgwire-fixed-message.sh
test-pgwire-fixed-message:
	bash scripts/test-pgwire-fixed-message.sh
benchmark-pgwire-fixed-message-baseline:
	bash scripts/benchmark-pgwire-fixed-message-baseline.sh
benchmark-pgwire-fixed-message:
	bash scripts/benchmark-pgwire-fixed-message.sh
race-pgwire-fixed-message:
	bash scripts/race-pgwire-fixed-message.sh

.PHONY: stage-pgwire-fixed-message commit-pgwire-fixed-message push-pgwire-fixed-message
stage-pgwire-fixed-message:
	bash scripts/deliver-pgwire-fixed-message.sh stage
commit-pgwire-fixed-message:
	bash scripts/deliver-pgwire-fixed-message.sh commit
push-pgwire-fixed-message:
	bash scripts/deliver-pgwire-fixed-message.sh push

.PHONY: format-pgwire-parameter-description test-pgwire-parameter-description benchmark-pgwire-parameter-description-baseline benchmark-pgwire-parameter-description race-pgwire-parameter-description
format-pgwire-parameter-description:
	bash scripts/format-pgwire-parameter-description.sh
test-pgwire-parameter-description:
	bash scripts/test-pgwire-parameter-description.sh
benchmark-pgwire-parameter-description-baseline:
	bash scripts/benchmark-pgwire-parameter-description-baseline.sh
benchmark-pgwire-parameter-description:
	bash scripts/benchmark-pgwire-parameter-description.sh
race-pgwire-parameter-description:
	bash scripts/race-pgwire-parameter-description.sh

.PHONY: stage-pgwire-parameter-description commit-pgwire-parameter-description push-pgwire-parameter-description
stage-pgwire-parameter-description:
	bash scripts/deliver-pgwire-parameter-description.sh stage
commit-pgwire-parameter-description:
	bash scripts/deliver-pgwire-parameter-description.sh commit
push-pgwire-parameter-description:
	bash scripts/deliver-pgwire-parameter-description.sh push
