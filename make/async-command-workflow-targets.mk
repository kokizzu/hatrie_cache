# Async command workflow targets
.PHONY: inspect-command-surface
inspect-command-surface:
	sh ./scripts/inspect-command-surface.sh

.PHONY: inspect-async-write-core
inspect-async-write-core:
	sh ./scripts/inspect-async-write-core.sh

.PHONY: inspect-async-http-core
inspect-async-http-core:
	sh ./scripts/inspect-async-http-core.sh

.PHONY: test-async-command
test-async-command:
	sh ./scripts/test-async-command.sh

.PHONY: format-async-command
format-async-command:
	sh ./scripts/format-async-command.sh

.PHONY: benchmark-async-command
benchmark-async-command:
	sh ./scripts/benchmark-async-command.sh

.PHONY: deliver-async-command
deliver-async-command:
	sh ./scripts/deliver-async-command.sh apply

.PHONY: commit-async-command
commit-async-command:
	sh ./scripts/deliver-async-command.sh commit

.PHONY: push-async-command
push-async-command:
	sh ./scripts/deliver-async-command.sh push
