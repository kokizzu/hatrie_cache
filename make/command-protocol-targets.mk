show-concurrency-coverage:
	sh ./scripts/show-concurrency-coverage.sh

test-command-concurrency:
	sh ./scripts/test-command-concurrency.sh

test-command-concurrency-race:
	sh ./scripts/test-command-concurrency-race.sh

verify-command-concurrency:
	sh ./scripts/verify-command-concurrency.sh

format-command-concurrency:
	sh ./scripts/format-command-concurrency.sh

inspect-command-concurrency:
	sh ./scripts/inspect-command-concurrency.sh

commit-command-concurrency:
	sh ./scripts/commit-command-concurrency.sh

push-command-concurrency:
	sh ./scripts/push-command-concurrency.sh

test-command-protocol:
	sh ./scripts/test-command-protocol.sh

.PHONY: test-conditional-command
test-conditional-command:
	sh ./scripts/test-conditional-command.sh

.PHONY: benchmark-conditional-command
benchmark-conditional-command:
	sh ./scripts/benchmark-conditional-command.sh

.PHONY: format-conditional-command
format-conditional-command:
	sh ./scripts/format-conditional-command.sh

.PHONY: race-conditional-command
race-conditional-command:
	sh ./scripts/race-conditional-command.sh

.PHONY: review-conditional-command commit-conditional-command push-conditional-command
review-conditional-command:
	sh ./scripts/review-conditional-command.sh

commit-conditional-command:
	sh ./scripts/commit-conditional-command.sh

push-conditional-command:
	sh ./scripts/push-conditional-command.sh

format-command-protocol:
	sh ./scripts/format-command-protocol.sh

commit-command-protocol:
	sh ./scripts/commit-command-protocol.sh

push-command-protocol:
	sh ./scripts/push-command-protocol.sh

.PHONY: format-command-idempotency
format-command-idempotency:
	sh ./scripts/format-command-idempotency.sh

.PHONY: test-command-journal-wire
test-command-journal-wire:
	sh ./scripts/test-command-journal-wire.sh

.PHONY: test-idempotency-wire
test-idempotency-wire:
	sh ./scripts/test-idempotency-wire.sh

.PHONY: test-journal-idempotency-config
test-journal-idempotency-config:
	sh ./scripts/test-journal-idempotency-config.sh

command-support:
	./scripts/command-support.sh
