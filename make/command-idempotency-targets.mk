test-command-idempotency:
		bash scripts/test-command-idempotency.sh

.PHONY: race-command-idempotency
race-command-idempotency:
		bash scripts/race-command-idempotency.sh

benchmark-command-idempotency:
		bash scripts/benchmark-command-idempotency.sh

inspect-command-idempotency:
		bash scripts/deliver-command-idempotency.sh status

deliver-command-idempotency:
		bash scripts/deliver-command-idempotency.sh apply

commit-command-idempotency:
		bash scripts/deliver-command-idempotency.sh commit

push-command-idempotency:
		bash scripts/deliver-command-idempotency.sh push
