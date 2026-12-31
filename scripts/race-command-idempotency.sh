#!/usr/bin/env bash
set -euo pipefail

go test -race ./hat/hatCache -run '^(TestCommandJournal(Idempotency|IdempotencyReplicated)|TestCommandIdempotencyBatchPayload|TestCommandIdempotencyNestedBatch(FingerprintParity|ScratchClearsAndBounds)|TestCommandFingerprintWriterClearsPayload)$' -count=1
