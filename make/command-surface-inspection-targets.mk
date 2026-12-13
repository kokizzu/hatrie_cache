.PHONY: inspect-command-atomic
inspect-command-atomic:
	sh ./scripts/inspect-command-surface.sh atomic

.PHONY: inspect-command-ingest
inspect-command-ingest:
	sh ./scripts/inspect-command-surface.sh ingest

.PHONY: inspect-command-replication
inspect-command-replication:
	sh ./scripts/inspect-command-surface.sh replication

.PHONY: inspect-command-types
inspect-command-types:
	sh ./scripts/inspect-command-surface.sh types

.PHONY: inspect-command-locate
inspect-command-locate:
	sh ./scripts/inspect-command-surface.sh locate

.PHONY: inspect-command-request
inspect-command-request:
	sh ./scripts/inspect-command-surface.sh request

.PHONY: inspect-command-defs
inspect-command-defs:
	sh ./scripts/inspect-command-surface.sh defs

inspect-command-request-type:
	sh ./scripts/inspect-command-request.sh
