.PHONY: test-auth-identity
test-auth-identity:
	sh ./scripts/test-auth-identity.sh
.PHONY: test-monitoring-identity
test-monitoring-identity:
	sh ./scripts/test-monitoring-identity.sh
.PHONY: deliver-pluggable-monitoring-identity
deliver-pluggable-monitoring-identity:
	sh ./scripts/deliver-pluggable-monitoring-identity.sh
.PHONY: test-external-ndjson
test-external-ndjson:
	sh ./scripts/test-external-ndjson.sh
.PHONY: deliver-external-ndjson
deliver-external-ndjson:
	sh ./scripts/deliver-external-ndjson.sh
.PHONY: test-pgwire-server
test-pgwire-server:
	sh ./scripts/test-pgwire-server.sh
.PHONY: test-pgwire-sql-adapter
test-pgwire-sql-adapter:
	sh ./scripts/test-pgwire-sql-adapter.sh
.PHONY: format-pgwire
format-pgwire:
	sh ./scripts/format-pgwire.sh
.PHONY: deliver-pgwire
deliver-pgwire:
	sh ./scripts/deliver-pgwire.sh
.PHONY: test-external-arrow
test-external-arrow:
	sh ./scripts/test-external-arrow.sh
.PHONY: add-arrow-dependency
add-arrow-dependency:
	sh ./scripts/add-arrow-dependency.sh
.PHONY: show-arrow-api
show-arrow-api:
	sh ./scripts/show-arrow-api.sh
.PHONY: tidy-arrow-dependency
tidy-arrow-dependency:
	sh ./scripts/tidy-arrow-dependency.sh
.PHONY: deliver-arrow-interchange
deliver-arrow-interchange:
	sh ./scripts/deliver-arrow-interchange.sh
.PHONY: audit-grafana-integration
audit-grafana-integration:
	sh ./scripts/audit-grafana-integration.sh
.PHONY: test-grafana-integration
test-grafana-integration:
	sh ./scripts/test-grafana-integration.sh
.PHONY: deliver-grafana-integration
deliver-grafana-integration:
	sh ./scripts/deliver-grafana-integration.sh
.PHONY: audit-openapi-management
audit-openapi-management:
	sh ./scripts/audit-openapi-management.sh
.PHONY: test-openapi-management
test-openapi-management:
	sh ./scripts/test-openapi-management.sh
.PHONY: deliver-openapi-management
deliver-openapi-management:
	sh ./scripts/deliver-openapi-management.sh
.PHONY: audit-notebook-integration
audit-notebook-integration:
	sh ./scripts/audit-notebook-integration.sh
.PHONY: test-notebook-integration
test-notebook-integration:
	sh ./scripts/test-notebook-integration.sh
.PHONY: deliver-notebook-integration
deliver-notebook-integration:
	sh ./scripts/deliver-notebook-integration.sh
.PHONY: deliver-pgwire-extended
deliver-pgwire-extended:
	sh ./scripts/deliver-pgwire-extended.sh
.PHONY: check-pgwire-client-tools
check-pgwire-client-tools:
	sh ./scripts/check-pgwire-client-tools.sh
.PHONY: inspect-pgwire-protocol
inspect-pgwire-protocol:
	sh ./scripts/inspect-pgwire-protocol.sh
.PHONY: format-sql-external
format-sql-external:
	sh ./scripts/format-sql-external.sh

.PHONY: deliver-sql-external-streaming
deliver-sql-external-streaming:
	sh ./scripts/deliver-sql-external-streaming.sh
.PHONY: bench-sql-external-streaming
bench-sql-external-streaming:
	sh ./scripts/bench-sql-external-streaming.sh
.PHONY: inspect-sql-indexes
inspect-sql-indexes:
	sh ./scripts/inspect-sql-indexes.sh
