.PHONY: audit-two-week-compatibility
audit-two-week-compatibility:
	sh ./scripts/audit-two-week-compatibility.sh

.PHONY: deliver-two-week-compatibility-audit
deliver-two-week-compatibility-audit:
	sh ./scripts/deliver-two-week-compatibility-audit.sh
