# Redpanda source map validation
.PHONY: test-redpanda-ideas-audit verify-redpanda-ideas

test-redpanda-ideas-audit:
	python3 ./scripts/audit_redpanda_ideas.py --self-test

verify-redpanda-ideas:
	python3 ./scripts/audit_redpanda_ideas.py
