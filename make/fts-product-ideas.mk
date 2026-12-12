# Full-text search source map validation
.PHONY: test-fts-product-ideas-audit verify-fts-product-ideas

test-fts-product-ideas-audit:
	python3 ./scripts/audit_fts_product_ideas.py --self-test

verify-fts-product-ideas:
	python3 ./scripts/audit_fts_product_ideas.py
