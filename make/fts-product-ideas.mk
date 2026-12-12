# Full-text search source map validation
.PHONY: test-fts-product-ideas-audit verify-fts-product-ideas verify-fts-catalog-crosswalk

test-fts-product-ideas-audit:
	python3 ./scripts/audit_fts_product_ideas.py --self-test

verify-fts-product-ideas:
	python3 ./scripts/audit_fts_product_ideas.py

verify-fts-catalog-crosswalk:
	python3 ./scripts/audit_fts_product_ideas.py --crosswalk-only
