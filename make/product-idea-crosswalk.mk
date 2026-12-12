# Product Idea Gaps crosswalk audit
.PHONY: test-product-idea-crosswalk-audit verify-product-idea-crosswalk

test-product-idea-crosswalk-audit:
	python3 ./scripts/audit_product_idea_crosswalk.py --self-test

verify-product-idea-crosswalk:
	python3 ./scripts/audit_product_idea_crosswalk.py
