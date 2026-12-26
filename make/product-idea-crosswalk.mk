# Product Idea Gaps crosswalk audit
.PHONY: test-product-idea-crosswalk-audit verify-product-idea-crosswalk
.PHONY: test-inspiration-crosswalk-audit inspect-core-catalog-crosswalk

test-product-idea-crosswalk-audit:
	python3 ./scripts/audit_product_idea_crosswalk.py --self-test

verify-product-idea-crosswalk:
	python3 ./scripts/audit_product_idea_crosswalk.py

test-inspiration-crosswalk-audit:
	python3 ./scripts/audit_inspiration_crosswalk.py --self-test

inspect-core-catalog-crosswalk:
	python3 ./scripts/audit_inspiration_crosswalk.py

# Canonical mechanisms and adoption across all six inventories
.PHONY: test-catalog-adoption verify-catalog-adoption
test-catalog-adoption:
	python3 -B -m unittest discover -s scripts -p 'test_catalog_adoption.py'

verify-catalog-adoption:
	python3 -B scripts/audit_catalog_adoption.py
