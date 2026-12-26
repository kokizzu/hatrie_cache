# SQL prefix index targets
format-sql-prefix-index:
	bash scripts/format-sql-prefix-index.sh

test-sql-prefix-index:
	bash scripts/test-sql-prefix-index.sh

benchmark-sql-prefix-index:
	bash scripts/benchmark-sql-prefix-index.sh

deliver-sql-prefix-index:
	bash scripts/deliver-sql-prefix-index.sh apply

check-sql-prefix-index-stage:
	bash scripts/deliver-sql-prefix-index.sh check

commit-sql-prefix-index:
	bash scripts/deliver-sql-prefix-index.sh commit

push-sql-prefix-index:
	bash scripts/deliver-sql-prefix-index.sh push

deliver-sql-borrowed-prefix-index:
	bash scripts/deliver-sql-borrowed-prefix-index.sh apply

check-sql-borrowed-prefix-index-stage:
	bash scripts/deliver-sql-borrowed-prefix-index.sh check

commit-sql-borrowed-prefix-index:
	bash scripts/deliver-sql-borrowed-prefix-index.sh commit

push-sql-borrowed-prefix-index:
	bash scripts/deliver-sql-borrowed-prefix-index.sh push



.PHONY: inspect-sql-prefix-index-delivery-script
inspect-sql-prefix-index-delivery-script:
	sh ./scripts/inspect-sql-prefix-index-delivery-script.sh
