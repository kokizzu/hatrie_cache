# SQL subscription frontier workflow targets
test-sql-subscription-frontier:
	sh ./scripts/test-sql-subscription-frontier.sh

format-sql-subscription-frontier:
	sh ./scripts/format-sql-subscription-frontier.sh

benchmark-sql-subscription-frontier:
	sh ./scripts/benchmark-sql-subscription-frontier.sh

deliver-subscription-frontiers:
	sh ./scripts/deliver-subscription-frontiers.sh apply

commit-subscription-frontiers:
	sh ./scripts/deliver-subscription-frontiers.sh commit

push-subscription-frontiers:
	sh ./scripts/deliver-subscription-frontiers.sh push
