test-ch030-group-key-budget:
	bash scripts/test-ch030-group-key-budget.sh

format-ch030-group-key-budget:
	bash scripts/format-ch030-group-key-budget.sh

benchmark-ch030-group-key-budget-baseline:
	bash scripts/benchmark-ch030-group-key-budget.sh baseline

benchmark-ch030-group-key-budget: format-ch030-group-key-budget
	bash scripts/benchmark-ch030-group-key-budget.sh

review-ch030-group-key-budget:
	bash scripts/review-ch030-group-key-budget.sh

commit-ch030-group-key-budget:
	bash scripts/commit-ch030-group-key-budget.sh

push-ch030-group-key-budget:
	bash scripts/push-ch030-group-key-budget.sh

deliver-ch030-group-key-budget: test-ch030-group-key-budget benchmark-ch030-group-key-budget review-ch030-group-key-budget commit-ch030-group-key-budget push-ch030-group-key-budget
