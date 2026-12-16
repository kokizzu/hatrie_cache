# SQL query planning, projection and scheduler candidates
.PHONY: test-sql-projection-frontier
test-sql-projection-frontier:
	sh ./scripts/test-sql-projection-frontier.sh

.PHONY: format-sql-projection-frontier
format-sql-projection-frontier:
	sh ./scripts/format-sql-projection-frontier.sh

.PHONY: verify-sql-projection-frontier
verify-sql-projection-frontier:
	sh ./scripts/verify-sql-projection-frontier.sh

.PHONY: benchmark-sql-projection-frontier
benchmark-sql-projection-frontier:
	sh ./scripts/benchmark-sql-projection-frontier.sh

.PHONY: test-race-sql-projection-frontier
test-race-sql-projection-frontier:
	sh ./scripts/test-race-sql-projection-frontier.sh

.PHONY: security-sql-projection-frontier
security-sql-projection-frontier:
	sh ./scripts/security-sql-projection-frontier.sh

.PHONY: inspect-sql-projection-frontier
inspect-sql-projection-frontier:
	sh ./scripts/inspect-sql-projection-frontier.sh

.PHONY: deliver-sql-projection-frontier-commit
deliver-sql-projection-frontier-commit:
	sh ./scripts/deliver-sql-projection-frontier.sh commit

.PHONY: deliver-sql-projection-frontier-push
deliver-sql-projection-frontier-push:
	sh ./scripts/deliver-sql-projection-frontier.sh push

.PHONY: test-sql-typed-arrangements
test-sql-typed-arrangements:
	sh ./scripts/test-sql-typed-arrangements.sh

.PHONY: benchmark-sql-typed-arrangements
benchmark-sql-typed-arrangements:
	sh ./scripts/benchmark-sql-typed-arrangements.sh

.PHONY: format-sql-typed-arrangements
format-sql-typed-arrangements:
	sh ./scripts/format-sql-typed-arrangements.sh

.PHONY: verify-sql-typed-arrangements
verify-sql-typed-arrangements:
	sh ./scripts/verify-sql-typed-arrangements.sh

.PHONY: test-race-sql-typed-arrangements
test-race-sql-typed-arrangements:
	sh ./scripts/test-race-sql-typed-arrangements.sh

.PHONY: security-sql-typed-arrangements
security-sql-typed-arrangements:
	sh ./scripts/security-sql-typed-arrangements.sh

.PHONY: inspect-sql-typed-arrangements
inspect-sql-typed-arrangements:
	sh ./scripts/inspect-sql-typed-arrangements.sh

.PHONY: deliver-sql-typed-arrangements-commit
deliver-sql-typed-arrangements-commit:
	sh ./scripts/deliver-sql-typed-arrangements.sh commit

.PHONY: deliver-sql-typed-arrangements-push
deliver-sql-typed-arrangements-push:
	sh ./scripts/deliver-sql-typed-arrangements.sh push

.PHONY: test-sql-refresh-scheduler-budget
test-sql-refresh-scheduler-budget:
	sh ./scripts/test-sql-refresh-scheduler-budget.sh

.PHONY: benchmark-sql-refresh-scheduler-budget
benchmark-sql-refresh-scheduler-budget:
	sh ./scripts/benchmark-sql-refresh-scheduler-budget.sh

.PHONY: format-sql-refresh-scheduler-budget
format-sql-refresh-scheduler-budget:
	sh ./scripts/format-sql-refresh-scheduler-budget.sh

.PHONY: verify-sql-refresh-scheduler-budget
verify-sql-refresh-scheduler-budget:
	sh ./scripts/verify-sql-refresh-scheduler-budget.sh

.PHONY: test-race-sql-refresh-scheduler-budget
test-race-sql-refresh-scheduler-budget:
	sh ./scripts/test-race-sql-refresh-scheduler-budget.sh

.PHONY: security-sql-refresh-scheduler-budget
security-sql-refresh-scheduler-budget:
	sh ./scripts/security-sql-refresh-scheduler-budget.sh

.PHONY: inspect-sql-refresh-scheduler-budget
inspect-sql-refresh-scheduler-budget:
	sh ./scripts/inspect-sql-refresh-scheduler-budget.sh

.PHONY: deliver-sql-refresh-scheduler-budget-commit
deliver-sql-refresh-scheduler-budget-commit:
	sh ./scripts/deliver-sql-refresh-scheduler-budget.sh commit

.PHONY: deliver-sql-refresh-scheduler-budget-push
deliver-sql-refresh-scheduler-budget-push:
	sh ./scripts/deliver-sql-refresh-scheduler-budget.sh push

.PHONY: verify-adopted-query-engine-ideas
verify-adopted-query-engine-ideas:
	sh ./scripts/verify-adopted-query-engine-ideas.sh

.PHONY: inspect-adopted-query-engine-ideas
inspect-adopted-query-engine-ideas:
	sh ./scripts/inspect-adopted-query-engine-ideas.sh

.PHONY: deliver-adopted-query-engine-ideas-commit
deliver-adopted-query-engine-ideas-commit:
	sh ./scripts/deliver-adopted-query-engine-ideas.sh commit

.PHONY: deliver-adopted-query-engine-ideas-push
deliver-adopted-query-engine-ideas-push:
	sh ./scripts/deliver-adopted-query-engine-ideas.sh push
