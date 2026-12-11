# async-http-workflow-targets
.PHONY: test-async-http
test-async-http:
	sh ./scripts/test-async-http.sh

.PHONY: benchmark-async-http
benchmark-async-http:
	sh ./scripts/benchmark-async-http.sh

.PHONY: deliver-async-http
deliver-async-http:
	sh ./scripts/deliver-async-http.sh apply

.PHONY: check-async-http-stage
check-async-http-stage:
	sh ./scripts/deliver-async-http.sh check

.PHONY: commit-async-http
commit-async-http:
	sh ./scripts/deliver-async-http.sh commit

.PHONY: push-async-http
push-async-http:
	sh ./scripts/deliver-async-http.sh push

.PHONY: test-deliver-async-http
test-deliver-async-http:
	bash ./scripts/test-deliver-async-http.sh
