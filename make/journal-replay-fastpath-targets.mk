.PHONY: test-journal-replay-fastpath
test-journal-replay-fastpath:
	sh ./scripts/test-journal-replay-fastpath.sh test

.PHONY: format-journal-replay-fastpath
format-journal-replay-fastpath:
	sh ./scripts/test-journal-replay-fastpath.sh format

.PHONY: race-journal-replay-fastpath
race-journal-replay-fastpath:
	sh ./scripts/test-journal-replay-fastpath.sh race

.PHONY: benchmark-journal-replay-fastpath
benchmark-journal-replay-fastpath:
	sh ./scripts/test-journal-replay-fastpath.sh bench
