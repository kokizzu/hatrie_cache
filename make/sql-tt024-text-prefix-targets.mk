.PHONY: sql-prefix-parity sql-prefix-race sql-prefix-paired
sql-prefix-parity sql-prefix-race sql-prefix-paired:
	python3 -B scripts/sql_prefix_stream.py --scan $(subst sql-prefix-,,$@)

.PHONY: sql-prefix-isolated
sql-prefix-isolated: test-sql-prefix-controls
	python3 -B scripts/sql_prefix_stream.py --isolated

.PHONY: sql-prefix-warm-profile
sql-prefix-warm-profile: test-sql-prefix-controls
	python3 -B scripts/sql_prefix_stream.py --warm-profile

.PHONY: test-sql-prefix-controls sql-prefix-warm sql-prefix-stack-series
sql-prefix-stack-series: test-sql-prefix-controls
	python3 -B scripts/sql_prefix_stream.py --stack-series

test-sql-prefix-controls:
	python3 -B -m unittest discover -s scripts -p 'test_sql_prefix_stream.py'

sql-prefix-warm: test-sql-prefix-controls
	python3 -B scripts/sql_prefix_stream.py --warm

.PHONY: test-sql-prefix-stream sql-prefix-stream-bytes sql-prefix-profile
sql-prefix-profile:
	python3 -B scripts/sql_prefix_stream.py --profile-primary

sql-prefix-stream-bytes:
	python3 -B scripts/sql_prefix_stream.py

test-sql-prefix-stream:
	bash scripts/test-tt024-text-prefix.sh stream

test-tt024-text-prefix:
	bash scripts/test-tt024-text-prefix.sh

format-tt024-text-prefix:
	bash scripts/format-tt024-text-prefix.sh

benchmark-tt024-text-prefix:
	bash scripts/benchmark-tt024-text-prefix.sh

review-tt024-text-prefix:
	bash scripts/review-tt024-text-prefix.sh

commit-tt024-text-prefix:
	COMMIT_MESSAGE='$(COMMIT_MESSAGE)' bash scripts/commit-tt024-text-prefix.sh

push-tt024-text-prefix:
	bash scripts/push-tt024-text-prefix.sh
