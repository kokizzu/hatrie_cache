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
