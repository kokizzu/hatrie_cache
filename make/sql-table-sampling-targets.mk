show-sql-sampling-engine:
	sh ./scripts/show-sql-sampling-engine.sh

test-sql-table-sampling:
	sh ./scripts/test-sql-table-sampling.sh

show-sql-row-stream-fallback:
	sh ./scripts/show-sql-row-stream-fallback.sh

format-sql-table-sampling:
	sh ./scripts/format-sql-table-sampling.sh

benchmark-sql-table-sampling:
	sh ./scripts/benchmark-sql-table-sampling.sh

test-ch042-hattrie-sampling-aa-gate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover \
		-s scripts -p 'test_ch042_hattrie_sampling_aa.py' -v

benchmark-ch042-hattrie-sampling-aa:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch042_hattrie_sampling_aa.py --phase control

benchmark-ch042-hattrie-sampling-candidate:
	PYTHONDONTWRITEBYTECODE=1 python3 -B scripts/ch042_hattrie_sampling_aa.py --phase candidate

verify-sql-table-sampling:
	sh ./scripts/verify-sql-table-sampling.sh

inspect-sql-table-sampling:
	sh ./scripts/inspect-sql-table-sampling.sh

commit-sql-table-sampling:
	sh ./scripts/commit-sql-table-sampling.sh

push-sql-table-sampling:
	sh ./scripts/push-sql-table-sampling.sh
