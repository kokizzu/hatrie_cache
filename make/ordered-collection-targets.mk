# C222 top-K and C223 ordered-merge targets
test-topk-c222:
	bash scripts/test-topk-c222.sh

benchmark-topk-c222:
	bash scripts/benchmark-topk-c222.sh

format-topk-c222:
	bash scripts/format-topk-c222.sh

race-topk-c222:
	bash scripts/race-topk-c222.sh

test-c223-merge:
	bash scripts/test-c223-merge.sh

benchmark-c223-merge:
	bash scripts/benchmark-c223-merge.sh

format-c223-merge:
	bash scripts/format-c223-merge.sh

race-c223-merge:
	bash scripts/race-c223-merge.sh
