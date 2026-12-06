.PHONY: format-m213-differential-consolidation test-m213-differential-consolidation race-m213-differential-consolidation benchmark-m213-differential-consolidation-baseline benchmark-m213-differential-consolidation
format-m213-differential-consolidation:
	bash scripts/format-m213-differential-consolidation.sh

test-m213-differential-consolidation:
	bash scripts/test-m213-differential-consolidation.sh

race-m213-differential-consolidation:
	bash scripts/race-m213-differential-consolidation.sh

benchmark-m213-differential-consolidation-baseline:
	bash scripts/benchmark-m213-differential-consolidation-baseline.sh

benchmark-m213-differential-consolidation:
	bash scripts/benchmark-m213-differential-consolidation.sh
