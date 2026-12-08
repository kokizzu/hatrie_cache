# codec-format-workflow-targets
.PHONY: format-watermark
format-watermark:
	bash ./scripts/format-watermark.sh

.PHONY: test-watermark
test-watermark:
	bash ./scripts/test-watermark.sh

.PHONY: test-race-watermark
test-race-watermark:
	bash ./scripts/test-race-watermark.sh

.PHONY: benchmark-watermark
benchmark-watermark:
	bash ./scripts/benchmark-watermark.sh

.PHONY: deliver-watermark
deliver-watermark:
	bash ./scripts/deliver-watermark.sh preview

.PHONY: commit-watermark
commit-watermark:
	bash ./scripts/deliver-watermark.sh commit

.PHONY: push-watermark
push-watermark:
	bash ./scripts/deliver-watermark.sh push

.PHONY: format-nullable-bitmap
format-nullable-bitmap:
	bash ./scripts/format-nullable-bitmap.sh

.PHONY: test-nullable-bitmap
test-nullable-bitmap:
	bash ./scripts/test-nullable-bitmap.sh

.PHONY: test-race-nullable-bitmap
test-race-nullable-bitmap:
	bash ./scripts/test-race-nullable-bitmap.sh

.PHONY: benchmark-nullable-bitmap
benchmark-nullable-bitmap:
	bash ./scripts/benchmark-nullable-bitmap.sh

.PHONY: deliver-nullable-bitmap
deliver-nullable-bitmap:
	bash ./scripts/deliver-nullable-bitmap.sh preview

.PHONY: commit-nullable-bitmap
commit-nullable-bitmap:
	bash ./scripts/deliver-nullable-bitmap.sh commit

.PHONY: push-nullable-bitmap
push-nullable-bitmap:
	bash ./scripts/deliver-nullable-bitmap.sh push

.PHONY: format-gorilla-float
format-gorilla-float:
	bash ./scripts/format-gorilla-float.sh

.PHONY: test-gorilla-float
test-gorilla-float:
	bash ./scripts/test-gorilla-float.sh

.PHONY: test-race-gorilla-float
test-race-gorilla-float:
	bash ./scripts/test-race-gorilla-float.sh

.PHONY: benchmark-gorilla-float
benchmark-gorilla-float:
	bash ./scripts/benchmark-gorilla-float.sh

.PHONY: deliver-gorilla-float
deliver-gorilla-float:
	bash ./scripts/deliver-gorilla-float.sh preview

.PHONY: commit-gorilla-float
commit-gorilla-float:
	bash ./scripts/deliver-gorilla-float.sh commit

.PHONY: push-gorilla-float
push-gorilla-float:
	bash ./scripts/deliver-gorilla-float.sh push

.PHONY: format-codec-selection
format-codec-selection:
	bash ./scripts/format-codec-selection.sh

.PHONY: test-codec-selection
test-codec-selection:
	bash ./scripts/test-codec-selection.sh

.PHONY: test-race-codec-selection
test-race-codec-selection:
	bash ./scripts/test-race-codec-selection.sh

.PHONY: benchmark-codec-selection
benchmark-codec-selection:
	bash ./scripts/benchmark-codec-selection.sh

.PHONY: deliver-codec-selection
deliver-codec-selection:
	bash ./scripts/deliver-codec-selection.sh preview

.PHONY: commit-codec-selection
commit-codec-selection:
	bash ./scripts/deliver-codec-selection.sh commit

.PHONY: push-codec-selection
push-codec-selection:
	bash ./scripts/deliver-codec-selection.sh push

.PHONY: format-differential-multiset
format-differential-multiset:
	bash ./scripts/format-differential-multiset.sh

.PHONY: test-differential-multiset
test-differential-multiset:
	bash ./scripts/test-differential-multiset.sh

.PHONY: test-race-differential-multiset
test-race-differential-multiset:
	bash ./scripts/test-race-differential-multiset.sh

.PHONY: benchmark-differential-multiset
benchmark-differential-multiset:
	bash ./scripts/benchmark-differential-multiset.sh

.PHONY: deliver-differential-multiset
deliver-differential-multiset:
	bash ./scripts/deliver-differential-multiset.sh preview

.PHONY: commit-differential-multiset
commit-differential-multiset:
	bash ./scripts/deliver-differential-multiset.sh commit

.PHONY: push-differential-multiset
push-differential-multiset:
	bash ./scripts/deliver-differential-multiset.sh push

.PHONY: format-bitpacked-numeric
format-bitpacked-numeric:
	bash ./scripts/format-bitpacked-numeric.sh

.PHONY: test-bitpacked-numeric
test-bitpacked-numeric:
	bash ./scripts/test-bitpacked-numeric.sh

.PHONY: test-race-bitpacked-numeric
test-race-bitpacked-numeric:
	bash ./scripts/test-race-bitpacked-numeric.sh

.PHONY: benchmark-bitpacked-numeric
benchmark-bitpacked-numeric:
	bash ./scripts/benchmark-bitpacked-numeric.sh

.PHONY: deliver-bitpacked-numeric
deliver-bitpacked-numeric:
	bash ./scripts/deliver-bitpacked-numeric.sh preview

.PHONY: commit-bitpacked-numeric
commit-bitpacked-numeric:
	bash ./scripts/deliver-bitpacked-numeric.sh commit

.PHONY: push-bitpacked-numeric
push-bitpacked-numeric:
	bash ./scripts/deliver-bitpacked-numeric.sh push
