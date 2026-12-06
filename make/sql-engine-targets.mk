# pipeline-stage-targets
format-pipeline-stages:
	bash ./scripts/format-pipeline-stages.sh

test-pipeline-stages:
	bash ./scripts/test-pipeline-stages.sh

test-race-pipeline-stages:
	bash ./scripts/test-race-pipeline-stages.sh

benchmark-pipeline-stages:
	bash ./scripts/benchmark-pipeline-stages.sh

deliver-pipeline-stages:
	bash ./scripts/deliver-pipeline-stages.sh preview

commit-pipeline-stages:
	bash ./scripts/deliver-pipeline-stages.sh commit

push-pipeline-stages:
	bash ./scripts/deliver-pipeline-stages.sh push

# columnar-layout-selection-targets
format-columnar-layout-selection:
	bash ./scripts/format-columnar-layout-selection.sh

test-columnar-layout-selection:
	bash ./scripts/test-columnar-layout-selection.sh

test-race-columnar-layout-selection:
	bash ./scripts/test-race-columnar-layout-selection.sh

benchmark-columnar-layout-selection:
	bash ./scripts/benchmark-columnar-layout-selection.sh

deliver-columnar-layout-selection:
	bash ./scripts/deliver-columnar-layout-selection.sh preview

commit-columnar-layout-selection:
	bash ./scripts/deliver-columnar-layout-selection.sh commit

push-columnar-layout-selection:
	bash ./scripts/deliver-columnar-layout-selection.sh push

# columnar-vertical-merge-targets
format-columnar-vertical-merge:
	bash ./scripts/format-columnar-vertical-merge.sh

test-columnar-vertical-merge:
	bash ./scripts/test-columnar-vertical-merge.sh

test-race-columnar-vertical-merge:
	bash ./scripts/test-race-columnar-vertical-merge.sh

benchmark-columnar-vertical-merge:
	bash ./scripts/benchmark-columnar-vertical-merge.sh

deliver-columnar-vertical-merge:
	bash ./scripts/deliver-columnar-vertical-merge.sh preview

commit-columnar-vertical-merge:
	bash ./scripts/deliver-columnar-vertical-merge.sh commit

push-columnar-vertical-merge:
	bash ./scripts/deliver-columnar-vertical-merge.sh push

# rollup-ttl-targets
format-rollup-ttl:
	bash ./scripts/format-rollup-ttl.sh

test-rollup-ttl:
	bash ./scripts/test-rollup-ttl.sh

test-race-rollup-ttl:
	bash ./scripts/test-race-rollup-ttl.sh

benchmark-rollup-ttl:
	bash ./scripts/benchmark-rollup-ttl.sh

deliver-rollup-ttl:
	bash ./scripts/deliver-rollup-ttl.sh preview

commit-rollup-ttl:
	bash ./scripts/deliver-rollup-ttl.sh commit

push-rollup-ttl:
	bash ./scripts/deliver-rollup-ttl.sh push

# aggregate-collections-targets
format-aggregate-collections:
	bash ./scripts/format-aggregate-collections.sh

test-aggregate-collections:
	bash ./scripts/test-aggregate-collections.sh

test-race-aggregate-collections:
	bash ./scripts/test-race-aggregate-collections.sh

benchmark-aggregate-collections:
	bash ./scripts/benchmark-aggregate-collections.sh

deliver-aggregate-collections:
	bash ./scripts/deliver-aggregate-collections.sh preview

commit-aggregate-collections:
	bash ./scripts/deliver-aggregate-collections.sh commit

push-aggregate-collections:
	bash ./scripts/deliver-aggregate-collections.sh push

# array-join-targets
format-array-join:
	bash ./scripts/format-array-join.sh

test-array-join:
	bash ./scripts/test-array-join.sh

test-race-array-join:
	bash ./scripts/test-race-array-join.sh

benchmark-array-join:
	bash ./scripts/benchmark-array-join.sh

deliver-array-join:
	bash ./scripts/deliver-array-join.sh preview

commit-array-join:
	bash ./scripts/deliver-array-join.sh commit

push-array-join:
	bash ./scripts/deliver-array-join.sh push

# with-fill-query-targets
format-with-fill-query:
	bash ./scripts/format-with-fill-query.sh

test-with-fill-query:
	bash ./scripts/test-with-fill-query.sh

test-with-fill-package:
	bash ./scripts/test-with-fill-package.sh

race-with-fill-query:
	bash ./scripts/race-with-fill-query.sh

benchmark-with-fill-query:
	bash ./scripts/benchmark-with-fill-query.sh

deliver-with-fill-query:
	bash ./scripts/deliver-with-fill-query.sh preview

commit-with-fill-query:
	bash ./scripts/deliver-with-fill-query.sh commit

push-with-fill-query:
	bash ./scripts/deliver-with-fill-query.sh push
