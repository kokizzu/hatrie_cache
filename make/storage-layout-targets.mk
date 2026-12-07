.PHONY: format-disk-placement test-disk-placement test-race-disk-placement benchmark-disk-placement deliver-disk-placement commit-disk-placement push-disk-placement
format-disk-placement:
	bash ./scripts/format-disk-placement.sh
test-disk-placement:
	bash ./scripts/test-disk-placement.sh
test-race-disk-placement:
	bash ./scripts/test-race-disk-placement.sh
benchmark-disk-placement:
	bash ./scripts/benchmark-disk-placement.sh
deliver-disk-placement:
	bash ./scripts/deliver-disk-placement.sh preview
commit-disk-placement:
	bash ./scripts/deliver-disk-placement.sh commit
push-disk-placement:
	bash ./scripts/deliver-disk-placement.sh push

.PHONY: format-read-amplification test-read-amplification test-race-read-amplification benchmark-read-amplification deliver-read-amplification commit-read-amplification push-read-amplification
format-read-amplification:
	bash ./scripts/format-read-amplification.sh
test-read-amplification:
	bash ./scripts/test-read-amplification.sh
test-race-read-amplification:
	bash ./scripts/test-race-read-amplification.sh
benchmark-read-amplification:
	bash ./scripts/benchmark-read-amplification.sh
deliver-read-amplification:
	bash ./scripts/deliver-read-amplification.sh preview
commit-read-amplification:
	bash ./scripts/deliver-read-amplification.sh commit
push-read-amplification:
	bash ./scripts/deliver-read-amplification.sh push

.PHONY: format-storage-tier test-storage-tier test-race-storage-tier benchmark-storage-tier deliver-storage-tier commit-storage-tier push-storage-tier
format-storage-tier:
	bash ./scripts/format-storage-tier.sh
test-storage-tier:
	bash ./scripts/test-storage-tier.sh
test-race-storage-tier:
	bash ./scripts/test-race-storage-tier.sh
benchmark-storage-tier:
	bash ./scripts/benchmark-storage-tier.sh
deliver-storage-tier:
	bash ./scripts/deliver-storage-tier.sh preview
commit-storage-tier:
	bash ./scripts/deliver-storage-tier.sh commit
push-storage-tier:
	bash ./scripts/deliver-storage-tier.sh push

.PHONY: format-part-cache-policy test-part-cache-policy test-race-part-cache-policy benchmark-part-cache-policy deliver-part-cache-policy commit-part-cache-policy push-part-cache-policy
format-part-cache-policy:
	bash ./scripts/format-part-cache-policy.sh
test-part-cache-policy:
	bash ./scripts/test-part-cache-policy.sh
test-race-part-cache-policy:
	bash ./scripts/test-race-part-cache-policy.sh
benchmark-part-cache-policy:
	bash ./scripts/benchmark-part-cache-policy.sh
deliver-part-cache-policy:
	bash ./scripts/deliver-part-cache-policy.sh preview
commit-part-cache-policy:
	bash ./scripts/deliver-part-cache-policy.sh commit
push-part-cache-policy:
	bash ./scripts/deliver-part-cache-policy.sh push

.PHONY: format-granule-sizing test-granule-sizing test-race-granule-sizing benchmark-granule-sizing deliver-granule-sizing commit-granule-sizing push-granule-sizing
format-granule-sizing:
	bash ./scripts/format-granule-sizing.sh
test-granule-sizing:
	bash ./scripts/test-granule-sizing.sh
test-race-granule-sizing:
	bash ./scripts/test-race-granule-sizing.sh
benchmark-granule-sizing:
	bash ./scripts/benchmark-granule-sizing.sh
deliver-granule-sizing:
	bash ./scripts/deliver-granule-sizing.sh preview
commit-granule-sizing:
	bash ./scripts/deliver-granule-sizing.sh commit
push-granule-sizing:
	bash ./scripts/deliver-granule-sizing.sh push

.PHONY: format-remote-part test-remote-part test-race-remote-part benchmark-remote-part deliver-remote-part commit-remote-part push-remote-part
format-remote-part:
	bash ./scripts/format-remote-part.sh
test-remote-part:
	bash ./scripts/test-remote-part.sh
test-race-remote-part:
	bash ./scripts/test-race-remote-part.sh
benchmark-remote-part:
	bash ./scripts/benchmark-remote-part.sh
deliver-remote-part:
	bash ./scripts/deliver-remote-part.sh preview
commit-remote-part:
	bash ./scripts/deliver-remote-part.sh commit
push-remote-part:
	bash ./scripts/deliver-remote-part.sh push

.PHONY: format-json-subcolumns test-json-subcolumns test-race-json-subcolumns benchmark-json-subcolumns deliver-json-subcolumns commit-json-subcolumns push-json-subcolumns
format-json-subcolumns:
	bash ./scripts/format-json-subcolumns.sh
test-json-subcolumns:
	bash ./scripts/test-json-subcolumns.sh
test-race-json-subcolumns:
	bash ./scripts/test-race-json-subcolumns.sh
benchmark-json-subcolumns:
	bash ./scripts/benchmark-json-subcolumns.sh
deliver-json-subcolumns:
	bash ./scripts/deliver-json-subcolumns.sh preview
commit-json-subcolumns:
	bash ./scripts/deliver-json-subcolumns.sh commit
push-json-subcolumns:
	bash ./scripts/deliver-json-subcolumns.sh push
