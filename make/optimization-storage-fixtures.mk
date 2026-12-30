# Sorted restore cleanup page reservation
.PHONY: inspect-restore-stale-page inspect-restore-stale-store profile-restore-stale-store
inspect-restore-stale-page:
	python3 -B scripts/restore_stale_page.py

inspect-restore-stale-store:
	python3 -B scripts/restore_stale_page.py --store

profile-restore-stale-store:
	python3 -B scripts/restore_stale_page.py --profile

# Persistent store binary decoding
.PHONY: inspect-cuckoo-restore
inspect-cuckoo-restore:
	python3 -B scripts/restore_stale_page.py --cuckoo-restore

.PHONY: test-cuckoo-restore-safety
test-cuckoo-restore-safety:
	python3 -B scripts/restore_stale_page.py --cuckoo-restore-safety

.PHONY: benchmark-cuckoo-restore
benchmark-cuckoo-restore:
	python3 -B scripts/restore_stale_page.py --cuckoo-restore-cpu

.PHONY: inspect-xor-restore
inspect-xor-restore:
	python3 -B scripts/restore_stale_page.py --xor-restore

.PHONY: test-xor-restore-safety
test-xor-restore-safety:
	python3 -B scripts/restore_stale_page.py --xor-restore-safety

.PHONY: benchmark-xor-restore
benchmark-xor-restore:
	python3 -B scripts/restore_stale_page.py --xor-restore-cpu

.PHONY: inspect-leveldb-hot-xor
inspect-leveldb-hot-xor:
	python3 -B scripts/restore_stale_page.py --hot-xor

.PHONY: test-leveldb-hot-xor-safety
test-leveldb-hot-xor-safety:
	python3 -B scripts/restore_stale_page.py --hot-xor-safety

.PHONY: benchmark-leveldb-hot-xor
benchmark-leveldb-hot-xor:
	python3 -B scripts/restore_stale_page.py --hot-xor-cpu

.PHONY: inspect-leveldb-hot-fixed
inspect-leveldb-hot-fixed:
	python3 -B scripts/restore_stale_page.py --hot-fixed

.PHONY: test-leveldb-hot-fixed-safety
test-leveldb-hot-fixed-safety:
	python3 -B scripts/restore_stale_page.py --hot-fixed-safety

.PHONY: benchmark-leveldb-hot-fixed
benchmark-leveldb-hot-fixed:
	python3 -B scripts/restore_stale_page.py --hot-fixed-cpu

.PHONY: inspect-leveldb-hot-bytes
inspect-leveldb-hot-bytes:
	python3 -B scripts/restore_stale_page.py --hot-bytes

.PHONY: test-leveldb-hot-bytes-safety
test-leveldb-hot-bytes-safety:
	python3 -B scripts/restore_stale_page.py --hot-bytes-safety

.PHONY: benchmark-leveldb-hot-bytes
benchmark-leveldb-hot-bytes:
	python3 -B scripts/restore_stale_page.py --hot-bytes-cpu

.PHONY: inspect-snapshot-base64-validation
inspect-snapshot-base64-validation:
	python3 -B scripts/restore_stale_page.py --base64-validation

.PHONY: test-snapshot-base64-safety
test-snapshot-base64-safety:
	python3 -B scripts/restore_stale_page.py --base64-safety

.PHONY: benchmark-snapshot-base64
benchmark-snapshot-base64:
	python3 -B scripts/restore_stale_page.py --base64-cpu

.PHONY: test-shared-decode-baseline inspect-shared-decode-resources
test-shared-decode-baseline:
	python3 -B scripts/restore_stale_page.py --shared-baseline

inspect-shared-decode-resources:
	python3 -B scripts/restore_stale_page.py --shared

.PHONY: inspect-restore-caller-fallback inspect-restore-separate-readers test-restore-readers-race
inspect-restore-caller-fallback:
	python3 -B scripts/restore_stale_page.py --caller-fallback

inspect-restore-separate-readers:
	python3 -B scripts/restore_stale_page.py --separate-readers

test-restore-readers-race:
	python3 -B scripts/restore_stale_page.py --race-readers

.PHONY: test-restore-decode-lengths
test-restore-decode-lengths:
	python3 -B scripts/restore_stale_page.py --decode-lengths

.PHONY: inspect-restore-string-decode inspect-restore-decode-resources
inspect-restore-string-decode:
	python3 -B scripts/restore_stale_page.py --string-decode

inspect-restore-decode-resources:
	python3 -B scripts/restore_stale_page.py --decode-resources

.PHONY: inspect-restore-decode-result inspect-restore-string-result
inspect-restore-decode-result:
	python3 -B scripts/restore_stale_page.py --decode-resources --named-result

inspect-restore-string-result:
	python3 -B scripts/restore_stale_page.py --string-decode --named-result

.PHONY: inspect-restore-mixed-result
inspect-restore-mixed-result:
	python3 -B scripts/restore_stale_page.py --string-decode --named-result --mixed

.PHONY: inspect-restore-scalar-result inspect-restore-scalar-primary
inspect-restore-scalar-result:
	python3 -B scripts/restore_stale_page.py --scalar

inspect-restore-scalar-primary:
	python3 -B scripts/restore_stale_page.py --scalar-primary

.PHONY: check-restore-decode-controls check-restore-process-controls
check-restore-decode-controls:
	python3 -B scripts/restore_decode_controls.py

check-restore-process-controls:
	python3 -B scripts/restore_decode_controls.py --process

# Pebble generation capture and replay
.PHONY: test-rpd167-profile rpd167-profile
test-rpd167-profile:
	python3 -B -m unittest discover -s scripts -p 'test_rpd167_profile.py' -v

rpd167-profile:
	python3 -B scripts/rpd167_profile.py

.PHONY: rpd167-fixed-profile
rpd167-fixed-profile:
	python3 -B scripts/rpd167_profile.py --fixed

.PHONY: rpd167-parity rpd167-race rpd167-heap rpd167-paired
rpd167-parity rpd167-race rpd167-heap rpd167-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: rpd167-paired-002
rpd167-paired-002:
	python3 -B scripts/fts073_controls.py --rpd167 paired-002

.PHONY: rpd150merge-bytes rpd150merge-race rpd150merge-paired
rpd150merge-bytes rpd150merge-race rpd150merge-paired:
	python3 -B scripts/fts073_controls.py --rpd150merge $(subst rpd150merge-,,$@)

.PHONY: rpd150-keys
rpd150-keys:
	python3 -B scripts/fts073_controls.py --rpd150 keys

.PHONY: rpd150keys-parity rpd150keys-race rpd150keys-primary rpd150keys-exact
rpd150keys-parity rpd150keys-race rpd150keys-primary rpd150keys-exact:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: rpd149-parity rpd149-race rpd149-heap rpd149-paired
.PHONY: rpd150-parity rpd150-race rpd150-heap rpd150-paired rpd150spare-parity rpd150spare-race
rpd149-parity rpd149-race rpd149-heap rpd149-paired rpd150-parity rpd150-race rpd150-heap rpd150-paired rpd150spare-parity rpd150spare-race:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Replication metrics
.PHONY: rpd186-parity rpd186-race rpd186-paired
rpd186-parity rpd186-race rpd186-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Compact peer payload decoding
.PHONY: rpd132-parity rpd132-race rpd132-heap rpd132-paired
rpd132-parity rpd132-race rpd132-heap rpd132-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Journal tail encoding
.PHONY: inspect-rpd102-frames
inspect-rpd102-frames:
	python3 -B scripts/bloom_restore_frames.py --compact-frames

.PHONY: test-rpd102-pull race-rpd102-pull benchmark-rpd102-pull-paired
test-rpd102-pull:
	python3 -B scripts/fts073_controls.py --rpd102 parity

race-rpd102-pull:
	python3 -B scripts/fts073_controls.py --rpd102 race

benchmark-rpd102-pull-paired:
	python3 -B scripts/fts073_controls.py --rpd102 paired

# Segmented journal scans
.PHONY: inspect-journal-plain race-journal-plain
inspect-journal-plain:
	python3 -B scripts/bloom_restore_frames.py --journal-plain

race-journal-plain:
	python3 -B scripts/fts073_controls.py --journal-plain-race

.PHONY: inspect-journal-physical
inspect-journal-physical:
	python3 -B scripts/bloom_restore_frames.py --journal-physical

.PHONY: inspect-journal-sites
inspect-journal-sites:
	python3 -B scripts/fts073_controls.py --journal-sites

.PHONY: inspect-journal-batch-control
inspect-journal-batch-control:
	python3 -B scripts/fts073_controls.py --journal-batch-control

.PHONY: inspect-journal-direct-costs inspect-journal-fixed-costs
inspect-journal-direct-costs inspect-journal-fixed-costs:
	python3 -B scripts/fts073_controls.py --journal-costs $(patsubst inspect-journal-%-costs,%,$@)

.PHONY: inspect-journal-frames
inspect-journal-frames:
	python3 -B scripts/bloom_restore_frames.py --journal-frames

.PHONY: jrn001-parity jrn001-race jrn001-paired
jrn001-parity jrn001-race jrn001-paired:
	python3 -B scripts/fts073_controls.py --jrn001 $(patsubst jrn001-%,%,$@)

.PHONY: jrn002-parity jrn002-race jrn002-paired
jrn002-parity jrn002-race jrn002-paired:
	python3 -B scripts/fts073_controls.py --jrn002 $(patsubst jrn002-%,%,$@)

.PHONY: jrn003-parity jrn003-race jrn003-paired
jrn003-parity jrn003-race jrn003-paired:
	python3 -B scripts/fts073_controls.py --jrn003 $(patsubst jrn003-%,%,$@)

.PHONY: inspect-rpd101-entry race-rpd101-entry benchmark-rpd101-entry-paired
inspect-rpd101-entry:
	python3 -B scripts/fts073_controls.py --rpd101-entry costs

race-rpd101-entry:
	python3 -B scripts/fts073_controls.py --rpd101-entry race

benchmark-rpd101-entry-paired:
	python3 -B scripts/fts073_controls.py --rpd101-entry paired

.PHONY: test-rpd101-snapshot race-rpd101-snapshot benchmark-rpd101-snapshot-paired
test-rpd101-snapshot:
	python3 -B scripts/fts073_controls.py --rpd101-snapshot parity

race-rpd101-snapshot:
	python3 -B scripts/fts073_controls.py --rpd101-snapshot race

benchmark-rpd101-snapshot-paired:
	python3 -B scripts/fts073_controls.py --rpd101-snapshot paired

.PHONY: inspect-rpd101-paths
inspect-rpd101-paths:
	python3 -B scripts/bloom_restore_frames.py --tail-paths

.PHONY: inspect-rpd101-snapshot
inspect-rpd101-snapshot:
	python3 -B scripts/bloom_restore_frames.py --tail-snapshot

.PHONY: inspect-rpd101-memory
inspect-rpd101-memory:
	python3 -B scripts/bloom_restore_frames.py --tail-memory

.PHONY: inspect-rpd101-tail
inspect-rpd101-tail:
	bash scripts/test_primary_fixtures.sh rpd101

.PHONY: test-rpd101-tail race-rpd101-tail benchmark-rpd101-tail-paired
test-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 parity

race-rpd101-tail:
	python3 -B scripts/fts073_controls.py --rpd101 race

benchmark-rpd101-tail-paired:
	python3 -B scripts/fts073_controls.py --rpd101 paired

# Journal producer retry semantics
.PHONY: inspect-producer-order
inspect-producer-order:
	bash scripts/test_primary_fixtures.sh producer-order

# Portable filter snapshot restoration
.PHONY: rpd197-parity rpd197-race rpd197-paired
rpd197-parity rpd197-race rpd197-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: rpd197-paired-002
rpd197-paired-002:
	python3 -B scripts/fts073_controls.py --rpd197 paired-002

.PHONY: test-rpd197-frames inspect-rpd197-frames
test-rpd197-frames:
	python3 -B -m unittest discover -s scripts -p 'test_bloom_restore_frames.py'

inspect-rpd197-frames:
	python3 -B scripts/bloom_restore_frames.py
