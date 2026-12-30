# Verify pending test fixtures independently of production edits.
.PHONY: test-fixed-binary-decode-owned
test-fixed-binary-decode-owned:
	python3 -B scripts/restore_stale_page.py --fixed-binary-decode

.PHONY: test-fixed-binary-decode-safety
test-fixed-binary-decode-safety:
	python3 -B scripts/restore_stale_page.py --fixed-binary-decode-safety

.PHONY: benchmark-fixed-binary-decode-owned
benchmark-fixed-binary-decode-owned:
	python3 -B scripts/restore_stale_page.py --fixed-binary-decode-cpu

.PHONY: test-binary-value-bytes-owned
test-binary-value-bytes-owned:
	python3 -B scripts/restore_stale_page.py --binary-value-bytes

.PHONY: test-binary-value-bytes-safety
test-binary-value-bytes-safety:
	python3 -B scripts/restore_stale_page.py --binary-value-bytes-safety

.PHONY: benchmark-binary-value-bytes-owned
benchmark-binary-value-bytes-owned:
	python3 -B scripts/restore_stale_page.py --binary-value-bytes-cpu

.PHONY: test-xor-snapshot-owned
test-xor-snapshot-owned:
	python3 -B scripts/restore_stale_page.py --xor-owned

.PHONY: test-xor-snapshot-safety
test-xor-snapshot-safety:
	python3 -B scripts/restore_stale_page.py --xor-owned-safety

.PHONY: benchmark-xor-snapshot-owned
benchmark-xor-snapshot-owned:
	python3 -B scripts/restore_stale_page.py --xor-owned-cpu

.PHONY: test-cuckoo-snapshot-owned
test-cuckoo-snapshot-owned:
	python3 -B scripts/restore_stale_page.py --cuckoo-owned

.PHONY: test-cuckoo-snapshot-safety
test-cuckoo-snapshot-safety:
	python3 -B scripts/restore_stale_page.py --cuckoo-owned-safety

.PHONY: benchmark-cuckoo-snapshot-owned
benchmark-cuckoo-snapshot-owned:
	python3 -B scripts/restore_stale_page.py --cuckoo-owned-cpu

.PHONY: test-bloom-snapshot-owned
test-bloom-snapshot-owned:
	bash scripts/test_primary_fixtures.sh bloom-owned

.PHONY: test-bloom-snapshot-heap
test-bloom-snapshot-heap:
	bash scripts/test_primary_fixtures.sh bloom-heap

.PHONY: test-bloom-snapshot-inputs
test-bloom-snapshot-inputs:
	bash scripts/test_primary_fixtures.sh bloom-inputs

.PHONY: test-bloom-snapshot-interop
test-bloom-snapshot-interop:
	bash scripts/test_primary_fixtures.sh bloom-interop

.PHONY: benchmark-bloom-snapshot-owned
benchmark-bloom-snapshot-owned:
	bash scripts/test_primary_fixtures.sh bloom-cpu

.PHONY: test-hll-snapshot-owned
test-hll-snapshot-owned:
	bash scripts/test_primary_fixtures.sh hll-owned

.PHONY: test-hll-snapshot-heap
test-hll-snapshot-heap:
	bash scripts/test_primary_fixtures.sh hll-heap

.PHONY: test-hll-snapshot-inputs
test-hll-snapshot-inputs:
	bash scripts/test_primary_fixtures.sh hll-inputs

.PHONY: test-hll-snapshot-interop
test-hll-snapshot-interop:
	bash scripts/test_primary_fixtures.sh hll-interop

.PHONY: benchmark-hll-snapshot-owned
benchmark-hll-snapshot-owned:
	bash scripts/test_primary_fixtures.sh hll-cpu

.PHONY: test-bitmap-snapshot-interop
test-bitmap-snapshot-interop:
	bash scripts/test_primary_fixtures.sh bitmap-interop

.PHONY: test-roaring-snapshot-frames
test-roaring-snapshot-frames:
	bash scripts/test_primary_fixtures.sh roaring-frames

.PHONY: test-roaring-snapshot-split
test-roaring-snapshot-split:
	bash scripts/test_primary_fixtures.sh roaring-split

.PHONY: test-roaring-snapshot-heap
test-roaring-snapshot-heap:
	bash scripts/test_primary_fixtures.sh roaring-heap

.PHONY: test-roaring-snapshot-race-vet
test-roaring-snapshot-race-vet:
	bash scripts/test_primary_fixtures.sh roaring-race

.PHONY: test-roaring-snapshot-inputs
test-roaring-snapshot-inputs:
	bash scripts/test_primary_fixtures.sh roaring-inputs

.PHONY: benchmark-roaring-snapshot-split
benchmark-roaring-snapshot-split:
	bash scripts/test_primary_fixtures.sh roaring-cpu

.PHONY: test-sparse-snapshot-primary
test-sparse-snapshot-primary:
	bash scripts/test_primary_fixtures.sh sparse-snapshot

.PHONY: test-sparse-snapshot-split
test-sparse-snapshot-split:
	bash scripts/test_primary_fixtures.sh sparse-split

.PHONY: test-sparse-snapshot-heap
test-sparse-snapshot-heap:
	bash scripts/test_primary_fixtures.sh sparse-heap

.PHONY: test-sparse-snapshot-race-vet
test-sparse-snapshot-race-vet:
	bash scripts/test_primary_fixtures.sh sparse-race

.PHONY: test-sparse-snapshot-inputs
test-sparse-snapshot-inputs:
	bash scripts/test_primary_fixtures.sh sparse-inputs

.PHONY: benchmark-sparse-snapshot-split
benchmark-sparse-snapshot-split:
	bash scripts/test_primary_fixtures.sh sparse-cpu

.PHONY: test-sparse-snapshot-reuse
test-sparse-snapshot-reuse:
	bash scripts/test_primary_fixtures.sh sparse-reuse

.PHONY: test-rpd216-sparse-replication
test-rpd216-sparse-replication:
	bash scripts/test_primary_fixtures.sh rpd216

.PHONY: test-fts260-command-prefix
test-fts260-command-prefix:
	bash scripts/test_primary_fixtures.sh fts260

.PHONY: test-fts087-call
test-fts087-call:
	bash scripts/test_primary_fixtures.sh fts087

.PHONY: inspect-call-direct race-call-direct
inspect-call-direct:
	python3 -B scripts/bloom_restore_frames.py --call-direct

race-call-direct:
	python3 -B scripts/fts073_controls.py --call-direct race

.PHONY: benchmark-call-direct-prepared benchmark-call-direct-bound benchmark-call-direct-combined
benchmark-call-direct-prepared benchmark-call-direct-bound benchmark-call-direct-combined:
	python3 -B scripts/fts073_controls.py --call-direct $(patsubst benchmark-call-direct-%,%,$@)

.PHONY: inspect-call-costs
inspect-call-costs:
	python3 -B scripts/bloom_restore_frames.py --call-costs

.PHONY: test-call-variants race-call-variants
test-call-variants:
	python3 -B scripts/fts073_controls.py --call-parity

race-call-variants:
	python3 -B scripts/fts073_controls.py --call-race

.PHONY: benchmark-call-prepared benchmark-call-bound benchmark-call-combined
benchmark-call-prepared benchmark-call-bound benchmark-call-combined:
	python3 -B scripts/fts073_controls.py --call $(patsubst benchmark-call-%,%,$@)

include make/optimization-storage-fixtures.mk

# Geographic radius predicates
.PHONY: fts179-parity fts179-race fts179-paired
fts179-parity fts179-race fts179-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# HyperLogLog register validation
.PHONY: fts173-parity fts173-race fts173-paired
fts173-parity fts173-race fts173-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Time-series aggregation
.PHONY: fts160-parity fts160-race fts160-paired
fts160-parity fts160-race fts160-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Ranked and bitmap postings
.PHONY: fts159-parity fts159-race fts159-paired
fts159-parity fts159-race fts159-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts151-parity fts151-race fts151-paired
fts151-parity fts151-race fts151-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts150-parity fts150-race fts150-paired
.PHONY: fts150links-parity fts150links-race fts150links-paired fts150map-parity fts150map-race fts150map-paired
.PHONY: fts150cap-parity fts150cap-race fts150cap-paired
.PHONY: fts150delay-parity fts150delay-race fts150delay-paired
.PHONY: fts150byte-parity fts150byte-race fts150byte-paired
fts150cap-parity fts150cap-race fts150cap-paired \
fts150delay-parity fts150delay-race fts150delay-paired \
fts150byte-parity fts150byte-race fts150byte-paired \
fts150links-parity fts150links-race fts150links-paired fts150map-parity fts150map-race fts150map-paired \
fts150-parity fts150-race fts150-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts149-parity fts149-race fts149-paired
fts149-parity fts149-race fts149-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts147group-paired fts147group-extra-memory fts147cursor-distinct-memory
fts147group-extra-memory:
	python3 -B scripts/bloom_restore_frames.py --group-extra rankGroup

# CP4571 retired the single cursor. Keep its diagnostic separate.
fts147cursor-distinct-memory:
	python3 -B scripts/bloom_restore_frames.py --group-extra rankCursor

.PHONY: fts147group-parity fts147group-race fts147group-memory inspect-fts147group-frames
.PHONY: fts147cursor-paired fts147cursor-extra-memory
fts147cursor-extra-memory:
	python3 -B scripts/bloom_restore_frames.py --cursor-extra

.PHONY: fts147cursor-splits fts147cursor-parity fts147cursor-race fts147cursor-memory inspect-fts147cursor-frames
fts147cursor-splits:
	python3 -B scripts/bloom_restore_frames.py --cursor-splits

.PHONY: fts147rank-splits
fts147rank-splits:
	python3 -B scripts/bloom_restore_frames.py --ranked-splits

.PHONY: fts147rank-parity fts147rank-race fts147rank-memory inspect-fts147rank-frames
.PHONY: inspect-fts147find-frames fts147find-memory fts147find-parity fts147find-race fts147find-paired
.PHONY: inspect-fts147blocks-frames fts147blocks-memory fts147blocks-parity fts147blocks-race fts147blocks-paired
.PHONY: fts147seed-memory inspect-fts147seed-frames fts147seed-parity fts147seed-race fts147seed-extra-memory fts147seed-paired
fts147seed-extra-memory:
	python3 -B scripts/bloom_restore_frames.py --seed-extra

.PHONY: fts148ranges-parity fts148ranges-race fts148ranges-paired inspect-fts148ranges-frames fts148ranges-memory
.PHONY: fts148-parity fts148-race fts148-paired
fts148-parity fts148-race fts148-paired fts148ranges-parity fts148ranges-race fts148ranges-paired \
fts147rank-parity fts147rank-race fts147cursor-parity fts147cursor-race fts147cursor-paired \
fts147find-parity fts147find-race fts147find-paired \
fts147blocks-parity fts147blocks-race fts147blocks-paired \
fts147seed-parity fts147seed-race fts147seed-paired fts147group-parity fts147group-race fts147group-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts208-parity fts208-race fts208-paired
.PHONY: fts208refs-parity fts208refs-race fts208refs-paired fts208refs-memory inspect-fts208refs-frames
.PHONY: fts002ids-parity fts002ids-race fts002ids-paired fts002ids-memory
.PHONY: fts207-parity fts207-race fts207-paired
.PHONY: fts147-parity fts147-race fts147-paired
fts208refs-parity fts208refs-race fts208refs-paired \
fts002ids-parity fts002ids-race fts002ids-paired \
fts208-parity fts208-race fts208-paired \
fts207-parity fts207-race fts207-paired \
fts147-parity fts147-race fts147-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts112-parity fts112-race fts112-paired fts113-parity fts113-race fts113-paired fts114-parity fts114-race fts114-paired
.PHONY: fts205winner-race
fts205winner-race:
	python3 -B scripts/bloom_restore_frames.py --winner-race

ranked_sparse_checks := $(addprefix fts147sparse-,positions race growth parity paired pair)
.PHONY: $(ranked_sparse_checks)
$(ranked_sparse_checks):
	python3 -B scripts/bloom_restore_frames.py --sparse-seed $(lastword $(subst -, ,$@))

ranked_pair_checks := $(addprefix fts147bound-,positions race growth pair capacity parity paired)
.PHONY: $(ranked_pair_checks)
$(ranked_pair_checks):
	python3 -B scripts/bloom_restore_frames.py --pair-bound $(lastword $(subst -, ,$@))

ranked_borrow_spare_checks := $(addprefix fts206borrow-,reuse short ranked positions single race)
.PHONY: $(ranked_borrow_spare_checks)
$(ranked_borrow_spare_checks):
	python3 -B scripts/bloom_restore_frames.py --borrow-spare $(lastword $(subst -, ,$@))

.PHONY: inspect-fts206spare-frames fts206spare-memory fts206spare-race
fts206spare-race:
	python3 -B scripts/bloom_restore_frames.py --spare-drain-race

.PHONY: inspect-fts206drain-frames fts206drain-memory fts206drain-race
fts206drain-race:
	python3 -B scripts/bloom_restore_frames.py --reserved-drain-race

.PHONY: inspect-fts205drain-frames fts205drain-memory fts205drain-race
fts205drain-race:
	python3 -B scripts/bloom_restore_frames.py --typed-drain-race

.PHONY: inspect-fts205hole-frames fts205hole-memory fts205hole-race
fts205hole-race:
	python3 -B scripts/bloom_restore_frames.py --hole-race

.PHONY: inspect-fts205winner-frames fts205winner-memory
.PHONY: fts205-memory fts206-memory fts205both-memory fts205once-memory fts205first-memory
.PHONY: fts205map-memory fts205grow-memory
.PHONY: fts206single-memory inspect-fts206single-frames fts206single-parity fts206single-race
.PHONY: inspect-fts206grow-frames
.PHONY: inspect-fts206init-frames fts206init-memory
.PHONY: inspect-fts205init-frames fts205init-memory inspect-fts205initmap-frames fts205initmap-memory
.PHONY: fts201-memory inspect-fts201-frames fts201-parity fts201-race fts201-paired
.PHONY: fts194suffix-memory inspect-fts194suffix-frames fts194suffix-parity fts194suffix-race fts194suffix-paired
ranked_destinations := fts113 fts201 fts205 fts205drain fts206drain fts206spare fts206init fts194suffix fts205initsuffix
ranked_destination_checks := $(addsuffix -reuse,$(ranked_destinations)) $(addsuffix -short,$(ranked_destinations))
.PHONY: $(ranked_destination_checks)
$(ranked_destination_checks):
	python3 -B scripts/bloom_restore_frames.py --$(lastword $(subst -, ,$@)) $(firstword $(subst -, ,$@))

.PHONY: fts205initsuffix-memory inspect-fts205initsuffix-frames fts205initsuffix-parity fts205initsuffix-race
.PHONY: fts205suffix-memory inspect-fts205suffix-frames fts205suffix-parity fts205suffix-race
.PHONY: fts205repair-memory fts207-memory fts207fused-memory fts208-memory
.PHONY: fts112cover-memory inspect-fts112cover-frames fts112cover-parity fts112cover-race
.PHONY: fts207rank-memory inspect-fts207rank-frames
.PHONY: fts031rank-memory inspect-fts031rank-frames
.PHONY: fts112-memory inspect-fts112-frames fts113-memory inspect-fts113-frames
.PHONY: fts150-memory inspect-fts150-frames
.PHONY: fts150links-memory inspect-fts150links-frames
.PHONY: inspect-fts150delay-components
inspect-fts150delay-components:
	python3 -B scripts/bloom_restore_frames.py --delay-components

.PHONY: fts150delay-memory inspect-fts150delay-frames
.PHONY: fts150map-memory inspect-fts150map-frames
.PHONY: fts150byte-memory inspect-fts150byte-frames
.PHONY: fts109-memory fts109mixed-memory fts109disjoint-memory fts110multi-memory fts111-memory
.PHONY: fts109unary-memory
.PHONY: fts112score-memory
fts112score-memory \
fts109unary-memory \
fts109-memory fts109mixed-memory fts109disjoint-memory fts110multi-memory fts111-memory \
fts208refs-memory \
fts002ids-memory \
fts150byte-memory \
fts150delay-memory \
fts150links-memory fts150map-memory \
fts207rank-memory fts112cover-memory fts148ranges-memory fts147rank-memory fts147cursor-memory fts147group-memory \
fts031rank-memory fts147seed-memory fts147find-memory fts147blocks-memory \
fts112-memory fts113-memory fts150-memory \
fts205map-memory fts205grow-memory \
fts206single-memory fts206init-memory \
fts205init-memory fts205initmap-memory \
fts201-memory fts194suffix-memory \
fts205suffix-memory fts205initsuffix-memory \
fts205repair-memory fts207-memory fts207fused-memory fts208-memory \
fts205winner-memory fts205hole-memory fts205drain-memory fts206drain-memory fts206spare-memory \
fts205-memory fts206-memory fts205both-memory fts205once-memory fts205first-memory:
	python3 -B scripts/bloom_restore_frames.py --memory $(firstword $(subst -, ,$@))

.PHONY: inspect-fts002ids-frames inspect-fts208-frames inspect-fts207-frames inspect-fts207fused-frames
.PHONY: inspect-fts109-frames inspect-fts109disjoint-frames inspect-fts109unary-frames
inspect-fts109-frames inspect-fts109disjoint-frames inspect-fts109unary-frames \
inspect-fts208refs-frames \
inspect-fts002ids-frames inspect-fts208-frames inspect-fts207-frames inspect-fts207fused-frames:
	python3 -B scripts/bloom_restore_frames.py --frames $(word 2,$(subst -, ,$@))

.PHONY: inspect-fts205once-frames inspect-fts205first-frames
.PHONY: inspect-fts206-frames
.PHONY: inspect-fts205map-frames inspect-fts205grow-frames
.PHONY: inspect-fts112score-frames
.PHONY: inspect-fts205repair-frames
inspect-fts112score-frames \
inspect-fts206-frames \
inspect-fts206single-frames \
inspect-fts206grow-frames \
inspect-fts206init-frames \
inspect-fts205init-frames inspect-fts205initmap-frames \
inspect-fts201-frames inspect-fts194suffix-frames \
inspect-fts205suffix-frames inspect-fts205initsuffix-frames \
inspect-fts205map-frames inspect-fts205grow-frames \
inspect-fts150byte-frames \
inspect-fts150delay-frames \
inspect-fts150links-frames inspect-fts150map-frames \
inspect-fts207rank-frames inspect-fts112cover-frames inspect-fts148ranges-frames \
inspect-fts147rank-frames inspect-fts147cursor-frames inspect-fts147group-frames \
inspect-fts031rank-frames inspect-fts147seed-frames inspect-fts147find-frames inspect-fts147blocks-frames \
inspect-fts112-frames inspect-fts113-frames inspect-fts150-frames \
inspect-fts205repair-frames \
inspect-fts206spare-frames \
inspect-fts205hole-frames inspect-fts205drain-frames inspect-fts206drain-frames \
inspect-fts205winner-frames \
inspect-fts205once-frames inspect-fts205first-frames:
	python3 -B scripts/bloom_restore_frames.py --frames $(word 2,$(subst -, ,$@))

.PHONY: inspect-fts205both-frames
inspect-fts205both-frames:
	python3 -B scripts/bloom_restore_frames.py --combined-frames

.PHONY: inspect-fts205-frames
inspect-fts205-frames:
	python3 -B scripts/bloom_restore_frames.py --ranked

.PHONY: fts207rank-parity fts207rank-race fts207rank-paired
.PHONY: fts031rank-parity fts031rank-race fts031rank-paired
.PHONY: fts205-parity fts205-race fts205-paired
.PHONY: fts205-preflight fts205-report fts147sparse-report fts147bound-report
fts205-preflight:
	python3 -B scripts/fts073_controls.py --fts205-preflight

fts205-report fts147sparse-report fts147bound-report:
	python3 -B scripts/sql_secondary_controls.py $@

.PHONY: fts206-parity fts206-race fts206-paired
.PHONY: fts206init-parity fts206init-race fts206init-paired
.PHONY: fts205init-parity fts205init-race fts205initmap-parity fts205initmap-race
.PHONY: fts205map-parity fts205map-race fts205grow-parity fts205grow-race
.PHONY: fts205both-parity fts205both-race fts205both-paired
.PHONY: fts112score-parity fts112score-race fts112score-paired
fts112score-parity fts112score-race fts112score-paired \
fts205map-parity fts205map-race fts205grow-parity fts205grow-race \
fts207rank-parity fts207rank-race fts207rank-paired fts112cover-parity fts112cover-race \
fts031rank-parity fts031rank-race fts031rank-paired \
fts205both-parity fts205both-race fts205both-paired \
fts206-parity fts206-race fts206-paired \
fts206init-parity fts206init-race fts206init-paired \
fts205init-parity fts205init-race fts205initmap-parity fts205initmap-race \
fts206single-parity fts206single-race \
fts201-parity fts201-race fts201-paired \
fts194suffix-parity fts194suffix-race fts194suffix-paired \
fts205suffix-parity fts205suffix-race fts205initsuffix-parity fts205initsuffix-race \
fts205-parity fts205-race fts205-paired \
fts112-parity fts112-race fts112-paired fts113-parity fts113-race fts113-paired fts114-parity fts114-race fts114-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Physical-core comparisons for interrupted search controls
.PHONY: fts114-paired-002 fts135-paired-002 fts147-paired-002 fts148-paired-002 fts149-paired-002 fts151-paired-002 fts159-paired-002
fts114-paired-002 fts135-paired-002 fts147-paired-002 fts148-paired-002 fts149-paired-002 fts151-paired-002 fts159-paired-002:
	python3 -B scripts/fts073_controls.py --$(subst -paired-002,,$@) paired-002

# SQL RowBinary delta encoding and decoding
.PHONY: inspect-rpd202-frames
inspect-rpd202-frames:
	python3 -B scripts/delta_history_frames.py

.PHONY: rpd202single-screen rpd202single-race rpd202single-paired
rpd202single-screen rpd202single-race rpd202single-paired:
	python3 -B scripts/delta_single.py $(subst rpd202single-,,$@)

.PHONY: rpd202short-screen rpd202short-race rpd202short-paired
rpd202short-screen rpd202short-race rpd202short-paired:
	python3 -B scripts/delta_single.py --decode $(subst rpd202short-,,$@)

.PHONY: rpd202-paired-002 rpd202d-paired-002
rpd202-paired-002 rpd202d-paired-002:
	python3 -B scripts/fts073_controls.py --$(firstword $(subst -, ,$@)) paired-002

# Compact and bit-packed numeric codecs
.PHONY: inspect-rpd203-frames inspect-rpd204-frames inspect-rpd205-frames
.PHONY: inspect-rpd204inline-frames inspect-rpd205advance-frames inspect-rpd205shift-frames
.PHONY: inspect-rpd204compact-frames
.PHONY: inspect-fts204-frames inspect-rpd206-frames inspect-rpd207-frames
.PHONY: inspect-rpd208wide-frames
.PHONY: inspect-rpd208-frames inspect-fts209-frames
.PHONY: inspect-rpd147size-frames inspect-rpd147terminal-frames
.PHONY: inspect-rpd197plan-frames
.PHONY: inspect-fts167width-frames
.PHONY: inspect-fts207bound-frames
.PHONY: inspect-fts207floor-frames
.PHONY: inspect-fts207count-frames
.PHONY: inspect-rpd147header-frames
.PHONY: inspect-rpd207carry-frames
.PHONY: inspect-rpd207bool-frames
inspect-rpd207bool-frames \
inspect-rpd147header-frames \
inspect-rpd207carry-frames \
inspect-fts167width-frames \
inspect-fts207bound-frames \
inspect-fts207floor-frames \
inspect-fts207count-frames \
inspect-rpd197plan-frames \
inspect-rpd147size-frames inspect-rpd147terminal-frames \
inspect-rpd208wide-frames \
inspect-rpd208-frames inspect-fts209-frames \
inspect-fts204-frames inspect-rpd206-frames inspect-rpd207-frames \
inspect-rpd203-frames inspect-rpd204-frames inspect-rpd205-frames \
inspect-rpd204compact-frames \
inspect-rpd204inline-frames inspect-rpd205advance-frames inspect-rpd205shift-frames:
	python3 -B scripts/delta_history_frames.py --codec $(word 2,$(subst -, ,$@))

.PHONY: rpd203-parity rpd203-race rpd203-paired
.PHONY: rpd204-parity rpd204-race rpd204-paired
.PHONY: rpd205-parity rpd205-race rpd205-paired
.PHONY: rpd204inline-parity rpd204inline-race rpd204inline-paired
.PHONY: rpd204compact-parity rpd204compact-race rpd204compact-paired
.PHONY: rpd205shift-parity rpd205shift-race rpd205shift-paired
.PHONY: fts204-parity fts204-race fts204-paired rpd206-parity rpd206-race rpd206-paired
.PHONY: rpd207-parity rpd207-race rpd207-paired
.PHONY: rpd208wide-parity rpd208wide-race rpd208wide-paired
.PHONY: rpd208-parity rpd208-race rpd208-paired
.PHONY: fts209-parity fts209-race fts209-paired
.PHONY: rpd147size-parity rpd147size-race rpd147size-paired
.PHONY: rpd147terminal-parity rpd147terminal-race rpd147terminal-paired
.PHONY: rpd197plan-parity rpd197plan-race rpd197plan-paired
.PHONY: fts167width-parity fts167width-race fts167width-paired
.PHONY: fts207floor-parity fts207floor-race fts207floor-paired
.PHONY: fts207bound-parity fts207bound-race fts207bound-paired
.PHONY: fts207count-parity fts207count-race fts207count-paired
.PHONY: rpd147header-parity rpd147header-race rpd147header-paired
.PHONY: rpd207carry-parity rpd207carry-race rpd207carry-paired
.PHONY: rpd207bool-parity rpd207bool-race rpd207bool-paired
rpd207bool-parity rpd207bool-race rpd207bool-paired \
rpd147header-parity rpd147header-race rpd147header-paired \
rpd207carry-parity rpd207carry-race rpd207carry-paired \
fts167width-parity fts167width-race fts167width-paired \
fts207floor-parity fts207floor-race fts207floor-paired \
fts207bound-parity fts207bound-race fts207bound-paired \
fts207count-parity fts207count-race fts207count-paired \
rpd197plan-parity rpd197plan-race rpd197plan-paired \
rpd147size-parity rpd147size-race rpd147size-paired \
rpd147terminal-parity rpd147terminal-race rpd147terminal-paired \
fts209-parity fts209-race fts209-paired \
rpd208wide-parity rpd208wide-race rpd208wide-paired \
rpd208-parity rpd208-race rpd208-paired \
rpd207-parity rpd207-race rpd207-paired \
fts204-parity fts204-race fts204-paired rpd206-parity rpd206-race rpd206-paired \
rpd203-parity rpd203-race rpd203-paired rpd204-parity rpd204-race rpd204-paired \
rpd204compact-parity rpd204compact-race rpd204compact-paired \
rpd204inline-parity rpd204inline-race rpd204inline-paired rpd205-parity rpd205-race rpd205-paired \
rpd205shift-parity rpd205shift-race rpd205shift-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: rpd202-parity rpd202-race rpd202-paired
.PHONY: rpd202d-parity rpd202d-race rpd202d-paired
.PHONY: rpd202-widths rpd202d-widths
rpd202-parity rpd202-race rpd202-paired rpd202d-parity rpd202d-race rpd202d-paired rpd202-widths rpd202d-widths:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL RowBinary stream decoding
.PHONY: inspect-rpd159width-frames
inspect-rpd159width-frames:
	python3 -B scripts/delta_history_frames.py --rowwidth

.PHONY: inspect-rpd159-frames
inspect-rpd159-frames:
	python3 -B scripts/delta_history_frames.py --rowbinary

.PHONY: rpd159-memory rpd159width-memory
rpd159-memory rpd159width-memory:
	python3 -B scripts/bloom_restore_frames.py --memory $(firstword $(subst -, ,$@))

.PHONY: rpd159-parity rpd159-race rpd159-paired rpd159-imports rpd159-importrace
.PHONY: rpd159width-parity rpd159width-race rpd159width-paired rpd159width-imports rpd159width-importrace
rpd159width-parity rpd159width-race rpd159width-paired rpd159width-imports rpd159width-importrace \
rpd159-parity rpd159-race rpd159-paired rpd159-imports rpd159-importrace:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Phrase update storage and stack use
.PHONY: inspect-fts197-churn
inspect-fts197-churn:
	python3 -B scripts/term_block_churn.py

.PHONY: inspect-fts197-pairs inspect-fts197-pair-frames
inspect-fts197-pairs inspect-fts197-pair-frames:
	python3 -B scripts/term_block_churn.py --$(patsubst inspect-fts197-%,%,$@)

.PHONY: inspect-chu13-scratch
inspect-chu13-scratch:
	python3 -B scripts/phrase_upsert_frames.py

.PHONY: inspect-chu13-packed chu13packed-race chu13packed-paired
inspect-chu13-packed:
	python3 -B scripts/phrase_upsert_frames.py --packed frames

chu13packed-race chu13packed-paired:
	python3 -B scripts/phrase_upsert_frames.py --packed $(subst chu13packed-,,$@)

.PHONY: inspect-chu13-staged chu13staged-race
inspect-chu13-staged:
	python3 -B scripts/phrase_upsert_frames.py --staged frames

chu13staged-race:
	python3 -B scripts/phrase_upsert_frames.py --staged race

.PHONY: inspect-chu13-result chu13result-race chu13result-memory chu13result-extra-memory chu13result-paired
inspect-chu13-result:
	python3 -B scripts/phrase_upsert_frames.py --result frames

chu13result-race chu13result-memory chu13result-extra-memory chu13result-paired:
	python3 -B scripts/phrase_upsert_frames.py --result $(subst chu13result-,,$@)

.PHONY: inspect-chu13-edges chu13edges-race chu13edges-memory chu13edges-extra-memory chu13edges-paired
inspect-chu13-edges:
	python3 -B scripts/phrase_upsert_frames.py --edges frames

chu13edges-race chu13edges-memory chu13edges-extra-memory chu13edges-paired:
	python3 -B scripts/phrase_upsert_frames.py --edges $(subst chu13edges-,,$@)

.PHONY: inspect-chu13-tokens chu13tokens-race chu13tokens-memory chu13tokens-paired
inspect-chu13-tokens:
	python3 -B scripts/phrase_upsert_frames.py --read-tokens frames

chu13tokens-race chu13tokens-memory chu13tokens-paired:
	python3 -B scripts/phrase_upsert_frames.py --read-tokens $(subst chu13tokens-,,$@)

.PHONY: inspect-chu13-miss chu13miss-race chu13miss-memory chu13miss-paired
inspect-chu13-miss:
	python3 -B scripts/phrase_upsert_frames.py --miss frames

chu13miss-race chu13miss-memory chu13miss-paired:
	python3 -B scripts/phrase_upsert_frames.py --miss $(subst chu13miss-,,$@)

.PHONY: inspect-chu13-query chu13query-race chu13query-memory chu13query-paired
inspect-chu13-query:
	python3 -B scripts/phrase_upsert_frames.py --query frames

chu13query-race chu13query-memory chu13query-paired:
	python3 -B scripts/phrase_upsert_frames.py --query $(subst chu13query-,,$@)

.PHONY: inspect-chu13-width
inspect-chu13-width:
	python3 -B scripts/phrase_upsert_frames.py --width frames

.PHONY: inspect-chu13-tail chu13tail-race chu13tail-paired chu13tail-memory
inspect-chu13-tail:
	python3 -B scripts/phrase_upsert_frames.py --tail frames

chu13tail-race chu13tail-paired chu13tail-memory:
	python3 -B scripts/phrase_upsert_frames.py --tail $(subst chu13tail-,,$@)

# Generic functional index
.PHONY: inspect-tr023g-storage
inspect-tr023g-storage:
	python3 -B scripts/bloom_restore_frames.py --functional-storage

.PHONY: tr023g-indexed-storage tr023g-indexed-race
tr023g-indexed-storage tr023g-indexed-race:
	python3 -B scripts/bloom_restore_frames.py --functional-indexed $(subst tr023g-indexed-,,$@)

.PHONY: tr023g-parity tr023g-race tr023g-paired tr023g-paired-002
tr023g-parity tr023g-race tr023g-paired tr023g-paired-002:
	python3 -B scripts/fts073_controls.py --tr023g $(subst tr023g-,,$@)

# SQL token membership
SQL_TEXT_FRAME_TARGETS := inspect-fts031-frames inspect-fts031fill-frames inspect-fts194-frames inspect-fts194count-frames \
	inspect-fts195-frames inspect-fts195left-frames inspect-fts031stream-frames inspect-fts031sized-frames
.PHONY: $(SQL_TEXT_FRAME_TARGETS)
$(SQL_TEXT_FRAME_TARGETS):
	python3 -B scripts/delta_history_frames.py --text $(patsubst inspect-%-frames,%,$@)

.PHONY: fts031-parity fts031-race fts031-paired
.PHONY: fts031stream-race fts031stream-paired fts031stream-bytes
.PHONY: fts031sized-race fts031sized-bytes fts031sized-paired
.PHONY: fts031long-parity fts031long-race fts031long-paired
fts031stream-race fts031stream-paired fts031stream-bytes fts031sized-race fts031sized-bytes fts031sized-paired \
fts031long-parity fts031long-race fts031long-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)
.PHONY: fts031fill-parity fts031fill-race fts031fill-paired fts031fill-paired-002
fts031fill-paired-002:
	python3 -B scripts/fts073_controls.py --fts031fill paired-002

fts031-parity fts031-race fts031-paired fts031fill-parity fts031fill-race fts031fill-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts194-parity fts194-race fts194-paired
.PHONY: fts194count-parity fts194count-race fts194count-paired fts194count-paired-002 fts194count-memory
fts194-parity fts194-race fts194-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

fts194count-parity fts194count-race fts194count-paired fts194count-paired-002 fts194count-memory:
	python3 -B scripts/fts073_controls.py --fts194count $(patsubst fts194count-%,%,$@)

.PHONY: test-sql-contains-allocation-isolated test-sql-contains-allocation-combined
test-sql-contains-allocation-isolated test-sql-contains-allocation-combined:
	python3 -B scripts/fts073_controls.py --contains-$(patsubst test-sql-contains-allocation-%,%,$@)

.PHONY: test-sql-contains-allocation-ledger
test-sql-contains-allocation-ledger:
	python3 -B scripts/fts073_controls.py --contains-ledger

.PHONY: test-sql-contains-allocation-warm
test-sql-contains-allocation-warm:
	python3 -B scripts/fts073_controls.py --contains-warm

.PHONY: test-sql-contains-allocation-sites
test-sql-contains-allocation-sites:
	python3 -B scripts/fts073_controls.py --contains-sites

.PHONY: test-sql-contains-allocation-batches
test-sql-contains-allocation-batches:
	python3 -B scripts/fts073_controls.py --contains-batches

.PHONY: fts135-parity fts135-race fts135-paired
fts135-parity fts135-race fts135-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL regular expression predicates
.PHONY: test-sql-regex-pool-sites
test-sql-regex-pool-sites:
	python3 -B scripts/fts073_controls.py --regex-pool

.PHONY: test-sql-regex-allocation-scheduled
test-sql-regex-allocation-scheduled:
	python3 -B scripts/fts073_controls.py --regex-scheduled

.PHONY: test-sql-regex-allocation-combined
test-sql-regex-allocation-combined:
	python3 -B scripts/fts073_controls.py --regex-combined

.PHONY: test-sql-regex-allocation-batches
test-sql-regex-allocation-batches:
	python3 -B scripts/fts073_controls.py --regex-batches

.PHONY: fts146-parity fts146-race fts146-paired
fts146-parity fts146-race fts146-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts134-parity fts134-race fts134-paired
fts134-parity fts134-race fts134-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL regular expression extraction
.PHONY: fts133-parity fts133-race fts133-paired
fts133-parity fts133-race fts133-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL LIKE wildcard matching
.PHONY: fts153-parity fts153-race fts153-paired
fts153-parity fts153-race fts153-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts129-parity fts129-race fts129-paired
fts129-parity fts129-race fts129-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# SQL phrase and proximity evaluation
.PHONY: fts195-parity fts195-race fts195-paired
.PHONY: fts195left-parity fts195left-race fts195left-paired fts195left-paired-002
fts195left-paired-002:
	python3 -B scripts/fts073_controls.py --fts195left paired-002

fts195-parity fts195-race fts195-paired fts195left-parity fts195left-race fts195left-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts127-parity fts127-race fts127-paired fts128-parity fts128-race fts128-paired fts143-parity fts143-race fts143-paired
fts127-parity fts127-race fts127-paired fts128-parity fts128-race fts128-paired fts143-parity fts143-race fts143-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

# Materialized text index phrase and proximity lookup
.PHONY: fts122-parity fts122-race fts122-paired fts123-parity fts123-race fts123-paired fts142-parity fts142-race fts142-paired
fts122-parity fts122-race fts122-paired fts123-parity fts123-race fts123-paired fts142-parity fts142-race fts142-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: inspect-fts111-membership
inspect-fts111-membership:
	bash scripts/test_primary_fixtures.sh fts111

.PHONY: test-fts111-membership race-fts111-membership benchmark-fts111-membership-paired
test-fts111-membership:
	python3 -B scripts/fts073_controls.py --fts111 parity

race-fts111-membership:
	python3 -B scripts/fts073_controls.py --fts111 race

benchmark-fts111-membership-paired:
	python3 -B scripts/fts073_controls.py --fts111 paired

.PHONY: inspect-fts110-count
inspect-fts110-count:
	bash scripts/test_primary_fixtures.sh fts110

.PHONY: fts110multi-parity fts110multi-race fts110multi-paired
fts110multi-parity fts110multi-race fts110multi-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts110containers-parity fts110containers-race fts110containers-paired
fts110containers-parity fts110containers-race fts110containers-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: test-fts110-count race-fts110-count benchmark-fts110-count-paired
test-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 parity

race-fts110-count:
	python3 -B scripts/fts073_controls.py --fts110 race

benchmark-fts110-count-paired:
	python3 -B scripts/fts073_controls.py --fts110 paired

.PHONY: fts109unary-parity fts109unary-race fts109unary-paired
.PHONY: fts109disjoint-parity fts109disjoint-race fts109disjoint-paired
fts109unary-parity fts109unary-race fts109unary-paired \
fts109disjoint-parity fts109disjoint-race fts109disjoint-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: fts109mixed-parity fts109mixed-race fts109mixed-paired
fts109mixed-parity fts109mixed-race fts109mixed-paired:
	python3 -B scripts/fts073_controls.py --$(subst -, ,$@)

.PHONY: inspect-fts109-union
inspect-fts109-union:
	bash scripts/test_primary_fixtures.sh fts109

.PHONY: test-fts109-union race-fts109-union benchmark-fts109-union-paired
test-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 parity

race-fts109-union:
	python3 -B scripts/fts073_controls.py --fts109 race

benchmark-fts109-union-paired:
	python3 -B scripts/fts073_controls.py --fts109 paired

.PHONY: inspect-fts104-costs
inspect-fts104-costs:
	python3 -B scripts/fts073_controls.py --fts104 costs

.PHONY: inspect-fts104-range
inspect-fts104-range:
	bash scripts/test_primary_fixtures.sh fts104

.PHONY: test-fts104-range race-fts104-range benchmark-fts104-range-paired
test-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 parity

race-fts104-range:
	python3 -B scripts/fts073_controls.py --fts104 race

benchmark-fts104-range-paired:
	python3 -B scripts/fts073_controls.py --fts104 paired

# Ranked posting normalization
.PHONY: inspect-fts093-length
inspect-fts093-length:
	python3 -B scripts/inspect_fts093_length.py

# Portable journal segment descriptor ownership
.PHONY: inspect-segment-list-costs
inspect-segment-list-costs:
	python3 -B scripts/fts073_controls.py --segments costs

.PHONY: test-segment-list race-segment-list benchmark-segment-list-paired
test-segment-list:
	python3 -B scripts/fts073_controls.py --segments parity

race-segment-list:
	python3 -B scripts/fts073_controls.py --segments race

benchmark-segment-list-paired:
	python3 -B scripts/fts073_controls.py --segments paired

.PHONY: benchmark-rpd215-snapshot-owned
benchmark-rpd215-snapshot-owned:
	bash scripts/test_primary_fixtures.sh rpd215-owned-cpu

.PHONY: test-rpd215-snapshot-inputs
test-rpd215-snapshot-inputs:
	bash scripts/test_primary_fixtures.sh rpd215-owned-inputs

.PHONY: test-rpd215-snapshot-interop
test-rpd215-snapshot-interop:
	bash scripts/test_primary_fixtures.sh rpd215-owned-interop

.PHONY: test-rpd215-snapshot-owned-race
test-rpd215-snapshot-owned-race:
	bash scripts/test_primary_fixtures.sh rpd215-owned-race

.PHONY: test-rpd215-snapshot-owned-heap
test-rpd215-snapshot-owned-heap:
	bash scripts/test_primary_fixtures.sh rpd215-owned-heap

.PHONY: test-rpd215-snapshot-owned
test-rpd215-snapshot-owned:
	bash scripts/test_primary_fixtures.sh rpd215-owned

.PHONY: test-rpd215-snapshot-direct
test-rpd215-snapshot-direct:
	bash scripts/test_primary_fixtures.sh rpd215-direct

.PHONY: inspect-rpd215-snapshot-frames
inspect-rpd215-snapshot-frames:
	bash scripts/test_primary_fixtures.sh rpd215-frames

.PHONY: test-rpd215-snapshot-bounded
test-rpd215-snapshot-bounded:
	bash scripts/test_primary_fixtures.sh rpd215-bounded

.PHONY: test-rpd215-snapshot-primary
test-rpd215-snapshot-primary:
	bash scripts/test_primary_fixtures.sh rpd215

.PHONY: test-rpd066-replay race-rpd066-replay
test-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066

race-rpd066-replay:
	bash scripts/test_primary_fixtures.sh rpd066-race

.PHONY: inspect-rpd066-costs
inspect-rpd066-costs:
	python3 -B scripts/fts073_controls.py --rpd066-costs

.PHONY: test-rpd066-public race-rpd066-public benchmark-rpd066-public-paired
test-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-parity

race-rpd066-public:
	python3 -B scripts/fts073_controls.py --rpd066-race

benchmark-rpd066-public-paired:
	python3 -B scripts/fts073_controls.py --rpd066

.PHONY: test-fts082-probes
test-fts082-probes:
	bash scripts/test_primary_fixtures.sh fts082

.PHONY: test-fts082-public-primary
test-fts082-public-primary:
	bash scripts/test_primary_fixtures.sh fts082-public

.PHONY: inspect-fts082-four race-fts082-four benchmark-fts082-four-paired
inspect-fts082-four:
	python3 -B scripts/bloom_restore_frames.py --trigram-four

race-fts082-four:
	python3 -B scripts/fts073_controls.py --fts082-four race

benchmark-fts082-four-paired:
	python3 -B scripts/fts073_controls.py --fts082-four paired

.PHONY: inspect-fts082-costs
inspect-fts082-costs:
	python3 -B scripts/bloom_restore_frames.py --trigram-costs

.PHONY: test-fts082-public race-fts082-public benchmark-fts082-public-paired
test-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-parity

race-fts082-public:
	python3 -B scripts/fts073_controls.py --fts082-race

benchmark-fts082-public-paired:
	python3 -B scripts/fts073_controls.py --fts082

.PHONY: test-rpd061-audit race-rpd061-audit
test-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061

race-rpd061-audit:
	bash scripts/test_primary_fixtures.sh rpd061-race

.PHONY: inspect-rpd061-costs
inspect-rpd061-costs:
	python3 -B scripts/fts073_controls.py --rpd061-costs

.PHONY: test-rpd061-paired benchmark-rpd061-paired
test-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061-parity

benchmark-rpd061-paired:
	python3 -B scripts/fts073_controls.py --rpd061

.PHONY: inspect-fts081-byte-costs race-fts081-byte
inspect-fts081-byte-costs:
	python3 -B scripts/bloom_restore_frames.py --parser-byte-costs

race-fts081-byte:
	python3 -B scripts/fts073_controls.py --fts081-byte-race

.PHONY: inspect-fts081-costs
inspect-fts081-costs:
	python3 -B scripts/bloom_restore_frames.py --parser-costs

.PHONY: test-fts081-parser
test-fts081-parser:
	python3 -B scripts/fts073_controls.py --fts081-parity

.PHONY: test-fts081-primary
test-fts081-primary:
	bash scripts/test_primary_fixtures.sh fts081

.PHONY: test-sql-json-export race-sql-json-export
test-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export

race-sql-json-export:
	bash scripts/test_primary_fixtures.sh json-export-race

.PHONY: test-ch031-materialize-path
test-ch031-materialize-path:
	bash scripts/test_primary_fixtures.sh ch031-path

.PHONY: test-sql-json-import-recovery race-sql-json-import-recovery
test-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import

race-sql-json-import-recovery:
	bash scripts/test_primary_fixtures.sh json-import-race

.PHONY: test-sql-csv-import-recovery
test-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import

.PHONY: race-sql-csv-import-recovery
race-sql-csv-import-recovery:
	bash scripts/test_primary_fixtures.sh csv-import-race

.PHONY: test-sql-csv-export-primary
test-sql-csv-export-primary:
	bash scripts/test_primary_fixtures.sh csv-export

.PHONY: benchmark-sql-register-paired
benchmark-sql-register-paired:
	python3 -B scripts/external_register_lookup.py paired

.PHONY: inspect-sql-register-heap
inspect-sql-register-heap:
	python3 -B scripts/external_register_lookup.py heap

.PHONY: inspect-sql-register-work
inspect-sql-register-work:
	python3 -B scripts/external_register_lookup.py work

.PHONY: test-sql-register-primary inspect-sql-register-frames race-sql-register-lookup
test-sql-register-primary:
	python3 -B scripts/external_register_lookup.py primary

inspect-sql-register-frames:
	python3 -B scripts/external_register_lookup.py frames

race-sql-register-lookup:
	python3 -B scripts/external_register_lookup.py race

.PHONY: test-sql-parquet-ordinal-wire inspect-sql-parquet-ordinal race-sql-parquet-ordinal benchmark-sql-parquet-ordinal-paired
test-sql-parquet-ordinal-wire:
	python3 -B scripts/external_parquet_text.py ordinal-wire

inspect-sql-parquet-ordinal:
	python3 -B scripts/external_parquet_text.py ordinal-inspect

race-sql-parquet-ordinal:
	python3 -B scripts/external_parquet_text.py ordinal-race

benchmark-sql-parquet-ordinal-paired:
	python3 -B scripts/external_parquet_text.py ordinal-paired

.PHONY: test-sql-parquet-forward-blocks-wire inspect-sql-parquet-forward-blocks
.PHONY: race-sql-parquet-forward-blocks benchmark-sql-parquet-forward-blocks-paired
test-sql-parquet-forward-blocks-wire:
	python3 -B scripts/external_parquet_text.py forward-blocks-wire

inspect-sql-parquet-forward-blocks:
	python3 -B scripts/external_parquet_text.py forward-blocks-inspect

race-sql-parquet-forward-blocks:
	python3 -B scripts/external_parquet_text.py forward-blocks-race

benchmark-sql-parquet-forward-blocks-paired:
	python3 -B scripts/external_parquet_text.py forward-blocks-paired

.PHONY: test-sql-parquet-forward-pair-wire benchmark-sql-parquet-forward-paired
test-sql-parquet-forward-pair-wire:
	python3 -B scripts/external_parquet_text.py forward-pair-wire

benchmark-sql-parquet-forward-paired:
	python3 -B scripts/external_parquet_text.py forward-paired

.PHONY: test-sql-parquet-forward-primary test-sql-parquet-forward-wire inspect-sql-parquet-forward race-sql-parquet-forward
test-sql-parquet-forward-primary:
	python3 -B scripts/external_parquet_text.py forward-primary

test-sql-parquet-forward-wire:
	python3 -B scripts/external_parquet_text.py forward-wire

inspect-sql-parquet-forward:
	python3 -B scripts/external_parquet_text.py forward-inspect

race-sql-parquet-forward:
	python3 -B scripts/external_parquet_text.py forward-race

.PHONY: test-sql-parquet-combined-pair-wire benchmark-sql-parquet-combined-paired
test-sql-parquet-combined-pair-wire:
	python3 -B scripts/external_parquet_text.py combined-pair-wire

benchmark-sql-parquet-combined-paired:
	python3 -B scripts/external_parquet_text.py combined-paired

.PHONY: test-sql-parquet-combined-primary test-sql-parquet-combined-wire inspect-sql-parquet-combined race-sql-parquet-combined
test-sql-parquet-combined-primary:
	python3 -B scripts/external_parquet_text.py combined-primary

test-sql-parquet-combined-wire:
	python3 -B scripts/external_parquet_text.py combined-wire

inspect-sql-parquet-combined:
	python3 -B scripts/external_parquet_text.py combined-inspect

race-sql-parquet-combined:
	python3 -B scripts/external_parquet_text.py combined-race

.PHONY: benchmark-sql-parquet-block-paired
benchmark-sql-parquet-block-paired:
	python3 -B scripts/external_parquet_text.py block-paired

.PHONY: test-sql-parquet-block-primary test-sql-parquet-block-wire inspect-sql-parquet-block race-sql-parquet-block
test-sql-parquet-block-primary:
	python3 -B scripts/external_parquet_text.py block-primary

test-sql-parquet-block-wire:
	python3 -B scripts/external_parquet_text.py block-wire

inspect-sql-parquet-block:
	python3 -B scripts/external_parquet_text.py block-inspect

race-sql-parquet-block:
	python3 -B scripts/external_parquet_text.py block-race

.PHONY: test-sql-parquet-text-wire benchmark-sql-parquet-text-paired
test-sql-parquet-text-wire:
	python3 -B scripts/external_parquet_text.py wire

benchmark-sql-parquet-text-paired:
	python3 -B scripts/external_parquet_text.py paired

.PHONY: test-sql-parquet-text-primary inspect-sql-parquet-text race-sql-parquet-text
test-sql-parquet-text-primary:
	python3 -B scripts/external_parquet_text.py primary

inspect-sql-parquet-text:
	python3 -B scripts/external_parquet_text.py inspect

race-sql-parquet-text:
	python3 -B scripts/external_parquet_text.py race

.PHONY: benchmark-sql-arrow-reserve-paired
benchmark-sql-arrow-reserve-paired:
	python3 -B scripts/external_arrow_reserve.py paired

.PHONY: test-sql-arrow-reserve-wire
test-sql-arrow-reserve-wire:
	python3 -B scripts/external_arrow_reserve.py wire

.PHONY: test-sql-arrow-reserve-primary inspect-sql-arrow-reserve race-sql-arrow-reserve
test-sql-arrow-reserve-primary:
	python3 -B scripts/external_arrow_reserve.py primary

inspect-sql-arrow-reserve:
	python3 -B scripts/external_arrow_reserve.py inspect

race-sql-arrow-reserve:
	python3 -B scripts/external_arrow_reserve.py race

.PHONY: inspect-sql-csv-combined-frames
inspect-sql-csv-combined-frames:
	python3 -B scripts/external_csv_combined.py frames

.PHONY: test-sql-csv-combined-primary inspect-sql-csv-combined-heap race-sql-csv-combined
test-sql-csv-combined-primary:
	python3 -B scripts/external_csv_combined.py primary

inspect-sql-csv-combined-heap:
	python3 -B scripts/external_csv_combined.py heap

race-sql-csv-combined:
	python3 -B scripts/external_csv_combined.py race

.PHONY: test-sql-csv-snapshot race-sql-csv-snapshot
test-sql-csv-snapshot:
	bash scripts/test_primary_fixtures.sh csv-snapshot

race-sql-csv-snapshot:
	bash scripts/test_primary_fixtures.sh csv-snapshot-race

.PHONY: test-monitoring-entries-json-primary
test-monitoring-entries-json-primary:
	bash scripts/test_primary_fixtures.sh entries-json

.PHONY: test-sql-ip-json-primary
test-sql-ip-json-primary:
	bash scripts/test_primary_fixtures.sh ip-json

.PHONY: test-sql-fill-clone-primary
test-sql-fill-clone-primary:
	bash scripts/test_primary_fixtures.sh fill-clone

.PHONY: benchmark-fts259-keyset
benchmark-fts259-keyset:
	bash scripts/test_primary_fixtures.sh fts259-cpu

.PHONY: test-fts259-keyset-builds
test-fts259-keyset-builds:
	bash scripts/test_primary_fixtures.sh fts259-list

.PHONY: test-fts259-controls
test-fts259-controls:
	python3 -B -m unittest discover -s scripts -p 'test_fts259_controls.py' -v

.PHONY: test-fts259-keyset-race
test-fts259-keyset-race:
	bash scripts/test_primary_fixtures.sh fts259-race

.PHONY: inspect-fts259-keyset-steady
inspect-fts259-keyset-steady:
	bash scripts/test_primary_fixtures.sh fts259-steady

.PHONY: inspect-fts259-keyset-sites
inspect-fts259-keyset-sites:
	bash scripts/test_primary_fixtures.sh fts259-sites

.PHONY: test-fts259-keyset-primary test-fts259-keyset-pair
test-fts259-keyset-primary:
	bash scripts/test_primary_fixtures.sh fts259

test-fts259-keyset-pair:
	bash scripts/test_primary_fixtures.sh fts259-pair

.PHONY: test-sql-bitmap-json-primary
test-sql-bitmap-json-primary:
	bash scripts/test_primary_fixtures.sh bitmap-json

.PHONY: test-tr31-primary-fixtures
test-tr31-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tr31

.PHONY: test-optimization-primary-fixtures
test-optimization-primary-fixtures:
	bash scripts/test_primary_fixtures.sh

.PHONY: test-tt011-primary-fixtures
test-tt011-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt011

.PHONY: test-tt024-primary-fixtures
test-tt024-primary-fixtures:
	bash scripts/test_primary_fixtures.sh tt024

.PHONY: test-ch048-primary-fixtures
test-ch048-primary-fixtures:
	bash scripts/test_primary_fixtures.sh ch048

.PHONY: test-limit-by-primary-fixtures
test-limit-by-primary-fixtures:
	bash scripts/test_primary_fixtures.sh limit-by

.PHONY: test-fts073-primary-fixtures
test-fts073-primary-fixtures:
	bash scripts/test_primary_fixtures.sh fts073

include make/optimization-sql-controls.mk
