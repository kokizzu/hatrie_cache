#!/usr/bin/env bash
# Test pending fixtures against HEAD without copying any production edits.
set -euo pipefail
umask 077
base=$(git rev-parse HEAD)
repo=$PWD
if [[ ${1:-} == fts259-cpu ]]; then
    python3 -B scripts/fts259_controls.py "$base"
elif [[ ${1:-} == sparse-cpu ]]; then
    python3 -B scripts/fts259_controls.py --sparse "$base"
elif [[ ${1:-} == roaring-cpu ]]; then
    python3 -B scripts/fts259_controls.py --roaring "$base"
elif [[ ${1:-} == rpd215-owned-cpu ]]; then
    python3 -B scripts/fts259_controls.py --cms "$base"
elif [[ ${1:-} == hll-cpu || ${1:-} == bloom-cpu || ${1:-} == quantile-cpu ||
        ${1:-} == tdigest-cpu || ${1:-} == hll-payload-cpu || ${1:-} == cms-row-cpu ]]; then
    python3 -B scripts/fts259_controls.py "--${1%-cpu}" "$base"
fi
scratch=$(mktemp -d /tmp/hatrie-primary-fixtures.XXXXXXXX)
cleanup() {
    printf 'cleanup_preview=%s\n' "$scratch"
    rm -rf -- "$scratch"
    test ! -e "$scratch"
    printf 'scratch_removed=true\n'
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'base=%s scratch=%s\n' "$base" "$scratch"
git archive "$base" -- go.mod go.sum hat internal | tar -x -C "$scratch"
case ${1:-restore-multiset} in
    cms-decode|cms-row-pairs|cms-row-safety|cms-row-inputs|cms-row-cpu) fixtures=(hat/hatCache/count_min_decode_test.go) ;;
    hll-payload|hll-payload-safety|hll-payload-inputs|hll-payload-cpu)
        fixtures=(hat/hatDataStructure/hyperloglog_decode_test.go hat/hatDataStructure/partial_aggregate_envelope_benchmark_test.go) ;;
    tdigest-decode|tdigest-payload|tdigest-safety|tdigest-inputs|tdigest-cpu) fixtures=(hat/hatDataStructure/tdigest_decode_test.go) ;;
    quantile-consumers) fixtures=(hat/hatDataStructure/quantile_size_test.go hat/hatCache/quantile_consumers_test.go) ;;
    quantile-reach) fixtures=(hat/hatDataStructure/quantile_size_test.go hat/hatDataStructure/quantile_reachability_test.go) ;;
    quantile-memory|quantile-classes) fixtures=(hat/hatDataStructure/quantile_size_test.go hat/hatCache/quantile_memory_test.go) ;;
    quantile-size|quantile-heap|quantile-inputs|quantile-cpu) fixtures=(hat/hatDataStructure/quantile_size_test.go) ;;
    bloom-owned|bloom-heap|bloom-inputs|bloom-cpu) fixtures=(hat/hatDataStructure/bloom_snapshot_wire_test.go hat/hatDataStructure/testdata/bloom_owned.go) ;;
    bitmap-interop) fixtures=(hat/hatCache/bitmap_snapshot_interop_test.go) ;;
    bloom-interop) fixtures=(hat/hatCache/bloom_snapshot_interop_test.go hat/hatDataStructure/testdata/bloom_owned.go
                             hat/hatCache/hll_snapshot_interop_test.go) ;;
    hll-interop) fixtures=(hat/hatCache/hll_snapshot_interop_test.go hat/hatDataStructure/testdata/hll_owned.go) ;;
    hll-owned|hll-heap|hll-inputs|hll-cpu) fixtures=(hat/hatDataStructure/hyperloglog_snapshot_wire_test.go hat/hatDataStructure/testdata/hll_owned.go
                                 hat/hatDataStructure/sparse_snapshot_wire_test.go) ;;
    roaring-frames|roaring-split|roaring-heap|roaring-race|roaring-inputs|roaring-cpu) fixtures=(hat/hatDataStructure/sparse_snapshot_wire_test.go hat/hatDataStructure/roaring_snapshot_wire_test.go) ;;
    sparse-snapshot|sparse-reuse|sparse-split|sparse-heap|sparse-race|sparse-inputs|sparse-cpu) fixtures=(hat/hatDataStructure/sparse_snapshot_wire_test.go) ;;
    rpd216) fixtures=(hat/hatCache/rpd216_sparse_test.go) ;;
    fts260) fixtures=(hat/hatCache/fts260_command_test.go) ;;
    rpd215-owned-interop) fixtures=(hat/hatCache/count_min_snapshot_interop_test.go hat/hatCache/testdata/rpd215_owned.go) ;;
    rpd215) fixtures=(hat/hatCache/count_min_snapshot_wire_test.go) ;;
    rpd215-owned|rpd215-owned-heap|rpd215-owned-race|rpd215-owned-inputs|rpd215-owned-cpu)
        fixtures=(hat/hatCache/count_min_snapshot_wire_test.go hat/hatCache/testdata/rpd215_owned.go) ;;
    rpd215-direct) fixtures=(hat/hatCache/count_min_snapshot_wire_test.go hat/hatCache/testdata/rpd215_direct.go) ;;
    rpd215-bounded|rpd215-frames) fixtures=(hat/hatCache/count_min_snapshot_wire_test.go hat/hatCache/testdata/rpd215_bounded.go) ;;
    rpd101) mkdir -p "$scratch/hat/hatCache/testdata"
            fixtures=(hat/hatCache/rpd101_tail_test.go hat/hatCache/testdata/rpd101_tail.go) ;;
    fts111) mkdir -p "$scratch/hat/hatSql/testdata"
            fixtures=(hat/hatSql/fts111_membership_test.go hat/hatSql/testdata/fts111_membership.go) ;;
    fts110) mkdir -p "$scratch/hat/hatSql/testdata"
            fixtures=(hat/hatSql/fts110_count_test.go hat/hatSql/testdata/fts110_count.go) ;;
    fts109) fixtures=(hat/hatDataStructure/fts109_dense_union_test.go) ;;
    fts104) mkdir -p "$scratch/hat/hatDataStructure/testdata"
            fixtures=(hat/hatDataStructure/fts104_dense_range_test.go hat/hatDataStructure/testdata/fts104_range.go) ;;
    producer-order) fixtures=(hat/hatCache/testdata/producer_order_test.go) ;;
    fts087) mkdir -p "$scratch/hat/hatCache/testdata"
            fixtures=(hat/hatCache/fts087_call_test.go hat/hatCache/testdata/fts087_fields.go) ;;
    rpd066|rpd066-race) fixtures=(hat/hatCache/rpd066_replay_test.go hat/hatCache/rpd066_public_test.go) ;;
    fts082-public) fixtures=(hat/hatSql/fts082_public_test.go) ;;
    fts082) fixtures=(hat/hatSql/testdata/fts082_probe_test.go hat/hatSql/testdata/fts082_reuse.go) ;;
    rpd061|rpd061-race) fixtures=(hat/hatAudit/rpd061_writer_test.go) ;;
    fts081) fixtures=(hat/hatSql/fts081_suggestion_test.go) ;;
    ch031-path) fixtures=(hat/hatSql/ch031_materialize_path_test.go) ;;
    json-export|json-export-race) fixtures=(hat/hatSql/external_json_export_test.go) ;;
    json-import|json-import-race) fixtures=(hat/hatSql/external_json_import_recovery_test.go) ;;
    csv-import|csv-import-race) fixtures=(hat/hatSql/external_csv_recovery_test.go) ;;
    csv-snapshot|csv-snapshot-race) fixtures=(hat/hatSql/external_csv_export_test.go hat/hatSql/external_csv_snapshot_test.go) ;;
    csv-export) fixtures=(hat/hatSql/external_csv_export_test.go) ;;
    entries-json) fixtures=(hat/hatMonitoring/entries_json_test.go hat/hatMonitoring/entries_sites_test.go
                            hat/hatCache/entries_route_test.go hat/hatCache/testdata/entries_direct.go) ;;
    ip-json) fixtures=(hat/hatSql/ip_json_test.go hat/hatSql/ip_json_profile_test.go hat/hatSql/json_profile_test.go) ;;
    fill-clone) fixtures=(hat/hatSql/with_fill_clone_test.go) ;;
    fts259|fts259-sites) fixtures=(hat/hatSql/fts259_keyset_test.go) ;;
    fts259-pair|fts259-steady|fts259-race|fts259-list|fts259-cpu) fixtures=(hat/hatSql/fts259_keyset_test.go hat/hatSql/testdata/fts259_pair.go) ;;
    bitmap-json) fixtures=(hat/hatSql/bitmap_json_test.go hat/hatSql/json_profile_test.go hat/hatSql/ip_json_profile_test.go) ;;
    tr31) fixtures=(hat/hatSql/tr31_adaptive_key_test.go hat/hatSql/tr31_result_test.go
                    hat/hatSql/tr31_scalar_workload_test.go hat/hatSql/testdata/tr31_equality.go) ;;
    fts073) fixtures=(hat/hatSql/fts073_dictionary_empty_test.go
                      hat/hatSql/fts073_dictionary_workload_test.go) ;;
    tt011) fixtures=(hat/hatCache/tt011_point_in_time_restore_test.go) ;;
    limit-by) fixtures=(hat/hatSql/limit_by_source_error_test.go)
              git show :hat/hatSql/limit_by_test.go > "$scratch/hat/hatSql/limit_by_test.go" ;;
    ch048) fixtures=(hat/hatSql/ch048_dynamic_between_thread_cpu_linux_test.go
                     hat/hatSql/ch048_between_options_test.go)
           # Only the staged parity cases belong with the committed planner.
           git show :hat/hatSql/ch048_between_predicate_test.go > "$scratch/hat/hatSql/ch048_between_predicate_test.go" ;;
    tt024) fixtures=(hat/hatSchema/tt024_text_index_repair_test.go
                     hat/hatSchema/tt024_text_index_update_delta_test.go
                     hat/hatSchema/tt024_text_index_update_delta_aa_test.go
                     hat/hatSchema/tt024_text_index_update_delta_thread_cpu_linux_test.go) ;;
    restore-multiset) fixtures=(hat/hatCache/backup_partition_restore_test.go
                               hat/hatSql/mz035_incremental_multiset_test.go
                               hat/hatSql/mz035_incremental_multiset_benchmark_test.go) ;;
    *) exit 2 ;;
esac
for fixture in "${fixtures[@]}"; do
    cp -- "$fixture" "$scratch/$fixture"
done
cd "$scratch"
mkdir cache tmp
export GOCACHE="$scratch/cache" TMPDIR="$scratch/tmp" GOTMPDIR="$scratch/tmp" GOWORK=off
if [[ ${1:-} == cms-row-* ]]; then
    codec=hat/hatCache/count_min_sketch.go
    for arm in primary pairs; do
        started=$SECONDS
        if [[ $arm == pairs ]]; then
            test "$(grep -Fc 'counterOffset := (rowOffset + column) * 4' "$codec")" -eq 1
            sed -i '/^func validateCountMinSketchCounterTotals(/,/^}/ {
                /for column := uint64(0); column < width; column++ {/c\
        column := uint64(0)\
        for ; column+1 < width; column += 2 {\
            offset := (rowOffset + column) * 4\
            if offset+8 > uint64(len(data)) { break }\
            pair := binary.LittleEndian.Uint64(data[offset:offset+8])\
            rowTotal += uint64(uint32(pair)) + (pair >> 32)\
        }\
        for ; column < width; column++ {
            }' "$codec"
            grep -q 'pair := binary.LittleEndian.Uint64(data' "$codec"
        fi
        if [[ $1 == cms-row-safety ]]; then
            unset HATRIE_CMS_RESTORE_HEAP
            run='^Test(CountMinSketchSnapshot(Public|RowParity|Validation|RoundTrip|Interop)|SnapshotOperationValueSizeSupportsCountMinSketch)'
            go test -mod=readonly -race -count=1 -v -run "$run" ./hat/hatCache \
                > "$arm.race" || { cat "$arm.race"; exit 1; }
            grep -q '^--- PASS: TestCountMinSketchSnapshotPublicRestore ' "$arm.race"
            sed -n 's/^.*: cms-restore-error //p' "$arm.race" > "$arm.errors"
            test "$(wc -l < "$arm.errors")" -eq 33
            echo "$arm race including build in $((SECONDS-started))s"
            started=$SECONDS
            go vet -mod=readonly -race ./hat/hatCache
            echo "$arm vet in $((SECONDS-started))s"
            started=$SECONDS
            go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
            GOMAXPROCS=1 HATRIE_CMS_RESTORE_HEAP=1 ./"$arm.test" -test.v -test.run "$run" \
                > "$arm.log" || { cat "$arm.log"; exit 1; }
            sed -n 's/^.*: cms-restore-error //p' "$arm.log" > "$arm.normal-errors"
            diff -u "$arm.errors" "$arm.normal-errors"
            sed -n 's/^.*: cms-decode-heap //p' "$arm.log" > "$arm.heap"
            test "$(wc -l < "$arm.heap")" -eq 15
            echo "$arm heap including build in $((SECONDS-started))s"
            continue
        fi
        go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
        if [[ $1 == cms-row-inputs || $1 == cms-row-cpu ]]; then
            ./"$arm.test" -test.list '^BenchmarkCountMinRowRestore$' | grep -Fx BenchmarkCountMinRowRestore
            GOMAXPROCS=1 ./"$arm.test" -test.v -test.run '^TestCountMinSketchSnapshotPublicRestore$' \
                > "$arm.log" || { cat "$arm.log"; exit 1; }
            awk '$2 == "cms-row-input" {
                if (NF != 8 || seen[$3]++ || length($8) != 64) exit 1
                print $3, $4, $5, $6, $7, $8
            }' "$arm.log" > "$arm.inputs"
            test "$(wc -l < "$arm.inputs")" -eq 15
            echo "$arm inputs including build in $((SECONDS-started))s"
            continue
        fi
        ./"$arm.test" -test.v -test.run '^Test(CountMinSketchSnapshot(RowParity|Validation|RoundTrip|Interop)|SnapshotOperationValueSizeSupportsCountMinSketch)' \
            > "$arm.log" || { cat "$arm.log"; exit 1; }
        sed -n 's/^.*: cms-row-parity //p' "$arm.log" > "$arm.parity"
        grep -Eq '^652 [0-9a-f]{64}$' "$arm.parity"
        echo "$arm checks including build in $((SECONDS-started))s"
    done
    if [[ $1 == cms-row-inputs || $1 == cms-row-cpu ]]; then
        cmp primary.inputs pairs.inputs
        cat primary.inputs
        sha256sum primary.inputs pairs.inputs
        if [[ $1 == cms-row-cpu ]]; then
            cd "$repo"
            python3 -B scripts/fts259_controls.py --cms-row "$base" "$scratch"
        fi
        exit 0
    fi
    if [[ $1 == cms-row-safety ]]; then
        diff -u primary.errors pairs.errors
        diff -u primary.heap pairs.heap
        cat primary.heap
        exit 0
    fi
    diff -u primary.parity pairs.parity
    cat primary.parity
    python3 -B "$repo/scripts/bloom_restore_frames.py" --count-min-rows primary.test pairs.test
    exit 0
fi
if [[ ${1:-} == cms-decode ]]; then
    codec=hat/hatCache/partial_aggregate_state.go
    for arm in primary early; do
        started=$SECONDS
        if [[ $arm == early ]]; then
            test "$(grep -Fc 'if !countMinSketchRawHasCounters(raw) && total == 0 {' "$codec")" -eq 1
            test "$(grep -Fc 'out.counters = make([]uint32, expected/4)' "$codec")" -eq 1
            sed -i '/if !countMinSketchRawHasCounters(raw) && total == 0 {/,/^\s*}/d
                /out.counters = make(/i\
    if total == 0 && !countMinSketchRawHasCounters(raw) { return out, nil }' "$codec"
        fi
        go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
        GOMAXPROCS=1 HATRIE_CMS_DECODE_HEAP=1 ./"$arm.test" -test.v \
            -test.run '^TestCountMinSketch(AggregateState|Merge)' | tee "$arm.log"
        sed -n 's/^.*: cms-decode-heap //p' "$arm.log" > "$arm.heap"
        test "$(wc -l < "$arm.heap")" -eq 7
        echo "$arm checks including build in $((SECONDS-started))s"
    done
    paste primary.heap early.heap | awk '
        {print}
        NF != 6 || $1 != $4 || seen[$1]++ || $5 > $2 || $6 > $3 {bad=1}
        /^zero/ {targets++; if ($5 >= $2 || $6 >= $3) bad=1}
        END {if (bad || targets != 3 || length(seen) != 7) exit 1}'
    exit 0
fi
if [[ ${1:-} == tdigest-* || ${1:-} == hll-payload* ]]; then
    codec=hat/hatDataStructure/tdigest_aggregate_state.go
    if [[ $1 == hll-payload* ]]; then codec=hat/hatDataStructure/partial_aggregate_state.go; fi
    candidate=owned
    if [[ $1 != tdigest-decode ]]; then candidate=view; fi
    for arm in primary "$candidate"; do
        started=$SECONDS
        if [[ $arm == owned ]]; then
            # Only the decoder owns its fresh slice. Public snapshot restore still copies.
            test "$(grep -Fc 'digest, err := NewTDigestFromSnapshot(snapshot)' "$codec")" -eq 1
            test "$(grep -Fc 'return digest, nil' "$codec")" -eq 1
            sed -i 's/digest, err := NewTDigestFromSnapshot(snapshot)/err = ValidateTDigestSnapshot(snapshot)/
                s/return digest, nil/return TDigest{compression: snapshot.Compression, count: snapshot.Count, centroids: snapshot.Centroids}, nil/' "$codec"
        elif [[ $arm == view ]]; then
            envelope=hat/hatDataStructure/partial_aggregate_envelope.go
            test "$(grep -Fc 'envelope, err := UnmarshalAggregateStateEnvelope(data)' "$codec")" -eq 1
            test "$(grep -Fc 'Payload: append([]byte(nil), data[offset:payloadEnd]...)' "$envelope")" -eq 1
            sed -i '/^func UnmarshalAggregateStateEnvelope(data /a\
    return decodeAggregateStateEnvelope(data, true)\
}\
func decodeAggregateStateEnvelope(data []byte, detach bool) (AggregateStateEnvelope, error) {
                /Payload: append(.*data\[offset:payloadEnd\]/c\
    payload := data[offset:payloadEnd:payloadEnd]\
    if detach { payload = append([]byte(nil), payload...) }\
    envelope := AggregateStateEnvelope{Kind: kind, Version: version, Payload: payload}' "$envelope"
            sed -i 's/UnmarshalAggregateStateEnvelope(data)/decodeAggregateStateEnvelope(data, false)/' "$codec"
        fi
        if [[ $1 == hll-payload ]]; then
            GOMAXPROCS=1 HATRIE_HLL_DECODE_HEAP=1 go test -mod=readonly -count=1 -v \
                -run '^Test(HyperLogLogAggregateState|AggregateStateEnvelope|AggregateStateRegistry)' \
                ./hat/hatDataStructure > "$arm.log" || { cat "$arm.log"; exit 1; }
            sed -n 's/^.*: hll-decode-heap //p' "$arm.log" > "$arm.heap"
            test "$(wc -l < "$arm.heap")" -eq 51
            echo "$arm structure tests including build in $((SECONDS-started))s"
            started=$SECONDS
            go test -mod=readonly -count=1 -v -run '^TestCH042ApproximateDistinct' ./hat/hatSql \
                > "$arm.sql" || { cat "$arm.sql"; exit 1; }
            test "$(grep -c '^--- PASS: TestCH042ApproximateDistinct' "$arm.sql")" -eq 5
            echo "$arm SQL tests including build in $((SECONDS-started))s"
            continue
        fi
        if [[ $1 == *-safety ]]; then
            unset HATRIE_TDIGEST_DECODE_HEAP HATRIE_HLL_DECODE_HEAP
            family=TDigest
            sql=SQLTDigest
            sql_count=7
            marker=tdigest-error
            if [[ $1 == hll-payload-safety ]]; then
                family=HyperLogLog
                sql=CH042ApproximateDistinct
                sql_count=5
                marker=hll-error
            fi
            go test -race -mod=readonly -count=1 -v \
                -run "^Test(${family}AggregateState|AggregateStateEnvelope|AggregateStateRegistry|$sql)" \
                ./hat/hatDataStructure ./hat/hatSql | tee "$arm.race"
            for name in MalformedParity SharedInput; do
                grep -q "^--- PASS: Test${family}AggregateState$name " "$arm.race"
            done
            test "$(grep -c "^--- PASS: Test$sql" "$arm.race")" -eq "$sql_count"
            sed -n "s/^.*: $marker //p" "$arm.race" > "$arm.errors"
            test -s "$arm.errors"
            echo "$arm race including build in $((SECONDS-started))s"
            started=$SECONDS
            go vet -mod=readonly -race ./hat/hatDataStructure ./hat/hatSql
            echo "$arm vet in $((SECONDS-started))s"
            continue
        fi
        go test -mod=readonly -c -o "$arm.test" ./hat/hatDataStructure
        if [[ $1 == *-inputs || $1 == *-cpu ]]; then
            family=TDigest
            input_count=4
            if [[ $1 == hll-payload* ]]; then
                family=HyperLogLog
                input_count=52
            fi
            benchmark="Benchmark${family}PayloadDecode"
            ./"$arm.test" -test.list "^$benchmark$" | grep -Fx "$benchmark"
            GOMAXPROCS=1 ./"$arm.test" -test.v -test.run "^Test${family}AggregateState" > "$arm.log" || { cat "$arm.log"; exit 1; }
            awk -v marker="${1%-*}-input" '$2 == marker {
                if (NF != 6 || seen[$3]++ || length($6) != 64) exit 1
                print $3, $4, $5, $6
            }' "$arm.log" > "$arm.inputs"
            test "$(wc -l < "$arm.inputs")" -eq "$input_count"
            echo "$arm inputs including build in $((SECONDS-started))s"
            continue
        fi
        GOMAXPROCS=1 HATRIE_TDIGEST_DECODE_HEAP=1 ./"$arm.test" -test.v -test.run '^Test(TDigestAggregateState|AggregateStateEnvelope|AggregateStateRegistry)' | tee "$arm.log"
        grep -q '^--- PASS: TestAggregateStateEnvelopeDetachedPayload ' "$arm.log"
        sed -n 's/^.*: tdigest-decode-heap //p' "$arm.log" > "$arm.heap"
        test "$(wc -l < "$arm.heap")" -eq 4
        echo "$arm structure tests including build in $((SECONDS-started))s"
        started=$SECONDS
        go test -mod=readonly -count=1 -v -run '^TestSQLTDigest' ./hat/hatSql > "$arm.sql" || { cat "$arm.sql"; exit 1; }
        test "$(grep -c '^--- PASS: TestSQLTDigest' "$arm.sql")" -eq 7
        echo "$arm SQL tests including build in $((SECONDS-started))s"
    done
    if [[ $1 == hll-payload ]]; then
        paste primary.heap view.heap | awk '
            {print}
            NF != 6 || $1 != $4 || seen[$1]++ || $5 >= $2 || $6 >= $3 {bad=1}
            END {if (bad || length(seen) != 51) exit 1}'
        exit 0
    fi
    if [[ $1 == *-inputs || $1 == *-cpu ]]; then
        cmp primary.inputs view.inputs
        cat primary.inputs
        sha256sum primary.inputs view.inputs
        if [[ $1 == *-cpu ]]; then
            cd "$repo"
            python3 -B scripts/fts259_controls.py "--${1%-cpu}" "$base" "$scratch"
        fi
        exit 0
    fi
    if [[ $1 == *-safety ]]; then
        diff -u primary.errors view.errors
        wc -l primary.errors
        exit 0
    fi
    paste primary.heap "$candidate.heap" | awk '
        NF != 6 || $1 != $4 || seen[$1]++ || $5 > $2 || $6 > $3 {exit 1}
        $1 != 0 && ($5 >= $2 || $6 >= $3) {exit 1}
        END {if (length(seen) != 4) exit 1}'
    exit 0
fi
if [[ ${1:-} == quantile-inputs || ${1:-} == quantile-cpu || ${1:-} == quantile-memory ||
      ${1:-} == quantile-reach || ${1:-} == quantile-consumers || ${1:-} == quantile-classes ]]; then
    source_file=hat/hatDataStructure/quantile.go
    fixture=hat/hatDataStructure/quantile_size_test.go
    for arm in primary borrowed; do
        started=$SECONDS
        if [[ $arm == borrowed ]]; then
            # Move the tested helper into the scratch package only.
            test "$(grep -c '^func marshalQuantileView(' "$fixture")" -eq 1
            test "$(grep -Fc 'data, err := json.Marshal(sketch.Snapshot())' "$source_file")" -eq 1
            sed -n '/^func marshalQuantileView(/,/^}/p' "$fixture" >> "$source_file"
            sed -i '/^func marshalQuantileView(/,/^}/d' "$fixture"
            sed -i 's/data, err := json.Marshal(sketch\.Snapshot())/var view QuantileSketchSnapshot\n\tdata, err := marshalQuantileView(sketch, \&view)/' "$source_file"
            grep -Fq 'data, err := marshalQuantileView(sketch, &view)' "$source_file"
        fi
        if [[ $1 == quantile-reach ]]; then
            go test -mod=readonly -tags=quantile_reachability -c -o "$arm.test" ./hat/hatDataStructure
            GOMAXPROCS=1 ./"$arm.test" -test.v -test.run '^TestQuantileSketchReachability$' | tee "$arm.log"
            sed -n 's/^.*: quantile-probe //p' "$arm.log" > "$arm.probes"
            test "$(wc -l < "$arm.probes")" -eq 24
            echo "$arm reachability verified in $((SECONDS-started))s including build"
            continue
        fi
        if [[ $1 == quantile-memory || $1 == quantile-consumers || $1 == quantile-classes ]]; then
            go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
            echo "$arm cache build in $((SECONDS-started))s"
            if [[ $1 == quantile-consumers ]]; then
                ./"$arm.test" -test.v -test.run '^TestQuantileSizeConsumers$' | tee "$arm.log"
                sed -n 's/^.*: quantile-consumer //p' "$arm.log" > "$arm.consumers"
                test "$(wc -l < "$arm.consumers")" -eq 4
                continue
            fi
            GOMAXPROCS=1 GOGC=100 HATRIE_QUANTILE_PHASE=cold HATRIE_QUANTILE_COMMAND=INFOQ HATRIE_QUANTILE_SHAPE=compressed \
                ./"$arm.test" -test.v -test.run '^TestQuantileCacheMemory$' | tee "$arm.preflight"
            grep -q '^--- PASS: TestQuantileCacheMemory ' "$arm.preflight"
            continue
        fi
        go test -mod=readonly -c -o "$arm.test" ./hat/hatDataStructure
        ./"$arm.test" -test.list '^BenchmarkQuantileSketchSize$' | grep -Fx BenchmarkQuantileSketchSize
        GOMAXPROCS=1 ./"$arm.test" -test.v -test.run '^TestQuantileSketch(SizeBenchmarkInputs|EncodedSize|EncodedSizeError|BorrowedEncoding)$' \
            > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
        test "$(grep -c '^--- PASS: TestQuantileSketch' "$arm.log")" -eq 4
        awk '$2 == "quantile-input" {
            if (NF != 9 || seen[$3]++ || $4 != 7 || length($9) != 64) exit 1
            print $3, $4, $5, $6, $7, $8, $9
        }' "$arm.log" > "$arm.inputs"
        test "$(wc -l < "$arm.inputs")" -eq 8
        echo "$arm inputs verified in $((SECONDS-started))s including build"
    done
    if [[ $1 == quantile-consumers ]]; then
        cmp primary.consumers borrowed.consumers
        sha256sum primary.consumers borrowed.consumers
        exit 0
    fi
    if [[ $1 == quantile-reach ]]; then
        cmp primary.probes borrowed.probes
        exit 0
    fi
    if [[ $1 == quantile-classes ]]; then
        python3 -B "$repo/scripts/quantile_memory.py" --classes
        exit 0
    fi
    if [[ $1 == quantile-memory ]]; then
        python3 -B "$repo/scripts/quantile_memory.py"
        exit 0
    fi
    cmp primary.inputs borrowed.inputs
    cat primary.inputs
    sha256sum primary.inputs borrowed.inputs
    if [[ $1 == quantile-cpu ]]; then
        cd "$repo"
        python3 -B scripts/fts259_controls.py --quantile "$base" "$scratch"
    fi
    exit 0
fi
if [[ ${1:-} == quantile-heap ]]; then
    GOMAXPROCS=1 HATRIE_QUANTILE_HEAP=1 go test -count=1 -v -run '^TestQuantileSketchSizeHeap$' ./hat/hatDataStructure | tee checks.log
    grep -Fq -- '--- PASS: TestQuantileSketchSizeHeap ' checks.log
    test "$(grep -c 'quantile-heap ' checks.log)" -eq 8
    exit 0
fi
if [[ ${1:-} == quantile-size ]]; then
    go test -race -count=1 -v -run '^TestQuantileSketch' ./hat/hatDataStructure | tee checks.log
    grep -Fq -- '--- PASS: TestQuantileSketchBorrowedEncoding ' checks.log
    grep -Fq -- '--- PASS: TestQuantileSketchEncodedSizeError ' checks.log
    grep -Fq -- '--- PASS: TestQuantileSketchEncodedSize ' checks.log
    go vet ./hat/hatDataStructure
    exit 0
fi
compare_snapshot_heap() {
    local arm
    for arm in primary split; do
        GOMAXPROCS=1 HATRIE_SPARSE_SNAPSHOT_HEAP=1 HATRIE_ROARING_SNAPSHOT_HEAP=1 ./"$arm.test" -test.v -test.run "^Test${1}SnapshotWire$" \
            > "$arm.heap.log" || { cat "$arm.heap.log" >&2; exit 1; }
        awk -v marker="$2-heap" '$2 == marker {
            if (NF != 5 || seen[$3]++ || $4 !~ /^[0-9]+$/ || $5 !~ /^[0-9]+$/) exit 1
            print $3, $4, $5
        }' "$arm.heap.log" > "$arm.heap"
        test "$(wc -l < "$arm.heap")" -eq 13
        echo "$arm allocations and bytes per 100 snapshots"
        cat "$arm.heap"
    done
    paste primary.heap split.heap | awk '$1 != $4 || $5 > $2 || $6 > $3 { print "heap gate failed", $0; bad=1 } END { exit bad }'
}

install_count_min_writer() {
    local src=hat/hatCache/count_min_sketch.go
    printf '%s  %s\n' 8b5db373a2e7e83367fa0456cbbc223ab4009dbd2ae9364d50ea783062322e52 "$src" | sha256sum -c -
    cp "${fixtures[1]}" hat/hatCache/
    if [[ $1 == rpd215-owned* ]]; then
        sed -i '/^func (sketch countMinSketchData) Snapshot()/,/^}/s/base64\.StdEncoding\.EncodeToString(data)/encodeCountMinOwned(data)/' "$src"
        grep -Fq 'Counters:   encodeCountMinOwned(data)' "$src"
    else
        sed -i '/^func (sketch countMinSketchData) Snapshot()/,/^}/d' "$src"
    fi
}

if [[ ${1:-} == hll-* || ${1:-} == bloom-* || ${1:-} == rpd215-owned-interop ||
      ${1:-} == rpd215-owned-inputs || ${1:-} == rpd215-owned-cpu ]]; then
    family=${1%%-*}
    snapshot_pkg=./hat/hatDataStructure
    src=hat/hatDataStructure/hyperloglog.go
    run='^TestHyperLogLog(SummaryLayoutAndSnapshotIsolation|EstimateMatchesFullScanAfterSnapshotRestore|SnapshotRestoreCandidateParity|SnapshotWire)$'
    wire=TestHyperLogLogSnapshotWire cases=51 total=66 frame_flag=--hll-frames
    if [[ $family == rpd215 ]]; then
        family=cms
        wire=TestCountMinSketchSnapshotWire cases=9
        snapshot_pkg=./hat/hatCache
        export HATRIE_RPD215_ALLOC=normal
    elif [[ $family == bloom ]]; then
        src=hat/hatDataStructure/bloom_filter.go
        run='^Test(BloomFilter(PublicCoreRoundTrip|HeaderLayoutIsCompact|ShapeIsUsableByImporters|SnapshotWire)|TokenBloomFilter(MatchesNormalizedWordsAndRoundTrips|ZeroValueAndEmptyTokenBehavior))$'
        wire=TestBloomFilterSnapshotWire cases=13 total=19 frame_flag=--bloom-writer-frames
    fi
    go version
    for arm in primary owned; do
        if [[ $arm == owned && $family == cms ]]; then
            install_count_min_writer "$1"
        elif [[ $arm == owned ]]; then
            if [[ $family == bloom ]]; then
                printf '%s  %s\n' d2ce75b34769802b362bfdc42b399a05087f439f73cd12f20df0087f526b01bd "$src" | sha256sum -c -
                sed -i '/^func (filter BloomFilter) Snapshot()/,/^}/d' "$src"
            else
                printf '%s  %s\n' a2c8df81120e2a86bfbe9766be12b1c372477733e7c1ced7f2df20ddc2492ead "$src" | sha256sum -c -
                sed -i '/^func (hll HyperLogLog) Snapshot()/,/^}/d' "$src"
            fi
            cp "${fixtures[1]}" hat/hatDataStructure/
        fi
        started=$SECONDS
        if [[ $1 == *-interop ]]; then
            interop=${wire%Wire}Interop
            go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
            echo "$arm cache build in $((SECONDS-started))s"
            started=$SECONDS
            ./"$arm.test" -test.v -test.run '^TestBackupRestoreRoundTripsAllSnapshotValueTypes$/^snapshot$' \
                > "$arm.backup" || { cat "$arm.backup" >&2; exit 1; }
            test "$(grep -c -- '--- PASS: TestBackupRestoreRoundTripsAllSnapshotValueTypes/snapshot/' "$arm.backup")" -eq 6
            env "HATRIE_${family^^}_SAVE_DIR=$scratch/$arm.files" ./"$arm.test" -test.v -test.run "^$interop$" \
                > "$arm.self" || { cat "$arm.self" >&2; exit 1; }
            test "$(grep -c -- "--- PASS: $interop/" "$arm.self")" -eq 6
            echo "$arm six backup and six self round trips passed in $((SECONDS-started))s"
            continue
        fi
        if [[ $1 == *-heap || $1 == *-inputs || $1 == *-cpu ]]; then
            go test -mod=readonly -c -o "$arm.test" "$snapshot_pkg"
            if [[ $1 == *-inputs || $1 == *-cpu ]]; then
                suite=${wire%Wire}
                benchmark=Benchmark${suite#Test}
                ./"$arm.test" -test.list "^$benchmark$" | grep -Fx "$benchmark" || { echo "missing $benchmark" >&2; exit 1; }
                ./"$arm.test" -test.v -test.run "^${suite}(BenchmarkInputs|Wire)$" \
                    > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
                test "$(grep -c -- "--- PASS: $wire/" "$arm.log")" -eq "$cases"
                if [[ $family == cms ]]; then
                    test "$(grep -c 'RPD215 normal timer verified' "$arm.log")" -eq 1
                fi
                awk -v tag="$family-input" '$2 == tag {
                    if (NF != 8 || seen[$3]++ || $4 != 7 || length($7) != 64 || length($8) != 64) exit 1
                    print $3, $4, $5, $6, $7, $8
                }' "$arm.log" > "$arm.inputs"
                test "$(wc -l < "$arm.inputs")" -eq "$cases"
                echo "$arm inputs verified in $((SECONDS-started))s including build"
                continue
            fi
            env GOMAXPROCS=1 "HATRIE_${family^^}_SNAPSHOT_HEAP=1" ./"$arm.test" -test.v -test.run "^$wire$" \
                > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
            awk -v tag="$1" '$2 == tag {
                if (NF != 5 || seen[$3]++ || $4 !~ /^[0-9]+$/ || $5 !~ /^[0-9]+$/) exit 1
                print $3, $4, $5
            }' "$arm.log" > "$arm.heap"
            test "$(wc -l < "$arm.heap")" -eq "$cases"
            echo "$arm allocations and bytes per ten snapshots in $((SECONDS-started))s including build"
            cat "$arm.heap"
            continue
        fi
        go test -mod=readonly -race -count=1 -v -run "$run" \
            ./hat/hatDataStructure > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
        awk '$1 == "---" && $2 == "PASS:" {print $3}' "$arm.log" | sort > "$arm.passed"
        test "$(wc -l < "$arm.passed")" -eq "$total"
        test "$(grep -c "^$wire/" "$arm.passed")" -eq "$cases"
        echo "$arm race $total passed in $((SECONDS-started))s"
        started=$SECONDS
        go vet -mod=readonly -race ./hat/hatDataStructure
        echo "$arm vet passed in $((SECONDS-started))s"
        started=$SECONDS
        go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
        echo "$arm cache build in $((SECONDS-started))s"
    done
    if [[ $1 == *-interop ]]; then
        for reader in primary owned; do
            writer=primary
            if [[ $reader == primary ]]; then writer=owned; fi
            env "HATRIE_${family^^}_LOAD_DIR=$scratch/$writer.files" ./"$reader.test" -test.v -test.run "^$interop$" \
                > "$reader.cross" || { cat "$reader.cross" >&2; exit 1; }
            test "$(grep -c -- "--- PASS: $interop/" "$reader.cross")" -eq 6
            echo "$reader read six $writer snapshots"
        done
        exit 0
    fi
    if [[ $1 == *-inputs || $1 == *-cpu ]]; then
        cmp primary.inputs owned.inputs
        sha256sum primary.inputs owned.inputs
        if [[ $1 == *-cpu ]]; then
            (cd "$repo" && python3 -B scripts/fts259_controls.py "--$family" "$base" "$scratch")
        fi
        exit 0
    fi
    if [[ $1 == *-heap ]]; then
        first=p14/populated second=p20/populated
        if [[ $family == bloom ]]; then first=large second=large-tail; fi
        paste primary.heap owned.heap | awk -v first="$first" -v second="$second" '
            $1 != $4 || $5 > $2 || $6 > $3 { print "heap regression", $0; bad=1 }
            $1 == first || $1 == second {
                targets++
                if ($5 >= $2 || $6 >= $3) { print "missing reduction", $0; bad=1 }
            }
            END { exit (bad || targets != 2) }'
        exit 0
    fi
    cmp primary.passed owned.passed
    python3 -B "$repo/scripts/bloom_restore_frames.py" "$frame_flag" primary.test owned.test
    exit 0
fi
split_roaring_writer() {
    local src=hat/hatDataStructure/roaring.go
    printf '%s  %s\n' c51d06c8fa39df35112f35ab59a17e636a8954131ac1e88a5a1adadd561b6112 "$src" | sha256sum -c -
    sed -i '
        320c\
            c := \&bitmap.containers[idx]\
            if c.bits == nil { containers[idx] = c.snapshotArray() } else { containers[idx] = c.snapshotBitmap() }
        465,466c\
            if container.bits == nil { return container.snapshotArray() }\
            return container.snapshotBitmap()\
        }\
        func (container *roaringBitmapContainer) snapshotBitmap() RoaringBitmapContainerSnapshot {\
            snapshot := RoaringBitmapContainerSnapshot{Key: container.key, Cardinality: container.cardinality}
        473c\
        }\
        func (container *roaringBitmapContainer) snapshotArray() RoaringBitmapContainerSnapshot {\
            snapshot := RoaringBitmapContainerSnapshot{Key: container.key, Cardinality: container.cardinality}
    ' "$src"
    gofmt -w "$src"
}

split_sparse_writer() {
    local src=hat/hatDataStructure/sparse_bitset.go
    sed -i '
        291c\
            c := \&bitset.containers[idx]\
            if c.bits == nil { containers[idx] = c.snapshotArray() } else { containers[idx] = c.snapshotBitmap() }
        498,500c\
        func (container *sparseBitsetContainer) snapshotBitmap() SparseBitsetContainerSnapshot {\
            snapshot := SparseBitsetContainerSnapshot{Key: container.key, Cardinality: container.cardinality}
        508c\
        }\
        func (container *sparseBitsetContainer) snapshotArray() SparseBitsetContainerSnapshot {\
            snapshot := SparseBitsetContainerSnapshot{Key: container.key, Cardinality: container.cardinality}
        529c\
            if container.bits != nil { return container.snapshotBitmap() }\
            return container.snapshotArray()
    ' "$src"
    gofmt -w "$src"
}

if [[ ${1:-} == bitmap-interop ]]; then
    go version
    for arm in primary roaring sparse; do
        if [[ $arm == roaring ]]; then
            split_roaring_writer
        elif [[ $arm == sparse ]]; then
            # Restore only the scratch copy so the two experiments stay independent.
            git -C "$repo" show "$base:hat/hatDataStructure/roaring.go" > hat/hatDataStructure/roaring.go
            printf '%s  %s\n' 275462af74ae37b3e43d85a40f829ac3d8062ca1f75d29f295b9cbf9c20a3cc5 hat/hatDataStructure/sparse_bitset.go | sha256sum -c -
            split_sparse_writer
        fi
        started=$SECONDS
        go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
        echo "$arm cache build in $((SECONDS-started))s"
        HATRIE_BITMAP_SAVE_DIR="$scratch/$arm.files" ./"$arm.test" -test.v -test.run '^TestBitmapSnapshotInterop$' \
            > "$arm.self" || { cat "$arm.self" >&2; exit 1; }
        test "$(grep -c -- '--- PASS: TestBitmapSnapshotInterop/' "$arm.self")" -eq 6
        echo "$arm read six own snapshots"
    done
    for reader in primary roaring sparse; do
        for writer in primary roaring sparse; do
            if [[ $reader == "$writer" ]]; then continue; fi
            HATRIE_BITMAP_LOAD_DIR="$scratch/$writer.files" ./"$reader.test" -test.v -test.run '^TestBitmapSnapshotInterop$' \
                > "$reader.cross" || { cat "$reader.cross" >&2; exit 1; }
            test "$(grep -c -- '--- PASS: TestBitmapSnapshotInterop/' "$reader.cross")" -eq 6
            echo "$reader read six $writer snapshots"
        done
    done
    exit 0
fi
if [[ ${1:-} == roaring-* ]]; then
    flags=()
    if [[ $1 == roaring-race ]]; then flags=(-race); fi
    go version
    for arm in primary split; do
        if [[ $arm == split ]]; then
            split_roaring_writer
        fi
        started=$SECONDS
        go test -mod=readonly "${flags[@]}" -c -o "$arm.test" ./hat/hatDataStructure
        ./"$arm.test" -test.v -test.run '^TestRoaringBitmap(SnapshotWire|SnapshotRestoreCharacterization|FixedBitmapBackingPreservesTransitions|IsUsableByImporters)$' | tee "$arm.log"
        test "$(grep -c -- '--- PASS: TestRoaringBitmapSnapshotWire/' "$arm.log")" -eq 13
        grep -F -- '--- PASS: TestRoaringBitmap' "$arm.log" | awk '{print $3}' | sort > "$arm.passed"
        test "$(wc -l < "$arm.passed")" -eq 21
        if [[ $1 == roaring-race ]]; then
            printf '%s race passed 21 checks in %ds including build\n' "$arm" "$((SECONDS-started))"
            started=$SECONDS
            go vet -mod=readonly -race ./hat/hatDataStructure
            printf '%s race vet passed in %ds\n' "$arm" "$((SECONDS-started))"
        fi
        if [[ $1 == roaring-frames ]]; then
            go tool objdump -s '^hatrie_cache/hat/hatDataStructure\.(RoaringBitmap\.Snapshot|roaringBitmapContainer\.snapshot)$' primary.test
            exit 0
        fi
    done
    cmp primary.passed split.passed
    if [[ $1 == roaring-race ]]; then exit 0; fi
    python3 -B "$repo/scripts/bloom_restore_frames.py" --roaring-split-frames primary.test split.test
    if [[ $1 == roaring-heap ]]; then compare_snapshot_heap RoaringBitmap roaring; fi
    if [[ $1 == roaring-inputs || $1 == roaring-cpu ]]; then
        for arm in primary split; do
            ./"$arm.test" -test.list '^BenchmarkRoaringBitmapSnapshot$' | grep -Fx BenchmarkRoaringBitmapSnapshot
            HATRIE_ROARING_COMPARE_INPUTS=1 ./"$arm.test" -test.v -test.run '^TestRoaringSnapshotBenchmarkInputs$' \
                > "$arm.inputs.log" || { grep -v 'roaring-input ' "$arm.inputs.log" >&2; exit 1; }
            sed -n 's/^.*: roaring-input //p' "$arm.inputs.log" > "$arm.inputs"
            test "$(wc -l < "$arm.inputs")" -eq 13
        done
        cmp primary.inputs split.inputs
        wc -c primary.inputs
        sha256sum primary.inputs split.inputs
        if [[ $1 == roaring-cpu ]]; then
            (cd "$repo" && python3 -B scripts/fts259_controls.py --roaring "$base" "$scratch")
        fi
    fi
    exit 0
fi
if [[ ${1:-} == sparse-* ]]; then
    src=hat/hatDataStructure/sparse_bitset.go
    candidate=${1#sparse-}
    if [[ $candidate == heap || $candidate == race || $candidate == inputs || $candidate == cpu ]]; then candidate=split; fi
    flags=()
    if [[ $1 == sparse-race ]]; then flags=(-race); fi
    for arm in primary "$candidate"; do
        if [[ $arm != primary ]]; then
            printf '%s  %s\n' 275462af74ae37b3e43d85a40f829ac3d8062ca1f75d29f295b9cbf9c20a3cc5 "$src" | sha256sum -c -
        fi
        if [[ $arm == split ]]; then
            split_sparse_writer
        elif [[ $arm == reuse ]]; then
            sed -i '/containers\[idx\] = bitset.containers\[idx\].snapshot()/i\
                if idx > 0 {\
                    c, p := \&bitset.containers[idx], \&bitset.containers[idx-1]\
                    if c.bits == nil && p.bits == nil && c.values == nil && p.values == nil && c.cardinality == p.cardinality && c.inline == p.inline {\
                        containers[idx] = containers[idx-1]\
                        containers[idx].Key = c.key\
                        continue\
                    }\
                }' "$src"
            grep -Fq 'containers[idx].Key = c.key' "$src"
        fi
        started=$SECONDS
        go test -mod=readonly "${flags[@]}" -c -o "$arm.test" ./hat/hatDataStructure
        ./"$arm.test" -test.v -test.run '^TestSparseBitset(SnapshotWire|SmallContainerTransitionsPreserveBehavior|FixedBitmapBackingPreservesTransitions|IsUsableByImporters)$' > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
        test "$(grep -c 'snapshot allocations=' "$arm.log")" -eq 13
        grep -E -- '--- PASS: Test' "$arm.log" | awk '{print $3}' | sort > "$arm.passed"
        test "$(wc -l < "$arm.passed")" -eq 17
        if [[ $1 == sparse-race ]]; then
            printf '%s race passed 17 checks in %ds including build\n' "$arm" "$((SECONDS-started))"
            started=$SECONDS
            go vet -mod=readonly -race ./hat/hatDataStructure
            printf '%s race vet passed in %ds\n' "$arm" "$((SECONDS-started))"
        fi
        if [[ $1 == sparse-snapshot ]]; then
            cat "$arm.log"
            go version
            go tool objdump -s '^hatrie_cache/hat/hatDataStructure\.(SparseBitset\.Snapshot|sparseBitsetContainer\.snapshot)$' "$arm.test"
            exit 0
        fi
    done
    cmp primary.passed "$candidate.passed"
    go version
    if [[ $1 == sparse-race ]]; then exit 0; fi
    flag=--sparse-snapshot-frames
    if [[ $candidate == split ]]; then flag=--sparse-split-frames; fi
    python3 -B "$repo/scripts/bloom_restore_frames.py" "$flag" primary.test "$candidate.test"
    if [[ $1 == sparse-inputs || $1 == sparse-cpu ]]; then
        for arm in primary split; do
            ./"$arm.test" -test.list '^BenchmarkSparseBitsetSnapshot$' | grep -Fx BenchmarkSparseBitsetSnapshot
            ./"$arm.test" -test.v -test.run '^TestSparseSnapshotBenchmarkInputs$' > "$arm.inputs.log" || { cat "$arm.inputs.log" >&2; exit 1; }
            awk '$2 == "sparse-input" {
                if (NF != 5 || seen[$3]++ || $4 != 7 || length($5) != 8 || $5 !~ /^[0-9a-f]+$/) exit 1
                print $3, $4, $5
            }' "$arm.inputs.log" > "$arm.inputs"
            test "$(wc -l < "$arm.inputs")" -eq 13
        done
        cmp primary.inputs split.inputs
        cat primary.inputs
        if [[ $1 == sparse-cpu ]]; then
            (cd "$repo" && python3 -B scripts/fts259_controls.py --sparse "$base" "$scratch")
        fi
        exit 0
    fi
    if [[ $1 == sparse-heap ]]; then
        compare_snapshot_heap SparseBitset sparse
        exit 0
    fi
    cat primary.log "$candidate.log"
    exit 0
fi
if [[ ${1:-} == rpd216 ]]; then
    go test -mod=readonly -count=1 -v -run '^Test(RPD216SparseReplication|FixedCommandDumpDirectMatchesSnapshotEncoding)$' ./hat/hatCache | tee results
    test "$(grep -c 'RPD216 containers=' results)" -eq 4
    exit 0
fi
# Keep file interchange and benchmark setup outside the 16 race and heap checks.
count_min_tests='^Test(CountMinSketchSnapshot(Wire|RoundTripRemainsMergeable|Validation(RejectsInvalidCounterTotals|RejectsInconsistentEmptyState|AllowsSaturatedCounters))|CountMinSketchEmptyCountersAllocatesLazily|SnapshotOperationValueSizeSupportsCountMinSketch)$'

check_count_min_race() {
    local arm=$1 started=$SECONDS
    HATRIE_RPD215_ALLOC=normal go test -race -mod=readonly -count=1 -v -run "$count_min_tests" ./hat/hatCache \
        > "$arm.race" || { cat "$arm.race" >&2; return 1; }
    awk '$1 == "---" && $2 == "PASS:" {print $3}' "$arm.race" | sort > "$arm.passed"
    test "$(wc -l < "$arm.passed")" -eq 16
    test "$(grep -c '^TestCountMinSketchSnapshotWire/' "$arm.passed")" -eq 9
    test "$(grep -c 'RPD215 normal timer verified' "$arm.race")" -eq 1
    echo "$arm passed 16 race checks with normal timer in $((SECONDS-started))s"
    started=$SECONDS
    go vet -mod=readonly -race ./hat/hatCache
    echo "$arm vet passed in $((SECONDS-started))s"
}

check_count_min_heap() {
    HATRIE_RPD215_ALLOC=isolated GOMAXPROCS=1 GOGC=off ./"$1.test" -test.v \
        -test.run "$count_min_tests" \
        | tee "$1.heap.log"
    test "$(grep -c 'RPD215 shape=' "$1.heap.log")" -eq 9
    test "$(grep -c 'RPD215 timer restored' "$1.heap.log")" -eq 1
    if [[ $2 != report ]]; then
        # Use the six identical ten-call totals published in CP4906.
        awk -v mode="$2" '
            NR == FNR {
                if (/^## /) active = /^## CP4906 /
                if (active && /^\| [0-9]+x[0-9]+ /) {
                    alloc[$2] = $4
                    bytes[$2] = $6
                }
                next
            }
            /RPD215 shape=/ {
                sub(/^.*shape=/, "")
                gsub(/(allocations|bytes)=\[/, "")
                shape = $1
                if (NF != 14 || $2 != "calls=10" || !(shape in alloc) || seen[shape]++) exit 1
                if (mode == "control") {
                    if ($3 != alloc[shape] || $9 != bytes[shape]) {
                        print "RPD215 control differs from CP4906", shape
                        exit 1
                    }
                    next
                }
                large = shape == "2048x4" || shape == "8193x4"
                if ($3 > alloc[shape] || $9 > bytes[shape] ||
                    (large && ($3 >= alloc[shape] || $9 >= bytes[shape]))) {
                    print "RPD215 resource gate failed", shape
                    exit 1
                }
            }
            END { if (length(seen) != 9 || length(alloc) != 9) exit 1 }
        ' "$repo/BENCHMARK.md" "$1.heap.log"
    fi
}

if [[ ${1:-} == rpd215* ]]; then
    if [[ $1 == rpd215-owned-race ]]; then
        go version
        check_count_min_race primary
    elif [[ $1 == rpd215-frames || $1 == rpd215-direct || $1 == rpd215-owned* ]]; then
        go version
        started=$SECONDS
        go test -mod=readonly -c -o primary.test ./hat/hatCache
        echo "primary build in $((SECONDS-started))s"
        if [[ $1 == rpd215-owned-heap ]]; then
            check_count_min_heap primary control
            echo "primary matched all nine CP4906 controls"
        fi
    fi
    if [[ $1 != rpd215 ]]; then
        install_count_min_writer "$1"
    fi
    if [[ $1 == rpd215-owned-race ]]; then
        check_count_min_race owned
        cmp primary.passed owned.passed
        exit 0
    fi
    started=$SECONDS
    go test -mod=readonly -c -o snapshot.test ./hat/hatCache
    if [[ $1 == rpd215-owned-heap ]]; then
        echo "candidate build in $((SECONDS-started))s"
    fi
    if [[ $1 == rpd215-frames || $1 == rpd215-direct || $1 == rpd215-owned ]]; then
        echo "candidate build in $((SECONDS-started))s"
        for binary in primary.test snapshot.test; do
            ./"$binary" -test.run '^TestCountMinSketchSnapshotWire$' -test.v > "$binary.log"
            test "$(grep -c -- '--- PASS: TestCountMinSketchSnapshotWire/' "$binary.log")" -eq 9
            printf '%s: nine wire cases passed\n' "$binary"
        done
        if [[ $1 == rpd215-owned ]]; then
            python3 -B "$repo/scripts/bloom_restore_frames.py" --count-min-owned primary.test snapshot.test
            exit 0
        fi
        if [[ $1 == rpd215-frames ]]; then
            python3 -B "$repo/scripts/bloom_restore_frames.py" --count-min-frames primary.test snapshot.test
            exit 0
        fi
        python3 -B "$repo/scripts/bloom_restore_frames.py" --check-count-min-frames primary.test snapshot.test
    fi
    if [[ $1 == rpd215 ]]; then
        check_count_min_heap snapshot report
    else
        check_count_min_heap snapshot compare
    fi
    exit 0
fi
if [[ ${1:-} == rpd101 ]]; then
    cd hat/hatCache
    printf '%s  journal_wire.go\n' 734b568c7d05cb71c34dd224ad7ca54770bd399a65c7d10a10666a7f5f745dbd | sha256sum -c -
    for arm in primary reserved; do
        if [[ $arm == reserved ]]; then
            cp testdata/rpd101_tail.go .
            sed -i '42i\	initialCapacity = rpd101Capacity(tail, initialCapacity)' journal_wire.go
            grep -Fq 'initialCapacity = rpd101Capacity(tail, initialCapacity)' journal_wire.go
        fi
        printf 'arm=%s\n' "$arm"
        go test -mod=readonly -count=1 -v -run '^Test(RPD101|CommandJournalTail(Binary|Structured)|MonitoringJournalTailNegotiatesBinaryAndJSON)' . | tee "$scratch/$arm.log"
        test "$(grep -c 'wire=.*allocs=' "$scratch/$arm.log")" -eq 11
    done
    exit 0
fi
if [[ ${1:-} == fts110 || ${1:-} == fts111 ]]; then
    cd hat/hatSql
    pattern=FTS110Count
    cases=24
    if [[ $1 == fts111 ]]; then
        pattern=FTS111
        cases=12
    fi
    printf '%s  bitmap_aggregates.go\n' 79aedf9750a68790bdec4df0d4e884ac3494f5a9e6155ac60d5a09703f8929e1 | sha256sum -c -
    for arm in primary fused; do
        if [[ $arm == fused && $1 == fts111 ]]; then
            cp testdata/fts111_membership.go .
            sed -i '107i\		if child := expr.args[0]; expr.args[1].kind == "literal" \&\& child.kind == "func" \&\& len(child.args) == 2 { switch child.name { case "BITMAP_AND", "BITMAP_OR", "BITMAP_XOR": return fts111Contains(child, expr.args[1], group, row) } }' bitmap_aggregates.go
            grep -Fq 'return fts111Contains(child, expr.args[1], group, row)' bitmap_aggregates.go
        elif [[ $arm == fused ]]; then
            cp testdata/fts110_count.go .
            sed -i '95i\		if child := expr.args[0]; child.kind == "func" \&\& len(child.args) == 2 { switch child.name { case "BITMAP_AND", "BITMAP_OR", "BITMAP_XOR": return fts110Count(child, group, row) } }' bitmap_aggregates.go
            grep -Fq 'return fts110Count(child, group, row)' bitmap_aggregates.go
        fi
        printf 'arm=%s\n' "$arm"
        go test -mod=readonly -count=1 -v -run "^Test($pattern|SQLBitmapAggregateAndSetFunctions|SQLBitmapFunctionsRejectInvalidValues)" . | tee "$scratch/$arm.log"
        test "$(grep -c 'allocs=' "$scratch/$arm.log")" -eq "$cases"
    done
    exit 0
fi
if [[ ${1:-} == fts109 ]]; then
    go test -mod=readonly -count=1 -v -run '^Test(FTS109DenseUnion|TR026BitmapIndex)' ./hat/hatDataStructure
    exit 0
fi
if [[ ${1:-} == fts104 ]]; then
    cd hat/hatDataStructure
    for arm in primary direct; do
        if [[ $arm == direct ]]; then
            cp testdata/fts104_range.go .
            test "$(grep -Fc 'added := 0' roaring.go)" = 1
            sed -i '/added := 0/i\	if len(values) >= roaringBitmapArrayMaxSize \&\& bitmap.fts104Build(value, values) { return len(values)+1 }' roaring.go
            grep -Fq 'bitmap.fts104Build(value, values)' roaring.go
        fi
        echo "arm=$arm"
        go test -mod=readonly -count=1 -v -run '^Test(FTS104|RoaringBitmap(IsUsable|FixedBitmap|LookupBoundaries))' . | tee "$scratch/$arm.log"
        grep -Fq -- '--- PASS: TestFTS104DenseRange ' "$scratch/$arm.log"
        grep -Fq -- '--- PASS: TestFTS104AllocationProfile ' "$scratch/$arm.log"
    done
    exit 0
fi
if [[ ${1:-} == producer-order ]]; then
    cd hat/hatCache
    cp testdata/producer_order_test.go .
    # Only the disposable archive gets the proposed FIFO correction.
    file=command_idempotency.go
    test "$(grep -Fc 'for state.orderIndex < len(state.order) {' "$file")" = 1
    sed -i 's/for state.orderIndex < len(state.order) {/for len(state.entries) >= state.capacity \&\& state.orderIndex < len(state.order) {/' "$file"
    go test -mod=readonly -count=1 -v -run '^TestCommandJournalIdempotency' . | tee "$scratch/results"
    for keys in ABA ABCA ABCB ABACA ABACB; do
        grep -Fq -- "--- PASS: TestCommandJournalIdempotencyInsertionOrder/$keys " "$scratch/results"
    done
    exit 0
fi
if [[ ${1:-} == fts260 ]]; then
    src=hat/hatCache/sql.go
    printf '%s  %s\n' f9f6f3356d9234face6aab9b884e1c3f4057e41e387379a6472b2eaf5227cc0c "$src" | sha256sum -c -
    for arm in primary prefix; do
        if [[ $arm == prefix ]]; then
            sed -i '/^func sqlEditDistance(left string, right string) int {$/a\
                for len(left) > 0 && len(right) > 0 && left[0] == right[0] { left, right = left[1:], right[1:] }' "$src"
            grep -Fq 'left, right = left[1:], right[1:]' "$src"
        fi
        go test -mod=readonly -c -o "$arm.test" ./hat/hatCache
        ./"$arm.test" -test.v -test.run '^Test(FTS260.*|FTS087Call|FormatSQLDiagnosticSuggestsKeywordAndShowsSourceSpan|CompileSQLRejectsInternalReplicationCommands)$' \
            > "$arm.log" || { cat "$arm.log" >&2; exit 1; }
        test "$(grep -c -- '--- PASS: TestFTS260CommandDiagnostic/' "$arm.log")" -eq 9
        test "$(grep -c -- '--- PASS: TestFTS087Call/' "$arm.log")" -eq 11
        grep -F 'FTS260 checked' "$arm.log"
        grep -E -- '--- PASS: Test' "$arm.log" | awk '{print $3}' | sort > "$arm.passed"
        test "$(wc -l < "$arm.passed")" -eq 26
    done
    cmp primary.passed prefix.passed
    python3 -B "$repo/scripts/bloom_restore_frames.py" --command-distance-frames primary.test prefix.test
    exit 0
fi
if [[ ${1:-} == fts087 ]]; then
    cd hat/hatCache
    for arm in primary prepared bound combined; do
        echo "arm=$arm"
        if [[ $arm == prepared ]]; then
            test "$(grep -Fc 'nearestSQLName(argument.name.text, sqlCallFields)' sql.go)" = 1
            sed -i 's/nearestSQLName(argument.name.text, sqlCallFields)/fts087Suggest(argument.name.text)/' sql.go
            grep -Fq 'fts087Suggest(argument.name.text)' sql.go
        fi
        if [[ $arm != primary ]]; then
            cp testdata/fts087_fields.go .
            if [[ $arm != bound ]]; then sed -i 's/fts087Prepare = false/fts087Prepare = true/' fts087_fields.go; fi
            if [[ $arm != prepared ]]; then sed -i 's/fts088Bound = false/fts088Bound = true/' fts087_fields.go; fi
        fi
        go test -mod=readonly -count=1 -v -run '^Test(FTS087|CompileSQLCall|FormatSQLDiagnostic)' . | tee "$arm.log"
        for cell in first short mixed tie transpose deleteReplace threeEdits boundary outside long valid; do
            grep -q -- "--- PASS: TestFTS087Call/$cell " "$arm.log"
        done
    done
    exit 0
fi
if [[ ${1:-} == rpd066 || ${1:-} == rpd066-race ]]; then
    flags=()
    if [[ $1 == rpd066-race ]]; then flags=(-race); fi
    file=hat/hatCache/journal_segments.go
    for arm in primary lazy; do
        echo "arm=$arm"
        if [[ $arm == lazy ]]; then
            # Only move the private filtered replay reservation in the archive.
            sed -i '/^func readCommandJournalKeyTailSetWithEncryption(/,/^}/ {
                /tail.Entries = make(\[\]CommandJournalRecord, 0, limit)/d
                /tail.Entries = append(tail.Entries,/i\        if limit > 0 \&\& len(tail.Entries) == 0 { tail.Entries = make([]CommandJournalRecord, 0, limit) }
            }' "$file"
            grep -Fq 'if limit > 0 && len(tail.Entries) == 0' "$file"
        fi
        RPD066_FIXTURE_ARM=$arm go test -mod=readonly "${flags[@]}" -count=1 -v \
            -run '^Test(RPD066|CommandJournal(SpaceSubscription|SubscriptionKeyPrefix|SubscriptionWakesOnAppend|TailReportsCompactedBoundary))' ./hat/hatCache | tee "$arm.log"
        grep -q '^--- PASS: TestRPD066LiveAfterMiss ' "$arm.log"
        for cell in missingPrefix missingSpace atTail one limit exact after; do
            grep -q -- "--- PASS: TestRPD066FilteredReplay/$cell " "$arm.log"
        done
    done
    exit 0
fi
if [[ ${1:-} == fts082-public ]]; then
    go test -mod=readonly -count=1 -v -run '^TestFTS082Public$' ./hat/hatSql
    exit 0
fi
if [[ ${1:-} == fts082 ]]; then
    cd hat/hatSql
    cp testdata/fts082_probe_test.go .
    sed -i '/^func newColumnarStringBloomProbe(value string) columnarStringBloomProbe {$/a\    FTS082Calls++' contracts.go
    echo 'var FTS082Calls int' >> contracts.go
    for arm in primary reuse; do
        echo "arm=$arm"
        if [[ $arm == reuse ]]; then
            cp testdata/fts082_reuse.go .
            sed -i '/^func sqlColumnarStringNGramMaterialize(/a\    var probes fts082Probes
                s/filters\[segmentIndex\]\.MayContainSubstring(literal)/probes.mayContain(\&filters[segmentIndex], literal)/' query.go
            grep -Fq 'probes.mayContain(&filters[segmentIndex], literal)' query.go
        fi
        FTS082_ARM=$arm go test -count=1 -v -run '^(TestFTS082|TestColumnarStringNGram|TestColumnarNGram|TestCH056UnicodeCILikeNGram)' . | tee "$arm.log"
        for cell in firstMiss saturated utf8 long partial absent limit single; do
            grep -q -- "--- PASS: TestFTS082/$cell " "$arm.log"
        done
    done
    exit 0
fi
if [[ ${1:-} == rpd061 || ${1:-} == rpd061-race ]]; then
    flags=()
    if [[ $1 == rpd061-race ]]; then flags=(-race); fi
    source_file=hat/hatAudit/audit.go
    for arm in primary encoder; do
        echo "arm=$arm"
        if [[ $arm == encoder ]]; then
            # Change only the archived copy. Sink delivery distinguishes marshal and writer errors.
            test "$(grep -Fc 'if logger.writer != nil {' "$source_file")" = 1
            sed -i '/if logger.writer != nil {/a\        if len(logger.sinks) == 0 { return json.NewEncoder(logger.writer).Encode(event) }' "$source_file"
            grep -Fq 'return json.NewEncoder(logger.writer).Encode(event)' "$source_file"
        fi
        go test "${flags[@]}" -count=1 -v ./hat/hatAudit | tee "$arm.log"
        grep -q '^--- PASS: TestRPD061Delivery ' "$arm.log"
        for cell in plain escaped details large redacted; do
            grep -q -- "--- PASS: TestRPD061Writer/$cell " "$arm.log"
        done
    done
    exit 0
fi
if [[ ${1:-} == fts081 ]]; then
    go test -count=1 -v -run '^Test(FTS081|LintSQLReturnsParserDiagnosticRange)' ./hat/hatSql | tee checks.log
    grep -q '^--- PASS: TestFTS081Suggestions ' checks.log
    grep -q '^--- PASS: TestFTS081Aliases ' checks.log
    grep -q '^--- PASS: TestFTS081Parity ' checks.log
    grep -q '^--- PASS: TestFTS081Allocations ' checks.log
    grep -q '^--- PASS: TestLintSQLReturnsParserDiagnosticRange ' checks.log
    exit 0
fi
if [[ ${1:-} == ch031-path ]]; then
    go test -count=1 -v -run '^Test(CH031MaterializePath|CH031TypedJSONSubcolumn|CH031AutomaticJSONSubcolumn|M046TypedJSONSubcolumn)' ./hat/hatSql | tee checks.log
    for name in CH031MaterializePath{Parity,Allocations}/{one,text,decoded,nested} CH031AutomaticJSONSubcolumnPromotesAfterThresholdAndTracksGeneration CH031TypedJSONSubcolumnSQLPath; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == json-import || ${1:-} == json-import-race ]]; then
    flags=()
    required=(JSONImportStreamNullRows ExternalTablesRegisterCopiesCallerRows
              ExternalTablesImportJSONPreservesLegacySemantics
              ExternalTablesImportJSONFailureAtomicityAndValidationOrder
              ExternalTablesImportJSONInputAndGetOwnership ExternalTablesImportJSONConcurrentSnapshots
              JSONImportWorkloads/{json16,json8192,ndjson16,ndjson8192,mixed})
    if [[ $1 == json-import-race ]]; then
        flags=(-race -skip '^TestExternalTablesImportJSONOwnedRegistrationAllocationBudget$')
    else
        required+=(ExternalTablesImportJSONOwnedRegistrationAllocationBudget/{json,ndjson})
    fi
    go test "${flags[@]}" -count=1 -v -run '^Test(JSONImport|ExternalTablesImportJSON|ExternalTablesRegisterCopiesCallerRows|ExternalTablesImportExport)' ./hat/hatSql | tee checks.log
    for name in "${required[@]}"; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == csv-import-race ]]; then
    # Allocation counts under race instrumentation are not comparable.
    go test -race -count=1 -v -run '^Test(CSVImportRecovery(Parity|Contract)|ExternalTablesRegisterCopiesCallerRows)$' ./hat/hatSql | tee checks.log
    for name in CSVImportRecoveryParity CSVImportRecoveryContract ExternalTablesRegisterCopiesCallerRows; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == csv-import ]]; then
    go test -count=1 -v -run '^Test(CSVImportRecovery|ExternalTablesRegisterCopiesCallerRows|ExternalTablesImportCSVReader|ExternalTablesImportExportAndScanCSVAndJSON|CH047Parallel|SQLRowBinaryParallel|StreamJSONEachRowAndCSV)' ./hat/hatSql | tee checks.log
    for name in CSVImportRecoveryParity CSVImportRecoveryParity/16 CSVImportRecoveryParity/8192 CSVImportRecoveryBudget CSVImportRecoveryContract ExternalTablesRegisterCopiesCallerRows; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == json-export || ${1:-} == json-export-race ]]; then
    flags=()
    alloc=1
    if [[ $1 == json-export-race ]]; then
        flags=(-race)
        alloc=0
    fi
    HATRIE_JSON_EXPORT_ALLOC=$alloc go test "${flags[@]}" -count=1 -v -run '^Test(JSONExport|ExternalTablesImportExport)' ./hat/hatSql | tee checks.log
    for name in JSONExport{Contract,ConcurrentReplacement}/{json,ndjson} JSONExportWorkloads/{json,ndjson}/{empty,one,scalar,nested}; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ $1 == csv-snapshot || $1 == csv-snapshot-race ]]; then
    flags=()
    checks=(SnapshotCSVPrimary SnapshotCSVCandidate SnapshotCSVConcurrent ExternalTablesImportExportAndScanCSVAndJSON)
    export HATRIE_CSV_SNAPSHOT_ALLOC=0
    if [[ $1 == csv-snapshot-race ]]; then
        flags=(-race)
    else
        export HATRIE_CSV_SNAPSHOT_ALLOC=1
        checks+=(SnapshotCSVAllocations)
    fi
    go test "${flags[@]}" -c -o snapshot.test ./hat/hatSql
    if [[ $1 == csv-snapshot ]]; then
        export GOMAXPROCS=1 GOGC=off
    fi
    ./snapshot.test -test.v -test.run '^Test(SnapshotCSV|ExternalTablesImportExportAndScanCSVAndJSON)' | tee checks.log
    for name in "${checks[@]}"; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == csv-export ]]; then
    HATRIE_CSV_EXPORT_ALLOC=1 go test -count=1 -v -run '^Test(CSVExport|ExternalTablesImportExportAndScanCSVAndJSON)' ./hat/hatSql | tee checks.log
    for name in CSVExportSnapshot CSVExportReuse CSVExportAllocations ExternalTablesImportExportAndScanCSVAndJSON; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == entries-json ]]; then
    HATRIE_ENTRIES_JSON_ALLOC=1 go test -count=1 -v -run '^Test(ClientFetchesHealthAndEntries|EntriesJSON)' ./hat/hatMonitoring | tee checks.log
    for name in EntriesJSONWire EntriesJSONEscapes EntriesJSONAllocations ClientFetchesHealthAndEntries; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    if [[ ${ENTRIES_SITE_CHECK:-0} == 1 || ${ENTRIES_STEADY_CHECK:-0} == 1 ]]; then
        go test -c -o entries-sites.test ./hat/hatMonitoring
    fi
    if [[ ${ENTRIES_SITE_CHECK:-0} == 1 ]]; then
        GOMAXPROCS=1 GODEBUG=memprofilerate=1 GOGC=off HATRIE_ENTRIES_SITES=1 \
            ./entries-sites.test -test.v -test.run '^TestEntriesPrimarySites$' | tee sites.log
        grep -Fq -- '--- PASS: TestEntriesPrimarySites ' sites.log
    fi
    if [[ ${ENTRIES_STEADY_CHECK:-0} == 1 ]]; then
        GOMAXPROCS=1 GODEBUG=memprofilerate=1 GOGC=off HATRIE_ENTRIES_STEADY=1 \
            ./entries-sites.test -test.v -test.run '^TestEntriesSteadyProfile$' | tee steady.log
        grep -Fq -- '--- PASS: TestEntriesSteadyProfile ' steady.log
    fi
    if [[ ${ENTRIES_ROUTE_CHECK:-0} == 1 ]]; then
        cd hat/hatCache
        call='handler.trie.monitoringEntriesPage(prefix, afterKey, hasAfterKey, limit)'
        test "$(grep -Fc "writeJSON(w, $call)" monitoring.go)" -eq 1
        for arm in primary direct; do
            if [[ $arm == direct ]]; then
                cp testdata/entries_direct.go .
                sed -i 's/writeJSON(w, handler\.trie\.monitoringEntriesPage(/writeEntriesDirect(w, handler.trie.monitoringEntriesPage(/' monitoring.go
                test "$(grep -Fc "writeEntriesDirect(w, $call)" monitoring.go)" -eq 1
            fi
            HATRIE_ENTRIES_CAPTURE=1 go test -count=1 -v \
                -run '^TestMonitoring(EntriesRouteWire|Handler(LimitsEntries|PagesAfterEmptyKey|RejectsInvalidEntriesLimit))$' . \
                > "$scratch/$arm.log" || { grep -v 'entries-wire=' "$scratch/$arm.log" >&2; exit 1; }
            sed -n 's/^.*entries-wire=//p' "$scratch/$arm.log" > "$scratch/$arm.wire"
            test "$(wc -l < "$scratch/$arm.wire")" -eq 10
        done
        cmp "$scratch/primary.wire" "$scratch/direct.wire"
        printf 'entries route: 10 identical responses\n'
    fi
    exit 0
fi
run_sql_profile() {
    local test_name=$1
    go test -c -o json-profile.test ./hat/hatSql
    GOMAXPROCS=1 GODEBUG=memprofilerate=1 GOGC=off \
        ./json-profile.test -test.v -test.run "^${test_name}$" | tee profile.log
    grep -Fq -- "--- PASS: $test_name " profile.log
}
if [[ ${1:-} == ip-json ]]; then
    HATRIE_IP_JSON_ALLOC=1 go test -count=1 -v -run '^Test(SQLIP|SQLRowBinaryIP)' ./hat/hatSql | tee checks.log
    for name in SQLIPTypesParseFormatAndOrder SQLIPJSONParity SQLIPJSONAllocations SQLRowBinaryIPRoundTrip SQLRowBinaryIPBitmapAndStats SQLRowBinaryIPStreamRoundTrip; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    if [[ ${IP_JSON_PROFILE:-0} == 1 ]]; then
        HATRIE_IP_PROFILE=1 run_sql_profile TestSQLIPJSONProfile
    fi
    exit 0
fi
if [[ ${1:-} == fill-clone ]]; then
    HATRIE_FILL_CLONE_SCREEN=1 go test -count=1 -v -run '^Test(FillSQLRows|SQLWithFill|C218|SQLFillClone)' ./hat/hatSql | tee checks.log
    for name in FillSQLRowsAddsMissingOrderedTimeBuckets SQLWithFillEnforcesResultLimit C218WithFillSQLSyntaxInterpolatesProjectedValues SQLFillCloneOwnership; do
        grep -Fq -- "--- PASS: Test$name " checks.log
    done
    exit 0
fi
if [[ ${1:-} == fts259* ]]; then
    keyset_mode=$1
    keyset_checks() {
        local arm=$1
        local flags=()
        if [[ $keyset_mode == fts259-race ]]; then flags=(-race); fi
        go test "${flags[@]}" -c -o "$arm.test" ./hat/hatSql
        HATRIE_FTS259_CAPTURE=1 ./"$arm.test" -test.v -test.parallel=8 \
            -test.run '^Test(SQLPartitionedKeysetPagination|FTS259Pages|FTS259Errors|FTS259Concurrent)' > "$arm.log" ||
            { cat "$arm.log" >&2; exit 1; }
        sed -n 's/^.*FTS259 wire //p' "$arm.log" > "$arm.wire"
        test "$(grep -c '^cursor ' "$arm.wire")" -eq 12
        test "$(grep -c '^error ' "$arm.wire")" -eq 4
        test "$(grep -c '^reader ' "$arm.wire")" -eq 316
        printf '%s: 12 cursors, 4 errors, 316 concurrent resumes\n' "$arm"
    }
    keyset_allocations() {
        local arm=$1
        if [[ $keyset_mode == fts259-steady ]]; then
            GOMAXPROCS=1 GOGC=off GODEBUG=memprofilerate=1 HATRIE_FTS259_STEADY="$arm" \
                ./"$arm.test" -test.v -test.run '^TestFTS259Steady$' | tee "$arm.alloc"
            sed -n 's/^.*FTS259 bytes //p' "$arm.alloc" > "$arm.counts"
        else
            GOMAXPROCS=1 GOGC=off HATRIE_FTS259_ALLOC=1 ./"$arm.test" -test.v -test.run '^TestFTS259Allocations$' | tee "$arm.alloc"
            sed -n 's/^.*FTS259 allocations //p' "$arm.alloc" > "$arm.counts"
        fi
        test "$(wc -l < "$arm.counts")" -eq 12
    }
    keyset_checks primary
    if [[ $1 == fts259-sites ]]; then
        GOMAXPROCS=1 GOGC=off GODEBUG=memprofilerate=1 HATRIE_FTS259_SITES=1 \
            ./primary.test -test.v -test.run '^TestFTS259Sites$' | tee sites.log
        grep -Fq 'FTS259 sites parts1/tiedtrue/page2' sites.log
        exit 0
    fi
    if [[ $1 == fts259 || $1 == fts259-pair || $1 == fts259-steady ]]; then keyset_allocations primary; fi
    if [[ $1 != fts259 ]]; then
        src=hat/hatSql/partitioned_keyset.go
        printf '%s  %s\n' a1d9ed7798901653ea6106492e98734a663c7785d4c1eb4396887511b832a07b "$src" | sha256sum -c -
        cp hat/hatSql/testdata/fts259_pair.go hat/hatSql/
        sed -i -e 's/heap.Push(ordered, /ordered.pushHead(len(partitions) == 2, /' \
            -e 's/heap.Pop(ordered)\.(sqlPartitionKeysetHead)/ordered.popHead(len(partitions) == 2)/' "$src"
        grep -Fq 'ordered.pushHead(len(partitions) == 2,' "$src"
        grep -Fq 'ordered.popHead(len(partitions) == 2)' "$src"
        keyset_checks pair
        cmp primary.wire pair.wire
        if [[ $1 == fts259-race ]]; then exit 0; fi
        if [[ $1 == fts259-list || $1 == fts259-cpu ]]; then
            for binary in primary.test pair.test; do
                ./"$binary" -test.list='^BenchmarkFTS259Pages$' | grep -x BenchmarkFTS259Pages
            done
            if [[ $1 == fts259-cpu ]]; then
                (cd "$repo" && python3 -B scripts/fts259_controls.py "$base" "$scratch")
            fi
            exit 0
        fi
        keyset_allocations pair
        paste primary.counts pair.counts | awk '
            NF != 4 || $1 != $3 || seen[$1]++ || $2 !~ /^[0-9]+$/ || $4 !~ /^[0-9]+$/ { exit 1 }
            /^parts2\// { targets++; if ($4 >= $2) exit 1 }
            $4 > $2 { exit 1 }
            END { if (targets != 4 || NR != 12) exit 1 }'
    fi
    exit 0
fi
if [[ ${1:-} == bitmap-json ]]; then
    go test -count=1 -v -run '^TestSQLBitmap(AggregateAndSetFunctions|JSON.*)$' ./hat/hatSql | tee checks.log
    grep -Fq -- '--- PASS: TestSQLBitmapAggregateAndSetFunctions ' checks.log
    grep -Fq -- '--- PASS: TestSQLBitmapJSONParity ' checks.log
    HATRIE_BITMAP_JSON_ALLOC=1 go test -count=1 -v -run '^TestSQLBitmapJSONAllocations$' ./hat/hatSql | tee alloc.log
    grep -Fq -- '--- PASS: TestSQLBitmapJSONAllocations ' alloc.log
    if [[ ${BITMAP_JSON_PROFILE:-0} == 1 ]]; then
        HATRIE_BITMAP_PROFILE=1 run_sql_profile TestSQLBitmapJSONProfile
    fi
    exit 0
fi
if [[ ${1:-} == tr31 ]]; then
    if [[ ${TR31_EQUALITY_CHECK:-0} =~ ^(1|race|full|stack)$ ]]; then
        cd hat/hatSql
        checks='^Test(TR31|SQLLogicalBatchShortCircuit|SQLBatchLeafPredicate|AdaptivePlanner|SQLIndexHint|ExplainAnalyzePublishesRejectedOptimizerAlternatives|ExplainAnalyzeMarksSelectedOptimizerAlternative)'
        for arm in primary equality; do
            if [[ $arm == equality ]]; then
                cp testdata/tr31_equality.go .
                test "$(grep -Fc '&& sqlExprBatchShortCircuitSafe(*expr.right) {' query.go)" -eq 1
                sed -i '/&& sqlExprBatchShortCircuitSafe(\*expr.right) {/i\		if expr.op == "=" && expr.left != nil && expr.right != nil && expr.left.kind == "field" && expr.right.kind == "literal" { return tr31FieldEquality(\&expr, rows), nil }' query.go
                grep -Fq 'return tr31FieldEquality(&expr, rows), nil' query.go
            fi
            printf 'arm=%s\n' "$arm"
            if [[ $TR31_EQUALITY_CHECK == race ]]; then
                go test -race -count=1 -v -run "$checks" . | tee "$scratch/$arm.race"
                grep -Fq -- '--- PASS: TestTR31EqualityResultSnapshot ' "$scratch/$arm.race"
                grep -Fq -- '--- PASS: TestTR31AdaptiveKeyWorkloads ' "$scratch/$arm.race"
                continue
            fi
            if [[ $TR31_EQUALITY_CHECK == full ]]; then
                (cd "$scratch" && python3 "$repo/scripts/verify-sql-package.py")
                continue
            fi
            go test -c -o "$scratch/$arm.test" .
            if [[ $TR31_EQUALITY_CHECK == stack ]]; then
                for depth in {1..16} 24 32; do
                    for trial in 1 2 3; do
                        GOMAXPROCS=1 GOGC=off HATRIE_TR31_DEPTH=$depth \
                            "$scratch/$arm.test" -test.v -test.run '^TestTR31EqualityCallbackStack$' > "$scratch/$arm.stack"
                        grep -Fq -- '--- PASS: TestTR31EqualityCallbackStack ' "$scratch/$arm.stack"
                        grep -F "depth=$depth workers=32 " "$scratch/$arm.stack"
                    done
                done
                continue
            fi
            go tool objdump -s 'hatSql\.(evalSQLExprBatch|tr31FieldEquality)$' "$scratch/$arm.test" > "$scratch/$arm.asm"
            grep -E '^TEXT |SUBQ .* SP' "$scratch/$arm.asm"
            HATRIE_TR31_ALLOC_CONTROL=1 "$scratch/$arm.test" -test.v -test.run "$checks" | tee "$scratch/$arm.log"
            for name in EqualityResult EqualityResultSnapshot AdaptiveKeyProbeOrder AdaptiveKeyParameterError AdaptiveKeyWorkloads AdaptiveKeyAllocationControl; do
                grep -Fq -- "--- PASS: TestTR31$name " "$scratch/$arm.log"
            done
            GOMAXPROCS=1 GODEBUG=memprofilerate=1 GOGC=off HATRIE_TR31_PROFILE=1 \
                "$scratch/$arm.test" -test.v -test.run '^TestTR31AdaptiveKeyProfile$' | tee "$scratch/$arm.profile"
            grep -Fq -- '--- PASS: TestTR31AdaptiveKeyProfile ' "$scratch/$arm.profile"
        done
        exit 0
    fi
    go test -count=1 -v -run '^Test(TR31EqualityResult|TR31AdaptiveKey|AdaptivePlanner|SQLIndexHint|ExplainAnalyzePublishesRejectedOptimizerAlternatives|ExplainAnalyzeMarksSelectedOptimizerAlternative)' ./hat/hatSql | tee checks.log
    grep -Fq -- '--- PASS: TestTR31EqualityResult ' checks.log
    for name in ProbeOrder ParameterError Workloads; do
        grep -Fq -- "--- PASS: TestTR31AdaptiveKey$name " checks.log
    done
    HATRIE_TR31_ALLOC_CONTROL=1 go test -count=1 -v -run '^TestTR31AdaptiveKeyAllocationControl$' ./hat/hatSql | tee alloc.log
    grep -Fq -- "--- PASS: TestTR31AdaptiveKeyAllocationControl " alloc.log
    if [[ ${TR31_KEY_PROFILE:-0} == 1 ]]; then
        HATRIE_TR31_PROFILE=1 run_sql_profile TestTR31AdaptiveKeyProfile
    fi
    exit 0
fi
if [[ ${1:-} == fts073 ]]; then
    go test -count=1 -v -run '^Test(FTS073Dictionary.*|ColumnarBatchPackDictionaryValuesRoundTrip|PackedDictionaryValuesSQLAndVerticalMerge|DictionaryValuesValidRejectsMalformedPackedOffsets)$' ./hat/hatSql | tee checks.log
    for name in EmptyEquality MalformedOffsets Workloads; do
        grep -q "^--- PASS: TestFTS073Dictionary$name " checks.log
    done
    for name in first last absent legacy nonempty stream-last; do
        grep -Fq -- "--- PASS: TestFTS073DictionaryWorkloads/$name " checks.log
    done
    go test -list '^BenchmarkFTS073DictionaryEmpty$' ./hat/hatSql | tee benchmarks.log
    grep -Fxq BenchmarkFTS073DictionaryEmpty benchmarks.log
    exit 0
fi
if [[ ${1:-} == tt011 ]]; then
    source_file=hat/hatCache/backup_restore.go
    for arm in primary candidate; do
        if [[ $arm == candidate ]]; then
            if cmp -s "$source_file" "$repo/$source_file"; then
                echo 'candidate identical to primary, reusing primary result'
                break
            fi
            cp -- "$repo/$source_file" "$source_file"
        fi
        echo "arm=$arm"
        go test -count=1 -v -run '^TestRestoreBackupBundlePointInTime' ./hat/hatCache | tee checks.log
        grep -q 'PASS: TestRestoreBackupBundlePointInTimeRejectsSequenceBeforeSnapshot/invalid_snapshot_bytes_take_precedence ' checks.log
    done
    exit 0
fi
if [[ ${1:-} == limit-by ]]; then
    go test -count=1 -v -run '^TestSQLLimitBy' ./hat/hatSql | tee checks.log
    grep -q '^--- PASS: TestSQLLimitByIndexedOrderCallbackPreservesConfiguredBudgetFallback ' checks.log
    grep -q '^--- PASS: TestSQLLimitByPreservesLateOrderedSourceError ' checks.log
    go test -list '^BenchmarkSQLLimitByIndexedCallback$' ./hat/hatSql | tee benchmarks.log
    grep -Fxq BenchmarkSQLLimitByIndexedCallback benchmarks.log
    exit 0
fi
if [[ ${1:-} == ch048 ]]; then
    unset HATRIE_CH048_DYNAMIC_BETWEEN_THREAD_CPU_PHASE
    go test -count=1 -v -run '^TestCH048.*Between' -skip 'Calibration$' ./hat/hatSql | tee checks.log
    grep -q '^--- PASS: TestCH048DynamicBetweenFullQueryParity ' checks.log
    grep -q '^--- PASS: TestCH048DynamicBetweenOptionsParity ' checks.log
    if [[ $(go env GOOS) == linux ]]; then
        grep -q '^--- PASS: TestCH048DynamicBetweenThreadCPURejectsRowFallback ' checks.log
    fi
    exit 0
fi
if [[ ${1:-} == tt024 ]]; then
    go test -count=1 -v -run '^TestTT024TextIndexUpsertRepairsSharedPosting$' ./hat/hatSchema | tee repair.log
    grep -q '^--- PASS: TestTT024TextIndexUpsertRepairsSharedPosting ' repair.log
    if ! cmp -s hat/hatSchema/text_index.go "$repo/hat/hatSchema/text_index.go"; then
        echo 'arm=candidate'
        cp -- "$repo/hat/hatSchema/text_index.go" hat/hatSchema/text_index.go
        go test -count=1 -v -run '^TestTT024TextIndexUpsertRepairsSharedPosting$' ./hat/hatSchema
        git -C "$repo" show "$base:hat/hatSchema/text_index.go" > hat/hatSchema/text_index.go
    fi
    go test -count=1 -v -run '^TestTT024TextIndex(UpdateDeltaHarness.*|UpdateDeltaParity|UpsertDeltaPublicParity|UpdateDeltaThreadCPU(Accounting|ReadsPinnedThread|ScheduleAndHostGate|ControlAndCandidateGates))$' \
        ./hat/hatSchema | tee checks.log
    grep -q '^--- PASS: TestTT024TextIndexUpdateDeltaHarnessSetupParity ' checks.log
    if [[ $(go env GOOS) == linux ]]; then
        grep -q '^--- PASS: TestTT024TextIndexUpdateDeltaThreadCPUControlAndCandidateGates ' checks.log
    fi
    exit 0
fi
restore=TestRestoreBackupBundlePointInTimeSkipsExpiredDuplicateSnapshotKeys
go test -count=1 -v -run "^($restore|TestMZ035IncrementalMultiset.*)$" \
    ./hat/hatCache ./hat/hatSql | tee checks.log
grep -q "^--- PASS: $restore " checks.log
grep -q '^--- PASS: TestMZ035IncrementalMultiset' checks.log
grep -q '^--- PASS: TestMZ035IncrementalMultisetRepeatedRowConflict ' checks.log
source_file=hat/hatSql/mz035_incremental_multiset.go
if ! cmp -s "$source_file" "$repo/$source_file"; then
    echo 'arm=multiset-candidate'
    cp -- "$repo/$source_file" "$source_file"
    go test -count=1 -v -run '^TestMZ035IncrementalMultiset' ./hat/hatSql
    git -C "$repo" show "$base:$source_file" > "$source_file"
fi
# Confirm benchmark discovery without taking a timing sample.
go test -list '^BenchmarkMZ035' ./hat/hatSql | tee benchmarks.log
for name in IncrementalMultisetApply RebuildMultisetBaseline SmallBatchConsolidation; do
    grep -Fxq "BenchmarkMZ035$name" benchmarks.log
done
