package hatCache

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"
)

var (
	benchmarkXorFilterFingerprintsSink []uint8
	benchmarkXorFilterSnapshotSink     xorFilterSnapshot
	benchmarkXorFilterAttemptSink      int
)

func TestXorFilterPlainJSONStringFastPathMatchesGeneric(t *testing.T) {
	values := []string{"", "alpha", "with space", "punctuation-_.:/"}
	seeds := []uint64{0, 1, xorFilterSeedBase, ^uint64(0)}

	generic, err := newXorFilterData(uint64(len(values)))
	if err != nil {
		t.Fatalf("newXorFilterData(generic) error = %v", err)
	}
	fast, err := newXorFilterData(uint64(len(values)))
	if err != nil {
		t.Fatalf("newXorFilterData(fast) error = %v", err)
	}
	for _, value := range values {
		key, err := xorFilterItemKey(value)
		if err != nil {
			t.Fatalf("xorFilterItemKey(%q) error = %v", value, err)
		}
		if got := xorFilterJSONStringKey(value); got != key {
			t.Fatalf("xorFilterJSONStringKey(%q) = %q, want %q", value, got, key)
		}
		for _, seed := range seeds {
			if got, want := xorFilterHashJSONString(value, seed), xorFilterHashString(key, seed); got != want {
				t.Fatalf("xorFilterHashJSONString(%q, %d) = %d, want %d", value, seed, got, want)
			}
		}
		if _, err := generic.AddOne(value); err != nil {
			t.Fatalf("generic AddOne(%q) error = %v", value, err)
		}
		added, err := fast.addJSONString(value)
		if err != nil || !added {
			t.Fatalf("fast addJSONString(%q) = %v/%v, want true/nil", value, added, err)
		}
	}
	if added, err := fast.addJSONString(values[0]); err != nil || added {
		t.Fatalf("duplicate addJSONString() = %v/%v, want false/nil", added, err)
	}
	if got, want := fast.Snapshot(), generic.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pending fast snapshot = %#v, want %#v", got, want)
	}
	if err := generic.Build(); err != nil {
		t.Fatalf("generic Build() error = %v", err)
	}
	if err := fast.Build(); err != nil {
		t.Fatalf("fast Build() error = %v", err)
	}
	if got, want := fast.Snapshot(), generic.Snapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("built fast snapshot = %#v, want %#v", got, want)
	}
	for _, value := range values {
		gotHit, gotQueryable := fast.containsJSONString(value)
		wantHit, wantQueryable, err := generic.ContainsChecked(value)
		if err != nil {
			t.Fatalf("ContainsChecked(%q) error = %v", value, err)
		}
		if gotHit != wantHit || gotQueryable != wantQueryable {
			t.Fatalf("containsJSONString(%q) = %v/%v, want %v/%v", value, gotHit, gotQueryable, wantHit, wantQueryable)
		}
	}
}

func TestXorFilterBuildMatchesFirstSuccessfulFingerprintAttempt(t *testing.T) {
	filter, err := newXorFilterData(64)
	if err != nil {
		t.Fatalf("newXorFilterData() error = %v", err)
	}
	keys := make([]string, 0, 64)
	for item := 0; item < 64; item++ {
		value := fmt.Sprintf("value-%d", item)
		if added, err := filter.addJSONString(value); err != nil || !added {
			t.Fatalf("addJSONString(%q) = %v/%v, want true/nil", value, added, err)
		}
		keys = append(keys, xorFilterJSONStringKey(value))
	}
	sort.Strings(keys)

	var (
		wantFingerprints []uint8
		wantBlockLength  uint32
		wantSeed         uint64
		wantAttempt      = -1
	)
	for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
		seed := xorFilterSeed(len(keys), attempt)
		fingerprints, blockLength, ok := buildXorFilterFingerprintsSliceQueueControl(keys, seed)
		if !ok {
			if fingerprints != nil {
				t.Fatalf("attempt %d returned failed non-nil fingerprints", attempt)
			}
			continue
		}
		wantFingerprints = fingerprints
		wantBlockLength = blockLength
		wantSeed = seed
		wantAttempt = attempt
		break
	}
	if wantAttempt < 0 {
		t.Fatal("reference fingerprint attempts did not find a valid build")
	}
	if err := filter.Build(); err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if filter.seed != wantSeed || filter.blockLength != wantBlockLength || !reflect.DeepEqual(filter.fingerprints, wantFingerprints) {
		t.Fatalf("Build() state = seed %d block %d fingerprints %v, want attempt %d seed %d block %d fingerprints %v", filter.seed, filter.blockLength, filter.fingerprints, wantAttempt, wantSeed, wantBlockLength, wantFingerprints)
	}
}

func TestXorFilterBuildRetriesWithoutChangingFingerprintResult(t *testing.T) {
	filter, err := newXorFilterData(3)
	if err != nil {
		t.Fatalf("newXorFilterData() error = %v", err)
	}
	keys := make([]string, 0, 3)
	for item := 0; item < 3; item++ {
		value := fmt.Sprintf("retry-45-value-%d", item)
		if added, err := filter.addJSONString(value); err != nil || !added {
			t.Fatalf("addJSONString(%q) = %v/%v, want true/nil", value, added, err)
		}
		keys = append(keys, xorFilterJSONStringKey(value))
	}
	sort.Strings(keys)
	if fingerprints, _, ok := buildXorFilterFingerprintsSliceQueueControl(keys, xorFilterSeed(len(keys), 0)); ok || fingerprints != nil {
		t.Fatalf("attempt 0 = %v/%v, want failed nil fingerprints", ok, fingerprints)
	}
	wantFingerprints, wantBlockLength, ok := buildXorFilterFingerprintsSliceQueueControl(keys, xorFilterSeed(len(keys), 1))
	if !ok {
		t.Fatal("attempt 1 failed, want deterministic successful retry")
	}
	if err := filter.Build(); err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if filter.seed != xorFilterSeed(len(keys), 1) || filter.blockLength != wantBlockLength || !reflect.DeepEqual(filter.fingerprints, wantFingerprints) {
		t.Fatalf("Build() state = seed %d block %d fingerprints %v, want retry seed %d block %d fingerprints %v", filter.seed, filter.blockLength, filter.fingerprints, xorFilterSeed(len(keys), 1), wantBlockLength, wantFingerprints)
	}
}

func TestXorFilterFingerprintBuildIsOrderIndependent(t *testing.T) {
	keys := make([]string, 4096)
	for idx := range keys {
		keys[idx] = xorFilterJSONStringKey(fmt.Sprintf("order-%d", idx))
	}
	sort.Strings(keys)
	reversed := append([]string(nil), keys...)
	for left, right := 0, len(reversed)-1; left < right; left, right = left+1, right-1 {
		reversed[left], reversed[right] = reversed[right], reversed[left]
	}

	for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
		seed := xorFilterSeed(len(keys), attempt)
		orderedFingerprints, orderedBlockLength, orderedOK := buildXorFilterFingerprints(keys, seed)
		reversedFingerprints, reversedBlockLength, reversedOK := buildXorFilterFingerprints(reversed, seed)
		if orderedOK != reversedOK || orderedBlockLength != reversedBlockLength || !reflect.DeepEqual(orderedFingerprints, reversedFingerprints) {
			t.Fatalf("attempt %d reversed build = %v/%d/%v, want %v/%d/%v", attempt, reversedOK, reversedBlockLength, reversedFingerprints, orderedOK, orderedBlockLength, orderedFingerprints)
		}
		if orderedOK {
			return
		}
	}
	t.Fatal("ordered and reversed builds did not find a successful seed")
}

func TestXorFilterBuildDoesNotCopyStagedKeys(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include race detector instrumentation")
	}
	staged := make(map[string]interface{}, 64)
	for item := 0; item < 64; item++ {
		key := xorFilterJSONStringKey(fmt.Sprintf("direct-build-%d", item))
		staged[key] = item
	}
	var filter xorFilterData
	allocs := testing.AllocsPerRun(100, func() {
		filter = xorFilterData{staged: staged, items: uint64(len(staged))}
		if err := filter.Build(); err != nil {
			panic(err)
		}
		benchmarkXorFilterFingerprintsSink = filter.fingerprints
	})
	if allocs != 1 {
		t.Fatalf("Build() allocations = %.0f, want final fingerprint array only", allocs)
	}
}

func TestXorFilterInlineBuildWorkspaceCoversHashLimit(t *testing.T) {
	if slots := int(xorFilterBlockLength(xorFilterInlineBuildHashes)) * 3; slots > xorFilterInlineBuildSlotCapacity {
		t.Fatalf("inline build slots = %d, capacity = %d", slots, xorFilterInlineBuildSlotCapacity)
	}
}

func TestXorFilterBuildSlotFitsQueueLinkInExistingPadding(t *testing.T) {
	if got := unsafe.Sizeof(xorFilterBuildSlot{}); got != 16 {
		t.Fatalf("sizeof(xorFilterBuildSlot) = %d, want 16", got)
	}
}

func TestXorFilterBuildAndContains(t *testing.T) {
	filter, err := newXorFilterData(4)
	if err != nil {
		t.Fatalf("newXorFilterData() error = %v", err)
	}
	added, err := filter.AddOne("alpha", "beta", "alpha", json.Number("3"))
	if err != nil {
		t.Fatalf("AddOne() error = %v", err)
	}
	if added != 3 {
		t.Fatalf("AddOne() = %d, want 3 unique staged values", added)
	}
	if _, queryable := filter.Contains("alpha"); queryable {
		t.Fatal("Contains() on pending XOR filter is queryable, want false")
	}
	if err := filter.Build(); err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	for _, value := range []interface{}{"alpha", "beta", json.Number("3")} {
		if hit, queryable := filter.Contains(value); !queryable || !hit {
			t.Fatalf("Contains(%#v) = %v/%v, want hit", value, hit, queryable)
		}
	}
	missing := xorFilterMissingValue(t, filter)
	if hit, queryable := filter.Contains(missing); !queryable || hit {
		t.Fatalf("Contains(%q) = %v/%v, want miss", missing, hit, queryable)
	}
	info := filter.Info()
	if !info.Built || info.Items != 3 || info.Staged != 0 || info.FingerprintBytes == 0 || info.EstimatedFalsePositiveRate == 0 {
		t.Fatalf("Info() = %#v, want compact built XOR filter", info)
	}
	if _, err := filter.Add("late"); err == nil || !strings.Contains(err.Error(), "already built") {
		t.Fatalf("Add() after build error = %v, want already built", err)
	}
}

func TestXorFilterGenericBatchAddDeduplicatesTransactionally(t *testing.T) {
	filter, err := newXorFilterData(16)
	if err != nil {
		t.Fatal(err)
	}
	if added, err := filter.AddOne("existing"); err != nil || added != 1 {
		t.Fatalf("AddOne(existing) = %d/%v, want 1/nil", added, err)
	}
	added, err := filter.AddOne("existing", "alpha", "alpha", json.Number("3"), json.Number("3"))
	if err != nil || added != 2 {
		t.Fatalf("AddOne(deduplicated batch) = %d/%v, want 2/nil", added, err)
	}
	before := filter.Snapshot()
	if _, err := filter.AddOne("not-retained", make(chan int)); err == nil {
		t.Fatal("AddOne(late invalid value) error = nil, want validation error")
	}
	if got := filter.Snapshot(); !reflect.DeepEqual(got, before) {
		t.Fatalf("failed AddOne() changed staged state: %#v -> %#v", before, got)
	}
}

func BenchmarkXorFilterGenericBatchAdd(b *testing.B) {
	for _, size := range []int{1, 2, 4, 8, 16, 64} {
		for _, duplicateHeavy := range []bool{false, true} {
			name := fmt.Sprintf("Unique%d", size)
			if duplicateHeavy {
				name = fmt.Sprintf("DuplicateHeavy%d", size)
			}
			values := make([]interface{}, size)
			for index := range values {
				valueIndex := index
				if duplicateHeavy {
					valueIndex %= 2
				}
				values[index] = fmt.Sprintf("generic-%d", valueIndex)
			}
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				for iteration := 0; iteration < b.N; iteration++ {
					filter := xorFilterData{}
					added, err := filter.AddOne(values[0], values[1:]...)
					if err != nil {
						b.Fatal(err)
					}
					benchmarkXorFilterAttemptSink = added + len(filter.staged)
				}
			})
		}
	}
}

func BenchmarkXorFilterGenericBatchDedupStrategy(b *testing.B) {
	for _, size := range []int{1, 2, 4, 8, 16} {
		for _, duplicateHeavy := range []bool{false, true} {
			name := fmt.Sprintf("Unique%d", size)
			if duplicateHeavy {
				name = fmt.Sprintf("DuplicateHeavy%d", size)
			}
			values := make([]interface{}, size)
			for index := range values {
				valueIndex := index
				if duplicateHeavy {
					valueIndex %= 2
				}
				values[index] = fmt.Sprintf("generic-%d", valueIndex)
			}
			for _, adaptive := range []bool{false, true} {
				strategy := "MapControl"
				if adaptive {
					strategy = "Adaptive"
				}
				b.Run(name+"/"+strategy, func(b *testing.B) {
					b.ReportAllocs()
					for iteration := 0; iteration < b.N; iteration++ {
						filter := xorFilterData{}
						var (
							added int
							err   error
						)
						if adaptive {
							added, err = filter.AddOne(values[0], values[1:]...)
						} else {
							added, err = addXorFilterBatchMapControl(&filter, values[0], values[1:]...)
						}
						if err != nil {
							b.Fatal(err)
						}
						benchmarkXorFilterAttemptSink = added + len(filter.staged)
					}
				})
			}
		}
	}
}

func BenchmarkXorFilterGenericBatchDedupAlternating(b *testing.B) {
	const additions = 1 << 14
	for _, size := range []int{1, 2, 4, 8} {
		for _, duplicateHeavy := range []bool{false, true} {
			name := fmt.Sprintf("Unique%d", size)
			if duplicateHeavy {
				name = fmt.Sprintf("DuplicateHeavy%d", size)
			}
			values := make([]interface{}, size)
			for index := range values {
				valueIndex := index
				if duplicateHeavy {
					valueIndex %= 2
				}
				values[index] = fmt.Sprintf("generic-%d", valueIndex)
			}
			b.Run(name, func(b *testing.B) {
				var mapDuration, adaptiveDuration time.Duration
				for iteration := 0; iteration < b.N; iteration++ {
					adaptiveFirst := iteration&1 != 0
					for pass := 0; pass < 2; pass++ {
						started := time.Now()
						if adaptiveFirst == (pass == 0) {
							for addition := 0; addition < additions; addition++ {
								filter := xorFilterData{}
								added, err := filter.AddOne(values[0], values[1:]...)
								if err != nil {
									b.Fatal(err)
								}
								benchmarkXorFilterAttemptSink = added + len(filter.staged)
							}
							adaptiveDuration += time.Since(started)
						} else {
							for addition := 0; addition < additions; addition++ {
								filter := xorFilterData{}
								added, err := addXorFilterBatchMapControl(&filter, values[0], values[1:]...)
								if err != nil {
									b.Fatal(err)
								}
								benchmarkXorFilterAttemptSink = added + len(filter.staged)
							}
							mapDuration += time.Since(started)
						}
					}
				}
				operations := float64(b.N * additions)
				b.ReportMetric(float64(adaptiveDuration.Nanoseconds())/operations, "adaptive-ns/add")
				b.ReportMetric(float64(mapDuration.Nanoseconds())/operations, "map-ns/add")
			})
		}
	}
}

func addXorFilterBatchMapControl(filter *xorFilterData, value interface{}, values ...interface{}) (int, error) {
	count, ok := checkedBatchSize(1, len(values))
	if !ok {
		return 0, errBatchSizeTooLarge
	}
	pending := make([]xorFilterPendingItem, 0, count)
	seen := make(map[string]struct{}, count)
	key, err := xorFilterItemKey(value)
	if err != nil {
		return 0, err
	}
	if _, ok := filter.staged[key]; !ok {
		pending = append(pending, xorFilterPendingItem{key: key, value: value})
		seen[key] = struct{}{}
	}
	for _, value := range values {
		key, err := xorFilterItemKey(value)
		if err != nil {
			return 0, err
		}
		if _, ok := filter.staged[key]; ok {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		pending = append(pending, xorFilterPendingItem{key: key, value: value})
		seen[key] = struct{}{}
	}
	staged, ok := checkedBatchSize(len(filter.staged), len(pending))
	if !ok || uint64(staged) > maxXorFilterItems {
		return 0, errors.New("hatriecache: xor filter staged item count is too large")
	}
	if filter.staged == nil && len(pending) > 0 {
		filter.staged = make(map[string]interface{}, len(pending))
	}
	for _, item := range pending {
		filter.staged[item.key] = cloneValue(item.value)
	}
	filter.items = uint64(len(filter.staged))
	return len(pending), nil
}

func TestXorFilterRestoreErrorPrecedence(t *testing.T) {
	built, staged, _ := hotXorSnapshots(t)
	// Make every built case fail decoding if metadata checks are skipped.
	built.Fingerprints = "!" + built.Fingerprints[1:]
	for _, tc := range []struct {
		name   string
		change func(*xorFilterSnapshot)
		want   error
	}{
		{"expected", func(v *xorFilterSnapshot) { v.ExpectedItems = 0 }, errors.New("hatriecache: xor filter expected items must be positive")},
		{"items", func(v *xorFilterSnapshot) { v.Items = maxXorFilterItems + 1 }, errors.New("hatriecache: xor filter snapshot item count is too large")},
		{"mixed", func(v *xorFilterSnapshot) { v.Staged = staged.Staged }, errors.New("hatriecache: built xor filter snapshot cannot contain staged values")},
		{"truncated", func(v *xorFilterSnapshot) { v.Fingerprints = "!" }, errors.New("hatriecache: invalid base64 encoding")},
		{"empty", func(v *xorFilterSnapshot) { v.BlockLength = 0 }, errors.New("hatriecache: invalid empty xor filter snapshot")},
		{"missing", func(v *xorFilterSnapshot) { v.Items = 0 }, errors.New("hatriecache: non-empty xor filter snapshot has no items")},
		{"block", func(v *xorFilterSnapshot) { v.BlockLength++ }, errors.New("hatriecache: xor filter snapshot block length does not match item count")},
		{"length", func(v *xorFilterSnapshot) { v.Fingerprints += "AAAA" }, errors.New("hatriecache: invalid xor filter fingerprint length")},
		{"pending", func(v *xorFilterSnapshot) { v.Built = false }, errors.New("hatriecache: pending xor filter snapshot cannot contain built fingerprints")},
		{"corrupt", func(*xorFilterSnapshot) {}, base64.CorruptInputError(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := built
			tc.change(&input)
			data, restoreErr := newXorFilterDataFromSnapshot(input)
			op, entryErr := validateSnapshotEntry(snapshotEntry{Key: "xf", Type: "xor_filter", XorFilter: &input})
			for _, err := range []error{validateXorFilterSnapshot(input), restoreErr, entryErr} {
				if !reflect.DeepEqual(err, tc.want) {
					t.Fatalf("got %T %v, want %T %v", err, err, tc.want, tc.want)
				}
			}
			if !reflect.DeepEqual(data, xorFilterData{}) || !reflect.DeepEqual(op, snapshotOperation{}) {
				t.Fatal("invalid snapshot returned partial data")
			}
		})
	}
}

func TestXorFilterRestoreOwnership(t *testing.T) {
	built, staged, aligned := hotXorSnapshots(t)
	large := built
	large.Items, large.ExpectedItems = 4096, 4096
	large.BlockLength = xorFilterBlockLength(large.Items)
	large.Fingerprints = strings.Repeat("AQID", int(large.BlockLength))
	short := large
	short.Fingerprints = "AQID" + strings.Repeat("\r\n\r\n", int(large.BlockLength)-1)
	for _, tc := range []struct {
		name  string
		value xorFilterSnapshot
	}{
		{"built", built}, {"large", large}, {"aligned", aligned}, {"short", short},
		{"empty", xorFilterSnapshot{Built: true, ExpectedItems: 8}}, {"staged", staged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := tc.value
			raw, err := base64.StdEncoding.DecodeString(input.Fingerprints)
			if err != nil {
				t.Fatal(err)
			}
			want := input
			want.Fingerprints = base64.StdEncoding.EncodeToString(raw)
			a, err := newXorFilterDataFromSnapshot(input)
			if err != nil || !reflect.DeepEqual(a.Snapshot(), want) {
				t.Fatalf("unexpected restore: %v", err)
			}
			b, err := newXorFilterDataFromSnapshot(input)
			if err != nil {
				t.Fatal(err)
			}
			if input.Built {
				if a.fingerprints == nil || len(a.fingerprints) != len(raw) || cap(a.fingerprints) != len(raw) {
					t.Fatalf("length/capacity %d/%d, want %d", len(a.fingerprints), cap(a.fingerprints), len(raw))
				}
				if len(raw) > 0 {
					a.fingerprints[0] ^= 1
				}
			} else {
				delete(a.staged, input.Staged[0].Key)
			}
			if !reflect.DeepEqual(b.Snapshot(), want) || !reflect.DeepEqual(input, tc.value) {
				t.Fatal("restores share mutable storage")
			}
			allocs := testing.AllocsPerRun(20, func() {
				got, err := newXorFilterDataFromSnapshot(input)
				if err != nil {
					t.Fatal(err)
				}
				benchmarkXorFilterFingerprintsSink = got.fingerprints
			})
			t.Logf("xor-restore-cost %s %.0f", tc.name, allocs)
		})
	}
	for _, offset := range []int{0, 1, 3, 1023, 1024, len(large.Fingerprints) - 1} {
		bad := large
		bad.Fingerprints = large.Fingerprints[:offset] + "!" + large.Fingerprints[offset+1:]
		want := base64.CorruptInputError(offset)
		got, err := newXorFilterDataFromSnapshot(bad)
		if err != want || validateXorFilterSnapshot(bad) != want || !reflect.DeepEqual(got, xorFilterData{}) {
			t.Fatalf("offset %d: error %v, want %v and no partial data", offset, err, want)
		}
	}
}

func TestXorSnapshotRetention(t *testing.T) {
	trie := CreateHatTrie()
	t.Cleanup(trie.Destroy)
	const key = "retained-xor"
	if err := trie.UpsertXorFilter(key, 256); err != nil {
		t.Fatal(err)
	}
	if n, err := trie.AddXorFilterChecked(key, "z", []byte{1, 2}, "a"); err != nil || n != 3 {
		t.Fatalf("seed added %d: %v", n, err)
	}
	type retained struct {
		snapshot xorFilterSnapshot
		wire     string
	}
	capture := func(t *testing.T) retained {
		t.Helper()
		s := fixedHotSnapshot(t, trie, key).XorFilter
		if s == nil {
			t.Fatal("missing XOR snapshot")
		}
		wire, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return retained{*s, string(wire)}
	}
	const readers = 4
	var saved [2][readers][16]retained
	staged := capture(t)
	if staged.snapshot.Built || len(staged.snapshot.Staged) != 3 {
		t.Fatal("expected staged filter")
	}
	run := func(phase int, name string, update func(*testing.T)) {
		t.Run(name, func(t *testing.T) {
			for i := range readers {
				t.Run("reader", func(t *testing.T) {
					t.Parallel()
					for j := range saved[phase][i] {
						saved[phase][i][j] = capture(t)
					}
				})
			}
			t.Run("writer", func(t *testing.T) {
				t.Parallel()
				update(t)
			})
		})
	}
	run(0, "build", func(t *testing.T) {
		if info, ok, err := trie.BuildXorFilter(key); err != nil || !ok || !info.Built {
			t.Fatalf("build failed: %+v %v %v", info, ok, err)
		}
	})
	built := capture(t)
	if !built.snapshot.Built || built.snapshot.Fingerprints == "" || built.snapshot.Items != 3 {
		t.Fatal("expected populated built filter")
	}
	run(1, "replace", func(t *testing.T) {
		if err := trie.UpsertXorFilter(key, 64); err != nil {
			t.Fatal(err)
		}
	})
	replacement := capture(t)
	if replacement.snapshot.ExpectedItems != 64 || replacement.snapshot.Items != 0 || replacement.snapshot.Built {
		t.Fatal("expected empty replacement")
	}
	runtime.GC()
	check := func(r retained) {
		t.Helper()
		wire, err := json.Marshal(r.snapshot)
		if err != nil || string(wire) != r.wire {
			t.Fatalf("retained snapshot changed: %v", err)
		}
		f, err := newXorFilterDataFromSnapshot(r.snapshot)
		if err != nil || !reflect.DeepEqual(f.Snapshot(), r.snapshot) {
			t.Fatalf("retained snapshot failed round trip: %v", err)
		}
	}
	states := []retained{staged, built, replacement}
	for _, state := range states {
		check(state)
	}
	for phase, rows := range saved {
		for _, row := range rows {
			for _, r := range row {
				if r.wire != states[phase].wire && r.wire != states[phase+1].wire {
					t.Fatalf("partial transition in phase %d", phase)
				}
				check(r)
			}
		}
	}
}

type xorSnapshotShape struct {
	name string
	n    int
}

func xorSnapshotShapes() []xorSnapshotShape {
	return []xorSnapshotShape{
		{"empty", 0}, {"built", 2}, {"boundary", 64}, {"large", 4096}, {"staged", -1},
	}
}

func (tc xorSnapshotShape) fixture(t testing.TB) (xorFilterData, xorFilterSnapshot) {
	t.Helper()
	f, err := newXorFilterData(4096)
	if err != nil {
		t.Fatal(err)
	}
	want := xorFilterSnapshot{ExpectedItems: 4096}
	if tc.name == "staged" {
		if n, err := f.AddOne("z", []byte{1, 2}, "a"); err != nil || n != 3 {
			t.Fatalf("added %d: %v", n, err)
		}
		want.Items = 3
		want.Staged = []xorFilterStagedItem{
			{Key: `"AQI="`, Value: []byte{1, 2}},
			{Key: `"a"`, Value: "a"},
			{Key: `"z"`, Value: "z"},
		}
	} else {
		for i := range tc.n {
			if added, err := f.Add(fmt.Sprintf("item-%04d", i)); err != nil || !added {
				t.Fatalf("add %d: %v", i, err)
			}
		}
		if err := f.Build(); err != nil {
			t.Fatal(err)
		}
		want.Built, want.Items, want.Seed, want.BlockLength = true, uint64(tc.n), f.seed, f.blockLength
		want.Fingerprints = base64.StdEncoding.EncodeToString(f.fingerprints)
	}
	return f, want
}

func TestXorSnapshotInputs(t *testing.T) {
	var manifest strings.Builder
	for _, tc := range xorSnapshotShapes() {
		f, want := tc.fixture(t)
		source, _ := tc.fixture(t)
		for i := range 7 {
			if !reflect.DeepEqual(f.Snapshot(), want) || !reflect.DeepEqual(f, source) {
				t.Fatalf("%s call %d changed input or output", tc.name, i)
			}
		}
		wire, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&manifest, "%s 7 %d %d %d %d %x %x\n", tc.name, want.Items, want.Seed,
			want.BlockLength, len(f.fingerprints), sha256.Sum256(f.fingerprints), sha256.Sum256(wire))
	}
	checkHotManifest(t, manifest.String(), "xor-owned", "7d6ff424df4e0299574a45a0633d1c4540c34efd617f3e42b60bb136423f9912")
}

func BenchmarkXorSnapshot(b *testing.B) {
	for _, tc := range xorSnapshotShapes() {
		b.Run(tc.name, func(b *testing.B) {
			f, want := tc.fixture(b)
			source, _ := tc.fixture(b)
			if !reflect.DeepEqual(f.Snapshot(), want) {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			var got xorFilterSnapshot
			for b.Loop() {
				got = f.Snapshot()
			}
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(f, source) {
				b.Fatal("snapshot or input mismatch")
			}
		})
	}
}

func TestXorSnapshotWriterOwnership(t *testing.T) {
	measure := isolateSnapshotHeap(t, "XOR")
	for _, tc := range xorSnapshotShapes() {
		t.Run(tc.name, func(t *testing.T) {
			f, want := tc.fixture(t)
			before := slices.Clone(f.fingerprints)
			got := f.Snapshot()
			if !reflect.DeepEqual(got, want) {
				t.Fatal("unexpected wire data or staging order")
			}
			restored, err := newXorFilterDataFromSnapshot(got)
			if err != nil || !reflect.DeepEqual(restored.Snapshot(), want) {
				t.Fatalf("round trip failed: %v", err)
			}
			if measure {
				checkSnapshotHeap(t, "xor", tc.name, f.Snapshot, func(s xorFilterSnapshot) bool {
					return reflect.DeepEqual(s, want) && slices.Equal(before, f.fingerprints)
				})
				return
			}
			var held xorFilterSnapshot
			allocs := testing.AllocsPerRun(30, func() { held = f.Snapshot() })
			if !slices.Equal(before, f.fingerprints) {
				t.Fatal("writer changed fingerprints")
			}
			if tc.name == "staged" {
				f.staged[`"AQI="`].([]byte)[0]++
			} else if len(f.fingerprints) > 0 {
				f.fingerprints[0] ^= 1
			}
			runtime.GC()
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(held, want) {
				t.Fatal("snapshot retained mutable input")
			}
			t.Logf("xor-wire-cost %s %.0f", tc.name, allocs)
		})
	}
}

func TestXorFilterSnapshotRoundTrip(t *testing.T) {
	pending, err := newXorFilterData(8)
	if err != nil {
		t.Fatalf("newXorFilterData() error = %v", err)
	}
	if _, err := pending.AddOne("alpha", "beta"); err != nil {
		t.Fatalf("AddOne() error = %v", err)
	}
	restoredPending, err := newXorFilterDataFromSnapshot(pending.Snapshot())
	if err != nil {
		t.Fatalf("newXorFilterDataFromSnapshot(pending) error = %v", err)
	}
	if info := restoredPending.Info(); info.Built || info.Staged != 2 {
		t.Fatalf("restored pending Info() = %#v, want 2 staged", info)
	}
	if err := restoredPending.Build(); err != nil {
		t.Fatalf("Build(restored pending) error = %v", err)
	}
	if hit, queryable := restoredPending.Contains("alpha"); !queryable || !hit {
		t.Fatalf("Contains(alpha) after pending restore = %v/%v, want hit", hit, queryable)
	}

	built := restoredPending.Snapshot()
	restoredBuilt, err := newXorFilterDataFromSnapshot(built)
	if err != nil {
		t.Fatalf("newXorFilterDataFromSnapshot(built) error = %v", err)
	}
	if hit, queryable := restoredBuilt.Contains("beta"); !queryable || !hit {
		t.Fatalf("Contains(beta) after built restore = %v/%v, want hit", hit, queryable)
	}
}

func TestXorFilterSnapshotValidationRejectsInvalidStagedKey(t *testing.T) {
	err := validateXorFilterSnapshot(xorFilterSnapshot{
		ExpectedItems: 4,
		Items:         1,
		Staged: []xorFilterStagedItem{{
			Key:   `"wrong"`,
			Value: "alpha",
		}},
	})
	if err == nil || !strings.Contains(err.Error(), "does not match value") {
		t.Fatalf("validateXorFilterSnapshot() error = %v, want key mismatch", err)
	}
}

func TestXorFilterSnapshotValidationRejectsInvalidBuiltShape(t *testing.T) {
	tests := map[string]xorFilterSnapshot{
		"nonempty block without items": {
			ExpectedItems: 4,
			Built:         true,
			BlockLength:   2,
			Fingerprints:  base64.StdEncoding.EncodeToString(make([]byte, 6)),
		},
		"block length mismatch": {
			ExpectedItems: 4,
			Built:         true,
			Items:         2,
			BlockLength:   xorFilterBlockLength(2) + 1,
			Fingerprints:  base64.StdEncoding.EncodeToString(make([]byte, int(xorFilterBlockLength(2)+1)*3)),
		},
	}
	for name, snapshot := range tests {
		if err := validateXorFilterSnapshot(snapshot); err == nil {
			t.Fatalf("validateXorFilterSnapshot(%s) error = nil, want invalid built shape error", name)
		}
	}
}

func TestHatTrieXorFilterOperations(t *testing.T) {
	ht := newTestTrie(t)
	if err := ht.UpsertXorFilter("seen", 8); err != nil {
		t.Fatalf("UpsertXorFilter() error = %v", err)
	}
	hval := ht.Get("seen")
	if !hval.IsXorFilter() {
		t.Fatalf("UpsertXorFilter stored type %+v, want XOR filter", hval)
	}
	idx := hval.Index
	added, err := ht.AddXorFilter("seen", "alpha", "beta", "alpha")
	if err != nil {
		t.Fatalf("AddXorFilter() error = %v", err)
	}
	if added != 2 {
		t.Fatalf("AddXorFilter() = %d, want 2", added)
	}
	if hit, queryable := ht.HasXorFilter("seen", "alpha"); queryable || hit {
		t.Fatalf("HasXorFilter() before build = %v/%v, want not queryable", hit, queryable)
	}
	info, ok, err := ht.BuildXorFilter("seen")
	if err != nil || !ok {
		t.Fatalf("BuildXorFilter() = %#v/%v/%v, want ok", info, ok, err)
	}
	if !info.Built || info.Items != 2 || info.FingerprintBytes == 0 {
		t.Fatalf("BuildXorFilter() info = %#v, want built compact filter", info)
	}
	if hit, queryable := ht.HasXorFilter("seen", "alpha"); !queryable || !hit {
		t.Fatalf("HasXorFilter(alpha) = %v/%v, want hit", hit, queryable)
	}
	if hit, queryable := ht.HasXorFilter("seen", xorFilterMissingValue(t, ht.xorFilters.array[idx])); !queryable || hit {
		t.Fatalf("HasXorFilter(missing) = %v/%v, want miss", hit, queryable)
	}
	if err := ht.UpsertXorFilter("seen", 4); err != nil {
		t.Fatalf("UpsertXorFilter(replace) error = %v", err)
	}
	if got := ht.Get("seen"); !got.IsXorFilter() || got.Index != idx {
		t.Fatalf("UpsertXorFilter replacement stored %+v, want same XOR filter slot %d", got, idx)
	}
	added, err = ht.AddXorFilter("auto", "value")
	if err != nil || added != 1 {
		t.Fatalf("AddXorFilter(auto) = %d/%v, want 1/nil", added, err)
	}
	if !ht.Get("auto").IsXorFilter() {
		t.Fatal("AddXorFilter on missing key did not create an XOR filter")
	}
}

func TestHatTrieXorFilterDeleteReleasesBackingIndex(t *testing.T) {
	ht := newTestTrie(t)
	if err := ht.UpsertXorFilter("seen", 8); err != nil {
		t.Fatalf("UpsertXorFilter() error = %v", err)
	}
	if _, err := ht.AddXorFilter("seen", "alpha", "beta"); err != nil {
		t.Fatalf("AddXorFilter() error = %v", err)
	}
	if _, ok, err := ht.BuildXorFilter("seen"); err != nil || !ok {
		t.Fatalf("BuildXorFilter() ok/error = %v/%v, want ok", ok, err)
	}
	idx := ht.Get("seen").Index

	if !ht.Delete("seen") {
		t.Fatal("Delete(seen) = false, want true")
	}
	if got := ht.Get("seen"); !got.Empty() {
		t.Fatalf("Delete(seen) left value %+v", got)
	}
	if !xorFilterIndexReleased(ht, idx) {
		t.Fatalf("deleted XOR filter index %d was not released", idx)
	}

	if err := ht.UpsertXorFilter("again", 8); err != nil {
		t.Fatalf("UpsertXorFilter(again) error = %v", err)
	}
	if got := ht.Get("again"); !got.IsXorFilter() || got.Index != idx {
		t.Fatalf("reused XOR filter value = %+v, want released slot %d", got, idx)
	}
}

func TestHatTrieAddXorFilterChecked(t *testing.T) {
	ht := newTestTrie(t)
	if added, err := ht.AddXorFilterChecked("seen", "alpha", "beta", "alpha"); err != nil || added != 2 {
		t.Fatalf("AddXorFilterChecked(seen) = %d/%v, want 2/nil", added, err)
	}
	info, ok, err := ht.XorFilterInfoChecked("seen")
	if err != nil || !ok || info.Staged != 2 || info.Items != 2 {
		t.Fatalf("XorFilterInfoChecked(seen) = %#v/%v/%v, want two staged items", info, ok, err)
	}

	if added, err := ht.AddXorFilterChecked("seen", "gamma", func() {}); err == nil || added != 0 {
		t.Fatalf("AddXorFilterChecked(unsupported batch) = %d/%v, want 0/error", added, err)
	}
	info, ok, err = ht.XorFilterInfoChecked("seen")
	if err != nil || !ok || info.Staged != 2 || info.Items != 2 {
		t.Fatalf("XorFilterInfoChecked(after rejected batch) = %#v/%v/%v, want unchanged two staged items", info, ok, err)
	}

	if added, err := ht.AddXorFilterChecked("missing", func() {}); err == nil || added != 0 {
		t.Fatalf("AddXorFilterChecked(missing unsupported) = %d/%v, want 0/error", added, err)
	}
	if got := ht.Get("missing"); !got.Empty() {
		t.Fatalf("rejected AddXorFilterChecked created value %+v", got)
	}
}

func TestHatTrieXorFilterRejectsUnsupportedValuesWithoutMutation(t *testing.T) {
	ht := newTestTrie(t)
	added, err := ht.AddXorFilter("seen", "alpha")
	if err != nil || added != 1 {
		t.Fatalf("AddXorFilter(alpha) = %d/%v, want 1/nil", added, err)
	}

	if added, err := ht.AddXorFilter("seen", "beta", func() {}); err == nil {
		t.Fatalf("AddXorFilter(unsupported batch) = %d/nil, want error", added)
	}
	info, ok := ht.XorFilterInfo("seen")
	if !ok || info.Staged != 1 || info.Items != 1 {
		t.Fatalf("XorFilterInfo(after rejected add) = %#v/%v, want one staged item", info, ok)
	}

	if added, err := ht.AddXorFilter("missing", func() {}); err == nil {
		t.Fatalf("AddXorFilter(missing unsupported) = %d/nil, want error", added)
	}
	if got := ht.Get("missing"); !got.Empty() {
		t.Fatalf("rejected missing-key XOR filter left value %+v", got)
	}
	ht.UpsertString("string", "keep")
	if added, err := ht.AddXorFilter("string", func() {}); err == nil {
		t.Fatalf("AddXorFilter(replacement unsupported) = %d/nil, want error", added)
	}
	if got := ht.GetString("string"); got != "keep" {
		t.Fatalf("rejected replacement changed string to %q, want keep", got)
	}

	if _, _, err := ht.HasXorFilterChecked("seen", func() {}); err == nil {
		t.Fatal("HasXorFilterChecked(unsupported) error = nil, want error")
	}
	if hit, queryable := ht.HasXorFilter("seen", func() {}); hit || queryable {
		t.Fatalf("HasXorFilter legacy unsupported = %v/%v, want false/false", hit, queryable)
	}
	if _, _, err := ht.BuildXorFilter("seen"); err != nil {
		t.Fatalf("BuildXorFilter() error = %v", err)
	}
	if hit, queryable, err := ht.HasXorFilterChecked("seen", func() {}); err == nil {
		t.Fatalf("HasXorFilterChecked(unsupported built) = %v/%v/nil, want error", hit, queryable)
	}
}

func TestHatTrieXorFilterRejectsInvalidExpectedItems(t *testing.T) {
	for _, expectedItems := range []uint64{0, maxXorFilterItems + 1} {
		if err := htUpsertXorFilterForTest(expectedItems); err == nil {
			t.Fatalf("UpsertXorFilter(%d) error = nil, want error", expectedItems)
		}
	}
}

func TestXorFilterLargeEmptyExpectedItemsAllocatesLazily(t *testing.T) {
	filter, err := newXorFilterData(maxXorFilterItems)
	if err != nil {
		t.Fatalf("newXorFilterData(max) error = %v", err)
	}
	if filter.staged != nil {
		t.Fatal("empty max-sized XOR filter allocated staged map, want lazy nil map")
	}
	if info := filter.Info(); info.ExpectedItems != maxXorFilterItems || info.Staged != 0 || info.Items != 0 || info.Built {
		t.Fatalf("Info(empty max) = %#v, want pending filter with logical expected item count", info)
	}

	restored, err := newXorFilterDataFromSnapshot(xorFilterSnapshot{ExpectedItems: maxXorFilterItems})
	if err != nil {
		t.Fatalf("newXorFilterDataFromSnapshot(empty max) error = %v", err)
	}
	if restored.staged != nil {
		t.Fatal("restored empty max-sized XOR filter allocated staged map, want lazy nil map")
	}

	if added, err := filter.AddOne("alpha"); err != nil || added != 1 {
		t.Fatalf("AddOne(first) = %d/%v, want one staged item", added, err)
	}
	if len(filter.staged) != 1 {
		t.Fatalf("staged map after first add has %d items, want 1", len(filter.staged))
	}

	ht := newTestTrie(t)
	if err := ht.UpsertXorFilter("seen", maxXorFilterItems); err != nil {
		t.Fatalf("UpsertXorFilter(max) error = %v", err)
	}
	hval := ht.Get("seen")
	if ht.xorFilters.array[hval.Index].staged != nil {
		t.Fatal("empty trie XOR filter allocated staged map, want lazy nil map")
	}
	if added, err := ht.AddXorFilterChecked("seen", "alpha"); err != nil || added != 1 {
		t.Fatalf("AddXorFilterChecked(first) = %d/%v, want one staged item", added, err)
	}
	if len(ht.xorFilters.array[hval.Index].staged) != 1 {
		t.Fatalf("trie XOR filter staged map after first add has %d items, want 1", len(ht.xorFilters.array[hval.Index].staged))
	}
}

func htUpsertXorFilterForTest(expectedItems uint64) error {
	ht := CreateHatTrie()
	defer ht.Destroy()
	return ht.UpsertXorFilter("bad", expectedItems)
}

func BenchmarkXorFilterLifecyclePhases64(b *testing.B) {
	values := make([]string, 64)
	keys := make([]string, 64)
	for item := range values {
		values[item] = fmt.Sprintf("value-%d", item)
		keys[item] = xorFilterJSONStringKey(values[item])
	}
	sort.Strings(keys)

	b.Run("PlainStringStage", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			filter := xorFilterData{}
			for _, value := range values {
				if _, err := filter.addJSONString(value); err != nil {
					b.Fatal(err)
				}
			}
			benchmarkXorFilterAttemptSink = len(filter.staged)
		}
	})

	b.Run("FingerprintBuild", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
				fingerprints, _, ok := buildXorFilterFingerprints(keys, xorFilterSeed(len(keys), attempt))
				if !ok {
					continue
				}
				benchmarkXorFilterFingerprintsSink = fingerprints
				benchmarkXorFilterAttemptSink = attempt
				break
			}
		}
	})

	filter := xorFilterData{}
	for _, value := range values {
		if _, err := filter.addJSONString(value); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("PendingSnapshot", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			benchmarkXorFilterSnapshotSink = filter.Snapshot()
		}
	})
}

func BenchmarkXorFilterBuildKeyOrderAlternating(b *testing.B) {
	for _, items := range []int{64, 4096, 65536} {
		staged := make(map[string]interface{}, items)
		for idx := 0; idx < items; idx++ {
			key := xorFilterJSONStringKey(fmt.Sprintf("order-%d", idx))
			staged[key] = idx
		}
		b.Run(strconv.Itoa(items), func(b *testing.B) {
			var sortedDuration, unsortedDuration time.Duration
			for iteration := 0; iteration < b.N; iteration++ {
				unsortedFirst := iteration&1 != 0
				for pass := 0; pass < 2; pass++ {
					started := time.Now()
					fingerprints, attempt := benchmarkBuildXorFilterFromStaged(staged, unsortedFirst == (pass == 0))
					if fingerprints == nil {
						b.Fatal("fingerprint build failed")
					}
					benchmarkXorFilterFingerprintsSink = fingerprints
					benchmarkXorFilterAttemptSink = attempt
					if unsortedFirst == (pass == 0) {
						unsortedDuration += time.Since(started)
					} else {
						sortedDuration += time.Since(started)
					}
				}
			}
			b.ReportMetric(float64(sortedDuration.Nanoseconds())/float64(b.N), "sorted-ns/build")
			b.ReportMetric(float64(unsortedDuration.Nanoseconds())/float64(b.N), "unsorted-ns/build")
		})
	}
}

func BenchmarkXorFilterStagedMapBuild(b *testing.B) {
	for _, items := range []int{64, 4096, 65536} {
		staged := make(map[string]interface{}, items)
		for item := 0; item < items; item++ {
			key := xorFilterJSONStringKey(fmt.Sprintf("direct-build-%d", item))
			staged[key] = item
		}
		b.Run(strconv.Itoa(items), func(b *testing.B) {
			b.ReportAllocs()
			for iteration := 0; iteration < b.N; iteration++ {
				filter := xorFilterData{staged: staged, items: uint64(len(staged))}
				if err := filter.Build(); err != nil {
					b.Fatal(err)
				}
				benchmarkXorFilterFingerprintsSink = filter.fingerprints
			}
		})
	}
}

func BenchmarkXorFilterHashedStagedBuildAlternating(b *testing.B) {
	fixtures := []struct {
		name   string
		staged map[string]interface{}
		builds int
	}{
		{
			name: "Retry3",
			staged: map[string]interface{}{
				xorFilterJSONStringKey("retry-45-value-0"): 0,
				xorFilterJSONStringKey("retry-45-value-1"): 1,
				xorFilterJSONStringKey("retry-45-value-2"): 2,
			},
			builds: 4096,
		},
	}
	for _, items := range []int{64, 4096, 65536} {
		staged := make(map[string]interface{}, items)
		for item := 0; item < items; item++ {
			key := xorFilterJSONStringKey(fmt.Sprintf("direct-build-%d", item))
			staged[key] = item
		}
		builds := 4096
		if items >= 4096 {
			builds = 64
		}
		if items >= 65536 {
			builds = 4
		}
		fixtures = append(fixtures, struct {
			name   string
			staged map[string]interface{}
			builds int
		}{name: strconv.Itoa(items), staged: staged, builds: builds})
	}

	for _, fixture := range fixtures {
		b.Run(fixture.name, func(b *testing.B) {
			var candidateDuration, controlDuration time.Duration
			for iteration := 0; iteration < b.N; iteration++ {
				candidateFirst := iteration&1 != 0
				for pass := 0; pass < 2; pass++ {
					started := time.Now()
					for build := 0; build < fixture.builds; build++ {
						var fingerprints []uint8
						var attempt int
						if candidateFirst == (pass == 0) {
							fingerprints, attempt = benchmarkBuildXorFilterHashedFromStaged(fixture.staged)
						} else {
							fingerprints, attempt = benchmarkBuildXorFilterFromStaged(fixture.staged, true)
						}
						if fingerprints == nil {
							b.Fatal("fingerprint build failed")
						}
						benchmarkXorFilterFingerprintsSink = fingerprints
						benchmarkXorFilterAttemptSink = attempt
					}
					duration := time.Since(started)
					if candidateFirst == (pass == 0) {
						candidateDuration += duration
					} else {
						controlDuration += duration
					}
				}
			}
			builds := float64(b.N * fixture.builds)
			b.ReportMetric(float64(candidateDuration.Nanoseconds())/builds, "candidate-ns/build")
			b.ReportMetric(float64(controlDuration.Nanoseconds())/builds, "control-ns/build")
		})
	}
}

func BenchmarkXorFilterHashedStagedBuildAllocations(b *testing.B) {
	for _, items := range []int{64, 4096, 65536} {
		staged := make(map[string]interface{}, items)
		for item := 0; item < items; item++ {
			key := xorFilterJSONStringKey(fmt.Sprintf("direct-build-%d", item))
			staged[key] = item
		}
		for _, implementation := range []struct {
			name string
			run  func() ([]uint8, int)
		}{
			{name: "Control", run: func() ([]uint8, int) { return benchmarkBuildXorFilterFromStaged(staged, true) }},
			{name: "Candidate", run: func() ([]uint8, int) { return benchmarkBuildXorFilterHashedFromStaged(staged) }},
		} {
			b.Run(strconv.Itoa(items)+"/"+implementation.name, func(b *testing.B) {
				b.ReportAllocs()
				for iteration := 0; iteration < b.N; iteration++ {
					fingerprints, attempt := implementation.run()
					if fingerprints == nil {
						b.Fatal("fingerprint build failed")
					}
					benchmarkXorFilterFingerprintsSink = fingerprints
					benchmarkXorFilterAttemptSink = attempt
				}
			})
		}
	}
}

func BenchmarkXorFilterBuildKeyOrderAllocations(b *testing.B) {
	for _, items := range []int{64, 4096, 65536} {
		staged := make(map[string]interface{}, items)
		for idx := 0; idx < items; idx++ {
			key := xorFilterJSONStringKey(fmt.Sprintf("order-%d", idx))
			staged[key] = idx
		}
		for _, benchmark := range []struct {
			name     string
			unsorted bool
		}{
			{name: "Sorted"},
			{name: "Unsorted", unsorted: true},
		} {
			b.Run(strconv.Itoa(items)+"/"+benchmark.name, func(b *testing.B) {
				b.ReportAllocs()
				for iteration := 0; iteration < b.N; iteration++ {
					fingerprints, attempt := benchmarkBuildXorFilterFromStaged(staged, benchmark.unsorted)
					if fingerprints == nil {
						b.Fatal("fingerprint build failed")
					}
					benchmarkXorFilterFingerprintsSink = fingerprints
					benchmarkXorFilterAttemptSink = attempt
				}
			})
		}
	}
}

func benchmarkBuildXorFilterFromStaged(staged map[string]interface{}, unsorted bool) ([]uint8, int) {
	keys := make([]string, 0, len(staged))
	for key := range staged {
		keys = append(keys, key)
	}
	if !unsorted {
		sort.Strings(keys)
	}
	for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
		fingerprints, _, ok := buildXorFilterFingerprints(keys, xorFilterSeed(len(keys), attempt))
		if ok {
			return fingerprints, attempt
		}
	}
	return nil, -1
}

func benchmarkBuildXorFilterHashedFromStaged(staged map[string]interface{}) ([]uint8, int) {
	if len(staged) <= xorFilterInlineBuildHashes {
		var inline [xorFilterInlineBuildHashes]uint64
		baseHashes := inline[:len(staged)]
		index := 0
		for key := range staged {
			baseHashes[index] = bloomFilterFNV64a([]byte(key))
			index++
		}
		return benchmarkBuildXorFilterFromBaseHashes(baseHashes)
	}
	baseHashes := make([]uint64, len(staged))
	index := 0
	for key := range staged {
		baseHashes[index] = bloomFilterFNV64a([]byte(key))
		index++
	}
	return benchmarkBuildXorFilterFromBaseHashes(baseHashes)
}

func benchmarkBuildXorFilterFromBaseHashes(baseHashes []uint64) ([]uint8, int) {
	for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
		fingerprints, _, ok := buildXorFilterFingerprintsFromBaseHashes(baseHashes, xorFilterSeed(len(baseHashes), attempt))
		if ok {
			return fingerprints, attempt
		}
	}
	return nil, -1
}

func BenchmarkXorFilterFingerprintBuild(b *testing.B) {
	for _, fixture := range []struct {
		name  string
		items int
		salt  int
	}{
		{name: "Retry3", items: 3, salt: 45},
		{name: "Items64", items: 64},
		{name: "Items4096", items: 4096},
		{name: "Items65536", items: 65536},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			keys := make([]string, fixture.items)
			for item := range keys {
				keys[item] = xorFilterJSONStringKey(fmt.Sprintf("retry-%d-value-%d", fixture.salt, item))
			}
			sort.Strings(keys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
					fingerprints, _, ok := buildXorFilterFingerprints(keys, xorFilterSeed(len(keys), attempt))
					if !ok {
						continue
					}
					benchmarkXorFilterFingerprintsSink = fingerprints
					benchmarkXorFilterAttemptSink = attempt
					break
				}
			}
		})
	}
}

func BenchmarkXorFilterQueueLayout(b *testing.B) {
	for _, fixture := range []struct {
		name  string
		items int
		salt  int
	}{
		{name: "Retry3", items: 3, salt: 45},
		{name: "Items64", items: 64},
		{name: "Items4096", items: 4096},
		{name: "Items65536", items: 65536},
	} {
		keys := make([]string, fixture.items)
		for item := range keys {
			keys[item] = xorFilterJSONStringKey(fmt.Sprintf("retry-%d-value-%d", fixture.salt, item))
		}
		sort.Strings(keys)
		for _, layout := range []struct {
			name  string
			build func([]string, uint64) ([]uint8, uint32, bool)
		}{
			{name: "SliceQueueControl", build: buildXorFilterFingerprintsSliceQueueControl},
			{name: "LinkedQueue", build: buildXorFilterFingerprints},
		} {
			b.Run(fixture.name+"/"+layout.name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					for attempt := 0; attempt < xorFilterMaxBuildAttempts; attempt++ {
						fingerprints, _, ok := layout.build(keys, xorFilterSeed(len(keys), attempt))
						if !ok {
							continue
						}
						benchmarkXorFilterFingerprintsSink = fingerprints
						benchmarkXorFilterAttemptSink = attempt
						break
					}
				}
			})
		}
	}
}

func buildXorFilterFingerprintsSliceQueueControl(keys []string, seed uint64) ([]uint8, uint32, bool) {
	blockLength := xorFilterBlockLength(uint64(len(keys)))
	if blockLength == 0 {
		return nil, 0, true
	}
	size := int(blockLength) * 3
	slots := make([]xorFilterBuildSlot, size)
	for _, key := range keys {
		hash := xorFilterHashString(key, seed)
		for _, index := range xorFilterIndexes(hash, blockLength) {
			slots[index].count++
			slots[index].xor ^= hash
		}
	}

	queue := make([]uint32, 0, size)
	for index, slot := range slots {
		if slot.count == 1 {
			queue = append(queue, uint32(index))
		}
	}

	order := make([]xorFilterPeel, 0, len(keys))
	for head := 0; head < len(queue); head++ {
		index := queue[head]
		slot := slots[index]
		if slot.count != 1 {
			continue
		}
		hash := slot.xor
		order = append(order, xorFilterPeel{hash: hash, index: index})
		for _, other := range xorFilterIndexes(hash, blockLength) {
			if slots[other].count == 0 {
				continue
			}
			slots[other].count--
			slots[other].xor ^= hash
			if slots[other].count == 1 {
				queue = append(queue, other)
			}
		}
	}
	if len(order) != len(keys) {
		return nil, blockLength, false
	}

	fingerprints := make([]uint8, size)
	for pos := len(order) - 1; pos >= 0; pos-- {
		item := order[pos]
		fingerprint := xorFilterFingerprint(item.hash)
		for _, index := range xorFilterIndexes(item.hash, blockLength) {
			if index == item.index {
				continue
			}
			fingerprint ^= fingerprints[index]
		}
		fingerprints[item.index] = fingerprint
	}
	return fingerprints, blockLength, true
}

func xorFilterMissingValue(t *testing.T, filter xorFilterData) string {
	t.Helper()
	for idx := 0; idx < 10000; idx++ {
		candidate := fmt.Sprintf("missing-%d", idx)
		hit, queryable := filter.Contains(candidate)
		if queryable && !hit {
			return candidate
		}
	}
	t.Fatal("could not find deterministic XOR filter miss")
	return ""
}
