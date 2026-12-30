package hatCache

import (
	"encoding/base64"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func hotXorSnapshots(t testing.TB) (built, staged, aligned xorFilterSnapshot) {
	t.Helper()
	filter, err := newXorFilterData(8)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := filter.AddOne("alpha", "beta"); err != nil {
		t.Fatal(err)
	}
	staged = filter.Snapshot()
	if err := filter.Build(); err != nil {
		t.Fatal(err)
	}
	built = filter.Snapshot()
	aligned = built
	// Four ignored characters replace a whole quartet without changing
	// the encoded length used for the hot load decision.
	aligned.Fingerprints = built.Fingerprints[:4] + "\r\n\r\n" + built.Fingerprints[8:]
	return built, staged, aligned
}

func TestHotXorSizing(t *testing.T) {
	built, staged, aligned := hotXorSnapshots(t)
	empty := xorFilterSnapshot{Built: true, ExpectedItems: 8}
	raw := built.Fingerprints
	with := func(encoded string) xorFilterSnapshot {
		v := built
		v.Fingerprints = encoded
		return v
	}
	decoded, err := base64.StdEncoding.DecodeString(aligned.Fingerprints)
	if err != nil || int64(len(decoded)) != int64(built.BlockLength)*3-3 {
		t.Fatal("expected one fewer decoded triple")
	}
	invalidStage := staged
	invalidStage.Fingerprints = raw
	now := time.Unix(1700000000, 0).UTC()
	for _, tc := range []struct {
		name  string
		value xorFilterSnapshot
		valid bool
	}{
		{"built", built, true},
		{"empty", empty, true},
		{"staged", staged, true},
		{"aligned", aligned, true},
		{"newline", with(raw + "\r\n"), false},
		{"extra-quartet", with(raw + "\r\n\r\n"), false},
		{"invalid", with("!" + raw[1:]), false},
		{"truncated", with(raw[:len(raw)-1]), false},
		{"padded", with(raw[:len(raw)-1] + "="), false},
		{"invalid-stage", invalidStage, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := snapshotEntry{Type: "xor_filter", Key: "xf", XorFilter: &tc.value,
				Stats: &KeyStats{Reads: 1000, Hits: 1000, LastHit: now}}
			op, wantErr := validateSnapshotEntry(entry)
			if (wantErr == nil) != tc.valid {
				t.Fatalf("unexpected validation result %v", wantErr)
			}
			size, err := snapshotOperationValueSize(snapshotOperation{entry: entry})
			if tc.name == "invalid" && err == nil {
				t.Fatal("standalone sizing accepted corrupt Base64")
			}
			if tc.valid && (err != nil || (tc.value.Built && size != int64(tc.value.BlockLength)*3)) {
				t.Fatalf("unexpected size %d, error %v", size, err)
			}
			for _, limit := range []int64{0, 1, size - 1, size, size + 1, 1024} {
				policy := DefaultLevelDBHotLoadPolicy()
				policy.MaxValueBytes = limit
				got, active, err := prepareLevelDBLoadEntry(entry, now, policy, true)
				if limit < 0 {
					if !reflect.DeepEqual(err, wantErr) || active != tc.valid || (active && !got.reference) {
						t.Fatal("negative cap changed metadata fallback")
					}
					continue
				}
				if !reflect.DeepEqual(err, wantErr) || active != tc.valid {
					t.Fatalf("limit %d active %t error %v, want %v", limit, active, err, wantErr)
				}
				if tc.valid {
					want := levelDBLoadEntry{entry: entry, operation: op, reference: limit > 0 && size > limit}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("unexpected operation or placement for cap %d", limit)
					}
				}
			}
			if tc.valid {
				count := testing.AllocsPerRun(20, func() {
					got, active, err := prepareLevelDBLoadEntry(entry, now, DefaultLevelDBHotLoadPolicy(), true)
					if err != nil || !active || got.reference {
						t.Fatal("unexpected default policy decision")
					}
				})
				t.Logf("xor-size-cost %s %.0f", tc.name, count)
			}
		})
	}
}

func fixedHotSnapshot(tb testing.TB, trie *HatTrie, key string) snapshotEntry {
	tb.Helper()
	if child := trie.localPartitionForKey(key); child != nil {
		trie = child
	}
	for _, entry := range trie.Entries(true) {
		if entry.Key == key {
			trie.mu.Lock()
			defer trie.mu.Unlock()
			out, err := trie.snapshotEntryWithoutStatsLocked(entry)
			if err != nil {
				tb.Fatal(err)
			}
			return out
		}
	}
	tb.Fatalf("missing %q", key)
	return snapshotEntry{}
}

func populatedHotEntries(tb testing.TB) []snapshotEntry {
	tb.Helper()
	trie := CreateHatTrie()
	defer trie.Destroy()
	for _, err := range []error{trie.UpsertBloomFilter("bf", 128, 0.01), trie.UpsertCountMinSketch("cms", 128, 4),
		trie.UpsertHyperLogLog("hll", 11), trie.UpsertCuckooFilter("cf", 128, 0.01)} {
		if err != nil {
			tb.Fatal(err)
		}
	}
	trie.AddBloomFilter("bf", "sample")
	trie.IncrementCountMinSketch("cms", "sample", 7)
	trie.AddHyperLogLog("hll", "sample")
	trie.AddCuckooFilter("cf", "sample")
	var entries []snapshotEntry
	for _, key := range []string{"bf", "cms", "hll", "cf"} {
		entry := fixedHotSnapshot(tb, trie, key)
		entry.Stats = &KeyStats{Reads: 1000, Hits: 1000, LastHit: time.Unix(1700000000, 0).UTC()}
		entries = append(entries, entry)
	}
	return entries
}

// Keep the bytes intact but contradict their population metadata.
func inconsistentHotEntry(entry snapshotEntry) snapshotEntry {
	entry.Key = "z"
	switch entry.Type {
	case "bloom_filter":
		v := *entry.BloomFilter
		v.Insertions = 0
		entry.BloomFilter = &v
	case "count_min_sketch":
		v := *entry.CountMinSketch
		v.TotalCount = 0
		entry.CountMinSketch = &v
	case "hyperloglog":
		v := *entry.HyperLogLog
		v.Observations = 0
		entry.HyperLogLog = &v
	case "cuckoo_filter":
		v := *entry.CuckooFilter
		v.Count = 0
		entry.CuckooFilter = &v
	case "xor_filter":
		v := *entry.XorFilter
		v.Items = 0
		if entry.XorFilter.Items == 0 {
			v.Items = 1
		}
		entry.XorFilter = &v
	}
	return entry
}

func TestPopulatedHotFixedCosts(t *testing.T) {
	for _, entry := range populatedHotEntries(t) {
		policy := DefaultLevelDBHotLoadPolicy()
		policy.MaxValueBytes = 1 << 20
		count := testing.AllocsPerRun(20, func() {
			got, active, err := prepareLevelDBLoadEntry(entry, entry.Stats.LastHit, policy, true)
			if !active || err != nil || got.reference {
				t.Fatalf("unexpected populated load decision for %s", entry.Type)
			}
		})
		t.Logf("fixed-size-cost %s populated %.0f", entry.Type, count)
	}
}

func TestPopulatedHotFixedLoad(t *testing.T) {
	for _, entry := range populatedHotEntries(t) {
		checkHotLoadBoundaries(t, entry.Type, entry, entry)
	}
}

func TestHotXorLoad(t *testing.T) {
	built, staged, aligned := hotXorSnapshots(t)
	for _, tc := range []struct {
		name  string
		value xorFilterSnapshot
	}{
		{"built", built},
		{"staged", staged},
		{"aligned", aligned},
		{"empty", xorFilterSnapshot{Built: true, ExpectedItems: 8}},
	} {
		entry := snapshotEntry{Type: "xor_filter", XorFilter: &tc.value,
			Stats: &KeyStats{Reads: 1000, Hits: 1000, LastHit: time.Unix(1700000000, 0).UTC()}}
		want := entry
		if tc.name == "aligned" {
			// Hydration re-encodes only the bytes present after CRLF removal.
			v := built
			v.Fingerprints = built.Fingerprints[:4] + built.Fingerprints[8:]
			want.XorFilter = &v
		}
		checkHotLoadBoundaries(t, tc.name, entry, want)
	}
}

func checkHotLoadBoundaries(t *testing.T, label string, entry, hydrated snapshotEntry) {
	t.Helper()
	size, err := snapshotOperationValueSize(snapshotOperation{entry: entry})
	if err != nil || (size < 2 && label != "empty") || (label == "empty" && size != 0) {
		t.Fatalf("%s size %d, error %v", label, size, err)
	}
	limits := []int64{size - 1, size, size + 1}
	if size == 0 {
		limits = []int64{0, 1}
	}
	for _, backend := range []StorageBackend{StorageBackendLevelDB, StorageBackendPebble} {
		for _, parts := range []int{0, 8} {
			for _, limit := range limits {
				for _, bad := range []bool{false, true} {
					name := fmt.Sprintf("%s/%s/p%d/limit%d/bad%t", label, backend, parts, limit, bad)
					t.Run(name, func(t *testing.T) {
						checkPopulatedHotLoad(t, entry, hydrated, backend, parts, size, limit, bad)
					})
				}
			}
		}
	}
}

func checkPopulatedHotLoad(t *testing.T, entry, hydrated snapshotEntry, backend StorageBackend, parts int, size, limit int64, bad bool) {
	store, err := OpenPersistentStoreWithFormat(t.TempDir(), backend, DefaultStorageFormat)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	target := newTestTrie(t)
	if parts > 0 {
		if err := target.ConfigureLocalPartitions(parts); err != nil {
			t.Fatal(err)
		}
	}
	target.UpsertString("a", "original")
	target.UpsertString("stale", "keep")
	for _, key := range []string{"a", "b"} {
		entry.Key = key
		seedHotByteRecord(t, store, entry)
	}
	if bad {
		seedHotByteRecord(t, store, inconsistentHotEntry(entry))
	}
	result, err := store.LoadWithPolicy(target, LevelDBLoadPolicy{HotValuesOnly: true, MinHits: 1000, MaxValueBytes: limit})
	if bad {
		_, want := validateSnapshotEntry(inconsistentHotEntry(entry))
		if want == nil || !reflect.DeepEqual(err, want) || result != (LevelDBLoadResult{}) {
			t.Fatalf("got %+v, %T %v, want zero and %T %v", result, err, err, want, want)
		}
		if target.Size() != 2 || target.GetString("a") != "original" || target.GetString("stale") != "keep" ||
			target.Exists("b") || target.Exists("z") {
			t.Fatal("rollback changed the target")
		}
		return
	}
	want := LevelDBLoadResult{KeysLoaded: 2}
	if limit >= size {
		want.ValuesLoaded = 2
	}
	entries := target.Entries(true)
	if result != want || err != nil || len(entries) != 2 || target.Exists("stale") {
		t.Fatalf("load %+v, %v, want %+v and two fresh keys", result, err, want)
	}
	hydrated.Stats = nil
	for i, key := range []string{"a", "b"} {
		if entries[i].Key != key || entries[i].Value.IsLevelDBReference() != (limit < size) {
			t.Fatalf("unexpected initial placement for %q", key)
		}
		hydrated.Key = key
		if target.Get(key).IsLevelDBReference() || !reflect.DeepEqual(fixedHotSnapshot(t, target, key), hydrated) {
			t.Fatalf("hydrated %q differs from original", key)
		}
	}
}

func TestHotFixedSizing(t *testing.T) {
	now := time.Unix(5000, 0)
	for _, entry := range benchmarkFixedBinaryEntries() {
		var field *string
		switch entry.Type {
		case "bloom_filter":
			field = &entry.BloomFilter.Bits
		case "count_min_sketch":
			field = &entry.CountMinSketch.Counters
		case "hyperloglog":
			field = &entry.HyperLogLog.Registers
		case "cuckoo_filter":
			field = &entry.CuckooFilter.Fingerprints
		default:
			continue
		}
		entry.Stats = &KeyStats{Reads: 1000, Hits: 1000, LastHit: now}
		original := *field
		size, ok := base64DecodedSize(original)
		if !ok || size <= 1 {
			t.Fatal("invalid fixed fixture")
		}
		// The unused low bits of the last sextet may be nonzero in
		// standard (non-strict) Base64 without changing the payload.
		body := strings.TrimRight(original, "=")
		padBits := body[:len(body)-1] + "B" + original[len(body):]
		for _, tc := range []struct {
			name, value string
			valid       bool
		}{
			{"zero", original, true},
			{"omitted", "", true},
			{"padding-bits", padBits, true},
			{"newline", original[:8] + "\r\n" + original[8:], false},
			{"two-newlines", original[:8] + "\r\n\r\n" + original[8:], false},
			{"invalid", original[:8] + "!" + original[9:], false},
			{"truncated", original[:len(original)-1], false},
		} {
			*field = tc.value
			t.Run(entry.Type+"/"+tc.name, func(t *testing.T) {
				op, wantErr := validateSnapshotEntry(entry)
				if (wantErr == nil) != tc.valid {
					t.Fatalf("unexpected validation result %v", wantErr)
				}
				if tc.name == "invalid" {
					if _, err := snapshotOperationValueSize(snapshotOperation{entry: entry}); err == nil {
						t.Fatal("standalone size check accepted malformed data")
					}
				}
				for _, limit := range []int64{0, size - 1, size, size + 1, 1024} {
					policy := DefaultLevelDBHotLoadPolicy()
					policy.MaxValueBytes = limit
					got, active, err := prepareLevelDBLoadEntry(entry, now, policy, true)
					if !reflect.DeepEqual(err, wantErr) || active != tc.valid {
						t.Fatalf("limit=%d active=%v err=%T %v, want %T %v", limit, active, err, err, wantErr, wantErr)
					}
					if tc.valid {
						want := levelDBLoadEntry{entry: entry, operation: op, reference: !levelDBShouldHotLoad(op, now, policy)}
						if !reflect.DeepEqual(got, want) {
							t.Fatalf("limit=%d changed load decision or operation", limit)
						}
					}
				}
				if tc.name == "zero" || tc.name == "omitted" {
					count := testing.AllocsPerRun(20, func() {
						got, active, err := prepareLevelDBLoadEntry(entry, now, DefaultLevelDBHotLoadPolicy(), true)
						if !active || err != nil || got.reference {
							t.Fatal("unexpected default policy decision")
						}
					})
					t.Logf("fixed-size-cost %s %s %.0f", entry.Type, tc.name, count)
				}
			})
		}
	}
}
