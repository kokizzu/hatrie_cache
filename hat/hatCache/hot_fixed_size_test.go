package hatCache

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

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
		size, err := snapshotOperationValueSize(snapshotOperation{entry: entry})
		if err != nil || size < 2 {
			t.Fatalf("%s size %d, error %v", entry.Type, size, err)
		}
		for _, backend := range []StorageBackend{StorageBackendLevelDB, StorageBackendPebble} {
			for _, parts := range []int{0, 8} {
				for _, limit := range []int64{size - 1, size, size + 1} {
					for _, bad := range []bool{false, true} {
						name := fmt.Sprintf("%s/%s/p%d/limit%d/bad%t", entry.Type, backend, parts, limit, bad)
						t.Run(name, func(t *testing.T) {
							checkPopulatedHotLoad(t, entry, backend, parts, size, limit, bad)
						})
					}
				}
			}
		}
	}
}

func checkPopulatedHotLoad(t *testing.T, entry snapshotEntry, backend StorageBackend, parts int, size, limit int64, bad bool) {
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
	entry.Stats = nil
	for i, key := range []string{"a", "b"} {
		if entries[i].Key != key || entries[i].Value.IsLevelDBReference() != (limit < size) {
			t.Fatalf("unexpected initial placement for %q", key)
		}
		entry.Key = key
		if target.Get(key).IsLevelDBReference() || !reflect.DeepEqual(fixedHotSnapshot(t, target, key), entry) {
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
