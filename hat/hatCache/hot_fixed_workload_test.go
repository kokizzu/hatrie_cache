package hatCache

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

type hotFixedWorkload struct {
	name            string
	backend         StorageBackend
	now             time.Time
	policy          LevelDBLoadPolicy
	record          []byte
	entry, original snapshotEntry
	cold            bool
}

func hotFixedWorkloads(tb testing.TB) []hotFixedWorkload {
	tb.Helper()
	entries := populatedHotEntries(tb)
	entries = append(entries, snapshotEntry{Key: "s", Type: "string", String: strings.Repeat("control", 32), Stats: entries[0].Stats})
	return hotRecordWorkloads(tb, entries)
}

func hotXorWorkloads(tb testing.TB) []hotFixedWorkload {
	tb.Helper()
	built, staged, _ := hotXorSnapshots(tb)
	filter, err := newXorFilterData(4096)
	if err != nil {
		tb.Fatal(err)
	}
	for i := range 4096 {
		if added, err := filter.Add(fmt.Sprintf("item-%04d", i)); err != nil || !added {
			tb.Fatalf("item %d: added=%t err=%v", i, added, err)
		}
	}
	if err := filter.Build(); err != nil {
		tb.Fatal(err)
	}
	large := filter.Snapshot()
	stats := &KeyStats{Reads: 1000, Hits: 1000, LastHit: time.Unix(1700000000, 0).UTC()}
	return hotRecordWorkloads(tb, []snapshotEntry{
		{Key: "built", Type: "xor_filter", XorFilter: &built, Stats: stats},
		{Key: "large", Type: "xor_filter", XorFilter: &large, Stats: stats},
		{Key: "empty", Type: "xor_filter", XorFilter: &xorFilterSnapshot{Built: true, ExpectedItems: 8}, Stats: stats},
		{Key: "staged", Type: "xor_filter", XorFilter: &staged, Stats: stats},
		{Key: "s", Type: "string", String: strings.Repeat("control", 32), Stats: stats},
	})
}

func hotRecordWorkloads(tb testing.TB, entries []snapshotEntry) []hotFixedWorkload {
	tb.Helper()
	var cases []hotFixedWorkload
	for _, original := range entries {
		label := original.Type
		if original.Type == "xor_filter" {
			label = original.Key
		}
		size, err := snapshotOperationValueSize(snapshotOperation{entry: original})
		if err != nil || (label == "empty" && size != 0) || (label != "empty" && size < 2) {
			tb.Fatalf("%s size %d: %v", label, size, err)
		}
		limits := []string{"below", "exact"}
		if size == 0 {
			limits = []string{"unlimited", "one"}
		}
		for _, format := range []string{"json", "binary"} {
			encode := func(e snapshotEntry) ([]byte, error) { return json.Marshal(e) }
			if format == "binary" {
				encode = marshalLevelDBEntryBinary
			}
			record, err := encode(original)
			if err != nil || levelDBEntryDataIsBinary(record) != (format == "binary") {
				tb.Fatalf("%s/%s unexpected encoding: %v", label, format, err)
			}
			entry, err := decodeLevelDBEntryForKey(original.Key, record)
			// Binary timestamps use time.Local. Compare instants without changing the input.
			check := entry
			check.Stats = original.Stats
			if err != nil || !keyStatsPtrEqual(entry.Stats, original.Stats) || !reflect.DeepEqual(check, original) {
				tb.Fatalf("%s/%s record did not round trip: %v", original.Type, format, err)
			}
			for _, limit := range limits {
				policy := DefaultLevelDBHotLoadPolicy()
				policy.MaxValueBytes = size
				if limit == "below" {
					policy.MaxValueBytes--
				} else if limit == "one" {
					policy.MaxValueBytes = 1
				}
				for _, backend := range []StorageBackend{"", StorageBackendLevelDB, StorageBackendPebble} {
					path := string(backend)
					if path == "" {
						path = "prepare"
					}
					name := fmt.Sprintf("%s/%s/%s/%s", path, format, label, limit)
					cases = append(cases, hotFixedWorkload{name, backend, original.Stats.LastHit.Add(time.Minute),
						policy, record, entry, original, limit == "below"})
				}
			}
		}
	}
	return cases
}

func (w *hotFixedWorkload) load(tb testing.TB, store PersistentStore, timer restoreLoadTimer) {
	tb.Helper()
	target := CreateHatTrie()
	defer target.Destroy()
	target.now = func() time.Time { return w.now }
	if timer != nil {
		timer.StartTimer()
	}
	result, err := store.LoadWithPolicy(target, w.policy)
	if timer != nil {
		timer.StopTimer()
	}
	want := LevelDBLoadResult{KeysLoaded: 1}
	if !w.cold {
		want.ValuesLoaded = 1
	}
	entries := target.Entries(true)
	key := w.original.Key
	if err != nil || result != want || len(entries) != 1 || entries[0].Key != key ||
		entries[0].Value.IsLevelDBReference() != w.cold || target.Get(key).IsLevelDBReference() {
		tb.Fatalf("load %+v, error %v, want %+v and cold=%t", result, err, want, w.cold)
	}
	original := w.original
	original.Stats = nil
	if !reflect.DeepEqual(fixedHotSnapshot(tb, target, key), original) {
		tb.Fatal("hydrated payload changed")
	}
}

func TestHotFixedInputs(t *testing.T) {
	checkHotInputs(t, hotFixedWorkloads(t), "fixed", "8f0e5267e670c61385b9f35294cb4342dfed9cc419272a8655d6aecf13272b10")
}

func TestHotXorInputs(t *testing.T) {
	checkHotInputs(t, hotXorWorkloads(t), "xor", "84c3a501b72b44c234affbb0adb832f5fa00fcb175b816a4b9a42c5b334c51ea")
}

func checkHotInputs(t *testing.T, cases []hotFixedWorkload, kind, expected string) {
	t.Helper()
	var manifest strings.Builder
	for _, w := range cases {
		fmt.Fprintf(&manifest, "%s %d %x %d %t %d %d %d %t\n", w.name, len(w.record), sha256.Sum256(w.record),
			w.now.Unix(), w.policy.HotValuesOnly, w.policy.MaxValueBytes, w.policy.MaxLastHitAge, w.policy.MinHits, w.cold)
		t.Run(w.name, func(t *testing.T) {
			if w.backend != "" {
				w.load(t, hotWorkloadStore(t, w.backend, w.entry.Key, w.record), nil)
				return
			}
			got, active, err := prepareLevelDBLoadEntry(w.entry, w.now, w.policy, true)
			if err != nil || !active || got.reference != w.cold || !reflect.DeepEqual(got.entry, w.entry) {
				t.Fatalf("active=%v ref=%v err=%v", active, got.reference, err)
			}
		})
	}
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(manifest.String()))); got != expected {
		t.Fatalf("unexpected hot %s digest %s", kind, got)
	}
	for _, row := range strings.Split(strings.TrimSpace(manifest.String()), "\n") {
		t.Logf("hot-%s-input %s", kind, row)
	}
}

func BenchmarkPopulatedHotFixed(b *testing.B) {
	benchmarkHotRecords(b, hotFixedWorkloads(b))
}

func BenchmarkHotXor(b *testing.B) {
	benchmarkHotRecords(b, hotXorWorkloads(b))
}

func benchmarkHotRecords(b *testing.B, cases []hotFixedWorkload) {
	for _, w := range cases {
		b.Run(w.name, func(b *testing.B) {
			b.ReportAllocs()
			if w.backend == "" {
				for b.Loop() {
					got, active, err := prepareLevelDBLoadEntry(w.entry, w.now, w.policy, true)
					if err != nil || !active || got.reference != w.cold {
						b.Fatalf("active=%v ref=%v err=%v", active, got.reference, err)
					}
				}
				return
			}
			b.StopTimer()
			store := hotWorkloadStore(b, w.backend, w.entry.Key, w.record)
			b.ResetTimer()
			for range b.N {
				w.load(b, store, b)
			}
		})
	}
}
