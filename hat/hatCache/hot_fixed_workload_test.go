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
	var cases []hotFixedWorkload
	for _, original := range entries {
		size, err := snapshotOperationValueSize(snapshotOperation{entry: original})
		if err != nil || size < 2 {
			tb.Fatalf("%s size %d: %v", original.Type, size, err)
		}
		for _, format := range []string{"json", "binary"} {
			encode := func(e snapshotEntry) ([]byte, error) { return json.Marshal(e) }
			if format == "binary" {
				encode = marshalLevelDBEntryBinary
			}
			record, err := encode(original)
			if err != nil {
				tb.Fatal(err)
			}
			entry, err := decodeLevelDBEntryForKey(original.Key, record)
			// Binary timestamps use time.Local. Compare instants without changing the input.
			check := entry
			check.Stats = original.Stats
			if err != nil || !keyStatsPtrEqual(entry.Stats, original.Stats) || !reflect.DeepEqual(check, original) {
				tb.Fatalf("%s/%s record did not round trip: %v", original.Type, format, err)
			}
			for _, limit := range []string{"below", "exact"} {
				policy := DefaultLevelDBHotLoadPolicy()
				policy.MaxValueBytes = size
				if limit == "below" {
					policy.MaxValueBytes--
				}
				for _, backend := range []StorageBackend{"", StorageBackendLevelDB, StorageBackendPebble} {
					path := string(backend)
					if path == "" {
						path = "prepare"
					}
					name := fmt.Sprintf("%s/%s/%s/%s", path, format, original.Type, limit)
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
	var manifest strings.Builder
	for _, w := range hotFixedWorkloads(t) {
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
	const expected = "8f0e5267e670c61385b9f35294cb4342dfed9cc419272a8655d6aecf13272b10"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(manifest.String()))); got != expected {
		t.Fatalf("unexpected hot fixed digest %s", got)
	}
	for _, row := range strings.Split(strings.TrimSpace(manifest.String()), "\n") {
		t.Logf("hot-fixed-input %s", row)
	}
}

func BenchmarkPopulatedHotFixed(b *testing.B) {
	for _, w := range hotFixedWorkloads(b) {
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
