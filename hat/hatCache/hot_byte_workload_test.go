package hatCache

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

type hotByteWorkload struct {
	name    string
	backend StorageBackend
	size    int
	binary  bool
	policy  LevelDBLoadPolicy
}

func hotByteWorkloads() []hotByteWorkload {
	var cases []hotByteWorkload
	for _, size := range []int{31, 65536, 65537, 262144} {
		for _, format := range []string{"json", "binary"} {
			for _, limit := range []string{"default", "exact"} {
				policy := DefaultLevelDBHotLoadPolicy()
				if limit == "exact" {
					policy.MaxValueBytes = int64(size)
				}
				for _, backend := range []StorageBackend{"", StorageBackendLevelDB, StorageBackendPebble} {
					path := string(backend)
					if path == "" {
						path = "prepare"
					}
					name := fmt.Sprintf("%s/%s/%d/%s", path, format, size, limit)
					cases = append(cases, hotByteWorkload{name, backend, size, format == "binary", policy})
				}
			}
		}
	}
	return cases
}

type hotByteFixture struct {
	hotByteWorkload
	now     time.Time
	payload []byte
	record  []byte
	entry   snapshotEntry
	cold    bool
}

func (w hotByteWorkload) fixture(tb testing.TB) hotByteFixture {
	tb.Helper()
	now := time.Unix(1700000000, 0).UTC()
	payload := testPayload(w.size)
	entry := snapshotEntry{Key: "v", Type: "bytes", Bytes: base64.StdEncoding.EncodeToString(payload),
		Stats: &KeyStats{Reads: 1000, Hits: 1000, LastHit: now.Add(-time.Minute)}}
	encode := func(e snapshotEntry) ([]byte, error) { return json.Marshal(e) }
	if w.binary {
		encode = marshalLevelDBEntryBinary
	}
	record, err := encode(entry)
	if err != nil {
		tb.Fatal(err)
	}
	decoded, err := decodeLevelDBEntryForKey(entry.Key, record)
	if err != nil || (decoded.rawBytes != nil) != w.binary || (w.binary && !bytes.Equal(decoded.rawBytes, payload)) ||
		(!w.binary && decoded.Bytes != entry.Bytes) {
		tb.Fatalf("unexpected record representation or decode error %v", err)
	}
	return hotByteFixture{w, now, payload, record, decoded, int64(w.size) > w.policy.MaxValueBytes}
}

func (f *hotByteFixture) store(tb testing.TB) PersistentStore {
	tb.Helper()
	return hotWorkloadStore(tb, f.backend, f.entry.Key, f.record)
}

func hotWorkloadStore(tb testing.TB, backend StorageBackend, key string, record []byte) PersistentStore {
	tb.Helper()
	store, err := OpenPersistentStoreWithFormat(tb.TempDir(), backend, DefaultStorageFormat)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Error(err)
		}
	})
	putHotByteRecord(tb, store, key, record)
	return store
}

func (f *hotByteFixture) load(tb testing.TB, store PersistentStore, timer restoreLoadTimer) {
	tb.Helper()
	target := CreateHatTrie()
	defer target.Destroy()
	target.now = func() time.Time { return f.now }
	if timer != nil {
		timer.StartTimer()
	}
	result, err := store.LoadWithPolicy(target, f.policy)
	if timer != nil {
		timer.StopTimer()
	}
	want := LevelDBLoadResult{KeysLoaded: 1}
	if !f.cold {
		want.ValuesLoaded = 1
	}
	entries := target.Entries(true)
	if err != nil || result != want || len(entries) != 1 || entries[0].Key != f.entry.Key ||
		entries[0].Value.IsLevelDBReference() != f.cold || !bytes.Equal(target.GetBytes(f.entry.Key), f.payload) {
		tb.Fatalf("unexpected load %+v, error %v, want %+v and exact contents", result, err, want)
	}
}

func TestHotByteInputs(t *testing.T) {
	var manifest strings.Builder
	for _, w := range hotByteWorkloads() {
		f := w.fixture(t)
		fmt.Fprintf(&manifest, "%s %d %x %x %d %t %d %d %d %t\n", w.name, len(f.record), sha256.Sum256(f.record),
			sha256.Sum256(f.payload), f.now.Unix(), f.policy.HotValuesOnly, f.policy.MaxValueBytes,
			f.policy.MaxLastHitAge, f.policy.MinHits, f.cold)
		t.Run(w.name, func(t *testing.T) {
			if w.backend != "" {
				f.load(t, f.store(t), nil)
				return
			}
			got, active, err := prepareLevelDBLoadEntry(f.entry, f.now, f.policy, true)
			if err != nil || !active || got.reference != f.cold {
				t.Fatalf("active=%v ref=%v err=%v", active, got.reference, err)
			}
			if !f.cold {
				if !w.binary && w.size > DiskBytesThreshold {
					if got.operation.bytes != nil || got.operation.entry.Bytes != f.entry.Bytes {
						t.Fatal("lost streamed bytes")
					}
				} else if !bytes.Equal(got.operation.bytes, f.payload) {
					t.Fatal("materialized bytes differ")
				}
			}
		})
	}
	const expected = "29eec0b16a4bdaa2ef46e41977f3e8cb77818dac278b012e87e1640526e8f518"
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(manifest.String()))); got != expected {
		t.Fatalf("unexpected hot byte digest %s", got)
	}
	for _, row := range strings.Split(strings.TrimSpace(manifest.String()), "\n") {
		t.Logf("hot-byte-input %s", row)
	}
}

func BenchmarkStreamedHotBytes(b *testing.B) {
	for _, w := range hotByteWorkloads() {
		b.Run(w.name, func(b *testing.B) {
			f := w.fixture(b)
			b.ReportAllocs()
			if w.backend == "" {
				for b.Loop() {
					got, active, err := prepareLevelDBLoadEntry(f.entry, f.now, f.policy, true)
					if err != nil || !active || got.reference != f.cold {
						b.Fatalf("unexpected preparation active=%v ref=%v err=%v", active, got.reference, err)
					}
				}
				return
			}
			b.StopTimer()
			store := f.store(b)
			b.ResetTimer()
			for range b.N {
				f.load(b, store, b)
			}
		})
	}
}
