package hatCache

import (
	"encoding/base64"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestCuckooSnapshotRetention(t *testing.T) {
	trie := CreateHatTrie()
	const key = "retained"
	if err := trie.UpsertCuckooFilter(key, 1024, 0.001); err != nil {
		trie.Destroy()
		t.Fatal(err)
	}
	t.Cleanup(trie.Destroy)
	if n, err := trie.AddCuckooFilterChecked(key, "seed"); err != nil || n != 1 {
		t.Fatalf("seed added %d: %v", n, err)
	}
	capture := func(t *testing.T) cuckooFilterSnapshot {
		t.Helper()
		s := fixedHotSnapshot(t, trie, key).CuckooFilter
		if s == nil || s.Count == 0 || s.Fingerprints == "" {
			t.Fatal("missing populated snapshot")
		}
		return *s
	}
	clone := func(s cuckooFilterSnapshot) cuckooFilterSnapshot {
		s.Fingerprints = strings.Clone(s.Fingerprints)
		return s
	}
	first := capture(t)
	want := clone(first)
	const readers = 4
	var saved, copies [readers][32]cuckooFilterSnapshot
	t.Run("concurrent", func(t *testing.T) {
		for i := range readers {
			t.Run("reader", func(t *testing.T) {
				t.Parallel()
				for j := range saved[i] {
					s := capture(t)
					saved[i][j], copies[i][j] = s, clone(s)
					if first != want || saved[i][0] != copies[i][0] {
						t.Fatal("earlier snapshot mutated")
					}
				}
			})
		}
		t.Run("writer", func(t *testing.T) {
			t.Parallel()
			for i := range 128 {
				if _, err := trie.AddCuckooFilterChecked(key, i); err != nil {
					t.Fatal(err)
				}
			}
		})
	})
	last := capture(t)
	if last.Count <= first.Count || last.Fingerprints == want.Fingerprints {
		t.Fatal("live filter did not change")
	}
	if err := trie.UpsertCuckooFilter(key, 64, 0.01); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	if first != want || saved != copies {
		t.Fatal("retained snapshot changed after replacement")
	}
	for _, row := range saved {
		for _, s := range row {
			data, err := newCuckooFilterDataFromSnapshot(s)
			if err != nil || data.Snapshot() != s {
				t.Fatalf("retained snapshot failed round trip: %v", err)
			}
		}
	}
}

func TestCuckooSnapshotWire(t *testing.T) {
	for _, tc := range []struct {
		name    string
		buckets uint64
		bits    uint8
		stride  int
	}{
		{"omitted", 2, 12, 0}, {"zero", 2, 12, -1}, {"tiny", 2, 12, 1}, {"padded", 4, 16, 2},
		{"dense", 64, 16, 1}, {"sparse", 64, 12, 19}, {"large", 8192, 16, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := cuckooFilterData{bucketCount: tc.buckets, fingerprintBits: tc.bits}
			if tc.stride != 0 {
				f.fingerprints = make([]uint16, 4*tc.buckets)
			}
			raw := make([]byte, len(f.fingerprints)*2)
			for i := range f.fingerprints {
				if tc.stride > 0 && i%tc.stride == 0 {
					v := uint16(1 + (i*257+0xabc)%((1<<tc.bits)-1))
					f.fingerprints[i] = v
					f.count++
					raw[i*2], raw[i*2+1] = byte(v), byte(v>>8)
				}
			}
			want := cuckooFilterSnapshot{BucketCount: tc.buckets, BucketSize: 4, FingerprintBits: tc.bits, Count: f.count, Fingerprints: base64.StdEncoding.EncodeToString(raw)}
			got := f.Snapshot()
			if got != want {
				t.Fatal("snapshot differs from independent little-endian reference")
			}
			restored, err := newCuckooFilterDataFromSnapshot(got)
			expected := f
			if f.count == 0 {
				expected.fingerprints = nil
			}
			if err != nil || !reflect.DeepEqual(restored, expected) {
				t.Fatalf("round trip failed: %v", err)
			}
			var held cuckooFilterSnapshot
			allocs := testing.AllocsPerRun(30, func() { held = f.Snapshot() })
			for i := range f.fingerprints {
				f.fingerprints[i] ^= 1
			}
			if len(f.fingerprints) > 0 && f.Snapshot() == got {
				t.Fatal("source mutation not observed")
			}
			runtime.GC()
			if got != want || held != want {
				t.Fatal("snapshot changed after mutation or collection")
			}
			t.Logf("cuckoo-wire-cost %s %.0f", tc.name, allocs)
		})
	}
}
