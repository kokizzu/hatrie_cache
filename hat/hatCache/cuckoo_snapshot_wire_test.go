package hatCache

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kpango/fastime"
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

type cuckooSnapshotShape struct {
	name    string
	buckets uint64
	bits    uint8
	stride  int
}

func cuckooSnapshotShapes() []cuckooSnapshotShape {
	return []cuckooSnapshotShape{
		{"omitted", 2, 12, 0}, {"zero", 2, 12, -1}, {"tiny", 2, 12, 1}, {"padded", 4, 16, 2},
		{"dense", 64, 16, 1}, {"sparse", 64, 12, 19}, {"large", 8192, 16, 3},
	}
}

func (tc cuckooSnapshotShape) fixture() (cuckooFilterData, cuckooFilterSnapshot, []byte) {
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
	return f, want, raw
}

func TestCuckooSnapshotInputs(t *testing.T) {
	var manifest strings.Builder
	for _, tc := range cuckooSnapshotShapes() {
		f, want, raw := tc.fixture()
		source := slices.Clone(f.fingerprints)
		for i := range 7 {
			if f.Snapshot() != want || !slices.Equal(source, f.fingerprints) {
				t.Fatalf("%s call %d changed input or output", tc.name, i)
			}
		}
		fmt.Fprintf(&manifest, "%s 7 %d %d %d %d %d %x %x\n", tc.name, want.BucketCount,
			want.BucketSize, want.FingerprintBits, want.Count, len(raw), sha256.Sum256(raw),
			sha256.Sum256([]byte(want.Fingerprints)))
	}
	checkHotManifest(t, manifest.String(), "cuckoo-owned", "2975434e4fd15692a5fe8bd74e9223edcc6db94447bce7692a292ee91d33552c")
}

func BenchmarkCuckooSnapshot(b *testing.B) {
	for _, tc := range cuckooSnapshotShapes() {
		b.Run(tc.name, func(b *testing.B) {
			f, want, _ := tc.fixture()
			source := slices.Clone(f.fingerprints)
			if f.Snapshot() != want {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			var got cuckooFilterSnapshot
			for b.Loop() {
				got = f.Snapshot()
			}
			if got != want || !slices.Equal(source, f.fingerprints) {
				b.Fatal("snapshot or input mismatch")
			}
		})
	}
}

func isolateSnapshotHeap(t *testing.T, family string) bool {
	t.Helper()
	measure := os.Getenv("HATRIE_"+family+"_HEAP") == "isolated"
	if measure {
		// This mode runs only the clock-independent writer in its own process.
		if runtime.GOMAXPROCS(0) != 1 || !fastime.IsDaemonRunning() {
			t.Fatal("expected one P and the default timer")
		}
		fastime.Stop()
		t.Cleanup(func() {
			fastime.StartTimerD(context.Background(), 5*time.Millisecond)
			if !fastime.IsDaemonRunning() {
				t.Fatal("timer restart failed")
			}
			t.Log(family, "timer restored")
		})
		if fastime.IsDaemonRunning() {
			t.Fatal("timer stop failed")
		}
	}
	return measure
}

func TestCuckooSnapshotWire(t *testing.T) {
	measure := isolateSnapshotHeap(t, "CUCKOO")
	for _, tc := range cuckooSnapshotShapes() {
		t.Run(tc.name, func(t *testing.T) {
			f, want, _ := tc.fixture()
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
			if measure {
				source := slices.Clone(f.fingerprints)
				checkSnapshotHeap(t, "cuckoo", tc.name, f.Snapshot, func(s cuckooFilterSnapshot) bool {
					return s == want && slices.Equal(source, f.fingerprints)
				})
				return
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

func checkSnapshotHeap[S any](t *testing.T, family, name string, snapshot func() S, valid func(S) bool) {
	t.Helper()
	var before, after runtime.MemStats
	var results [10]S
	var counts, allocated [6]uint64
	for batch := range counts {
		if !valid(snapshot()) {
			t.Fatal("warmup changed snapshot")
		}
		runtime.ReadMemStats(&before)
		for i := range results {
			results[i] = snapshot()
		}
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC || fastime.IsDaemonRunning() {
			t.Fatalf("GC or timer active during batch %d", batch)
		}
		counts[batch] = after.Mallocs - before.Mallocs
		allocated[batch] = after.TotalAlloc - before.TotalAlloc
		for i, result := range results {
			if !valid(result) {
				t.Fatalf("snapshot changed in batch %d, call %d", batch, i)
			}
		}
	}
	for i := range counts {
		if counts[i] != counts[0] || allocated[i] != allocated[0] {
			t.Fatalf("unstable batches: allocations %v bytes %v", counts, allocated)
		}
	}
	t.Logf("%s-heap %s batches=%d calls=%d allocs=%d bytes=%d", family, name, len(counts), len(results), counts[0], allocated[0])
}
