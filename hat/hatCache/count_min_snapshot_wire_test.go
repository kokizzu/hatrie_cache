package hatCache

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"slices"
	"testing"
)

func TestCountMinSketchSnapshotWire(t *testing.T) {
	// Exercise all padding lengths around a 768-byte block, plus the
	// default shape, multiple blocks, saturation and lazy storage.
	for _, shape := range []struct {
		width uint64
		depth uint8
	}{
		{1, 1}, {2, 1}, {3, 1}, {191, 1}, {192, 1}, {193, 1},
		{2048, 4}, {8193, 4}, {maxCountMinSketchCounters, 1},
	} {
		t.Run(fmt.Sprintf("%dx%d", shape.width, shape.depth), func(t *testing.T) {
			s, err := NewCountMinSketch(shape.width, shape.depth)
			if err != nil {
				t.Fatal(err)
			}
			if shape.width != maxCountMinSketchCounters {
				s.Add("first", 0x01020304)
				s.Add("second", maxCountMinSketchCounter)
				s.Add("second", 1)
			}
			before := slices.Clone(s.counters)
			raw := make([]byte, 0, 4*len(before))
			for _, counter := range before {
				raw = binary.LittleEndian.AppendUint32(raw, counter)
			}
			want := CountMinSketchSnapshot{
				Width: shape.width, Depth: shape.depth, TotalCount: s.total,
				Counters: base64.StdEncoding.EncodeToString(raw),
			}
			got := s.Snapshot()
			if got != want || !slices.Equal(s.counters, before) {
				t.Fatal("snapshot changed wire bytes, metadata or source counters")
			}
			restored, err := NewCountMinSketchFromSnapshot(got)
			if err != nil || !slices.Equal(restored.counters, before) || restored.total != want.TotalCount {
				t.Fatalf("snapshot did not round trip: %v", err)
			}
			if os.Getenv("HATRIE_RPD215_ALLOC") == "1" {
				checkCountMinSnapshotAllocations(t, s, want)
				if !slices.Equal(s.counters, before) {
					t.Fatal("allocation checks mutated source counters")
				}
			}
			clear(s.counters)
			if got != want || !slices.Equal(restored.counters, before) {
				t.Fatal("snapshot or restored counters retained mutable source storage")
			}
		})
	}
}

func checkCountMinSnapshotAllocations(t *testing.T, s CountMinSketch, want CountMinSketchSnapshot) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("RPD215 requires one P")
	}
	// Keep all ten outputs live and use raw deltas. Integer averaging
	// would hide an extra allocation in a single call.
	var results [10]CountMinSketchSnapshot
	var before, after runtime.MemStats
	var counts, bytes [6]uint64
	for arm := range counts {
		if s.Snapshot() != want {
			t.Fatal("warmup changed snapshot")
		}
		runtime.ReadMemStats(&before)
		for i := range results {
			results[i] = s.Snapshot()
		}
		runtime.ReadMemStats(&after)
		counts[arm] = after.Mallocs - before.Mallocs
		bytes[arm] = after.TotalAlloc - before.TotalAlloc
		for i, got := range results {
			if got != want {
				t.Fatalf("arm %d call %d changed snapshot", arm, i)
			}
		}
	}
	t.Logf("RPD215 shape=%dx%d calls=%d allocations=%v bytes=%v", s.width, s.depth, len(results), counts, bytes)
	for arm, count := range counts {
		if count != counts[0] {
			t.Fatalf("pair %d arm %d unstable allocation count", arm/2+1, arm%2+1)
		}
	}
}
