package hatCache

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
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
			clear(s.counters)
			if got != want || !slices.Equal(restored.counters, before) {
				t.Fatal("snapshot or restored counters retained mutable source storage")
			}
		})
	}
}
