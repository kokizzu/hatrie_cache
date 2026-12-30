package hatCache

import (
	"fmt"
	"slices"
	"testing"
)

func TestCountMinSketchSnapshotInterop(t *testing.T) {
	source := newTestTrie(t)
	type expected struct {
		info     CountMinSketchInfo
		counters []uint32
	}
	want := make(map[string]expected)
	counters := func(t *testing.T, ht *HatTrie, key string) []uint32 {
		value := ht.Get(key)
		if !value.IsCountMinSketch() {
			t.Fatalf("%s missing or wrong type", key)
		}
		ht.mu.RLock()
		defer ht.mu.RUnlock()
		return slices.Clone(ht.countMinSketches.array[value.Index].counters)
	}
	for _, width := range []uint64{1, 2, 3, 191, 192, 193, 2048, 8193, maxCountMinSketchCounters} {
		depth := uint8(1)
		if width == 2048 || width == 8193 {
			depth = 4
		}
		states := []string{"populated", "saturated"}
		if width == maxCountMinSketchCounters {
			states = []string{"lazy"}
		}
		for _, state := range states {
			key := fmt.Sprintf("cms-%dx%d-%s", width, depth, state)
			if err := source.UpsertCountMinSketch(key, width, depth); err != nil {
				t.Fatal(err)
			}
			if state != "lazy" {
				source.IncrementCountMinSketch(key, "first", 0x01020304)
			}
			if state == "saturated" {
				source.IncrementCountMinSketch(key, "second", maxCountMinSketchCounter)
				source.IncrementCountMinSketch(key, "second", 1)
			}
			info, ok := source.CountMinSketchInfo(key)
			raw := counters(t, source, key)
			if !ok || info.Width != width || info.Depth != depth ||
				(state == "lazy" && (len(raw) != 0 || info.TotalCount != 0)) ||
				(state == "populated" && info.TotalCount != 0x01020304) ||
				(state == "saturated" && info.SaturatedCounters == 0) {
				t.Fatalf("invalid source %s", key)
			}
			want[key] = expected{info, raw}
		}
	}
	checkSnapshotInterop(t, "CMS", source, func(t *testing.T, restored *HatTrie) {
		for key, expected := range want {
			info, ok := restored.CountMinSketchInfo(key)
			if !ok || info != expected.info || !slices.Equal(counters(t, restored, key), expected.counters) {
				t.Fatalf("%s metadata or counters differ", key)
			}
			for _, item := range []string{"first", "second", "absent"} {
				before, found := source.EstimateCountMinSketch(key, item)
				after, ok := restored.EstimateCountMinSketch(key, item)
				if !found || !ok || before != after {
					t.Fatalf("%s estimate differs for %s", key, item)
				}
			}
		}
	})
}
