package hatCache

import (
	"fmt"
	"slices"
	"testing"
)

func TestBloomFilterSnapshotInterop(t *testing.T) {
	source := newTestTrie(t)
	type expected struct {
		info  BloomFilterInfo
		words []uint64
	}
	want := make(map[string]expected)
	words := func(t *testing.T, ht *HatTrie, key string) []uint64 {
		value := ht.Get(key)
		if !value.IsBloomFilter() {
			t.Fatalf("%s missing or wrong type", key)
		}
		ht.mu.RLock()
		defer ht.mu.RUnlock()
		return slices.Clone(ht.bloomFilters.array[value.Index].filter.RawWords())
	}
	// Cover one, two and three words, plus larger filters with partial tails.
	for _, size := range []uint64{6, 10, 16, 1000, 27500, 110000} {
		for _, populated := range []bool{false, true} {
			key := fmt.Sprintf("bloom-%d-%t", size, populated)
			if err := source.UpsertBloomFilter(key, size, 0.01); err != nil {
				t.Fatal(err)
			}
			if populated && source.AddBloomFilter(key, "alpha", "beta", "alpha") != 2 {
				t.Fatalf("%s insertion count changed", key)
			}
			info, ok := source.BloomFilterInfo(key)
			raw := words(t, source, key)
			if !ok || (populated && (info.Insertions != 2 || info.SetBits == 0)) ||
				(!populated && (info.Insertions != 0 || len(raw) != 0)) {
				t.Fatalf("invalid source %s", key)
			}
			want[key] = expected{info, raw}
		}
	}
	checkSnapshotInterop(t, "BLOOM", source, func(t *testing.T, restored *HatTrie) {
		for key, expected := range want {
			info, ok := restored.BloomFilterInfo(key)
			if !ok || info != expected.info || !slices.Equal(words(t, restored, key), expected.words) {
				t.Fatalf("%s metadata or words differ", key)
			}
			for _, item := range []string{"alpha", "beta", "absent"} {
				if restored.HasBloomFilter(key, item) != source.HasBloomFilter(key, item) {
					t.Fatalf("%s membership differs for %s", key, item)
				}
			}
		}
	})
}
