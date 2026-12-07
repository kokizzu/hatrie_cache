package hatDataStructure

import (
	"math/bits"
	"math/rand"
	"reflect"
	"testing"
)

func tr026DenseContainerIntersectPrototype[K comparable](index *BitmapIndex[K], keys ...K) RoaringBitmap {
	fallback := func() RoaringBitmap { return index.Intersect(keys...) }
	if index == nil || index.buckets == nil || len(keys) < 2 {
		return fallback()
	}

	bitmaps := make([]RoaringBitmap, len(keys))
	smallestIndex := 0
	for idx, key := range keys {
		bitmap, ok := index.buckets[key]
		if !ok {
			return fallback()
		}
		bitmaps[idx] = bitmap
		if idx > 0 && bitmap.Count() < bitmaps[smallestIndex].Count() {
			smallestIndex = idx
		}
	}

	smallest := bitmaps[smallestIndex]
	if smallest.Count() <= uint64(roaringBitmapArrayMaxSize) {
		return fallback()
	}
	for _, bitmap := range bitmaps {
		if len(bitmap.containers) == 0 {
			return fallback()
		}
		for idx := range bitmap.containers {
			if !bitmap.containers[idx].isBitmap() {
				return fallback()
			}
		}
	}

	result := RoaringBitmap{containers: make([]roaringBitmapContainer, 0, len(smallest.containers))}
	for _, seed := range smallest.containers {
		var words [roaringBitmapBitmapWords]uint64
		copy(words[:], seed.bits[:])
		present := true
		for idx, bitmap := range bitmaps {
			if idx == smallestIndex {
				continue
			}
			containerIndex, found := bitmap.findContainer(seed.key)
			if !found {
				present = false
				break
			}
			other := bitmap.containers[containerIndex]
			for wordIndex := range words {
				words[wordIndex] &= other.bits[wordIndex]
			}
		}
		if !present {
			continue
		}

		var cardinality uint32
		for _, word := range words {
			cardinality += uint32(bits.OnesCount64(word))
		}
		if cardinality == 0 {
			continue
		}

		container := roaringBitmapContainer{key: seed.key, cardinality: cardinality}
		if cardinality > roaringBitmapArrayMaxSize {
			container.bits = new([roaringBitmapBitmapWords]uint64)
			copy(container.bits[:], words[:])
		} else {
			container.values = make([]uint16, 0, int(cardinality))
			for wordIndex, word := range words {
				for word != 0 {
					value := wordIndex*64 + bits.TrailingZeros64(word)
					container.values = append(container.values, uint16(value))
					word &= word - 1
				}
			}
		}
		result.containers = append(result.containers, container)
		result.count += uint64(cardinality)
	}
	return result
}

func tr026RowWiseIntersectionReference[K comparable](index *BitmapIndex[K], keys ...K) RoaringBitmap {
	result := NewRoaringBitmap()
	if index == nil || index.buckets == nil || len(keys) == 0 {
		return result
	}
	smallest, ok := index.buckets[keys[0]]
	if !ok {
		return result
	}
	for _, key := range keys[1:] {
		candidate, found := index.buckets[key]
		if !found {
			return result
		}
		if candidate.Count() < smallest.Count() {
			smallest = candidate
		}
	}
	for _, row := range smallest.Values() {
		matched := true
		for _, key := range keys {
			if !index.Contains(key, row) {
				matched = false
				break
			}
		}
		if matched {
			result.Add(row)
		}
	}
	return result
}

func assertTR026DenseIntersectionPrototypeParity(t *testing.T, index *BitmapIndex[string], keys ...string) RoaringBitmap {
	t.Helper()
	got := tr026DenseContainerIntersectPrototype(index, keys...)
	want := tr026RowWiseIntersectionReference(index, keys...)
	if got.Count() != want.Count() {
		t.Fatalf("prototype count = %d, current Intersect count = %d", got.Count(), want.Count())
	}
	if !reflect.DeepEqual(got.Values(), want.Values()) {
		t.Fatalf("prototype values differ from current Intersect for keys %v", keys)
	}
	if got.Info() != want.Info() {
		t.Fatalf("prototype Info = %#v, current Intersect Info = %#v", got.Info(), want.Info())
	}
	if !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) {
		t.Fatalf("prototype snapshot differs from current Intersect for keys %v", keys)
	}
	return got
}

func newTR026DenseIntersectionBoundaryIndex() *BitmapIndex[string] {
	index := NewBitmapIndex[string]()
	for _, prefix := range []uint32{0, 1 << 16, 0xffff << 16} {
		for low := uint32(0); low < 10_000; low++ {
			index.Add("all", prefix|low)
		}
		for low := uint32(0); low < roaringBitmapArrayMaxSize; low++ {
			index.Add("edge-4096", prefix|low)
		}
		index.Add("edge-4096", prefix|12_000)
		for low := uint32(0); low <= roaringBitmapArrayMaxSize; low++ {
			index.Add("edge-4097", prefix|low)
		}
		index.Add("edge-4097", prefix|12_000)
	}
	return index
}

func newTR026DenseIntersectionMissingContainerIndex() *BitmapIndex[string] {
	index := NewBitmapIndex[string]()
	for low := uint32(0); low < 5_000; low++ {
		index.Add("two-containers", low)
		index.Add("one-container", low)
		index.Add("two-containers", 1<<16|low)
	}
	for low := uint32(5_000); low < 20_000; low++ {
		index.Add("one-container", low)
	}
	return index
}

func newTR026MixedDenseIntersectionIndex() *BitmapIndex[string] {
	index := NewBitmapIndex[string]()
	for row := uint32(0); row < 5_000; row++ {
		index.Add("mixed", row)
		index.Add("dense", row)
	}
	for row := uint32(0); row < 20; row++ {
		index.Add("mixed", 1<<16|row)
	}
	return index
}

func newTR026RandomDenseIntersectionIndex(seed int64) *BitmapIndex[string] {
	rng := rand.New(rand.NewSource(seed))
	index := NewBitmapIndex[string]()
	keys := []struct {
		key       string
		threshold int
	}{
		{key: "mostly", threshold: 95},
		{key: "often", threshold: 85},
		{key: "sometimes", threshold: 70},
	}
	for high := uint32(0); high < 2; high++ {
		prefix := high << 16
		for low := uint32(0); low < 8_192; low++ {
			row := prefix | low
			index.Add("all", row)
			for _, candidate := range keys {
				if rng.Intn(100) < candidate.threshold {
					index.Add(candidate.key, row)
				}
			}
		}
	}
	return index
}

func TestTR026BitmapIndexDenseIntersectionPrototypeParity(t *testing.T) {
	boundary := newTR026DenseIntersectionBoundaryIndex()
	missingContainer := newTR026DenseIntersectionMissingContainerIndex()
	mixed := newTR026MixedDenseIntersectionIndex()
	sparse := NewBitmapIndex[string]()
	for _, row := range []uint32{1, 5, 9} {
		sparse.Add("left", row)
	}
	for _, row := range []uint32{5, 7, 9} {
		sparse.Add("right", row)
	}
	var zero BitmapIndex[string]

	cases := []struct {
		name  string
		index *BitmapIndex[string]
		keys  []string
	}{
		{name: "exact array threshold", index: boundary, keys: []string{"all", "edge-4096"}},
		{name: "bitmap promotion threshold", index: boundary, keys: []string{"all", "edge-4097"}},
		{name: "reversed and duplicate keys", index: boundary, keys: []string{"edge-4096", "all", "edge-4097", "edge-4096"}},
		{name: "single dense key fallback", index: boundary, keys: []string{"all"}},
		{name: "missing high-word container", index: missingContainer, keys: []string{"two-containers", "one-container"}},
		{name: "mixed container fallback", index: mixed, keys: []string{"dense", "mixed"}},
		{name: "sparse fallback", index: sparse, keys: []string{"left", "right"}},
		{name: "missing key", index: boundary, keys: []string{"missing", "all"}},
		{name: "nil index", index: nil, keys: []string{"all", "edge-4097"}},
		{name: "zero-value index", index: &zero, keys: []string{"all", "edge-4097"}},
		{name: "empty key list", index: boundary},
		{name: "empty index", index: NewBitmapIndex[string](), keys: []string{"all", "edge-4097"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			assertTR026DenseIntersectionPrototypeParity(t, test.index, test.keys...)
		})
	}
}

func TestTR026BitmapIndexDenseIntersectionPrototypeRandomized(t *testing.T) {
	for _, seed := range []int64{1, 17, 42} {
		index := newTR026RandomDenseIntersectionIndex(seed)
		for _, key := range []string{"all", "mostly", "often", "sometimes"} {
			bitmap := index.buckets[key]
			if bitmap.Count() <= uint64(roaringBitmapArrayMaxSize) {
				t.Fatalf("seed %d key %q count = %d, want dense bitmap containers", seed, key, bitmap.Count())
			}
			for idx := range bitmap.containers {
				if !bitmap.containers[idx].isBitmap() {
					t.Fatalf("seed %d key %q container %d is not a bitmap", seed, key, idx)
				}
			}
		}
		t.Run("deterministic dense random intersection", func(t *testing.T) {
			assertTR026DenseIntersectionPrototypeParity(t, index, "all", "mostly", "often", "sometimes")
			assertTR026DenseIntersectionPrototypeParity(t, index, "sometimes", "often", "mostly", "all")
		})
	}
}

func TestTR026BitmapIndexDenseIntersectionPrototypeOwnsResult(t *testing.T) {
	index := newTR026DenseIntersectionBoundaryIndex()
	result := assertTR026DenseIntersectionPrototypeParity(t, index, "all", "edge-4097")
	beforeSourceMutation := result.Snapshot()
	if !index.Remove("all", 0) {
		t.Fatal("source row 0 was not removed")
	}
	if !result.Contains(0) || !reflect.DeepEqual(result.Snapshot(), beforeSourceMutation) {
		t.Fatal("mutating the source index changed the returned result")
	}

	afterSourceMutation := index.buckets["all"].Snapshot()
	if result.Add(20_000) != 1 {
		t.Fatal("result did not accept an independent row")
	}
	if index.Contains("all", 20_000) || index.Contains("edge-4097", 20_000) {
		t.Fatal("mutating the returned result changed the source index")
	}
	if !reflect.DeepEqual(index.buckets["all"].Snapshot(), afterSourceMutation) {
		t.Fatal("mutating the returned result changed source bitmap storage")
	}
}
