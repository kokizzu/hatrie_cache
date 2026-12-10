package hatDataStructure

import (
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

func TestTDigestStrictRightTailParity(t *testing.T) {
	const compression = MinTDigestCompression
	ascending := make([]float64, 2400)
	descending := make([]float64, len(ascending))
	for index := range ascending {
		ascending[index] = float64(index + 1)
		descending[index] = float64(len(descending) - index)
	}
	mixed := make([]float64, 2048)
	random := rand.New(rand.NewSource(20261210))
	for index := range mixed {
		mixed[index] = float64(random.Intn(801) - 400)
	}
	equal := make([]float64, 512)
	for index := range equal {
		equal[index] = 5.5
	}

	endpointSnapshot := TDigestSnapshot{
		Compression: compression,
		Count:       4,
		Centroids: []TDigestCentroid{
			{Mean: -1, Count: 2},
			{Mean: 1, Count: 2},
		},
	}
	mergeLeft := TDigestSnapshot{
		Compression: compression,
		Count:       5,
		Centroids: []TDigestCentroid{
			{Mean: 0, Count: 3},
			{Mean: 2, Count: 2},
		},
	}
	mergeRight := TDigestSnapshot{
		Compression: compression,
		Count:       5,
		Centroids: []TDigestCentroid{
			{Mean: 1, Count: 3},
			{Mean: 4, Count: 2},
		},
	}
	saturated := TDigestSnapshot{
		Compression: compression,
		Count:       ^uint64(0),
		Centroids: []TDigestCentroid{
			{Mean: 0, Count: ^uint64(0) - 1},
			{Mean: 1, Count: 1},
		},
	}

	cases := []struct {
		name            string
		initial         TDigestSnapshot
		merge           *TDigestSnapshot
		values          []float64
		batch           bool
		requireFastPath bool
		forbidFastPath  bool
	}{
		{
			name:            "ascending-compaction-boundary",
			initial:         TDigestSnapshot{Compression: compression},
			values:          ascending,
			batch:           true,
			requireFastPath: true,
		},
		{
			name:    "descending",
			initial: TDigestSnapshot{Compression: compression},
			values:  descending,
		},
		{
			name:    "deterministic-mixed",
			initial: TDigestSnapshot{Compression: compression},
			values:  mixed,
			batch:   true,
		},
		{
			name:           "equal-values",
			initial:        TDigestSnapshot{Compression: compression},
			values:         equal,
			forbidFastPath: true,
		},
		{
			name:            "endpoint-duplicates",
			initial:         endpointSnapshot,
			values:          []float64{-1, 1, 1, 2, -1, 1, 4, 4, 5},
			requireFastPath: true,
		},
		{
			name:    "restored-snapshot",
			initial: endpointSnapshot,
			values:  []float64{1, 1, 1.5, 2, 3, 3, -2, 4},
			batch:   true,
		},
		{
			name:    "merged-state",
			initial: mergeLeft,
			merge:   &mergeRight,
			values:  []float64{4, 5, 5, 6, 1, 1, 7},
		},
		{
			name:           "saturated-count-falls-back",
			initial:        saturated,
			values:         []float64{2},
			forbidFastPath: true,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			reference, err := NewTDigestFromSnapshot(testCase.initial)
			if err != nil {
				t.Fatalf("NewTDigestFromSnapshot(reference) error = %v", err)
			}
			production, err := NewTDigestFromSnapshot(testCase.initial)
			if err != nil {
				t.Fatalf("NewTDigestFromSnapshot(production) error = %v", err)
			}
			candidate, err := NewTDigestFromSnapshot(testCase.initial)
			if err != nil {
				t.Fatalf("NewTDigestFromSnapshot(candidate) error = %v", err)
			}
			if testCase.merge != nil {
				referenceOther, err := NewTDigestFromSnapshot(*testCase.merge)
				if err != nil {
					t.Fatalf("NewTDigestFromSnapshot(reference merge) error = %v", err)
				}
				productionOther, err := NewTDigestFromSnapshot(*testCase.merge)
				if err != nil {
					t.Fatalf("NewTDigestFromSnapshot(production merge) error = %v", err)
				}
				candidateOther, err := NewTDigestFromSnapshot(*testCase.merge)
				if err != nil {
					t.Fatalf("NewTDigestFromSnapshot(candidate merge) error = %v", err)
				}
				if err := reference.Merge(referenceOther); err != nil {
					t.Fatalf("reference.Merge() error = %v", err)
				}
				if err := production.Merge(productionOther); err != nil {
					t.Fatalf("production.Merge() error = %v", err)
				}
				if err := candidate.Merge(candidateOther); err != nil {
					t.Fatalf("candidate.Merge() error = %v", err)
				}
			}

			fastPathCount := 0
			applyCandidate := func(value float64) {
				wantFastPath := false
				if len(candidate.centroids) > 0 {
					last := candidate.centroids[len(candidate.centroids)-1]
					incrementedCount := saturatingAddUint64TDigest(candidate.count, 1)
					wantFastPath = value > last.Mean && incrementedCount != ^uint64(0) && incrementedCount > last.Count
				}
				if usedFastPath := tdigestAddValidRightTailCandidate(&candidate, value); usedFastPath {
					fastPathCount++
					if !wantFastPath {
						t.Fatalf("candidate used right-tail path for value %v outside its strict unsaturated guard", value)
					}
				} else if wantFastPath {
					t.Fatalf("candidate missed right-tail path for value %v", value)
				}
			}
			compareState := func(context string, wantEstimate, productionEstimate, candidateEstimate QuantileEstimate) {
				t.Helper()
				if productionEstimate != wantEstimate {
					t.Fatalf("%s production estimate = %#v, frozen reference = %#v", context, productionEstimate, wantEstimate)
				}
				if candidateEstimate != wantEstimate {
					t.Fatalf("%s candidate estimate = %#v, frozen reference = %#v", context, candidateEstimate, wantEstimate)
				}
				wantSnapshot := reference.Snapshot()
				if got := production.Snapshot(); !reflect.DeepEqual(got, wantSnapshot) {
					t.Fatalf("%s production snapshot differs from frozen reference", context)
				}
				if got := candidate.Snapshot(); !reflect.DeepEqual(got, wantSnapshot) {
					t.Fatalf("%s candidate snapshot differs from frozen reference", context)
				}
			}

			if testCase.batch {
				for start := 0; start < len(testCase.values); start += 32 {
					end := start + 32
					if end > len(testCase.values) {
						end = len(testCase.values)
					}
					batch := testCase.values[start:end]
					for _, value := range batch {
						tdigestAddValidReference(&reference, value)
						applyCandidate(value)
					}
					wantEstimate, _ := reference.Estimate(0.5)
					productionEstimate := production.AddValidBatch(batch)
					candidateEstimate, _ := candidate.Estimate(0.5)
					compareState("batch", wantEstimate, productionEstimate, candidateEstimate)
				}
			} else {
				for index, value := range testCase.values {
					tdigestAddValidReference(&reference, value)
					wantEstimate, _ := reference.Estimate(0.5)
					productionEstimate := production.Add(value)
					applyCandidate(value)
					candidateEstimate, _ := candidate.Estimate(0.5)
					compareState("add step", wantEstimate, productionEstimate, candidateEstimate)
					if index == 0 && testCase.forbidFastPath && fastPathCount != 0 {
						t.Fatalf("first operation used fast path, want fallback")
					}
				}
			}
			if testCase.requireFastPath && fastPathCount == 0 {
				t.Fatal("candidate never used strict right-tail path")
			}
			if testCase.forbidFastPath && fastPathCount != 0 {
				t.Fatalf("candidate used strict right-tail path %d times, want fallback", fastPathCount)
			}
		})
	}
}

func tdigestAddValidReference(digest *TDigest, value float64) {
	digest.count = saturatingAddUint64TDigest(digest.count, 1)
	if len(digest.centroids) == 0 {
		digest.centroids = append(digest.centroids, TDigestCentroid{Mean: value, Count: 1})
		return
	}

	insert := sort.Search(len(digest.centroids), func(index int) bool {
		return digest.centroids[index].Mean >= value
	})
	index := insert
	if index == len(digest.centroids) {
		index--
	} else if index > 0 {
		leftDistance := math.Abs(value - digest.centroids[index-1].Mean)
		rightDistance := math.Abs(digest.centroids[index].Mean - value)
		if leftDistance <= rightDistance {
			index--
		}
	}
	if digest.canMerge(index, 1) {
		centroid := &digest.centroids[index]
		oldCount := centroid.Count
		centroid.Mean = (centroid.Mean*float64(oldCount) + value) / float64(oldCount+1)
		centroid.Count++
	} else {
		digest.centroids = append(digest.centroids, TDigestCentroid{})
		copy(digest.centroids[insert+1:], digest.centroids[insert:])
		digest.centroids[insert] = TDigestCentroid{Mean: value, Count: 1}
	}
	digest.compactIfNeeded()
}

func tdigestAddValidRightTailCandidate(digest *TDigest, value float64) bool {
	digest.count = saturatingAddUint64TDigest(digest.count, 1)
	if len(digest.centroids) == 0 {
		digest.centroids = append(digest.centroids, TDigestCentroid{Mean: value, Count: 1})
		return false
	}

	insert := 0
	index := 0
	useTailPrefix := false
	var prefix uint64
	lastIndex := len(digest.centroids) - 1
	last := digest.centroids[lastIndex]
	if value > last.Mean && digest.count != ^uint64(0) && digest.count > last.Count {
		insert = len(digest.centroids)
		index = lastIndex
		prefix = digest.count - 1 - last.Count
		useTailPrefix = true
	} else {
		insert = sort.Search(len(digest.centroids), func(index int) bool {
			return digest.centroids[index].Mean >= value
		})
		index = insert
		if index == len(digest.centroids) {
			index--
		} else if index > 0 {
			leftDistance := math.Abs(value - digest.centroids[index-1].Mean)
			rightDistance := math.Abs(digest.centroids[index].Mean - value)
			if leftDistance <= rightDistance {
				index--
			}
		}
	}

	canMerge := false
	if useTailPrefix {
		canMerge = tdigestCanMergeWithPrefix(digest, index, 1, prefix)
	} else {
		canMerge = digest.canMerge(index, 1)
	}
	if canMerge {
		centroid := &digest.centroids[index]
		oldCount := centroid.Count
		centroid.Mean = (centroid.Mean*float64(oldCount) + value) / float64(oldCount+1)
		centroid.Count++
	} else {
		digest.centroids = append(digest.centroids, TDigestCentroid{})
		copy(digest.centroids[insert+1:], digest.centroids[insert:])
		digest.centroids[insert] = TDigestCentroid{Mean: value, Count: 1}
	}
	digest.compactIfNeeded()
	return useTailPrefix
}

func tdigestCanMergeWithPrefix(digest *TDigest, index int, additional, prefix uint64) bool {
	if index < 0 || index >= len(digest.centroids) || additional == 0 {
		return false
	}
	centroid := digest.centroids[index]
	if ^uint64(0)-centroid.Count < additional {
		return false
	}
	combined := centroid.Count + additional
	q := (float64(prefix) + float64(combined)/2) / float64(digest.count)
	return combined <= tdigestCentroidLimit(digest.compression, q)
}
