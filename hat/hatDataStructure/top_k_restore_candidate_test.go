package hatDataStructure

import (
	"reflect"
	"testing"
)

func topKFromSnapshotCurrentReference[K comparable](snapshot TopKSnapshot[K]) (TopK[K], error) {
	if snapshot.Capacity <= 0 || len(snapshot.Entries) > snapshot.Capacity {
		return TopK[K]{}, ErrTopKInvalidSnapshot
	}
	top, err := NewTopK[K](snapshot.Capacity)
	if err != nil {
		return TopK[K]{}, ErrTopKInvalidSnapshot
	}
	top.total = snapshot.Total
	for index, entry := range snapshot.Entries {
		if entry.Count == 0 || entry.Error > entry.Count {
			return TopK[K]{}, ErrTopKInvalidSnapshot
		}
		if _, exists := top.positions[entry.Key]; exists {
			return TopK[K]{}, ErrTopKInvalidSnapshot
		}
		top.positions[entry.Key] = index
		top.counters = append(top.counters, topKCounter[K]{
			key:   entry.Key,
			count: entry.Count,
			err:   entry.Error,
			order: uint64(index),
		})
	}
	if top.total < top.lowerBoundTotal() {
		return TopK[K]{}, ErrTopKInvalidSnapshot
	}
	top.nextOrder = uint64(len(top.counters))
	top.rebuildHeap()
	return top, nil
}

func topKFromSnapshotSparseReservationReference[K comparable](snapshot TopKSnapshot[K]) (TopK[K], error) {
	if snapshot.Capacity <= 0 || len(snapshot.Entries) > snapshot.Capacity {
		return TopK[K]{}, ErrTopKInvalidSnapshot
	}
	top := TopK[K]{
		capacity:  snapshot.Capacity,
		total:     snapshot.Total,
		counters:  make([]topKCounter[K], 0, len(snapshot.Entries)),
		positions: make(map[K]int, len(snapshot.Entries)),
	}
	for index, entry := range snapshot.Entries {
		if entry.Count == 0 || entry.Error > entry.Count {
			return TopK[K]{}, ErrTopKInvalidSnapshot
		}
		if _, exists := top.positions[entry.Key]; exists {
			return TopK[K]{}, ErrTopKInvalidSnapshot
		}
		top.positions[entry.Key] = index
		top.counters = append(top.counters, topKCounter[K]{
			key:   entry.Key,
			count: entry.Count,
			err:   entry.Error,
			order: uint64(index),
		})
	}
	if top.total < top.lowerBoundTotal() {
		return TopK[K]{}, ErrTopKInvalidSnapshot
	}
	top.nextOrder = uint64(len(top.counters))
	top.rebuildHeap()
	return top, nil
}

func TestTopKSparseSnapshotRestoreParity(t *testing.T) {
	valid := []struct {
		name     string
		snapshot TopKSnapshot[string]
	}{
		{name: "empty-small", snapshot: TopKSnapshot[string]{Capacity: 1}},
		{name: "empty-large", snapshot: TopKSnapshot[string]{Capacity: 16_384}},
		{
			name: "sparse",
			snapshot: TopKSnapshot[string]{
				Capacity: 64,
				Total:    12,
				Entries: []TopKEntry[string]{
					{Key: "alpha", Count: 7},
					{Key: "beta", Count: 5, Error: 2},
				},
			},
		},
		{
			name: "full-with-ties",
			snapshot: TopKSnapshot[string]{
				Capacity: 4,
				Total:    20,
				Entries: []TopKEntry[string]{
					{Key: "alpha", Count: 8},
					{Key: "beta", Count: 6, Error: 1},
					{Key: "gamma", Count: 4, Error: 2},
					{Key: "delta", Count: 3, Error: 2},
				},
			},
		},
		{
			name: "saturated-total",
			snapshot: TopKSnapshot[string]{
				Capacity: 2,
				Total:    ^uint64(0),
				Entries:  []TopKEntry[string]{{Key: "max", Count: 2}},
			},
		},
	}
	invalid := []struct {
		name     string
		snapshot TopKSnapshot[string]
	}{
		{name: "zero-capacity", snapshot: TopKSnapshot[string]{}},
		{name: "negative-capacity", snapshot: TopKSnapshot[string]{Capacity: -1}},
		{name: "too-many-entries", snapshot: TopKSnapshot[string]{Capacity: 1, Entries: []TopKEntry[string]{{Key: "a", Count: 1}, {Key: "b", Count: 1}}}},
		{name: "zero-count", snapshot: TopKSnapshot[string]{Capacity: 1, Entries: []TopKEntry[string]{{Key: "a"}}}},
		{name: "error-above-count", snapshot: TopKSnapshot[string]{Capacity: 1, Entries: []TopKEntry[string]{{Key: "a", Count: 1, Error: 2}}}},
		{name: "duplicate-keys", snapshot: TopKSnapshot[string]{Capacity: 2, Entries: []TopKEntry[string]{{Key: "a", Count: 1}, {Key: "a", Count: 1}}}},
		{name: "insufficient-total", snapshot: TopKSnapshot[string]{Capacity: 1, Total: 1, Entries: []TopKEntry[string]{{Key: "a", Count: 2}}}},
	}

	for _, test := range valid {
		t.Run(test.name, func(t *testing.T) {
			assertTopKRestoreMatchesReferences(t, test.snapshot, true)
		})
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			assertTopKRestoreMatchesReferences(t, test.snapshot, false)
		})
	}
}

func assertTopKRestoreMatchesReferences(t *testing.T, snapshot TopKSnapshot[string], valid bool) {
	t.Helper()
	inputBefore := cloneTopKSnapshot(snapshot)
	production, productionErr := NewTopKFromSnapshot(snapshot)
	currentReference, currentErr := topKFromSnapshotCurrentReference(snapshot)
	sparseReference, sparseErr := topKFromSnapshotSparseReservationReference(snapshot)
	if productionErr != currentErr || productionErr != sparseErr {
		t.Fatalf("restore errors differ: production=%v current=%v sparse=%v", productionErr, currentErr, sparseErr)
	}
	if valid && productionErr != nil {
		t.Fatalf("restore error = %v, want nil", productionErr)
	}
	if !valid && productionErr != ErrTopKInvalidSnapshot {
		t.Fatalf("restore error = %v, want %v", productionErr, ErrTopKInvalidSnapshot)
	}
	if !reflect.DeepEqual(snapshot, inputBefore) {
		t.Fatalf("restore mutated input snapshot: got %#v, want %#v", snapshot, inputBefore)
	}
	if productionErr != nil {
		return
	}
	assertTopKRestoreStateEqual(t, production, currentReference)
	assertTopKRestoreStateEqual(t, production, sparseReference)

	for index := 0; index < 40; index++ {
		key := "growth-" + string(rune('a'+index%26)) + string(rune('A'+index/26))
		production.Add(key)
		currentReference.Add(key)
		sparseReference.Add(key)
	}
	production.AddN("alpha", 9)
	currentReference.AddN("alpha", 9)
	sparseReference.AddN("alpha", 9)

	right, err := NewTopK[string](3)
	if err != nil {
		t.Fatal(err)
	}
	right.AddN("merged", 7)
	right.Add("alpha")
	if err := production.Merge(right); err != nil {
		t.Fatal(err)
	}
	if err := currentReference.Merge(right); err != nil {
		t.Fatal(err)
	}
	if err := sparseReference.Merge(right); err != nil {
		t.Fatal(err)
	}
	assertTopKRestoreStateEqual(t, production, currentReference)
	assertTopKRestoreStateEqual(t, production, sparseReference)
}

func cloneTopKSnapshot[K comparable](snapshot TopKSnapshot[K]) TopKSnapshot[K] {
	cloned := snapshot
	if snapshot.Entries != nil {
		cloned.Entries = append([]TopKEntry[K]{}, snapshot.Entries...)
	}
	return cloned
}

func assertTopKRestoreStateEqual[K comparable](t *testing.T, left, right TopK[K]) {
	t.Helper()
	if left.Capacity() != right.Capacity() || left.Total() != right.Total() {
		t.Fatalf("capacity/total = %d/%d, want %d/%d", left.Capacity(), left.Total(), right.Capacity(), right.Total())
	}
	if !reflect.DeepEqual(left.Entries(), right.Entries()) {
		t.Fatalf("entries differ: left=%#v right=%#v", left.Entries(), right.Entries())
	}
	if !reflect.DeepEqual(left.Snapshot(), right.Snapshot()) {
		t.Fatalf("snapshots differ: left=%#v right=%#v", left.Snapshot(), right.Snapshot())
	}
}
