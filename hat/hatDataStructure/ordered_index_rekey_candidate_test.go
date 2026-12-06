package hatDataStructure

import (
	"errors"
	"reflect"
	"strconv"
	"testing"
)

type orderedIndexRekeyCandidateValue struct {
	Key     int
	Payload int
}

func orderedIndexRekeyCandidateCompare(left, right int) int {
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}

// orderedIndexSingleShiftRekeyCandidate is a test-only prototype for moving
// an existing entry when no iterator is live. All other cases use the public
// implementation so the comparison remains scoped to the registered change.
func orderedIndexSingleShiftRekeyCandidate[T any, K any](index *OrderedIndex[T, K], id uint64, value T) error {
	if index == nil {
		return ErrOrderedIndexNil
	}
	key := index.extractor(value)
	index.mu.Lock()
	if index.active.Load() != 0 {
		index.mu.Unlock()
		return index.Upsert(id, value)
	}
	oldPosition, exists := index.positionOfLocked(id)
	if !exists || index.compare(index.entries[oldPosition].Key, key) == 0 {
		index.mu.Unlock()
		return index.Upsert(id, value)
	}

	newPosition := index.searchInsertExcludingLocked(index.entries, oldPosition, key, id)
	if newPosition < oldPosition {
		copy(index.entries[newPosition+1:oldPosition+1], index.entries[newPosition:oldPosition])
	} else if newPosition > oldPosition {
		copy(index.entries[oldPosition:newPosition], index.entries[oldPosition+1:newPosition+1])
	}
	index.entries[newPosition] = OrderedIndexEntry[T, K]{ID: id, Key: key, Value: value}
	positionsStart := oldPosition
	if newPosition < positionsStart {
		positionsStart = newPosition
	}
	index.syncPositionsFromLocked(positionsStart)
	index.generation.Add(1)
	index.mu.Unlock()
	return nil
}

func newOrderedIndexRekeyCandidatePair(t *testing.T, size int) (
	*OrderedIndex[orderedIndexRekeyCandidateValue, int],
	*OrderedIndex[orderedIndexRekeyCandidateValue, int],
) {
	t.Helper()
	newIndex := func() *OrderedIndex[orderedIndexRekeyCandidateValue, int] {
		index, err := NewOrderedIndex(
			func(value orderedIndexRekeyCandidateValue) int { return value.Key },
			orderedIndexRekeyCandidateCompare,
			size,
		)
		if err != nil {
			t.Fatalf("NewOrderedIndex(%d) error = %v", size, err)
		}
		for id := 1; id <= size; id++ {
			value := orderedIndexRekeyCandidateValue{Key: id * 4, Payload: id * 10}
			if err := index.Upsert(uint64(id), value); err != nil {
				t.Fatalf("Upsert(%d) error = %v", id, err)
			}
		}
		return index
	}
	return newIndex(), newIndex()
}

func assertOrderedIndexRekeyCandidateState(t *testing.T, got, want *OrderedIndex[orderedIndexRekeyCandidateValue, int]) {
	t.Helper()
	gotEntries := got.SnapshotInto(nil)
	wantEntries := want.SnapshotInto(nil)
	if !reflect.DeepEqual(gotEntries, wantEntries) {
		t.Fatalf("ordered entries differ:\n got: %#v\nwant: %#v", gotEntries, wantEntries)
	}
	if len(got.entries) != len(want.entries) {
		t.Fatalf("entry lengths differ: got %d, want %d", len(got.entries), len(want.entries))
	}
	if (len(got.entries) > orderedIndexPositionMapThreshold) != (got.positions != nil) {
		t.Fatalf("candidate position map presence = %t at size %d", got.positions != nil, len(got.entries))
	}
	if !reflect.DeepEqual(got.positions, want.positions) {
		t.Fatalf("position maps differ: got %#v, want %#v", got.positions, want.positions)
	}
	for position, entry := range got.entries {
		if position > 0 {
			previous := got.entries[position-1]
			comparison := orderedIndexRekeyCandidateCompare(previous.Key, entry.Key)
			if comparison > 0 || comparison == 0 && previous.ID >= entry.ID {
				t.Fatalf("entries are not ordered at positions %d and %d: %#v then %#v", position-1, position, previous, entry)
			}
		}
		if got.positions != nil && got.positions[entry.ID] != position {
			t.Fatalf("position map for ID %d = %d, want %d", entry.ID, got.positions[entry.ID], position)
		}
	}
}

func TestOrderedIndexRekeySingleShiftCandidateParity(t *testing.T) {
	for _, size := range []int{31, 32, 33, 64, 1024} {
		t.Run("size-"+strconv.Itoa(size), func(t *testing.T) {
			current, candidate := newOrderedIndexRekeyCandidatePair(t, size)
			middle := uint64(size / 2)
			if middle == 0 {
				middle = 1
			}
			operations := []struct {
				id    uint64
				value orderedIndexRekeyCandidateValue
			}{
				{id: middle, value: orderedIndexRekeyCandidateValue{Key: -100, Payload: 9001}},
				{id: middle, value: orderedIndexRekeyCandidateValue{Key: size*8 + 100, Payload: 9002}},
				{id: 1, value: orderedIndexRekeyCandidateValue{Key: size * 4, Payload: 9003}},
				{id: uint64(size), value: orderedIndexRekeyCandidateValue{Key: -100, Payload: 9004}},
				{id: middle, value: orderedIndexRekeyCandidateValue{Key: size * 4, Payload: 9005}},
				{id: middle, value: orderedIndexRekeyCandidateValue{Key: size*4 + 1, Payload: 9006}},
			}
			for step := 0; step < 40; step++ {
				id := uint64(step%size + 1)
				key := ((step*37)%size - size/2) * 3
				operations = append(operations, struct {
					id    uint64
					value orderedIndexRekeyCandidateValue
				}{id: id, value: orderedIndexRekeyCandidateValue{Key: key, Payload: step + 10000}})
			}

			for operation, update := range operations {
				if err := current.Upsert(update.id, update.value); err != nil {
					t.Fatalf("current Upsert at operation %d: %v", operation, err)
				}
				if err := orderedIndexSingleShiftRekeyCandidate(candidate, update.id, update.value); err != nil {
					t.Fatalf("candidate Upsert at operation %d: %v", operation, err)
				}
				assertOrderedIndexRekeyCandidateState(t, candidate, current)
			}

			newValue := orderedIndexRekeyCandidateValue{Key: size*8 + 200, Payload: 20000}
			if err := current.Upsert(uint64(size+1), newValue); err != nil {
				t.Fatal(err)
			}
			if err := candidate.Upsert(uint64(size+1), newValue); err != nil {
				t.Fatal(err)
			}
			assertOrderedIndexRekeyCandidateState(t, candidate, current)
			if !current.Delete(uint64(size+1)) || !candidate.Delete(uint64(size+1)) {
				t.Fatal("Delete() failed for the inserted ID")
			}
			assertOrderedIndexRekeyCandidateState(t, candidate, current)

			currentIterator, ok := current.First()
			if !ok {
				t.Fatal("current First() = false")
			}
			candidateIterator, ok := candidate.First()
			if !ok {
				t.Fatal("candidate First() = false")
			}
			activeUpdate := orderedIndexRekeyCandidateValue{Key: -size * 10, Payload: 30000}
			if err := current.Upsert(middle, activeUpdate); err != nil {
				t.Fatal(err)
			}
			if err := orderedIndexSingleShiftRekeyCandidate(candidate, middle, activeUpdate); err != nil {
				t.Fatal(err)
			}
			if _, next, err := currentIterator.Next(); next || !errors.Is(err, ErrOrderedIndexIteratorInvalidated) {
				t.Fatalf("current iterator Next() = next %v, err %v", next, err)
			}
			if _, next, err := candidateIterator.Next(); next || !errors.Is(err, ErrOrderedIndexIteratorInvalidated) {
				t.Fatalf("candidate iterator Next() = next %v, err %v", next, err)
			}
			assertOrderedIndexRekeyCandidateState(t, candidate, current)
		})
	}
}
