package hatDataStructure

import (
	"fmt"
	"reflect"
	"testing"
)

func hashIndexLookupIntoExactCapacityCandidate[T any, K comparable](index *HashIndex[T, K], key K, dst []T) []T {
	dst = dst[:0]
	if index == nil {
		return dst
	}
	index.mu.RLock()
	defer index.mu.RUnlock()
	if index.unique {
		id, ok := index.uniqueByKey[key]
		if !ok {
			return dst
		}
		return append(dst, index.entries[id].value)
	}
	posting, ok := index.postings[key]
	if !ok {
		return dst
	}
	if posting.rest == nil {
		if entry, ok := index.entries[posting.first]; ok {
			return append(dst, entry.value)
		}
		return dst
	}
	if cap(dst) == 0 {
		dst = make([]T, 0, posting.length())
	}
	if entry, ok := index.entries[posting.first]; ok {
		dst = append(dst, entry.value)
	}
	if entry, ok := index.entries[posting.rest.first]; ok {
		dst = append(dst, entry.value)
	}
	for _, id := range posting.rest.rest {
		if entry, ok := index.entries[id]; ok {
			dst = append(dst, entry.value)
		}
	}
	return dst
}

func TestHashIndexLookupCapacityCandidateParity(t *testing.T) {
	assertHashIndexLookupCapacityCandidateParity(t)
}

func assertHashIndexLookupCapacityCandidateParity(t *testing.T) {
	var nilIndex *HashIndex[int, int]
	if got := nilIndex.LookupInto(1, nil); got != nil {
		t.Fatalf("nil LookupInto() = %#v, want nil", got)
	}
	if got := hashIndexLookupIntoExactCapacityCandidate(nilIndex, 1, nil); got != nil {
		t.Fatalf("candidate nil LookupInto() = %#v, want nil", got)
	}

	index, err := NewHashIndex(
		func(record hashIndexTestRecord) string { return record.Group },
		HashIndexOptions{Capacity: 8},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		id     uint64
		record hashIndexTestRecord
	}{
		{30, hashIndexTestRecord{Email: "thirty", Group: "all"}},
		{0, hashIndexTestRecord{Email: "zero", Group: "all"}},
		{10, hashIndexTestRecord{Email: "ten", Group: "all"}},
		{20, hashIndexTestRecord{Email: "twenty", Group: "all"}},
		{5, hashIndexTestRecord{Email: "five", Group: "other"}},
	} {
		if err := index.Upsert(entry.id, entry.record); err != nil {
			t.Fatal(err)
		}
	}
	checkHashIndexLookupCandidateDestinations(t, index, "all", []hashIndexTestRecord{
		{Email: "zero", Group: "all"},
		{Email: "ten", Group: "all"},
		{Email: "twenty", Group: "all"},
		{Email: "thirty", Group: "all"},
	})
	checkHashIndexLookupCandidateDestinations(t, index, "other", []hashIndexTestRecord{
		{Email: "five", Group: "other"},
	})
	checkHashIndexLookupCandidateDestinations(t, index, "missing", nil)

	if got := index.LookupIDs("all"); !reflect.DeepEqual(got, []uint64{0, 10, 20, 30}) {
		t.Fatalf("initial IDs = %v", got)
	}
	if err := index.Upsert(10, hashIndexTestRecord{Email: "ten-moved", Group: "other"}); err != nil {
		t.Fatal(err)
	}
	checkHashIndexLookupCandidateDestinations(t, index, "all", []hashIndexTestRecord{
		{Email: "zero", Group: "all"},
		{Email: "twenty", Group: "all"},
		{Email: "thirty", Group: "all"},
	})
	checkHashIndexLookupCandidateDestinations(t, index, "other", []hashIndexTestRecord{
		{Email: "five", Group: "other"},
		{Email: "ten-moved", Group: "other"},
	})
	if !index.Delete(0) {
		t.Fatal("Delete(0) = false")
	}
	checkHashIndexLookupCandidateDestinations(t, index, "all", []hashIndexTestRecord{
		{Email: "twenty", Group: "all"},
		{Email: "thirty", Group: "all"},
	})
	index.Clear()
	if err := index.Upsert(0, hashIndexTestRecord{Email: "after-clear", Group: "all"}); err != nil {
		t.Fatal(err)
	}
	checkHashIndexLookupCandidateDestinations(t, index, "all", []hashIndexTestRecord{
		{Email: "after-clear", Group: "all"},
	})
	if got := index.LookupIDs("all"); !reflect.DeepEqual(got, []uint64{0}) {
		t.Fatalf("IDs after clear/reinsert = %v", got)
	}

	unique, err := NewHashIndex(func(value int) int { return value }, HashIndexOptions{Unique: true, Capacity: 4})
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []int{101, 202} {
		if err := unique.Upsert(uint64(value), value); err != nil {
			t.Fatal(err)
		}
	}
	checkHashIndexLookupCandidateDestinations(t, unique, 101, []int{101})
	checkHashIndexLookupCandidateDestinations(t, unique, 999, nil)
}

func checkHashIndexLookupCandidateDestinations[T any, K comparable](
	t *testing.T,
	index *HashIndex[T, K],
	key K,
	want []T,
) {
	t.Helper()
	for _, capacity := range []int{-1, 0, 2, 8} {
		name := fmt.Sprintf("capacity_%d", capacity)
		t.Run(name, func(t *testing.T) {
			var liveBase, candidateBase []T
			var liveDst, candidateDst []T
			if capacity >= 0 {
				liveBase = make([]T, capacity)
				candidateBase = make([]T, capacity)
				liveDst = liveBase[:0]
				candidateDst = candidateBase[:0]
			}
			liveGot := index.LookupInto(key, liveDst)
			candidateGot := hashIndexLookupIntoExactCapacityCandidate(index, key, candidateDst)
			if !reflect.DeepEqual(liveGot, candidateGot) {
				t.Fatalf("candidate LookupInto() = %#v, live = %#v", candidateGot, liveGot)
			}
			wantResult := want
			if len(want) == 0 && capacity >= 0 {
				wantResult = make([]T, 0)
			}
			if !reflect.DeepEqual(liveGot, wantResult) {
				t.Fatalf("LookupInto() = %#v, want %#v", liveGot, wantResult)
			}
			if capacity > 0 && !reflect.DeepEqual(liveBase, candidateBase) {
				t.Fatalf("undersized/sufficient destination backing differs: live=%#v candidate=%#v", liveBase, candidateBase)
			}
			if capacity == 8 && len(liveGot) > 0 && &liveGot[0] != &liveBase[0] {
				t.Fatal("LookupInto() did not reuse a sufficient destination")
			}
		})
	}
	if got, candidate := index.Lookup(key), hashIndexLookupIntoExactCapacityCandidate(index, key, nil); !reflect.DeepEqual(got, candidate) {
		t.Fatalf("Lookup() = %#v, candidate fresh result = %#v", got, candidate)
	}
}
