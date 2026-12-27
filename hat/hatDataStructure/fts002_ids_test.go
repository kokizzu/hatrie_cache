package hatDataStructure

import (
	"slices"
	"testing"
)

func TestFTS002SeedPositions(t *testing.T) {
	idx := NewTokenPostingsIndex()
	idx.Upsert(0, "a seed")
	idx.Upsert(1, "seed b")
	idx.Upsert(^uint32(0), "a b seed")
	for i := uint32(2); i < 6; i++ {
		idx.Upsert(i, "a b")
	}
	for _, query := range []string{"seed a b", "a seed b", "a b seed", "A seed SEED b"} {
		for _, capacity := range []int{3, 4, 5} {
			buf := []uint32{99, 11, 22, 33, 44}
			got := idx.MatchAllInto(buf[:1:capacity], query)
			if !slices.Equal(got, []uint32{99, ^uint32(0)}) || cap(got) != max(capacity, 4) ||
				(&got[0] == &buf[0]) != (capacity >= 4) || buf[2] != 22 || buf[3] != 33 || buf[4] != 44 {
				t.Fatalf("%q capacity %d: got %v cap %d, buffer %v", query, capacity, got, cap(got), buf)
			}
		}
	}
}
