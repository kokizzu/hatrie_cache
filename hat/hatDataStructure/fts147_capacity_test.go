package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestFTS147Capacity(t *testing.T) {
	terms := strings.Fields("a b c d e f g h i")
	index := NewTokenPostingsIndex()
	const high = uint32(0xffff0000)
	common := make([]uint32, RoaringBitmapArrayMaxSize-1)
	for i := range common {
		common[i] = high | uint32(i)
		index.Upsert(common[i], "a b c d e f g h i")
	}
	// Each term gets a distinct final hit. Include adjacent bitset
	// words and the largest row ID, in a different order from the query.
	extra := []uint32{65535, 8192, 8191, 16384, 16383, 32768, 32767, 65534, 65533}
	for i, term := range terms {
		index.Upsert(high|extra[i], term)
	}
	for step, size := range []int{RoaringBitmapArrayMaxSize, RoaringBitmapArrayMaxSize + 1,
		RoaringBitmapArrayMaxSize, RoaringBitmapArrayShrinkSize + 1, RoaringBitmapArrayShrinkSize} {
		if step == 1 {
			id := high | uint32(len(common))
			index.Upsert(id, "a b c d e f g h i")
			common = append(common, id)
		}
		for len(common)+1 > size {
			index.Delete(common[len(common)-1])
			common = common[:len(common)-1]
		}
		dense := step > 0 && size > RoaringBitmapArrayShrinkSize
		for _, term := range terms {
			cs := index.postings[index.termIDs[term]].containers
			if len(cs) != 1 || (cs[0].bits != nil) != dense {
				t.Fatalf("step=%d term=%s expected dense=%t", step, term, dense)
			}
		}
		for n := 2; n <= len(terms); n++ {
			query := strings.Join(terms[:n], " ") + " A absent"
			want := slices.Clone(common)
			for _, id := range extra[:n] {
				want = append(want, high|id)
			}
			slices.Sort(want[len(common):])
			for _, spare := range []int{-1, 0, 1} {
				required := 2 + len(want)
				backing := make([]uint32, required+2)
				backing[0], backing[1] = 7, 11
				backing[required] = 17
				dst := backing[: 2 : required+spare]
				got := index.MatchAnyInto(dst, query)
				if len(got) != required || got[0] != 7 || got[1] != 11 || !slices.Equal(got[2:], want) ||
					cap(got) != max(required, cap(dst)) || (&got[0] == &dst[0]) != (spare >= 0) ||
					backing[required] != 17 || spare < 0 && backing[2] != 0 {
					t.Fatalf("dense=%t n=%d spare=%d len/cap=%d/%d", dense, n, spare, len(got), cap(got))
				}
			}
		}
	}
}
