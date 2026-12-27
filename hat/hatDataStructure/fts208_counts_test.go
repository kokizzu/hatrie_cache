package hatDataStructure

import (
	"slices"
	"testing"
)

func TestFTS208Counts(t *testing.T) {
	for _, idx := range []*TokenPostingsIndex{
		NewTokenPostingsIndex(), NewRankedTokenPostingsIndex(), NewTokenPostingsIndexWithPhrases(),
	} {
		check := func() {
			t.Helper()
			for id, refs := range idx.termRefRows {
				if count := idx.postings[id].Count(); count != refs || refs > uint64(len(idx.rows)) {
					t.Fatalf("term %d refs=%d count=%d rows=%d", id, refs, count, len(idx.rows))
				}
			}
			for _, q := range []string{"a b", "b c A", "c d", "a d d", "a missing", "b"} {
				got, want := idx.MatchAll(q), chu13MatchAllReference(idx, nil, q)
				if !slices.Equal(got, want) || (got == nil) != (want == nil) || cap(got) != cap(want) {
					t.Fatalf("%q got %v cap=%d want %v cap=%d", q, got, cap(got), want, cap(want))
				}
			}
		}
		for _, step := range []struct {
			row  uint32
			text string
		}{
			{0, "a a b"}, {65536, "b a"}, {^uint32(0), "a b c"}, {0, "b c"},
			{65536, "a c"}, {0, "c c c"}, {^uint32(0), ""}, {0, "d a"},
			{65536, "d a"}, {0, "d a a"}, {0, "d a a"},
		} {
			idx.Upsert(step.row, step.text)
			check()
		}
		idx.Delete(65536)
		check()
		idx.Clear()
		check()
		idx.Upsert(1, "a b c")
		check()
	}
}
