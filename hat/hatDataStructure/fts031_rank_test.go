package hatDataStructure

import (
	"strings"
	"testing"
)

func TestFTS031RankFrequencies(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	idx.Upsert(1, "a a b café")
	idx.Upsert(2, "b z z")
	idx.Upsert(3, "café z")
	for _, q := range []string{
		"a", "z a b", "a a b z", "z b a B", "z b a Z",
		"café CAFÉ a a z", "absent absent z", strings.Repeat("b ", 257) + "a z",
	} {
		for _, limit := range []int{1, 10} {
			checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: limit})
		}
	}
}
