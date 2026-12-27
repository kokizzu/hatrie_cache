package hatDataStructure

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestFTS207Wide(t *testing.T) {
	index := NewTokenPostingsIndex()
	var terms []string
	var rows []uint32
	for i := range 256 {
		id := uint32(i) << 16
		term := "m" + strconv.Itoa(i)
		index.Upsert(id, term+" a z")
		terms = append(terms, term)
		rows = append(rows, id)
	}
	const last = ^uint32(0)
	index.Upsert(last, "a z")
	all := append(slices.Clone(rows), last)
	for _, universal := range []string{"a", "z"} {
		query := "absent " + strings.Join(terms, " ") + " " + universal + " M0"
		for _, covered := range []bool{true, false} {
			want := all
			if !covered {
				index.Upsert(last, "other")
				want = rows
			}
			for _, spare := range []int{-1, 0, 1} {
				end := len(want) + 1
				buf := make([]uint32, end+1)
				buf[0], buf[end] = 7, 9
				dst := buf[: 1 : end+spare]
				got := index.MatchAnyInto(dst, query)
				if got[0] != 7 || !slices.Equal(got[1:], want) || buf[end] != 9 ||
					cap(got) != max(end, cap(dst)) || (&got[0] == &buf[0]) != (spare >= 0) ||
					spare < 0 && buf[1] != 0 {
					t.Fatalf("term=%s covered=%t spare=%d len/cap=%d/%d", universal, covered, spare, len(got), cap(got))
				}
			}
		}
		index.Upsert(last, "a z")
	}
}
