package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

type fts208Case struct {
	name, query string
	want        []uint32
	capacity    int
}

func fts208Fixture() (*TokenPostingsIndex, []fts208Case) {
	idx := NewTokenPostingsIndex()
	var all, even, both, partial []uint32
	for i := range 8192 {
		id := uint32(i)
		if i == 8191 {
			id = ^uint32(0)
		}
		text := "a b c d e f g h"
		all = append(all, id)
		if i < 4096 {
			partial = append(partial, id)
		}
		if i%2 == 0 {
			text += " even"
			even = append(even, id)
		} else {
			text += " odd"
		}
		if i%4 < 2 {
			text += " half"
			if i%2 == 0 {
				both = append(both, id)
			}
		}
		idx.Upsert(id, text)
	}
	return idx, []fts208Case{
		{"all", "a b c d e f g h", all, len(all)},
		{"onePartial", "a b c d e f g h even", even, len(even)},
		{"twoPartial", "a b even half h", both, len(even)},
		{"ordinary", "even half", both, len(even)},
		{"disjoint", "even odd", nil, len(even)},
		{"single", "EVEN even", even, len(even)},
		{"missing", "a b missing", nil, 0},
		{"pair", "a H h", all, len(all)},
		{"partialOnly", "a b c d e f g h", partial, 7680},
		{"mixedCoverage", "a b c d e f g h", partial, 7168},
	}
}

func (tc fts208Case) index(original *TokenPostingsIndex) *TokenPostingsIndex {
	span := 8
	switch tc.name {
	case "mixedCoverage":
		// Four partial postings each omit 1024 rows. The other four cover all rows.
		span = 4
	case "partialOnly":
		// Each of eight partial postings omits 512 rows.
	default:
		return original
	}
	idx := NewTokenPostingsIndex()
	for i := range 8192 {
		text := tc.query
		if i >= 4096 {
			text = strings.Replace(text, string(rune('a'+i%span)), "", 1)
		}
		idx.Upsert(uint32(i), text)
	}
	return idx
}

func TestFTS208Required(t *testing.T) {
	idx, cases := fts208Fixture()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := tc.index(idx)
			got := idx.MatchAll(tc.query)
			if !slices.Equal(got, tc.want) || cap(got) != tc.capacity || (got == nil) != (tc.capacity == 0) {
				t.Fatalf("unexpected fresh rows or capacity %d/%d", len(got), cap(got))
			}
			for _, spare := range []int{-1, 0, 1} {
				end := 1 + tc.capacity
				buf := make([]uint32, end+1)
				buf[0], buf[end] = 7, 9
				dst := buf[:1:max(1, end+spare)]
				got := idx.MatchAllInto(dst, tc.query)
				if got[0] != 7 || !slices.Equal(got[1:], tc.want) || buf[end] != 9 ||
					cap(got) != max(end, cap(dst)) || (&got[0] == &buf[0]) != (cap(dst) >= end) {
					t.Fatalf("wrong rows or reuse with spare=%d", spare)
				}
			}
			dst := make([]uint32, 1, tc.capacity+1)
			allocs := testing.AllocsPerRun(5, func() { idx.MatchAllInto(dst, tc.query) })
			t.Logf("FTS208 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS208Transitions(t *testing.T) {
	idx := NewTokenPostingsIndex()
	for _, step := range []struct {
		id   uint32
		text string
	}{{0, "a b"}, {65536, "a b"}, {0, "a"}, {65536, "b"}, {0, ""}, {65536, "c"}, {1, "a b"}} {
		idx.Upsert(step.id, step.text)
		want := chu13MatchAllReference(idx, nil, "a b")
		if got := idx.MatchAll("a b"); !slices.Equal(got, want) {
			t.Fatalf("after %v got %v want %v", step, got, want)
		}
	}
}

func BenchmarkFTS208Required(b *testing.B) {
	idx, cases := fts208Fixture()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			idx := tc.index(idx)
			dst := make([]uint32, 1, tc.capacity+1)
			b.ReportAllocs()
			for b.Loop() {
				if got := idx.MatchAllInto(dst, tc.query); len(got) != len(tc.want)+1 {
					b.Fatal("wrong result length")
				}
			}
		})
	}
}
