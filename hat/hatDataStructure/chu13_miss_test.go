package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestCHU13Miss(t *testing.T) {
	idx := phraseQueryIndex(t)
	run := strings.Repeat("seed0 ", 128)
	idx.Upsert(0, run+"seed129")
	const last = ^uint32(0)
	idx.Upsert(last, run+"seed129")
	// A deleted term must still miss after another word takes its ID.
	idx.Upsert(200, "absent")
	idx.Delete(200)
	idx.Upsert(201, "replacement")
	hits := []uint32{0, last}
	for _, tc := range []struct {
		name, query string
		want        []uint32
	}{
		{"empty", "!!", nil},
		{"singleMiss", "ABSENT", nil},
		{"eight", "absent " + strings.Repeat("seed0 ", 7), nil},
		{"nine", "absent " + strings.Repeat("seed0 ", 8), nil},
		{"first", "absent " + run, nil},
		{"second", "seed0 absent " + run, nil},
		{"last", run + "absent", nil},
		{"noPair", "seed129 seed0", nil},
		{"one", "SEED129", []uint32{0, 130, last}},
		{"two", "seed0 SEED129", hits},
		{"long", run + "seed129", hits},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := make([]uint32, 1, 8)
			dst[0] = 42
			var got []uint32
			a := testing.AllocsPerRun(32, func() { got = idx.MatchPhraseInto(dst, tc.query) })
			if !slices.Equal(got, append([]uint32{42}, tc.want...)) || &got[0] != &dst[0] {
				t.Fatalf("unexpected append %v", got)
			}
			if rows := idx.MatchPhrase(tc.query); !slices.Equal(rows, tc.want) || (tc.want == nil && rows != nil) {
				t.Fatalf("unexpected rows %v", rows)
			}
			rows := make([]uint32, 0, 4)
			v := testing.AllocsPerRun(32, func() {
				rows = rows[:0]
				done := idx.VisitPhrase(tc.query, func(row uint32) bool {
					rows = append(rows, row)
					return false
				})
				if done != (len(tc.want) == 0) {
					t.Fatal("wrong stop status")
				}
			})
			if !slices.Equal(rows, tc.want[:min(1, len(tc.want))]) {
				t.Fatalf("unexpected visits %v", rows)
			}
			t.Logf("CHU13S miss%s allocs=%.0f visit=%.0f", tc.name, a, v)
		})
	}
}
