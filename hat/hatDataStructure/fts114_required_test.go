package hatDataStructure

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

type fts114Case struct {
	name, query string
	want        []uint32
}

func fts114Fixture() (*TokenPostingsIndex, []fts114Case) {
	terms := make([]string, 128)
	for i := range terms {
		terms[i] = fmt.Sprintf("t%03d", i)
	}
	all := strings.Join(terms, " ")
	idx := NewTokenPostingsIndex()
	idx.Upsert(0, all+" café")
	idx.Upsert(65536, "t000 t127")
	idx.Upsert(^uint32(0), all)
	miss := func(pos int) string {
		copyTerms := append([]string(nil), terms...)
		copyTerms[pos] += "x"
		return strings.Join(copyTerms, " ")
	}
	return idx, []fts114Case{
		{"first", miss(0), nil},
		{"middle", miss(63), nil},
		{"last", miss(127), nil},
		{"complete", all, []uint32{0, ^uint32(0)}},
		{"shortMiss", "T000 absent", nil},
		{"shortHit", "t127 T000", []uint32{0, 65536, ^uint32(0)}},
		{"unicode", "CAFÉ café T000", []uint32{0}},
		{"tokenless", "!? ", nil},
	}
}

func TestFTS114Required(t *testing.T) {
	idx, cases := fts114Fixture()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := idx.MatchAll(tc.query); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("rows %v, want %v", got, tc.want)
			}
			dst := make([]uint32, 1, 8)
			dst[0] = 42
			want := chu13MatchAllReference(idx, []uint32{42}, tc.query)
			got := idx.MatchAllInto(dst, tc.query)
			if !reflect.DeepEqual(got, want) || &got[0] != &dst[0] {
				t.Fatalf("prefix or reuse mismatch: %v, want %v", got, want)
			}
			allocs := testing.AllocsPerRun(5, func() { idx.MatchAllInto(dst, tc.query) })
			t.Logf("FTS114 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS114RequiredLifecycle(t *testing.T) {
	idx, cases := fts114Fixture()
	check := func() {
		t.Helper()
		for _, tc := range cases {
			if got, want := idx.MatchAll(tc.query), chu13MatchAllReference(idx, nil, tc.query); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: %v, want %v", tc.name, got, want)
			}
		}
	}
	for i := 0; i < 3; i++ {
		idx.Upsert(7, cases[i].query)
		check()
		if got := idx.MatchAll(cases[i].query); !reflect.DeepEqual(got, []uint32{7}) {
			t.Fatalf("newly present term %d: %v", i, got)
		}
	}
	idx.Delete(7)
	check()
	if got := idx.MatchAny("absent t127"); !reflect.DeepEqual(got, []uint32{0, 65536, ^uint32(0)}) {
		t.Fatalf("optional terms changed: %v", got)
	}
	idx.Clear()
	check()
}

func BenchmarkFTS114Required(b *testing.B) {
	idx, cases := fts114Fixture()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]uint32, 1, 8)
			dst[0] = 42
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if got := idx.MatchAllInto(dst, tc.query); len(got) != 1+len(tc.want) {
					b.Fatal("unexpected row count")
				}
			}
		})
	}
}
