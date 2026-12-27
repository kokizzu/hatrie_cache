package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

var fts147Cases = []struct{ name, query string }{
	{"three", "a b c"},
	{"overlap", "C b a a absent"},
	{"eight", "a b c d e f g h"},
	{"pair", "a b"},
	{"single", "missing a"},
	{"mixed", "a b rare"},
	{"multi", "a b split"},
	{"sparse", "rare few tiny"},
}

func fts147Fixture(tb testing.TB, name, query string) func() {
	tb.Helper()
	index := NewTokenPostingsIndex()
	selected := strings.Fields(strings.ToLower(query))
	var want []uint32
	for i := 0; i < 16384; i++ {
		id := uint32(i)
		if name == "overlap" {
			id += 0xffffc000
		}
		text := []string{"a b d e", "b c f g", "a c h d", "e f g h"}[i%4]
		if name == "overlap" {
			text = "a b c"
		}
		if i < 3 {
			text += " rare few tiny"
		}
		if i == 0 {
			text += " split"
		}
		index.Upsert(id, text)
		for _, term := range strings.Fields(text) {
			if slices.Contains(selected, term) {
				want = append(want, id)
				break
			}
		}
	}
	if name == "multi" {
		index.Upsert(1<<16, "split")
		want = append(want, 1<<16)
	}
	if got := index.MatchAny(query); !slices.Equal(got, want) || cap(got) != len(want) {
		tb.Fatalf("fresh result len/cap %d/%d, want %d sorted rows", len(got), cap(got), len(want))
	}
	dst := make([]uint32, 1, len(want)+1)
	dst[0] = 99
	run := func() {
		got := index.MatchAnyInto(dst, query)
		if len(got) != len(want)+1 || &got[0] != &dst[0] || got[0] != 99 || !slices.Equal(got[1:], want) {
			tb.Fatal("wrong rows, prefix or destination reuse")
		}
	}
	run()
	return run
}

func TestFTS147Lifecycle(t *testing.T) {
	index := NewTokenPostingsIndex()
	const n = RoaringBitmapArrayMaxSize + 1
	want := make([]uint32, n)
	for i := range want {
		want[i] = uint32(i)
		index.Upsert(uint32(i), "a b c")
		index.Upsert(65536+uint32(i), "other")
	}
	if got := index.MatchAny("a b other"); len(got) != 2*n || got[n] != 65536 {
		t.Fatal("different high keys were combined")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < n; i++ {
			index.Upsert(uint32(i), "a b")
		}
	}()
	for range 32 {
		if got := index.MatchAny("a b c"); !slices.Equal(got, want) {
			<-done
			t.Fatal("lost rows during dense to sparse transition")
		}
	}
	<-done
	index.Upsert(42, "replacement")
	index.Delete(43)
	if got := index.MatchAny("a b replacement"); len(got) != n-1 || got[42] != 42 || got[43] != 44 {
		t.Fatal("stale rows after replacement and deletion")
	}
}

func TestFTS147Window(t *testing.T) {
	for _, tc := range fts147Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := fts147Fixture(t, tc.name, tc.query)
			t.Logf("FTS147 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS147Window(b *testing.B) {
	for _, tc := range fts147Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := fts147Fixture(b, tc.name, tc.query)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
