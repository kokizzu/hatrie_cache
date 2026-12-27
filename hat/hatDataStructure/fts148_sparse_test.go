package hatDataStructure

import (
	"math"
	"strings"
	"testing"
)

var fts148Cases = []struct{ name, query string }{
	{"interleaved", "odd even"},
	{"overlap", "first second"},
	{"separate", "high even"},
	{"repeated", "Odd odd EVEN absent"},
	{"dense", "all even"},
	{"multi", "split first"},
	{"three", "odd first second"},
	{"single", "even missing"},
}

func fts148Index() *TokenPostingsIndex {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i < 8192; i++ {
		text := "all " + [2]string{"even", "odd"}[i%2]
		if i < 3072 {
			text += " first first"
		}
		if i >= 1024 && i < 4096 {
			text += " second"
		}
		if i == 0 {
			text += " split"
		}
		idx.Upsert(i, text)
	}
	for i := uint32(0); i < 1024; i++ {
		idx.Upsert(math.MaxUint32-i, "high split")
	}
	return idx
}

func TestFTS148Sparse(t *testing.T) {
	idx := fts148Index()
	for _, tc := range fts148Cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, tc.query, opts)
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS148 %s allocs=%.0f", tc.name, n)
		})
	}
}

func TestFTS148Lifecycle(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i, text := range []string{"a", "a b", "b", strings.Repeat("a b ", 16)} {
		idx.Upsert(math.MaxUint32-uint32(i), text)
	}
	check := func() {
		for _, q := range []string{"a b", "b a a", "a c"} {
			for _, limit := range []int{1, 3, 10} {
				checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: limit})
				checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: limit, K1: math.MaxFloat64, B: 1})
			}
		}
	}
	check()
	idx.Delete(math.MaxUint32 - 2)
	idx.Upsert(math.MaxUint32-1, "a")
	idx.Upsert(math.MaxUint32-3, "a")
	idx.Upsert(0, "c")
	check()
	idx.Upsert(math.MaxUint32, "a b")
	check()
}

func TestFTS148Concurrent(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	idx.Upsert(0, "a b")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := uint32(1); i <= 500; i++ {
			idx.Upsert(i, "b")
			idx.Delete(i)
		}
	}()
	for range 500 {
		rows, err := idx.MatchRanked("a b", TokenPostingsRankOptions{Limit: 3})
		if err != nil || len(rows) < 1 || len(rows) > 2 || rows[0].Row != 0 && rows[len(rows)-1].Row != 0 ||
			len(rows) == 2 && rows[0].Row == rows[1].Row {
			<-done
			t.Fatalf("unexpected concurrent result %v, %v", rows, err)
		}
	}
	<-done
	checkFTS112(t, idx, "a b", TokenPostingsRankOptions{Limit: 3})
}

func BenchmarkFTS148Sparse(b *testing.B) {
	idx := fts148Index()
	for _, tc := range fts148Cases {
		b.Run(tc.name, func(b *testing.B) {
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
