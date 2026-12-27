package hatDataStructure

import (
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func phraseQueryIndex(t testing.TB) *TokenPostingsIndex {
	idx := NewTokenPostingsIndexWithPhrases()
	for i := range uint32(130) {
		idx.Upsert(i+1, fmt.Sprintf("seed%d", i))
	}
	if idx.termIDs["seed0"] != 0 || idx.termIDs["seed129"] != 129 {
		t.Fatal("fixture needs one- and two-byte IDs")
	}
	return idx
}

var phraseQueryCases = []struct {
	name, query string
}{
	{"pair", "seed0 seed129"},
	{"fit", strings.Repeat("seed129 ", 8)},
	{"spill", strings.Repeat("seed129 ", 8) + "seed0"},
	{"sixteen", strings.Repeat("seed0 ", 16)},
	{"seventeen", strings.Repeat("seed0 ", 17)},
	{"long", strings.Repeat("seed0 seed129 ", 64)},
	{"wide", strings.Repeat("seed16384 ", 8)},
}

func seedWideQuery(t testing.TB, idx *TokenPostingsIndex, name string) {
	if name != "wide" {
		return
	}
	for i := uint32(130); i <= 16384; i++ {
		idx.Upsert(i+1000, fmt.Sprintf("seed%d", i))
	}
	if idx.termIDs["seed16384"] < 16384 {
		t.Fatal("fixture needs a three-byte ID")
	}
}

// Use the same one-row queries and reusable destination as the byte profiles.
func phraseQueryRun(t testing.TB, api, name, query string) func() bool {
	idx := phraseQueryIndex(t)
	seedWideQuery(t, idx, name)
	idx.Upsert(0, query)
	if api == "append" {
		dst := make([]uint32, 0, 8)
		return func() bool {
			got := idx.MatchPhraseInto(dst, query)
			return len(got) == 1 && got[0] == 0
		}
	}
	return func() bool {
		count := 0
		return idx.VisitPhrase(query, func(row uint32) bool {
			count++
			return row == 0
		}) && count == 1
	}
}

func TestCHU13QueryPlan(t *testing.T) {
	for _, api := range []string{"append", "visit"} {
		for _, tc := range phraseQueryCases {
			t.Run(api+tc.name, func(t *testing.T) {
				run := phraseQueryRun(t, api, tc.name, tc.query)
				for range 8 {
					if !run() {
						t.Fatal("expected exactly row zero")
					}
				}
			})
		}
	}
}

func BenchmarkCHU13QueryPlan(b *testing.B) {
	for _, api := range []string{"append", "visit"} {
		for _, tc := range phraseQueryCases {
			b.Run(api+tc.name, func(b *testing.B) {
				run := phraseQueryRun(b, api, tc.name, tc.query)
				b.ReportAllocs()
				for b.Loop() {
					if !run() {
						b.Fatal("expected exactly row zero")
					}
				}
			})
		}
	}
}

func TestPhraseQueryMemory(t *testing.T) {
	if os.Getenv("PHRASE_PROFILE") != "query" {
		t.Skip("requires isolated phrase profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	for _, tc := range phraseQueryCases {
		for _, api := range []string{"append", "visit"} {
			cell := api + tc.name
			t.Run(cell, func(t *testing.T) {
				idx := phraseQueryIndex(t)
				seedWideQuery(t, idx, tc.name)
				idx.Upsert(0, tc.query)
				dst := make([]uint32, 0, 8)
				method := reflect.ValueOf((*TokenPostingsIndex).MatchPhraseInto)
				if api == "visit" {
					method = reflect.ValueOf((*TokenPostingsIndex).VisitPhrase)
				}
				for range 8 {
					if api == "append" {
						if got := idx.MatchPhraseInto(dst, tc.query); len(got) != 1 || got[0] != 0 {
							t.Fatal("wrong row")
						}
					} else {
						count := 0
						if !idx.VisitPhrase(tc.query, func(row uint32) bool {
							count++
							return row == 0
						}) || count != 1 {
							t.Fatal("wrong visit")
						}
					}
				}
				allocated, live := chU13UpdateBytes(t, runtime.FuncForPC(method.Pointer()).Name())
				runtime.KeepAlive(idx)
				t.Logf("phrase-memory %s calls=8 allocated=%d live=%d", cell, allocated, live)
			})
		}
	}
}

func TestCHU13QueryBytes(t *testing.T) {
	for _, tc := range phraseQueryCases {
		t.Run(tc.name, func(t *testing.T) {
			idx := phraseQueryIndex(t)
			seedWideQuery(t, idx, tc.name)
			const last = ^uint32(0)
			idx.Upsert(last, tc.query)
			idx.Upsert(0, "prefix "+tc.query+" suffix")
			// Repeated pairs alone must not satisfy a longer query.
			idx.Upsert(201, "seed129 seed129 seed0 seed0")
			want := []uint32{0, last}
			if got := idx.MatchPhrase(tc.query); !slices.Equal(got, want) {
				t.Fatalf("MatchPhrase = %v", got)
			}
			dst := make([]uint32, 1, 8)
			dst[0] = 42
			var got []uint32
			a := testing.AllocsPerRun(32, func() { got = idx.MatchPhraseInto(dst, tc.query) })
			if !slices.Equal(got, []uint32{42, 0, last}) {
				t.Fatalf("append = %v", got)
			}
			rows := make([]uint32, 0, 2)
			v := testing.AllocsPerRun(32, func() {
				rows = rows[:0]
				if !idx.VisitPhrase(tc.query, func(row uint32) bool {
					rows = append(rows, row)
					return true
				}) {
					t.Fatal("unexpected stop")
				}
			})
			if !slices.Equal(rows, want) {
				t.Fatalf("visit = %v", rows)
			}
			rows = rows[:0]
			if idx.VisitPhrase(tc.query, func(row uint32) bool {
				rows = append(rows, row)
				return false
			}) || !slices.Equal(rows, want[:1]) {
				t.Fatalf("early stop = %v", rows)
			}
			t.Logf("CHU13S query%s allocs=%.0f visit=%.0f", tc.name, a, v)
		})
	}
}
