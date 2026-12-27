package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
)

type phraseMissCase struct {
	name, query string
	want        []uint32
}

func phraseMissFixture(t testing.TB) (*TokenPostingsIndex, []phraseMissCase) {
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
	return idx, []phraseMissCase{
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
	}
}

func TestCHU13Miss(t *testing.T) {
	idx, cases := phraseMissFixture(t)
	for _, tc := range cases {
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

func phraseMissReader(idx *TokenPostingsIndex, tc phraseMissCase, api string) func() bool {
	if api == "append" {
		dst := make([]uint32, 1, 8)
		dst[0] = 42
		return func() bool {
			got := idx.MatchPhraseInto(dst, tc.query)
			return len(got) > 0 && &got[0] == &dst[0] && got[0] == 42 && slices.Equal(got[1:], tc.want)
		}
	}
	return func() bool {
		var first uint32
		count := 0
		done := idx.VisitPhrase(tc.query, func(row uint32) bool {
			count++
			first = row
			return false
		})
		if len(tc.want) == 0 {
			return done && count == 0
		}
		return !done && count == 1 && first == tc.want[0]
	}
}

func TestCHU13MissPlan(t *testing.T) {
	checkPhraseMissReaders(t, false)
}

func TestMissQueryMemory(t *testing.T) {
	if os.Getenv("MISS_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	checkPhraseMissReaders(t, true)
}

func checkPhraseMissReaders(t *testing.T, profile bool) {
	idx, cases := phraseMissFixture(t)
	for _, api := range []string{"append", "visit"} {
		method := reflect.ValueOf((*TokenPostingsIndex).MatchPhraseInto)
		if api == "visit" {
			method = reflect.ValueOf((*TokenPostingsIndex).VisitPhrase)
		}
		for _, tc := range cases {
			cell := api + tc.name
			t.Run(cell, func(t *testing.T) {
				run := phraseMissReader(idx, tc, api)
				for range 8 {
					if !run() {
						t.Fatal("phrase reader changed result")
					}
				}
				if profile {
					allocated, live := chU13UpdateBytes(t, runtime.FuncForPC(method.Pointer()).Name())
					runtime.KeepAlive(run)
					t.Logf("miss-memory %s calls=8 allocated=%d live=%d", cell, allocated, live)
				}
			})
		}
	}
}

func BenchmarkCHU13MissPlan(b *testing.B) {
	idx, cases := phraseMissFixture(b)
	for _, api := range []string{"append", "visit"} {
		for _, tc := range cases {
			b.Run(api+tc.name, func(b *testing.B) {
				run := phraseMissReader(idx, tc, api)
				b.ReportAllocs()
				for b.Loop() {
					if !run() {
						b.Fatal("phrase reader changed result")
					}
				}
			})
		}
	}
}
