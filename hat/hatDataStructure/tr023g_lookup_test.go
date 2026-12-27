package hatDataStructure

import (
	"math/rand"
	"slices"
	"testing"
)

type tr023gRow struct {
	id, key, version uint64
}

func tr023gIndex(tb testing.TB) *FunctionalIndex[tr023gRow, uint64] {
	index, err := NewFunctionalIndex(func(v tr023gRow) uint64 { return v.key }, 128)
	if err != nil {
		tb.Fatal(err)
	}
	return index
}

func TestTR023GLifecycle(t *testing.T) {
	index := tr023gIndex(t)
	rng := rand.New(rand.NewSource(23))
	var ordered []tr023gRow
	scratch := make([]tr023gRow, 64)
	for step := range 4096 {
		id := uint64(rng.Intn(64))
		v := tr023gRow{id, uint64(rng.Intn(5)), uint64(step)}
		pos := slices.IndexFunc(ordered, func(row tr023gRow) bool { return row.id == id })
		switch {
		case step%509 == 508:
			index.Clear()
			ordered = ordered[:0]
		case rng.Intn(4) == 0:
			if index.Delete(id) != (pos >= 0) {
				t.Fatalf("step %d delete %d", step, id)
			}
			if pos >= 0 {
				ordered = slices.Delete(ordered, pos, pos+1)
			}
		default:
			if err := index.Upsert(id, v); err != nil {
				t.Fatal(err)
			}
			if pos >= 0 && ordered[pos].key == v.key {
				ordered[pos] = v
			} else {
				if pos >= 0 {
					ordered = slices.Delete(ordered, pos, pos+1)
				}
				ordered = append(ordered, v)
			}
		}
		if index.Len() != len(ordered) {
			t.Fatalf("step %d length mismatch", step)
		}
		for key := range uint64(6) {
			got := index.LookupInto(key, scratch)
			ids := index.LookupIDs(key)
			if len(got) != len(ids) || &got[:1][0] != &scratch[0] {
				t.Fatalf("step %d key %d scratch or posting mismatch", step, key)
			}
			n := 0
			for _, row := range ordered {
				if row.key == key {
					if n >= len(got) || got[n] != row || ids[n] != row.id {
						t.Fatalf("step %d key %d position %d want %+v", step, key, n, row)
					}
					n++
				}
			}
			if len(got) != n || !slices.Equal(index.Lookup(key), got) {
				t.Fatalf("step %d key %d unexpected values", step, key)
			}
		}
	}
}

var tr023gCases = []struct {
	name      string
	hits, cap int
}{
	{"eight", 8, 8}, {"one", 1, 1}, {"two", 2, 2}, {"three", 3, 3},
	{"large", 128, 128}, {"miss", 0, 8}, {"fresh", 8, 0}, {"short", 8, 7},
}

func tr023gRunner(tb testing.TB, hits, capacity int) (func() []tr023gRow, []tr023gRow) {
	index := tr023gIndex(tb)
	var want []tr023gRow
	for i := range 1024 {
		row := tr023gRow{uint64(i), 1, uint64(3 * i)}
		if i < hits {
			row.key = 0
			want = append(want, row)
		}
		if err := index.Upsert(row.id, row); err != nil {
			tb.Fatal(err)
		}
	}
	var dst []tr023gRow
	if capacity > 0 {
		dst = make([]tr023gRow, capacity)
	}
	return func() []tr023gRow { return index.LookupInto(0, dst) }, want
}

func TestTR023GLookup(t *testing.T) {
	for _, tc := range tr023gCases {
		t.Run(tc.name, func(t *testing.T) {
			run, want := tr023gRunner(t, tc.hits, tc.cap)
			allocs := testing.AllocsPerRun(100, func() {
				if got := run(); !slices.Equal(got, want) || got == nil || cap(got) != max(tc.hits, tc.cap) {
					t.Fatalf("got %v cap %d", got, cap(got))
				}
			})
			if tc.cap >= tc.hits && allocs != 0 {
				t.Fatalf("scratch allocated %v", allocs)
			}
			t.Logf("TR023G %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkTR023GLookup(b *testing.B) {
	for _, tc := range tr023gCases {
		b.Run(tc.name, func(b *testing.B) {
			run, want := tr023gRunner(b, tc.hits, tc.cap)
			b.ReportAllocs()
			var got []tr023gRow
			for b.Loop() {
				got = run()
			}
			if !slices.Equal(got, want) {
				b.Fatal("posting mismatch")
			}
		})
	}
}
