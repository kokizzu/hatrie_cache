package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

type tr023gWide struct {
	key     string
	pointer *int
	payload [160]byte
}

func TestTR023GWideDestination(t *testing.T) {
	index, err := NewFunctionalIndex(func(row tr023gWide) string { return row.key }, 0)
	if err != nil {
		t.Fatal(err)
	}
	var want []tr023gWide
	for n := 0; n <= 9; n++ {
		if n > 0 {
			id := n
			row := tr023gWide{"hit", &id, [160]byte{159: byte(n)}}
			if err := index.Upsert(uint64(n), row); err != nil {
				t.Fatal(err)
			}
			want = append(want, row)
		}
		for _, capacity := range []int{0, max(0, n-1), n, n + 3} {
			backing := make([]tr023gWide, capacity+1)
			for i := range backing {
				backing[i].key = "untouched"
			}
			got := index.LookupInto("hit", backing[:capacity:capacity])
			if !slices.Equal(got, want) || cap(got) != max(n, capacity) {
				t.Fatalf("hits=%d capacity=%d length=%d cap=%d", n, capacity, len(got), cap(got))
			}
			reused := n <= capacity
			if n > 0 && (&got[0] == &backing[0]) != reused {
				t.Fatalf("hits=%d capacity=%d unexpected alias", n, capacity)
			}
			for i, row := range backing {
				if (!reused || i >= n) && row != (tr023gWide{key: "untouched"}) {
					t.Fatalf("hits=%d capacity=%d changed backing[%d]", n, capacity, i)
				}
			}
		}
	}
}

func tr023gWideRunner(t *testing.T, hits, capacity int) (func() []tr023gWide, []tr023gWide) {
	index, err := NewFunctionalIndex(func(row tr023gWide) string { return row.key }, 128)
	if err != nil {
		t.Fatal(err)
	}
	var want []tr023gWide
	for i := range 1024 {
		row := tr023gWide{"other", &i, [160]byte{159: byte(i)}}
		if i < hits {
			row.key = "hit"
			want = append(want, row)
		}
		if err := index.Upsert(uint64(i), row); err != nil {
			t.Fatal(err)
		}
	}
	var dst []tr023gWide
	if capacity > 0 {
		dst = make([]tr023gWide, capacity)
	}
	return func() []tr023gWide { return index.LookupInto("hit", dst) }, want
}

func tr023gProfile[T comparable](t *testing.T, method any, cell string, grow bool, run func() []T, want []T) {
	// Resolve a concrete method expression. A generic wrapper can name
	// a compiler-generated thunk that never appears on the lookup stack.
	name := runtime.FuncForPC(reflect.ValueOf(method).Pointer()).Name()
	before, held := chU13UpdateBytes(t, name)
	for range 8 {
		if !slices.Equal(run(), want) {
			t.Fatal("profile result mismatch")
		}
	}
	after, live := chU13UpdateBytes(t, name)
	runtime.KeepAlive(run)
	if held != 0 || grow != (after > before) {
		t.Fatalf("unexpected lookup profile held=%d allocated=%d", held, after-before)
	}
	t.Logf("functional-memory %s calls=8 allocated=%d live=%d", cell, after-before, live)
}

func TestFunctionalQueryMemory(t *testing.T) {
	if os.Getenv("FUNCTIONAL_PROFILE") != "query" {
		t.Skip("requires isolated functional profile")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	for _, tc := range tr023gCases {
		t.Run(tc.name, func(t *testing.T) {
			run, want := tr023gRunner(t, tc.hits, tc.cap)
			tr023gProfile(t, (*FunctionalIndex[tr023gRow, uint64]).LookupInto, tc.name, tc.cap < tc.hits, run, want)
		})
		t.Run("wide-"+tc.name, func(t *testing.T) {
			run, want := tr023gWideRunner(t, tc.hits, tc.cap)
			tr023gProfile(t, (*FunctionalIndex[tr023gWide, string]).LookupInto, "wide-"+tc.name, tc.cap < tc.hits, run, want)
		})
	}
}
