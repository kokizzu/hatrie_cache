package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"testing"
)

//go:noinline
func fts109UnionBatch(idx *BitmapIndex[int], keys []int, want uint64) bool {
	for range 8 {
		if idx.Union(keys...).Count() != want {
			return false
		}
	}
	return true
}

func TestUnionQueryMemory(t *testing.T) {
	if os.Getenv("UNION_PROFILE") != "query" {
		t.Skip("use make fts109mixed-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	name := runtime.FuncForPC(reflect.ValueOf(fts109UnionBatch).Pointer()).Name()
	for _, tc := range fts109MixedCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, keys, want := tc.build()
			if before, _ := chU13UpdateBytes(t, name); before != 0 {
				t.Fatal("prior union batch")
			}
			if !fts109UnionBatch(idx, keys, want.Count()) {
				t.Fatal("unexpected union count")
			}
			allocated, live := chU13UpdateBytes(t, name)
			runtime.KeepAlive(idx)
			if allocated <= 0 || live != 0 {
				t.Fatalf("allocated=%d live=%d", allocated, live)
			}
			t.Logf("union-memory %s calls=8 allocated=%d live=%d", tc.name, allocated, live)
			// Check the fallback in a fresh process, outside the traced batch.
			// A collection between samples releases previous tiny allocations.
			if tc.name == "otherKey" {
				for range 3 {
					runtime.GC()
					n := testing.AllocsPerRun(32, func() { fts109Result = idx.Union(keys...) })
					t.Logf("isolated otherKey calls=32 allocs=%.0f", n)
				}
			}
		})
	}
}
