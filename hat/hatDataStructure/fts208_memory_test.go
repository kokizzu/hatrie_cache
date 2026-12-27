package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

// Run one case per process so the MatchAllInto profile contains only
// these eight calls. Fixture construction uses Upsert exclusively.
func TestRequiredQueryMemory(t *testing.T) {
	if os.Getenv("REQUIRED_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	name := runtime.FuncForPC(reflect.ValueOf((*TokenPostingsIndex).MatchAllInto).Pointer()).Name()
	idx, cases := fts208Fixture()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := tc.index(idx)
			dst := make([]uint32, 1, tc.capacity+1)
			dst[0] = 42
			if before, _ := chU13UpdateBytes(t, name); before != 0 {
				t.Fatal("prior MatchAllInto allocations in isolated profile")
			}
			for range 8 {
				got := idx.MatchAllInto(dst, tc.query)
				if &got[0] != &dst[0] || got[0] != 42 || !slices.Equal(got[1:], tc.want) {
					t.Fatal("unexpected result or output buffer")
				}
			}
			allocated, live := chU13UpdateBytes(t, name)
			runtime.KeepAlive(idx)
			runtime.KeepAlive(dst)
			t.Logf("required-memory %s calls=8 allocated=%d live=%d", tc.name, allocated, live)
		})
	}
}
