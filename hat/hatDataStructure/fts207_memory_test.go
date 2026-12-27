package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"testing"
)

func TestCoverQueryMemory(t *testing.T) {
	if os.Getenv("COVER_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	name := runtime.FuncForPC(reflect.ValueOf((*TokenPostingsIndex).MatchAnyInto).Pointer()).Name()
	for _, tc := range fts147Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := fts147Fixture(t, tc.name, tc.query)
			// Exclude the fresh and reused destination checks in fixture setup.
			before, held := chU13UpdateBytes(t, name)
			for range 8 {
				run()
			}
			after, live := chU13UpdateBytes(t, name)
			runtime.KeepAlive(run)
			if held != 0 {
				t.Fatalf("fixture retained %d query bytes", held)
			}
			t.Logf("cover-memory %s calls=8 allocated=%d live=%d", tc.name, after-before, live)
		})
	}
}
