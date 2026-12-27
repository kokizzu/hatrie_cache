package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

// Run each case in a fresh process. Count only allocation stacks containing
// the two-update closure, excluding index setup, profile reads and queries.
func TestCHU13Memory(t *testing.T) {
	if os.Getenv("CHU13_PROFILE") != "updates" {
		t.Skip("requires isolated update profiling")
	}
	if runtime.MemProfileRate != 1 {
		t.Fatal("requires memprofilerate=1")
	}
	for i, c := range chU13ScratchCases {
		t.Run(c.name, func(t *testing.T) {
			index, run := chU13ScratchRunner(i)
			name := runtime.FuncForPC(reflect.ValueOf(run).Pointer()).Name()
			for range 32 {
				run()
			}
			allocated, live := chU13UpdateBytes(t, name)
			if !slices.Equal(index.MatchAll(c.left), []uint32{1}) {
				t.Fatal("missing membership")
			}
			if index.phrase != nil && !slices.Equal(index.MatchPhrase(c.left), []uint32{1}) {
				t.Fatal("missing phrase")
			}
			runtime.KeepAlive(index)
			index, run = nil, nil
			total, released := chU13UpdateBytes(t, name)
			if allocated == 0 || total != allocated || released != 0 {
				t.Fatalf("allocated=%d total=%d released=%d", allocated, total, released)
			}
			t.Logf("CHU13-memory %s allocated=%d held=%d released=%d", c.name, allocated, live, released)
		})
	}
}

func chU13UpdateBytes(t *testing.T, name string) (allocated, live int64) {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete update profile")
	}
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		for {
			frame, more := frames.Next()
			if frame.Function == name {
				allocated += record.AllocBytes
				live += record.InUseBytes()
				break
			}
			if !more {
				break
			}
		}
	}
	return allocated, live
}
