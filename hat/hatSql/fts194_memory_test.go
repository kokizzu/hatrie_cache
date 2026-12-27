package hatSql

import (
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

//go:noinline
func tokenMemoryBatch(value string, clone bool, held *[32][]string) {
	for i := range held {
		source := value
		if clone {
			source = strings.Clone(value)
		}
		held[i] = TextTokens(source)
	}
}

func batchMemoryBytes(t *testing.T, batch any, released bool) (allocated, live int64) {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete batch profile")
	}
	name := runtime.FuncForPC(reflect.ValueOf(batch).Pointer()).Name()
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		var path []string
		for {
			frame, more := frames.Next()
			path = append(path, frame.Function)
			if frame.Function == name {
				if released && record.InUseBytes() != 0 {
					t.Logf("residual bytes=%d stack=%v", record.InUseBytes(), path)
				}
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

func TestTokenMemory(t *testing.T) {
	if os.Getenv("FTS194_MEMORY") != "1" {
		t.Skip("use make fts194count-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P allocation profiling")
	}
	run := func(name, value string, clone bool) {
		t.Run(name, func(t *testing.T) {
			want := fts194Reference(value)
			var held [32][]string
			// Start GC workers outside the batch so their runtime storage
			// does not appear as retained input or token storage.
			runtime.GC()
			tokenMemoryBatch(value, clone, &held)
			allocated, live := batchMemoryBytes(t, tokenMemoryBatch, false)
			for _, got := range held {
				if len(got) != len(want) || !reflect.DeepEqual(got[:cap(got)], want[:cap(want)]) {
					t.Fatal("token contents or storage changed")
				}
			}
			runtime.KeepAlive(&held)
			clear(held[:])
			total, remaining := batchMemoryBytes(t, tokenMemoryBatch, true)
			if allocated != total || remaining != 0 || (len(want) > 0 && live == 0) {
				t.Fatalf("allocated=%d held=%d total=%d remaining=%d", allocated, live, total, remaining)
			}
			t.Logf("FTS194-memory %s %d %d %d", name, allocated, live, remaining)
		})
	}
	for _, tc := range fts194Inputs {
		run(tc.name, tc.value, false)
	}
	padding := strings.Repeat(" ", 65536-6)
	run("alias", "abc"+padding+"abc", true)
	run("fold", "ABC"+padding+"abc", true)
}
