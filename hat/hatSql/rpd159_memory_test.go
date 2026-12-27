package hatSql

import (
	"os"
	"runtime"
	"testing"
)

// Keep setup and the retained-row parity check outside the measured stack.
//
//go:noinline
func rowBinaryMemoryBatch(run func()) {
	for range 8 {
		run()
	}
}

func TestRowbinaryQueryMemory(t *testing.T) {
	if os.Getenv("ROWBINARY_PROFILE") != "query" {
		t.Skip("use make rpd159-memory")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	for _, tc := range rpd159Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			runtime.GC()
			rowBinaryMemoryBatch(run)
			allocated, live := batchMemoryBytes(t, rowBinaryMemoryBatch, true)
			runtime.KeepAlive(run)
			if allocated <= 0 || live != 0 {
				t.Fatalf("allocated=%d live=%d", allocated, live)
			}
			t.Logf("rowbinary-memory %s calls=8 allocated=%d live=%d", tc.name, allocated, live)
		})
	}
}
