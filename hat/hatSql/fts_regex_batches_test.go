package hatSql

import (
	"os"
	"runtime"
	"runtime/debug"
	"testing"
)

// TestSQLRegexAllocationBatches diagnoses resource variance only. Use an
// isolated test process because GC settings and counters are process-wide.
func TestSQLRegexAllocationBatches(t *testing.T) {
	if os.Getenv("HATRIE_REGEX_BATCHES") != "1" {
		t.Skip("use make test-sql-regex-allocation-batches")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("allocation diagnostic requires one Go scheduler thread")
	}
	const queries = 256
	measure := func(run func(), pause bool) (uint64, uint64, uint32) {
		runtime.GC()
		if pause {
			defer debug.SetGCPercent(debug.SetGCPercent(-1))
		}
		run() // Warm the same query before each sample.
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < queries; i++ {
			run()
		}
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs, after.NumGC - before.NumGC
	}
	hit, late := fts134Cases[0], fts146Cases[0]
	if hit.name != "hit" || late.name != "late" {
		t.Fatal("regex control workloads changed")
	}
	for _, tc := range []struct{ name, pattern, text string }{
		{hit.name, hit.pattern, hit.value},
		{late.name, late.pattern, late.text},
	} {
		run := fts134Runner(t, tc.pattern, tc.text)
		for pair := 1; pair <= 8; pair++ {
			for arm := 0; arm < 2; arm++ {
				pause := (pair+arm)%2 == 0
				bytes, allocs, cycles := measure(run, pause)
				if pause && cycles != 0 {
					t.Fatalf("GC during paused batch, check the runtime memory limit")
				}
				t.Logf("%s pair=%d paused=%t queries=%d bytes=%d allocs=%d cycles=%d",
					tc.name, pair, pause, queries, bytes, allocs, cycles)
			}
		}
	}
}
