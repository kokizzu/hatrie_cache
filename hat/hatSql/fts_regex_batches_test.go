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
	hit, late := fts134Cases[0], fts146Cases[0]
	if hit.name != "hit" || late.name != "late" {
		t.Fatal("regex control workloads changed")
	}
	if os.Getenv("HATRIE_REGEX_COMBINED") == "1" {
		if os.Getenv("GOGC") != "100" {
			t.Fatal("combined regex diagnostic requires normal GC")
		}
		fts135IsolateTimer(t)
		t.Log("isolated default timer")
		run := fts134Runner(t, hit.pattern, hit.value)
		for range 16384 {
			run()
		}
		t.Log("resolver warmup complete")
		for _, tc := range fts134Cases {
			sqlAllocationBatches(t, "literal_"+tc.name, queries, fts134Runner(t, tc.pattern, tc.value))
		}
		for _, tc := range fts146Cases {
			sqlAllocationBatches(t, "suffix_"+tc.name, queries, fts134Runner(t, tc.pattern, tc.text))
		}
		return
	}
	for _, tc := range []struct{ name, pattern, text string }{
		{hit.name, hit.pattern, hit.value},
		{late.name, late.pattern, late.text},
	} {
		sqlAllocationBatches(t, tc.name, queries, fts134Runner(t, tc.pattern, tc.text))
	}
}

func fts135WarmResolver(t testing.TB, cases []fts135Case) {
	tc := cases[len(cases)-1]
	if tc.name != "unicode" {
		t.Fatal("review resolver warmup workload")
	}
	run := tc.runner(t)
	for range 16384 {
		run()
	}
}

func fts135Prepare(t testing.TB) {
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "100" {
		t.Fatal("schedule 002 requires one scheduler thread and normal GC")
	}
	fts135IsolateTimer(t)
	fts135WarmResolver(t, fts135Cases())
}

func TestFTS135Preparation(t *testing.T) {
	if os.Getenv("HATRIE_FTS135_002") != "1" {
		t.Skip("requires dedicated schedule 002 process")
	}
	fts135Prepare(t)
	for _, tc := range fts135Cases() {
		tc.runner(t)()
	}
}

func TestSQLContainsAllocationBatches(t *testing.T) {
	if os.Getenv("HATRIE_CONTAINS_BATCHES") != "1" {
		t.Skip("use make test-sql-contains-allocation-batches")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("allocation diagnostic requires one Go scheduler thread")
	}
	cases := fts135Cases()
	if os.Getenv("HATRIE_CONTAINS_ISOLATE") == "1" {
		fts135IsolateTimer(t)
		t.Log("isolated default timer")
	}
	if os.Getenv("HATRIE_CONTAINS_WARM") == "1" {
		fts135WarmResolver(t, cases)
		t.Log("resolver warmup complete")
	}
	for _, tc := range cases {
		queries := 64
		switch tc.name {
		case "late", "absent", "eight", "single256":
			queries = 8 // Bound live memory when collection is paused.
		case "early", "nine", "single32", "unicode":
		default:
			t.Fatal("review CONTAINS workload", tc.name)
		}
		sqlAllocationBatches(t, tc.name, queries, tc.runner(t))
	}
}

func sqlAllocationBatches(t *testing.T, name string, queries int, run func()) {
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
	for pair := 1; pair <= 8; pair++ {
		for arm := 0; arm < 2; arm++ {
			pause := (pair+arm)%2 == 0
			bytes, allocs, cycles := measure(run, pause)
			if pause && cycles != 0 {
				t.Fatalf("GC during paused batch, check the runtime memory limit")
			}
			t.Logf("%s pair=%d paused=%t queries=%d bytes=%d allocs=%d cycles=%d",
				name, pair, pause, queries, bytes, allocs, cycles)
		}
	}
}
