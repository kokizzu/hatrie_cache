package hatSql

import (
	"os"
	"runtime"
	"runtime/debug"
	"strings"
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
		batches := sqlAllocationBatches
		var before, after runtime.MemStats
		if os.Getenv("HATRIE_REGEX_SCHEDULED") == "1" {
			batches = regexScheduledBatches
			runtime.ReadMemStats(&before)
		}
		for range 16384 {
			run()
		}
		if os.Getenv("HATRIE_REGEX_SCHEDULED") == "1" {
			runtime.ReadMemStats(&after)
			t.Logf("warmup queries=16384 bytes=%d allocs=%d cycles=%d",
				after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs, after.NumGC-before.NumGC)
		}
		t.Log("resolver warmup complete")
		for _, tc := range fts134Cases {
			batches(t, "literal_"+tc.name, queries, fts134Runner(t, tc.pattern, tc.value))
		}
		for _, tc := range fts146Cases {
			batches(t, "suffix_"+tc.name, queries, fts134Runner(t, tc.pattern, tc.text))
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

// Both arms use primary. Count all GC and pool costs inside each batch.
func regexScheduledBatches(t *testing.T, name string, queries int, run func()) {
	for pair := 1; pair <= 8; pair++ {
		order := "AB"
		if pair%2 == 0 {
			order = "BA"
		}
		for _, arm := range order {
			runtime.GC()
			run()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for i := range queries {
				if i%32 == 0 {
					runtime.GC()
				}
				run()
			}
			runtime.ReadMemStats(&after)
			t.Logf("%s pair=%d arm=%c queries=%d bytes=%d allocs=%d cycles=%d",
				name, pair, arm, queries, after.TotalAlloc-before.TotalAlloc,
				after.Mallocs-before.Mallocs, after.NumGC-before.NumGC)
		}
	}
}

type regexQuerySite struct {
	size int64
	site string
}

// Exclude the warmup and profile reader. Separate regex pool bookkeeping
// from other allocations under the same eight measured queries.
func regexPoolSites(t *testing.T) map[regexQuerySite]int64 {
	return queryAllocationSites(t, false)
}

func queryAllocationSites(t *testing.T, includeWorkers bool) map[regexQuerySite]int64 {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete pool profile")
	}
	sites := make(map[regexQuerySite]int64)
	for _, record := range records[:n] {
		if record.AllocObjects == 0 {
			continue
		}
		frames := runtime.CallersFrames(record.Stack())
		var pin, regex bool
		var site string
		for {
			frame, more := frames.Next()
			if site == "" && (!strings.HasPrefix(frame.Function, "runtime.") ||
				frame.Function == "runtime.buildTypeAssertCache" || frame.Function == "runtime.buildInterfaceSwitchCache") {
				site = frame.Function
			}
			pin = pin || frame.Function == "sync.(*Pool).pinSlow"
			regex = regex || strings.HasPrefix(frame.Function, "regexp.")
			// Worker stacks end outside the query marker. Their warmup must
			// finish before taking the initial snapshot.
			worker := includeWorkers && (strings.Contains(frame.Function, ".wrapSQLSourceWorkers.func") ||
				strings.Contains(frame.Function, ".executeSQLQueryWithMetricsOuter.func"))
			if worker || strings.HasSuffix(frame.Function, ".fts135ProfileQueries") {
				if pin && regex {
					site = "regexPool"
				}
				sites[regexQuerySite{record.AllocBytes / record.AllocObjects, site}] += record.AllocObjects
				break
			}
			if !more {
				break
			}
		}
	}
	return sites
}

func TestSQLRegexPoolSites(t *testing.T) {
	if os.Getenv("HATRIE_REGEX_POOL") != "1" {
		t.Skip("use make test-sql-regex-pool-sites")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P full profiling")
	}
	fts135IsolateTimer(t)
	t.Log("isolated default timer")
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	check := func(name string, run func()) {
		var first map[regexQuerySite]int64
		for _, collect := range []bool{false, true, true, false} {
			base := regexPoolSites(t)
			run()
			if collect {
				runtime.GC()
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			fts135ProfileQueries(run, 8)
			runtime.ReadMemStats(&after)
			if after.NumGC != before.NumGC {
				t.Fatal("unexpected collection during measurement")
			}
			sites := regexPoolSites(t)
			for site, count := range base {
				sites[site] -= count
			}
			if first == nil {
				first = sites
			}
			pool := make(map[int64]int64)
			for site, count := range sites {
				if site.site == "regexPool" {
					pool[site.size] += count
				} else if count != first[site] {
					t.Logf("%s gc=%t site=%s size=%d objects=%d first=%d",
						name, collect, site.site, site.size, count, first[site])
				}
			}
			t.Logf("%s gc=%t bytes=%d mallocs=%d pool=%v", name, collect,
				after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs, pool)
			want := int64(0)
			if collect {
				want = 1
			}
			if pool[8] != want || pool[128] != want {
				t.Error("unexpected pool allocation counts")
			}
		}
	}
	for _, tc := range fts134Cases {
		check("literal_"+tc.name, fts134Runner(t, tc.pattern, tc.value))
	}
	for _, tc := range fts146Cases {
		check("suffix_"+tc.name, fts134Runner(t, tc.pattern, tc.text))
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
