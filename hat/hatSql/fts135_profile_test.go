package hatSql

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

//go:noinline
func fts135ProfileQueries(run func(), queries int) {
	for range queries {
		run()
	}
}

func fts135Sites(t *testing.T) map[string]int64 {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete profile")
	}
	sites := make(map[string]int64)
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		var site string
		for {
			frame, more := frames.Next()
			if site == "" && strings.Contains(frame.Function, "/hatSql.") {
				site = fmt.Sprintf("%s:%d", frame.Function, frame.Line)
			}
			if strings.HasSuffix(frame.Function, ".fts135ProfileQueries") {
				sites[site] += record.AllocBytes
				break
			}
			if !more {
				break
			}
		}
	}
	return sites
}

func TestSQLContainsAllocationSites(t *testing.T) {
	if os.Getenv("HATRIE_CONTAINS_SITES") != "1" {
		t.Skip("use make test-sql-contains-allocation-sites")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P full profiling")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	for _, tc := range fts135Cases()[:2] {
		queries := map[string]int{"early": 64, "late": 8}[tc.name]
		run := tc.runner(t)
		run()
		before := fts135Sites(t)
		var first map[string]int64
		for sample := range 4 {
			fts135ProfileQueries(run, queries)
			after := fts135Sites(t)
			deltas := make(map[string]int64)
			var total int64
			for site, amount := range after {
				deltas[site] = amount - before[site]
				total += deltas[site]
				if sample > 0 && deltas[site] != first[site] {
					t.Logf("%s sample=%d site=%s change=%d", tc.name, sample, site, deltas[site]-first[site])
				}
			}
			if total <= 0 {
				t.Fatal("missing profile samples")
			}
			if sample == 0 {
				first = deltas
			}
			t.Logf("%s sample=%d total=%d sites=%d", tc.name, sample, total, len(after))
			before = after
		}
	}
}
