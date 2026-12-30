package hatSql

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/kpango/fastime"
)

//go:noinline
func fts135ProfileQueries(run func(), queries int) {
	for range queries {
		run()
	}
}

// Examine all 24-byte stacks. Comparing profile totals to both counters
// distinguishes allocations inside the sample from profile flush overhead.
func fts135SmallSites(records []runtime.MemProfileRecord) map[string]int64 {
	sites := make(map[string]int64)
	for _, r := range records {
		if r.AllocObjects == 0 || r.AllocBytes != 24*r.AllocObjects {
			continue
		}
		frames := runtime.CallersFrames(r.Stack())
		var path []string
		for {
			frame, more := frames.Next()
			path = append(path, fmt.Sprintf("%s:%d", frame.Function, frame.Line))
			if !more {
				break
			}
		}
		sites[strings.Join(path, " ")] += r.AllocObjects
	}
	return sites
}

// IsolateProjectionTimer exposes the same stop and restart checks to
// the external SQL test package. It is absent from production builds.
func IsolateProjectionTimer(t testing.TB) {
	fts135IsolateTimer(t)
}

// Only for dedicated processes running clock-independent projections.
func fts135IsolateTimer(t testing.TB) {
	if !fastime.IsDaemonRunning() {
		t.Fatal("expected default timer")
	}
	fastime.Stop()
	t.Cleanup(func() {
		fastime.StartTimerD(context.Background(), 5*time.Millisecond)
		if !fastime.IsDaemonRunning() {
			t.Error("timer did not restart")
		}
	})
	if fastime.IsDaemonRunning() {
		t.Fatal("timer did not stop")
	}
}

func TestSQLContainsAllocationLedger(t *testing.T) {
	if os.Getenv("HATRIE_CONTAINS_LEDGER") != "1" {
		t.Skip("use make test-sql-contains-allocation-ledger")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires single-P full profiling")
	}
	isolate := os.Getenv("HATRIE_CONTAINS_ISOLATE") == "1"
	if isolate {
		fts135IsolateTimer(t)
		t.Log("isolated default timer")
	}
	tc := fts135Cases()[1]
	if tc.name != "late" {
		t.Fatal("unexpected workload")
	}
	run := tc.runner(t)
	run()
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	var before, after, flushed runtime.MemStats
	runtime.ReadMemStats(&before)
	class := 0
	for i, entry := range before.BySize {
		if entry.Size == 24 {
			class = i
		}
	}
	if class == 0 {
		t.Fatal("missing 24-byte size class")
	}
	n, _ := runtime.MemProfile(nil, true)
	left := make([]runtime.MemProfileRecord, n+1024)
	right := make([]runtime.MemProfileRecord, len(left))
	snapshot := func(dst []runtime.MemProfileRecord) []runtime.MemProfileRecord {
		for range 3 {
			runtime.GC()
		}
		n, ok := runtime.MemProfile(dst, true)
		if !ok {
			t.Fatal("profile truncated")
		}
		return dst[:n]
	}
	for pair := range 8 {
		for arm := range 2 {
			count := 8 * ((pair + arm) % 2)
			a := snapshot(left)
			runtime.ReadMemStats(&before)
			fts135ProfileQueries(run, count)
			runtime.ReadMemStats(&after)
			b := snapshot(right)
			runtime.ReadMemStats(&flushed)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during sample")
			}
			base := fts135SmallSites(a)
			var query, other int64
			for path, objects := range fts135SmallSites(b) {
				delta := objects - base[path]
				if strings.Contains(path, ".fts135ProfileQueries:") {
					query += delta
				} else if delta != 0 {
					other += delta
					t.Logf("pair=%d n=%d outside=%d %s", pair, count, delta, path)
				}
			}
			raw := after.BySize[class].Mallocs - before.BySize[class].Mallocs
			extra := flushed.BySize[class].Mallocs - after.BySize[class].Mallocs
			t.Logf("pair=%d n=%d bytes=%d mallocs=%d raw24=%d flush24=%d query24=%d other24=%d",
				pair, count, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs, raw, extra, query, other)
			if query < 0 || other < 0 || (count == 0 && query != 0) || (count > 0 && query == 0) {
				t.Fatal("inconsistent stack attribution")
			}
			if isolate && (int64(raw) != query || other != 0 || extra != 0) {
				t.Error("unattributed 24-byte allocation with timer stopped")
			}
		}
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
