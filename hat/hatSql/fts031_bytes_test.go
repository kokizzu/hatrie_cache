package hatSql

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

// Isolate textContains from SQL result and parser allocations. The
// process-wide counters require a dedicated single-processor binary.
func TestSQLStreamResources(t *testing.T) {
	if os.Getenv("FTS031_BYTES") != "1" {
		t.Skip("use make fts031stream-bytes")
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("expected GOMAXPROCS=1")
	}
	cases := fts031Cases()
	terms := "a b c d e f g h i j k l m n o p"
	for n := 1; n <= 16; n++ {
		query := terms[:2*n-1]
		query += strings.Repeat("!", 32-len(query))
		cases = append(cases, fts135Case{fmt.Sprintf("terms%d", n), "", query, false})
	}
	cases = append(cases, fts135Case{"fallback", "", terms + "!!", false})
	if os.Getenv("FTS031_SIZED") == "1" {
		cases = append(cases, sizedTermCases()...)
	}
	for _, tc := range cases {
		func() {
			runtime.GC()
			defer debug.SetGCPercent(debug.SetGCPercent(-1))
			check := func() {
				if textContains(tc.value, tc.query) != tc.want {
					t.Fatalf("incorrect membership for %s", tc.name)
				}
			}
			check()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 64 {
				check()
			}
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("GC during resource sample")
			}
			t.Logf("FTS031-bytes %s %d %d", tc.name, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
		}()
	}
}
