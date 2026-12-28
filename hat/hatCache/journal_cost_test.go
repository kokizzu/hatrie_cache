package hatCache

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

type journalCostFixture struct{ testing.TB }

// Keep random temporary directory suffixes from changing allocator size classes.
func (f journalCostFixture) TempDir() string {
	root := f.TB.TempDir()
	padding := 128 - len(root) - 1
	if padding < 1 {
		f.Fatal("journal cost fixture needs a shorter temporary root")
	}
	dir := filepath.Join(root, strings.Repeat("j", padding))
	if err := os.Mkdir(dir, 0700); err != nil {
		f.Fatal(err)
	}
	return dir
}

func TestJournalScanCosts(t *testing.T) {
	name := os.Getenv("JOURNAL_SCAN_COST")
	if name == "" {
		t.Skip("use inspect-journal-direct-costs or inspect-journal-fixed-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P and automatic GC disabled")
	}
	var run func()
	for _, tc := range journalScanCases {
		if tc.name == name {
			run = journalScanWorkload(journalCostFixture{t}, name, tc.archives)
			break
		}
	}
	if run == nil {
		t.Fatal("unknown journal workload")
	}
	run()
	run()
	var samples [10][2]uint64
	var before, after runtime.MemStats
	for i := range samples {
		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC {
			t.Fatal("collection during journal scan")
		}
		samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
	}
	for i, sample := range samples {
		t.Logf("journal-cost %s %d %d %d", name, i, sample[0], sample[1])
	}
}
