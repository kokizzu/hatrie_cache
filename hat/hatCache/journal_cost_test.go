package hatCache

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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
	journalScanCosts(t, "JOURNAL_SCAN_COST", "journal", 1)
}

func TestJournalScanBatches(t *testing.T) {
	journalScanCosts(t, "JOURNAL_SCAN_BATCH", "journal64", 64)
}

func journalCostRun(t *testing.T, variable string) func() {
	name := os.Getenv(variable)
	if name == "" {
		t.Skip("use the journal heap inspection targets")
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
	return run
}

func journalScanCosts(t *testing.T, variable, label string, operations int) {
	run := journalCostRun(t, variable)
	name := os.Getenv(variable)
	var samples [10][2]uint64
	var before, after runtime.MemStats
	for i := range samples {
		runtime.ReadMemStats(&before)
		for range operations {
			run()
		}
		runtime.ReadMemStats(&after)
		if after.NumGC != before.NumGC {
			t.Fatal("collection during journal scan")
		}
		samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
	}
	for i, sample := range samples {
		t.Logf("%s-cost %s %d %d %d", label, name, i, sample[0], sample[1])
	}
}

//go:noinline
func journalProfileBatch(run func()) {
	for range 128 {
		run()
	}
}

func TestJournalAllocationSites(t *testing.T) {
	run := journalCostRun(t, "JOURNAL_PROFILE")
	if runtime.MemProfileRate != 1 {
		t.Fatal("need all allocation sites")
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	journalProfileBatch(run)
	runtime.ReadMemStats(&after)
	if after.NumGC != before.NumGC {
		t.Fatal("collection during profile")
	}
	t.Logf("journal-total %s 128 %d", os.Getenv("JOURNAL_PROFILE"), after.TotalAlloc-before.TotalAlloc)
	// Flush delayed profile records only after measuring the process total.
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete journal allocation profile")
	}
	marker := runtime.FuncForPC(reflect.ValueOf(journalProfileBatch).Pointer()).Name()
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		var path []string
		for {
			frame, more := frames.Next()
			if frame.Function == marker {
				t.Logf("journal-site %d %s", record.AllocBytes, strings.Join(path, " > "))
				break
			}
			if !more {
				break
			}
			path = append(path, fmt.Sprintf("%s:%d", frame.Function, frame.Line))
		}
	}
}
