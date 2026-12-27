package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// Run one split per process. No automatic collections or intervening
// ReadMemStats calls, since those flush the allocator caches too.
func TestRankedAllocationSplit(t *testing.T) {
	s := os.Getenv("RANKED_GC_SPLIT")
	if s == "" {
		t.Skip("requires an isolated allocation audit")
	}
	split, err := strconv.Atoi(s)
	if err != nil || split < 0 || split >= 8 || runtime.MemProfileRate != 1 ||
		runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" {
		t.Fatal("invalid split or runtime settings")
	}
	idx := rankedWordFixture("mixed")
	const query = "a b rare"
	opts := TokenPostingsRankOptions{Limit: 10}
	want, err := chu48RankedExhaustiveReference(idx, nil, query, opts)
	if err != nil || len(want) != opts.Limit {
		t.Fatal("invalid mixed query fixture", err)
	}
	name := runtime.FuncForPC(reflect.ValueOf((*TokenPostingsIndex).MatchRankedInto).Pointer()).Name()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range 8 {
		if i == split && split != 0 {
			runtime.GC()
		}
		got, err := idx.MatchRanked(query, opts)
		if err != nil || !sameCHU48RankedRows(got, want) {
			t.Fatal("mixed result differs from reference", i, err)
		}
	}
	runtime.ReadMemStats(&after)
	var class16 uint64
	for i, class := range after.BySize {
		if class.Size == 16 {
			class16 = class.Mallocs - before.BySize[i].Mallocs
		}
	}
	total, live := chU13UpdateBytes(t, name)
	n, _ := runtime.MemProfile(nil, true)
	profile := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(profile, true)
	if !ok {
		t.Fatal("incomplete query profile")
	}
	sites := make(map[string]int64)
	var objects16, accounted int64
	for _, record := range profile[:n] {
		frames := runtime.CallersFrames(record.Stack())
		site := ""
		for {
			f, more := frames.Next()
			if site == "" && f.Function != "" && !strings.HasPrefix(f.Function, "runtime.") {
				site = f.Function + ":" + strconv.Itoa(f.Line)
			}
			if f.Function == name {
				accounted += record.AllocBytes
				if record.AllocBytes == 16*record.AllocObjects {
					sites[site] += record.AllocObjects
					objects16 += record.AllocObjects
				}
				break
			}
			if !more {
				break
			}
		}
	}
	runtime.KeepAlive(idx)
	if accounted != total || objects16 == 0 || live != 0 {
		t.Fatalf("accounted=%d total=%d objects16=%d live=%d", accounted, total, objects16, live)
	}
	t.Logf("split=%d calls=8 gc=%d bytes=%d mallocs=%d class16=%d profiled=%d objects16=%d live=%d",
		split, after.NumGC-before.NumGC, after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs,
		class16, total, objects16, live)
	t.Logf("sites16=%v", sites)
}
