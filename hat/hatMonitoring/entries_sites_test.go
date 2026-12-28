package hatMonitoring

import (
	"bytes"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

//go:noinline
func entriesSiteBatch(page EntriesResponse, want []byte) bool {
	for range 120 {
		body, err := entriesWire(page)
		if err != nil || !bytes.Equal(body, want) {
			return false
		}
	}
	return true
}

type entriesCost struct{ objects, bytes int64 }

// Include freed objects. The profile can lag by two complete GC cycles.
func entriesSites(t *testing.T) map[string]entriesCost {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete allocation profile")
	}
	anchor := runtime.FuncForPC(reflect.ValueOf(entriesSiteBatch).Pointer()).Name()
	sites := make(map[string]entriesCost)
	for _, r := range records[:n] {
		frames := runtime.CallersFrames(r.Stack())
		var path []string
		for {
			f, more := frames.Next()
			path = append(path, fmt.Sprintf("%s:%d", f.Function, f.Line))
			if f.Function == anchor {
				key := strings.Join(path, " ")
				c := sites[key]
				sites[key] = entriesCost{c.objects + r.AllocObjects, c.bytes + r.AllocBytes}
				break
			}
			if !more {
				break
			}
		}
	}
	return sites
}

func TestEntriesPrimarySites(t *testing.T) {
	if os.Getenv("HATRIE_ENTRIES_SITES") != "1" {
		t.Skip("use test-monitoring-entries-json-primary ENTRIES_SITE_CHECK=1")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires one P and full allocation profiling")
	}
	page := EntriesResponse{}
	want := []byte("{\"entries\":null}\n")
	prev := entriesSites(t)
	hist := make(map[entriesCost]int)
	for i := range 96 {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		warm, err := entriesWire(page)
		if err != nil || !bytes.Equal(warm, want) || !entriesSiteBatch(page, want) {
			t.Fatal("unexpected nil page")
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during sample")
		}
		next := entriesSites(t)
		var total entriesCost
		for path, c := range next {
			old := prev[path]
			d := entriesCost{c.objects - old.objects, c.bytes - old.bytes}
			if d.objects < 0 || d.bytes < 0 {
				t.Fatal("nonmonotonic profile")
			}
			if i == 0 || (d.objects != 0 && d.objects != 120) {
				t.Logf("batch=%d objects=%d bytes=%d site=%s", i+1, d.objects, d.bytes, path)
			}
			total.objects += d.objects
			total.bytes += d.bytes
		}
		for path := range prev {
			if _, ok := next[path]; !ok {
				t.Fatal("allocation site disappeared")
			}
		}
		if total.objects == 0 || total.bytes == 0 {
			t.Fatal("missing batch profile")
		}
		hist[total]++
		prev = next
	}
	for total, count := range hist {
		t.Logf("batches=%d objects=%d bytes=%d", count, total.objects, total.bytes)
	}
}
