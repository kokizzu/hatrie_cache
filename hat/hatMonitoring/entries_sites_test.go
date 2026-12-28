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
func entriesSites(t *testing.T, batch any) map[string]entriesCost {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete allocation profile")
	}
	anchor := runtime.FuncForPC(reflect.ValueOf(batch).Pointer()).Name()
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
	prev := entriesSites(t, entriesSiteBatch)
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
		next := entriesSites(t, entriesSiteBatch)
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

//go:noinline
func entriesSteadyBatch(encode entriesEncoder, page EntriesResponse, want []byte, calls int) bool {
	for range calls {
		out, err := encode(page)
		if err != nil || !bytes.Equal(out, want) {
			return false
		}
	}
	return true
}

func TestEntriesSteadyProfile(t *testing.T) {
	if os.Getenv("HATRIE_ENTRIES_STEADY") != "1" {
		t.Skip("use test-monitoring-entries-json-primary ENTRIES_STEADY_CHECK=1")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires one P and full allocation profiling")
	}
	// A fixed warmup alone cannot prove the runtime updated its cache.
	if !entriesSteadyBatch(entriesWire, EntriesResponse{}, []byte("{\"entries\":null}\n"), 32768) {
		t.Fatal("nil page changed during initialization")
	}
	prev := entriesSites(t, entriesSteadyBatch)
	var cache entriesCost
	for path, cost := range prev {
		if strings.Contains(path, "runtime.buildTypeAssertCache:") &&
			strings.Contains(path, "/encoder.AppendMarshalJSON:") {
			cache.objects += cost.objects
			cache.bytes += cost.bytes
		}
	}
	if cache.objects != 1 || cache.bytes <= 0 {
		t.Fatalf("expected one marshaler assertion cache build, got %+v", cache)
	}
	t.Logf("initialization cache bytes=%d", cache.bytes)
	cases := entriesJSONCases()
	want := make([][]byte, len(cases))
	for i, tc := range cases {
		var err error
		want[i], err = entriesWire(tc.page)
		if err != nil {
			t.Fatal(err)
		}
	}
	measure := func(i int, encode entriesEncoder) entriesCost {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		warm, err := encode(cases[i].page)
		if err != nil || !bytes.Equal(warm, want[i]) || !entriesSteadyBatch(encode, cases[i].page, want[i], 120) {
			t.Fatalf("%s wire drift", cases[i].name)
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during sample")
		}
		next := entriesSites(t, entriesSteadyBatch)
		var total entriesCost
		for path, old := range prev {
			if next[path].objects < old.objects || next[path].bytes < old.bytes {
				t.Fatal("nonmonotonic profile")
			}
		}
		for path, c := range next {
			total.bytes += c.bytes - prev[path].bytes
			total.objects += c.objects - prev[path].objects
		}
		prev = next
		if total.bytes <= 0 || total.objects <= 0 {
			t.Fatal("missing profile")
		}
		return total
	}
	base := make([]entriesCost, len(cases))
	for i, tc := range cases {
		for pair := range 3 {
			a, b := measure(i, entriesWire), measure(i, entriesWire)
			if a != b || (pair > 0 && a != base[i]) {
				t.Fatalf("%s control %d: %v/%v prior %v", tc.name, pair, a, b, base[i])
			}
			base[i] = a
		}
	}
	for i, tc := range cases {
		var first entriesCost
		for pair := range 3 {
			left, right := entriesWire, entriesDirect
			if pair == 1 {
				left, right = right, left
			}
			a, b := measure(i, left), measure(i, right)
			if pair == 1 {
				a, b = b, a
			}
			t.Logf("%s pair=%d bytes=%d/%d objects=%d/%d", tc.name, pair, a.bytes, b.bytes, a.objects, b.objects)
			if a != base[i] || (pair > 0 && b != first) || b.bytes > a.bytes || a.objects-b.objects < 120 {
				t.Fatal("unstable comparison or insufficient savings")
			}
			first = b
		}
	}
}
