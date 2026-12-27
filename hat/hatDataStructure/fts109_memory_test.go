package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// Mirror AllocsPerRun's warmup and five calls, preserving raw totals
// and GC counts before integer division. Run only under -test.cpu=1.
func fts109AuditBatch(t *testing.T, idx *BitmapIndex[int], keys []int) bool {
	if os.Getenv("FTS109_AUDIT") != "raw" {
		return false
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires one P")
	}
	var before, after runtime.MemStats
	fts109Result = idx.Union(keys...)
	runtime.ReadMemStats(&before)
	for range 5 {
		fts109Result = idx.Union(keys...)
	}
	runtime.ReadMemStats(&after)
	t.Logf("audit otherKey calls=5 mallocs=%d bytes=%d gc=%d",
		after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc, after.NumGC-before.NumGC)
	return true
}

//go:noinline
func fts109UnionBatch(idx *BitmapIndex[int], keys []int, want uint64) bool {
	for range 8 {
		if idx.Union(keys...).Count() != want {
			return false
		}
	}
	return true
}

func fts109AllocationSites(t *testing.T, name string, total int64) {
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete union profile")
	}
	type sample struct{ objects, bytes int64 }
	sites := make(map[string]sample)
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		site := ""
		for {
			frame, more := frames.Next()
			if site == "" && strings.HasSuffix(frame.File, "/roaring.go") {
				site = frame.Function
			}
			if frame.Function == name {
				s := sites[site]
				s.objects += record.AllocObjects
				s.bytes += record.AllocBytes
				sites[site] = s
				total -= record.AllocBytes
				break
			}
			if !more {
				break
			}
		}
	}
	if total != 0 {
		t.Fatalf("unaccounted union bytes: %d", total)
	}
	for site, s := range sites {
		t.Logf("union-site %s objects=%d bytes=%d", site, s.objects, s.bytes)
	}
}

func TestDenseQueryMemory(t *testing.T) {
	if os.Getenv("DENSE_PROFILE") != "query" {
		t.Skip("use make fts109-memory")
	}
	fts109PublicProfile(t, "dense", fts109Cases)
}

func TestUnaryQueryMemory(t *testing.T) {
	if os.Getenv("UNARY_PROFILE") != "query" {
		t.Skip("use make fts109unary-memory")
	}
	fts109PublicProfile(t, "unary", fts109UnaryCases)
}

func fts109PublicProfile(t *testing.T, kind string, cases []fts109Case) {
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	name := runtime.FuncForPC(reflect.ValueOf(fts109UnionBatch).Pointer()).Name()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := tc.build()
			want := NewRoaringBitmap()
			for _, key := range tc.keys {
				for _, row := range idx.Rows(key) {
					want.Add(row)
				}
			}
			if before, _ := chU13UpdateBytes(t, name); before != 0 {
				t.Fatal("prior union batch")
			}
			if !fts109UnionBatch(idx, tc.keys, want.Count()) {
				t.Fatal("unexpected union count")
			}
			allocated, live := chU13UpdateBytes(t, name)
			if allocated <= 0 || live != 0 {
				t.Fatalf("allocated=%d live=%d", allocated, live)
			}
			t.Logf("%s-memory %s calls=8 allocated=%d live=%d", kind, tc.name, allocated, live)
			n := testing.AllocsPerRun(32, func() { fts109Result = idx.Union(tc.keys...) })
			t.Logf("%s-allocs %s calls=32 allocs=%.0f", kind, tc.name, n)
		})
	}
}

func TestUnionQueryMemory(t *testing.T) {
	if os.Getenv("UNION_PROFILE") != "query" {
		t.Skip("use make fts109mixed-memory")
	}
	fts109Profile(t, "union", fts109MixedCases)
}

func TestDisjointQueryMemory(t *testing.T) {
	if os.Getenv("DISJOINT_PROFILE") != "query" {
		t.Skip("use make fts109disjoint-memory")
	}
	fts109Profile(t, "disjoint", fts109DisjointCases)
}

func fts109Profile(t *testing.T, kind string, cases []fts109MixedCase) {
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires isolated single-P full profiling")
	}
	name := runtime.FuncForPC(reflect.ValueOf(fts109UnionBatch).Pointer()).Name()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, keys, want := tc.build()
			if before, _ := chU13UpdateBytes(t, name); before != 0 {
				t.Fatal("prior union batch")
			}
			if !fts109UnionBatch(idx, keys, want.Count()) {
				t.Fatal("unexpected union count")
			}
			allocated, live := chU13UpdateBytes(t, name)
			runtime.KeepAlive(idx)
			if allocated <= 0 || live != 0 {
				t.Fatalf("allocated=%d live=%d", allocated, live)
			}
			t.Logf("%s-memory %s calls=8 allocated=%d live=%d", kind, tc.name, allocated, live)
			// Check the fallback in a fresh process, outside the traced batch.
			// A collection between samples releases previous tiny allocations.
			if tc.name == "otherKey" {
				fts109AllocationSites(t, name, allocated)
				for range 3 {
					runtime.GC()
					n := testing.AllocsPerRun(32, func() { fts109Result = idx.Union(keys...) })
					t.Logf("isolated otherKey calls=32 allocs=%.0f", n)
				}
			}
		})
	}
}
