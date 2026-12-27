package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

var fts104Workloads = []struct {
	name  string
	first uint32
	size  int
}{
	{"scalar", 0, 1},
	{"sparse", 0, 4096},
	{"promotion", 0, 4097},
	{"dense", 0, 8192},
	{"full", 0, 65536},
	{"late4096", 0, 4096},
	{"late4097", 0, 4097},
	{"late8192", 0, 8192},
	{"late65536", 0, 65536},
	{"early", 0, 8192},
	{"cross", 65535, 8192},
	{"unaligned", 63, 8192},
}

func fts104Input(name string, first uint32, size int) []uint32 {
	rows := fts104Range(first, size)
	switch name {
	case "late4096", "late4097", "late8192", "late65536":
		rows[size-2], rows[size-1] = rows[size-1], rows[size-2]
	case "early":
		rows[1], rows[2] = rows[2], rows[1]
	}
	return rows
}

func TestFTS104Workload(t *testing.T) {
	for _, tc := range fts104Workloads {
		t.Run(tc.name, func(t *testing.T) {
			rows := fts104Input(tc.name, tc.first, tc.size)
			original := slices.Clone(rows)
			var reference RoaringBitmap
			for _, id := range rows {
				reference.Add(id)
			}
			// Independent receivers may share read-only batch input.
			results := make(chan RoaringBitmap, 2)
			for range 2 {
				go func() {
					var bitmap RoaringBitmap
					if n := bitmap.Add(rows[0], rows[1:]...); n != tc.size {
						t.Errorf("added %d, want %d", n, tc.size)
					}
					results <- bitmap
				}()
			}
			a, b := <-results, <-results
			if !slices.Equal(original, rows) || !reflect.DeepEqual(a.Snapshot(), reference.Snapshot()) {
				t.Fatal("batch changed input or differed from scalar snapshot")
			}
			a.Remove(rows[0])
			if !reflect.DeepEqual(b.Snapshot(), reference.Snapshot()) {
				t.Fatal("second receiver differs after first receiver mutation")
			}
		})
	}
}

func TestFTS104Costs(t *testing.T) {
	name := os.Getenv("FTS104_COST")
	if name == "" {
		t.Skip("run make inspect-fts104-costs")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need one P with automatic GC disabled")
	}
	for _, tc := range fts104Workloads {
		if tc.name != name {
			continue
		}
		rows := fts104Input(tc.name, tc.first, tc.size)
		run := func() {
			var bitmap RoaringBitmap
			if n := bitmap.Add(rows[0], rows[1:]...); n != tc.size {
				t.Fatal(n)
			}
		}
		run()
		run()
		var samples [10][2]uint64
		var before, after runtime.MemStats
		for i := range samples {
			runtime.ReadMemStats(&before)
			run()
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during Add")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		for i, sample := range samples {
			t.Logf("range-cost %s %d %d %d", name, i, sample[0], sample[1])
		}
		return
	}
	t.Fatalf("unknown workload %q", name)
}

func BenchmarkFTS104Range(b *testing.B) {
	for _, tc := range fts104Workloads {
		b.Run(tc.name, func(b *testing.B) {
			rows := fts104Input(tc.name, tc.first, tc.size)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var bitmap RoaringBitmap
				if n := bitmap.Add(rows[0], rows[1:]...); n != tc.size {
					b.Fatal(n)
				}
			}
		})
	}
}
