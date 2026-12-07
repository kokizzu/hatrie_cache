package hatDataStructure

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

const (
	tr026DenseIntersectionAAPairs   = 10
	tr026DenseIntersectionAAGate    = 0.05
	tr026DenseIntersectionAAMaxLoad = 32
)

var tr026DenseIntersectionAASink uint64

type tr026DenseIntersectionAAWorkload struct {
	name     string
	index    *BitmapIndex[uint8]
	keys     []uint8
	wantRows uint64
}

func TestTR026BitmapIndexDenseIntersectionCurrentSourceAA(t *testing.T) {
	if os.Getenv("HATRIE_TR026_DENSE_INTERSECTION_AA") != "1" {
		t.Skip("run only through the host-gated TR-026 dense-intersection A/A target")
	}

	workloads := tr026DenseIntersectionAAWorkloads()
	for _, workload := range workloads {
		tr026CheckDenseIntersectionAASetup(t, workload)
	}
	tr026DenseIntersectionAAHostGate(t)

	for _, workload := range workloads {
		var armNs [2][]float64
		pairedRatios := make([]float64, 0, tr026DenseIntersectionAAPairs)
		var expectedBytes, expectedAllocs int64 = -1, -1
		resourceMismatch := false

		for pair := 0; pair < tr026DenseIntersectionAAPairs; pair++ {
			order := [2]int{0, 1}
			if pair%2 == 1 {
				order = [2]int{1, 0}
			}
			var results [2]testing.BenchmarkResult
			for _, arm := range order {
				results[arm] = tr026DenseIntersectionCurrentSourceSample(workload)
				result := results[arm]
				armNs[arm] = append(armNs[arm], float64(result.NsPerOp()))
				bytesPerOp := result.AllocedBytesPerOp()
				allocsPerOp := result.AllocsPerOp()
				if expectedBytes < 0 {
					expectedBytes, expectedAllocs = bytesPerOp, allocsPerOp
				} else if bytesPerOp != expectedBytes || allocsPerOp != expectedAllocs {
					resourceMismatch = true
				}
				orderName := "AB"
				if pair%2 == 1 {
					orderName = "BA"
				}
				fmt.Printf("tr026_dense_intersection_aa workload=%s pair=%02d order=%s arm=%c ns/op=%d B/op=%d allocs/op=%d N=%d\n",
					workload.name, pair+1, orderName, 'A'+rune(arm), result.NsPerOp(), bytesPerOp, allocsPerOp, result.N)
			}
			pairedRatios = append(pairedRatios, float64(results[0].NsPerOp())/float64(results[1].NsPerOp()))
		}

		armASpread := tr026DenseIntersectionAAMaxMinSpread(armNs[0])
		armBSpread := tr026DenseIntersectionAAMaxMinSpread(armNs[1])
		pairedSpread := tr026DenseIntersectionAAMaxMinSpread(pairedRatios)
		fmt.Printf("tr026_dense_intersection_aa_summary workload=%s arm_a_spread=%.4f arm_b_spread=%.4f ratio_spread=%.4f exact_resources=%t B/op=%d allocs/op=%d\n",
			workload.name, armASpread, armBSpread, pairedSpread, !resourceMismatch, expectedBytes, expectedAllocs)
		if resourceMismatch {
			t.Errorf("%s A/A samples reported unstable allocation resources", workload.name)
		}
		if armASpread > tr026DenseIntersectionAAGate || armBSpread > tr026DenseIntersectionAAGate || pairedSpread > tr026DenseIntersectionAAGate {
			t.Errorf("%s A/A exceeded the 5%% stability gate: arm A %.4f, arm B %.4f, paired ratio %.4f",
				workload.name, armASpread, armBSpread, pairedSpread)
		}
	}
}

func tr026DenseIntersectionAAWorkloads() []tr026DenseIntersectionAAWorkload {
	nested := NewBitmapIndex[uint8]()
	for row := uint32(0); row < tr026BitmapIndexBenchmarkRows; row++ {
		nested.Add(0, row)
		if row%2 == 0 {
			nested.Add(1, row)
		}
		if row%10 == 0 {
			nested.Add(2, row)
		}
		if row%100 == 0 {
			nested.Add(3, row)
		}
	}

	denseOverlap := NewBitmapIndex[uint8]()
	for row := uint32(0); row < tr026BitmapIndexBenchmarkRows; row++ {
		denseOverlap.Add(0, row)
		if row%2 == 0 {
			denseOverlap.Add(1, row)
		}
		if row%4 == 0 {
			denseOverlap.Add(2, row)
		}
		if row%8 == 0 {
			denseOverlap.Add(3, row)
		}
	}

	return []tr026DenseIntersectionAAWorkload{
		{name: "single_key", index: nested, keys: []uint8{3}, wantRows: 1_000},
		{name: "two_keys", index: nested, keys: []uint8{0, 3}, wantRows: 1_000},
		{name: "four_dense_first", index: nested, keys: []uint8{0, 1, 2, 3}, wantRows: 1_000},
		{name: "four_rare_first", index: nested, keys: []uint8{3, 2, 1, 0}, wantRows: 1_000},
		{name: "four_dense_overlap", index: denseOverlap, keys: []uint8{0, 1, 2, 3}, wantRows: 12_500},
	}
}

func tr026CheckDenseIntersectionAASetup(t *testing.T, workload tr026DenseIntersectionAAWorkload) {
	t.Helper()
	reference := tr026RowWiseIntersectionReference(workload.index, workload.keys...)
	current := workload.index.Intersect(workload.keys...)
	prototype := tr026DenseContainerIntersectPrototype(workload.index, workload.keys...)
	if reference.Count() != workload.wantRows {
		t.Fatalf("%s reference count = %d, want %d", workload.name, reference.Count(), workload.wantRows)
	}
	if current.Count() != workload.wantRows || !reflect.DeepEqual(current.Snapshot(), reference.Snapshot()) {
		t.Fatalf("%s current-source result differs from the frozen reference", workload.name)
	}
	if prototype.Count() != workload.wantRows || !reflect.DeepEqual(prototype.Snapshot(), reference.Snapshot()) {
		t.Fatalf("%s test-only prototype differs from the frozen reference", workload.name)
	}
	if workload.name == "four_dense_overlap" {
		for _, key := range workload.keys {
			info := workload.index.buckets[key].Info()
			if info.ArrayContainers != 0 || info.BitmapContainers != 2 {
				t.Fatalf("four_dense_overlap key %d container info = %#v, want two dense containers", key, info)
			}
		}
	}
	fmt.Printf("tr026_dense_intersection_aa_setup workload=%s count=%d exact_current=true exact_prototype=true\n",
		workload.name, workload.wantRows)
}

func tr026DenseIntersectionAAHostGate(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read /proc/loadavg: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Fatalf("unexpected /proc/loadavg format: %q", string(data))
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse one-minute load average: %v", err)
	}
	runnableParts := strings.Split(fields[3], "/")
	if len(runnableParts) != 2 {
		t.Fatalf("unexpected runnable count in /proc/loadavg: %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableParts[0])
	if err != nil {
		t.Fatalf("parse runnable count: %v", err)
	}
	limit := runtime.NumCPU()
	if limit > tr026DenseIntersectionAAMaxLoad {
		limit = tr026DenseIntersectionAAMaxLoad
	}
	eligible := load1 <= float64(limit) && runnable <= limit
	t.Logf("host_gate load1=%.2f runnable=%d logical_cpus=%d limit=%d eligible=%t", load1, runnable, runtime.NumCPU(), limit, eligible)
	if !eligible {
		t.Skipf("host gate ineligible: load1 %.2f or runnable %d exceeds limit %d; no timing started", load1, runnable, limit)
	}
}

func tr026DenseIntersectionCurrentSourceSample(workload tr026DenseIntersectionAAWorkload) testing.BenchmarkResult {
	return testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			result := workload.index.Intersect(workload.keys...)
			if count := result.Count(); count != workload.wantRows {
				b.Fatalf("%s Intersect count = %d, want %d", workload.name, count, workload.wantRows)
			}
			tr026DenseIntersectionAASink = result.Count()
		}
	})
}

func tr026DenseIntersectionAAMaxMinSpread(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 {
			return math.Inf(1)
		}
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	return maximum/minimum - 1
}
