package hatCache

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const tt024PrefixAAIndexRows = 20_000

var tt024PrefixLongAASink []SQLRow

type tt024PrefixLongAAWorkload struct {
	name        string
	prefix      string
	matchedRows int
	rowKind     string
}

type tt024PrefixLongAASample struct {
	nsPerOp int64
	bytes   int64
	allocs  int64
	count   int
}

func tt024PrefixLongAAWorkloads() []tt024PrefixLongAAWorkload {
	return []tt024PrefixLongAAWorkload{
		{name: "sparse-40", prefix: "cach", matchedRows: 40, rowKind: "cacheable"},
		{name: "repeated-token-100", prefix: "cach", matchedRows: 100, rowKind: "caching caching"},
		{name: "single-key-4096", prefix: "cach", matchedRows: 4096, rowKind: "cacheable"},
		{name: "dense-18000", prefix: "cach", matchedRows: 18_000, rowKind: "cacheable"},
		{name: "multi-key-100", prefix: "cach", matchedRows: 100, rowKind: "cache-and-cacheable"},
		{name: "missing-prefix", prefix: "notpresent", matchedRows: 0, rowKind: "ordinary"},
	}
}

func tt024BuildPrefixLongAAIndex(t *testing.T, workload tt024PrefixLongAAWorkload) *sqlJSONTextIndex {
	t.Helper()

	rows := make([]map[string]interface{}, tt024PrefixAAIndexRows)
	for row := range rows {
		body := "ordinary database record"
		switch workload.rowKind {
		case "cacheable":
			if row < workload.matchedRows {
				body = "cacheable target record"
			}
		case "caching caching":
			if row < workload.matchedRows {
				body = "caching caching report"
			}
		case "cache-and-cacheable":
			if row < workload.matchedRows/2 {
				body = "cache target record"
			} else if row < workload.matchedRows {
				body = "cacheable target record"
			}
		}
		rows[row] = map[string]interface{}{"id": row, "body": body}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatalf("marshal prefix index rows: %v", err)
	}

	trie := newTestTrie(t)
	if err := trie.UpsertStringChecked("articles", string(data)); err != nil {
		t.Fatalf("UpsertStringChecked() error = %v", err)
	}
	if err := trie.CreateSQLJSONTextIndex("articles", "body"); err != nil {
		t.Fatalf("CreateSQLJSONTextIndex() error = %v", err)
	}
	rowsFound, available, err := trie.ResolveSQLTextPrefixSource("CACHE", "articles", "body", workload.prefix)
	if err != nil || !available {
		t.Fatalf("warmup resolver available/error = %t/%v", available, err)
	}
	if len(rowsFound) != workload.matchedRows {
		t.Fatalf("warmup resolver rows = %d, want %d", len(rowsFound), workload.matchedRows)
	}
	index := trie.sqlJSONTextIndexes["articles"]["body"]
	if index == nil {
		t.Fatal("text index was not created")
	}
	return index
}

func tt024PrefixLongAAHostGate() (float64, int, int, error) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0, fmt.Errorf("read /proc/loadavg: %w", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		return 0, 0, 0, fmt.Errorf("parse /proc/loadavg: got %d fields", len(fields))
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse one-minute load: %w", err)
	}
	runnableField := strings.SplitN(fields[3], "/", 2)
	runnable, err := strconv.Atoi(runnableField[0])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse runnable task count: %w", err)
	}
	cpus := runtime.NumCPU()
	return load1, runnable, cpus, nil
}

func tt024MeasurePrefixLongAA(fn func(*sqlJSONTextIndex, string) []SQLRow, index *sqlJSONTextIndex, prefix string) tt024PrefixLongAASample {
	runtime.GC()
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for iteration := 0; iteration < b.N; iteration++ {
			tt024PrefixLongAASink = fn(index, prefix)
		}
	})
	return tt024PrefixLongAASample{
		nsPerOp: result.NsPerOp(),
		bytes:   result.AllocedBytesPerOp(),
		allocs:  result.AllocsPerOp(),
		count:   result.N,
	}
}

func tt024PrefixLongAAMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered)%2 == 1 {
		return ordered[len(ordered)/2]
	}
	return (ordered[len(ordered)/2-1] + ordered[len(ordered)/2]) / 2
}

func tt024PrefixLongAASpread(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	median := tt024PrefixLongAAMedian(values)
	if median == 0 {
		return 0
	}
	return (maximum - minimum) / median * 100
}

func tt024PrefixLongAAResourcesStable(samples []tt024PrefixLongAASample) bool {
	if len(samples) < 2 {
		return true
	}
	bytes, allocs := samples[0].bytes, samples[0].allocs
	for _, sample := range samples[1:] {
		if sample.bytes != bytes || sample.allocs != allocs {
			return false
		}
	}
	return true
}

func tt024PrefixLongAAValues(samples []tt024PrefixLongAASample) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = float64(sample.nsPerOp)
	}
	return values
}

func tt024PrefixLongAAStable(t *testing.T, workload string, armA, armB []tt024PrefixLongAASample) bool {
	t.Helper()
	if len(armA) != 8 || len(armB) != 8 {
		t.Fatalf("%s: A/A samples = %d/%d, want 8/8", workload, len(armA), len(armB))
	}
	ratioSamples := make([]float64, len(armA))
	for index := range armA {
		if armA[index].nsPerOp == 0 {
			t.Fatalf("%s pair %d: zero ns/op measurement", workload, index)
		}
		ratioSamples[index] = float64(armB[index].nsPerOp) / float64(armA[index].nsPerOp)
	}
	spreadA := tt024PrefixLongAASpread(tt024PrefixLongAAValues(armA))
	spreadB := tt024PrefixLongAASpread(tt024PrefixLongAAValues(armB))
	spreadRatio := tt024PrefixLongAASpread(ratioSamples)
	resourcesStable := tt024PrefixLongAAResourcesStable(armA) && tt024PrefixLongAAResourcesStable(armB)
	t.Logf("A/A %s: A=%+v B=%+v spreads=%.2f%%/%.2f%% ratio=%.2f%% resources_stable=%t", workload, armA, armB, spreadA, spreadB, spreadRatio, resourcesStable)
	return spreadA <= 5 && spreadB <= 5 && spreadRatio <= 5 && resourcesStable
}

func tt024PrefixLongAAMedianNs(samples []tt024PrefixLongAASample) float64 {
	return tt024PrefixLongAAMedian(tt024PrefixLongAAValues(samples))
}

func tt024PrefixLongAACompareCandidate(t *testing.T, workload tt024PrefixLongAAWorkload, index *sqlJSONTextIndex) bool {
	t.Helper()

	const pairCount = 8
	baseline := make([]tt024PrefixLongAASample, 0, pairCount)
	candidate := make([]tt024PrefixLongAASample, 0, pairCount)
	for pair := 0; pair < pairCount; pair++ {
		if pair%2 == 0 {
			baseline = append(baseline, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
			candidate = append(candidate, tt024MeasurePrefixLongAA(tt024SinglePostingPrefixRows, index, workload.prefix))
		} else {
			candidate = append(candidate, tt024MeasurePrefixLongAA(tt024SinglePostingPrefixRows, index, workload.prefix))
			baseline = append(baseline, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
		}
	}
	baseSpread := tt024PrefixLongAASpread(tt024PrefixLongAAValues(baseline))
	candidateSpread := tt024PrefixLongAASpread(tt024PrefixLongAAValues(candidate))
	resourcesStable := tt024PrefixLongAAResourcesStable(baseline) && tt024PrefixLongAAResourcesStable(candidate)
	baseMedian := tt024PrefixLongAAMedianNs(baseline)
	candidateMedian := tt024PrefixLongAAMedianNs(candidate)
	baseBytes := float64(baseline[0].bytes)
	candidateBytes := float64(candidate[0].bytes)
	baseAllocs := float64(baseline[0].allocs)
	candidateAllocs := float64(candidate[0].allocs)
	t.Logf("candidate %s: baseline=%+v candidate=%+v median_ns=%.1f/%.1f median_bytes=%.0f/%.0f median_allocs=%.0f/%.0f spreads=%.2f%%/%.2f%% resources_stable=%t", workload.name, baseline, candidate, baseMedian, candidateMedian, baseBytes, candidateBytes, baseAllocs, candidateAllocs, baseSpread, candidateSpread, resourcesStable)

	if baseSpread > 5 || candidateSpread > 5 || !resourcesStable {
		t.Errorf("%s candidate comparison is unstable", workload.name)
		return false
	}
	if candidateMedian > baseMedian*1.05 {
		t.Errorf("%s latency regressed beyond 5%%: baseline %.1f ns/op, candidate %.1f ns/op", workload.name, baseMedian, candidateMedian)
		return false
	}
	if workload.name == "repeated-token-100" || workload.name == "single-key-4096" {
		if candidateAllocs > baseAllocs-1 {
			t.Errorf("%s allocs/op = %.0f, want at least one fewer than %.0f", workload.name, candidateAllocs, baseAllocs)
			return false
		}
		if candidateBytes > baseBytes*0.8 {
			t.Errorf("%s B/op = %.0f, want at least 20%% less than %.0f", workload.name, candidateBytes, baseBytes)
			return false
		}
	}
	if workload.name == "multi-key-100" || workload.name == "missing-prefix" {
		if candidateAllocs > baseAllocs*1.05 || candidateBytes > baseBytes*1.05 {
			t.Errorf("%s allocation regression exceeds 5%%", workload.name)
			return false
		}
	}
	return true
}

func TestTT024PrefixSinglePostingLongWindowAA(t *testing.T) {
	if !t.Run("test_first_parity", tt024AssertPrefixSinglePostingCandidateParity) {
		t.Fatal("test-first parity failed; calibration did not run")
	}

	load1, runnable, cpus, err := tt024PrefixLongAAHostGate()
	if err != nil {
		t.Fatal(err)
	}
	limit := cpus / 2
	if limit < 1 {
		limit = 1
	}
	t.Logf("host gate: load1=%.2f runnable=%d logical_cpus=%d limit=%d", load1, runnable, cpus, limit)
	if load1 > float64(limit) || runnable > limit {
		t.Fatalf("host gate failed before timing: load1 %.2f and runnable %d must each be <= %d", load1, runnable, limit)
	}

	workloads := tt024PrefixLongAAWorkloads()
	stable := true
	for _, workload := range workloads {
		workload := workload
		t.Run("AA/"+workload.name, func(t *testing.T) {
			load1, runnable, cpus, err := tt024PrefixLongAAHostGate()
			if err != nil {
				t.Fatal(err)
			}
			limit := cpus / 2
			if limit < 1 {
				limit = 1
			}
			if load1 > float64(limit) || runnable > limit {
				t.Fatalf("host gate failed before %s timing: load1 %.2f and runnable %d must each be <= %d", workload.name, load1, runnable, limit)
			}
			index := tt024BuildPrefixLongAAIndex(t, workload)
			currentRows := tt024CurrentPrefixRows(index, workload.prefix)
			candidateRows := tt024SinglePostingPrefixRows(index, workload.prefix)
			if len(currentRows) != workload.matchedRows || !reflect.DeepEqual(currentRows, candidateRows) {
				t.Fatalf("%s setup parity failed: current=%d candidate=%d want=%d", workload.name, len(currentRows), len(candidateRows), workload.matchedRows)
			}

			const pairCount = 8
			armA := make([]tt024PrefixLongAASample, 0, pairCount)
			armB := make([]tt024PrefixLongAASample, 0, pairCount)
			for pair := 0; pair < pairCount; pair++ {
				if pair%2 == 0 {
					armA = append(armA, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
					armB = append(armB, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
				} else {
					armB = append(armB, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
					armA = append(armA, tt024MeasurePrefixLongAA(tt024CurrentPrefixRows, index, workload.prefix))
				}
			}
			if !tt024PrefixLongAAStable(t, workload.name, armA, armB) {
				stable = false
			}
		})
		if t.Failed() {
			t.Fatalf("stopped before completing the six unchanged-source controls")
		}
	}
	if !stable {
		t.Fatal("unchanged-source A/A failed stability; candidate timing was skipped")
	}

	passed := true
	for _, workload := range workloads {
		workload := workload
		t.Run("candidate/"+workload.name, func(t *testing.T) {
			index := tt024BuildPrefixLongAAIndex(t, workload)
			baseline := tt024CurrentPrefixRows(index, workload.prefix)
			candidate := tt024SinglePostingPrefixRows(index, workload.prefix)
			if !reflect.DeepEqual(baseline, candidate) || len(candidate) != workload.matchedRows {
				t.Fatalf("%s candidate setup parity failed: baseline=%d candidate=%d want=%d", workload.name, len(baseline), len(candidate), workload.matchedRows)
			}
			if !tt024PrefixLongAACompareCandidate(t, workload, index) {
				passed = false
			}
		})
	}
	if !passed {
		t.Fatal("test-only candidate missed at least one registered gate; production was not changed")
	}
}
