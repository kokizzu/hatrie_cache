package hatDataStructure

import (
	"math"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

type chu13MatchAllMeasurement struct {
	nsPerOp int64
	bytes   uint64
	allocs  int64
}

type chu13MatchAllWorkload struct {
	name  string
	query string
}

var chu13MatchAllStackScratchSink uint64

func TestCHU13MatchAllPinnedHostGateCPULimit(t *testing.T) {
	chu13VerifySingleCPU(t)

	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		t.Fatal("pinned runner did not pass the pre-pin host CPU limit")
	}
	want, err := strconv.Atoi(configured)
	if err != nil || want < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	if got := chu13MatchAllHostCPULimit(t); got != want {
		t.Fatalf("host gate CPU limit = %d, want pre-pin limit %d (runtime.NumCPU=%d)", got, want, runtime.NumCPU())
	}
	t.Logf("CHU13_MATCHALL_HOST_CPU_LIMIT pre_pin=%d runtime_num_cpu=%d", want, runtime.NumCPU())
}

func TestCHU13MatchAllStackScratchCandidateParity(t *testing.T) {
	index := NewTokenPostingsIndex()
	for row, document := range chu13MatchAllStackScratchDocuments(2048) {
		index.Upsert(uint32(row), document)
	}

	assertParity := func(stage string) {
		t.Helper()
		for _, query := range []string{
			"!!!",
			"missing",
			"common",
			"common needle",
			"common words needle",
			"common words needle rare",
			"document common words needle rare",
			"COMMON common needle",
		} {
			seed := []uint32{^uint32(0), 17}
			want := chu13MatchAllReference(index, append([]uint32(nil), seed...), query)
			if got := index.MatchAllInto(append([]uint32(nil), seed...), query); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s production query %q = %v, want %v", stage, query, got, want)
			}
			if got := chu13MatchAllStackScratchCandidate(index, append([]uint32(nil), seed...), query); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s candidate query %q = %v, want %v", stage, query, got, want)
			}
		}
	}

	assertParity("initial")
	index.Upsert(17, "common replacement needle")
	index.Upsert(31, "common words needle rare hot")
	if !index.Delete(7) {
		t.Fatal("Delete(7) = false, want true")
	}
	assertParity("after update and delete")
	index.Clear()
	assertParity("after clear")
}

func chu13MatchAllReference(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) != len(tokens) {
		return dst
	}
	candidateIndex := 0
	for termIndex := 1; termIndex < len(termIDs); termIndex++ {
		if index.postings[termIDs[termIndex]].Count() < index.postings[termIDs[candidateIndex]].Count() {
			candidateIndex = termIndex
		}
	}
	candidate := index.postings[termIDs[candidateIndex]]
	others := make([]RoaringBitmap, 0, len(termIDs)-1)
	for termIndex, termID := range termIDs {
		if termIndex != candidateIndex {
			others = append(others, index.postings[termID])
		}
	}
	dst = growTokenPostingRows(dst, candidate.Count())
	visitTokenPostingRows(candidate, func(row uint32) bool {
		for _, posting := range others {
			if !posting.Contains(row) {
				return true
			}
		}
		dst = append(dst, row)
		return true
	})
	return dst
}

func chu13MatchAllStackScratchCandidate(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil {
		return dst
	}
	tokens := tokenPostingsTokens(query)
	if len(tokens) == 0 {
		return dst
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs := index.lookupTermIDsLocked(tokens)
	if len(termIDs) != len(tokens) {
		return dst
	}
	candidateIndex := 0
	for termIndex := 1; termIndex < len(termIDs); termIndex++ {
		if index.postings[termIDs[termIndex]].Count() < index.postings[termIDs[candidateIndex]].Count() {
			candidateIndex = termIndex
		}
	}
	candidate := index.postings[termIDs[candidateIndex]]
	var scratch [3]RoaringBitmap
	var others []RoaringBitmap
	if len(termIDs)-1 <= len(scratch) {
		others = scratch[:0]
	} else {
		others = make([]RoaringBitmap, 0, len(termIDs)-1)
	}
	for termIndex, termID := range termIDs {
		if termIndex != candidateIndex {
			others = append(others, index.postings[termID])
		}
	}
	dst = growTokenPostingRows(dst, candidate.Count())
	visitTokenPostingRows(candidate, func(row uint32) bool {
		for _, posting := range others {
			if !posting.Contains(row) {
				return true
			}
		}
		dst = append(dst, row)
		return true
	})
	return dst
}

func chu13MatchAllStackScratchDocuments(count int) []string {
	documents := make([]string, count)
	for row := range documents {
		document := "document common words"
		if row%7 == 0 {
			document += " needle"
		}
		if row%11 == 0 {
			document += " rare"
		}
		if row%19 == 0 {
			document += " hot"
		}
		documents[row] = document
	}
	return documents
}

func TestCHU13MatchAllStackScratchCalibration(t *testing.T) {
	if os.Getenv("HATRIE_CHU13_MATCHALL_AA") != "1" {
		t.Skip("set HATRIE_CHU13_MATCHALL_AA=1 through the cleanup-owning Make target")
	}
	chu13VerifySingleCPU(t)

	documents := ch025BenchmarkDocuments()
	index := buildCH025TokenPostingsIndex(documents)
	workloads := []chu13MatchAllWorkload{
		{name: "two-term", query: "common needle"},
		{name: "three-term", query: "common words needle"},
	}
	for _, workload := range workloads {
		want := chu13MatchAllReference(index, nil, workload.query)
		if got := index.MatchAll(workload.query); !reflect.DeepEqual(got, want) {
			t.Fatalf("production parity before timing for %s: got %d rows, want %d", workload.name, len(got), len(want))
		}
		if got := chu13MatchAllStackScratchCandidate(index, nil, workload.query); !reflect.DeepEqual(got, want) {
			t.Fatalf("candidate parity before timing for %s: got %d rows, want %d", workload.name, len(got), len(want))
		}
	}
	if !chu13MatchAllHostEligible(t, "before A/A") {
		t.Skip("host gate failed before A/A; no timing ran")
	}

	t.Log("CHU13_MATCHALL_PHASE=A/A pairs=8 arm=production-or-exact-frozen-copy")
	for _, workload := range workloads {
		current, frozen, ratios := chu13MatchAllSourceAA(t, index, workload)
		if !chu13MatchAllStable(current, frozen, ratios) {
			t.Fatalf("A/A stability failed for %s; candidate timing must not run", workload.name)
		}
	}
	if !chu13MatchAllHostEligible(t, "before candidate timing") {
		t.Fatalf("host gate failed after A/A; candidate timing did not run")
	}

	t.Log("CHU13_MATCHALL_PHASE=candidate pairs=8 arm=frozen-reference-or-stack-scratch")
	for _, workload := range workloads {
		frozen, candidate, ratios := chu13MatchAllCandidateComparison(t, index, workload)
		if !chu13MatchAllStable(frozen, candidate, ratios) {
			t.Fatalf("candidate comparison stability failed for %s", workload.name)
		}
		if chu13MatchAllMedianInt(candidate, func(sample chu13MatchAllMeasurement) int64 { return sample.allocs }) > chu13MatchAllMedianInt(frozen, func(sample chu13MatchAllMeasurement) int64 { return sample.allocs })-1 {
			t.Fatalf("candidate did not remove at least one allocation/op for %s", workload.name)
		}
		if chu13MatchAllMedianUint(candidate, func(sample chu13MatchAllMeasurement) uint64 { return sample.bytes }) > chu13MatchAllMedianUint(frozen, func(sample chu13MatchAllMeasurement) uint64 { return sample.bytes }) {
			t.Fatalf("candidate increased bytes/op for %s", workload.name)
		}
		if float64(chu13MatchAllMedianInt(candidate, func(sample chu13MatchAllMeasurement) int64 { return sample.nsPerOp })) > float64(chu13MatchAllMedianInt(frozen, func(sample chu13MatchAllMeasurement) int64 { return sample.nsPerOp }))*1.03 {
			t.Fatalf("candidate exceeded the 3%% latency regression limit for %s", workload.name)
		}
	}
}

func chu13MatchAllSourceAA(t *testing.T, index *TokenPostingsIndex, workload chu13MatchAllWorkload) ([]chu13MatchAllMeasurement, []chu13MatchAllMeasurement, []float64) {
	t.Helper()
	current := make([]chu13MatchAllMeasurement, 0, 8)
	frozen := make([]chu13MatchAllMeasurement, 0, 8)
	ratios := make([]float64, 0, 8)
	for pair := 0; pair < 8; pair++ {
		var a, b chu13MatchAllMeasurement
		if pair%2 == 0 {
			a = chu13MeasureMatchAll(chu13MatchAllProduction, index, workload.query)
			b = chu13MeasureMatchAll(chu13MatchAllReference, index, workload.query)
		} else {
			b = chu13MeasureMatchAll(chu13MatchAllReference, index, workload.query)
			a = chu13MeasureMatchAll(chu13MatchAllProduction, index, workload.query)
		}
		current = append(current, a)
		frozen = append(frozen, b)
		ratios = append(ratios, float64(b.nsPerOp)/float64(a.nsPerOp))
		t.Logf("CHU13_MATCHALL_AA workload=%s pair=%02d current_ns=%d frozen_ns=%d ratio=%.5f current_B=%d frozen_B=%d current_allocs=%d frozen_allocs=%d", workload.name, pair+1, a.nsPerOp, b.nsPerOp, ratios[len(ratios)-1], a.bytes, b.bytes, a.allocs, b.allocs)
	}
	return current, frozen, ratios
}

func chu13MatchAllCandidateComparison(t *testing.T, index *TokenPostingsIndex, workload chu13MatchAllWorkload) ([]chu13MatchAllMeasurement, []chu13MatchAllMeasurement, []float64) {
	t.Helper()
	frozen := make([]chu13MatchAllMeasurement, 0, 8)
	candidate := make([]chu13MatchAllMeasurement, 0, 8)
	ratios := make([]float64, 0, 8)
	for pair := 0; pair < 8; pair++ {
		var a, b chu13MatchAllMeasurement
		if pair%2 == 0 {
			a = chu13MeasureMatchAll(chu13MatchAllReference, index, workload.query)
			b = chu13MeasureMatchAll(chu13MatchAllStackScratchCandidate, index, workload.query)
		} else {
			b = chu13MeasureMatchAll(chu13MatchAllStackScratchCandidate, index, workload.query)
			a = chu13MeasureMatchAll(chu13MatchAllReference, index, workload.query)
		}
		frozen = append(frozen, a)
		candidate = append(candidate, b)
		ratios = append(ratios, float64(b.nsPerOp)/float64(a.nsPerOp))
		t.Logf("CHU13_MATCHALL_CANDIDATE workload=%s pair=%02d frozen_ns=%d candidate_ns=%d ratio=%.5f frozen_B=%d candidate_B=%d frozen_allocs=%d candidate_allocs=%d", workload.name, pair+1, a.nsPerOp, b.nsPerOp, ratios[len(ratios)-1], a.bytes, b.bytes, a.allocs, b.allocs)
	}
	return frozen, candidate, ratios
}

func chu13MeasureMatchAll(match func(*TokenPostingsIndex, []uint32, string) []uint32, index *TokenPostingsIndex, query string) chu13MatchAllMeasurement {
	result := testing.Benchmark(func(b *testing.B) {
		dst := make([]uint32, 0, index.Len())
		b.ReportAllocs()
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			dst = match(index, dst[:0], query)
			chu13MatchAllStackScratchSink = uint64(len(dst))
		}
	})
	return chu13MatchAllMeasurement{
		nsPerOp: result.NsPerOp(),
		bytes:   uint64(result.AllocedBytesPerOp()),
		allocs:  result.AllocsPerOp(),
	}
}

func chu13MatchAllProduction(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	return index.MatchAllInto(dst, query)
}

func chu13MatchAllStable(a, b []chu13MatchAllMeasurement, ratios []float64) bool {
	return chu13MatchAllSpread(chu13MatchAllTimes(a)) <= 0.05 &&
		chu13MatchAllSpread(chu13MatchAllTimes(b)) <= 0.05 &&
		chu13MatchAllSpread(ratios) <= 0.05 &&
		chu13MatchAllResourcesStable(a) && chu13MatchAllResourcesStable(b)
}

func chu13MatchAllResourcesStable(samples []chu13MatchAllMeasurement) bool {
	if len(samples) < 2 {
		return false
	}
	first := samples[0]
	for _, sample := range samples[1:] {
		if sample.bytes != first.bytes || sample.allocs != first.allocs {
			return false
		}
	}
	return true
}

func chu13MatchAllTimes(samples []chu13MatchAllMeasurement) []float64 {
	times := make([]float64, len(samples))
	for index, sample := range samples {
		times[index] = float64(sample.nsPerOp)
	}
	return times
}

func chu13MatchAllSpread(samples []float64) float64 {
	if len(samples) < 2 {
		return math.Inf(1)
	}
	minimum, maximum := samples[0], samples[0]
	for _, sample := range samples[1:] {
		minimum = math.Min(minimum, sample)
		maximum = math.Max(maximum, sample)
	}
	if minimum <= 0 {
		return math.Inf(1)
	}
	return maximum/minimum - 1
}

func chu13MatchAllMedianInt(samples []chu13MatchAllMeasurement, value func(chu13MatchAllMeasurement) int64) int64 {
	values := make([]int64, len(samples))
	for index, sample := range samples {
		values[index] = value(sample)
	}
	sort.Slice(values, func(left, right int) bool { return values[left] < values[right] })
	return values[len(values)/2]
}

func chu13MatchAllMedianUint(samples []chu13MatchAllMeasurement, value func(chu13MatchAllMeasurement) uint64) uint64 {
	values := make([]uint64, len(samples))
	for index, sample := range samples {
		values[index] = value(sample)
	}
	sort.Slice(values, func(left, right int) bool { return values[left] < values[right] })
	return values[len(values)/2]
}

func chu13VerifySingleCPU(t *testing.T) {
	t.Helper()
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read process CPU mask: %v", err)
	}
	for _, line := range strings.Split(string(status), "\n") {
		if !strings.HasPrefix(line, "Cpus_allowed_list:") {
			continue
		}
		allowed := strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:"))
		if allowed == "" || strings.ContainsAny(allowed, ",- ") {
			t.Fatalf("Go test is not pinned to exactly one CPU: %q", allowed)
		}
		t.Logf("CHU13_MATCHALL_PROCESS cpu=%s", allowed)
		return
	}
	t.Fatal("Cpus_allowed_list missing from /proc/self/status")
}

func chu13MatchAllHostEligible(t *testing.T, phase string) bool {
	t.Helper()
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read host load: %v", err)
	}
	fields := strings.Fields(string(loadavg))
	if len(fields) < 4 {
		t.Fatalf("unexpected /proc/loadavg: %q", loadavg)
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Fatalf("parse load1: %v", err)
	}
	runnableText := strings.SplitN(fields[3], "/", 2)[0]
	runnable, err := strconv.Atoi(runnableText)
	if err != nil {
		t.Fatalf("parse runnable task count: %v", err)
	}
	logicalCPUs := chu13MatchAllHostCPULimit(t)
	t.Logf("CHU13_MATCHALL_HOST_GATE phase=%s load1=%.2f runnable=%d limit=%d/%d", phase, load1, runnable, logicalCPUs, logicalCPUs)
	return load1 <= float64(logicalCPUs) && runnable <= logicalCPUs
}

func chu13MatchAllHostCPULimit(t *testing.T) int {
	t.Helper()
	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		return runtime.NumCPU()
	}
	limit, err := strconv.Atoi(configured)
	if err != nil || limit < 1 {
		t.Fatalf("invalid pre-pin host CPU limit %q", configured)
	}
	return limit
}
