package hatDataStructure

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

type orderedIndexRekeyCalibrationWorkload struct {
	name    string
	size    int
	sameKey bool
}

type orderedIndexRekeyCalibrationSample struct {
	result testing.BenchmarkResult
}

type orderedIndexRekeyCalibrationUpsert func(
	*OrderedIndex[orderedIndexRekeyCandidateValue, int],
	uint64,
	orderedIndexRekeyCandidateValue,
) error

func TestOrderedIndexRekeyCalibrationTimerSmoke(t *testing.T) {
	benchmark := &testing.B{}
	orderedIndexRekeyCalibrationStartTimer(benchmark)
	time.Sleep(time.Millisecond)
	benchmark.StopTimer()
	if elapsed := benchmark.Elapsed(); elapsed <= 0 {
		t.Fatalf("ordered-index calibration timer did not record elapsed work: %s", elapsed)
	}
}

func TestOrderedIndexRekeyPinnedCalibration(t *testing.T) {
	if !orderedIndexRekeyCalibrationRequirePinnedCPU(t) {
		return
	}

	workloads := []orderedIndexRekeyCalibrationWorkload{
		{name: "rekey-64", size: 64},
		{name: "rekey-1024", size: 1024},
		{name: "rekey-10000", size: 10000},
		{name: "same-key-1024", size: 1024, sameKey: true},
	}
	production := func(index *OrderedIndex[orderedIndexRekeyCandidateValue, int], id uint64, value orderedIndexRekeyCandidateValue) error {
		return index.Upsert(id, value)
	}

	for _, workload := range workloads {
		a, b, ratios, eligible := orderedIndexRekeyCalibrationPairs(t, workload, "A/A", production, production)
		if !eligible {
			return
		}
		orderedIndexRekeyCalibrationAssertStable(t, workload, "A/A", a, b, ratios)
	}

	candidate := func(index *OrderedIndex[orderedIndexRekeyCandidateValue, int], id uint64, value orderedIndexRekeyCandidateValue) error {
		return orderedIndexSingleShiftRekeyCandidate(index, id, value)
	}
	for _, workload := range workloads {
		baseline, proposed, ratios, eligible := orderedIndexRekeyCalibrationPairs(t, workload, "candidate", production, candidate)
		if !eligible {
			return
		}
		orderedIndexRekeyCalibrationAssertStable(t, workload, "candidate", baseline, proposed, ratios)

		baselineMedian := orderedIndexRekeyCalibrationMedian(orderedIndexRekeyCalibrationTimes(baseline))
		candidateMedian := orderedIndexRekeyCalibrationMedian(orderedIndexRekeyCalibrationTimes(proposed))
		t.Logf("ORDERED_REKEY_CANDIDATE_RESULT workload=%s production_ns=%.2f candidate_ns=%.2f candidate_over_production=%.5f", workload.name, baselineMedian, candidateMedian, candidateMedian/baselineMedian)
		if workload.size >= 1024 && !workload.sameKey && candidateMedian > baselineMedian*0.85 {
			t.Fatalf("%s single-shift median %.2f ns/op did not beat production %.2f ns/op by 15%%", workload.name, candidateMedian, baselineMedian)
		}
		if (workload.size == 64 || workload.sameKey) && candidateMedian > baselineMedian*1.05 {
			t.Fatalf("%s single-shift median %.2f ns/op regressed over production %.2f ns/op by more than 5%%", workload.name, candidateMedian, baselineMedian)
		}
	}
}

func orderedIndexRekeyCalibrationRequirePinnedCPU(t *testing.T) bool {
	t.Helper()
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("ordered-index calibration requires GOMAXPROCS=1, got %d", runtime.GOMAXPROCS(0))
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skipf("ordered-index calibration deferred: read process affinity: %v", err)
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		field, value, ok := strings.Cut(line, ":")
		if !ok || field != "Cpus_allowed_list" {
			continue
		}
		cpus := strings.TrimSpace(value)
		if cpus == "" || strings.ContainsAny(cpus, ",-\n") {
			t.Fatalf("ordered-index calibration requires a one-CPU process affinity, got %q", cpus)
		}
		if _, err := strconv.Atoi(cpus); err != nil {
			t.Fatalf("ordered-index calibration could not parse process CPU affinity %q: %v", cpus, err)
		}
		t.Logf("ORDERED_REKEY_PINNED_PROCESS cpu=%s", cpus)
		return true
	}
	t.Skip("ordered-index calibration deferred: /proc/self/status has no Cpus_allowed_list")
	return false
}

func orderedIndexRekeyCalibrationPairs(
	t *testing.T,
	workload orderedIndexRekeyCalibrationWorkload,
	phase string,
	pathA, pathB orderedIndexRekeyCalibrationUpsert,
) ([]orderedIndexRekeyCalibrationSample, []orderedIndexRekeyCalibrationSample, []float64, bool) {
	t.Helper()
	const pairCount = 12
	aSamples := make([]orderedIndexRekeyCalibrationSample, 0, pairCount)
	bSamples := make([]orderedIndexRekeyCalibrationSample, 0, pairCount)
	ratios := make([]float64, 0, pairCount)
	for pair := 0; pair < pairCount; pair++ {
		if !orderedIndexRekeyCalibrationHostGate(t, workload, phase, pair+1) {
			return nil, nil, nil, false
		}
		firstPath, secondPath := pathA, pathB
		order := "AB"
		if pair%2 == 1 {
			firstPath, secondPath = pathB, pathA
			order = "BA"
		}
		first := orderedIndexRekeyCalibrationMeasure(t, workload, firstPath)
		second := orderedIndexRekeyCalibrationMeasure(t, workload, secondPath)
		a, b := first, second
		if order == "BA" {
			a, b = second, first
		}
		if a.result.AllocedBytesPerOp() != 0 || a.result.AllocsPerOp() != 0 || b.result.AllocedBytesPerOp() != 0 || b.result.AllocsPerOp() != 0 {
			t.Fatalf("%s %s pair %02d changed zero-allocation resources: A %d B/op/%d allocs, B %d B/op/%d allocs",
				workload.name, phase, pair+1, a.result.AllocedBytesPerOp(), a.result.AllocsPerOp(), b.result.AllocedBytesPerOp(), b.result.AllocsPerOp())
		}
		aSamples = append(aSamples, a)
		bSamples = append(bSamples, b)
		ratio := float64(b.result.NsPerOp()) / float64(a.result.NsPerOp())
		ratios = append(ratios, ratio)
		t.Logf("ORDERED_REKEY_PAIR workload=%s phase=%s pair=%02d order=%s A_ns=%d B_ns=%d B_A=%.5f A_B=%d/%d B_B=%d/%d A_N=%d B_N=%d",
			workload.name, phase, pair+1, order, a.result.NsPerOp(), b.result.NsPerOp(), ratio,
			a.result.AllocedBytesPerOp(), a.result.AllocsPerOp(), b.result.AllocedBytesPerOp(), b.result.AllocsPerOp(), a.result.N, b.result.N)
	}
	return aSamples, bSamples, ratios, true
}

func orderedIndexRekeyCalibrationMeasure(
	t *testing.T,
	workload orderedIndexRekeyCalibrationWorkload,
	path orderedIndexRekeyCalibrationUpsert,
) orderedIndexRekeyCalibrationSample {
	t.Helper()
	id := uint64(workload.size / 2)
	if id == 0 {
		id = 1
	}
	var measured *OrderedIndex[orderedIndexRekeyCandidateValue, int]
	result := testing.Benchmark(func(b *testing.B) {
		b.StopTimer()
		index := newOrderedIndexRekeyCalibrationIndex(t, workload.size)
		b.ReportAllocs()
		orderedIndexRekeyCalibrationStartTimer(b)
		for operation := 0; operation < b.N; operation++ {
			if err := path(index, id, orderedIndexRekeyCalibrationValue(workload, operation)); err != nil {
				b.Fatalf("Upsert(%d) at operation %d: %v", id, operation, err)
			}
		}
		b.StopTimer()
		measured = index
	})
	if result.N <= 0 || measured == nil {
		t.Fatalf("%s benchmark produced no operations or final index", workload.name)
	}
	expected := newOrderedIndexRekeyCalibrationIndex(t, workload.size)
	if err := expected.Upsert(id, orderedIndexRekeyCalibrationValue(workload, result.N-1)); err != nil {
		t.Fatalf("%s expected final Upsert: %v", workload.name, err)
	}
	assertOrderedIndexRekeyCandidateState(t, measured, expected)
	return orderedIndexRekeyCalibrationSample{result: result}
}

func orderedIndexRekeyCalibrationStartTimer(b *testing.B) {
	b.ResetTimer()
	b.StartTimer()
}

func newOrderedIndexRekeyCalibrationIndex(t *testing.T, size int) *OrderedIndex[orderedIndexRekeyCandidateValue, int] {
	t.Helper()
	index, err := NewOrderedIndex(
		func(value orderedIndexRekeyCandidateValue) int { return value.Key },
		orderedIndexRekeyCandidateCompare,
		size,
	)
	if err != nil {
		t.Fatalf("NewOrderedIndex(%d): %v", size, err)
	}
	for id := 1; id <= size; id++ {
		value := orderedIndexRekeyCandidateValue{Key: id * 4, Payload: id * 10}
		if err := index.Upsert(uint64(id), value); err != nil {
			t.Fatalf("initial Upsert(%d): %v", id, err)
		}
	}
	return index
}

func orderedIndexRekeyCalibrationValue(workload orderedIndexRekeyCalibrationWorkload, operation int) orderedIndexRekeyCandidateValue {
	id := workload.size / 2
	if id == 0 {
		id = 1
	}
	key := id * 4
	if !workload.sameKey {
		if operation%2 == 0 {
			key = -100
		} else {
			key = workload.size*4 + 100
		}
	}
	return orderedIndexRekeyCandidateValue{Key: key, Payload: operation + 1}
}

func orderedIndexRekeyCalibrationHostGate(t *testing.T, workload orderedIndexRekeyCalibrationWorkload, phase string, pair int) bool {
	t.Helper()
	loadData, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Skipf("ordered-index calibration deferred: read host load: %v", err)
		return false
	}
	fields := strings.Fields(string(loadData))
	if len(fields) < 4 {
		t.Skipf("ordered-index calibration deferred: malformed /proc/loadavg %q", string(loadData))
		return false
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(load1) {
		t.Skipf("ordered-index calibration deferred: parse load1 from %q", fields[0])
		return false
	}
	runnableFields := strings.SplitN(fields[3], "/", 2)
	if len(runnableFields) != 2 {
		t.Skipf("ordered-index calibration deferred: malformed runnable count %q", fields[3])
		return false
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		t.Skipf("ordered-index calibration deferred: parse runnable count %q: %v", fields[3], err)
		return false
	}
	hostCPUs, err := orderedIndexRekeyCalibrationHostLogicalCPUs()
	if err != nil || hostCPUs < 1 {
		t.Skipf("ordered-index calibration deferred: read host logical CPU count: %v", err)
		return false
	}
	t.Logf("ORDERED_REKEY_HOST_GATE workload=%s phase=%s pair=%02d load1=%.2f runnable=%d limits=%d/%d",
		workload.name, phase, pair, load1, runnable, hostCPUs, hostCPUs)
	if load1 > float64(hostCPUs) || runnable > hostCPUs {
		t.Skipf("ordered-index calibration deferred: host gate load1=%.2f runnable=%d exceeds %d/%d", load1, runnable, hostCPUs, hostCPUs)
		return false
	}
	return true
}

func orderedIndexRekeyCalibrationHostLogicalCPUs() (int, error) {
	data, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, err
	}
	count := 0
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] == "cpu" || !strings.HasPrefix(fields[0], "cpu") {
			continue
		}
		if _, err := strconv.Atoi(strings.TrimPrefix(fields[0], "cpu")); err == nil {
			count++
		}
	}
	return count, nil
}

func orderedIndexRekeyCalibrationAssertStable(
	t *testing.T,
	workload orderedIndexRekeyCalibrationWorkload,
	phase string,
	a, b []orderedIndexRekeyCalibrationSample,
	ratios []float64,
) {
	t.Helper()
	aSpread := orderedIndexRekeyCalibrationSpread(orderedIndexRekeyCalibrationTimes(a))
	bSpread := orderedIndexRekeyCalibrationSpread(orderedIndexRekeyCalibrationTimes(b))
	ratioSpread := orderedIndexRekeyCalibrationSpread(ratios)
	t.Logf("ORDERED_REKEY_RESULT workload=%s phase=%s A_spread=%.2f%% B_spread=%.2f%% ratio_spread=%.2f%%",
		workload.name, phase, aSpread*100, bSpread*100, ratioSpread*100)
	if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
		t.Fatalf("%s %s stability failed: A %.2f%% B %.2f%% ratio %.2f%%; max 5%%",
			workload.name, phase, aSpread*100, bSpread*100, ratioSpread*100)
	}
}

func orderedIndexRekeyCalibrationTimes(samples []orderedIndexRekeyCalibrationSample) []float64 {
	values := make([]float64, len(samples))
	for i, sample := range samples {
		values[i] = float64(sample.result.NsPerOp())
	}
	return values
}

func orderedIndexRekeyCalibrationSpread(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 || math.IsNaN(value) {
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

func orderedIndexRekeyCalibrationMedian(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	copyOfValues := append([]float64(nil), values...)
	for i := 1; i < len(copyOfValues); i++ {
		value := copyOfValues[i]
		position := i
		for position > 0 && copyOfValues[position-1] > value {
			copyOfValues[position] = copyOfValues[position-1]
			position--
		}
		copyOfValues[position] = value
	}
	middle := len(copyOfValues) / 2
	if len(copyOfValues)%2 == 0 {
		return (copyOfValues[middle-1] + copyOfValues[middle]) / 2
	}
	return copyOfValues[middle]
}
