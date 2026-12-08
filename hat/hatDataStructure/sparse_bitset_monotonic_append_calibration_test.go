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
	"time"
)

const (
	sparseBitsetAppendCalibrationPairCount = 8
	sparseBitsetAppendCalibrationMaxLoad   = 16
)

type sparseBitsetAppendCalibrationWorkload struct {
	name   string
	values []uint64
}

type sparseBitsetAppendCalibrationAdd func(*SparseBitset, uint64) bool

type sparseBitsetAppendCalibrationSample struct {
	result testing.BenchmarkResult
}

var sparseBitsetAppendCalibrationSink uint64

func TestSparseBitsetMonotonicAppendCalibrationTimerSmoke(t *testing.T) {
	benchmark := &testing.B{}
	sparseBitsetAppendCalibrationStartTimer(benchmark)
	time.Sleep(time.Millisecond)
	benchmark.StopTimer()
	if elapsed := benchmark.Elapsed(); elapsed <= 0 {
		t.Fatalf("calibration timer did not record elapsed work: %s", elapsed)
	}
}

func TestSparseBitsetMonotonicAppendPinnedLongAA(t *testing.T) {
	if !sparseBitsetAppendCalibrationRequirePinnedCPU(t) {
		return
	}
	if !sparseBitsetAppendCalibrationHostGate(t, "A/A", "initial", 0, "start") {
		return
	}

	workloads := sparseBitsetAppendCalibrationWorkloads()
	production := func(bitset *SparseBitset, value uint64) bool { return bitset.add(value) }
	reference := sparseBitsetAddMonotonicAppendReference
	for _, workload := range workloads {
		productionSamples, referenceSamples, ratios, eligible := sparseBitsetAppendCalibrationPairs(
			t, workload, "A/A", production, reference,
		)
		if !eligible {
			return
		}
		sparseBitsetAppendCalibrationAssertStable(t, workload, "A/A", productionSamples, referenceSamples, ratios)
	}

	if !sparseBitsetAppendCalibrationHostGate(t, "candidate", "all-workloads", 0, "start") {
		return
	}
	candidate := sparseBitsetAddMonotonicAppendCandidate
	for _, workload := range workloads {
		referenceSamples, candidateSamples, ratios, eligible := sparseBitsetAppendCalibrationPairs(
			t, workload, "candidate", reference, candidate,
		)
		if !eligible {
			return
		}
		sparseBitsetAppendCalibrationAssertStable(t, workload, "candidate", referenceSamples, candidateSamples, ratios)
		baselineMedian := sparseBitsetAppendCalibrationMedian(referenceSamples)
		candidateMedian := sparseBitsetAppendCalibrationMedian(candidateSamples)
		candidateOverBaseline := candidateMedian / baselineMedian
		t.Logf("SB_MONOTONIC_CANDIDATE workload=%s baseline_ns=%.2f candidate_ns=%.2f candidate_over_baseline=%.5f",
			workload.name, baselineMedian, candidateMedian, candidateOverBaseline)
		if workload.name == "ascending-16384" && candidateOverBaseline > 0.92 {
			t.Fatalf("%s candidate median %.2f ns/build did not beat baseline %.2f ns/build by 8%%",
				workload.name, candidateMedian, baselineMedian)
		}
		if workload.name != "ascending-16384" && candidateOverBaseline > 1.05 {
			t.Fatalf("%s candidate median %.2f ns/build regressed over baseline %.2f ns/build by more than 5%%",
				workload.name, candidateMedian, baselineMedian)
		}
	}
}

func sparseBitsetAppendCalibrationWorkloads() []sparseBitsetAppendCalibrationWorkload {
	ascending := func(count int) []uint64 {
		values := make([]uint64, count)
		for index := range values {
			values[index] = uint64(index) << sparseBitsetContainerBits
		}
		return values
	}
	descending := func(count int) []uint64 {
		values := make([]uint64, count)
		for index := range values {
			values[index] = uint64(count-index-1) << sparseBitsetContainerBits
		}
		return values
	}
	singleContainer := make([]uint64, 4096)
	for index := range singleContainer {
		singleContainer[index] = uint64(index)
	}
	return []sparseBitsetAppendCalibrationWorkload{
		{name: "ascending-16384", values: ascending(16384)},
		{name: "ascending-256", values: ascending(256)},
		{name: "descending-256", values: descending(256)},
		{name: "single-container-4096", values: singleContainer},
	}
}

func sparseBitsetAppendCalibrationPairs(
	t *testing.T,
	workload sparseBitsetAppendCalibrationWorkload,
	phase string,
	pathA, pathB sparseBitsetAppendCalibrationAdd,
) ([]sparseBitsetAppendCalibrationSample, []sparseBitsetAppendCalibrationSample, []float64, bool) {
	t.Helper()
	expected := sparseBitsetAppendCalibrationExpected(t, workload.values)
	checked := sparseBitsetAppendCalibrationChecks(workload.values)
	aSamples := make([]sparseBitsetAppendCalibrationSample, 0, sparseBitsetAppendCalibrationPairCount)
	bSamples := make([]sparseBitsetAppendCalibrationSample, 0, sparseBitsetAppendCalibrationPairCount)
	ratios := make([]float64, 0, sparseBitsetAppendCalibrationPairCount)
	for pair := 0; pair < sparseBitsetAppendCalibrationPairCount; pair++ {
		firstPath, secondPath := pathA, pathB
		order := "AB"
		if pair%2 == 1 {
			firstPath, secondPath = pathB, pathA
			order = "BA"
		}
		if !sparseBitsetAppendCalibrationHostGate(t, phase, workload.name, pair+1, "A") {
			return nil, nil, nil, false
		}
		first := sparseBitsetAppendCalibrationMeasure(t, workload, expected, checked, firstPath)
		if !sparseBitsetAppendCalibrationHostGate(t, phase, workload.name, pair+1, "B") {
			return nil, nil, nil, false
		}
		second := sparseBitsetAppendCalibrationMeasure(t, workload, expected, checked, secondPath)
		a, b := first, second
		if order == "BA" {
			a, b = second, first
		}
		aSamples = append(aSamples, a)
		bSamples = append(bSamples, b)
		ratio := float64(b.result.NsPerOp()) / float64(a.result.NsPerOp())
		ratios = append(ratios, ratio)
		t.Logf("SB_MONOTONIC_PAIR workload=%s phase=%s pair=%02d order=%s A_ns=%d B_ns=%d B_A=%.5f A_B=%d/%d B_B=%d/%d A_N=%d B_N=%d",
			workload.name, phase, pair+1, order, a.result.NsPerOp(), b.result.NsPerOp(), ratio,
			a.result.AllocedBytesPerOp(), a.result.AllocsPerOp(),
			b.result.AllocedBytesPerOp(), b.result.AllocsPerOp(), a.result.N, b.result.N)
	}
	return aSamples, bSamples, ratios, true
}

func sparseBitsetAppendCalibrationMeasure(
	t *testing.T,
	workload sparseBitsetAppendCalibrationWorkload,
	expected *SparseBitset,
	checked []uint64,
	add sparseBitsetAppendCalibrationAdd,
) sparseBitsetAppendCalibrationSample {
	t.Helper()
	var measured SparseBitset
	result := testing.Benchmark(func(b *testing.B) {
		b.StopTimer()
		b.ReportAllocs()
		sparseBitsetAppendCalibrationStartTimer(b)
		for operation := 0; operation < b.N; operation++ {
			var bitset SparseBitset
			for _, value := range workload.values {
				add(&bitset, value)
			}
			sparseBitsetAppendCalibrationSink = bitset.count
			measured = bitset
		}
		b.StopTimer()
	})
	if result.N <= 0 || sparseBitsetAppendCalibrationSink != expected.count {
		t.Fatalf("%s benchmark produced no valid build: N=%d count=%d want=%d",
			workload.name, result.N, sparseBitsetAppendCalibrationSink, expected.count)
	}
	sparseBitsetAppendCalibrationAssertState(t, workload.name, expected, &measured, checked)
	return sparseBitsetAppendCalibrationSample{result: result}
}

func sparseBitsetAppendCalibrationExpected(t *testing.T, values []uint64) *SparseBitset {
	t.Helper()
	bitset := &SparseBitset{}
	for _, value := range values {
		if !sparseBitsetAddMonotonicAppendReference(bitset, value) {
			t.Fatalf("reference unexpectedly rejected workload value %d", value)
		}
	}
	return bitset
}

func sparseBitsetAppendCalibrationChecks(values []uint64) []uint64 {
	return []uint64{values[0], values[len(values)-1], 0, 1 << sparseBitsetContainerBits, 99 << sparseBitsetContainerBits, ^uint64(0)}
}

func sparseBitsetAppendCalibrationAssertState(
	t *testing.T,
	workload string,
	want, got *SparseBitset,
	checked []uint64,
) {
	t.Helper()
	if got.Count() != want.Count() || got.ContainerCount() != want.ContainerCount() {
		t.Fatalf("%s count/container count = %d/%d, want %d/%d",
			workload, got.Count(), got.ContainerCount(), want.Count(), want.ContainerCount())
	}
	if gotValues, wantValues := got.Values(), want.Values(); !reflect.DeepEqual(gotValues, wantValues) {
		t.Fatalf("%s final Values() differ from expected", workload)
	}
	for _, value := range checked {
		if gotContains, wantContains := got.Contains(value), want.Contains(value); gotContains != wantContains {
			t.Fatalf("%s Contains(%d) = %t, want %t", workload, value, gotContains, wantContains)
		}
	}
}

func sparseBitsetAppendCalibrationAssertStable(
	t *testing.T,
	workload sparseBitsetAppendCalibrationWorkload,
	phase string,
	a, b []sparseBitsetAppendCalibrationSample,
	ratios []float64,
) {
	t.Helper()
	aTimes, bTimes := sparseBitsetAppendCalibrationTimes(a), sparseBitsetAppendCalibrationTimes(b)
	aSpread := sparseBitsetAppendCalibrationSpread(aTimes)
	bSpread := sparseBitsetAppendCalibrationSpread(bTimes)
	ratioSpread := sparseBitsetAppendCalibrationSpread(ratios)
	t.Logf("SB_MONOTONIC_RESULT workload=%s phase=%s A_spread=%.2f%% B_spread=%.2f%% ratio_spread=%.2f%%",
		workload.name, phase, aSpread*100, bSpread*100, ratioSpread*100)
	if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
		t.Fatalf("%s %s stability failed: A %.2f%% B %.2f%% ratio %.2f%%; max 5%%",
			workload.name, phase, aSpread*100, bSpread*100, ratioSpread*100)
	}
	bytesPerOp, allocsPerOp := a[0].result.AllocedBytesPerOp(), a[0].result.AllocsPerOp()
	for pair := range a {
		for _, sample := range []sparseBitsetAppendCalibrationSample{a[pair], b[pair]} {
			if sample.result.AllocedBytesPerOp() != bytesPerOp || sample.result.AllocsPerOp() != allocsPerOp {
				t.Fatalf("%s %s resource counts changed: got %d B/op/%d allocs, want %d/%d",
					workload.name, phase, sample.result.AllocedBytesPerOp(), sample.result.AllocsPerOp(), bytesPerOp, allocsPerOp)
			}
		}
	}
}

func sparseBitsetAppendCalibrationTimes(samples []sparseBitsetAppendCalibrationSample) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = float64(sample.result.NsPerOp())
	}
	return values
}

func sparseBitsetAppendCalibrationSpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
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

func sparseBitsetAppendCalibrationMedian(samples []sparseBitsetAppendCalibrationSample) float64 {
	values := sparseBitsetAppendCalibrationTimes(samples)
	sort.Float64s(values)
	if len(values) == 0 {
		return 0
	}
	middle := len(values) / 2
	if len(values)%2 == 1 {
		return values[middle]
	}
	return (values[middle-1] + values[middle]) / 2
}

func sparseBitsetAppendCalibrationRequirePinnedCPU(t *testing.T) bool {
	t.Helper()
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("calibration requires GOMAXPROCS=1, got %d", runtime.GOMAXPROCS(0))
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skipf("calibration deferred: read process affinity: %v", err)
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		field, value, ok := strings.Cut(line, ":")
		if !ok || field != "Cpus_allowed_list" {
			continue
		}
		cpus := strings.TrimSpace(value)
		if cpus == "" || strings.ContainsAny(cpus, ",-\n") {
			t.Fatalf("calibration requires one allowed CPU, got %q", cpus)
		}
		if _, err := strconv.Atoi(cpus); err != nil {
			t.Fatalf("calibration could not parse CPU affinity %q: %v", cpus, err)
		}
		t.Logf("SB_MONOTONIC_PINNED_PROCESS cpu=%s", cpus)
		return true
	}
	t.Skip("calibration deferred: /proc/self/status has no Cpus_allowed_list")
	return false
}

func sparseBitsetAppendCalibrationHostGate(
	t *testing.T,
	phase, workload string,
	pair int,
	arm string,
) bool {
	t.Helper()
	if runtime.NumCPU() != 32 {
		t.Skipf("calibration deferred: registered host has 32 logical CPUs, found %d", runtime.NumCPU())
		return false
	}
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Skipf("calibration deferred: read host load: %v", err)
		return false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Skipf("calibration deferred: malformed /proc/loadavg %q", string(data))
		return false
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(load1) {
		t.Skipf("calibration deferred: parse load1 from %q", fields[0])
		return false
	}
	runnableFields := strings.SplitN(fields[3], "/", 2)
	if len(runnableFields) != 2 {
		t.Skipf("calibration deferred: malformed runnable count %q", fields[3])
		return false
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		t.Skipf("calibration deferred: parse runnable count %q: %v", fields[3], err)
		return false
	}
	t.Logf("SB_MONOTONIC_HOST_GATE phase=%s workload=%s pair=%02d arm=%s load1=%.2f runnable=%d limits=%d/%d",
		phase, workload, pair, arm, load1, runnable, sparseBitsetAppendCalibrationMaxLoad, sparseBitsetAppendCalibrationMaxLoad)
	if load1 > sparseBitsetAppendCalibrationMaxLoad || runnable > sparseBitsetAppendCalibrationMaxLoad {
		t.Skipf("calibration deferred: host gate load1=%.2f runnable=%d exceeds %d/%d",
			load1, runnable, sparseBitsetAppendCalibrationMaxLoad, sparseBitsetAppendCalibrationMaxLoad)
		return false
	}
	return true
}

func sparseBitsetAppendCalibrationStartTimer(benchmark *testing.B) {
	benchmark.ResetTimer()
	benchmark.StartTimer()
}
