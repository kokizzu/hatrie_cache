package hatDataStructure

import (
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	roaringSnapshotRestoreProcessCPUPairCount         = 8
	roaringSnapshotRestoreProcessCPUTargetNS   uint64 = 500_000_000
	roaringSnapshotRestoreProcessCPUMaxBatches        = 64
	roaringSnapshotRestoreProcessCPUPhaseEnv          = "HATRIE_ROARING_SNAPSHOT_PROCESS_CPU"
)

type roaringSnapshotRestoreProcessCPUSample struct {
	processCPUNSPerRestore float64
	wallNSPerRestore       float64
}

type roaringSnapshotRestoreProcessCPUResources struct {
	bytesPerBatch  uint64
	allocsPerBatch uint64
}

func TestRoaringSnapshotRestoreProcessCPUAccounting(t *testing.T) {
	start := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 1, Usec: 200_000},
		Stime: syscall.Timeval{Usec: 100_000},
	}
	end := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 2, Usec: 50_000},
		Stime: syscall.Timeval{Usec: 250_000},
	}
	got, err := roaringSnapshotRestoreProcessCPUElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1_000_000_000 {
		t.Fatalf("process CPU delta = %d ns, want 1000000000", got)
	}
	if _, err := roaringSnapshotRestoreProcessCPUElapsedNS(end, start); err == nil {
		t.Fatal("decreasing process CPU counters were accepted")
	}
	if _, err := roaringSnapshotRestoreProcessCPUTimevalNS(syscall.Timeval{Sec: -1}); err == nil {
		t.Fatal("negative process CPU timeval was accepted")
	}
	if _, err := roaringSnapshotRestoreProcessCPUTimevalNS(syscall.Timeval{Sec: int64(^uint64(0) >> 1)}); err == nil {
		t.Fatal("overflowing process CPU timeval was accepted")
	}
}

func TestRoaringSnapshotRestoreProcessCPUCalibrationGates(t *testing.T) {
	if roaringSnapshotRestoreProcessCPUPairCount != 8 {
		t.Fatalf("pair count = %d, want 8", roaringSnapshotRestoreProcessCPUPairCount)
	}
	for pair := 1; pair <= roaringSnapshotRestoreProcessCPUPairCount; pair++ {
		first, second := roaringSnapshotRestoreProcessCPUPairSides("A/A", pair)
		if pair%2 == 1 {
			if first != "current" || second != "comparison" {
				t.Fatalf("pair %d order = %s/%s, want current/comparison", pair, first, second)
			}
		} else if first != "comparison" || second != "current" {
			t.Fatalf("pair %d order = %s/%s, want comparison/current", pair, first, second)
		}
		candidateFirst, candidateSecond := roaringSnapshotRestoreProcessCPUPairSides("candidate", pair)
		if pair%2 == 1 && (candidateFirst != "baseline" || candidateSecond != "candidate") {
			t.Fatalf("candidate pair %d order = %s/%s, want baseline/candidate", pair, candidateFirst, candidateSecond)
		}
		if pair%2 == 0 && (candidateFirst != "candidate" || candidateSecond != "baseline") {
			t.Fatalf("candidate pair %d order = %s/%s, want candidate/baseline", pair, candidateFirst, candidateSecond)
		}
	}

	stableA := make([]roaringSnapshotRestoreProcessCPUSample, roaringSnapshotRestoreProcessCPUPairCount)
	stableB := make([]roaringSnapshotRestoreProcessCPUSample, roaringSnapshotRestoreProcessCPUPairCount)
	for index := range stableA {
		variation := float64(index%2) * 1_000
		stableA[index] = roaringSnapshotRestoreProcessCPUSample{processCPUNSPerRestore: 1_000_000 + variation, wallNSPerRestore: 3_000_000 + variation}
		stableB[index] = roaringSnapshotRestoreProcessCPUSample{processCPUNSPerRestore: 1_001_000 + variation, wallNSPerRestore: 3_001_000 + variation}
	}
	if failures := roaringSnapshotRestoreProcessCPUStabilityFailures(stableA, stableB); len(failures) != 0 {
		t.Fatalf("stable same-source controls rejected: %v", failures)
	}
	unstable := append([]roaringSnapshotRestoreProcessCPUSample(nil), stableA...)
	unstable[0].processCPUNSPerRestore *= 1.2
	if failures := roaringSnapshotRestoreProcessCPUStabilityFailures(unstable, stableB); len(failures) == 0 {
		t.Fatal("unstable same-source arm was accepted")
	}
	unstableWall := append([]roaringSnapshotRestoreProcessCPUSample(nil), stableA...)
	unstableWall[0].wallNSPerRestore *= 1.2
	if failures := roaringSnapshotRestoreProcessCPUStabilityFailures(unstableWall, stableB); len(failures) == 0 {
		t.Fatal("unstable wall-time arm was accepted")
	}
	ratioOnlyA := make([]roaringSnapshotRestoreProcessCPUSample, roaringSnapshotRestoreProcessCPUPairCount)
	ratioOnlyB := make([]roaringSnapshotRestoreProcessCPUSample, roaringSnapshotRestoreProcessCPUPairCount)
	for index := range ratioOnlyA {
		factorA, factorB := 1.0, 1.04
		if index%2 == 1 {
			factorA, factorB = factorB, factorA
		}
		ratioOnlyA[index] = roaringSnapshotRestoreProcessCPUSample{processCPUNSPerRestore: factorA * 1_000_000, wallNSPerRestore: 3_000_000}
		ratioOnlyB[index] = roaringSnapshotRestoreProcessCPUSample{processCPUNSPerRestore: factorB * 1_000_000, wallNSPerRestore: 3_000_000}
	}
	if spreadA, spreadB := roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(ratioOnlyA, true)), roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(ratioOnlyB, true)); spreadA > 0.05 || spreadB > 0.05 {
		t.Fatalf("ratio-only fixture arm spreads = %.2f%%/%.2f%%, want each within 5%%", spreadA*100, spreadB*100)
	}
	pairedRatioFailure := false
	for _, failure := range roaringSnapshotRestoreProcessCPUStabilityFailures(ratioOnlyA, ratioOnlyB) {
		if strings.HasPrefix(failure, "process CPU paired ratios spread ") {
			pairedRatioFailure = true
		}
	}
	if !pairedRatioFailure {
		t.Fatal("unstable paired process-CPU ratios were accepted when arm spreads were individually within 5%")
	}
	if batches, err := roaringSnapshotRestoreProcessCPUBatchCount(roaringSnapshotRestoreProcessCPUTargetNS, 100_000_000); err != nil || batches != 5 {
		t.Fatalf("batch calibration = %d, %v; want 5, nil", batches, err)
	}
	if _, err := roaringSnapshotRestoreProcessCPUBatchCount(roaringSnapshotRestoreProcessCPUTargetNS, 1); err == nil {
		t.Fatal("unbounded batch calibration was accepted")
	}
}

func TestRoaringBitmapSnapshotRestoreProcessCPUCalibration(t *testing.T) {
	if os.Getenv(roaringSnapshotRestoreProcessCPUPhaseEnv) != "1" {
		t.Skip("set HATRIE_ROARING_SNAPSHOT_PROCESS_CPU=1 to run the fixed-work process-CPU calibration")
	}
	if !roaringSnapshotRestoreCalibrationRequirePinnedHost(t) {
		return
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)
	if !roaringSnapshotRestoreCalibrationHostGate(t, roaringSnapshotRestoreCalibrationWorkload{name: "process-cpu setup"}, "process-cpu A/A setup", 0) {
		return
	}

	workloads := roaringSnapshotRestoreCalibrationWorkloads(t)
	currentRestore := func(snapshot RoaringBitmapSnapshot) (RoaringBitmap, error) {
		return NewRoaringBitmapFromSnapshot(snapshot)
	}
	frozenRestore := roaringBitmapFromSnapshotFrozenCurrent
	candidateRestore := roaringBitmapFromSnapshotSingleDecode
	batchCounts := make([]int, len(workloads))

	for index, workload := range workloads {
		if !roaringSnapshotRestoreCalibrationHostGate(t, workload, "process-cpu A/A setup", 0) {
			return
		}
		roaringSnapshotRestoreProcessCPURequireParity(t, workload, currentRestore, frozenRestore)
		batches := roaringSnapshotRestoreProcessCPUCalibrateBatches(t, workload, currentRestore)
		batchCounts[index] = batches
		currentSamples, frozenSamples, eligible := roaringSnapshotRestoreProcessCPUPairs(
			t, workload, "A/A", batches, currentRestore, frozenRestore,
		)
		if !eligible {
			return
		}
		roaringSnapshotRestoreProcessCPURequireStable(t, workload, "A/A", currentSamples, frozenSamples)
		currentResources := roaringSnapshotRestoreProcessCPUMeasureResources(t, workload, currentRestore)
		frozenResources := roaringSnapshotRestoreProcessCPUMeasureResources(t, workload, frozenRestore)
		if currentResources != frozenResources {
			t.Fatalf("%s A/A resources differ: current=%+v frozen=%+v", workload.name, currentResources, frozenResources)
		}
		t.Logf("ROARING_PROCESS_CPU_AA_RESOURCES workload=%s bytes_per_batch=%d allocs_per_batch=%d batches_per_arm=%d",
			workload.name, currentResources.bytesPerBatch, currentResources.allocsPerBatch, batches)
	}

	for index, workload := range workloads {
		if !roaringSnapshotRestoreCalibrationHostGate(t, workload, "process-cpu candidate setup", 0) {
			return
		}
		baselineSamples, candidateSamples, eligible := roaringSnapshotRestoreProcessCPUPairs(
			t, workload, "candidate", batchCounts[index], frozenRestore, candidateRestore,
		)
		if !eligible {
			return
		}
		roaringSnapshotRestoreProcessCPURequireStable(t, workload, "candidate", baselineSamples, candidateSamples)
		baselineResources := roaringSnapshotRestoreProcessCPUMeasureResources(t, workload, frozenRestore)
		candidateResources := roaringSnapshotRestoreProcessCPUMeasureResources(t, workload, candidateRestore)
		roaringSnapshotRestoreProcessCPURequireCandidateGates(t, workload, baselineSamples, candidateSamples, baselineResources, candidateResources)
	}
}

func roaringSnapshotRestoreProcessCPUPairs(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	batches int,
	current, comparison func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) ([]roaringSnapshotRestoreProcessCPUSample, []roaringSnapshotRestoreProcessCPUSample, bool) {
	t.Helper()
	currentSamples := make([]roaringSnapshotRestoreProcessCPUSample, 0, roaringSnapshotRestoreProcessCPUPairCount)
	comparisonSamples := make([]roaringSnapshotRestoreProcessCPUSample, 0, roaringSnapshotRestoreProcessCPUPairCount)
	for pair := 1; pair <= roaringSnapshotRestoreProcessCPUPairCount; pair++ {
		if !roaringSnapshotRestoreCalibrationHostGate(t, workload, "process-cpu "+phase, pair) {
			return nil, nil, false
		}
		roaringSnapshotRestoreProcessCPURequireParity(t, workload, current, comparison)
		firstName, secondName := roaringSnapshotRestoreProcessCPUPairSides(phase, pair)
		if firstName == "" || secondName == "" {
			t.Fatalf("unsupported %s pair %d", phase, pair)
		}
		first, second := roaringSnapshotRestoreProcessCPUResolveArm(firstName, current, comparison), roaringSnapshotRestoreProcessCPUResolveArm(secondName, current, comparison)
		firstSample := roaringSnapshotRestoreProcessCPUMeasure(t, workload, batches, first)
		secondSample := roaringSnapshotRestoreProcessCPUMeasure(t, workload, batches, second)
		if pair%2 == 1 {
			currentSamples = append(currentSamples, firstSample)
			comparisonSamples = append(comparisonSamples, secondSample)
		} else {
			comparisonSamples = append(comparisonSamples, firstSample)
			currentSamples = append(currentSamples, secondSample)
		}
		roaringSnapshotRestoreProcessCPURequireParity(t, workload, current, comparison)
		currentSample := currentSamples[len(currentSamples)-1]
		comparisonSample := comparisonSamples[len(comparisonSamples)-1]
		t.Logf("ROARING_PROCESS_CPU_SAMPLE phase=%s workload=%s pair=%02d order=%s/%s cpu_current_ns_per_restore=%.2f cpu_comparison_ns_per_restore=%.2f cpu_ratio=%.6f wall_current_ns_per_restore=%.2f wall_comparison_ns_per_restore=%.2f wall_ratio=%.6f batches_per_arm=%d",
			phase, workload.name, pair, firstName, secondName,
			currentSample.processCPUNSPerRestore, comparisonSample.processCPUNSPerRestore,
			currentSample.processCPUNSPerRestore/comparisonSample.processCPUNSPerRestore,
			currentSample.wallNSPerRestore, comparisonSample.wallNSPerRestore,
			currentSample.wallNSPerRestore/comparisonSample.wallNSPerRestore, batches)
	}
	return currentSamples, comparisonSamples, true
}

func roaringSnapshotRestoreProcessCPUMeasure(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	batches int,
	restore func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) roaringSnapshotRestoreProcessCPUSample {
	t.Helper()
	runtime.GC()
	startCPU, err := roaringSnapshotRestoreProcessCPURead()
	if err != nil {
		t.Fatalf("read process CPU before %s sample: %v", workload.name, err)
	}
	started := time.Now()
	var restoredCardinality uint64
	for batch := 0; batch < batches; batch++ {
		for restoreIndex := 0; restoreIndex < workload.restoresPerBatch; restoreIndex++ {
			bitmap, restoreErr := restore(workload.snapshot)
			if restoreErr != nil {
				t.Fatalf("%s sample restore: %v", workload.name, restoreErr)
			}
			restoredCardinality += bitmap.count
		}
	}
	wallElapsed := time.Since(started)
	endCPU, err := roaringSnapshotRestoreProcessCPURead()
	if err != nil {
		t.Fatalf("read process CPU after %s sample: %v", workload.name, err)
	}
	cpuElapsed, err := roaringSnapshotRestoreProcessCPUElapsedNS(startCPU, endCPU)
	if err != nil {
		t.Fatalf("calculate %s process CPU delta: %v", workload.name, err)
	}
	runtime.KeepAlive(restoredCardinality)
	denominator := float64(batches * workload.restoresPerBatch)
	return roaringSnapshotRestoreProcessCPUSample{
		processCPUNSPerRestore: float64(cpuElapsed) / denominator,
		wallNSPerRestore:       float64(wallElapsed.Nanoseconds()) / denominator,
	}
}

func roaringSnapshotRestoreProcessCPUCalibrateBatches(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	restore func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) int {
	t.Helper()
	pilotBatches := 2
	pilot := roaringSnapshotRestoreProcessCPUMeasure(t, workload, pilotBatches, restore)
	cpuPerBatch := pilot.processCPUNSPerRestore * float64(workload.restoresPerBatch)
	batches, err := roaringSnapshotRestoreProcessCPUBatchCount(roaringSnapshotRestoreProcessCPUTargetNS, cpuPerBatch)
	if err != nil {
		t.Fatalf("%s process CPU sample calibration failed: %v", workload.name, err)
	}
	t.Logf("ROARING_PROCESS_CPU_BATCH_CALIBRATION workload=%s pilot_batches=%d pilot_cpu_ns_per_restore=%.2f pilot_wall_ns_per_restore=%.2f cpu_target_ns=%d fixed_batches=%d",
		workload.name, pilotBatches, pilot.processCPUNSPerRestore, pilot.wallNSPerRestore,
		roaringSnapshotRestoreProcessCPUTargetNS, batches)
	return batches
}

func roaringSnapshotRestoreProcessCPUBatchCount(targetNS uint64, observedNSPerBatch float64) (int, error) {
	if targetNS == 0 || observedNSPerBatch <= 0 || math.IsNaN(observedNSPerBatch) || math.IsInf(observedNSPerBatch, 0) {
		return 0, fmt.Errorf("invalid CPU calibration target/sample %d/%.2f", targetNS, observedNSPerBatch)
	}
	requested := math.Ceil(float64(targetNS) / observedNSPerBatch)
	if requested < 1 {
		requested = 1
	}
	if requested > roaringSnapshotRestoreProcessCPUMaxBatches {
		return 0, fmt.Errorf("CPU calibration requires %.0f batches, above cap %d", requested, roaringSnapshotRestoreProcessCPUMaxBatches)
	}
	return int(requested), nil
}

func roaringSnapshotRestoreProcessCPUMeasureResources(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	restore func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) roaringSnapshotRestoreProcessCPUResources {
	t.Helper()
	const repeats = 3
	runtime.GC()
	previousGCPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previousGCPercent)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var restoredCardinality uint64
	for repeat := 0; repeat < repeats; repeat++ {
		for restoreIndex := 0; restoreIndex < workload.restoresPerBatch; restoreIndex++ {
			bitmap, err := restore(workload.snapshot)
			if err != nil {
				t.Fatalf("%s resource restore: %v", workload.name, err)
			}
			restoredCardinality += bitmap.count
		}
	}
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(restoredCardinality)
	return roaringSnapshotRestoreProcessCPUResources{
		bytesPerBatch:  (after.TotalAlloc - before.TotalAlloc) / repeats,
		allocsPerBatch: (after.Mallocs - before.Mallocs) / repeats,
	}
}

func roaringSnapshotRestoreProcessCPURequireParity(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	current, comparison func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) {
	t.Helper()
	currentBitmap, currentErr := current(workload.snapshot)
	comparisonBitmap, comparisonErr := comparison(workload.snapshot)
	if currentErr != nil || comparisonErr != nil {
		t.Fatalf("%s process CPU parity errors current=%v comparison=%v", workload.name, currentErr, comparisonErr)
	}
	requireRoaringBitmapRestoreEqual(t, comparisonBitmap, currentBitmap)
}

func roaringSnapshotRestoreProcessCPURequireStable(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	current, comparison []roaringSnapshotRestoreProcessCPUSample,
) {
	t.Helper()
	failures := roaringSnapshotRestoreProcessCPUStabilityFailures(current, comparison)
	t.Logf("ROARING_PROCESS_CPU_STABILITY phase=%s workload=%s current_cpu_spread=%.2f%% comparison_cpu_spread=%.2f%% cpu_ratio_spread=%.2f%% current_wall_spread=%.2f%% comparison_wall_spread=%.2f%% wall_ratio_spread=%.2f%% max=5.00%%",
		phase, workload.name,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(current, true))*100,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(comparison, true))*100,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPURatios(current, comparison, true))*100,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(current, false))*100,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPUValues(comparison, false))*100,
		roaringSnapshotRestoreProcessCPUSpread(roaringSnapshotRestoreProcessCPURatios(current, comparison, false))*100)
	if len(failures) != 0 {
		t.Fatalf("%s %s process CPU calibration stability failed: %v", workload.name, phase, failures)
	}
}

func roaringSnapshotRestoreProcessCPUStabilityFailures(
	current, comparison []roaringSnapshotRestoreProcessCPUSample,
) []string {
	if len(current) != roaringSnapshotRestoreProcessCPUPairCount || len(comparison) != roaringSnapshotRestoreProcessCPUPairCount {
		return []string{fmt.Sprintf("sample counts current=%d comparison=%d, want %d each", len(current), len(comparison), roaringSnapshotRestoreProcessCPUPairCount)}
	}
	checks := []struct {
		name   string
		values []float64
	}{
		{name: "current process CPU arms", values: roaringSnapshotRestoreProcessCPUValues(current, true)},
		{name: "comparison process CPU arms", values: roaringSnapshotRestoreProcessCPUValues(comparison, true)},
		{name: "process CPU paired ratios", values: roaringSnapshotRestoreProcessCPURatios(current, comparison, true)},
		{name: "current wall arms", values: roaringSnapshotRestoreProcessCPUValues(current, false)},
		{name: "comparison wall arms", values: roaringSnapshotRestoreProcessCPUValues(comparison, false)},
		{name: "wall paired ratios", values: roaringSnapshotRestoreProcessCPURatios(current, comparison, false)},
	}
	var failures []string
	for _, check := range checks {
		spread := roaringSnapshotRestoreProcessCPUSpread(check.values)
		if spread > 0.05 {
			failures = append(failures, fmt.Sprintf("%s spread %.2f%% exceeds 5%%", check.name, spread*100))
		}
	}
	return failures
}

func roaringSnapshotRestoreProcessCPUValues(samples []roaringSnapshotRestoreProcessCPUSample, processCPU bool) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		if processCPU {
			values[index] = sample.processCPUNSPerRestore
		} else {
			values[index] = sample.wallNSPerRestore
		}
	}
	return values
}

func roaringSnapshotRestoreProcessCPURatios(
	current, comparison []roaringSnapshotRestoreProcessCPUSample,
	processCPU bool,
) []float64 {
	if len(current) != len(comparison) {
		return nil
	}
	ratio := make([]float64, len(current))
	for index := range current {
		if processCPU {
			ratio[index] = current[index].processCPUNSPerRestore / comparison[index].processCPUNSPerRestore
		} else {
			ratio[index] = current[index].wallNSPerRestore / comparison[index].wallNSPerRestore
		}
	}
	return ratio
}

func roaringSnapshotRestoreProcessCPUSpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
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

func roaringSnapshotRestoreProcessCPURequireCandidateGates(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	baseline, candidate []roaringSnapshotRestoreProcessCPUSample,
	baselineResources, candidateResources roaringSnapshotRestoreProcessCPUResources,
) {
	t.Helper()
	if failures := roaringSnapshotRestoreProcessCPUStabilityFailures(baseline, candidate); len(failures) != 0 {
		t.Fatalf("%s candidate process CPU calibration unstable: %v", workload.name, failures)
	}
	baselineCPU := roaringSnapshotRestoreProcessCPUMedian(roaringSnapshotRestoreProcessCPUValues(baseline, true))
	candidateCPU := roaringSnapshotRestoreProcessCPUMedian(roaringSnapshotRestoreProcessCPUValues(candidate, true))
	baselineWall := roaringSnapshotRestoreProcessCPUMedian(roaringSnapshotRestoreProcessCPUValues(baseline, false))
	candidateWall := roaringSnapshotRestoreProcessCPUMedian(roaringSnapshotRestoreProcessCPUValues(candidate, false))
	cpuRatio := candidateCPU / baselineCPU
	wallRatio := candidateWall / baselineWall
	expectedAllocationReduction := uint64(workload.restoresPerBatch * len(workload.snapshot.Containers))
	t.Logf("ROARING_PROCESS_CPU_CANDIDATE workload=%s baseline_cpu_median_ns_per_restore=%.2f candidate_cpu_median_ns_per_restore=%.2f cpu_ratio=%.6f baseline_wall_median_ns_per_restore=%.2f candidate_wall_median_ns_per_restore=%.2f wall_ratio=%.6f baseline_bytes_per_batch=%d candidate_bytes_per_batch=%d baseline_allocs_per_batch=%d candidate_allocs_per_batch=%d expected_allocation_reduction=%d",
		workload.name, baselineCPU, candidateCPU, cpuRatio, baselineWall, candidateWall, wallRatio,
		baselineResources.bytesPerBatch, candidateResources.bytesPerBatch,
		baselineResources.allocsPerBatch, candidateResources.allocsPerBatch, expectedAllocationReduction)
	if candidateCPU > baselineCPU {
		t.Fatalf("%s process CPU median regressed: ratio %.6f > 1", workload.name, cpuRatio)
	}
	if candidateResources.bytesPerBatch > baselineResources.bytesPerBatch {
		t.Fatalf("%s candidate allocated more bytes: %d > %d", workload.name, candidateResources.bytesPerBatch, baselineResources.bytesPerBatch)
	}
	if baselineResources.allocsPerBatch < candidateResources.allocsPerBatch {
		t.Fatalf("%s candidate allocated more objects: %d > %d", workload.name,
			candidateResources.allocsPerBatch, baselineResources.allocsPerBatch)
	}
	if baselineResources.allocsPerBatch-candidateResources.allocsPerBatch != expectedAllocationReduction {
		t.Fatalf("%s allocation reduction = %d, want exactly %d", workload.name,
			baselineResources.allocsPerBatch-candidateResources.allocsPerBatch, expectedAllocationReduction)
	}
	if workload.name == "dense-bitmap" || workload.name == "mixed" {
		if wallRatio > 0.85 {
			t.Fatalf("%s median wall-latency improvement is below 15%%: candidate/baseline=%.6f", workload.name, wallRatio)
		}
		if baselineResources.bytesPerBatch == 0 || float64(baselineResources.bytesPerBatch-candidateResources.bytesPerBatch)/float64(baselineResources.bytesPerBatch) < 0.25 {
			t.Fatalf("%s byte reduction is below 25%%", workload.name)
		}
	} else if wallRatio > 1.03 {
		t.Fatalf("%s median wall-latency regression exceeds 3%%: candidate/baseline=%.6f", workload.name, wallRatio)
	}
}

func roaringSnapshotRestoreProcessCPUMedian(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 0 {
		return (ordered[middle-1] + ordered[middle]) / 2
	}
	return ordered[middle]
}

func roaringSnapshotRestoreProcessCPUPairSides(phase string, pair int) (string, string) {
	if pair < 1 || pair > roaringSnapshotRestoreProcessCPUPairCount {
		return "", ""
	}
	first, second := "current", "comparison"
	if phase == "candidate" {
		first, second = "baseline", "candidate"
	} else if phase != "A/A" {
		return "", ""
	}
	if pair%2 == 0 {
		first, second = second, first
	}
	return first, second
}

func roaringSnapshotRestoreProcessCPUResolveArm(
	name string,
	current, comparison func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) func(RoaringBitmapSnapshot) (RoaringBitmap, error) {
	switch name {
	case "current", "baseline":
		return current
	case "comparison", "candidate":
		return comparison
	default:
		return nil
	}
}

func roaringSnapshotRestoreProcessCPURead() (syscall.Rusage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return syscall.Rusage{}, fmt.Errorf("getrusage(RUSAGE_SELF): %w", err)
	}
	return usage, nil
}

func roaringSnapshotRestoreProcessCPUElapsedNS(start, end syscall.Rusage) (uint64, error) {
	startUser, err := roaringSnapshotRestoreProcessCPUTimevalNS(start.Utime)
	if err != nil {
		return 0, err
	}
	startSystem, err := roaringSnapshotRestoreProcessCPUTimevalNS(start.Stime)
	if err != nil {
		return 0, err
	}
	endUser, err := roaringSnapshotRestoreProcessCPUTimevalNS(end.Utime)
	if err != nil {
		return 0, err
	}
	endSystem, err := roaringSnapshotRestoreProcessCPUTimevalNS(end.Stime)
	if err != nil {
		return 0, err
	}
	startTotal, err := roaringSnapshotRestoreProcessCPUAdd(startUser, startSystem)
	if err != nil {
		return 0, err
	}
	endTotal, err := roaringSnapshotRestoreProcessCPUAdd(endUser, endSystem)
	if err != nil {
		return 0, err
	}
	if endTotal < startTotal {
		return 0, fmt.Errorf("process CPU counter decreased from %d to %d ns", startTotal, endTotal)
	}
	return endTotal - startTotal, nil
}

func roaringSnapshotRestoreProcessCPUTimevalNS(value syscall.Timeval) (uint64, error) {
	if value.Sec < 0 || value.Usec < 0 || value.Usec >= 1_000_000 {
		return 0, fmt.Errorf("invalid process CPU timeval %d seconds %d microseconds", value.Sec, value.Usec)
	}
	seconds, microseconds := uint64(value.Sec), uint64(value.Usec)*1_000
	maximum := ^uint64(0)
	if seconds > (maximum-microseconds)/1_000_000_000 {
		return 0, fmt.Errorf("process CPU timeval overflows nanoseconds")
	}
	return seconds*1_000_000_000 + microseconds, nil
}

func roaringSnapshotRestoreProcessCPUAdd(left, right uint64) (uint64, error) {
	if left > ^uint64(0)-right {
		return 0, fmt.Errorf("process CPU counter overflows nanoseconds")
	}
	return left + right, nil
}
