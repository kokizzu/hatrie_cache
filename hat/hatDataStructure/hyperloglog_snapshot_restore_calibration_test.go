package hatDataStructure

import (
	"encoding/base64"
	"errors"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

type hllSnapshotRestorePath func(HyperLogLogSnapshot) (HyperLogLog, error)

type hllSnapshotRestoreMeasurement struct {
	nanosecondsPerRestore float64
	bytesPerRestore       float64
	allocsPerRestore      float64
	state                 HyperLogLog
}

func TestHyperLogLogSnapshotRestorePinnedCalibration(t *testing.T) {
	if !hllSnapshotRestoreRequirePinnedCPU(t) {
		return
	}
	precisions := []uint8{10, DefaultHyperLogLogPrecision}
	production := hllSnapshotRestorePath(NewHyperLogLogFromSnapshot)

	for _, precision := range precisions {
		snapshot := hllSnapshotRestoreCalibrationSnapshot(precision)
		if !hllSnapshotRestoreHostGate(t, precision, "A/A preflight") {
			return
		}
		if err := warmHLLSnapshotRestorePath(production, snapshot, 5_000); err != nil {
			t.Fatalf("precision %d production warm-up: %v", precision, err)
		}
		if !hllSnapshotRestoreHostGate(t, precision, "A/A timing") {
			return
		}

		operations := hllSnapshotRestoreOperations(precision)
		baseline, candidate, ratios := hllSnapshotRestorePairs(t, precision, snapshot, operations, "A/A", production, production)
		assertHLLSnapshotRestoreStability(t, precision, "A/A", baseline, candidate, ratios)
	}

	for _, precision := range precisions {
		snapshot := hllSnapshotRestoreCalibrationSnapshot(precision)
		reference := hllSnapshotRestorePath(hyperLogLogSnapshotRestoreReference)
		candidate := hllSnapshotRestorePath(hyperLogLogSnapshotDecodeOnceCandidate)
		if !hllSnapshotRestoreHostGate(t, precision, "candidate preflight") {
			return
		}
		if err := warmHLLSnapshotRestorePath(reference, snapshot, 5_000); err != nil {
			t.Fatalf("precision %d reference warm-up: %v", precision, err)
		}
		if err := warmHLLSnapshotRestorePath(candidate, snapshot, 5_000); err != nil {
			t.Fatalf("precision %d candidate warm-up: %v", precision, err)
		}
		if !hllSnapshotRestoreHostGate(t, precision, "candidate timing") {
			return
		}

		operations := hllSnapshotRestoreOperations(precision)
		baseline, proposed, ratios := hllSnapshotRestorePairs(t, precision, snapshot, operations, "candidate", reference, candidate)
		assertHLLSnapshotRestoreStability(t, precision, "candidate", baseline, proposed, ratios)

		baselineMedian := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(baseline, func(m hllSnapshotRestoreMeasurement) float64 { return m.nanosecondsPerRestore }))
		candidateMedian := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(proposed, func(m hllSnapshotRestoreMeasurement) float64 { return m.nanosecondsPerRestore }))
		baselineBytes := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(baseline, func(m hllSnapshotRestoreMeasurement) float64 { return m.bytesPerRestore }))
		candidateBytes := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(proposed, func(m hllSnapshotRestoreMeasurement) float64 { return m.bytesPerRestore }))
		baselineAllocs := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(baseline, func(m hllSnapshotRestoreMeasurement) float64 { return m.allocsPerRestore }))
		candidateAllocs := hllSnapshotRestoreMedian(hllSnapshotRestoreValues(proposed, func(m hllSnapshotRestoreMeasurement) float64 { return m.allocsPerRestore }))
		t.Logf("HLL_PINNED_CANDIDATE_RESULT precision=%d reference_ns=%.2f candidate_ns=%.2f reference_B=%.2f candidate_B=%.2f reference_allocs=%.4f candidate_allocs=%.4f", precision, baselineMedian, candidateMedian, baselineBytes, candidateBytes, baselineAllocs, candidateAllocs)

		if precision == DefaultHyperLogLogPrecision && candidateMedian > baselineMedian*0.90 {
			t.Fatalf("precision %d candidate median %.2f ns/restore did not beat reference %.2f by 10%%", precision, candidateMedian, baselineMedian)
		}
		if precision == 10 && candidateMedian > baselineMedian*1.05 {
			t.Fatalf("precision %d candidate median %.2f ns/restore regressed over reference %.2f by more than 5%%", precision, candidateMedian, baselineMedian)
		}
		if candidateBytes >= baselineBytes || candidateAllocs >= baselineAllocs {
			t.Fatalf("precision %d candidate resources B/restore %.2f (reference %.2f), allocs/restore %.4f (reference %.4f); both must be lower", precision, candidateBytes, baselineBytes, candidateAllocs, baselineAllocs)
		}
	}
}

func hllSnapshotRestoreRequirePinnedCPU(t *testing.T) bool {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skipf("HLL calibration deferred: read process affinity: %v", err)
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		field, value, ok := strings.Cut(line, ":")
		if !ok || field != "Cpus_allowed_list" {
			continue
		}
		cpus := strings.TrimSpace(value)
		if cpus == "" || strings.ContainsAny(cpus, ",-\n") {
			t.Fatalf("HLL calibration requires a one-CPU process affinity, got %q", cpus)
		}
		if _, err := strconv.Atoi(cpus); err != nil {
			t.Fatalf("HLL calibration could not parse process CPU affinity %q: %v", cpus, err)
		}
		t.Logf("HLL_PINNED_PROCESS cpu=%s", cpus)
		return true
	}
	t.Skip("HLL calibration deferred: /proc/self/status has no Cpus_allowed_list")
	return false
}

func hllSnapshotRestoreCalibrationSnapshot(precision uint8) HyperLogLogSnapshot {
	registers := make([]byte, hyperLogLogRegisterCount(precision))
	maxRank := int(hyperLogLogMaxRank(precision))
	for i := range registers {
		registers[i] = byte(i%maxRank + 1)
	}
	return HyperLogLogSnapshot{
		Precision:    precision,
		Observations: uint64(len(registers)),
		Registers:    base64.StdEncoding.EncodeToString(registers),
	}
}

func hllSnapshotRestoreOperations(precision uint8) int {
	if precision == 10 {
		return 20_000
	}
	return 5_000
}

func warmHLLSnapshotRestorePath(path hllSnapshotRestorePath, snapshot HyperLogLogSnapshot, operations int) error {
	var got HyperLogLog
	for i := 0; i < operations; i++ {
		value, err := path(snapshot)
		if err != nil {
			return err
		}
		got = value
	}
	want, err := hyperLogLogSnapshotRestoreReference(snapshot)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(got, want) {
		return errors.New("warm-up state differs from frozen reference")
	}
	return nil
}

func hllSnapshotRestoreHostGate(t *testing.T, precision uint8, phase string) bool {
	t.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Skipf("HLL calibration deferred: read host load: %v", err)
		return false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Skipf("HLL calibration deferred: malformed /proc/loadavg %q", string(data))
		return false
	}
	load, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		t.Skipf("HLL calibration deferred: parse host load: %v", err)
		return false
	}
	runnableFields := strings.SplitN(fields[3], "/", 2)
	if len(runnableFields) != 2 {
		t.Skipf("HLL calibration deferred: malformed runnable count %q", fields[3])
		return false
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		t.Skipf("HLL calibration deferred: parse runnable count: %v", err)
		return false
	}
	t.Logf("HLL_PINNED_HOST_GATE precision=%d phase=%s load1=%.2f runnable=%d limits=16/16", precision, phase, load, runnable)
	if load > 16 || runnable > 16 {
		t.Skipf("HLL calibration deferred: host gate load1=%.2f runnable=%d exceeds 16/16", load, runnable)
		return false
	}
	return true
}

func hllSnapshotRestorePairs(t *testing.T, precision uint8, snapshot HyperLogLogSnapshot, operations int, phase string, aPath, bPath hllSnapshotRestorePath) ([]hllSnapshotRestoreMeasurement, []hllSnapshotRestoreMeasurement, []float64) {
	t.Helper()
	expected, err := hyperLogLogSnapshotRestoreReference(snapshot)
	if err != nil {
		t.Fatalf("precision %d reference setup: %v", precision, err)
	}
	aSamples := make([]hllSnapshotRestoreMeasurement, 0, 12)
	bSamples := make([]hllSnapshotRestoreMeasurement, 0, 12)
	ratios := make([]float64, 0, 12)
	for pair := 0; pair < 12; pair++ {
		order := "AB"
		firstPath, secondPath := aPath, bPath
		if pair%2 == 1 {
			order = "BA"
			firstPath, secondPath = bPath, aPath
		}
		first, err := measureHLLSnapshotRestore(firstPath, snapshot, operations)
		if err != nil {
			t.Fatalf("precision %d %s pair %02d first restore: %v", precision, phase, pair+1, err)
		}
		second, err := measureHLLSnapshotRestore(secondPath, snapshot, operations)
		if err != nil {
			t.Fatalf("precision %d %s pair %02d second restore: %v", precision, phase, pair+1, err)
		}
		a, b := first, second
		if order == "BA" {
			a, b = second, first
		}
		if !reflect.DeepEqual(a.state, expected) || !reflect.DeepEqual(b.state, expected) {
			t.Fatalf("precision %d %s pair %02d state differs from frozen reference", precision, phase, pair+1)
		}
		ratio := b.nanosecondsPerRestore / a.nanosecondsPerRestore
		aSamples = append(aSamples, a)
		bSamples = append(bSamples, b)
		ratios = append(ratios, ratio)
		t.Logf("HLL_PINNED_PAIR phase=%s precision=%d pair=%02d order=%s A_ns=%.2f B_ns=%.2f B_A=%.5f A_B=%.2f/%.4f B_B=%.2f/%.4f", phase, precision, pair+1, order, a.nanosecondsPerRestore, b.nanosecondsPerRestore, ratio, a.bytesPerRestore, a.allocsPerRestore, b.bytesPerRestore, b.allocsPerRestore)
	}
	return aSamples, bSamples, ratios
}

func measureHLLSnapshotRestore(path hllSnapshotRestorePath, snapshot HyperLogLogSnapshot, operations int) (hllSnapshotRestoreMeasurement, error) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var state HyperLogLog
	started := time.Now()
	for i := 0; i < operations; i++ {
		value, err := path(snapshot)
		if err != nil {
			return hllSnapshotRestoreMeasurement{}, err
		}
		state = value
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	return hllSnapshotRestoreMeasurement{
		nanosecondsPerRestore: float64(elapsed.Nanoseconds()) / float64(operations),
		bytesPerRestore:       float64(after.TotalAlloc-before.TotalAlloc) / float64(operations),
		allocsPerRestore:      float64(after.Mallocs-before.Mallocs) / float64(operations),
		state:                 state,
	}, nil
}

func assertHLLSnapshotRestoreStability(t *testing.T, precision uint8, phase string, a, b []hllSnapshotRestoreMeasurement, ratios []float64) {
	t.Helper()
	aSpread := hllSnapshotRestoreSpread(hllSnapshotRestoreValues(a, func(m hllSnapshotRestoreMeasurement) float64 { return m.nanosecondsPerRestore }))
	bSpread := hllSnapshotRestoreSpread(hllSnapshotRestoreValues(b, func(m hllSnapshotRestoreMeasurement) float64 { return m.nanosecondsPerRestore }))
	ratioSpread := hllSnapshotRestoreSpread(ratios)
	t.Logf("HLL_PINNED_RESULT phase=%s precision=%d A_spread=%.2f%% B_spread=%.2f%% ratio_spread=%.2f%%", phase, precision, aSpread*100, bSpread*100, ratioSpread*100)
	if aSpread > 0.05 || bSpread > 0.05 || ratioSpread > 0.05 {
		t.Fatalf("precision %d %s stability failed: A %.2f%% B %.2f%% ratio %.2f%%; max 5%%", precision, phase, aSpread*100, bSpread*100, ratioSpread*100)
	}
}

func hllSnapshotRestoreValues(samples []hllSnapshotRestoreMeasurement, value func(hllSnapshotRestoreMeasurement) float64) []float64 {
	values := make([]float64, len(samples))
	for i, sample := range samples {
		values[i] = value(sample)
	}
	return values
}

func hllSnapshotRestoreSpread(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	copyOfValues := append([]float64(nil), values...)
	sort.Float64s(copyOfValues)
	if copyOfValues[0] <= 0 {
		return 1
	}
	return copyOfValues[len(copyOfValues)-1]/copyOfValues[0] - 1
}

func hllSnapshotRestoreMedian(values []float64) float64 {
	copyOfValues := append([]float64(nil), values...)
	sort.Float64s(copyOfValues)
	if len(copyOfValues)%2 == 0 {
		middle := len(copyOfValues) / 2
		return (copyOfValues[middle-1] + copyOfValues[middle]) / 2
	}
	return copyOfValues[len(copyOfValues)/2]
}
