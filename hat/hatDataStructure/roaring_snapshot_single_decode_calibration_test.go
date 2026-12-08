package hatDataStructure

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	roaringSnapshotRestoreCalibrationBatchBytes    = 16 << 20
	roaringSnapshotRestoreCalibrationMaxBatchBytes = 32 << 20
	roaringSnapshotRestoreCalibrationPairCount     = 12
)

type roaringSnapshotRestoreCalibrationWorkload struct {
	name                    string
	snapshot                RoaringBitmapSnapshot
	decodedBytesPerSnapshot int
	restoresPerBatch        int
}

type roaringSnapshotRestoreCalibrationSample struct {
	result       testing.BenchmarkResult
	nsPerRestore float64
}

func TestRoaringSnapshotRestoreCalibrationWorkloadShapes(t *testing.T) {
	workloads := roaringSnapshotRestoreCalibrationWorkloads(t)
	want := []struct {
		name             string
		containers       int
		arrayContainers  int
		bitmapContainers int
		cardinality      uint64
	}{
		{name: "sparse-array", containers: 128, arrayContainers: 128, cardinality: 128 * 128},
		{name: "dense-bitmap", containers: 64, bitmapContainers: 64, cardinality: 64 * 4097},
		{name: "mixed", containers: 64, arrayContainers: 32, bitmapContainers: 32, cardinality: 32*128 + 32*4097},
	}
	if len(workloads) != len(want) {
		t.Fatalf("workload count = %d, want %d", len(workloads), len(want))
	}
	for idx, workload := range workloads {
		shape := want[idx]
		if workload.name != shape.name || len(workload.snapshot.Containers) != shape.containers || workload.snapshot.Cardinality != shape.cardinality {
			t.Fatalf("workload %d = %q containers=%d cardinality=%d, want %q containers=%d cardinality=%d",
				idx, workload.name, len(workload.snapshot.Containers), workload.snapshot.Cardinality,
				shape.name, shape.containers, shape.cardinality)
		}
		arrays, bitmaps := 0, 0
		for _, container := range workload.snapshot.Containers {
			switch container.Kind {
			case roaringBitmapContainerKindArray:
				arrays++
			case roaringBitmapContainerKindBits:
				bitmaps++
			default:
				t.Fatalf("workload %s has unsupported container kind %q", workload.name, container.Kind)
			}
		}
		if arrays != shape.arrayContainers || bitmaps != shape.bitmapContainers {
			t.Fatalf("workload %s has array/bitmap containers %d/%d, want %d/%d",
				workload.name, arrays, bitmaps, shape.arrayContainers, shape.bitmapContainers)
		}
		batchBytes := workload.decodedBytesPerSnapshot * workload.restoresPerBatch
		if batchBytes < roaringSnapshotRestoreCalibrationBatchBytes || batchBytes > roaringSnapshotRestoreCalibrationMaxBatchBytes {
			t.Fatalf("workload %s decodes %d bytes per batch, outside [%d,%d]",
				workload.name, batchBytes, roaringSnapshotRestoreCalibrationBatchBytes, roaringSnapshotRestoreCalibrationMaxBatchBytes)
		}
		current, currentErr := NewRoaringBitmapFromSnapshot(workload.snapshot)
		frozen, frozenErr := roaringBitmapFromSnapshotFrozenCurrent(workload.snapshot)
		candidate, candidateErr := roaringBitmapFromSnapshotSingleDecode(workload.snapshot)
		if currentErr != nil || frozenErr != nil || candidateErr != nil {
			t.Fatalf("workload %s restore errors current=%v frozen=%v candidate=%v", workload.name, currentErr, frozenErr, candidateErr)
		}
		requireRoaringBitmapRestoreEqual(t, frozen, current)
		requireRoaringBitmapRestoreEqual(t, candidate, current)
		t.Logf("ROARING_RESTORE_WORKLOAD name=%s containers=%d arrays=%d bitmaps=%d cardinality=%d decoded_bytes=%d restores_per_batch=%d batch_bytes=%d parity=exact",
			workload.name, shape.containers, arrays, bitmaps, shape.cardinality,
			workload.decodedBytesPerSnapshot, workload.restoresPerBatch, batchBytes)
	}
}

func TestRoaringBitmapSnapshotRestoreCalibration(t *testing.T) {
	if os.Getenv("HATRIE_ROARING_SNAPSHOT_AA") != "1" {
		t.Skip("set HATRIE_ROARING_SNAPSHOT_AA=1 to run the preregistered restore calibration")
	}
	if !roaringSnapshotRestoreCalibrationRequirePinnedHost(t) {
		return
	}

	workloads := roaringSnapshotRestoreCalibrationWorkloads(t)
	for _, workload := range workloads {
		current := func(snapshot RoaringBitmapSnapshot) (RoaringBitmap, error) {
			return NewRoaringBitmapFromSnapshot(snapshot)
		}
		frozen := roaringBitmapFromSnapshotFrozenCurrent
		currentSamples, frozenSamples, _, eligible := roaringSnapshotRestoreCalibrationPairs(
			t, workload, "A/A", current, frozen,
		)
		if !eligible {
			return
		}
		roaringSnapshotRestoreCalibrationAssertResourcesEqual(t, workload, "A/A", currentSamples, frozenSamples)
	}

	for _, workload := range workloads {
		current := roaringBitmapFromSnapshotFrozenCurrent
		candidate := roaringBitmapFromSnapshotSingleDecode
		currentSamples, candidateSamples, _, eligible := roaringSnapshotRestoreCalibrationPairs(
			t, workload, "candidate", current, candidate,
		)
		if !eligible {
			return
		}
		roaringSnapshotRestoreCalibrationAssertCandidateGates(t, workload, currentSamples, candidateSamples)
	}
}

func roaringSnapshotRestoreCalibrationWorkloads(t *testing.T) []roaringSnapshotRestoreCalibrationWorkload {
	t.Helper()
	arraySnapshot := func(key uint16, count int) RoaringBitmapContainerSnapshot {
		raw := make([]byte, count*2)
		for idx := 0; idx < count; idx++ {
			binary.LittleEndian.PutUint16(raw[idx*2:idx*2+2], uint16(idx*2+1))
		}
		return RoaringBitmapContainerSnapshot{
			Key: key, Kind: roaringBitmapContainerKindArray, Cardinality: uint32(count),
			Values: base64.StdEncoding.EncodeToString(raw),
		}
	}
	bitmapSnapshot := func(key uint16, count int) RoaringBitmapContainerSnapshot {
		raw := make([]byte, roaringBitmapBitmapWords*8)
		for value := 0; value < count; value++ {
			raw[value/8] |= byte(1 << uint(value%8))
		}
		return RoaringBitmapContainerSnapshot{
			Key: key, Kind: roaringBitmapContainerKindBits, Cardinality: uint32(count),
			Bits: base64.StdEncoding.EncodeToString(raw),
		}
	}
	makeSnapshot := func(containers []RoaringBitmapContainerSnapshot) RoaringBitmapSnapshot {
		var cardinality uint64
		for _, container := range containers {
			cardinality += uint64(container.Cardinality)
		}
		return RoaringBitmapSnapshot{Cardinality: cardinality, Containers: containers}
	}
	workloads := []roaringSnapshotRestoreCalibrationWorkload{
		{
			name: "sparse-array",
			snapshot: makeSnapshot(func() []RoaringBitmapContainerSnapshot {
				containers := make([]RoaringBitmapContainerSnapshot, 128)
				for idx := range containers {
					containers[idx] = arraySnapshot(uint16(idx), 128)
				}
				return containers
			}()),
		},
		{
			name: "dense-bitmap",
			snapshot: makeSnapshot(func() []RoaringBitmapContainerSnapshot {
				containers := make([]RoaringBitmapContainerSnapshot, 64)
				for idx := range containers {
					containers[idx] = bitmapSnapshot(uint16(idx), 4097)
				}
				return containers
			}()),
		},
		{
			name: "mixed",
			snapshot: makeSnapshot(func() []RoaringBitmapContainerSnapshot {
				containers := make([]RoaringBitmapContainerSnapshot, 64)
				for idx := range containers {
					if idx%2 == 0 {
						containers[idx] = arraySnapshot(uint16(idx), 128)
					} else {
						containers[idx] = bitmapSnapshot(uint16(idx), 4097)
					}
				}
				return containers
			}()),
		},
	}
	for idx := range workloads {
		workload := &workloads[idx]
		if err := ValidateRoaringBitmapSnapshot(workload.snapshot); err != nil {
			t.Fatalf("validate calibration workload %s: %v", workload.name, err)
		}
		for _, container := range workload.snapshot.Containers {
			encoded := container.Values
			if container.Kind == roaringBitmapContainerKindBits {
				encoded = container.Bits
			}
			decodedBytes, ok := roaringBase64DecodedSize(encoded)
			if !ok {
				t.Fatalf("calibration workload %s has malformed base64", workload.name)
			}
			workload.decodedBytesPerSnapshot += decodedBytes
		}
		if workload.decodedBytesPerSnapshot == 0 {
			t.Fatalf("calibration workload %s has no decoded payload", workload.name)
		}
		workload.restoresPerBatch = (roaringSnapshotRestoreCalibrationBatchBytes + workload.decodedBytesPerSnapshot - 1) / workload.decodedBytesPerSnapshot
		batchBytes := workload.decodedBytesPerSnapshot * workload.restoresPerBatch
		if batchBytes < roaringSnapshotRestoreCalibrationBatchBytes || batchBytes > roaringSnapshotRestoreCalibrationMaxBatchBytes {
			t.Fatalf("calibration workload %s batch bytes %d outside preregistered range", workload.name, batchBytes)
		}
	}
	return workloads
}

func roaringSnapshotRestoreCalibrationPairs(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	current, comparison func(RoaringBitmapSnapshot) (RoaringBitmap, error),
) ([]roaringSnapshotRestoreCalibrationSample, []roaringSnapshotRestoreCalibrationSample, []float64, bool) {
	t.Helper()
	currentSamples := make([]roaringSnapshotRestoreCalibrationSample, 0, roaringSnapshotRestoreCalibrationPairCount)
	comparisonSamples := make([]roaringSnapshotRestoreCalibrationSample, 0, roaringSnapshotRestoreCalibrationPairCount)
	ratios := make([]float64, 0, roaringSnapshotRestoreCalibrationPairCount)
	for pair := 0; pair < roaringSnapshotRestoreCalibrationPairCount; pair++ {
		if !roaringSnapshotRestoreCalibrationHostGate(t, workload, phase, pair+1) {
			return nil, nil, nil, false
		}
		currentBitmap, currentErr := current(workload.snapshot)
		comparisonBitmap, comparisonErr := comparison(workload.snapshot)
		if currentErr != nil || comparisonErr != nil {
			t.Fatalf("%s %s parity restore errors current=%v comparison=%v", workload.name, phase, currentErr, comparisonErr)
		}
		requireRoaringBitmapRestoreEqual(t, comparisonBitmap, currentBitmap)

		first, second := current, comparison
		firstName, secondName := "current", "comparison"
		if pair%2 == 1 {
			first, second = comparison, current
			firstName, secondName = secondName, firstName
		}
		firstSample := roaringSnapshotRestoreCalibrationMeasure(first, workload)
		secondSample := roaringSnapshotRestoreCalibrationMeasure(second, workload)
		if firstName == "current" {
			currentSamples = append(currentSamples, firstSample)
			comparisonSamples = append(comparisonSamples, secondSample)
		} else {
			comparisonSamples = append(comparisonSamples, firstSample)
			currentSamples = append(currentSamples, secondSample)
		}
		currentSample := currentSamples[len(currentSamples)-1]
		comparisonSample := comparisonSamples[len(comparisonSamples)-1]
		ratio := currentSample.nsPerRestore / comparisonSample.nsPerRestore
		ratios = append(ratios, ratio)
		t.Logf("ROARING_RESTORE_SAMPLE phase=%s workload=%s pair=%02d order=%s/%s current_ns_per_restore=%.2f comparison_ns_per_restore=%.2f ratio=%.6f current_bytes_per_batch=%d comparison_bytes_per_batch=%d current_allocs_per_batch=%d comparison_allocs_per_batch=%d",
			phase, workload.name, pair+1, firstName, secondName,
			currentSample.nsPerRestore, comparisonSample.nsPerRestore, ratio,
			currentSample.result.AllocedBytesPerOp(), comparisonSample.result.AllocedBytesPerOp(),
			currentSample.result.AllocsPerOp(), comparisonSample.result.AllocsPerOp())
	}
	roaringSnapshotRestoreCalibrationAssertStable(t, workload, phase, currentSamples, comparisonSamples, ratios)
	return currentSamples, comparisonSamples, ratios, true
}

func roaringSnapshotRestoreCalibrationMeasure(
	restore func(RoaringBitmapSnapshot) (RoaringBitmap, error),
	workload roaringSnapshotRestoreCalibrationWorkload,
) roaringSnapshotRestoreCalibrationSample {
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		var restoredCardinality uint64
		for iteration := 0; iteration < b.N; iteration++ {
			for restoreIdx := 0; restoreIdx < workload.restoresPerBatch; restoreIdx++ {
				bitmap, err := restore(workload.snapshot)
				if err != nil {
					b.Fatal(err)
				}
				restoredCardinality += bitmap.count
			}
		}
		b.StopTimer()
		runtime.KeepAlive(restoredCardinality)
	})
	return roaringSnapshotRestoreCalibrationSample{
		result:       result,
		nsPerRestore: float64(result.NsPerOp()) / float64(workload.restoresPerBatch),
	}
}

func roaringSnapshotRestoreCalibrationRequirePinnedHost(t *testing.T) bool {
	t.Helper()
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("Roaring restore calibration requires GOMAXPROCS=1, got %d", runtime.GOMAXPROCS(0))
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Skipf("Roaring restore calibration deferred: read process affinity: %v", err)
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		field, value, ok := strings.Cut(line, ":")
		if !ok || field != "Cpus_allowed_list" {
			continue
		}
		cpus := strings.TrimSpace(value)
		if cpus == "" || strings.ContainsAny(cpus, ",-\n") {
			t.Fatalf("Roaring restore calibration requires one-CPU affinity, got %q", cpus)
		}
		if _, err := strconv.Atoi(cpus); err != nil {
			t.Fatalf("Roaring restore calibration cannot parse one-CPU affinity %q: %v", cpus, err)
		}
		limit, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
		if err != nil || limit < 1 {
			t.Fatalf("Roaring restore calibration has invalid pre-pin CPU limit %q", os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
		}
		t.Logf("ROARING_RESTORE_PINNED_HOST cpu=%s pre_pin_allowed_cpus=%d", cpus, limit)
		return true
	}
	t.Skip("Roaring restore calibration deferred: /proc/self/status has no Cpus_allowed_list")
	return false
}

func roaringSnapshotRestoreCalibrationHostGate(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	pair int,
) bool {
	t.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Skipf("Roaring restore calibration deferred: read host load: %v", err)
		return false
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		t.Skipf("Roaring restore calibration deferred: malformed /proc/loadavg %q", string(data))
		return false
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(load1) || math.IsInf(load1, 0) {
		t.Skipf("Roaring restore calibration deferred: invalid load1 %q", fields[0])
		return false
	}
	runnableFields := strings.SplitN(fields[3], "/", 2)
	if len(runnableFields) != 2 {
		t.Skipf("Roaring restore calibration deferred: malformed runnable count %q", fields[3])
		return false
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		t.Skipf("Roaring restore calibration deferred: invalid runnable count %q", runnableFields[0])
		return false
	}
	allowedCPUs, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil || allowedCPUs < 1 {
		t.Fatalf("Roaring restore calibration has invalid pre-pin CPU limit %q", os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	}
	limit := allowedCPUs
	if limit > 16 {
		limit = 16
	}
	t.Logf("ROARING_RESTORE_HOST_GATE phase=%s workload=%s pair=%02d load1=%.2f runnable=%d limit=%d pre_pin_allowed_cpus=%d",
		phase, workload.name, pair, load1, runnable, limit, allowedCPUs)
	if load1 > float64(limit) || runnable > limit {
		t.Skipf("Roaring restore calibration deferred: host load gate load1=%.2f runnable=%d exceeds %d/%d",
			load1, runnable, limit, limit)
		return false
	}
	return true
}

func roaringSnapshotRestoreCalibrationAssertStable(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	current, comparison []roaringSnapshotRestoreCalibrationSample,
	ratios []float64,
) {
	t.Helper()
	currentSpread := roaringSnapshotRestoreCalibrationSpread(roaringSnapshotRestoreCalibrationTimes(current))
	comparisonSpread := roaringSnapshotRestoreCalibrationSpread(roaringSnapshotRestoreCalibrationTimes(comparison))
	ratioSpread := roaringSnapshotRestoreCalibrationSpread(ratios)
	t.Logf("ROARING_RESTORE_STABILITY phase=%s workload=%s current_spread=%.2f%% comparison_spread=%.2f%% paired_ratio_spread=%.2f%% max=5.00%%",
		phase, workload.name, currentSpread*100, comparisonSpread*100, ratioSpread*100)
	if len(current) != roaringSnapshotRestoreCalibrationPairCount || len(comparison) != roaringSnapshotRestoreCalibrationPairCount || len(ratios) != roaringSnapshotRestoreCalibrationPairCount {
		t.Fatalf("%s %s collected samples current=%d comparison=%d ratios=%d, want %d each",
			workload.name, phase, len(current), len(comparison), len(ratios), roaringSnapshotRestoreCalibrationPairCount)
	}
	if currentSpread > 0.05 || comparisonSpread > 0.05 || ratioSpread > 0.05 {
		t.Fatalf("%s %s stability failed: current %.2f%% comparison %.2f%% paired ratio %.2f%%; max 5%%",
			workload.name, phase, currentSpread*100, comparisonSpread*100, ratioSpread*100)
	}
}

func roaringSnapshotRestoreCalibrationAssertResourcesEqual(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	phase string,
	current, comparison []roaringSnapshotRestoreCalibrationSample,
) {
	t.Helper()
	firstBytes := current[0].result.AllocedBytesPerOp()
	firstAllocs := current[0].result.AllocsPerOp()
	for pair := range current {
		currentResult, comparisonResult := current[pair].result, comparison[pair].result
		if currentResult.AllocedBytesPerOp() != comparisonResult.AllocedBytesPerOp() || currentResult.AllocsPerOp() != comparisonResult.AllocsPerOp() {
			t.Fatalf("%s %s A/A resource counts differ at pair %d: bytes/op=%d/%d allocs/op=%d/%d",
				workload.name, phase, pair+1, currentResult.AllocedBytesPerOp(), comparisonResult.AllocedBytesPerOp(),
				currentResult.AllocsPerOp(), comparisonResult.AllocsPerOp())
		}
		if currentResult.AllocedBytesPerOp() != firstBytes || currentResult.AllocsPerOp() != firstAllocs {
			t.Fatalf("%s %s resource counts vary at pair %d: bytes/op=%d want=%d allocs/op=%d want=%d",
				workload.name, phase, pair+1, currentResult.AllocedBytesPerOp(), firstBytes,
				currentResult.AllocsPerOp(), firstAllocs)
		}
	}
	t.Logf("ROARING_RESTORE_AA_RESOURCES workload=%s bytes_per_batch=%d allocs_per_batch=%d",
		workload.name, firstBytes, firstAllocs)
}

func roaringSnapshotRestoreCalibrationAssertCandidateGates(
	t *testing.T,
	workload roaringSnapshotRestoreCalibrationWorkload,
	current, candidate []roaringSnapshotRestoreCalibrationSample,
) {
	t.Helper()
	currentTimes := roaringSnapshotRestoreCalibrationTimes(current)
	candidateTimes := roaringSnapshotRestoreCalibrationTimes(candidate)
	currentMedian := roaringSnapshotRestoreCalibrationMedian(currentTimes)
	candidateMedian := roaringSnapshotRestoreCalibrationMedian(candidateTimes)
	latencyRatio := candidateMedian / currentMedian
	currentBytes := current[0].result.AllocedBytesPerOp()
	candidateBytes := candidate[0].result.AllocedBytesPerOp()
	currentAllocs := current[0].result.AllocsPerOp()
	candidateAllocs := candidate[0].result.AllocsPerOp()
	expectedAllocReduction := int64(workload.restoresPerBatch * len(workload.snapshot.Containers))
	t.Logf("ROARING_RESTORE_CANDIDATE_RESULT workload=%s current_median_ns=%.2f candidate_median_ns=%.2f candidate_over_current=%.6f current_bytes_per_batch=%d candidate_bytes_per_batch=%d current_allocs_per_batch=%d candidate_allocs_per_batch=%d expected_allocation_reduction=%d",
		workload.name, currentMedian, candidateMedian, latencyRatio, currentBytes, candidateBytes,
		currentAllocs, candidateAllocs, expectedAllocReduction)
	for pair := range current {
		currentResult, candidateResult := current[pair].result, candidate[pair].result
		if currentResult.AllocedBytesPerOp() != currentBytes || candidateResult.AllocedBytesPerOp() != candidateBytes ||
			currentResult.AllocsPerOp() != currentAllocs || candidateResult.AllocsPerOp() != candidateAllocs {
			t.Fatalf("%s candidate resource counts vary at pair %d: bytes/op=%d/%d allocs/op=%d/%d",
				workload.name, pair+1, currentResult.AllocedBytesPerOp(), candidateResult.AllocedBytesPerOp(),
				currentResult.AllocsPerOp(), candidateResult.AllocsPerOp())
		}
	}
	if workload.name == "sparse-array" {
		if latencyRatio > 1.03 {
			t.Fatalf("sparse candidate latency ratio %.6f exceeds 1.03", latencyRatio)
		}
	} else {
		if latencyRatio > 0.85 {
			t.Fatalf("%s candidate latency ratio %.6f exceeds 0.85", workload.name, latencyRatio)
		}
		if candidateBytes*4 > currentBytes*3 {
			t.Fatalf("%s candidate bytes/op reduction is below 25%%: current=%d candidate=%d", workload.name, currentBytes, candidateBytes)
		}
	}
	if currentAllocs-candidateAllocs != expectedAllocReduction {
		t.Fatalf("%s candidate allocation reduction = %d, want one fewer decode allocation per container per restore (%d)",
			workload.name, currentAllocs-candidateAllocs, expectedAllocReduction)
	}
}

func roaringSnapshotRestoreCalibrationTimes(samples []roaringSnapshotRestoreCalibrationSample) []float64 {
	values := make([]float64, len(samples))
	for idx, sample := range samples {
		values[idx] = sample.nsPerRestore
	}
	return values
}

func roaringSnapshotRestoreCalibrationSpread(values []float64) float64 {
	if len(values) < 2 {
		return 0
	}
	min, max := values[0], values[0]
	for _, value := range values[1:] {
		if value < min {
			min = value
		}
		if value > max {
			max = value
		}
	}
	if min <= 0 {
		return math.Inf(1)
	}
	return max/min - 1
}

func roaringSnapshotRestoreCalibrationMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered)%2 == 1 {
		return ordered[len(ordered)/2]
	}
	return (ordered[len(ordered)/2-1] + ordered[len(ordered)/2]) / 2
}

// This frozen copy preserves the current validate-then-materialize restore
// path as the A/A and candidate baseline, even if production restore changes.
func roaringBitmapFromSnapshotFrozenCurrent(snapshot RoaringBitmapSnapshot) (RoaringBitmap, error) {
	if err := roaringBitmapValidateSnapshotFrozenCurrent(snapshot); err != nil {
		return RoaringBitmap{}, err
	}
	out := RoaringBitmap{containers: make([]roaringBitmapContainer, 0, len(snapshot.Containers)), count: snapshot.Cardinality}
	for _, rawContainer := range snapshot.Containers {
		container, err := roaringBitmapContainerFromSnapshotFrozenCurrent(rawContainer)
		if err != nil {
			return RoaringBitmap{}, err
		}
		out.containers = append(out.containers, container)
	}
	return out, nil
}

func roaringBitmapValidateSnapshotFrozenCurrent(snapshot RoaringBitmapSnapshot) error {
	if len(snapshot.Containers) > roaringBitmapMaxContainerCount {
		return errors.New("hatriecache: roaring bitmap has too many containers")
	}
	var total uint64
	var previous uint16
	for idx, container := range snapshot.Containers {
		if idx > 0 && container.Key <= previous {
			return errors.New("hatriecache: roaring bitmap containers must be sorted")
		}
		previous = container.Key
		cardinality, err := roaringBitmapValidateContainerSnapshotFrozenCurrent(container)
		if err != nil {
			return err
		}
		total += uint64(cardinality)
	}
	if total != snapshot.Cardinality {
		return errors.New("hatriecache: roaring bitmap cardinality does not match containers")
	}
	return nil
}

func roaringBitmapValidateContainerSnapshotFrozenCurrent(snapshot RoaringBitmapContainerSnapshot) (uint32, error) {
	switch snapshot.Kind {
	case roaringBitmapContainerKindArray:
		size, ok := roaringBase64DecodedSizeFrozenCurrent(snapshot.Values)
		if !ok {
			return 0, errors.New("hatriecache: invalid base64 encoding")
		}
		if size%2 != 0 {
			return 0, errors.New("hatriecache: invalid roaring bitmap array payload")
		}
		if size/2 > roaringBitmapArrayMaxSize {
			return 0, errors.New("hatriecache: roaring bitmap array container is too large")
		}
		if uint32(size/2) != snapshot.Cardinality {
			return 0, errors.New("hatriecache: roaring bitmap array cardinality mismatch")
		}
		raw, err := base64.StdEncoding.DecodeString(snapshot.Values)
		if err != nil {
			return 0, err
		}
		var previous uint16
		for idx := 0; idx < len(raw)/2; idx++ {
			value := binary.LittleEndian.Uint16(raw[idx*2 : idx*2+2])
			if idx > 0 && value <= previous {
				return 0, errors.New("hatriecache: roaring bitmap array values must be sorted")
			}
			previous = value
		}
		return snapshot.Cardinality, nil
	case roaringBitmapContainerKindBits:
		size, ok := roaringBase64DecodedSizeFrozenCurrent(snapshot.Bits)
		if !ok || size != roaringBitmapBitmapWords*8 {
			return 0, errors.New("hatriecache: invalid roaring bitmap bitset payload")
		}
		raw, err := base64.StdEncoding.DecodeString(snapshot.Bits)
		if err != nil {
			return 0, err
		}
		var cardinality uint32
		for idx := 0; idx < roaringBitmapBitmapWords; idx++ {
			cardinality += uint32(bits.OnesCount64(binary.LittleEndian.Uint64(raw[idx*8 : idx*8+8])))
		}
		if cardinality != snapshot.Cardinality {
			return 0, errors.New("hatriecache: roaring bitmap bitset cardinality mismatch")
		}
		return cardinality, nil
	default:
		return 0, errors.New("hatriecache: unsupported roaring bitmap container kind")
	}
}

func roaringBitmapContainerFromSnapshotFrozenCurrent(snapshot RoaringBitmapContainerSnapshot) (roaringBitmapContainer, error) {
	container := roaringBitmapContainer{key: snapshot.Key, cardinality: snapshot.Cardinality}
	switch snapshot.Kind {
	case roaringBitmapContainerKindArray:
		raw, err := base64.StdEncoding.DecodeString(snapshot.Values)
		if err != nil {
			return roaringBitmapContainer{}, err
		}
		container.values = make([]uint16, len(raw)/2)
		for idx := range container.values {
			container.values[idx] = binary.LittleEndian.Uint16(raw[idx*2 : idx*2+2])
		}
	case roaringBitmapContainerKindBits:
		raw, err := base64.StdEncoding.DecodeString(snapshot.Bits)
		if err != nil {
			return roaringBitmapContainer{}, err
		}
		container.bits = new([roaringBitmapBitmapWords]uint64)
		for idx := range container.bits {
			container.bits[idx] = binary.LittleEndian.Uint64(raw[idx*8 : idx*8+8])
		}
	}
	return container, nil
}

func roaringBase64DecodedSizeFrozenCurrent(encoded string) (int, bool) {
	if len(encoded)%4 != 0 {
		return 0, false
	}
	padding := 0
	if len(encoded) >= 2 && encoded[len(encoded)-2:] == "==" {
		padding = 2
	} else if len(encoded) >= 1 && encoded[len(encoded)-1:] == "=" {
		padding = 1
	}
	return len(encoded)/4*3 - padding, true
}
