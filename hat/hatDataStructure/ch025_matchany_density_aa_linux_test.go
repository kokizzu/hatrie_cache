//go:build linux

package hatDataStructure

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	ch025MatchAnyDensityAABlockCount  = 12
	ch025MatchAnyDensityAAWindowNS    = uint64(250_000_000)
	ch025MatchAnyDensityAAMaxSpread   = 5.0
	ch025MatchAnyDensityAAPhaseEnv    = "HATRIE_CH025_MATCHANY_DENSITY_AA_PHASE"
	ch025MatchAnyDensityAAHostCPUsEnv = "HATRIE_CH025_MATCHANY_DENSITY_AA_HOST_CPUS"
)

type ch025MatchAnyDensityAAHostSample struct {
	loadText string
	runnable int
	cpus     int
}

type ch025MatchAnyDensityAAResources struct {
	nsPerOp  int64
	bytesOp  uint64
	allocsOp uint64
}

type ch025MatchAnyDensityAAArm struct {
	workload string
	block    int
	position int
	side     string
	cpuNSOp  float64
	wallNSOp float64
	bytesOp  uint64
	allocsOp uint64
}

var ch025MatchAnyDensityAASink int

func TestCH025MatchAnyDensityAACalibration(t *testing.T) {
	if phase := os.Getenv(ch025MatchAnyDensityAAPhaseEnv); phase != "control" {
		if phase != "" {
			t.Fatalf("unsupported CH-025 density A/A phase %q", phase)
		}
		t.Skip("A/A calibration is opt-in through the fresh host-gated Make target")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)

	if !ch025MatchAnyDensityAARequireHostGate(t, "setup", 0) {
		t.Log("CH025_MATCHANY_DENSITY_AA_CONTROL=DEFER")
		return
	}
	index := buildCH025MatchAnyDensityCandidateIndex(140_000)
	workloads := []struct {
		name  string
		query string
	}{
		{name: "four-rare", query: "rarea rareb rarec rared"},
		{name: "common-plus-rare", query: "common rarea"},
	}
	results := make([]ch025MatchAnyDensityAAArm, 0, len(workloads)*ch025MatchAnyDensityAABlockCount*4)

	for _, workload := range workloads {
		if !ch025MatchAnyDensityAARequireHostGate(t, workload.name+"-resources", 0) {
			t.Log("CH025_MATCHANY_DENSITY_AA_CONTROL=DEFER")
			return
		}
		expected := index.MatchAnyInto(nil, workload.query)
		frozenExpected := ch025MatchAnyFrozenInto(index, nil, workload.query)
		if !reflect.DeepEqual(expected, frozenExpected) {
			t.Fatalf("%s setup parity failed: live=%d frozen=%d", workload.name, len(expected), len(frozenExpected))
		}

		liveCall := func() []uint32 { return index.MatchAnyInto(nil, workload.query) }
		frozenCall := func() []uint32 { return ch025MatchAnyFrozenInto(index, nil, workload.query) }
		liveResources := ch025MatchAnyDensityAAProbeResources(t, liveCall, expected)
		frozenResources := ch025MatchAnyDensityAAProbeResources(t, frozenCall, expected)
		if liveResources.bytesOp != frozenResources.bytesOp || liveResources.allocsOp != frozenResources.allocsOp {
			t.Fatalf(
				"%s unchanged-source resource mismatch: live=%d B/%d allocs frozen=%d B/%d allocs",
				workload.name,
				liveResources.bytesOp, liveResources.allocsOp,
				frozenResources.bytesOp, frozenResources.allocsOp,
			)
		}
		nsPerOp := liveResources.nsPerOp
		if frozenResources.nsPerOp > nsPerOp {
			nsPerOp = frozenResources.nsPerOp
		}
		batch := ch025MatchAnyDensityAABatchSize(nsPerOp)

		for block := 1; block <= ch025MatchAnyDensityAABlockCount; block++ {
			if !ch025MatchAnyDensityAARequireHostGate(t, workload.name, block) {
				t.Log("CH025_MATCHANY_DENSITY_AA_CONTROL=DEFER")
				return
			}
			sides := ch025MatchAnyDensityAABlockSides(block)
			for position, side := range sides {
				invoke := liveCall
				resources := liveResources
				if side == "frozen" {
					invoke = frozenCall
					resources = frozenResources
				}
				arm := ch025MatchAnyDensityAAMeasureArm(
					t, workload.name, block, position, side,
					invoke, expected, resources, batch,
				)
				results = append(results, arm)
				t.Logf(
					"CH025_MATCHANY_DENSITY_AA_SAMPLE workload=%s block=%02d position=%d side=%s cpu_ns/op=%.0f wall_ns/op=%.0f B/op=%d allocs/op=%d",
					arm.workload, arm.block, arm.position, arm.side,
					arm.cpuNSOp, arm.wallNSOp, arm.bytesOp, arm.allocsOp,
				)
			}
		}
	}

	if failures := ch025MatchAnyDensityAAControlFailures(results, []string{"four-rare", "common-plus-rare"}); len(failures) != 0 {
		t.Fatalf("CH-025 density A/A control rejected: %s", strings.Join(failures, "; "))
	}
	for _, workload := range []string{"four-rare", "common-plus-rare"} {
		live, frozen, ratios := ch025MatchAnyDensityAABlockRatios(results, workload)
		t.Logf(
			"CH025_MATCHANY_DENSITY_AA_SUMMARY workload=%s live_spread=%.2f%% frozen_spread=%.2f%% paired_spread=%.2f%% median_live_frozen_ratio=%.4f",
			workload,
			ch025MatchAnyDensityAASpread(live),
			ch025MatchAnyDensityAASpread(frozen),
			ch025MatchAnyDensityAASpread(ratios),
			ch025MatchAnyDensityAAMedian(ratios),
		)
	}
	t.Log("CH025_MATCHANY_DENSITY_AA_CONTROL=PASS")
}

func TestCH025MatchAnyDensityAAThreadCPUAccounting(t *testing.T) {
	start := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 1, Usec: 200_000},
		Stime: syscall.Timeval{Usec: 100_000},
	}
	end := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 2, Usec: 50_000},
		Stime: syscall.Timeval{Usec: 250_000},
	}
	got, err := ch025MatchAnyDensityAAElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1_000_000_000 {
		t.Fatalf("thread CPU delta = %d ns, want 1000000000 ns", got)
	}
	if _, err := ch025MatchAnyDensityAAElapsedNS(end, start); err == nil {
		t.Fatal("decreasing thread CPU counters were accepted")
	}
	if _, err := ch025MatchAnyDensityAATimevalNS(syscall.Timeval{Usec: 1_000_000}); err == nil {
		t.Fatal("invalid microsecond field was accepted")
	}
}

func TestCH025MatchAnyDensityAAThreadCPUReadsPinnedThread(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	start, err := ch025MatchAnyDensityAAReadThreadCPU()
	if err != nil {
		t.Fatal(err)
	}
	var work uint64
	for value := uint64(0); value < 5_000_000; value++ {
		work = work*1_664_525 + value + 1
	}
	runtime.KeepAlive(work)
	end, err := ch025MatchAnyDensityAAReadThreadCPU()
	if err != nil {
		t.Fatal(err)
	}
	elapsed, err := ch025MatchAnyDensityAAElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed == 0 {
		t.Fatal("RUSAGE_THREAD did not observe pinned-thread CPU work")
	}
}

func TestCH025MatchAnyDensityAAScheduleAndHostGate(t *testing.T) {
	if ch025MatchAnyDensityAABlockCount != 12 || ch025MatchAnyDensityAAWindowNS != 250_000_000 {
		t.Fatalf("registered schedule changed: blocks=%d window_ns=%d", ch025MatchAnyDensityAABlockCount, ch025MatchAnyDensityAAWindowNS)
	}
	for block := 1; block <= ch025MatchAnyDensityAABlockCount; block++ {
		got := ch025MatchAnyDensityAABlockSides(block)
		want := [4]string{"live", "frozen", "frozen", "live"}
		if block%2 == 0 {
			want = [4]string{"frozen", "live", "live", "frozen"}
		}
		if got != want {
			t.Fatalf("block %d order = %v, want %v", block, got, want)
		}
	}

	sample, failures, err := ch025MatchAnyDensityAAInspectHostGate("8 8 8 8/32 100", 32)
	if err != nil || sample.runnable != 8 || len(failures) != 0 {
		t.Fatalf("inclusive host gate rejected: sample=%+v failures=%v err=%v", sample, failures, err)
	}
	_, failures, err = ch025MatchAnyDensityAAInspectHostGate("1 9 10 9/32 100", 32)
	if err != nil || !reflect.DeepEqual(failures, []string{"load5", "load15", "runnable"}) {
		t.Fatalf("unexpected host-gate failures: %v err=%v", failures, err)
	}
	_, failures, err = ch025MatchAnyDensityAAInspectHostGate("1 1 1 1/32 100", 31)
	if err != nil || !reflect.DeepEqual(failures, []string{"cpus"}) {
		t.Fatalf("unexpected CPU-count gate failures: %v err=%v", failures, err)
	}
}

func TestCH025MatchAnyDensityAAHostCPUCountFromController(t *testing.T) {
	t.Setenv(ch025MatchAnyDensityAAHostCPUsEnv, "32")
	cpus, err := ch025MatchAnyDensityAAHostCPUCount()
	if err != nil || cpus != 32 {
		t.Fatalf("controller host CPU count = %d, err=%v; want 32", cpus, err)
	}

	t.Setenv(ch025MatchAnyDensityAAHostCPUsEnv, "invalid")
	if _, err := ch025MatchAnyDensityAAHostCPUCount(); err == nil {
		t.Fatal("invalid controller host CPU count was accepted")
	}
}

func TestCH025MatchAnyDensityAAControlGates(t *testing.T) {
	results := ch025MatchAnyDensityAASyntheticControl()
	if failures := ch025MatchAnyDensityAAControlFailures(results, []string{"four-rare", "common-plus-rare"}); len(failures) != 0 {
		t.Fatalf("stable equal-resource control rejected: %v", failures)
	}

	unstable := append([]ch025MatchAnyDensityAAArm(nil), results...)
	for index := range unstable {
		if unstable[index].workload == "four-rare" && unstable[index].block == ch025MatchAnyDensityAABlockCount && unstable[index].side == "live" {
			unstable[index].cpuNSOp *= 1.2
			break
		}
	}
	if failures := ch025MatchAnyDensityAAControlFailures(unstable, []string{"four-rare", "common-plus-rare"}); len(failures) == 0 {
		t.Fatal("unstable arm was accepted")
	}

	resourceMismatch := append([]ch025MatchAnyDensityAAArm(nil), results...)
	for index := range resourceMismatch {
		if resourceMismatch[index].workload == "common-plus-rare" && resourceMismatch[index].side == "frozen" {
			resourceMismatch[index].allocsOp++
			break
		}
	}
	if failures := ch025MatchAnyDensityAAControlFailures(resourceMismatch, []string{"four-rare", "common-plus-rare"}); len(failures) == 0 {
		t.Fatal("resource mismatch was accepted")
	}
}

func ch025MatchAnyDensityAASyntheticControl() []ch025MatchAnyDensityAAArm {
	results := make([]ch025MatchAnyDensityAAArm, 0, 2*ch025MatchAnyDensityAABlockCount*4)
	for _, workload := range []string{"four-rare", "common-plus-rare"} {
		for block := 1; block <= ch025MatchAnyDensityAABlockCount; block++ {
			for position, side := range ch025MatchAnyDensityAABlockSides(block) {
				cpu := 1_000_000.0
				if side == "frozen" {
					cpu = 1_010_000
				}
				results = append(results, ch025MatchAnyDensityAAArm{
					workload: workload, block: block, position: position, side: side,
					cpuNSOp: cpu, wallNSOp: cpu + 10_000,
					bytesOp: 64, allocsOp: 2,
				})
			}
		}
	}
	return results
}

func ch025MatchAnyDensityAAProbeResources(
	t *testing.T,
	invoke func() []uint32,
	expected []uint32,
) ch025MatchAnyDensityAAResources {
	t.Helper()
	benchmark := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		var last []uint32
		for iteration := 0; iteration < b.N; iteration++ {
			last = invoke()
			if iteration == 0 && !reflect.DeepEqual(last, expected) {
				b.Fatal("resource-probe result differed from expected output")
			}
			ch025MatchAnyDensityAASink = len(last)
		}
		runtime.KeepAlive(last)
	})
	if benchmark.NsPerOp() <= 0 {
		t.Fatalf("resource probe returned invalid ns/op: %d", benchmark.NsPerOp())
	}
	return ch025MatchAnyDensityAAResources{
		nsPerOp: benchmark.NsPerOp(), bytesOp: uint64(benchmark.AllocedBytesPerOp()), allocsOp: uint64(benchmark.AllocsPerOp()),
	}
}

func ch025MatchAnyDensityAABatchSize(nsPerOp int64) int {
	if nsPerOp <= 0 {
		return 1
	}
	const targetCheckIntervalNS = int64(5_000_000)
	batch := int(targetCheckIntervalNS / nsPerOp)
	if batch < 1 {
		return 1
	}
	if batch > 64 {
		return 64
	}
	return batch
}

func ch025MatchAnyDensityAAMeasureArm(
	t *testing.T,
	workload string,
	block int,
	position int,
	side string,
	invoke func() []uint32,
	expected []uint32,
	resources ch025MatchAnyDensityAAResources,
	batch int,
) ch025MatchAnyDensityAAArm {
	t.Helper()
	if batch < 1 {
		t.Fatalf("invalid thread-CPU check batch %d", batch)
	}
	if warm := invoke(); !reflect.DeepEqual(warm, expected) {
		t.Fatalf("%s block %d side %s result differs before timing", workload, block, side)
	}

	startCPU, err := ch025MatchAnyDensityAAReadThreadCPU()
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	var calls uint64
	var last []uint32
	var elapsedCPU uint64
	for {
		for iteration := 0; iteration < batch; iteration++ {
			last = invoke()
			calls++
			ch025MatchAnyDensityAASink = len(last)
		}
		endCPU, readErr := ch025MatchAnyDensityAAReadThreadCPU()
		if readErr != nil {
			t.Fatal(readErr)
		}
		elapsedCPU, err = ch025MatchAnyDensityAAElapsedNS(startCPU, endCPU)
		if err != nil {
			t.Fatal(err)
		}
		if elapsedCPU >= ch025MatchAnyDensityAAWindowNS {
			break
		}
	}
	wallElapsed := time.Since(started)
	if calls == 0 || wallElapsed <= 0 {
		t.Fatalf("%s block %d side %s produced an empty timing window", workload, block, side)
	}
	if !reflect.DeepEqual(last, expected) {
		t.Fatalf("%s block %d side %s result differs after timing", workload, block, side)
	}
	return ch025MatchAnyDensityAAArm{
		workload: workload, block: block, position: position, side: side,
		cpuNSOp:  float64(elapsedCPU) / float64(calls),
		wallNSOp: float64(wallElapsed.Nanoseconds()) / float64(calls),
		bytesOp:  resources.bytesOp, allocsOp: resources.allocsOp,
	}
}

func ch025MatchAnyDensityAABlockSides(block int) [4]string {
	if block < 1 || block > ch025MatchAnyDensityAABlockCount {
		return [4]string{}
	}
	if block%2 == 1 {
		return [4]string{"live", "frozen", "frozen", "live"}
	}
	return [4]string{"frozen", "live", "live", "frozen"}
}

func ch025MatchAnyDensityAAControlFailures(results []ch025MatchAnyDensityAAArm, workloadNames []string) []string {
	failures := make([]string, 0)
	blocksByWorkload := make(map[string][][]*ch025MatchAnyDensityAAArm, len(workloadNames))
	for _, workload := range workloadNames {
		if _, exists := blocksByWorkload[workload]; exists {
			return []string{fmt.Sprintf("duplicate workload name %q", workload)}
		}
		blocksByWorkload[workload] = make([][]*ch025MatchAnyDensityAAArm, ch025MatchAnyDensityAABlockCount)
		for block := range blocksByWorkload[workload] {
			blocksByWorkload[workload][block] = make([]*ch025MatchAnyDensityAAArm, 4)
		}
	}
	for index := range results {
		arm := results[index]
		blocks, exists := blocksByWorkload[arm.workload]
		if !exists || arm.block < 1 || arm.block > ch025MatchAnyDensityAABlockCount || arm.position < 0 || arm.position >= 4 {
			return []string{fmt.Sprintf("unexpected workload/block/position %s/%d/%d", arm.workload, arm.block, arm.position)}
		}
		sides := ch025MatchAnyDensityAABlockSides(arm.block)
		if arm.side != sides[arm.position] {
			return []string{fmt.Sprintf("unexpected side %s at workload %s block %d position %d", arm.side, arm.workload, arm.block, arm.position)}
		}
		if blocks[arm.block-1][arm.position] != nil {
			return []string{fmt.Sprintf("duplicate arm at workload %s block %d position %d", arm.workload, arm.block, arm.position)}
		}
		if !ch025MatchAnyDensityAAFinitePositive(arm.cpuNSOp) || !ch025MatchAnyDensityAAFinitePositive(arm.wallNSOp) {
			return []string{fmt.Sprintf("invalid timing at workload %s block %d position %d", arm.workload, arm.block, arm.position)}
		}
		copy := arm
		blocks[arm.block-1][arm.position] = &copy
	}
	if len(results) != len(workloadNames)*ch025MatchAnyDensityAABlockCount*4 {
		return []string{fmt.Sprintf("expected %d arm records, got %d", len(workloadNames)*ch025MatchAnyDensityAABlockCount*4, len(results))}
	}

	for _, workload := range workloadNames {
		var liveCPU, frozenCPU, pairedRatios []float64
		var liveResource, frozenResource *ch025MatchAnyDensityAAArm
		for blockNumber, positions := range blocksByWorkload[workload] {
			var liveSum, frozenSum float64
			liveCount, frozenCount := 0, 0
			for position, arm := range positions {
				if arm == nil {
					return []string{fmt.Sprintf("missing arm at workload %s block %d position %d", workload, blockNumber+1, position)}
				}
				if arm.side == "live" {
					liveSum += arm.cpuNSOp
					liveCount++
					liveCPU = append(liveCPU, arm.cpuNSOp)
					if liveResource == nil {
						liveResource = arm
					} else if arm.bytesOp != liveResource.bytesOp || arm.allocsOp != liveResource.allocsOp {
						failures = append(failures, fmt.Sprintf("live resource counts changed for %s", workload))
					}
				} else {
					frozenSum += arm.cpuNSOp
					frozenCount++
					frozenCPU = append(frozenCPU, arm.cpuNSOp)
					if frozenResource == nil {
						frozenResource = arm
					} else if arm.bytesOp != frozenResource.bytesOp || arm.allocsOp != frozenResource.allocsOp {
						failures = append(failures, fmt.Sprintf("frozen resource counts changed for %s", workload))
					}
				}
			}
			if liveCount != 2 || frozenCount != 2 {
				return []string{fmt.Sprintf("workload %s block %d did not contain two arms per condition", workload, blockNumber+1)}
			}
			liveMean, frozenMean := liveSum/2, frozenSum/2
			pairedRatios = append(pairedRatios, liveMean/frozenMean)
		}
		if liveResource == nil || frozenResource == nil {
			return []string{fmt.Sprintf("resource records missing for %s", workload)}
		}
		if liveResource.bytesOp != frozenResource.bytesOp || liveResource.allocsOp != frozenResource.allocsOp {
			failures = append(failures, fmt.Sprintf("same-source resource counts differ for %s", workload))
		}
		if spread := ch025MatchAnyDensityAASpread(liveCPU); spread > ch025MatchAnyDensityAAMaxSpread {
			failures = append(failures, fmt.Sprintf("live arm spread %.2f%% exceeds 5%% for %s", spread, workload))
		}
		if spread := ch025MatchAnyDensityAASpread(frozenCPU); spread > ch025MatchAnyDensityAAMaxSpread {
			failures = append(failures, fmt.Sprintf("frozen arm spread %.2f%% exceeds 5%% for %s", spread, workload))
		}
		if spread := ch025MatchAnyDensityAASpread(pairedRatios); spread > ch025MatchAnyDensityAAMaxSpread {
			failures = append(failures, fmt.Sprintf("paired ratio spread %.2f%% exceeds 5%% for %s", spread, workload))
		}
		median := ch025MatchAnyDensityAAMedian(pairedRatios)
		if median < 0.95 || median > 1.05 {
			failures = append(failures, fmt.Sprintf("same-source median ratio %.4f is outside 0.95–1.05 for %s", median, workload))
		}
	}
	return failures
}

func ch025MatchAnyDensityAABlockRatios(results []ch025MatchAnyDensityAAArm, workload string) ([]float64, []float64, []float64) {
	live, frozen := make([]float64, 0, ch025MatchAnyDensityAABlockCount), make([]float64, 0, ch025MatchAnyDensityAABlockCount)
	ratios := make([]float64, 0, ch025MatchAnyDensityAABlockCount)
	for block := 1; block <= ch025MatchAnyDensityAABlockCount; block++ {
		var liveSum, frozenSum float64
		liveCount, frozenCount := 0, 0
		for _, arm := range results {
			if arm.workload != workload || arm.block != block {
				continue
			}
			if arm.side == "live" {
				liveSum += arm.cpuNSOp
				liveCount++
			} else if arm.side == "frozen" {
				frozenSum += arm.cpuNSOp
				frozenCount++
			}
		}
		if liveCount != 2 || frozenCount != 2 {
			continue
		}
		liveMean, frozenMean := liveSum/2, frozenSum/2
		live = append(live, liveMean)
		frozen = append(frozen, frozenMean)
		ratios = append(ratios, liveMean/frozenMean)
	}
	return live, frozen, ratios
}

func ch025MatchAnyDensityAASpread(values []float64) float64 {
	if len(values) < 2 {
		return math.Inf(1)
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
	if !ch025MatchAnyDensityAAFinitePositive(minimum) || !ch025MatchAnyDensityAAFinitePositive(maximum) {
		return math.Inf(1)
	}
	return (maximum/minimum - 1) * 100
}

func ch025MatchAnyDensityAAMedian(values []float64) float64 {
	if len(values) == 0 {
		return math.NaN()
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2
}

func ch025MatchAnyDensityAAFinitePositive(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func ch025MatchAnyDensityAAInspectHostGate(loadavgText string, cpus int) (ch025MatchAnyDensityAAHostSample, []string, error) {
	fields := strings.Fields(loadavgText)
	if len(fields) < 4 {
		return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("loadavg requires three averages and a runnable field")
	}
	loads := make([]float64, 3)
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("invalid runnable field %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable {
		return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("inconsistent runnable field %q", fields[3])
	}
	if cpus < 1 {
		return ch025MatchAnyDensityAAHostSample{}, nil, fmt.Errorf("logical CPU count must be positive")
	}
	sample := ch025MatchAnyDensityAAHostSample{
		loadText: fmt.Sprintf("%g/%g/%g", loads[0], loads[1], loads[2]),
		runnable: runnable,
		cpus:     cpus,
	}
	failures := make([]string, 0, 5)
	for index, name := range []string{"load1", "load5", "load15"} {
		if loads[index] > 8 {
			failures = append(failures, name)
		}
	}
	if runnable > 8 {
		failures = append(failures, "runnable")
	}
	if cpus != 32 {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func ch025MatchAnyDensityAARequireHostGate(t *testing.T, stage string, block int) bool {
	t.Helper()
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read /proc/loadavg: %v", err)
	}
	cpus, err := ch025MatchAnyDensityAAHostCPUCount()
	if err != nil {
		t.Fatalf("read controller host CPU count: %v", err)
	}
	sample, failures, err := ch025MatchAnyDensityAAInspectHostGate(string(loadavg), cpus)
	if err != nil {
		t.Fatalf("inspect host gate: %v", err)
	}
	if len(failures) != 0 {
		t.Logf("CH025_MATCHANY_DENSITY_AA_HOST_GATE stage=%s block=%d defer load=%s runnable=%d cpus=%d failed=%s", stage, block, sample.loadText, sample.runnable, sample.cpus, strings.Join(failures, ","))
		return false
	}
	t.Logf("CH025_MATCHANY_DENSITY_AA_HOST_GATE stage=%s block=%d pass load=%s runnable=%d cpus=%d", stage, block, sample.loadText, sample.runnable, sample.cpus)
	return true
}

func ch025MatchAnyDensityAAHostCPUCount() (int, error) {
	value := strings.TrimSpace(os.Getenv(ch025MatchAnyDensityAAHostCPUsEnv))
	if value == "" {
		return 0, fmt.Errorf("controller host CPU count is missing")
	}
	cpus, err := strconv.Atoi(value)
	if err != nil || cpus < 1 {
		return 0, fmt.Errorf("invalid controller host CPU count %q", value)
	}
	return cpus, nil
}

func ch025MatchAnyDensityAAReadThreadCPU() (syscall.Rusage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_THREAD, &usage); err != nil {
		return syscall.Rusage{}, fmt.Errorf("read RUSAGE_THREAD: %w", err)
	}
	return usage, nil
}

func ch025MatchAnyDensityAAElapsedNS(start, end syscall.Rusage) (uint64, error) {
	startNS, err := ch025MatchAnyDensityAATotalNS(start)
	if err != nil {
		return 0, fmt.Errorf("invalid starting thread CPU usage: %w", err)
	}
	endNS, err := ch025MatchAnyDensityAATotalNS(end)
	if err != nil {
		return 0, fmt.Errorf("invalid ending thread CPU usage: %w", err)
	}
	if endNS < startNS {
		return 0, fmt.Errorf("thread CPU counter decreased from %d to %d ns", startNS, endNS)
	}
	return uint64(endNS - startNS), nil
}

func ch025MatchAnyDensityAATotalNS(usage syscall.Rusage) (int64, error) {
	userNS, err := ch025MatchAnyDensityAATimevalNS(usage.Utime)
	if err != nil {
		return 0, fmt.Errorf("user time: %w", err)
	}
	systemNS, err := ch025MatchAnyDensityAATimevalNS(usage.Stime)
	if err != nil {
		return 0, fmt.Errorf("system time: %w", err)
	}
	const maxInt64 = int64(1<<63 - 1)
	if userNS > maxInt64-systemNS {
		return 0, fmt.Errorf("combined thread CPU time overflows int64")
	}
	return userNS + systemNS, nil
}

func ch025MatchAnyDensityAATimevalNS(value syscall.Timeval) (int64, error) {
	if value.Sec < 0 || value.Usec < 0 || value.Usec >= 1_000_000 {
		return 0, fmt.Errorf("invalid timeval %d seconds %d microseconds", value.Sec, value.Usec)
	}
	const maxInt64 = int64(1<<63 - 1)
	if value.Sec > (maxInt64-value.Usec*1_000)/1_000_000_000 {
		return 0, fmt.Errorf("timeval overflows int64 nanoseconds")
	}
	return value.Sec*1_000_000_000 + value.Usec*1_000, nil
}
