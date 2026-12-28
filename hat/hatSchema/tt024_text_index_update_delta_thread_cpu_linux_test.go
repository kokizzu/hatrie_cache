package hatSchema

import (
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	tt024AAThreadCPUPairCount   = 8
	tt024AAThreadCPUUpdateCount = 131_072
	tt024AAThreadCPUPhaseEnv    = "HATRIE_TT024_TEXT_INDEX_UPDATE_DELTA_THREAD_CPU_PHASE"
	tt024AAThreadCPUMaxSpread   = 5.0
)

type tt024AAThreadCPUArmResult struct {
	phase          string
	pair           int
	side           string
	threadCPUPerOp float64
	wallNSPerOp    float64
	bytesPerOp     float64
	allocsPerOp    float64
}

type tt024AAThreadCPUIndexStrategy func(*materializedTextIndex, int, interface{}, interface{})

func TestTT024TextIndexUpdateDeltaThreadCPUCalibration(t *testing.T) {
	phase := os.Getenv(tt024AAThreadCPUPhaseEnv)
	if phase == "" {
		t.Skip("thread-CPU calibration is opt-in through the host-gated Make target")
	}
	if phase != "full" {
		t.Fatalf("unsupported thread-CPU calibration phase %q", phase)
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)

	tt024AAThreadCPURequireHostGate(t, "control", "setup", 0)
	control := tt024AAThreadCPURunPhase(t, "control")
	if failures := tt024AAEvaluateThreadCPUControl(control); len(failures) != 0 {
		t.Fatalf("TT024 thread-CPU A/A control rejected: %s", strings.Join(failures, "; "))
	}
	t.Logf("TT024_THREAD_CPU_CONTROL_SUMMARY %s", tt024AAThreadCPUControlSummary(control))
	t.Log("TT024_THREAD_CPU_CONTROL=PASS")

	// Candidate setup and each candidate pair use fresh gates after the control receipt.
	tt024AAThreadCPURequireHostGate(t, "candidate", "setup", 0)
	candidate := tt024AAThreadCPURunPhase(t, "candidate")
	if failures := tt024AAEvaluateThreadCPUComparison(candidate); len(failures) != 0 {
		t.Fatalf("TT024 thread-CPU candidate rejected: %s", strings.Join(failures, "; "))
	}
	t.Logf("TT024_THREAD_CPU_CANDIDATE_SUMMARY %s", tt024AAThreadCPUComparisonSummary(candidate))
	t.Log("TT024_THREAD_CPU_CANDIDATE=PASS")
}

func TestTT024TextIndexUpdateDeltaThreadCPUAccounting(t *testing.T) {
	start := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 1, Usec: 200_000},
		Stime: syscall.Timeval{Usec: 100_000},
	}
	end := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 2, Usec: 50_000},
		Stime: syscall.Timeval{Usec: 250_000},
	}

	got, err := tt024AAThreadCPUElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1_000_000_000 {
		t.Fatalf("thread CPU delta = %d ns, want 1000000000 ns", got)
	}
	if _, err := tt024AAThreadCPUElapsedNS(end, start); err == nil {
		t.Fatal("decreasing thread CPU counters were accepted")
	}
}

func TestTT024TextIndexUpdateDeltaThreadCPUReadsPinnedThread(t *testing.T) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	start, err := tt024AAThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	var work uint64
	for value := uint64(0); value < 5_000_000; value++ {
		work = work*1_664_525 + value + 1
	}
	runtime.KeepAlive(work)
	end, err := tt024AAThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	elapsed, err := tt024AAThreadCPUElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed == 0 {
		t.Fatal("RUSAGE_THREAD did not observe the pinned thread's CPU work")
	}
}

func TestTT024TextIndexUpdateDeltaThreadCPUScheduleAndHostGate(t *testing.T) {
	if tt024AAThreadCPUPairCount != 8 {
		t.Fatalf("pair count = %d, want 8", tt024AAThreadCPUPairCount)
	}
	if tt024AAThreadCPUUpdateCount != 131_072 {
		t.Fatalf("updates per arm = %d, want 131072", tt024AAThreadCPUUpdateCount)
	}
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		controlFirst, controlSecond := tt024AAThreadCPUPairSides("control", pair)
		candidateFirst, candidateSecond := tt024AAThreadCPUPairSides("candidate", pair)
		if pair%2 == 1 {
			if controlFirst != "same_a" || controlSecond != "same_b" || candidateFirst != "baseline" || candidateSecond != "candidate" {
				t.Fatalf("pair %d did not start AB: control=%s/%s candidate=%s/%s", pair, controlFirst, controlSecond, candidateFirst, candidateSecond)
			}
		} else if controlFirst != "same_b" || controlSecond != "same_a" || candidateFirst != "candidate" || candidateSecond != "baseline" {
			t.Fatalf("pair %d did not reverse to BA: control=%s/%s candidate=%s/%s", pair, controlFirst, controlSecond, candidateFirst, candidateSecond)
		}
	}

	sample, failures, err := tt024AAInspectHostGate("8 8 8 8/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if sample.runnable != 8 || len(failures) != 0 {
		t.Fatalf("inclusive 8/8 gate rejected: sample=%+v failures=%v", sample, failures)
	}
	_, failures, err = tt024AAInspectHostGate("1 9 1 9/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(failures, []string{"load5", "runnable"}) {
		t.Fatalf("unexpected gate failures: %v", failures)
	}
}

func TestTT024TextIndexUpdateDeltaThreadCPUControlAndCandidateGates(t *testing.T) {
	control := make([]tt024AAThreadCPUArmResult, 0, tt024AAThreadCPUPairCount*2)
	candidate := make([]tt024AAThreadCPUArmResult, 0, tt024AAThreadCPUPairCount*2)
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		controlFirst, controlSecond := tt024AAThreadCPUPairSides("control", pair)
		candidateFirst, candidateSecond := tt024AAThreadCPUPairSides("candidate", pair)
		variation := float64(pair%2) * 1_000
		controlArm := func(side string) tt024AAThreadCPUArmResult {
			return tt024AAThreadCPUArmResult{
				pair: pair, side: side,
				threadCPUPerOp: 1_000_000 + variation,
				wallNSPerOp:    3_000_000 + variation,
				bytesPerOp:     64, allocsPerOp: 2,
			}
		}
		candidateArm := func(side string) tt024AAThreadCPUArmResult {
			cpu := 1_000_000 + variation
			if side == "candidate" {
				cpu = 880_000 + variation
			}
			wall := 3_000_000 + variation
			if side == "candidate" {
				wall = 3_060_000 + variation
			}
			return tt024AAThreadCPUArmResult{
				pair: pair, side: side,
				threadCPUPerOp: cpu,
				wallNSPerOp:    wall,
				bytesPerOp:     64, allocsPerOp: 2,
			}
		}
		control = append(control, controlArm(controlFirst), controlArm(controlSecond))
		candidate = append(candidate, candidateArm(candidateFirst), candidateArm(candidateSecond))
	}
	if failures := tt024AAEvaluateThreadCPUControl(control); len(failures) != 0 {
		t.Fatalf("stable equal-resource thread-CPU control rejected: %v", failures)
	}
	if failures := tt024AAEvaluateThreadCPUComparison(candidate); len(failures) != 0 {
		t.Fatalf("candidate meeting CPU and wall-time gates rejected: %v", failures)
	}

	for _, counter := range []string{"bytes", "allocations"} {
		t.Run(counter, func(t *testing.T) {
			before := runtime.MemStats{TotalAlloc: 1024, Mallocs: 32}
			after := runtime.MemStats{
				TotalAlloc: before.TotalAlloc + 64*tt024AAThreadCPUUpdateCount,
				Mallocs:    before.Mallocs + 2*tt024AAThreadCPUUpdateCount,
			}
			if counter == "bytes" {
				after.TotalAlloc++
			} else {
				after.Mallocs++
			}
			aa := append([]tt024AAThreadCPUArmResult(nil), control...)
			aa[len(aa)-1].recordResources(&before, &after)
			if len(tt024AAEvaluateThreadCPUControl(aa)) == 0 {
				t.Error("control accepted one extra unit across the entire batch")
			}
			ab := append([]tt024AAThreadCPUArmResult(nil), candidate...)
			for i := range ab {
				if ab[i].side == "candidate" {
					ab[i].recordResources(&before, &after)
				}
			}
			if len(tt024AAEvaluateThreadCPUComparison(ab)) == 0 {
				t.Error("candidate accepted one extra unit per batch")
			}
		})
	}

	resourceMismatch := append([]tt024AAThreadCPUArmResult(nil), control...)
	resourceMismatch[0].allocsPerOp++
	if failures := tt024AAEvaluateThreadCPUControl(resourceMismatch); len(failures) == 0 {
		t.Fatal("control resource mismatch was accepted")
	}
	unstableControl := append([]tt024AAThreadCPUArmResult(nil), control...)
	unstableControl[0].threadCPUPerOp *= 1.2
	if failures := tt024AAEvaluateThreadCPUControl(unstableControl); len(failures) == 0 {
		t.Fatal("unstable thread-CPU control was accepted")
	}
	byteRegression := append([]tt024AAThreadCPUArmResult(nil), candidate...)
	for index := range byteRegression {
		if byteRegression[index].side == "candidate" {
			byteRegression[index].bytesPerOp++
		}
	}
	if failures := tt024AAEvaluateThreadCPUComparison(byteRegression); len(failures) == 0 {
		t.Fatal("candidate byte regression was accepted")
	}
	allocationRegression := append([]tt024AAThreadCPUArmResult(nil), candidate...)
	for index := range allocationRegression {
		if allocationRegression[index].side == "candidate" {
			allocationRegression[index].allocsPerOp++
		}
	}
	if failures := tt024AAEvaluateThreadCPUComparison(allocationRegression); len(failures) == 0 {
		t.Fatal("candidate allocation-count regression was accepted")
	}

	wallRegression := make([]tt024AAThreadCPUArmResult, 0, len(candidate))
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		first, second := tt024AAThreadCPUPairSides("candidate", pair)
		variation := float64(pair%2) * 1_000
		baselineWall := 3_000_000 + variation
		for _, side := range []string{first, second} {
			wall := baselineWall
			if side == "candidate" {
				wall *= 1.06
			}
			cpu := 1_000_000 + variation
			if side == "candidate" {
				cpu = 880_000 + variation
			}
			wallRegression = append(wallRegression, tt024AAThreadCPUArmResult{
				pair: pair, side: side,
				threadCPUPerOp: cpu, wallNSPerOp: wall,
				bytesPerOp: 64, allocsPerOp: 2,
			})
		}
	}
	if failures := tt024AAEvaluateThreadCPUComparison(wallRegression); len(failures) == 0 {
		t.Fatal("candidate wall-time regression was accepted")
	}

	// Six pairs slow by 4%, but the two central observations slow by 6%.
	// Paired spread stays below 5% even though the median wall time fails.
	for i := range wallRegression {
		arm := &wallRegression[i]
		ratio := 1.04
		switch arm.pair {
		case 1, 2, 3:
			arm.wallNSPerOp = 8_000_000
		case 4, 5:
			arm.wallNSPerOp = 10_000_000
			ratio = 1.06
		default:
			arm.wallNSPerOp = 12_000_000
		}
		if arm.side == "candidate" {
			arm.wallNSPerOp *= ratio
		}
	}
	if failures := tt024AAEvaluateThreadCPUComparison(wallRegression); len(failures) != 1 || !strings.Contains(failures[0], "wall-time ratio 1.0600") {
		t.Fatalf("expected only a 6%% median wall-time regression, got %v", failures)
	}
	if summary := tt024AAThreadCPUComparisonSummary(wallRegression); !strings.Contains(summary, "median_wall_ratio=1.0600 median_paired_wall_ratio=1.0400") {
		t.Fatalf("summary must report the ratio used for the decision: %s", summary)
	}
}

func tt024AAThreadCPUElapsedNS(start, end syscall.Rusage) (uint64, error) {
	startNS, err := tt024AAThreadCPUTotalNS(start)
	if err != nil {
		return 0, fmt.Errorf("invalid starting thread CPU usage: %w", err)
	}
	endNS, err := tt024AAThreadCPUTotalNS(end)
	if err != nil {
		return 0, fmt.Errorf("invalid ending thread CPU usage: %w", err)
	}
	if endNS < startNS {
		return 0, fmt.Errorf("thread CPU counter decreased from %d to %d ns", startNS, endNS)
	}
	return uint64(endNS - startNS), nil
}

func tt024AAThreadCPURead() (syscall.Rusage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_THREAD, &usage); err != nil {
		return syscall.Rusage{}, fmt.Errorf("read RUSAGE_THREAD: %w", err)
	}
	return usage, nil
}

func tt024AAThreadCPUTotalNS(usage syscall.Rusage) (int64, error) {
	userNS, err := tt024AAThreadCPUTimevalNS(usage.Utime)
	if err != nil {
		return 0, fmt.Errorf("user time: %w", err)
	}
	systemNS, err := tt024AAThreadCPUTimevalNS(usage.Stime)
	if err != nil {
		return 0, fmt.Errorf("system time: %w", err)
	}
	const maxInt64 = int64(1<<63 - 1)
	if userNS > maxInt64-systemNS {
		return 0, fmt.Errorf("combined thread CPU time overflows int64")
	}
	return userNS + systemNS, nil
}

func tt024AAThreadCPUTimevalNS(value syscall.Timeval) (int64, error) {
	if value.Sec < 0 || value.Usec < 0 || value.Usec >= 1_000_000 {
		return 0, fmt.Errorf("invalid timeval %d seconds %d microseconds", value.Sec, value.Usec)
	}
	const maxInt64 = int64(1<<63 - 1)
	if value.Sec > (maxInt64-value.Usec*1_000)/1_000_000_000 {
		return 0, fmt.Errorf("timeval overflows int64 nanoseconds")
	}
	return value.Sec*1_000_000_000 + value.Usec*1_000, nil
}

func tt024AAThreadCPUPairSides(phase string, pair int) (string, string) {
	if pair < 1 || pair > tt024AAThreadCPUPairCount {
		return "", ""
	}
	switch phase {
	case "control":
		if pair%2 == 1 {
			return "same_a", "same_b"
		}
		return "same_b", "same_a"
	case "candidate":
		if pair%2 == 1 {
			return "baseline", "candidate"
		}
		return "candidate", "baseline"
	default:
		return "", ""
	}
}

func tt024AAThreadCPURunPhase(t *testing.T, phase string) []tt024AAThreadCPUArmResult {
	t.Helper()
	results := make([]tt024AAThreadCPUArmResult, 0, tt024AAThreadCPUPairCount*2)
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		tt024AAThreadCPURequireHostGate(t, phase, "pair", pair)
		firstSide, secondSide := tt024AAThreadCPUPairSides(phase, pair)
		firstIndex, firstValues := tt024AABuildIndex()
		secondIndex, secondValues := tt024AABuildIndex()
		tt024AACheckPairParity(t, pair, firstIndex, firstValues, secondIndex, secondValues)
		results = append(results,
			tt024AAThreadCPURunArm(t, phase, pair, firstSide, firstIndex, firstValues),
			tt024AAThreadCPURunArm(t, phase, pair, secondSide, secondIndex, secondValues),
		)
		tt024AACheckPairParity(t, pair, firstIndex, firstValues, secondIndex, secondValues)
	}
	return results
}

func tt024AAThreadCPURunArm(t *testing.T, phase string, pair int, side string, index *materializedTextIndex, values []interface{}) tt024AAThreadCPUArmResult {
	t.Helper()
	var strategy tt024AAThreadCPUIndexStrategy = tt024AAReferenceUpdate
	if phase == "candidate" && side == "candidate" {
		strategy = tt024AACandidateUpdate
	}
	row := len(values) / 2
	current := values[row]
	runtime.GC()
	previousGCPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previousGCPercent)
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	cpuStart, err := tt024AAThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	for update := 0; update < tt024AAThreadCPUUpdateCount; update++ {
		next := tt024AANextValue(update)
		strategy(index, row, current, next)
		current = next
	}
	wallElapsed := time.Since(started)
	cpuEnd, err := tt024AAThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	cpuElapsed, err := tt024AAThreadCPUElapsedNS(cpuStart, cpuEnd)
	if err != nil {
		t.Fatalf("calculate RUSAGE_THREAD delta: %v", err)
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	values[row] = current
	result := tt024AAThreadCPUArmResult{
		phase: phase, pair: pair, side: side,
		threadCPUPerOp: float64(cpuElapsed) / float64(tt024AAThreadCPUUpdateCount),
		wallNSPerOp:    float64(wallElapsed.Nanoseconds()) / float64(tt024AAThreadCPUUpdateCount),
	}
	result.recordResources(&before, &after)
	t.Logf("TT024_THREAD_CPU arm phase=%s pair=%d side=%s cpu_ns/op=%.2f wall_ns/op=%.2f B/op=%g allocs/op=%g", result.phase, result.pair, result.side, result.threadCPUPerOp, result.wallNSPerOp, result.bytesPerOp, result.allocsPerOp)
	return result
}

func (arm *tt024AAThreadCPUArmResult) recordResources(before, after *runtime.MemStats) {
	arm.bytesPerOp = float64(after.TotalAlloc-before.TotalAlloc) / tt024AAThreadCPUUpdateCount
	arm.allocsPerOp = float64(after.Mallocs-before.Mallocs) / tt024AAThreadCPUUpdateCount
}

func tt024AAThreadCPURequireHostGate(t *testing.T, phase, stage string, pair int) {
	t.Helper()
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read fresh thread-CPU host load sample: %v", err)
	}
	logicalCPUs, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil {
		t.Fatalf("invalid runner host CPU count: %v", err)
	}
	sample, failures, err := tt024AAInspectHostGate(string(contents), logicalCPUs)
	if err != nil {
		t.Fatalf("parse fresh thread-CPU host gate: %v", err)
	}
	if len(failures) != 0 {
		marker := "TT024_THREAD_CPU_CONTROL=DEFER"
		if phase == "candidate" {
			marker = "TT024_THREAD_CPU_CANDIDATE=DEFER"
		}
		t.Logf("%s stage=%s pair=%d load=%.2f/%.2f/%.2f runnable=%d cpus=%d failed=%s", marker, stage, pair, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, strings.Join(failures, ","))
		t.Skip("fresh internal 8/8 host gate deferred before setup or next pair")
	}
	t.Logf("TT024_THREAD_CPU_HOST_GATE stage=%s pair=%d load=%.2f/%.2f/%.2f runnable=%d cpus=%d", stage, pair, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus)
}

func tt024AAEvaluateThreadCPUControl(results []tt024AAThreadCPUArmResult) []string {
	pairs, failures := tt024AAThreadCPUPairMap(results, "same_a", "same_b")
	if len(failures) != 0 {
		return failures
	}
	aCPU, bCPU, cpuRatios := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	aWall, bWall, wallRatios := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	var expectedBytes, expectedAllocs float64
	resourceSet := false
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		a, b := pairs[pair]["same_a"], pairs[pair]["same_b"]
		aCPU = append(aCPU, a.threadCPUPerOp)
		bCPU = append(bCPU, b.threadCPUPerOp)
		cpuRatios = append(cpuRatios, a.threadCPUPerOp/b.threadCPUPerOp)
		aWall = append(aWall, a.wallNSPerOp)
		bWall = append(bWall, b.wallNSPerOp)
		wallRatios = append(wallRatios, a.wallNSPerOp/b.wallNSPerOp)
		for _, arm := range []tt024AAThreadCPUArmResult{a, b} {
			if !resourceSet {
				expectedBytes, expectedAllocs, resourceSet = arm.bytesPerOp, arm.allocsPerOp, true
			} else if arm.bytesPerOp != expectedBytes || arm.allocsPerOp != expectedAllocs {
				return []string{fmt.Sprintf("control resources differ: expected %g B/op %g allocs/op, saw %g B/op %g allocs/op", expectedBytes, expectedAllocs, arm.bytesPerOp, arm.allocsPerOp)}
			}
		}
	}
	for _, check := range []struct {
		label  string
		values []float64
	}{
		{"same_a thread CPU", aCPU}, {"same_b thread CPU", bCPU}, {"paired thread-CPU ratio", cpuRatios},
	} {
		if spread := tt024AASpreadPercent(check.values); spread > tt024AAThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("%s spread %.2f%% exceeds 5%%", check.label, spread))
		}
	}
	medianRatio := tt024AAMedian(append([]float64(nil), cpuRatios...))
	if medianRatio < 0.95 || medianRatio > 1.05 {
		failures = append(failures, fmt.Sprintf("median same-source thread-CPU ratio %.4f is outside 5%% of 1.0", medianRatio))
	}
	_ = aWall
	_ = bWall
	_ = wallRatios
	return failures
}

func tt024AAEvaluateThreadCPUComparison(results []tt024AAThreadCPUArmResult) []string {
	pairs, failures := tt024AAThreadCPUPairMap(results, "baseline", "candidate")
	if len(failures) != 0 {
		return failures
	}
	baselineCPU, candidateCPU := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	candidateWallRatios := make([]float64, 0, tt024AAThreadCPUPairCount)
	baselineWall, candidateWall := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	baselineBytes, candidateBytes := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	baselineAllocs, candidateAllocs := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		baseline, candidate := pairs[pair]["baseline"], pairs[pair]["candidate"]
		baselineCPU = append(baselineCPU, baseline.threadCPUPerOp)
		candidateCPU = append(candidateCPU, candidate.threadCPUPerOp)
		candidateWallRatios = append(candidateWallRatios, candidate.wallNSPerOp/baseline.wallNSPerOp)
		baselineWall = append(baselineWall, baseline.wallNSPerOp)
		candidateWall = append(candidateWall, candidate.wallNSPerOp)
		baselineBytes = append(baselineBytes, baseline.bytesPerOp)
		candidateBytes = append(candidateBytes, candidate.bytesPerOp)
		baselineAllocs = append(baselineAllocs, baseline.allocsPerOp)
		candidateAllocs = append(candidateAllocs, candidate.allocsPerOp)
	}
	baselineMedianCPU := tt024AAMedian(append([]float64(nil), baselineCPU...))
	candidateMedianCPU := tt024AAMedian(append([]float64(nil), candidateCPU...))
	if candidateMedianCPU/baselineMedianCPU > 0.90 {
		failures = append(failures, fmt.Sprintf("candidate median thread-CPU ratio %.4f does not meet 10%% speedup", candidateMedianCPU/baselineMedianCPU))
	}
	if spread := tt024AASpreadPercent(candidateWallRatios); spread > tt024AAThreadCPUMaxSpread {
		failures = append(failures, fmt.Sprintf("candidate paired wall-time ratio spread %.2f%% exceeds 5%%", spread))
	}
	if pairedMedian := tt024AAMedian(candidateWallRatios); pairedMedian > 1.05 {
		failures = append(failures, fmt.Sprintf("candidate median paired wall-time ratio %.4f exceeds 1.05", pairedMedian))
	}
	medianWallRatio := tt024AAMedian(candidateWall) / tt024AAMedian(baselineWall)
	if medianWallRatio > 1.05 {
		failures = append(failures, fmt.Sprintf("candidate median wall-time ratio %.4f exceeds 1.05", medianWallRatio))
	}
	if tt024AAMedian(append([]float64(nil), candidateBytes...)) > tt024AAMedian(append([]float64(nil), baselineBytes...)) {
		failures = append(failures, "candidate median B/op exceeds baseline")
	}
	if tt024AAMedian(append([]float64(nil), candidateAllocs...)) > tt024AAMedian(append([]float64(nil), baselineAllocs...)) {
		failures = append(failures, "candidate median allocs/op exceeds baseline")
	}
	return failures
}

func tt024AAThreadCPUPairMap(results []tt024AAThreadCPUArmResult, firstSide, secondSide string) (map[int]map[string]tt024AAThreadCPUArmResult, []string) {
	pairs := make(map[int]map[string]tt024AAThreadCPUArmResult, tt024AAThreadCPUPairCount)
	for _, result := range results {
		if result.pair < 1 || result.pair > tt024AAThreadCPUPairCount || result.side != firstSide && result.side != secondSide {
			return nil, []string{fmt.Sprintf("unexpected pair or side: pair=%d side=%s", result.pair, result.side)}
		}
		if !isFinitePositive(result.threadCPUPerOp) || !isFinitePositive(result.wallNSPerOp) {
			return nil, []string{fmt.Sprintf("invalid CPU or wall time in pair %d side %s", result.pair, result.side)}
		}
		pair := pairs[result.pair]
		if pair == nil {
			pair = make(map[string]tt024AAThreadCPUArmResult, 2)
			pairs[result.pair] = pair
		}
		if _, exists := pair[result.side]; exists {
			return nil, []string{fmt.Sprintf("duplicate %s arm in pair %d", result.side, result.pair)}
		}
		pair[result.side] = result
	}
	if len(results) != tt024AAThreadCPUPairCount*2 {
		return nil, []string{fmt.Sprintf("expected %d arm records, got %d", tt024AAThreadCPUPairCount*2, len(results))}
	}
	for pairNumber := 1; pairNumber <= tt024AAThreadCPUPairCount; pairNumber++ {
		pair := pairs[pairNumber]
		if pair == nil || len(pair) != 2 {
			return nil, []string{fmt.Sprintf("pair %d is incomplete", pairNumber)}
		}
	}
	return pairs, nil
}

func tt024AAThreadCPUControlSummary(results []tt024AAThreadCPUArmResult) string {
	pairs, failures := tt024AAThreadCPUPairMap(results, "same_a", "same_b")
	if len(failures) != 0 {
		return "invalid=" + strings.Join(failures, ";")
	}
	aCPU, bCPU, cpuRatios := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	aWall, bWall, wallRatios := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		a, b := pairs[pair]["same_a"], pairs[pair]["same_b"]
		aCPU = append(aCPU, a.threadCPUPerOp)
		bCPU = append(bCPU, b.threadCPUPerOp)
		cpuRatios = append(cpuRatios, a.threadCPUPerOp/b.threadCPUPerOp)
		aWall = append(aWall, a.wallNSPerOp)
		bWall = append(bWall, b.wallNSPerOp)
		wallRatios = append(wallRatios, a.wallNSPerOp/b.wallNSPerOp)
	}
	return fmt.Sprintf("same_a_cpu_spread=%.2f%% same_b_cpu_spread=%.2f%% paired_cpu_ratio_spread=%.2f%% median_same_source_cpu_ratio=%.4f same_a_wall_spread=%.2f%% same_b_wall_spread=%.2f%% paired_wall_ratio_spread=%.2f%%", tt024AASpreadPercent(aCPU), tt024AASpreadPercent(bCPU), tt024AASpreadPercent(cpuRatios), tt024AAMedian(cpuRatios), tt024AASpreadPercent(aWall), tt024AASpreadPercent(bWall), tt024AASpreadPercent(wallRatios))
}

func tt024AAThreadCPUComparisonSummary(results []tt024AAThreadCPUArmResult) string {
	pairs, failures := tt024AAThreadCPUPairMap(results, "baseline", "candidate")
	if len(failures) != 0 {
		return "invalid=" + strings.Join(failures, ";")
	}
	baselineCPU, candidateCPU, wallRatios := make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount), make([]float64, 0, tt024AAThreadCPUPairCount)
	var baselineWall, candidateWall []float64
	for pair := 1; pair <= tt024AAThreadCPUPairCount; pair++ {
		baseline, candidate := pairs[pair]["baseline"], pairs[pair]["candidate"]
		baselineCPU = append(baselineCPU, baseline.threadCPUPerOp)
		candidateCPU = append(candidateCPU, candidate.threadCPUPerOp)
		wallRatios = append(wallRatios, candidate.wallNSPerOp/baseline.wallNSPerOp)
		baselineWall = append(baselineWall, baseline.wallNSPerOp)
		candidateWall = append(candidateWall, candidate.wallNSPerOp)
	}
	return fmt.Sprintf("median_cpu_ratio=%.4f candidate_wall_ratio_spread=%.2f%% median_wall_ratio=%.4f median_paired_wall_ratio=%.4f",
		tt024AAMedian(candidateCPU)/tt024AAMedian(baselineCPU), tt024AASpreadPercent(wallRatios),
		tt024AAMedian(candidateWall)/tt024AAMedian(baselineWall), tt024AAMedian(wallRatios))
}
