package hatSchema

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	tt024AAHostLoadLimit     = 8.0
	tt024AAHostRunnableLimit = 8
	tt024AAHostCPUCount      = 32
	tt024AAPairCount         = 8
	tt024AAUpdateCount       = 524_288
	tt024AAMaxSpreadPercent  = 5.0
	tt024AAControlPhaseEnv   = "HATRIE_TT024_TEXT_INDEX_UPDATE_DELTA_PHASE"
)

type tt024AAHostSample struct {
	load1    float64
	load5    float64
	load15   float64
	runnable int
	cpus     int
}

type tt024AAArmResult struct {
	phase       string
	pair        int
	side        string
	nsPerOp     float64
	bytesPerOp  uint64
	allocsPerOp uint64
}

type tt024AAIndexStrategy func(*materializedTextIndex, int, interface{}, interface{})

func TestTT024TextIndexUpdateDeltaHarnessSetupParity(t *testing.T) {
	candidate, values := tt024AABuildIndex()
	row := len(values) / 2
	before := values[row]
	after := "common-a common-b common-c rare-odd"
	tt024AACandidateUpdate(candidate, row, before, after)
	values[row] = after

	want := tt024AARebuildIndex(values)
	if !reflect.DeepEqual(candidate, want) {
		t.Fatalf("candidate update differs from cold rebuild: candidate=%#v want=%#v", candidate, want)
	}
	if got, expected := candidate.matchingRows("rare-odd", 0), want.matchingRows("rare-odd", 0); !reflect.DeepEqual(got, expected) {
		t.Fatalf("rare-token lookup differs after update: got=%v want=%v", got, expected)
	}
}

func TestTT024TextIndexUpdateDeltaHarnessHostGate(t *testing.T) {
	sample, failures, err := tt024AAInspectHostGate("8 8 8 8/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if sample.runnable != 8 || sample.cpus != 32 || len(failures) != 0 {
		t.Fatalf("inclusive host limits rejected: sample=%+v failures=%v", sample, failures)
	}

	_, failures, err = tt024AAInspectHostGate("8.1 1 1 9/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(failures, []string{"load1", "runnable"}) {
		t.Fatalf("unexpected exceeded limits: %v", failures)
	}
	if _, _, err = tt024AAInspectHostGate("1 1 nan 1/32 100", 32); err == nil {
		t.Fatal("malformed load average was accepted")
	}
}

func TestTT024TextIndexUpdateDeltaHarnessSpread(t *testing.T) {
	if got := tt024AASpreadPercent([]float64{99, 100, 101}); got < 1.99 || got > 2.01 {
		t.Fatalf("unexpected spread: %.3f%%", got)
	}
	if got := tt024AASpreadPercent(nil); got != 0 {
		t.Fatalf("empty spread should be zero, got %.3f%%", got)
	}
}

func TestTT024TextIndexUpdateDeltaHarnessDecisionGates(t *testing.T) {
	control := make([]tt024AAArmResult, 0, tt024AAPairCount*2)
	candidate := make([]tt024AAArmResult, 0, tt024AAPairCount*2)
	for pair := 1; pair <= tt024AAPairCount; pair++ {
		control = append(control,
			tt024AAArmResult{pair: pair, side: "same_a", nsPerOp: 100 + float64(pair%2), bytesPerOp: 64, allocsPerOp: 2},
			tt024AAArmResult{pair: pair, side: "same_b", nsPerOp: 101 - float64(pair%2), bytesPerOp: 64, allocsPerOp: 2},
		)
		candidate = append(candidate,
			tt024AAArmResult{pair: pair, side: "baseline", nsPerOp: 100 + float64(pair%2), bytesPerOp: 64, allocsPerOp: 2},
			tt024AAArmResult{pair: pair, side: "candidate", nsPerOp: 89 + float64(pair%2), bytesPerOp: 64, allocsPerOp: 2},
		)
	}
	if failures := tt024AAEvaluateControl(control); len(failures) != 0 {
		t.Fatalf("stable equal-resource controls rejected: %v", failures)
	}
	if failures := tt024AAEvaluateCandidate(candidate); len(failures) != 0 {
		t.Fatalf("10%% faster equal-resource candidate rejected: %v", failures)
	}
	for index := range candidate {
		if candidate[index].side == "candidate" {
			candidate[index].allocsPerOp++
		}
	}
	if failures := tt024AAEvaluateCandidate(candidate); len(failures) == 0 {
		t.Fatal("candidate allocation regression was accepted")
	}
}

func TestTT024TextIndexUpdateDeltaCalibration(t *testing.T) {
	phase := os.Getenv(tt024AAControlPhaseEnv)
	if phase == "" {
		t.Skip("calibration is opt-in through the host-gated Make target")
	}
	if phase != "full" {
		t.Fatalf("unsupported calibration phase %q", phase)
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)

	tt024AARequireHostGate(t, "control", "setup", 0)
	controlResults := tt024AARunPhase(t, "control")
	if failures := tt024AAEvaluateControl(controlResults); len(failures) != 0 {
		t.Fatalf("TT024 A/A control rejected: %s", strings.Join(failures, "; "))
	}
	t.Log("TT024_AA_CONTROL=PASS")

	// Candidate setup follows the successful control receipt and a new gate.
	tt024AARequireHostGate(t, "candidate", "setup", 0)
	candidateResults := tt024AARunPhase(t, "candidate")
	if failures := tt024AAEvaluateCandidate(candidateResults); len(failures) != 0 {
		t.Fatalf("TT024 candidate rejected: %s", strings.Join(failures, "; "))
	}
	t.Log("TT024_AA_CANDIDATE=PASS")
}

func tt024AARunPhase(t *testing.T, phase string) []tt024AAArmResult {
	t.Helper()
	results := make([]tt024AAArmResult, 0, tt024AAPairCount*2)
	for pair := 1; pair <= tt024AAPairCount; pair++ {
		tt024AARequireHostGate(t, phase, "pair", pair)
		firstSide, secondSide := tt024AAPairSides(phase, pair)
		firstIndex, firstValues := tt024AABuildIndex()
		secondIndex, secondValues := tt024AABuildIndex()
		tt024AACheckPairParity(t, pair, firstIndex, firstValues, secondIndex, secondValues)
		firstResult := tt024AARunArm(t, phase, pair, firstSide, firstIndex, firstValues)
		secondResult := tt024AARunArm(t, phase, pair, secondSide, secondIndex, secondValues)
		results = append(results, firstResult, secondResult)
		tt024AACheckPairParity(t, pair, firstIndex, firstValues, secondIndex, secondValues)
	}
	return results
}

func tt024AAInspectHostGate(loadavg string, logicalCPUs int) (tt024AAHostSample, []string, error) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return tt024AAHostSample{}, nil, fmt.Errorf("loadavg needs three loads and a runnable/total field")
	}
	loads := make([]float64, 3)
	for index, value := range fields[:3] {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
			return tt024AAHostSample{}, nil, fmt.Errorf("invalid load average %q", value)
		}
		loads[index] = parsed
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return tt024AAHostSample{}, nil, fmt.Errorf("invalid runnable field %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return tt024AAHostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable || logicalCPUs < 1 {
		return tt024AAHostSample{}, nil, fmt.Errorf("inconsistent host counts in %q", fields[3])
	}
	sample := tt024AAHostSample{
		load1: loads[0], load5: loads[1], load15: loads[2],
		runnable: runnable, cpus: logicalCPUs,
	}
	failures := make([]string, 0, 5)
	if sample.load1 > tt024AAHostLoadLimit {
		failures = append(failures, "load1")
	}
	if sample.load5 > tt024AAHostLoadLimit {
		failures = append(failures, "load5")
	}
	if sample.load15 > tt024AAHostLoadLimit {
		failures = append(failures, "load15")
	}
	if sample.runnable > tt024AAHostRunnableLimit {
		failures = append(failures, "runnable")
	}
	if sample.cpus != tt024AAHostCPUCount {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func tt024AASpreadPercent(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	for _, value := range sorted {
		if math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
			return math.Inf(1)
		}
	}
	sort.Float64s(sorted)
	median := tt024AAMedian(sorted)
	if median <= 0 {
		return math.Inf(1)
	}
	return (sorted[len(sorted)-1] - sorted[0]) / median * 100
}

func tt024AAMedian(sorted []float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	ordered := append([]float64(nil), sorted...)
	sort.Float64s(ordered)
	middle := len(ordered) / 2
	if len(ordered)%2 == 1 {
		return ordered[middle]
	}
	return (ordered[middle-1] + ordered[middle]) / 2
}

func tt024AABuildIndex() (*materializedTextIndex, []interface{}) {
	values := make([]interface{}, 8192)
	for row := range values {
		values[row] = "common-a common-b common-c"
	}
	values[len(values)/2] = "common-a common-b common-c rare-even"
	return tt024AARebuildIndex(values), values
}

func tt024AARebuildIndex(values []interface{}) *materializedTextIndex {
	index := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	for row, value := range values {
		index.add(row, value)
	}
	return index
}

func tt024AACandidateUpdate(index *materializedTextIndex, row int, before, after interface{}) {
	tt024TextIndexUpdateDelta(index, row, before, after)
}

func tt024AAReferenceUpdate(index *materializedTextIndex, row int, before, after interface{}) {
	index.remove(row, before)
	index.add(row, after)
}

func tt024AANextValue(step int) string {
	if step%2 == 0 {
		return "common-a common-b common-c rare-odd"
	}
	return "common-a common-b common-c rare-even"
}

func tt024AARequireHostGate(t *testing.T, phase, stage string, pair int) {
	t.Helper()
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read fresh host load sample: %v", err)
	}
	logicalCPUs, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil {
		t.Fatalf("invalid runner host CPU count: %v", err)
	}
	sample, failures, err := tt024AAInspectHostGate(string(contents), logicalCPUs)
	if err != nil {
		t.Fatalf("parse fresh host gate: %v", err)
	}
	if len(failures) != 0 {
		marker := "TT024_AA_CONTROL=DEFER"
		if phase == "candidate" {
			marker = "TT024_AA_CANDIDATE=DEFER"
		}
		t.Logf("%s stage=%s pair=%d load=%.2f/%.2f/%.2f runnable=%d cpus=%d failed=%s", marker, stage, pair, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, strings.Join(failures, ","))
		t.Skip("fresh internal 8/8 host gate deferred before setup or next pair")
	}
	t.Logf("TT024_AA_HOST_GATE stage=%s pair=%d load=%.2f/%.2f/%.2f runnable=%d cpus=%d", stage, pair, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus)
}

func tt024AAPairSides(phase string, pair int) (string, string) {
	if phase == "control" {
		if pair%2 == 1 {
			return "same_a", "same_b"
		}
		return "same_b", "same_a"
	}
	if pair%2 == 1 {
		return "baseline", "candidate"
	}
	return "candidate", "baseline"
}

func tt024AARunArm(t *testing.T, phase string, pair int, side string, index *materializedTextIndex, values []interface{}) tt024AAArmResult {
	t.Helper()
	var strategy tt024AAIndexStrategy = tt024AAReferenceUpdate
	if phase == "candidate" && side == "candidate" {
		strategy = tt024AACandidateUpdate
	}
	row := len(values) / 2
	current := values[row]
	runtime.GC()
	previousGCPercent := debug.SetGCPercent(-1)
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	for update := 0; update < tt024AAUpdateCount; update++ {
		next := tt024AANextValue(update)
		strategy(index, row, current, next)
		current = next
	}
	elapsed := time.Since(started)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	debug.SetGCPercent(previousGCPercent)
	values[row] = current
	result := tt024AAArmResult{
		phase: phase, pair: pair, side: side,
		nsPerOp:     float64(elapsed.Nanoseconds()) / float64(tt024AAUpdateCount),
		bytesPerOp:  (after.TotalAlloc - before.TotalAlloc) / tt024AAUpdateCount,
		allocsPerOp: (after.Mallocs - before.Mallocs) / tt024AAUpdateCount,
	}
	t.Logf("TT024_AA arm phase=%s pair=%d side=%s ns/op=%.2f B/op=%d allocs/op=%d", result.phase, result.pair, result.side, result.nsPerOp, result.bytesPerOp, result.allocsPerOp)
	return result
}

func tt024AACheckPairParity(t *testing.T, pair int, first *materializedTextIndex, firstValues []interface{}, second *materializedTextIndex, secondValues []interface{}) {
	t.Helper()
	firstCold := tt024AARebuildIndex(firstValues)
	secondCold := tt024AARebuildIndex(secondValues)
	if !reflect.DeepEqual(first, firstCold) {
		t.Fatalf("pair %d first index differs from cold rebuild", pair)
	}
	if !reflect.DeepEqual(second, secondCold) {
		t.Fatalf("pair %d second index differs from cold rebuild", pair)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("pair %d update arms differ exactly", pair)
	}
}

func tt024AAEvaluateControl(results []tt024AAArmResult) []string {
	pairs, reasons := tt024AAPairMap(results, "same_a", "same_b")
	if len(reasons) != 0 {
		return reasons
	}
	first := make([]float64, 0, tt024AAPairCount)
	second := make([]float64, 0, tt024AAPairCount)
	ratios := make([]float64, 0, tt024AAPairCount)
	var expectedBytes, expectedAllocs uint64
	resourceSet := false
	for pair := 1; pair <= tt024AAPairCount; pair++ {
		sides := pairs[pair]
		a, b := sides["same_a"], sides["same_b"]
		first = append(first, a.nsPerOp)
		second = append(second, b.nsPerOp)
		ratios = append(ratios, a.nsPerOp/b.nsPerOp)
		for _, arm := range []tt024AAArmResult{a, b} {
			if !resourceSet {
				expectedBytes, expectedAllocs, resourceSet = arm.bytesPerOp, arm.allocsPerOp, true
			} else if arm.bytesPerOp != expectedBytes || arm.allocsPerOp != expectedAllocs {
				return []string{fmt.Sprintf("control resources differ: expected %d B/op %d allocs/op, saw %d B/op %d allocs/op", expectedBytes, expectedAllocs, arm.bytesPerOp, arm.allocsPerOp)}
			}
		}
	}
	if tt024AASpreadPercent(first) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("same_a spread %.2f%% exceeds 5%%", tt024AASpreadPercent(first)))
	}
	if tt024AASpreadPercent(second) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("same_b spread %.2f%% exceeds 5%%", tt024AASpreadPercent(second)))
	}
	if tt024AASpreadPercent(ratios) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("paired ratio spread %.2f%% exceeds 5%%", tt024AASpreadPercent(ratios)))
	}
	medianRatio := tt024AAMedian(append([]float64(nil), ratios...))
	if medianRatio < 0.95 || medianRatio > 1.05 {
		reasons = append(reasons, fmt.Sprintf("median same-source ratio %.4f is outside 5%% of 1.0", medianRatio))
	}
	return reasons
}

func tt024AAEvaluateCandidate(results []tt024AAArmResult) []string {
	pairs, reasons := tt024AAPairMap(results, "baseline", "candidate")
	if len(reasons) != 0 {
		return reasons
	}
	baselineTimes := make([]float64, 0, tt024AAPairCount)
	candidateTimes := make([]float64, 0, tt024AAPairCount)
	ratios := make([]float64, 0, tt024AAPairCount)
	baselineBytes := make([]float64, 0, tt024AAPairCount)
	candidateBytes := make([]float64, 0, tt024AAPairCount)
	baselineAllocs := make([]float64, 0, tt024AAPairCount)
	candidateAllocs := make([]float64, 0, tt024AAPairCount)
	for pair := 1; pair <= tt024AAPairCount; pair++ {
		baseline, candidate := pairs[pair]["baseline"], pairs[pair]["candidate"]
		baselineTimes = append(baselineTimes, baseline.nsPerOp)
		candidateTimes = append(candidateTimes, candidate.nsPerOp)
		ratios = append(ratios, candidate.nsPerOp/baseline.nsPerOp)
		baselineBytes = append(baselineBytes, float64(baseline.bytesPerOp))
		candidateBytes = append(candidateBytes, float64(candidate.bytesPerOp))
		baselineAllocs = append(baselineAllocs, float64(baseline.allocsPerOp))
		candidateAllocs = append(candidateAllocs, float64(candidate.allocsPerOp))
	}
	if tt024AASpreadPercent(baselineTimes) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("baseline spread %.2f%% exceeds 5%%", tt024AASpreadPercent(baselineTimes)))
	}
	if tt024AASpreadPercent(candidateTimes) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("candidate spread %.2f%% exceeds 5%%", tt024AASpreadPercent(candidateTimes)))
	}
	if tt024AASpreadPercent(ratios) > tt024AAMaxSpreadPercent {
		reasons = append(reasons, fmt.Sprintf("candidate paired-ratio spread %.2f%% exceeds 5%%", tt024AASpreadPercent(ratios)))
	}
	medianRatio := tt024AAMedian(append([]float64(nil), ratios...))
	if medianRatio > 0.90 {
		reasons = append(reasons, fmt.Sprintf("candidate median ratio %.4f does not meet 10%% speedup", medianRatio))
	}
	if tt024AAMedian(append([]float64(nil), candidateBytes...)) > tt024AAMedian(append([]float64(nil), baselineBytes...)) {
		reasons = append(reasons, "candidate median B/op exceeds baseline")
	}
	if tt024AAMedian(append([]float64(nil), candidateAllocs...)) > tt024AAMedian(append([]float64(nil), baselineAllocs...)) {
		reasons = append(reasons, "candidate median allocs/op exceeds baseline")
	}
	return reasons
}

func tt024AAPairMap(results []tt024AAArmResult, firstSide, secondSide string) (map[int]map[string]tt024AAArmResult, []string) {
	pairs := make(map[int]map[string]tt024AAArmResult, tt024AAPairCount)
	for _, result := range results {
		if result.pair < 1 || result.pair > tt024AAPairCount || result.side != firstSide && result.side != secondSide {
			return nil, []string{fmt.Sprintf("unexpected pair or side: pair=%d side=%s", result.pair, result.side)}
		}
		pair := pairs[result.pair]
		if pair == nil {
			pair = make(map[string]tt024AAArmResult, 2)
			pairs[result.pair] = pair
		}
		if _, exists := pair[result.side]; exists {
			return nil, []string{fmt.Sprintf("duplicate %s arm in pair %d", result.side, result.pair)}
		}
		if !isFinitePositive(result.nsPerOp) {
			return nil, []string{fmt.Sprintf("invalid ns/op in pair %d side %s", result.pair, result.side)}
		}
		pair[result.side] = result
	}
	if len(results) != tt024AAPairCount*2 {
		return nil, []string{fmt.Sprintf("expected %d arm records, got %d", tt024AAPairCount*2, len(results))}
	}
	for pairNumber := 1; pairNumber <= tt024AAPairCount; pairNumber++ {
		pair := pairs[pairNumber]
		if pair == nil || len(pair) != 2 {
			return nil, []string{fmt.Sprintf("pair %d is incomplete", pairNumber)}
		}
	}
	return pairs, nil
}

func isFinitePositive(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}
