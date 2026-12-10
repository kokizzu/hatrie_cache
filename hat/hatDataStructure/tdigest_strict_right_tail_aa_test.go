package hatDataStructure

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	tdigestStrictRightTailAALogicalCPUs = 32
	tdigestStrictRightTailAALoadLimit   = 8.0
	tdigestStrictRightTailAAPairs       = 8
)

const tdigestStrictRightTailAACompression uint32 = 100

type tdigestStrictRightTailAAImplementation uint8

const (
	tdigestStrictRightTailAAReference tdigestStrictRightTailAAImplementation = iota
	tdigestStrictRightTailAAProduction
	tdigestStrictRightTailAACandidate
)

func (implementation tdigestStrictRightTailAAImplementation) String() string {
	switch implementation {
	case tdigestStrictRightTailAAReference:
		return "reference"
	case tdigestStrictRightTailAAProduction:
		return "production"
	case tdigestStrictRightTailAACandidate:
		return "candidate"
	default:
		return "unknown"
	}
}

type tdigestStrictRightTailAAWorkload struct {
	name     string
	values   []float64
	repeated bool
}

type tdigestStrictRightTailAAState struct {
	digest   TDigest
	estimate QuantileEstimate
}

type tdigestStrictRightTailAAArm struct {
	nsPerOp     float64
	bytesPerOp  int64
	allocsPerOp int64
	duration    time.Duration
	state       tdigestStrictRightTailAAState
}

func TestTDigestStrictRightTailAAHarness(t *testing.T) {
	testTDigestStrictRightTailAAHostGateParser(t)

	workloads := tdigestStrictRightTailAAWorkloads()
	if len(workloads) != 5 {
		t.Fatalf("workload count = %d, want 5", len(workloads))
	}
	for _, workload := range workloads {
		if len(workload.values) != 10_000 {
			t.Errorf("%s input count = %d, want 10000", workload.name, len(workload.values))
		}
	}
	if !workloads[4].repeated {
		t.Fatal("CH-040-shaped workload must call Add and estimate after every value")
	}
	for index, value := range workloads[4].values[:9_900] {
		if value != float64((index*37)%1_000) {
			t.Fatalf("CH-040 prefix value[%d] = %v, want %d", index, value, (index*37)%1_000)
		}
	}
	for index, value := range workloads[4].values[9_900:] {
		want := float64(1_000 + index*100)
		if value != want {
			t.Fatalf("CH-040 tail value[%d] = %v, want %v", index, value, want)
		}
	}

	for _, workload := range workloads {
		t.Run(workload.name, func(t *testing.T) {
			reference := runTDigestStrictRightTailAA(workload, tdigestStrictRightTailAAReference)
			for _, implementation := range []tdigestStrictRightTailAAImplementation{
				tdigestStrictRightTailAAProduction,
				tdigestStrictRightTailAACandidate,
			} {
				got := runTDigestStrictRightTailAA(workload, implementation)
				if got.estimate != reference.estimate {
					t.Errorf("%s estimate = %#v, reference = %#v", implementation, got.estimate, reference.estimate)
				}
				if !reflect.DeepEqual(got.digest.Snapshot(), reference.digest.Snapshot()) {
					t.Errorf("%s snapshot differs from reference", implementation)
				}
			}
		})
	}
}

func TestTDigestStrictRightTailAA(t *testing.T) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("A/A calibration requires GOMAXPROCS=1, got %d", runtime.GOMAXPROCS(0))
	}
	eligible, detail := readTDigestStrictRightTailAAHostGate()
	t.Logf("TDIGEST_STRICT_RIGHT_TAIL_AA_HOST_GATE phase=start %s", detail)
	if !eligible {
		t.Skipf("A/A calibration deferred: initial host gate failed: %s", detail)
	}

	workloads := tdigestStrictRightTailAAWorkloads()
	allStable := true
	allComplete := true
	for _, workload := range workloads {
		t.Run(workload.name, func(t *testing.T) {
			reference := runTDigestStrictRightTailAA(workload, tdigestStrictRightTailAAReference)
			armSamples := map[tdigestStrictRightTailAAImplementation][]tdigestStrictRightTailAAArm{
				tdigestStrictRightTailAAReference:  make([]tdigestStrictRightTailAAArm, tdigestStrictRightTailAAPairs),
				tdigestStrictRightTailAAProduction: make([]tdigestStrictRightTailAAArm, tdigestStrictRightTailAAPairs),
			}
			pairedRatios := make([]float64, tdigestStrictRightTailAAPairs)

			for pair := 0; pair < tdigestStrictRightTailAAPairs; pair++ {
				eligible, detail := readTDigestStrictRightTailAAHostGate()
				t.Logf("TDIGEST_STRICT_RIGHT_TAIL_AA_HOST_GATE workload=%s pair=%02d %s", workload.name, pair+1, detail)
				if !eligible {
					allComplete = false
					t.Skipf("A/A calibration deferred before pair %d for %s: host gate failed: %s", pair+1, workload.name, detail)
				}

				order := [2]tdigestStrictRightTailAAImplementation{
					tdigestStrictRightTailAAReference,
					tdigestStrictRightTailAAProduction,
				}
				if pair%2 == 1 {
					order = [2]tdigestStrictRightTailAAImplementation{
						tdigestStrictRightTailAAProduction,
						tdigestStrictRightTailAAReference,
					}
				}
				for _, implementation := range order {
					arm := benchmarkTDigestStrictRightTailAA(workload, implementation)
					if arm.duration < 2*time.Second-100*time.Millisecond {
						t.Fatalf("%s pair %d arm duration = %s, want a two-second sample", implementation, pair+1, arm.duration)
					}
					if arm.state.estimate != reference.estimate {
						t.Fatalf("%s pair %d estimate differs from exact reference: got %#v want %#v", implementation, pair+1, arm.state.estimate, reference.estimate)
					}
					if !reflect.DeepEqual(arm.state.digest.Snapshot(), reference.digest.Snapshot()) {
						t.Fatalf("%s pair %d snapshot differs from exact reference", implementation, pair+1)
					}
					armSamples[implementation][pair] = arm
				}
				referenceNs := armSamples[tdigestStrictRightTailAAReference][pair].nsPerOp
				productionNs := armSamples[tdigestStrictRightTailAAProduction][pair].nsPerOp
				pairedRatios[pair] = referenceNs / productionNs
				t.Logf("TDIGEST_STRICT_RIGHT_TAIL_AA_PAIR workload=%s pair=%02d order=%s/%s reference_ns_op=%.0f production_ns_op=%.0f reference_elapsed=%s production_elapsed=%s",
					workload.name, pair+1, order[0], order[1], referenceNs, productionNs,
					armSamples[tdigestStrictRightTailAAReference][pair].duration,
					armSamples[tdigestStrictRightTailAAProduction][pair].duration)
			}

			referenceSamples := armSamples[tdigestStrictRightTailAAReference]
			productionSamples := armSamples[tdigestStrictRightTailAAProduction]
			referenceNs := tdigestStrictRightTailAAArmTimes(referenceSamples)
			productionNs := tdigestStrictRightTailAAArmTimes(productionSamples)
			referenceSpread := tdigestStrictRightTailAASpread(referenceNs)
			productionSpread := tdigestStrictRightTailAASpread(productionNs)
			pairedSpread := tdigestStrictRightTailAASpread(pairedRatios)
			memoryStable := tdigestStrictRightTailAAMemoryStable(referenceSamples) &&
				tdigestStrictRightTailAAMemoryStable(productionSamples) &&
				pairedMemoryEqual(referenceSamples, productionSamples)
			stable := referenceSpread <= 5 && productionSpread <= 5 && pairedSpread <= 5 && memoryStable
			allStable = allStable && stable
			t.Logf("TDIGEST_STRICT_RIGHT_TAIL_AA_RESULT workload=%s reference_ns_op=%v production_ns_op=%v reference_spread_pct=%.3f production_spread_pct=%.3f paired_ratios=%v paired_spread_pct=%.3f reference_bytes_allocs=%v/%v production_bytes_allocs=%v/%v memory_stable=%t stable_within_5_pct=%t",
				workload.name, referenceNs, productionNs, referenceSpread, productionSpread, pairedRatios, pairedSpread,
				tdigestStrictRightTailAABytes(referenceSamples), tdigestStrictRightTailAAAllocs(referenceSamples),
				tdigestStrictRightTailAABytes(productionSamples), tdigestStrictRightTailAAAllocs(productionSamples), memoryStable, stable)
		})
		if !allComplete {
			t.Skip("host gate failed during A/A; remaining workload cells were not run")
		}
	}
	if !allComplete {
		t.Skip("A/A controls were incomplete because a host gate failed; candidate timing remains closed")
	}
	if !allStable {
		t.Skip("unchanged-source controls were not all stable within 5%; candidate timing remains closed")
	}
	t.Log("all unchanged-source controls stable within 5%; candidate timing may be considered separately")
}

func tdigestStrictRightTailAAWorkloads() []tdigestStrictRightTailAAWorkload {
	const size = 10_000
	ascending := make([]float64, size)
	descending := make([]float64, size)
	equal := make([]float64, size)
	mixed := make([]float64, size)
	for index := 0; index < size; index++ {
		ascending[index] = float64(index + 1)
		descending[index] = float64(size - index)
		equal[index] = 5.5
	}
	random := rand.New(rand.NewSource(20261210))
	for index := range mixed {
		mixed[index] = float64(random.Intn(801) - 400)
	}
	ch040 := make([]float64, size)
	for index := 0; index < 9_900; index++ {
		ch040[index] = float64((index * 37) % 1_000)
	}
	for index := 0; index < 100; index++ {
		ch040[9_900+index] = float64(1_000 + index*100)
	}
	return []tdigestStrictRightTailAAWorkload{
		{name: "ascending-batch", values: ascending},
		{name: "descending-batch", values: descending},
		{name: "equal-batch", values: equal},
		{name: "deterministic-mixed-batch", values: mixed},
		{name: "ch040-repeated-add", values: ch040, repeated: true},
	}
}

func runTDigestStrictRightTailAA(workload tdigestStrictRightTailAAWorkload, implementation tdigestStrictRightTailAAImplementation) tdigestStrictRightTailAAState {
	digest := TDigest{compression: tdigestStrictRightTailAACompression}
	var estimate QuantileEstimate
	if workload.repeated {
		switch implementation {
		case tdigestStrictRightTailAAReference:
			estimate = tdigestStrictRightTailAARepeatedReference(&digest, workload.values)
		case tdigestStrictRightTailAAProduction:
			estimate = tdigestStrictRightTailAARepeatedProduction(&digest, workload.values)
		case tdigestStrictRightTailAACandidate:
			estimate = tdigestStrictRightTailAARepeatedCandidate(&digest, workload.values)
		default:
			panic("unknown TDigest A/A implementation")
		}
		return tdigestStrictRightTailAAState{digest: digest, estimate: estimate}
	}

	switch implementation {
	case tdigestStrictRightTailAAReference:
		if digest.compression != 0 && validTDigestSlice(workload.values) {
			for _, value := range workload.values {
				tdigestAddValidReference(&digest, value)
			}
		}
		estimate, _ = digest.Estimate(0.5)
	case tdigestStrictRightTailAAProduction:
		estimate = digest.AddValidBatch(workload.values)
	case tdigestStrictRightTailAACandidate:
		if digest.compression != 0 && validTDigestSlice(workload.values) {
			for _, value := range workload.values {
				tdigestAddValidRightTailCandidate(&digest, value)
			}
		}
		estimate, _ = digest.Estimate(0.5)
	default:
		panic("unknown TDigest A/A implementation")
	}
	return tdigestStrictRightTailAAState{digest: digest, estimate: estimate}
}

func tdigestStrictRightTailAARepeatedReference(digest *TDigest, values []float64) QuantileEstimate {
	var estimate QuantileEstimate
	for _, value := range values {
		if digest.compression != 0 && validTDigestValues(value) {
			tdigestAddValidReference(digest, value)
			estimate, _ = digest.Estimate(0.5)
		} else {
			estimate = QuantileEstimate{}
		}
	}
	return estimate
}

func tdigestStrictRightTailAARepeatedProduction(digest *TDigest, values []float64) QuantileEstimate {
	var estimate QuantileEstimate
	for _, value := range values {
		estimate = digest.Add(value)
	}
	return estimate
}

func tdigestStrictRightTailAARepeatedCandidate(digest *TDigest, values []float64) QuantileEstimate {
	var estimate QuantileEstimate
	for _, value := range values {
		if digest.compression != 0 && validTDigestValues(value) {
			tdigestAddValidRightTailCandidate(digest, value)
			estimate, _ = digest.Estimate(0.5)
		} else {
			estimate = QuantileEstimate{}
		}
	}
	return estimate
}

func benchmarkTDigestStrictRightTailAA(workload tdigestStrictRightTailAAWorkload, implementation tdigestStrictRightTailAAImplementation) tdigestStrictRightTailAAArm {
	var state tdigestStrictRightTailAAState
	result := testing.Benchmark(func(benchmark *testing.B) {
		benchmark.ReportAllocs()
		for operation := 0; operation < benchmark.N; operation++ {
			state = runTDigestStrictRightTailAA(workload, implementation)
		}
	})
	if result.N < 1 {
		panic("TDigest A/A benchmark ran no operations")
	}
	return tdigestStrictRightTailAAArm{
		nsPerOp:     float64(result.NsPerOp()),
		bytesPerOp:  int64(result.MemBytes / uint64(result.N)),
		allocsPerOp: int64(result.MemAllocs / uint64(result.N)),
		duration:    result.T,
		state:       state,
	}
}

func readTDigestStrictRightTailAAHostGate() (bool, string) {
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return false, fmt.Sprintf("cannot read /proc/loadavg: %v", err)
	}
	return parseTDigestStrictRightTailAAHostGate(string(data), runtime.NumCPU())
}

func parseTDigestStrictRightTailAAHostGate(loadavg string, logicalCPUs int) (bool, string) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return false, fmt.Sprintf("malformed /proc/loadavg: %q", loadavg)
	}
	loads := make([]float64, 3)
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return false, fmt.Sprintf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return false, fmt.Sprintf("invalid runnable count %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		return false, fmt.Sprintf("invalid runnable count %q", fields[3])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || total < 1 || runnable > total {
		return false, fmt.Sprintf("invalid runnable total %q", fields[3])
	}
	eligible := logicalCPUs == tdigestStrictRightTailAALogicalCPUs &&
		loads[0] <= tdigestStrictRightTailAALoadLimit &&
		loads[1] <= tdigestStrictRightTailAALoadLimit &&
		loads[2] <= tdigestStrictRightTailAALoadLimit &&
		float64(runnable) <= tdigestStrictRightTailAALoadLimit
	return eligible, fmt.Sprintf("logical_cpus=%d load1=%.2f load5=%.2f load15=%.2f runnable=%d limit=8/8",
		logicalCPUs, loads[0], loads[1], loads[2], runnable)
}

func testTDigestStrictRightTailAAHostGateParser(t *testing.T) {
	t.Helper()
	cases := []struct {
		name        string
		loadavg     string
		logicalCPUs int
		want        bool
	}{
		{name: "inclusive limit", loadavg: "8.00 8.00 8.00 8/100 1", logicalCPUs: 32, want: true},
		{name: "load1 above limit", loadavg: "8.01 1.00 1.00 1/100 1", logicalCPUs: 32},
		{name: "load5 above limit", loadavg: "1.00 8.01 1.00 1/100 1", logicalCPUs: 32},
		{name: "load15 above limit", loadavg: "1.00 1.00 8.01 1/100 1", logicalCPUs: 32},
		{name: "runnable above limit", loadavg: "1.00 1.00 1.00 9/100 1", logicalCPUs: 32},
		{name: "cpu count mismatch", loadavg: "1.00 1.00 1.00 1/100 1", logicalCPUs: 16},
		{name: "malformed fields", loadavg: "1.00 1.00", logicalCPUs: 32},
		{name: "malformed load", loadavg: "NaN 1.00 1.00 1/100 1", logicalCPUs: 32},
		{name: "malformed runnable", loadavg: "1.00 1.00 1.00 1/x 1", logicalCPUs: 32},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			got, _ := parseTDigestStrictRightTailAAHostGate(testCase.loadavg, testCase.logicalCPUs)
			if got != testCase.want {
				t.Fatalf("gate = %t, want %t", got, testCase.want)
			}
		})
	}
}

func tdigestStrictRightTailAAArmTimes(arms []tdigestStrictRightTailAAArm) []float64 {
	times := make([]float64, len(arms))
	for index, arm := range arms {
		times[index] = arm.nsPerOp
	}
	return times
}

func tdigestStrictRightTailAASpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	for _, value := range values[1:] {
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
	if minimum <= 0 || math.IsNaN(minimum) || math.IsInf(minimum, 0) {
		return math.Inf(1)
	}
	return (maximum/minimum - 1) * 100
}

func tdigestStrictRightTailAAMemoryStable(arms []tdigestStrictRightTailAAArm) bool {
	if len(arms) == 0 {
		return false
	}
	for _, arm := range arms[1:] {
		if arm.bytesPerOp != arms[0].bytesPerOp || arm.allocsPerOp != arms[0].allocsPerOp {
			return false
		}
	}
	return true
}

func pairedMemoryEqual(reference, production []tdigestStrictRightTailAAArm) bool {
	if len(reference) == 0 || len(reference) != len(production) {
		return false
	}
	for index := range reference {
		if reference[index].bytesPerOp != production[index].bytesPerOp || reference[index].allocsPerOp != production[index].allocsPerOp {
			return false
		}
	}
	return true
}

func tdigestStrictRightTailAABytes(arms []tdigestStrictRightTailAAArm) []int64 {
	values := make([]int64, len(arms))
	for index, arm := range arms {
		values[index] = arm.bytesPerOp
	}
	return values
}

func tdigestStrictRightTailAAAllocs(arms []tdigestStrictRightTailAAArm) []int64 {
	values := make([]int64, len(arms))
	for index, arm := range arms {
		values[index] = arm.allocsPerOp
	}
	return values
}
