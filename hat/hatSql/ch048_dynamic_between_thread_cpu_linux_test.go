package hatSql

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
	ch048DynamicBetweenThreadCPUPairCount = 8
	ch048DynamicBetweenThreadCPUMaxSpread = 5.0
	ch048DynamicBetweenThreadCPUPhaseEnv  = "HATRIE_CH048_DYNAMIC_BETWEEN_THREAD_CPU_PHASE"
)

var ch048DynamicBetweenThreadCPUQueryCounts = map[int]int{256: 4096, 4096: 256}

type ch048DynamicBetweenThreadCPUHostSample struct {
	loadText string
	runnable int
	cpus     int
}

type ch048DynamicBetweenThreadCPUArmResult struct {
	rows             int
	pair             int
	side             string
	threadCPUNSPerOp float64
	wallNSPerOp      float64
	bytesPerOp       uint64
	allocsPerOp      uint64
}

func TestCH048DynamicBetweenThreadCPUCalibration(t *testing.T) {
	if os.Getenv(ch048DynamicBetweenThreadCPUPhaseEnv) == "" {
		t.Skip("thread-CPU calibration is opt-in through the host-gated Make target")
	}
	if got := os.Getenv(ch048DynamicBetweenThreadCPUPhaseEnv); got != "full" {
		t.Fatalf("unsupported calibration phase %q", got)
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)

	if !ch048DynamicBetweenThreadCPURequireHostGate(t, "control", "setup", 0) {
		t.Log("CH048_THREAD_CPU_CONTROL=DEFER")
		return
	}
	control, complete := ch048DynamicBetweenThreadCPURunPhase(t, "control")
	if !complete {
		t.Log("CH048_THREAD_CPU_CONTROL=DEFER")
		return
	}
	if failures := ch048DynamicBetweenThreadCPUControlFailures(control); len(failures) != 0 {
		t.Fatalf("CH-048 thread-CPU A/A control rejected: %s", strings.Join(failures, "; "))
	}
	t.Log("CH048_THREAD_CPU_CONTROL=PASS")

	if !ch048DynamicBetweenThreadCPURequireHostGate(t, "candidate", "setup", 0) {
		t.Log("CH048_THREAD_CPU_CANDIDATE=DEFER")
		return
	}
	candidate, complete := ch048DynamicBetweenThreadCPURunPhase(t, "candidate")
	if !complete {
		t.Log("CH048_THREAD_CPU_CANDIDATE=DEFER")
		return
	}
	if failures := ch048DynamicBetweenThreadCPUComparisonFailures(candidate); len(failures) != 0 {
		t.Fatalf("CH-048 thread-CPU candidate rejected: %s", strings.Join(failures, "; "))
	}
	t.Log("CH048_THREAD_CPU_CANDIDATE=PASS")
}

func ch048DynamicBetweenThreadCPURunPhase(
	t *testing.T,
	phase string,
) ([]ch048DynamicBetweenThreadCPUArmResult, bool) {
	t.Helper()
	results := make([]ch048DynamicBetweenThreadCPUArmResult, 0, 32)
	for _, rows := range []int{256, 4096} {
		batch, sourceRows := newCH048DynamicBetweenFixture(rows)
		query, err := parseSQLQueryParameters(ch048DynamicBetweenQuery, nil)
		if err != nil {
			t.Fatalf("parse query for %d-row fixture: %v", rows, err)
		}
		rowResolver := ch048DynamicBetweenRowResolver{rows: sourceRows}
		hybridResolver := ch048DynamicBetweenHybridResolver{
			ch048DynamicBetweenRowResolver: rowResolver,
			batch:                          batch,
		}
		want, err := ch048RunDynamicBetweenQuery(query, rowResolver)
		if err != nil {
			t.Fatalf("row-only query for %d rows: %v", rows, err)
		}
		if phase == "candidate" {
			got, err := ch048CheckColumnarCandidate(query, hybridResolver)
			if err != nil {
				t.Fatalf("hybrid query for %d rows: %v", rows, err)
			}
			if !reflect.DeepEqual(got.Columns, want.Columns) || !reflect.DeepEqual(got.Rows, want.Rows) {
				t.Fatalf("candidate parity failed before timing for %d rows", rows)
			}
		}

		first, second := ch048DynamicBetweenThreadCPUPairSides(phase, 1)
		resources := make(map[string][2]uint64, 2)
		for _, side := range []string{first, second} {
			if !ch048DynamicBetweenThreadCPURequireHostGate(t, phase, "resource", 1) {
				return results, false
			}
			resolver := ch048DynamicBetweenThreadCPUResolver(phase, side, rowResolver, hybridResolver)
			bench := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for iteration := 0; iteration < b.N; iteration++ {
					got, runErr := ch048RunDynamicBetweenQuery(query, resolver)
					if runErr != nil {
						b.Fatal(runErr)
					}
					if iteration == 0 && (!reflect.DeepEqual(got.Columns, want.Columns) || !reflect.DeepEqual(got.Rows, want.Rows)) {
						b.Fatal("resource-check query result differed from row-only expectation")
					}
					ch048BetweenBenchmarkSink = len(got.Rows)
				}
			})
			resources[side] = [2]uint64{uint64(bench.AllocedBytesPerOp()), uint64(bench.AllocsPerOp())}
		}

		for pair := 1; pair <= ch048DynamicBetweenThreadCPUPairCount; pair++ {
			if !ch048DynamicBetweenThreadCPURequireHostGate(t, phase, "pair", pair) {
				return results, false
			}
			first, second = ch048DynamicBetweenThreadCPUPairSides(phase, pair)
			for _, side := range []string{first, second} {
				resolver := ch048DynamicBetweenThreadCPUResolver(phase, side, rowResolver, hybridResolver)
				resource := resources[side]
				measured := ch048DynamicBetweenThreadCPUMeasureArm(
					t, query, resolver, want, rows, pair, side,
					ch048DynamicBetweenThreadCPUQueryCounts[rows], resource[0], resource[1],
				)
				results = append(results, measured)
				t.Logf(
					"CH048_THREAD_CPU_SAMPLE phase=%s rows=%d pair=%02d side=%s cpu_ns/op=%.0f wall_ns/op=%.0f B/op=%d allocs/op=%d",
					phase, rows, pair, side, measured.threadCPUNSPerOp, measured.wallNSPerOp,
					measured.bytesPerOp, measured.allocsPerOp,
				)
			}
		}
	}
	return results, true
}

func ch048DynamicBetweenThreadCPUResolver(
	phase string,
	side string,
	rowResolver ch048DynamicBetweenRowResolver,
	hybridResolver ch048DynamicBetweenHybridResolver,
) SQLSourceResolver {
	if phase == "candidate" && side == "candidate" {
		return hybridResolver
	}
	return rowResolver
}

func ch048DynamicBetweenThreadCPUMeasureArm(
	t *testing.T,
	query *sqlQuery,
	resolver SQLSourceResolver,
	want SQLQueryResult,
	rows int,
	pair int,
	side string,
	queries int,
	bytesPerOp uint64,
	allocsPerOp uint64,
) ch048DynamicBetweenThreadCPUArmResult {
	t.Helper()
	warm, err := ch048RunDynamicBetweenQuery(query, resolver)
	if err != nil {
		t.Fatalf("warmup query (%d rows, %s): %v", rows, side, err)
	}
	if !reflect.DeepEqual(warm.Columns, want.Columns) || !reflect.DeepEqual(warm.Rows, want.Rows) {
		t.Fatalf("query result differs before timing (%d rows, %s)", rows, side)
	}
	startCPU, err := ch048DynamicBetweenThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	startWall := time.Now()
	var last SQLQueryResult
	for iteration := 0; iteration < queries; iteration++ {
		last, err = ch048RunDynamicBetweenQuery(query, resolver)
		if err != nil {
			t.Fatalf("timed query (%d rows, %s): %v", rows, side, err)
		}
		ch048BetweenBenchmarkSink = len(last.Rows)
	}
	wallElapsed := time.Since(startWall)
	endCPU, err := ch048DynamicBetweenThreadCPURead()
	if err != nil {
		t.Fatal(err)
	}
	cpuElapsed, err := ch048DynamicBetweenThreadCPUElapsedNS(startCPU, endCPU)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(last.Columns, want.Columns) || !reflect.DeepEqual(last.Rows, want.Rows) {
		t.Fatalf("query result differs after timing (%d rows, %s)", rows, side)
	}
	return ch048DynamicBetweenThreadCPUArmResult{
		rows: rows, pair: pair, side: side,
		threadCPUNSPerOp: float64(cpuElapsed) / float64(queries),
		wallNSPerOp:      float64(wallElapsed.Nanoseconds()) / float64(queries),
		bytesPerOp:       bytesPerOp,
		allocsPerOp:      allocsPerOp,
	}
}

func ch048DynamicBetweenThreadCPUPairSides(phase string, pair int) (string, string) {
	first, second := "same_a", "same_b"
	if phase == "candidate" {
		first, second = "baseline", "candidate"
	}
	if pair%2 == 0 {
		first, second = second, first
	}
	return first, second
}

func ch048DynamicBetweenThreadCPURead() (syscall.Rusage, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_THREAD, &usage); err != nil {
		return syscall.Rusage{}, fmt.Errorf("read RUSAGE_THREAD: %w", err)
	}
	return usage, nil
}

func ch048DynamicBetweenThreadCPUElapsedNS(start, end syscall.Rusage) (uint64, error) {
	startNS, err := ch048DynamicBetweenThreadCPUTotalNS(start)
	if err != nil {
		return 0, fmt.Errorf("invalid starting thread CPU usage: %w", err)
	}
	endNS, err := ch048DynamicBetweenThreadCPUTotalNS(end)
	if err != nil {
		return 0, fmt.Errorf("invalid ending thread CPU usage: %w", err)
	}
	if endNS < startNS {
		return 0, fmt.Errorf("thread CPU counter decreased from %d to %d ns", startNS, endNS)
	}
	return uint64(endNS - startNS), nil
}

func ch048DynamicBetweenThreadCPUTotalNS(usage syscall.Rusage) (int64, error) {
	userNS, err := ch048DynamicBetweenThreadCPUTimevalNS(usage.Utime)
	if err != nil {
		return 0, fmt.Errorf("user time: %w", err)
	}
	systemNS, err := ch048DynamicBetweenThreadCPUTimevalNS(usage.Stime)
	if err != nil {
		return 0, fmt.Errorf("system time: %w", err)
	}
	return userNS + systemNS, nil
}

func ch048DynamicBetweenThreadCPUTimevalNS(value syscall.Timeval) (int64, error) {
	if value.Sec < 0 || value.Usec < 0 || value.Usec >= 1_000_000 {
		return 0, fmt.Errorf("invalid timeval %d.%06d", value.Sec, value.Usec)
	}
	return int64(value.Sec)*1_000_000_000 + int64(value.Usec)*1_000, nil
}

func ch048DynamicBetweenThreadCPUInspectHostGate(
	loadavgText string,
	cpus int,
) (ch048DynamicBetweenThreadCPUHostSample, []string, error) {
	fields := strings.Fields(loadavgText)
	if len(fields) < 4 {
		return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("loadavg requires at least four fields")
	}
	loads := make([]float64, 3)
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("invalid runnable field %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable {
		return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("inconsistent runnable field %q", fields[3])
	}
	if cpus < 1 {
		return ch048DynamicBetweenThreadCPUHostSample{}, nil, fmt.Errorf("logical CPU count must be positive")
	}
	sample := ch048DynamicBetweenThreadCPUHostSample{
		loadText: fmt.Sprintf("%g/%g/%g", loads[0], loads[1], loads[2]),
		runnable: runnable,
		cpus:     cpus,
	}
	failures := make([]string, 0, 4)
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

func ch048DynamicBetweenThreadCPUCountOnline(online string) (int, error) {
	parts := strings.Split(strings.TrimSpace(online), ",")
	if len(parts) == 0 || len(parts) == 1 && parts[0] == "" {
		return 0, fmt.Errorf("online CPU list is empty")
	}
	type cpuRange struct{ first, last int }
	ranges := make([]cpuRange, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			return 0, fmt.Errorf("online CPU list contains an empty range")
		}
		bounds := strings.Split(part, "-")
		if len(bounds) > 2 {
			return 0, fmt.Errorf("invalid online CPU range %q", part)
		}
		first, err := strconv.Atoi(bounds[0])
		if err != nil || first < 0 {
			return 0, fmt.Errorf("invalid online CPU index %q", bounds[0])
		}
		last := first
		if len(bounds) == 2 {
			last, err = strconv.Atoi(bounds[1])
			if err != nil || last < first {
				return 0, fmt.Errorf("invalid online CPU range %q", part)
			}
		}
		ranges = append(ranges, cpuRange{first: first, last: last})
	}
	sort.Slice(ranges, func(left, right int) bool {
		return ranges[left].first < ranges[right].first
	})
	count := 0
	previousLast := -1
	maxInt := int(^uint(0) >> 1)
	for _, current := range ranges {
		if current.first <= previousLast {
			return 0, fmt.Errorf("overlapping online CPU range %d-%d", current.first, current.last)
		}
		span := current.last - current.first
		if span == maxInt || span+1 > maxInt-count {
			return 0, fmt.Errorf("online CPU count overflows int")
		}
		count += span + 1
		previousLast = current.last
	}
	return count, nil
}

func ch048DynamicBetweenThreadCPURequireHostGate(t *testing.T, phase, stage string, pair int) bool {
	t.Helper()
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read /proc/loadavg: %v", err)
	}
	onlineCPUs, err := os.ReadFile("/sys/devices/system/cpu/online")
	if err != nil {
		t.Fatalf("read online CPUs: %v", err)
	}
	cpus, err := ch048DynamicBetweenThreadCPUCountOnline(string(onlineCPUs))
	if err != nil {
		t.Fatalf("count online CPUs: %v", err)
	}
	sample, failures, err := ch048DynamicBetweenThreadCPUInspectHostGate(string(loadavg), cpus)
	if err != nil {
		t.Fatalf("inspect host gate: %v", err)
	}
	if len(failures) != 0 {
		t.Logf(
			"CH048_THREAD_CPU_HOST_GATE phase=%s stage=%s pair=%d defer load=%s runnable=%d cpus=%d failed=%s",
			phase, stage, pair, sample.loadText, sample.runnable, sample.cpus, strings.Join(failures, ","),
		)
		return false
	}
	t.Logf(
		"CH048_THREAD_CPU_HOST_GATE phase=%s stage=%s pair=%d pass load=%s runnable=%d cpus=%d",
		phase, stage, pair, sample.loadText, sample.runnable, sample.cpus,
	)
	return true
}

func ch048DynamicBetweenThreadCPUControlFailures(results []ch048DynamicBetweenThreadCPUArmResult) []string {
	return ch048DynamicBetweenThreadCPUFailures(results, false)
}

func ch048DynamicBetweenThreadCPUComparisonFailures(results []ch048DynamicBetweenThreadCPUArmResult) []string {
	return ch048DynamicBetweenThreadCPUFailures(results, true)
}

func ch048DynamicBetweenThreadCPUFailures(results []ch048DynamicBetweenThreadCPUArmResult, candidate bool) []string {
	failures := make([]string, 0)
	for _, rows := range []int{256, 4096} {
		firstSide, secondSide := "same_a", "same_b"
		if candidate {
			firstSide, secondSide = "baseline", "candidate"
		}
		firstCPU, secondCPU := make([]float64, 0, 8), make([]float64, 0, 8)
		firstWall, secondWall := make([]float64, 0, 8), make([]float64, 0, 8)
		cpuRatios, wallRatios := make([]float64, 0, 8), make([]float64, 0, 8)
		for pair := 1; pair <= ch048DynamicBetweenThreadCPUPairCount; pair++ {
			first, firstOK := ch048DynamicBetweenThreadCPUFindArm(results, rows, pair, firstSide)
			second, secondOK := ch048DynamicBetweenThreadCPUFindArm(results, rows, pair, secondSide)
			if !firstOK || !secondOK {
				failures = append(failures, fmt.Sprintf("rows=%d pair=%d missing %s/%s arm", rows, pair, firstSide, secondSide))
				continue
			}
			firstCPU = append(firstCPU, first.threadCPUNSPerOp)
			secondCPU = append(secondCPU, second.threadCPUNSPerOp)
			firstWall = append(firstWall, first.wallNSPerOp)
			secondWall = append(secondWall, second.wallNSPerOp)
			cpuRatios = append(cpuRatios, second.threadCPUNSPerOp/first.threadCPUNSPerOp)
			wallRatios = append(wallRatios, second.wallNSPerOp/first.wallNSPerOp)
			if candidate && (second.bytesPerOp > first.bytesPerOp || second.allocsPerOp > first.allocsPerOp) {
				failures = append(failures, fmt.Sprintf("rows=%d pair=%d candidate resource increase", rows, pair))
			}
			if !candidate && (first.bytesPerOp != second.bytesPerOp || first.allocsPerOp != second.allocsPerOp) {
				failures = append(failures, fmt.Sprintf("rows=%d pair=%d control resource mismatch", rows, pair))
			}
		}
		if len(cpuRatios) != ch048DynamicBetweenThreadCPUPairCount {
			continue
		}
		if ch048DynamicBetweenThreadCPUSpread(firstCPU) > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d %s CPU spread %.2f%% exceeds 5%%", rows, firstSide, ch048DynamicBetweenThreadCPUSpread(firstCPU)))
		}
		if ch048DynamicBetweenThreadCPUSpread(secondCPU) > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d %s CPU spread %.2f%% exceeds 5%%", rows, secondSide, ch048DynamicBetweenThreadCPUSpread(secondCPU)))
		}
		if ch048DynamicBetweenThreadCPUSpread(firstWall) > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d %s wall spread %.2f%% exceeds 5%%", rows, firstSide, ch048DynamicBetweenThreadCPUSpread(firstWall)))
		}
		if ch048DynamicBetweenThreadCPUSpread(secondWall) > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d %s wall spread %.2f%% exceeds 5%%", rows, secondSide, ch048DynamicBetweenThreadCPUSpread(secondWall)))
		}
		cpuRatioSpread := ch048DynamicBetweenThreadCPUSpread(cpuRatios)
		wallRatioSpread := ch048DynamicBetweenThreadCPUSpread(wallRatios)
		if cpuRatioSpread > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d CPU paired-ratio spread %.2f%% exceeds 5%%", rows, cpuRatioSpread))
		}
		if wallRatioSpread > ch048DynamicBetweenThreadCPUMaxSpread {
			failures = append(failures, fmt.Sprintf("rows=%d wall paired-ratio spread %.2f%% exceeds 5%%", rows, wallRatioSpread))
		}
		medianCPU, medianWall := ch048DynamicBetweenThreadCPUMedian(cpuRatios), ch048DynamicBetweenThreadCPUMedian(wallRatios)
		if !candidate {
			if medianCPU < 0.95 || medianCPU > 1.05 {
				failures = append(failures, fmt.Sprintf("rows=%d control CPU median ratio %.4f is outside 0.95-1.05", rows, medianCPU))
			}
			if medianWall < 0.95 || medianWall > 1.05 {
				failures = append(failures, fmt.Sprintf("rows=%d control wall median ratio %.4f is outside 0.95-1.05", rows, medianWall))
			}
		} else {
			if rows == 4096 && medianCPU > 0.95 {
				failures = append(failures, fmt.Sprintf("rows=%d CPU median ratio %.4f misses 5%% gain", rows, medianCPU))
			}
			if rows == 256 && medianCPU > 1.05 {
				failures = append(failures, fmt.Sprintf("rows=%d CPU median ratio %.4f regresses by more than 5%%", rows, medianCPU))
			}
			if medianWall > 1.05 {
				failures = append(failures, fmt.Sprintf("rows=%d wall median ratio %.4f regresses by more than 5%%", rows, medianWall))
			}
		}
	}
	return failures
}

func ch048DynamicBetweenThreadCPUFindArm(
	results []ch048DynamicBetweenThreadCPUArmResult,
	rows int,
	pair int,
	side string,
) (ch048DynamicBetweenThreadCPUArmResult, bool) {
	for _, result := range results {
		if result.rows == rows && result.pair == pair && result.side == side {
			return result, true
		}
	}
	return ch048DynamicBetweenThreadCPUArmResult{}, false
}

func ch048DynamicBetweenThreadCPUSpread(values []float64) float64 {
	if len(values) < 2 {
		return math.Inf(1)
	}
	minimum, maximum := math.Inf(1), math.Inf(-1)
	for _, value := range values {
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return math.Inf(1)
		}
		minimum = math.Min(minimum, value)
		maximum = math.Max(maximum, value)
	}
	return (maximum/minimum - 1) * 100
}

func ch048DynamicBetweenThreadCPUMedian(values []float64) float64 {
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered) == 0 {
		return math.NaN()
	}
	middle := len(ordered) / 2
	if len(ordered)%2 == 1 {
		return ordered[middle]
	}
	return (ordered[middle-1] + ordered[middle]) / 2
}

// Reject a row-vs-row comparison during untimed parity checks. Keep the
// original hybrid resolver in the measured loop.
type ch048ColumnarProbe struct {
	ch048DynamicBetweenHybridResolver
}

func (ch048ColumnarProbe) ResolveSQLSource(string, string) ([]Row, error) {
	return nil, fmt.Errorf("CH-048 candidate used row fallback")
}

func ch048CheckColumnarCandidate(query *sqlQuery, resolver ch048DynamicBetweenHybridResolver) (SQLQueryResult, error) {
	return ch048RunDynamicBetweenQuery(query, ch048ColumnarProbe{resolver})
}

func TestCH048DynamicBetweenThreadCPURejectsRowFallback(t *testing.T) {
	batch, rows := newCH048DynamicBetweenFixture(256)
	resolver := ch048DynamicBetweenHybridResolver{ch048DynamicBetweenRowResolver{rows: rows}, batch}
	for _, example := range []struct {
		bounds   string
		fallback bool
	}{
		{"1 AND 8", false},
		{"src.lower + 1 AND src.upper", true},
	} {
		query, err := parseSQLQueryParameters("FROM CACHE('events') AS src WHERE src.value BETWEEN "+example.bounds+" SELECT src.id", nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = ch048CheckColumnarCandidate(query, resolver)
		if example.fallback {
			if err == nil || !strings.Contains(err.Error(), "row fallback") {
				t.Fatalf("expected row fallback to disqualify candidate, got %v", err)
			}
		} else if err != nil {
			t.Fatalf("columnar query failed: %v", err)
		}
	}
}

func TestCH048DynamicBetweenThreadCPUAccounting(t *testing.T) {
	start := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 1, Usec: 200_000},
		Stime: syscall.Timeval{Usec: 100_000},
	}
	end := syscall.Rusage{
		Utime: syscall.Timeval{Sec: 2, Usec: 50_000},
		Stime: syscall.Timeval{Usec: 250_000},
	}
	got, err := ch048DynamicBetweenThreadCPUElapsedNS(start, end)
	if err != nil {
		t.Fatal(err)
	}
	if got != 1_000_000_000 {
		t.Fatalf("thread CPU delta = %d ns, want 1000000000", got)
	}
	if _, err := ch048DynamicBetweenThreadCPUElapsedNS(end, start); err == nil {
		t.Fatal("decreasing thread CPU counter was accepted")
	}
}

func TestCH048DynamicBetweenThreadCPUScheduleAndHostGate(t *testing.T) {
	if ch048DynamicBetweenThreadCPUPairCount != 8 {
		t.Fatalf("pair count = %d, want 8", ch048DynamicBetweenThreadCPUPairCount)
	}
	if !reflect.DeepEqual(ch048DynamicBetweenThreadCPUQueryCounts, map[int]int{256: 4096, 4096: 256}) {
		t.Fatalf("query counts = %v, want {256:4096, 4096:256}", ch048DynamicBetweenThreadCPUQueryCounts)
	}
	for _, test := range []struct {
		name   string
		online string
		want   int
		bad    bool
	}{
		{name: "all cpus", online: "0-31", want: 32},
		{name: "ranges and singleton", online: "0-3,8,10-11", want: 7},
		{name: "empty", online: "", bad: true},
		{name: "descending range", online: "3-2", bad: true},
		{name: "overlapping ranges", online: "0-3,3-4", bad: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := ch048DynamicBetweenThreadCPUCountOnline(test.online)
			if test.bad {
				if err == nil {
					t.Fatalf("CPU list %q was accepted with count %d", test.online, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("CPU list %q: %v", test.online, err)
			}
			if got != test.want {
				t.Fatalf("CPU list %q count = %d, want %d", test.online, got, test.want)
			}
		})
	}
	for pair := 1; pair <= ch048DynamicBetweenThreadCPUPairCount; pair++ {
		first, second := ch048DynamicBetweenThreadCPUPairSides("control", pair)
		if pair%2 == 1 {
			if first != "same_a" || second != "same_b" {
				t.Fatalf("control pair %d did not start AB: %s/%s", pair, first, second)
			}
		} else if first != "same_b" || second != "same_a" {
			t.Fatalf("control pair %d did not reverse to BA: %s/%s", pair, first, second)
		}
	}

	sample, failures, err := ch048DynamicBetweenThreadCPUInspectHostGate("8 8 8 8/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if sample.runnable != 8 || len(failures) != 0 {
		t.Fatalf("inclusive 8/8 gate rejected: sample=%+v failures=%v", sample, failures)
	}
	_, failures, err = ch048DynamicBetweenThreadCPUInspectHostGate("1 9 1 9/32 100", 32)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(failures, []string{"load5", "runnable"}) {
		t.Fatalf("unexpected host-gate failures: %v", failures)
	}
}

func TestCH048DynamicBetweenThreadCPUControlAndCandidateGates(t *testing.T) {
	control := make([]ch048DynamicBetweenThreadCPUArmResult, 0, 32)
	candidate := make([]ch048DynamicBetweenThreadCPUArmResult, 0, 32)
	for _, rows := range []int{256, 4096} {
		for pair := 1; pair <= ch048DynamicBetweenThreadCPUPairCount; pair++ {
			first, second := ch048DynamicBetweenThreadCPUPairSides("control", pair)
			variation := float64(pair%2) * 1_000
			controlArm := func(side string) ch048DynamicBetweenThreadCPUArmResult {
				return ch048DynamicBetweenThreadCPUArmResult{
					rows: rows, pair: pair, side: side,
					threadCPUNSPerOp: 1_000_000 + variation,
					wallNSPerOp:      3_000_000 + variation,
					bytesPerOp:       64,
					allocsPerOp:      2,
				}
			}
			control = append(control, controlArm(first), controlArm(second))

			first, second = ch048DynamicBetweenThreadCPUPairSides("candidate", pair)
			candidateArm := func(side string) ch048DynamicBetweenThreadCPUArmResult {
				cpu := 1_000_000 + variation
				wall := 3_000_000 + variation
				if side == "candidate" && rows == 4096 {
					cpu = 880_000 + variation
				}
				if side == "candidate" {
					wall = 3_060_000 + variation
				}
				return ch048DynamicBetweenThreadCPUArmResult{
					rows: rows, pair: pair, side: side,
					threadCPUNSPerOp: cpu,
					wallNSPerOp:      wall,
					bytesPerOp:       64,
					allocsPerOp:      2,
				}
			}
			candidate = append(candidate, candidateArm(first), candidateArm(second))
		}
	}
	if failures := ch048DynamicBetweenThreadCPUControlFailures(control); len(failures) != 0 {
		t.Fatalf("stable equal-resource control rejected: %v", failures)
	}
	if failures := ch048DynamicBetweenThreadCPUComparisonFailures(candidate); len(failures) != 0 {
		t.Fatalf("candidate meeting CPU and wall gates rejected: %v", failures)
	}

	unstable := append([]ch048DynamicBetweenThreadCPUArmResult(nil), control...)
	unstable[0].threadCPUNSPerOp *= 1.2
	if failures := ch048DynamicBetweenThreadCPUControlFailures(unstable); len(failures) == 0 {
		t.Fatal("unstable control was accepted")
	}

	byteRegression := append([]ch048DynamicBetweenThreadCPUArmResult(nil), candidate...)
	for index := range byteRegression {
		if byteRegression[index].side == "candidate" {
			byteRegression[index].bytesPerOp++
		}
	}
	if failures := ch048DynamicBetweenThreadCPUComparisonFailures(byteRegression); len(failures) == 0 {
		t.Fatal("candidate byte regression was accepted")
	}

	allocationRegression := append([]ch048DynamicBetweenThreadCPUArmResult(nil), candidate...)
	for index := range allocationRegression {
		if allocationRegression[index].side == "candidate" {
			allocationRegression[index].allocsPerOp++
		}
	}
	if failures := ch048DynamicBetweenThreadCPUComparisonFailures(allocationRegression); len(failures) == 0 {
		t.Fatal("candidate allocation regression was accepted")
	}

	wallRegression := append([]ch048DynamicBetweenThreadCPUArmResult(nil), candidate...)
	for index := range wallRegression {
		if wallRegression[index].side == "candidate" {
			wallRegression[index].wallNSPerOp *= 1.06
		}
	}
	if failures := ch048DynamicBetweenThreadCPUComparisonFailures(wallRegression); len(failures) == 0 {
		t.Fatal("candidate wall-time regression was accepted")
	}
}
