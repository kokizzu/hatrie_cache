package hatSql

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	ch037NestedMapArrayJoinPairedAAV3Env                = "HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA_V3"
	ch037NestedMapArrayJoinPairedAAV3ResourceQueryCount = 4
)

type ch037NestedMapArrayJoinAAResourceArmSample struct {
	totalAllocBytes uint64
	mallocs         uint64
	queries         uint64
	rows            []Row
}

type ch037NestedMapArrayJoinAATimedArmSample struct {
	nsPerQuery float64
	queries    uint64
	rows       []Row
}

func TestCH037NestedMapArrayJoinPairedAAV3FixedResourceArm(t *testing.T) {
	const queryCount = 4
	calls := 0
	wantRows := []Row{{"id": int64(7)}}
	workload := ch037NestedMapArrayJoinAAWorkload{
		name:     "fixed-resource",
		expected: len(wantRows),
		run: func() (SQLQueryResult, error) {
			calls++
			return SQLQueryResult{Rows: []Row{{"id": int64(7)}}}, nil
		},
	}

	sample, err := ch037NestedMapArrayJoinAARunFixedResourceArm(workload, queryCount)
	if err != nil {
		t.Fatalf("fixed resource arm: %v", err)
	}
	if calls != queryCount+1 {
		t.Fatalf("query calls = %d, want %d measured calls plus one warmup", calls, queryCount)
	}
	if sample.queries != uint64(queryCount) {
		t.Fatalf("sample queries = %d, want %d", sample.queries, queryCount)
	}
	if sample.totalAllocBytes == 0 || sample.mallocs == 0 {
		t.Fatalf("raw resource totals must be captured: bytes=%d mallocs=%d", sample.totalAllocBytes, sample.mallocs)
	}
	if !reflect.DeepEqual(sample.rows, wantRows) {
		t.Fatalf("sample rows = %#v, want %#v", sample.rows, wantRows)
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3FixedResourceArmRejectsInvalidCount(t *testing.T) {
	for _, queryCount := range []int{0, -1} {
		t.Run(map[int]string{0: "zero", -1: "negative"}[queryCount], func(t *testing.T) {
			calls := 0
			workload := ch037NestedMapArrayJoinAAWorkload{
				name:     "invalid-count",
				expected: 1,
				run: func() (SQLQueryResult, error) {
					calls++
					return SQLQueryResult{Rows: []Row{{"id": int64(1)}}}, nil
				},
			}
			if _, err := ch037NestedMapArrayJoinAARunFixedResourceArm(workload, queryCount); err == nil {
				t.Fatalf("query count %d returned no error", queryCount)
			}
			if calls != 0 {
				t.Fatalf("invalid query count ran workload %d times", calls)
			}
		})
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3FixedResourceArmRestoresRuntimeSettings(t *testing.T) {
	originalProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(originalProcs)
	originalGCPercent := debug.SetGCPercent(200)
	defer debug.SetGCPercent(originalGCPercent)

	workload := ch037NestedMapArrayJoinAAWorkload{
		name:     "restore-settings",
		expected: 1,
		run: func() (SQLQueryResult, error) {
			return SQLQueryResult{Rows: []Row{{"id": int64(1)}}}, nil
		},
	}
	if _, err := ch037NestedMapArrayJoinAARunFixedResourceArm(workload, 1); err != nil {
		t.Fatalf("fixed resource arm: %v", err)
	}
	if got := runtime.GOMAXPROCS(0); got != 2 {
		t.Fatalf("GOMAXPROCS = %d after sample, want 2", got)
	}
	if got := debug.SetGCPercent(-1); got != 200 {
		t.Fatalf("GC percentage setting before inspection = %d, want 200", got)
	} else {
		debug.SetGCPercent(200)
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3FixedResourceArmRestoresSettingsOnQueryError(t *testing.T) {
	originalProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(originalProcs)
	originalGCPercent := debug.SetGCPercent(200)
	defer debug.SetGCPercent(originalGCPercent)

	wantErr := errors.New("controlled query failure")
	calls := 0
	workload := ch037NestedMapArrayJoinAAWorkload{
		name:     "query-error",
		expected: 1,
		run: func() (SQLQueryResult, error) {
			calls++
			if calls == 2 {
				return SQLQueryResult{}, wantErr
			}
			return SQLQueryResult{Rows: []Row{{"id": int64(1)}}}, nil
		},
	}
	if _, err := ch037NestedMapArrayJoinAARunFixedResourceArm(workload, 4); !errors.Is(err, wantErr) {
		t.Fatalf("fixed resource arm error = %v, want %v", err, wantErr)
	}
	if calls != 2 {
		t.Fatalf("query calls = %d, want warmup plus the failing first measured call", calls)
	}
	if got := runtime.GOMAXPROCS(0); got != 2 {
		t.Fatalf("GOMAXPROCS = %d after error, want 2", got)
	}
	if got := debug.SetGCPercent(-1); got != 200 {
		t.Fatalf("GC percentage setting before inspection = %d after error, want 200", got)
	} else {
		debug.SetGCPercent(200)
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3Setup(t *testing.T) {
	if os.Getenv(ch037NestedMapArrayJoinPairedAAV3Env+"_SETUP") != "1" {
		t.Skip("run only through the focused CH-037 paired A/A v3 setup target")
	}
	workloads := ch037NestedMapArrayJoinAAWorkloads()
	for _, workload := range workloads {
		result, err := workload.run()
		if err != nil {
			t.Fatalf("%s setup query: %v", workload.name, err)
		}
		if len(result.Rows) != workload.expected {
			t.Fatalf("%s setup rows = %d, want %d", workload.name, len(result.Rows), workload.expected)
		}
	}
	if !reflect.DeepEqual(workloads[3].runRows(t), workloads[4].runRows(t)) {
		t.Fatal("nested Row and nested map workloads produced different rows")
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3HostCPUCount(t *testing.T) {
	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		t.Fatal("pinned runner did not provide the pre-pin host CPU count")
	}
	want, err := strconv.Atoi(configured)
	if err != nil || want < 1 {
		t.Fatalf("invalid pre-pin host CPU count %q", configured)
	}
	if got, err := ch037NestedMapArrayJoinAAV3HostCPUCount(); err != nil || got != want {
		t.Fatalf("runner host CPU count = %d, error = %v; want %d", got, err, want)
	}

	t.Setenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", "32")
	if got, err := ch037NestedMapArrayJoinAAV3HostCPUCount(); err != nil || got != 32 {
		t.Fatalf("pinned host CPU count = %d, error = %v; want 32", got, err)
	}

	t.Setenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", "invalid")
	if _, err := ch037NestedMapArrayJoinAAV3HostCPUCount(); err == nil {
		t.Fatal("invalid pinned host CPU count returned no error")
	}

	t.Setenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT", "")
	if got, err := ch037NestedMapArrayJoinAAV3HostCPUCount(); err != nil || got != runtime.NumCPU() {
		t.Fatalf("default host CPU count = %d, error = %v; want runtime.NumCPU()=%d", got, err, runtime.NumCPU())
	}
}

func TestCH037NestedMapArrayJoinPairedAAV3(t *testing.T) {
	if os.Getenv(ch037NestedMapArrayJoinPairedAAV3Env) != "1" {
		t.Skip("run only through the preregistered host-gated CH-037 paired A/A v3 target")
	}
	if !ch037NestedMapArrayJoinAAV3CheckLiveHost(t, "before setup") {
		t.Skip("host gate deferred before v3 setup; no samples collected")
	}
	workloads := ch037NestedMapArrayJoinAAWorkloads()
	for _, workload := range workloads {
		resourceASamples := make([]ch037NestedMapArrayJoinAAResourceArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		resourceBSamples := make([]ch037NestedMapArrayJoinAAResourceArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		timeASamples := make([]ch037NestedMapArrayJoinAATimedArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		timeBSamples := make([]ch037NestedMapArrayJoinAATimedArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		ratios := make([]float64, 0, ch037NestedMapArrayJoinAAPairCount)
		for pair := 0; pair < ch037NestedMapArrayJoinAAPairCount; pair++ {
			stage := fmt.Sprintf("%s pair %d", workload.name, pair+1)
			if !ch037NestedMapArrayJoinAAV3CheckLiveHost(t, "before "+stage+" resources") {
				t.Skipf("host gate deferred before %s resources; partial samples are not a result", stage)
			}
			var resourceA, resourceB ch037NestedMapArrayJoinAAResourceArmSample
			var err error
			if pair%2 == 0 {
				resourceA, err = ch037NestedMapArrayJoinAARunFixedResourceArm(workload, ch037NestedMapArrayJoinPairedAAV3ResourceQueryCount)
				if err == nil {
					resourceB, err = ch037NestedMapArrayJoinAARunFixedResourceArm(workload, ch037NestedMapArrayJoinPairedAAV3ResourceQueryCount)
				}
			} else {
				resourceB, err = ch037NestedMapArrayJoinAARunFixedResourceArm(workload, ch037NestedMapArrayJoinPairedAAV3ResourceQueryCount)
				if err == nil {
					resourceA, err = ch037NestedMapArrayJoinAARunFixedResourceArm(workload, ch037NestedMapArrayJoinPairedAAV3ResourceQueryCount)
				}
			}
			if err != nil {
				t.Fatalf("%s fixed resource sample: %v", stage, err)
			}
			if !reflect.DeepEqual(resourceA.rows, resourceB.rows) {
				t.Fatalf("%s fixed-resource output differs between identical-source arms", stage)
			}
			if !ch037NestedMapArrayJoinAAResourceTotalsEqual(resourceA, resourceB) {
				t.Fatalf("%s raw resources differ: A=%d bytes/%d mallocs B=%d bytes/%d mallocs", stage, resourceA.totalAllocBytes, resourceA.mallocs, resourceB.totalAllocBytes, resourceB.mallocs)
			}
			resourceASamples = append(resourceASamples, resourceA)
			resourceBSamples = append(resourceBSamples, resourceB)
			t.Logf("resource workload=%s pair=%d order=%s queries=%d total_alloc_bytes=%d mallocs=%d", workload.name, pair+1, map[bool]string{true: "AB", false: "BA"}[pair%2 == 0], resourceA.queries, resourceA.totalAllocBytes, resourceA.mallocs)

			if !ch037NestedMapArrayJoinAAV3CheckLiveHost(t, "before "+stage+" timing") {
				t.Skipf("host gate deferred before %s timing; partial samples are not a result", stage)
			}
			var timeA, timeB ch037NestedMapArrayJoinAATimedArmSample
			if pair%2 == 0 {
				timeA, err = ch037NestedMapArrayJoinAARunTimedArm(workload)
				if err == nil {
					timeB, err = ch037NestedMapArrayJoinAARunTimedArm(workload)
				}
			} else {
				timeB, err = ch037NestedMapArrayJoinAARunTimedArm(workload)
				if err == nil {
					timeA, err = ch037NestedMapArrayJoinAARunTimedArm(workload)
				}
			}
			if err != nil {
				t.Fatalf("%s timed sample: %v", stage, err)
			}
			if !reflect.DeepEqual(timeA.rows, timeB.rows) {
				t.Fatalf("%s timed output differs between identical-source arms", stage)
			}
			timeASamples = append(timeASamples, timeA)
			timeBSamples = append(timeBSamples, timeB)
			ratios = append(ratios, timeA.nsPerQuery/timeB.nsPerQuery)
			t.Logf("timing workload=%s pair=%d order=%s A=%.1f B=%.1f ns/query ratio=%.5f", workload.name, pair+1, map[bool]string{true: "AB", false: "BA"}[pair%2 == 0], timeA.nsPerQuery, timeB.nsPerQuery, ratios[len(ratios)-1])
		}
		if !ch037NestedMapArrayJoinAAResourceTotalsStable(resourceASamples) || !ch037NestedMapArrayJoinAAResourceTotalsStable(resourceBSamples) {
			t.Fatalf("%s fixed-work resource totals varied across pairs", workload.name)
		}
		aTimes := ch037NestedMapArrayJoinAATimedValues(timeASamples)
		bTimes := ch037NestedMapArrayJoinAATimedValues(timeBSamples)
		aSpread := ch037NestedMapArrayJoinAASpread(aTimes)
		bSpread := ch037NestedMapArrayJoinAASpread(bTimes)
		ratioSpread := ch037NestedMapArrayJoinAASpread(ratios)
		t.Logf("summary workload=%s A_spread=%.5f B_spread=%.5f paired_ratio_spread=%.5f", workload.name, aSpread, bSpread, ratioSpread)
		if aSpread > ch037NestedMapArrayJoinAAMaxSpread || bSpread > ch037NestedMapArrayJoinAAMaxSpread || ratioSpread > ch037NestedMapArrayJoinAAMaxSpread {
			t.Fatalf("%s paired v3 A/A stability failed: A=%.2f%% B=%.2f%% paired-ratio=%.2f%% limit=%.2f%%", workload.name, aSpread*100, bSpread*100, ratioSpread*100, ch037NestedMapArrayJoinAAMaxSpread*100)
		}
	}
}

func ch037NestedMapArrayJoinAAV3HostCPUCount() (int, error) {
	configured := os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT")
	if configured == "" {
		return runtime.NumCPU(), nil
	}
	logicalCPUs, err := strconv.Atoi(configured)
	if err != nil || logicalCPUs < 1 {
		return 0, fmt.Errorf("invalid pre-pin host CPU limit %q", configured)
	}
	return logicalCPUs, nil
}

func ch037NestedMapArrayJoinAAV3CheckLiveHost(t *testing.T, stage string) bool {
	t.Helper()
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("host gate at %s: read /proc/loadavg: %v", stage, err)
	}
	logicalCPUs, err := ch037NestedMapArrayJoinAAV3HostCPUCount()
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	sample, failures, err := ch037NestedMapArrayJoinAAInspectHostGate(string(contents), logicalCPUs)
	if err != nil {
		t.Fatalf("host gate at %s: %v", stage, err)
	}
	if len(failures) > 0 {
		t.Logf("host_gate=defer stage=%s load=%.2f/%.2f/%.2f runnable=%d cpus=%d failed=%s", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus, strings.Join(failures, ","))
		return false
	}
	t.Logf("host_gate=pass stage=%s load=%.2f/%.2f/%.2f runnable=%d cpus=%d", stage, sample.load1, sample.load5, sample.load15, sample.runnable, sample.cpus)
	return true
}

func ch037NestedMapArrayJoinAARunFixedResourceArm(workload ch037NestedMapArrayJoinAAWorkload, queryCount int) (ch037NestedMapArrayJoinAAResourceArmSample, error) {
	if queryCount <= 0 {
		return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s fixed resource query count must be positive", workload.name)
	}
	if workload.run == nil {
		return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s fixed resource workload is nil", workload.name)
	}
	warmup, err := workload.run()
	if err != nil {
		return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s warmup query: %w", workload.name, err)
	}
	if len(warmup.Rows) != workload.expected {
		return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s warmup rows = %d, want %d", workload.name, len(warmup.Rows), workload.expected)
	}
	warmup.Rows = nil
	runtime.GC()
	previousProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previousProcs)
	previousGCPercent := debug.SetGCPercent(-1)
	defer func() {
		debug.SetGCPercent(previousGCPercent)
		runtime.GC()
	}()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var lastRows []Row
	for query := 0; query < queryCount; query++ {
		result, err := workload.run()
		if err != nil {
			return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s measured query %d: %w", workload.name, query+1, err)
		}
		if len(result.Rows) != workload.expected {
			return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s measured query %d rows = %d, want %d", workload.name, query+1, len(result.Rows), workload.expected)
		}
		lastRows = result.Rows
	}
	runtime.ReadMemStats(&after)
	if after.TotalAlloc < before.TotalAlloc || after.Mallocs < before.Mallocs {
		return ch037NestedMapArrayJoinAAResourceArmSample{}, fmt.Errorf("%s runtime resource counters moved backwards", workload.name)
	}
	return ch037NestedMapArrayJoinAAResourceArmSample{
		totalAllocBytes: after.TotalAlloc - before.TotalAlloc,
		mallocs:         after.Mallocs - before.Mallocs,
		queries:         uint64(queryCount),
		rows:            lastRows,
	}, nil
}

func ch037NestedMapArrayJoinAAResourceTotalsEqual(a, b ch037NestedMapArrayJoinAAResourceArmSample) bool {
	return a.queries > 0 && b.queries > 0 && a.totalAllocBytes == b.totalAllocBytes && a.mallocs == b.mallocs
}

func ch037NestedMapArrayJoinAAResourceTotalsStable(samples []ch037NestedMapArrayJoinAAResourceArmSample) bool {
	if len(samples) == 0 || samples[0].queries == 0 {
		return false
	}
	for _, sample := range samples[1:] {
		if !ch037NestedMapArrayJoinAAResourceTotalsEqual(samples[0], sample) {
			return false
		}
	}
	return true
}

func ch037NestedMapArrayJoinAARunTimedArm(workload ch037NestedMapArrayJoinAAWorkload) (ch037NestedMapArrayJoinAATimedArmSample, error) {
	runtime.GC()
	started := time.Now()
	var queries uint64
	var lastRows []Row
	for time.Since(started) < ch037NestedMapArrayJoinAAArmDuration {
		result, err := workload.run()
		if err != nil {
			return ch037NestedMapArrayJoinAATimedArmSample{}, err
		}
		if len(result.Rows) != workload.expected {
			return ch037NestedMapArrayJoinAATimedArmSample{}, fmt.Errorf("%s timed output rows = %d, want %d", workload.name, len(result.Rows), workload.expected)
		}
		lastRows = result.Rows
		queries++
	}
	elapsed := time.Since(started)
	if queries == 0 {
		return ch037NestedMapArrayJoinAATimedArmSample{}, fmt.Errorf("%s timed arm completed no queries", workload.name)
	}
	return ch037NestedMapArrayJoinAATimedArmSample{
		nsPerQuery: float64(elapsed.Nanoseconds()) / float64(queries),
		queries:    queries,
		rows:       lastRows,
	}, nil
}

func ch037NestedMapArrayJoinAATimedValues(samples []ch037NestedMapArrayJoinAATimedArmSample) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = sample.nsPerQuery
	}
	return values
}
