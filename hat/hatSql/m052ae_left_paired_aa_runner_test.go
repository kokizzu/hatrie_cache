package hatSql

import (
	"context"
	"fmt"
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

const m052aeLeftPairedAAEnv = "HATRIE_M052AE_LEFT_PAIRED_AA"

type m052aeLeftTimedWindow struct {
	durationNS            int64
	resources             m052aeLeftResourceWindow
	resultMatchesExpected bool
}

func TestM052AELeftPairedAAFixtureMatchesRegisteredShape(t *testing.T) {
	compiled, resolver, expected := m052aeLeftPairedAAFixture(t)

	var automaticEvent SQLQueryEvent
	automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
		Observer: SQLQueryObserverFunc(func(event SQLQueryEvent) { automaticEvent = event }),
	})
	if err != nil {
		t.Fatalf("automatic LEFT query: %v", err)
	}
	fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("fallback LEFT query: %v", err)
	}
	if !m052aeLeftResultsEqual(automatic, fallback) {
		t.Fatalf("automatic result differs from fallback")
	}
	if !m052aeLeftResultsEqual(automatic, expected) {
		t.Fatalf("LEFT result does not match the registered rows")
	}
	if len(automaticEvent.Operators) == 0 {
		t.Fatal("automatic observer did not record any operators")
	}
	if len(automatic.Rows) != 4096 {
		t.Fatalf("LEFT result rows = %d, want 4096", len(automatic.Rows))
	}

	matched, unmatched := 0, 0
	for index, row := range automatic.Rows {
		if row["id"] != int64(index) {
			t.Fatalf("row %d id = %#v, want %d", index, row["id"], index)
		}
		if row["value"] == nil {
			unmatched++
		} else {
			matched++
		}
	}
	if matched != 2048 || unmatched != 2048 {
		t.Fatalf("matched/unmatched rows = %d/%d, want 2048/2048", matched, unmatched)
	}
}

func m052aeLeftResultsEqual(left, right SQLQueryResult) bool {
	return reflect.DeepEqual(left.Columns, right.Columns) && reflect.DeepEqual(left.Rows, right.Rows)
}

func TestM052AELeftPairedAAWindowMeasuresFixedWorkForBothArms(t *testing.T) {
	left := []SQLRow{
		{"id": int64(1), "k": "matched"},
		{"id": int64(2), "k": "unmatched"},
	}
	right := []SQLRow{{"k": "matched", "value": "found"}}
	resolver := SQLSourceResolverFunc(func(_ string, key string) ([]SQLRow, error) {
		if key == "left" {
			return left, nil
		}
		if key == "right" {
			return right, nil
		}
		return nil, fmt.Errorf("unexpected source key %q", key)
	})
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l LEFT JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		t.Fatalf("compile small-window query: %v", err)
	}
	expected := SQLQueryResult{
		Columns: []string{"id", "value"},
		Rows: []SQLRow{
			{"id": int64(1), "value": "found"},
			{"id": int64(2), "value": nil},
		},
	}
	for _, arm := range []string{"automatic", "fallback"} {
		window, err := m052aeLeftRunWindow(context.Background(), compiled, resolver, expected, arm)
		if err != nil {
			t.Fatalf("%s window: %v", arm, err)
		}
		if window.resources.executions != m052aeLeftControlQueriesPerArm {
			t.Errorf("%s executions = %d, want %d", arm, window.resources.executions, m052aeLeftControlQueriesPerArm)
		}
		if window.durationNS <= 0 {
			t.Errorf("%s duration = %d ns, want positive", arm, window.durationNS)
		}
		if !window.resultMatchesExpected {
			t.Errorf("%s result differs from the expected LEFT rows", arm)
		}
		if window.resources.bytes == 0 || window.resources.allocs == 0 {
			t.Errorf("%s resource counters were not captured: %#v", arm, window.resources)
		}
	}
}

func TestM052AELeftPairedAAHostGate(t *testing.T) {
	tests := []struct {
		name        string
		loadavg     string
		logicalCPUs int
		wantFailure string
	}{
		{name: "eligible strict load boundary", loadavg: "7.99 7.99 7.99 8/100 1", logicalCPUs: 32},
		{name: "load equal to eight is rejected", loadavg: "8 1 1 1/100 1", logicalCPUs: 32, wantFailure: "load1"},
		{name: "runnable limit is inclusive", loadavg: "1 1 1 8/100 1", logicalCPUs: 32},
		{name: "too many runnable tasks", loadavg: "1 1 1 9/100 1", logicalCPUs: 32, wantFailure: "runnable"},
		{name: "logical CPU count must match", loadavg: "1 1 1 1/100 1", logicalCPUs: 16, wantFailure: "cpus"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			failures, err := m052aeLeftHostGateFailures(test.loadavg, test.logicalCPUs)
			if err != nil {
				t.Fatalf("host gate parse: %v", err)
			}
			if test.wantFailure == "" {
				if len(failures) != 0 {
					t.Fatalf("gate failures = %v, want none", failures)
				}
				return
			}
			if !m052aeLeftStringSliceHas(failures, test.wantFailure) {
				t.Fatalf("gate failures = %v, want %q", failures, test.wantFailure)
			}
		})
	}
}

func TestM052AELeftPairedAASummaryHelpers(t *testing.T) {
	if got := m052aeLeftMedian([]float64{5, 1, 3}); got != 3 {
		t.Fatalf("odd median = %v, want 3", got)
	}
	if got := m052aeLeftMedian([]float64{5, 1, 3, 7}); got != 4 {
		t.Fatalf("even median = %v, want 4", got)
	}
	if got := m052aeLeftMedian(nil); !math.IsNaN(got) {
		t.Fatalf("empty median = %v, want NaN", got)
	}
	if spread, ok := m052aeLeftSpreadPercent([]float64{100, 105}); !ok || spread != 5 {
		t.Fatalf("five-percent spread = %v, valid=%t; want 5, true", spread, ok)
	}
	if _, ok := m052aeLeftSpreadPercent([]float64{100, 105.1}); !ok {
		t.Fatal("valid positive samples were rejected by spread summarizer")
	}
	if _, ok := m052aeLeftSpreadPercent([]float64{100, 0}); ok {
		t.Fatal("nonpositive sample was accepted by spread summarizer")
	}
}

func TestM052AELeftPairedAAControl(t *testing.T) {
	if os.Getenv(m052aeLeftPairedAAEnv) != "1" {
		t.Skip("run only through benchmark-m052ae-left-paired-aa")
	}
	m052aeRunLeftPairedAAControl(t)
}

func m052aeLeftPairedAAFixture(t *testing.T) (*CompiledSQLQuery, SQLSourceResolver, SQLQueryResult) {
	t.Helper()
	const (
		leftCount  = 4096
		rightCount = 128
		keyCount   = 256
	)
	left := make([]SQLRow, leftCount)
	for index := range left {
		left[index] = SQLRow{"id": int64(index), "k": int64(index % keyCount)}
	}
	right := make([]SQLRow, rightCount)
	for index := range right {
		right[index] = SQLRow{"k": int64(index), "value": int64(index)}
	}
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l LEFT JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		t.Fatalf("compile paired LEFT query: %v", err)
	}
	resolver := SQLSourceResolverFunc(func(_ string, key string) ([]SQLRow, error) {
		switch key {
		case "left":
			return left, nil
		case "right":
			return right, nil
		default:
			return nil, fmt.Errorf("unexpected source key %q", key)
		}
	})
	expected := SQLQueryResult{
		Columns: []string{"id", "value"},
		Rows:    make([]SQLRow, leftCount),
	}
	for index := range expected.Rows {
		row := SQLRow{"id": int64(index), "value": nil}
		if index%keyCount < rightCount {
			row["value"] = int64(index % keyCount)
		}
		expected.Rows[index] = row
	}
	return compiled, resolver, expected
}

func m052aeLeftRunWindow(ctx context.Context, compiled *CompiledSQLQuery, resolver SQLSourceResolver, expected SQLQueryResult, arm string) (m052aeLeftTimedWindow, error) {
	var options SQLQueryOptions
	switch arm {
	case "automatic":
	case "fallback":
		options.DisableNativeDataflow = true
	default:
		return m052aeLeftTimedWindow{}, fmt.Errorf("unknown M052ae LEFT arm %q", arm)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	var last SQLQueryResult
	for execution := 0; execution < m052aeLeftControlQueriesPerArm; execution++ {
		result, err := compiled.Execute(ctx, resolver, nil, options)
		if err != nil {
			return m052aeLeftTimedWindow{}, fmt.Errorf("%s execution %d: %w", arm, execution+1, err)
		}
		last = result
	}
	durationNS := time.Since(started).Nanoseconds()
	runtime.ReadMemStats(&after)
	return m052aeLeftTimedWindow{
		durationNS: durationNS,
		resources: m052aeLeftResourceWindow{
			executions: m052aeLeftControlQueriesPerArm,
			bytes:      after.TotalAlloc - before.TotalAlloc,
			allocs:     after.Mallocs - before.Mallocs,
		},
		resultMatchesExpected: m052aeLeftResultsEqual(last, expected),
	}, nil
}

func m052aeLeftHostGateFailures(loadavg string, logicalCPUs int) ([]string, error) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return nil, fmt.Errorf("loadavg must contain three load averages and a runnable count")
	}
	loads := make([]float64, 3)
	for index, field := range fields[:3] {
		value, err := strconv.ParseFloat(field, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return nil, fmt.Errorf("loadavg contains an invalid load value")
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return nil, fmt.Errorf("loadavg runnable count must have the form running/total")
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		return nil, fmt.Errorf("loadavg contains an invalid runnable count")
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || total < runnable {
		return nil, fmt.Errorf("loadavg contains an invalid total task count")
	}
	if logicalCPUs < 1 {
		return nil, fmt.Errorf("logical CPU count must be positive")
	}
	failures := make([]string, 0, 5)
	for index, name := range []string{"load1", "load5", "load15"} {
		if loads[index] >= 8.0 {
			failures = append(failures, name)
		}
	}
	if runnable > 8 {
		failures = append(failures, "runnable")
	}
	if logicalCPUs != 32 {
		failures = append(failures, "cpus")
	}
	return failures, nil
}

func m052aeRunLeftPairedAAControl(t *testing.T) {
	t.Helper()
	logicalCPUs, err := strconv.Atoi(os.Getenv("HATRIE_OPTIMIZATION_HOST_CPU_LIMIT"))
	if err != nil {
		t.Logf("m052ae_host_gate=defer reason=runner_cpu_limit_unavailable measurement_not_started")
		t.Skip("paired controller must provide its pre-pin CPU count")
	}
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("read fresh host gate: %v", err)
	}
	failures, err := m052aeLeftHostGateFailures(string(loadavg), logicalCPUs)
	if err != nil {
		t.Fatalf("parse fresh host gate: %v", err)
	}
	if len(failures) != 0 {
		t.Logf("m052ae_host_gate=defer loadavg=%q cpus=%d failed=%s measurement_not_started", strings.TrimSpace(string(loadavg)), logicalCPUs, strings.Join(failures, ","))
		t.Skip("fresh in-test 8/8 host gate failed")
	}
	t.Logf("m052ae_host_gate=pass loadavg=%q cpus=%d", strings.TrimSpace(string(loadavg)), logicalCPUs)

	compiled, resolver, expected := m052aeLeftPairedAAFixture(t)
	ctx := context.Background()
	var automaticEvent SQLQueryEvent
	automatic, err := compiled.Execute(ctx, resolver, nil, SQLQueryOptions{
		Observer: SQLQueryObserverFunc(func(event SQLQueryEvent) { automaticEvent = event }),
	})
	if err != nil {
		t.Fatalf("untimed automatic LEFT parity check: %v", err)
	}
	fallback, err := compiled.Execute(ctx, resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("untimed fallback LEFT parity check: %v", err)
	}
	if !m052aeLeftResultsEqual(automatic, fallback) || !m052aeLeftResultsEqual(automatic, expected) {
		t.Fatal("untimed automatic/fallback result equality failed")
	}
	if sqlQueryEventHasOperator(automaticEvent, "NATIVE DATAFLOW") {
		t.Fatal("automatic LEFT query already selected native dataflow; registered unchanged-source control is inapplicable")
	}
	t.Logf("m052ae_untimed_result_equality=pass rows=%d automatic_operators=%v", len(automatic.Rows), automaticEvent.Operators)
	automatic = SQLQueryResult{}
	fallback = SQLQueryResult{}
	runtime.GC()

	schedule := m052aeLeftControlSchedule()
	automaticNS := make([]float64, 0, len(schedule))
	fallbackNS := make([]float64, 0, len(schedule))
	pairedRatios := make([]float64, 0, len(schedule))
	resourcesEqual := true
	for pair, plan := range schedule {
		var automaticWindow, fallbackWindow m052aeLeftTimedWindow
		for _, arm := range []string{plan.firstArm, plan.secondArm} {
			window, runErr := m052aeLeftRunWindow(ctx, compiled, resolver, expected, arm)
			if runErr != nil {
				t.Fatalf("pair %d %s window: %v", pair+1, arm, runErr)
			}
			if !window.resultMatchesExpected {
				t.Fatalf("pair %d %s result differs from the preregistered LEFT rows", pair+1, arm)
			}
			t.Logf("m052ae_left_window pair=%02d arm=%s order=%s/%s duration_ns=%d executions=%d bytes=%d allocs=%d result_equality=pass", pair+1, arm, plan.firstArm, plan.secondArm, window.durationNS, window.resources.executions, window.resources.bytes, window.resources.allocs)
			if arm == "automatic" {
				automaticWindow = window
			} else {
				fallbackWindow = window
			}
		}
		if !m052aeLeftResourceWindowsEqual(automaticWindow.resources, fallbackWindow.resources) {
			resourcesEqual = false
		}
		automaticNS = append(automaticNS, float64(automaticWindow.durationNS))
		fallbackNS = append(fallbackNS, float64(fallbackWindow.durationNS))
		ratio := float64(automaticWindow.durationNS) / float64(fallbackWindow.durationNS)
		pairedRatios = append(pairedRatios, ratio)
		t.Logf("m052ae_left_pair pair=%02d automatic_over_fallback=%.6f resource_equality=%t", pair+1, ratio, m052aeLeftResourceWindowsEqual(automaticWindow.resources, fallbackWindow.resources))
	}
	autoSpread, autoSpreadOK := m052aeLeftSpreadPercent(automaticNS)
	fallbackSpread, fallbackSpreadOK := m052aeLeftSpreadPercent(fallbackNS)
	pairedSpread, pairedSpreadOK := m052aeLeftSpreadPercent(pairedRatios)
	medianAuto := m052aeLeftMedian(automaticNS)
	medianFallback := m052aeLeftMedian(fallbackNS)
	medianRatio := m052aeLeftMedian(pairedRatios)
	timingStable := autoSpreadOK && fallbackSpreadOK && pairedSpreadOK &&
		m052aeLeftSpreadAtMost(automaticNS, 0.05) &&
		m052aeLeftSpreadAtMost(fallbackNS, 0.05) &&
		m052aeLeftSpreadAtMost(pairedRatios, 0.05)
	t.Logf("m052ae_left_summary pairs=%d windows_per_arm=%d queries_per_window=%d median_auto_ns=%.1f median_fallback_ns=%.1f median_paired_ratio=%.6f auto_spread_pct=%.3f fallback_spread_pct=%.3f paired_spread_pct=%.3f exact_resource_equality=%t timing_stable=%t result_equality=pass", len(schedule), len(automaticNS), m052aeLeftControlQueriesPerArm, medianAuto, medianFallback, medianRatio, autoSpread, fallbackSpread, pairedSpread, resourcesEqual, timingStable)
	if !resourcesEqual || !timingStable {
		t.Fatalf("M052ae unchanged-source control closed: exact resource equality=%t, timing stability=%t (5%% max/min spread)", resourcesEqual, timingStable)
	}
}

func m052aeLeftMedian(values []float64) float64 {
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

func m052aeLeftSpreadPercent(values []float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	minimum, maximum := math.Inf(1), 0.0
	for _, value := range values {
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, false
		}
		if value < minimum {
			minimum = value
		}
		if value > maximum {
			maximum = value
		}
	}
	return (maximum - minimum) / minimum * 100, true
}

func m052aeLeftStringSliceHas(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
