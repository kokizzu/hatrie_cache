package hatSql

import (
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	ch037NestedMapArrayJoinPairedAAEnv     = "HATRIE_CH037_NESTED_MAP_ARRAY_JOIN_PAIRED_AA"
	ch037NestedMapArrayJoinAALoadLimit     = 8.0
	ch037NestedMapArrayJoinAARunnableLimit = 8
	ch037NestedMapArrayJoinAACPUCount      = 32
	ch037NestedMapArrayJoinAAPairCount     = 6
	ch037NestedMapArrayJoinAAArmDuration   = time.Second
	ch037NestedMapArrayJoinAAMaxSpread     = 0.05
)

type ch037NestedMapArrayJoinAAHostSample struct {
	load1    float64
	load5    float64
	load15   float64
	runnable int
	total    int
	cpus     int
}

type ch037NestedMapArrayJoinAAWorkload struct {
	name     string
	expected int
	run      func() (SQLQueryResult, error)
}

type ch037NestedMapArrayJoinAAArmSample struct {
	nsPerQuery     float64
	bytesPerQuery  float64
	allocsPerQuery float64
	queries        uint64
	rows           []Row
}

func TestCH037NestedMapArrayJoinPairedAAHostGateParsing(t *testing.T) {
	tests := []struct {
		name      string
		loadavg   string
		cpus      int
		wantFails []string
		wantErr   bool
	}{
		{name: "eligible boundary", loadavg: "8 8 8 8/200 1", cpus: 32, wantFails: []string{}},
		{name: "load limits", loadavg: "8.01 9 10 1/200 1", cpus: 32, wantFails: []string{"load1", "load5", "load15"}},
		{name: "runnable limit", loadavg: "1 2 3 9/200 1", cpus: 32, wantFails: []string{"runnable"}},
		{name: "cpu count", loadavg: "1 2 3 1/200 1", cpus: 31, wantFails: []string{"cpus"}},
		{name: "malformed load", loadavg: "bad", cpus: 32, wantErr: true},
		{name: "infinite load", loadavg: "Inf 1 1 1/200 1", cpus: 32, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, failures, err := ch037NestedMapArrayJoinAAInspectHostGate(test.loadavg, test.cpus)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr %t", err, test.wantErr)
			}
			if err == nil && !reflect.DeepEqual(failures, test.wantFails) {
				t.Fatalf("failures = %v, want %v", failures, test.wantFails)
			}
		})
	}
}

func TestCH037NestedMapArrayJoinPairedAAResourceEquality(t *testing.T) {
	tests := []struct {
		name string
		a    ch037NestedMapArrayJoinAAArmSample
		b    ch037NestedMapArrayJoinAAArmSample
		want bool
	}{
		{
			name: "same rounded byte and allocation counts",
			a:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_567.49, allocsPerQuery: 80_001.49, queries: 6},
			b:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_567.499, allocsPerQuery: 80_001.499, queries: 6},
			want: true,
		},
		{
			name: "different rounded bytes",
			a:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_567.49, allocsPerQuery: 80_001, queries: 6},
			b:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_567.51, allocsPerQuery: 80_001, queries: 6},
			want: false,
		},
		{
			name: "different rounded allocations",
			a:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_568, allocsPerQuery: 80_001.49, queries: 6},
			b:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_568, allocsPerQuery: 80_001.51, queries: 6},
			want: false,
		},
		{
			name: "empty arm",
			a:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_568, allocsPerQuery: 80_001, queries: 0},
			b:    ch037NestedMapArrayJoinAAArmSample{bytesPerQuery: 1_234_568, allocsPerQuery: 80_001, queries: 6},
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ch037NestedMapArrayJoinAAResourcesEqual(test.a, test.b); got != test.want {
				t.Fatalf("resources equal = %t, want %t", got, test.want)
			}
		})
	}
}

func TestCH037NestedMapArrayJoinPairedAASpread(t *testing.T) {
	if got := ch037NestedMapArrayJoinAASpread([]float64{100, 104, 102}); math.Abs(got-0.04) > 1e-9 {
		t.Fatalf("spread = %f, want 0.04", got)
	}
	if got := ch037NestedMapArrayJoinAASpread([]float64{0, 1}); !math.IsInf(got, 1) {
		t.Fatalf("zero-valued spread = %f, want +Inf", got)
	}
}

func TestCH037NestedMapArrayJoinPairedAAResourceStability(t *testing.T) {
	stable := []ch037NestedMapArrayJoinAAArmSample{
		{bytesPerQuery: 1_234_567.49, allocsPerQuery: 80_001.49, queries: 6},
		{bytesPerQuery: 1_234_567.499, allocsPerQuery: 80_001.499, queries: 7},
	}
	if !ch037NestedMapArrayJoinAAResourcesStable(stable) {
		t.Fatal("equal rounded resource counts were not stable")
	}
	unstable := append([]ch037NestedMapArrayJoinAAArmSample(nil), stable...)
	unstable[1].bytesPerQuery++
	if ch037NestedMapArrayJoinAAResourcesStable(unstable) {
		t.Fatal("different rounded resource counts were treated as stable")
	}
	if ch037NestedMapArrayJoinAAResourcesStable(nil) {
		t.Fatal("empty sample set was treated as stable")
	}
}

func TestCH037NestedMapArrayJoinPairedAASetup(t *testing.T) {
	if os.Getenv(ch037NestedMapArrayJoinPairedAAEnv+"_SETUP") != "1" {
		t.Skip("run only through the focused CH-037 paired A/A setup target")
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

func TestCH037NestedMapArrayJoinPairedAA(t *testing.T) {
	if os.Getenv(ch037NestedMapArrayJoinPairedAAEnv) != "1" {
		t.Skip("run only through the host-gated CH-037 paired A/A target")
	}
	if !ch037NestedMapArrayJoinAACheckLiveHost(t, "before setup") {
		t.Skip("host gate deferred before setup; no timing samples collected")
	}
	workloads := ch037NestedMapArrayJoinAAWorkloads()
	for _, workload := range workloads {
		if !ch037NestedMapArrayJoinAACheckLiveHost(t, workload.name+" before pairs") {
			t.Skipf("host gate deferred before %s pairs; partial samples are not a result", workload.name)
		}
		aSamples := make([]ch037NestedMapArrayJoinAAArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		bSamples := make([]ch037NestedMapArrayJoinAAArmSample, 0, ch037NestedMapArrayJoinAAPairCount)
		ratios := make([]float64, 0, ch037NestedMapArrayJoinAAPairCount)
		for pair := 0; pair < ch037NestedMapArrayJoinAAPairCount; pair++ {
			stage := fmt.Sprintf("%s pair %d", workload.name, pair+1)
			if !ch037NestedMapArrayJoinAACheckLiveHost(t, "before "+stage) {
				t.Skipf("host gate deferred before %s; partial samples are not a result", stage)
			}
			var a, b ch037NestedMapArrayJoinAAArmSample
			var err error
			if pair%2 == 0 {
				a, err = ch037NestedMapArrayJoinAARunArm(workload)
				if err == nil {
					b, err = ch037NestedMapArrayJoinAARunArm(workload)
				}
			} else {
				b, err = ch037NestedMapArrayJoinAARunArm(workload)
				if err == nil {
					a, err = ch037NestedMapArrayJoinAARunArm(workload)
				}
			}
			if err != nil {
				t.Fatalf("%s: %v", stage, err)
			}
			if !reflect.DeepEqual(a.rows, b.rows) {
				t.Fatalf("%s output differs between identical-source A/B arms", stage)
			}
			if !ch037NestedMapArrayJoinAAResourcesEqual(a, b) {
				t.Fatalf("%s resources differ: A=%.2f B=%.2f bytes/query, A=%.2f B=%.2f allocs/query", stage, a.bytesPerQuery, b.bytesPerQuery, a.allocsPerQuery, b.allocsPerQuery)
			}
			aSamples = append(aSamples, a)
			bSamples = append(bSamples, b)
			ratios = append(ratios, a.nsPerQuery/b.nsPerQuery)
			t.Logf("pair workload=%s number=%d order=%s A=%.1f B=%.1f ns/query ratio=%.5f bytes=%.0f allocs=%.0f", workload.name, pair+1, map[bool]string{true: "AB", false: "BA"}[pair%2 == 0], a.nsPerQuery, b.nsPerQuery, ratios[len(ratios)-1], a.bytesPerQuery, a.allocsPerQuery)
		}
		if !ch037NestedMapArrayJoinAAResourcesStable(aSamples) || !ch037NestedMapArrayJoinAAResourcesStable(bSamples) {
			t.Fatalf("%s per-arm resource counts varied across pairs", workload.name)
		}
		aTimes := ch037NestedMapArrayJoinAAValues(aSamples, func(sample ch037NestedMapArrayJoinAAArmSample) float64 { return sample.nsPerQuery })
		bTimes := ch037NestedMapArrayJoinAAValues(bSamples, func(sample ch037NestedMapArrayJoinAAArmSample) float64 { return sample.nsPerQuery })
		aSpread := ch037NestedMapArrayJoinAASpread(aTimes)
		bSpread := ch037NestedMapArrayJoinAASpread(bTimes)
		ratioSpread := ch037NestedMapArrayJoinAASpread(ratios)
		t.Logf("summary workload=%s A_spread=%.5f B_spread=%.5f paired_ratio_spread=%.5f", workload.name, aSpread, bSpread, ratioSpread)
		if aSpread > ch037NestedMapArrayJoinAAMaxSpread || bSpread > ch037NestedMapArrayJoinAAMaxSpread || ratioSpread > ch037NestedMapArrayJoinAAMaxSpread {
			t.Fatalf("%s paired A/A stability failed: A=%.2f%% B=%.2f%% paired-ratio=%.2f%% limit=%.2f%%", workload.name, aSpread*100, bSpread*100, ratioSpread*100, ch037NestedMapArrayJoinAAMaxSpread*100)
		}
	}
}

func ch037NestedMapArrayJoinAAInspectHostGate(loadavg string, cpus int) (ch037NestedMapArrayJoinAAHostSample, []string, error) {
	fields := strings.Fields(loadavg)
	if len(fields) < 4 {
		return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("loadavg must contain three load averages and a runnable/total field")
	}
	loads := [3]float64{}
	for index := range loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("runnable field must have the form running/total")
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil || runnable < 0 {
		return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || total < runnable {
		return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("invalid runnable/total count %q", fields[3])
	}
	if cpus < 1 {
		return ch037NestedMapArrayJoinAAHostSample{}, nil, fmt.Errorf("logical CPU count must be positive")
	}
	sample := ch037NestedMapArrayJoinAAHostSample{loads[0], loads[1], loads[2], runnable, total, cpus}
	failures := make([]string, 0, 5)
	if loads[0] > ch037NestedMapArrayJoinAALoadLimit {
		failures = append(failures, "load1")
	}
	if loads[1] > ch037NestedMapArrayJoinAALoadLimit {
		failures = append(failures, "load5")
	}
	if loads[2] > ch037NestedMapArrayJoinAALoadLimit {
		failures = append(failures, "load15")
	}
	if runnable > ch037NestedMapArrayJoinAARunnableLimit {
		failures = append(failures, "runnable")
	}
	if cpus != ch037NestedMapArrayJoinAACPUCount {
		failures = append(failures, "cpus")
	}
	return sample, failures, nil
}

func ch037NestedMapArrayJoinAACheckLiveHost(t *testing.T, stage string) bool {
	t.Helper()
	contents, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Fatalf("host gate at %s: read /proc/loadavg: %v", stage, err)
	}
	sample, failures, err := ch037NestedMapArrayJoinAAInspectHostGate(string(contents), runtime.NumCPU())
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

func ch037NestedMapArrayJoinAAResourcesEqual(a, b ch037NestedMapArrayJoinAAArmSample) bool {
	return a.queries > 0 && b.queries > 0 &&
		math.Round(a.bytesPerQuery) == math.Round(b.bytesPerQuery) &&
		math.Round(a.allocsPerQuery) == math.Round(b.allocsPerQuery)
}

func ch037NestedMapArrayJoinAAResourcesStable(samples []ch037NestedMapArrayJoinAAArmSample) bool {
	if len(samples) == 0 || samples[0].queries == 0 {
		return false
	}
	for _, sample := range samples[1:] {
		if !ch037NestedMapArrayJoinAAResourcesEqual(samples[0], sample) {
			return false
		}
	}
	return true
}

func ch037NestedMapArrayJoinAASpread(values []float64) float64 {
	if len(values) == 0 {
		return math.Inf(1)
	}
	minimum, maximum := values[0], values[0]
	if minimum <= 0 || math.IsNaN(minimum) || math.IsInf(minimum, 0) {
		return math.Inf(1)
	}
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
	return maximum/minimum - 1
}

func ch037NestedMapArrayJoinAAValues(samples []ch037NestedMapArrayJoinAAArmSample, metric func(ch037NestedMapArrayJoinAAArmSample) float64) []float64 {
	values := make([]float64, len(samples))
	for index, sample := range samples {
		values[index] = metric(sample)
	}
	return values
}

func ch037NestedMapArrayJoinAARunArm(workload ch037NestedMapArrayJoinAAWorkload) (ch037NestedMapArrayJoinAAArmSample, error) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	var queries uint64
	var lastRows []Row
	for time.Since(started) < ch037NestedMapArrayJoinAAArmDuration {
		result, err := workload.run()
		if err != nil {
			return ch037NestedMapArrayJoinAAArmSample{}, err
		}
		if len(result.Rows) != workload.expected {
			return ch037NestedMapArrayJoinAAArmSample{}, fmt.Errorf("%s output rows = %d, want %d", workload.name, len(result.Rows), workload.expected)
		}
		lastRows = result.Rows
		queries++
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	if queries == 0 {
		return ch037NestedMapArrayJoinAAArmSample{}, fmt.Errorf("%s arm completed no queries", workload.name)
	}
	return ch037NestedMapArrayJoinAAArmSample{
		nsPerQuery:     float64(elapsed.Nanoseconds()) / float64(queries),
		bytesPerQuery:  float64(after.TotalAlloc-before.TotalAlloc) / float64(queries),
		allocsPerQuery: float64(after.Mallocs-before.Mallocs) / float64(queries),
		queries:        queries,
		rows:           lastRows,
	}, nil
}

func ch037NestedMapArrayJoinAAWorkloads() []ch037NestedMapArrayJoinAAWorkload {
	innerRows, innerExpected := benchmarkCH037ArrayJoinRows(2048, false)
	leftRows, leftExpected := benchmarkCH037ArrayJoinRows(2048, true)
	nestedRows := make([]Row, 1024)
	nestedMapRows := make([]Row, 1024)
	for index := range nestedRows {
		nestedRows[index] = Row{
			"id": int64(index),
			"groups": []Row{
				{"name": "alpha", "tags": []string{"x", "y"}},
				{"name": "beta", "tags": []string{"z", "w"}},
			},
		}
		nestedMapRows[index] = Row{
			"id": int64(index),
			"groups": []map[string]interface{}{
				{"name": "alpha", "tags": []string{"x", "y"}},
				{"name": "beta", "tags": []string{"z", "w"}},
			},
		}
	}
	legacyRows := benchmarkCH037LegacyLeftRows(leftRows)
	return []ch037NestedMapArrayJoinAAWorkload{
		ch037NestedMapArrayJoinAAMakeWorkload("inner", `FROM CACHE('items') ARRAY JOIN tags AS tag SELECT id, tag`, innerRows, innerExpected),
		ch037NestedMapArrayJoinAAMakeWorkload("left", `FROM CACHE('items') LEFT ARRAY JOIN tags AS tag SELECT id, tag`, leftRows, leftExpected),
		ch037NestedMapArrayJoinAAMakeWorkload("legacy-left", `FROM CACHE('items') ARRAY JOIN tags AS tag SELECT id, tag`, legacyRows, leftExpected),
		ch037NestedMapArrayJoinAAMakeWorkload("nested-row", `FROM CACHE('items') ARRAY JOIN groups AS group ARRAY JOIN group.tags AS tag SELECT id, group.name AS group_name, tag`, nestedRows, len(nestedRows)*4),
		ch037NestedMapArrayJoinAAMakeWorkload("nested-map", `FROM CACHE('items') ARRAY JOIN groups AS group ARRAY JOIN group.tags AS tag SELECT id, group.name AS group_name, tag`, nestedMapRows, len(nestedMapRows)*4),
	}
}

func ch037NestedMapArrayJoinAAMakeWorkload(name, query string, rows []Row, expected int) ch037NestedMapArrayJoinAAWorkload {
	resolver := SourceResolverFunc(func(string, string) ([]Row, error) { return rows, nil })
	return ch037NestedMapArrayJoinAAWorkload{
		name:     name,
		expected: expected,
		run: func() (SQLQueryResult, error) {
			return ExecuteSQLQuery(query, resolver)
		},
	}
}

func (workload ch037NestedMapArrayJoinAAWorkload) runRows(t *testing.T) []Row {
	t.Helper()
	result, err := workload.run()
	if err != nil {
		t.Fatalf("%s query: %v", workload.name, err)
	}
	return result.Rows
}
