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
)

var (
	ch031PromotedBatchControlV2Batch     ColumnarBatch
	ch031PromotedBatchControlV2Available bool
)

func TestCH031PromotedBatchControlV2(t *testing.T) {
	phase := os.Getenv("HATRIE_CH031_PROMOTED_BATCH_PHASE")
	if phase == "" {
		return
	}
	if phase != "control" && phase != "candidate" {
		t.Fatalf("unknown CH031 promoted batch phase %q", phase)
	}
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatalf("GOMAXPROCS = %d, want 1", runtime.GOMAXPROCS(0))
	}

	for _, workload := range []int{1, 2, 4} {
		for pair := 1; pair <= 4; pair++ {
			ch031PromotedBatchControlV2CheckHost(t, phase, "before", workload, pair)
			paths := ch031PromotedBatchControlV2Paths(workload)
			source := JSONSubcolumnAutoSource{SourceName: "CACHE", SourceKey: "items", Generation: 1}
			rowCounts := []int{16, 16, 16, 16}

			var firstSide, secondSide string
			var first, second testing.BenchmarkResult
			if phase == "control" {
				firstSide, secondSide = "same_a", "same_b"
				firstMaterializer := ch031PromotedBatchFixture(t, rowCounts)
				secondMaterializer := ch031PromotedBatchFixture(t, rowCounts)
				firstResolver := firstMaterializer.ResolvePromotedBatch
				secondResolver := secondMaterializer.ResolvePromotedBatch
				ch031PromotedBatchControlV2CheckParity(t, firstMaterializer, secondMaterializer, source, paths)
				first = ch031PromotedBatchControlV2Measure(t, func() (ColumnarBatch, bool, error) {
					return firstResolver(source, paths)
				})
				second = ch031PromotedBatchControlV2Measure(t, func() (ColumnarBatch, bool, error) {
					return secondResolver(source, paths)
				})
			} else {
				baselineMaterializer := ch031PromotedBatchFixture(t, rowCounts)
				candidateMaterializer := ch031PromotedBatchFixture(t, rowCounts)
				baseline := baselineMaterializer.ResolvePromotedBatch
				candidate := candidateMaterializer.resolvePromotedBatchCanonicalCandidate
				ch031PromotedBatchControlV2CheckParity(t, baselineMaterializer, candidateMaterializer, source, paths)
				baselineMeasure := func() testing.BenchmarkResult {
					return ch031PromotedBatchControlV2Measure(t, func() (ColumnarBatch, bool, error) {
						return baseline(source, paths)
					})
				}
				candidateMeasure := func() testing.BenchmarkResult {
					return ch031PromotedBatchControlV2Measure(t, func() (ColumnarBatch, bool, error) {
						return candidate(source, paths)
					})
				}
				if pair%2 == 1 {
					firstSide, secondSide = "baseline", "candidate"
					first, second = baselineMeasure(), candidateMeasure()
				} else {
					firstSide, secondSide = "candidate", "baseline"
					first, second = candidateMeasure(), baselineMeasure()
				}
			}
			t.Logf("CH031V2 arm workload=%d phase=%s pair=%d side=%s ns/op=%d B/op=%d allocs/op=%d",
				workload, phase, pair, firstSide, first.NsPerOp(), first.AllocedBytesPerOp(), first.AllocsPerOp())
			t.Logf("CH031V2 arm workload=%d phase=%s pair=%d side=%s ns/op=%d B/op=%d allocs/op=%d",
				workload, phase, pair, secondSide, second.NsPerOp(), second.AllocedBytesPerOp(), second.AllocsPerOp())
			ch031PromotedBatchControlV2CheckHost(t, phase, "after", workload, pair)
		}
	}
	t.Logf("CH031V2 complete phase=%s", phase)
}

func ch031PromotedBatchControlV2Paths(count int) []ColumnarJSONSubcolumnRequest {
	paths := []ColumnarJSONSubcolumnRequest{
		{Field: "doc", Path: "$.id"},
		{Field: "doc", Path: "$.score"},
		{Field: "doc", Path: "$.rank"},
		{Field: "doc", Path: "$.age"},
	}
	return paths[:count]
}

func ch031PromotedBatchControlV2Measure(
	t *testing.T,
	resolve func() (ColumnarBatch, bool, error),
) testing.BenchmarkResult {
	t.Helper()
	return testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			batch, available, err := resolve()
			if err != nil {
				b.Fatal(err)
			}
			ch031PromotedBatchControlV2Batch = batch
			ch031PromotedBatchControlV2Available = available
		}
	})
}

func ch031PromotedBatchControlV2CheckParity(
	t *testing.T,
	baseline, candidate *JSONSubcolumnAutoMaterializer,
	source JSONSubcolumnAutoSource,
	paths []ColumnarJSONSubcolumnRequest,
) {
	t.Helper()
	want, wantAvailable, wantErr := baseline.ResolvePromotedBatch(source, paths)
	got, gotAvailable, gotErr := candidate.resolvePromotedBatchCanonicalCandidate(source, paths)
	if !reflect.DeepEqual(got, want) || gotAvailable != wantAvailable {
		t.Fatalf("candidate parity mismatch: batch=%#v/%#v available=%t/%t", got, want, gotAvailable, wantAvailable)
	}
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("candidate error parity mismatch: %v / %v", gotErr, wantErr)
	}
	if gotErr != nil && gotErr.Error() != wantErr.Error() {
		t.Fatalf("candidate error = %v, baseline error = %v", gotErr, wantErr)
	}
	if candidate.Stats() != baseline.Stats() {
		t.Fatalf("candidate stats = %+v, baseline stats = %+v", candidate.Stats(), baseline.Stats())
	}
}

func ch031PromotedBatchControlV2CheckHost(t *testing.T, phase, point string, workload, pair int) {
	t.Helper()
	loadavg, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		t.Skipf("CH031V2 host sample unavailable at %s workload=%d pair=%d: %v", point, workload, pair, err)
	}
	sample, failed, parseErr := ch031PromotedBatchControlV2ParseHostSample(string(loadavg), runtime.NumCPU())
	if parseErr != nil {
		t.Skipf("CH031V2 invalid host sample at %s workload=%d pair=%d: %v", point, workload, pair, parseErr)
	}
	status := "pass"
	if len(failed) != 0 {
		status = "skip"
	}
	t.Logf("CH031V2 gate phase=%s point=%s workload=%d pair=%d load=%.2f/%.2f/%.2f runnable=%d cpus=%d status=%s failed=%s",
		phase, point, workload, pair, sample.loads[0], sample.loads[1], sample.loads[2], sample.runnable, sample.cpus, status, strings.Join(failed, ","))
	if len(failed) != 0 {
		t.Skipf("CH031V2 host gate failed at %s workload=%d pair=%d: %s", point, workload, pair, strings.Join(failed, ","))
	}
}

type ch031PromotedBatchControlV2HostSample struct {
	loads    [3]float64
	runnable int
	cpus     int
}

func ch031PromotedBatchControlV2ParseHostSample(contents string, cpus int) (ch031PromotedBatchControlV2HostSample, []string, error) {
	fields := strings.Fields(contents)
	if len(fields) < 4 {
		return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("loadavg must contain three averages and a runnable field")
	}
	if cpus < 1 {
		return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("CPU count must be positive")
	}

	sample := ch031PromotedBatchControlV2HostSample{cpus: cpus}
	for index := range sample.loads {
		value, err := strconv.ParseFloat(fields[index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("invalid load average %q", fields[index])
		}
		sample.loads[index] = value
	}
	runnableFields := strings.Split(fields[3], "/")
	if len(runnableFields) != 2 {
		return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("invalid runnable field %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableFields[0])
	if err != nil {
		return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("invalid runnable count %q", runnableFields[0])
	}
	total, err := strconv.Atoi(runnableFields[1])
	if err != nil || runnable < 0 || total < runnable {
		return ch031PromotedBatchControlV2HostSample{}, nil, fmt.Errorf("inconsistent runnable field %q", fields[3])
	}
	sample.runnable = runnable

	failed := make([]string, 0, 5)
	for index, name := range []string{"load1", "load5", "load15"} {
		if sample.loads[index] > 8 {
			failed = append(failed, name)
		}
	}
	if sample.runnable > 8 {
		failed = append(failed, "runnable")
	}
	if sample.cpus != 32 {
		failed = append(failed, "cpus")
	}
	return sample, failed, nil
}

func TestCH031PromotedBatchControlV2HostSampleParser(t *testing.T) {
	tests := []struct {
		name       string
		loadavg    string
		cpus       int
		wantFailed []string
		wantError  bool
	}{
		{name: "eligible", loadavg: "0.10 0.20 0.30 1/100 123", cpus: 32},
		{name: "load-and-runnable", loadavg: "1.00 8.01 9.00 9/100 123", cpus: 32, wantFailed: []string{"load5", "load15", "runnable"}},
		{name: "cpu-count", loadavg: "0.10 0.20 0.30 1/100 123", cpus: 16, wantFailed: []string{"cpus"}},
		{name: "malformed", loadavg: "not a load sample", cpus: 32, wantError: true},
		{name: "nonfinite", loadavg: "NaN 0.20 0.30 1/100 123", cpus: 32, wantError: true},
		{name: "inconsistent-runnable", loadavg: "0.10 0.20 0.30 2/1 123", cpus: 32, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, failed, err := ch031PromotedBatchControlV2ParseHostSample(test.loadavg, test.cpus)
			if (err != nil) != test.wantError {
				t.Fatalf("parse error = %v, wantError %t", err, test.wantError)
			}
			if err == nil {
				if len(failed) != len(test.wantFailed) {
					t.Fatalf("failed gates = %v, want %v", failed, test.wantFailed)
				}
				for index := range failed {
					if failed[index] != test.wantFailed[index] {
						t.Fatalf("failed gates = %v, want %v", failed, test.wantFailed)
					}
				}
			}
		})
	}
}
