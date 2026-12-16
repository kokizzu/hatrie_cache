package hatSql

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

var correlatedScalarLookupBenchmarkSink SQLQueryResult

func BenchmarkSQLCorrelatedScalarLookupAA(b *testing.B) {
	if !sqlC99CorrelatedScalarLookupHostEligible(b) {
		return
	}
	query, want := sqlC99CorrelatedScalarLookupWorkload(512, 256)
	for block := 0; block < 10; block++ {
		runArm := func(arm string) {
			b.Run(fmt.Sprintf("block_%02d/%s", block, arm), func(b *testing.B) {
				sqlC99RunCorrelatedScalarLookupBenchmark(b, query, want, SQLQueryOptions{})
			})
		}
		if block%2 == 0 {
			runArm("A")
			runArm("B")
		} else {
			runArm("B")
			runArm("A")
		}
	}
}

func BenchmarkSQLCorrelatedScalarLookupFixedBatchAA(b *testing.B) {
	if !sqlC99CorrelatedScalarLookupHostEligible(b) {
		return
	}
	query, want := sqlC99CorrelatedScalarLookupWorkload(512, 256)
	for block := 0; block < 10; block++ {
		runArm := func(arm string) {
			b.Run(fmt.Sprintf("block_%02d/%s", block, arm), func(b *testing.B) {
				sqlC99RunCorrelatedScalarLookupFixedBatch(b, query, want, 16)
			})
		}
		if block%2 == 0 {
			runArm("A")
			runArm("B")
		} else {
			runArm("B")
			runArm("A")
		}
	}
}

func BenchmarkSQLCorrelatedScalarLookupPaired(b *testing.B) {
	if !sqlC99CorrelatedScalarLookupHostEligible(b) {
		return
	}
	for _, workload := range []struct {
		name         string
		outer, inner int
	}{
		{name: "large_512x256", outer: 512, inner: 256},
		{name: "small_4x4", outer: 4, inner: 4},
	} {
		query, want := sqlC99CorrelatedScalarLookupWorkload(workload.outer, workload.inner)
		b.Run(workload.name, func(b *testing.B) {
			for block := 0; block < 10; block++ {
				runCandidate := func() {
					b.Run(fmt.Sprintf("block_%02d/candidate", block), func(b *testing.B) {
						sqlC99RunCorrelatedScalarLookupBenchmark(b, query, want, SQLQueryOptions{})
					})
				}
				runFallback := func() {
					b.Run(fmt.Sprintf("block_%02d/fallback", block), func(b *testing.B) {
						sqlC99RunCorrelatedScalarLookupBenchmark(b, query, want, SQLQueryOptions{DisableNativeDataflow: true})
					})
				}
				if block%2 == 0 {
					runCandidate()
					runFallback()
				} else {
					runFallback()
					runCandidate()
				}
			}
		})
	}
}

func sqlC99RunCorrelatedScalarLookupBenchmark(b *testing.B, query string, want []SQLRow, options SQLQueryOptions) {
	b.Helper()
	b.ReportAllocs()
	var result SQLQueryResult
	for iteration := 0; iteration < b.N; iteration++ {
		var err error
		result, err = ExecuteSQLQueryContext(context.Background(), query, nil, options)
		if err != nil {
			b.Fatalf("ExecuteSQLQueryContext() error = %v", err)
		}
	}
	b.StopTimer()
	if !reflect.DeepEqual(result.Columns, []string{"label"}) {
		b.Fatalf("columns = %#v, want [label]", result.Columns)
	}
	if !reflect.DeepEqual(result.Rows, want) {
		b.Fatalf("rows differ: got %d, want %d", len(result.Rows), len(want))
	}
	correlatedScalarLookupBenchmarkSink = result
}

func sqlC99RunCorrelatedScalarLookupFixedBatch(b *testing.B, query string, want []SQLRow, batchSize int) {
	b.Helper()
	if batchSize <= 0 {
		b.Fatalf("batch size = %d, want a positive value", batchSize)
	}
	b.ReportAllocs()
	var result SQLQueryResult
	for iteration := 0; iteration < b.N; iteration++ {
		for call := 0; call < batchSize; call++ {
			var err error
			result, err = ExecuteSQLQueryContext(context.Background(), query, nil, SQLQueryOptions{})
			if err != nil {
				b.Fatalf("ExecuteSQLQueryContext() error = %v", err)
			}
		}
	}
	b.StopTimer()
	if !reflect.DeepEqual(result.Columns, []string{"label"}) {
		b.Fatalf("columns = %#v, want [label]", result.Columns)
	}
	if !reflect.DeepEqual(result.Rows, want) {
		b.Fatalf("rows differ: got %d, want %d", len(result.Rows), len(want))
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*batchSize), "ns/query")
	b.ReportMetric(float64(batchSize), "queries/op")
	correlatedScalarLookupBenchmarkSink = result
}

func sqlC99CorrelatedScalarLookupWorkload(outerRows, innerRows int) (string, []SQLRow) {
	var query strings.Builder
	query.Grow(outerRows*4 + innerRows*24 + 160)
	query.WriteString("FROM VALUES ")
	for key := 0; key < outerRows; key++ {
		if key > 0 {
			query.WriteString(", ")
		}
		query.WriteByte('(')
		query.WriteString(strconv.Itoa(key))
		query.WriteByte(')')
	}
	query.WriteString(" AS outer_rows(id) SELECT (FROM VALUES ")
	for key := 0; key < innerRows; key++ {
		if key > 0 {
			query.WriteString(", ")
		}
		query.WriteByte('(')
		query.WriteString(strconv.Itoa(key))
		query.WriteString(", 'value-")
		query.WriteString(strconv.Itoa(key))
		query.WriteString("')")
	}
	query.WriteString(" AS inner_rows(id, label) WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label")

	want := make([]SQLRow, outerRows)
	for key := range want {
		var value interface{}
		if key < innerRows {
			value = "value-" + strconv.Itoa(key)
		}
		want[key] = SQLRow{"label": value}
	}
	return query.String(), want
}

func sqlC99CorrelatedScalarLookupHostEligible(b *testing.B) bool {
	b.Helper()
	data, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		b.Fatalf("read /proc/loadavg: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) < 4 {
		b.Fatalf("unexpected /proc/loadavg format: %q", string(data))
	}
	load1, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		b.Fatalf("parse load1: %v", err)
	}
	runnableParts := strings.Split(fields[3], "/")
	if len(runnableParts) != 2 {
		b.Fatalf("unexpected runnable count: %q", fields[3])
	}
	runnable, err := strconv.Atoi(runnableParts[0])
	if err != nil {
		b.Fatalf("parse runnable count: %v", err)
	}
	logicalCPUs := runtime.NumCPU()
	eligible := logicalCPUs == 32 && load1 <= 16 && runnable <= 16
	fmt.Printf("host_gate load1=%.2f runnable=%d logical_cpus=%d gomaxprocs=%d eligible=%t\n", load1, runnable, logicalCPUs, runtime.GOMAXPROCS(0), eligible)
	if !eligible {
		b.Skipf("host gate ineligible: require load1 and runnable <= 16 on 32 logical CPUs; no timing started")
	}
	return true
}
