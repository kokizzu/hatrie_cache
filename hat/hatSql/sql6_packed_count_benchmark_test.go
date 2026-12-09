package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

type sql6PackedCountBenchmarkWorkload struct {
	name     string
	query    string
	resolver sqlColumnarCountMetadataResolver
	want     int64
	layout   string
}

func sql6PackedCountBenchmarkValues(rows, nonNullEvery int) ([]interface{}, int64) {
	values := make([]interface{}, rows)
	var count int64
	for row := range values {
		if row%nonNullEvery == 0 {
			values[row] = int64(row)
			count++
		}
	}
	return values, count
}

func sql6PackedCountBenchmarkWorkloads() []sql6PackedCountBenchmarkWorkload {
	const countFieldQuery = "SELECT COUNT(value) AS total FROM CACHE('items')"
	workloads := make([]sql6PackedCountBenchmarkWorkload, 0, 8)
	for _, rows := range []int{4096, 100000} {
		values, count := sql6PackedCountBenchmarkValues(rows, 4)
		batch := sql6PackedCountBatch(values)
		workloads = append(workloads, sql6PackedCountBenchmarkWorkload{
			name:     fmt.Sprintf("packed_%d_75pct_null", rows),
			query:    countFieldQuery,
			resolver: sqlColumnarCountMetadataResolver{batch: batch},
			want:     count,
			layout:   "packed",
		})
	}
	for _, rows := range []int{16, 4096} {
		values, count := sql6PackedCountBenchmarkValues(rows, 1)
		workloads = append(workloads, sql6PackedCountBenchmarkWorkload{
			name:     fmt.Sprintf("plain_%d", rows),
			query:    countFieldQuery,
			resolver: sqlColumnarCountMetadataResolver{batch: ColumnarBatch{Columns: map[string][]interface{}{"value": values}, Rows: rows}},
			want:     count,
			layout:   "plain",
		})

		numericBatch := ColumnarBatch{Columns: map[string][]interface{}{"value": values}, Rows: rows}
		numericBatch.PackNumericColumns()
		workloads = append(workloads, sql6PackedCountBenchmarkWorkload{
			name:     fmt.Sprintf("numeric_%d", rows),
			query:    countFieldQuery,
			resolver: sqlColumnarCountMetadataResolver{batch: numericBatch},
			want:     count,
			layout:   "numeric",
		})
	}
	filteredValues, _ := sql6PackedCountBenchmarkValues(4096, 4)
	var filteredCount int64
	for row, value := range filteredValues {
		if value != nil && row >= 2048 {
			filteredCount++
		}
	}
	workloads = append(workloads, sql6PackedCountBenchmarkWorkload{
		name:     "filtered_packed_4096_75pct_null",
		query:    "FROM CACHE('items') AS item WHERE item.value >= 2048 SELECT COUNT(item.value) AS total",
		resolver: sqlColumnarCountMetadataResolver{batch: sql6PackedCountBatch(filteredValues)},
		want:     filteredCount,
		layout:   "packed",
	})
	workloads = append(workloads, sql6PackedCountBenchmarkWorkload{
		name:     "count_star_metadata_100000",
		query:    "SELECT COUNT(*) AS total FROM CACHE('items')",
		resolver: sqlColumnarCountMetadataResolver{batch: ColumnarBatch{Rows: 100000}},
		want:     100000,
		layout:   "metadata",
	})
	return workloads
}

func TestSQL6PackedCountBenchmarkWorkloads(t *testing.T) {
	workloads := sql6PackedCountBenchmarkWorkloads()
	if len(workloads) != 8 {
		t.Fatalf("workload count = %d, want 8", len(workloads))
	}
	for _, workload := range workloads {
		t.Run(workload.name, func(t *testing.T) {
			batch := workload.resolver.batch
			switch workload.layout {
			case "packed":
				column, ok := batch.PackedColumns["value"]
				if !ok || column.RowCount() != batch.Rows {
					t.Fatalf("packed value column is invalid: present=%t rows=%d logical=%d", ok, column.RowCount(), batch.Rows)
				}
				if len(column.Values)*4 != batch.Rows {
					t.Fatalf("packed dense values = %d for %d rows, want exactly 75%% NULL", len(column.Values), batch.Rows)
				}
			case "plain":
				if len(batch.Columns["value"]) != batch.Rows {
					t.Fatalf("plain value rows = %d, want %d", len(batch.Columns["value"]), batch.Rows)
				}
			case "numeric":
				column, ok := batch.NumericColumns["value"]
				if !ok || column.RowCount() != batch.Rows {
					t.Fatalf("numeric value column is invalid: present=%t rows=%d logical=%d", ok, column.RowCount(), batch.Rows)
				}
			case "metadata":
				if batch.Rows != int(workload.want) {
					t.Fatalf("metadata rows = %d, want %d", batch.Rows, workload.want)
				}
			default:
				t.Fatalf("unknown workload layout %q", workload.layout)
			}
			result, err := ExecuteSQLQueryParameters(context.Background(), workload.query, workload.resolver, nil, SQLQueryOptions{})
			if err != nil {
				t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
			}
			if want := []SQLRow{{"total": workload.want}}; !reflect.DeepEqual(result.Rows, want) {
				t.Fatalf("query rows = %#v, want %#v", result.Rows, want)
			}
		})
	}
}

var sql6PackedCountBenchmarkResult SQLQueryResult

func benchmarkSQL6PackedCountCurrentPath(b *testing.B, workload sql6PackedCountBenchmarkWorkload) {
	b.ReportAllocs()
	b.ResetTimer()
	var result SQLQueryResult
	for iteration := 0; iteration < b.N; iteration++ {
		var err error
		result, err = ExecuteSQLQueryParameters(context.Background(), workload.query, workload.resolver, nil, SQLQueryOptions{})
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	sql6PackedCountBenchmarkResult = result
}

func benchmarkSQL6PackedCountCurrentPathArmA(b *testing.B, workload sql6PackedCountBenchmarkWorkload) {
	benchmarkSQL6PackedCountCurrentPath(b, workload)
}

func benchmarkSQL6PackedCountCurrentPathArmB(b *testing.B, workload sql6PackedCountBenchmarkWorkload) {
	benchmarkSQL6PackedCountCurrentPath(b, workload)
}

func BenchmarkSQL6PackedCountCurrentPathAA(b *testing.B) {
	for _, workload := range sql6PackedCountBenchmarkWorkloads() {
		workload := workload
		b.Run(workload.name, func(b *testing.B) {
			for pair := 1; pair <= 8; pair++ {
				pair := pair
				b.Run(fmt.Sprintf("pair_%02d", pair), func(b *testing.B) {
					runArmA := func() {
						b.Run("arm_A", func(b *testing.B) {
							benchmarkSQL6PackedCountCurrentPathArmA(b, workload)
						})
					}
					runArmB := func() {
						b.Run("arm_B", func(b *testing.B) {
							benchmarkSQL6PackedCountCurrentPathArmB(b, workload)
						})
					}
					if pair%2 == 1 {
						runArmA()
						runArmB()
					} else {
						runArmB()
						runArmA()
					}
				})
			}
		})
	}
}
