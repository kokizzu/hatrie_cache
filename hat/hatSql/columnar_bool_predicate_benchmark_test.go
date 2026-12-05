package hatSql

import (
	"context"
	"errors"
	"testing"
)

type packedBooleanPredicateBenchmarkResolver struct {
	batch ColumnarBatch
}

func (resolver packedBooleanPredicateBenchmarkResolver) ResolveSQLSource(string, string) ([]Row, error) {
	return nil, errors.New("row source must not be resolved for a packed boolean predicate")
}

func (resolver packedBooleanPredicateBenchmarkResolver) ResolveSQLColumnarSource(string, string, []string) (ColumnarBatch, bool, error) {
	return resolver.batch, true, nil
}

func BenchmarkSQLColumnarPackedBooleanPredicate(b *testing.B) {
	const rows = 4096
	values := make([]interface{}, rows)
	for row := range values {
		values[row] = row&1 == 0
	}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: rows}
	batch.PackBooleanColumns()
	resolver := packedBooleanPredicateBenchmarkResolver{batch: batch}
	query := "FROM CACHE('events') SELECT active WHERE active = true"
	b.ReportAllocs()
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		result, err := ExecuteSQLQueryParameters(context.Background(), query, resolver, nil, SQLQueryOptions{MaxRows: rows + 1})
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != rows/2 {
			b.Fatalf("result rows = %d, want %d", len(result.Rows), rows/2)
		}
	}
}

func BenchmarkSQLColumnarPackedBooleanPredicateSparseAABaseline(b *testing.B) {
	const rows = 4096
	workloads := []struct {
		name string
		hits int
	}{
		{name: "zero", hits: 0},
		{name: "one", hits: 1},
		{name: "one-in-64", hits: rows / 64},
		{name: "half", hits: rows / 2},
		{name: "all", hits: rows},
	}
	for _, workload := range workloads {
		values := make([]interface{}, rows)
		for row := range values {
			switch workload.name {
			case "one":
				values[row] = row == rows/2
			case "one-in-64":
				values[row] = row%64 == 0
			case "half":
				values[row] = row&1 == 0
			case "all":
				values[row] = true
			default:
				values[row] = false
			}
		}
		batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: rows}
		batch.PackBooleanColumns()
		resolver := packedBooleanPredicateBenchmarkResolver{batch: batch}
		for _, arm := range []string{"baseline-a", "baseline-b"} {
			b.Run(workload.name+"/"+arm, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					result, err := ExecuteSQLQueryParameters(context.Background(), "FROM CACHE('events') SELECT active WHERE active = true", resolver, nil, SQLQueryOptions{MaxRows: rows + 1})
					if err != nil {
						b.Fatal(err)
					}
					if len(result.Rows) != workload.hits {
						b.Fatalf("result rows = %d, want %d", len(result.Rows), workload.hits)
					}
				}
			})
		}
	}
}
