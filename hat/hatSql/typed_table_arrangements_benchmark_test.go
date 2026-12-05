package hatSql_test

import (
	"fmt"
	"strconv"
	"testing"

	"hatrie_cache/hat/hatSql"
)

const typedTableArrangementBenchmarkRows = 10_000

var typedTableArrangementBenchmarkRowsResult []hatSql.Row

func BenchmarkTypedTableAggregateArrangements(b *testing.B) {
	table, changes := newTypedTableArrangementBenchmarkInput(b)
	definition := hatSql.TypedTableAggregateDefinition{GroupBy: []string{"team"}, SumField: "points"}
	b.Run("independent_two_consumers", func(b *testing.B) {
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			first, err := hatSql.NewTypedTableAggregate(table, definition)
			if err != nil {
				b.Fatal(err)
			}
			second, err := hatSql.NewTypedTableAggregate(table, definition)
			if err != nil {
				b.Fatal(err)
			}
			if err := first.Apply(changes); err != nil {
				b.Fatal(err)
			}
			if err := second.Apply(changes); err != nil {
				b.Fatal(err)
			}
			typedTableArrangementBenchmarkRowsResult = second.Rows()
		}
	})
	b.Run("shared_two_consumers", func(b *testing.B) {
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			arrangements, err := hatSql.NewTypedTableAggregateArrangements(table)
			if err != nil {
				b.Fatal(err)
			}
			first, err := arrangements.Acquire(definition)
			if err != nil {
				b.Fatal(err)
			}
			second, err := arrangements.Acquire(definition)
			if err != nil {
				b.Fatal(err)
			}
			if err := first.Apply(changes); err != nil {
				b.Fatal(err)
			}
			typedTableArrangementBenchmarkRowsResult = second.Rows()
			first.Release()
			second.Release()
		}
	})
}

func newTypedTableArrangementBenchmarkInput(b *testing.B) (*hatSql.TypedTable, []hatSql.TypedTableChange) {
	b.Helper()
	table, err := hatSql.NewTypedTable(hatSql.TypedTableSchema{
		Name: "scores",
		Columns: []hatSql.TypedTableColumn{
			{Name: "team", Kind: hatSql.TypedTableString},
			{Name: "points", Kind: hatSql.TypedTableInt64},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	for index := 0; index < typedTableArrangementBenchmarkRows; index++ {
		if _, err := table.Upsert("row-"+strconv.Itoa(index), []hatSql.TypedTableValue{hatSql.TypedString("team-" + strconv.Itoa(index%32)), hatSql.TypedInt64(int64(index % 100))}); err != nil {
			b.Fatal(err)
		}
	}
	changes, _, err := table.ChangesAfter(0, typedTableArrangementBenchmarkRows)
	if err != nil {
		b.Fatal(err)
	}
	return table, changes
}

var typedTableAggregateArrangementsActiveBenchmarkSink int

func BenchmarkTypedTableAggregateArrangementsActiveCount(b *testing.B) {
	for _, definitionCount := range []int{0, 1, 16, 64, 255} {
		definitionCount := definitionCount
		b.Run(fmt.Sprintf("definitions_%d", definitionCount), func(b *testing.B) {
			fields := []string{"key0", "key1", "key2", "key3", "key4", "key5", "key6", "key7"}
			columns := make([]hatSql.TypedTableColumn, len(fields))
			for index, field := range fields {
				columns[index] = hatSql.TypedTableColumn{Name: field, Kind: hatSql.TypedTableString}
			}
			table, err := hatSql.NewTypedTable(hatSql.TypedTableSchema{Name: "active-count", Columns: columns})
			if err != nil {
				b.Fatal(err)
			}
			arrangements, err := hatSql.NewTypedTableAggregateArrangements(table)
			if err != nil {
				b.Fatal(err)
			}
			for mask := 1; mask <= definitionCount; mask++ {
				groupBy := make([]string, 0, len(fields))
				for bit, field := range fields {
					if mask&(1<<bit) != 0 {
						groupBy = append(groupBy, field)
					}
				}
				if _, err := arrangements.Acquire(hatSql.TypedTableAggregateDefinition{GroupBy: groupBy}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				typedTableAggregateArrangementsActiveBenchmarkSink = arrangements.Active()
			}
		})
	}
}
