package hatSql

import (
	"strconv"
	"testing"
	"time"
)

var c210TypedTableHistogramSink TypedTableHistogram

func BenchmarkTypedTableHistogram(b *testing.B) {
	table := newC209TypedTableStatsBenchmarkTable(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		histogram, err := table.Histogram("score", TypedTableHistogramOptions{Bins: 32})
		if err != nil {
			b.Fatal(err)
		}
		c210TypedTableHistogramSink = histogram
	}
}

func BenchmarkTypedTableHistogramUncached(b *testing.B) {
	for _, test := range []struct {
		name string
		kind TypedTableKind
	}{
		{name: "int64", kind: TypedTableInt64},
		{name: "float64", kind: TypedTableFloat64},
	} {
		b.Run(test.name, func(b *testing.B) {
			table := newC210TypedTableHistogramUncachedBenchmarkTable(b, test.kind)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				histogram, err := table.Histogram("score", TypedTableHistogramOptions{Bins: 32})
				if err != nil {
					b.Fatal(err)
				}
				c210TypedTableHistogramSink = histogram
			}
		})
	}
}

func newC210TypedTableHistogramUncachedBenchmarkTable(b *testing.B, kind TypedTableKind) *TypedTable {
	b.Helper()
	table, err := NewTypedTable(TypedTableSchema{
		Name:    "events",
		Columns: []TypedTableColumn{{Name: "score", Kind: kind}},
		TTL: TypedTableTTLOptions{
			Mode:     TypedTableTTLProcessingTime,
			Lifetime: time.Hour,
			Clock:    func() time.Time { return time.Unix(1, 0) },
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	for row := 0; row < 10_000; row++ {
		value := TypedInt64(int64(row - 5_000))
		if kind == TypedTableFloat64 {
			value = TypedFloat64(float64(row-5_000) / 4)
		}
		if _, err := table.Upsert(strconv.Itoa(row), []TypedTableValue{value}); err != nil {
			b.Fatal(err)
		}
	}
	return table
}
