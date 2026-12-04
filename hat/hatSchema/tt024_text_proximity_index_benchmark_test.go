package hatSchema

import (
	"context"
	"fmt"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func BenchmarkTT024PhraseScan(b *testing.B) {
	_, adapter := benchmarkTT024TextSource(b, false)
	benchmarkTT024PhraseQuery(b, adapter)
}

func BenchmarkTT024PhraseIndexed(b *testing.B) {
	_, adapter := benchmarkTT024TextSource(b, true)
	benchmarkTT024PhraseQuery(b, adapter)
}

func BenchmarkTT024TextIndexUnion(b *testing.B) {
	for _, benchmark := range []struct {
		name      string
		body      func(int) string
		queries   []hatSql.SQLTextProximityQuery
		wantRows  int
	}{
		{
			name: "sparse_40",
			body: func(index int) string {
				switch index % 1_000 {
				case 0:
					return "fast cache"
				case 500:
					return "slow cache"
				default:
					return "unrelated document"
				}
			},
			queries:  []hatSql.SQLTextProximityQuery{{Query: "fast cache"}, {Query: "slow cache"}},
			wantRows: 40,
		},
		{
			name: "overlap_40",
			body: func(index int) string {
				switch index % 2_000 {
				case 0:
					return "fast cache and slow cache"
				case 500, 1_500:
					return "slow cache"
				case 1_000:
					return "fast cache"
				default:
					return "unrelated document"
				}
			},
			queries:  []hatSql.SQLTextProximityQuery{{Query: "fast cache"}, {Query: "slow cache"}},
			wantRows: 40,
		},
		{
			name: "dense_90",
			body: func(index int) string {
				if index < 18_000 {
					return "dense match other phrase"
				}
				return "unrelated document"
			},
			queries:  []hatSql.SQLTextProximityQuery{{Query: "dense match"}, {Query: "other phrase"}},
			wantRows: 18_000,
		},
	} {
		b.Run(benchmark.name, func(b *testing.B) {
			source := benchmarkTT024TextUnionSource(b, benchmark.body)
			measureTT024TextUnion(b, source, benchmark.queries, benchmark.wantRows)
		})
	}
}

func BenchmarkTT024TextIndexBuild(b *testing.B) {
	source, _ := benchmarkTT024TextSource(b, false)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := source.BuildTextIndex("body"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTT024TextIndexMarshal(b *testing.B) {
	source, _ := benchmarkTT024TextSource(b, true)
	wire, err := source.MarshalTextIndex("body")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(wire)))
	b.ResetTimer()
	for b.Loop() {
		_, err := source.MarshalTextIndex("body")
		if err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(wire)), "wire-bytes")
}

func BenchmarkTT024TextIndexRestore(b *testing.B) {
	indexed, _ := benchmarkTT024TextSource(b, true)
	wire, err := indexed.MarshalTextIndex("body")
	if err != nil {
		b.Fatal(err)
	}
	source, _ := benchmarkTT024TextSource(b, false)
	b.SetBytes(int64(len(wire)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := source.RestoreTextIndex("body", wire); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(wire)), "wire-bytes")
}

func benchmarkTT024TextSource(b *testing.B, indexed bool) (*MaterializedSource, SQLResolverAdapter) {
	b.Helper()
	source := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for index := 0; index < 20_000; index++ {
		body := fmt.Sprintf("alpha unrelated document %d", index)
		if index%1_000 == 0 {
			body = "alpha beta gamma release notes"
		}
		if _, err := source.Insert(Row{"id": int64(index), "body": body}); err != nil {
			b.Fatal(err)
		}
	}
	if indexed {
		if _, err := source.BuildTextIndex("body"); err != nil {
			b.Fatal(err)
		}
	}
	return source, SQLResolverAdapter{Sources: map[string]*MaterializedSource{"docs": source}}
}

func benchmarkTT024TextUnionSource(b *testing.B, body func(int) string) *MaterializedSource {
	b.Helper()
	source := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for index := 0; index < 20_000; index++ {
		if _, err := source.Insert(Row{"id": int64(index), "body": body(index)}); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := source.BuildTextIndex("body"); err != nil {
		b.Fatal(err)
	}
	return source
}

func measureTT024TextUnion(b *testing.B, source *MaterializedSource, queries []hatSql.SQLTextProximityQuery, wantRows int) {
	b.Helper()
	b.ReportAllocs()
	b.ReportMetric(20_000, "rows/source")
	b.ReportMetric(float64(wantRows), "rows/result")
	b.ResetTimer()
	for b.Loop() {
		rows, available := source.lookupTextUnion("body", queries)
		if !available || len(rows) != wantRows {
			b.Fatalf("lookupTextUnion() = (%d rows, available %t), want (%d, true)", len(rows), available, wantRows)
		}
	}
}

func benchmarkTT024PhraseQuery(b *testing.B, adapter SQLResolverAdapter) {
	b.Helper()
	const query = "FROM CACHE('docs') AS doc WHERE CONTAINS_PHRASE(doc.body, 'alpha beta') SELECT doc.id"
	b.ReportAllocs()
	b.ReportMetric(20_000, "rows/source")
	b.ReportMetric(20, "rows/result")
	b.ResetTimer()
	for b.Loop() {
		result, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, adapter, hatSql.SQLQueryOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 20 {
			b.Fatalf("rows = %d, want 20", len(result.Rows))
		}
	}
}
