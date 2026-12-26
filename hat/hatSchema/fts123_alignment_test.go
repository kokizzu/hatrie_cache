package hatSchema

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

var fts123Cases = []fts122Case{
	{"late", strings.Repeat("alpha ", 128) + "beta", "alpha beta", 0, true},
	{"third", strings.Repeat("alpha beta ", 64) + "gamma", "alpha beta gamma", 0, true},
	{"pastEnd", strings.Repeat("alpha ", 128) + "other beta", "alpha beta", 0, false},
	{"between", "alpha x x beta alpha beta", "alpha beta", 0, true},
	{"repeat", "alpha alpha x alpha alpha beta", "alpha alpha beta", 0, true},
	{"first", "alpha beta alpha beta", "alpha beta", 0, true},
	{"exhausted", "beta " + strings.Repeat("alpha ", 128), "alpha beta", 0, false},
	// A jump to beta's position minus one would skip the second alpha.
	{"bounded", "alpha x alpha x beta", "alpha beta", 1, true},
}

func TestFTS123Alignment(t *testing.T) {
	for _, tc := range fts123Cases {
		t.Run(tc.name, func(t *testing.T) {
			src := tc.setup(t)
			rows := src.LookupText("body", tc.query, tc.gap)
			want := 0
			if tc.match {
				want = 128
			}
			if len(rows) != want {
				t.Fatalf("got %d rows, want %d", len(rows), want)
			}
			for i, row := range rows {
				if row["id"] != int64(i) || row["body"] != tc.body {
					t.Fatalf("unexpected row %d", i)
				}
			}
			allocs := testing.AllocsPerRun(5, func() { src.LookupText("body", tc.query, tc.gap) })
			t.Logf("FTS123 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS123ExactSQL(t *testing.T) {
	src := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for _, tc := range fts123Cases {
		if _, err := src.Insert(Row{"id": tc.name, "body": tc.body}); err != nil {
			t.Fatal(err)
		}
	}
	adapter := SQLResolverAdapter{Sources: map[string]*MaterializedSource{"docs": src}}
	want := make(map[string][]hatSql.Row)
	for _, query := range []string{"alpha beta", "alpha beta gamma", "alpha alpha beta", "beta alpha beta", "alpha beta alpha beta"} {
		sql := fmt.Sprintf("FROM CACHE('docs') AS doc WHERE CONTAINS_PHRASE(doc.body, '%s') SELECT doc.id", query)
		result, err := hatSql.ExecuteSQLQueryContext(context.Background(), sql, adapter, hatSql.SQLQueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		want[query] = result.Rows
	}
	if _, err := src.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}
	for query, rows := range want {
		got := src.LookupText("body", query, 0)
		if len(got) != len(rows) {
			t.Fatalf("%q: got %d rows, want %d", query, len(got), len(rows))
		}
		for i, row := range rows {
			if got[i]["id"] != row["id"] {
				t.Fatalf("%q row %d: got %v, want %v", query, i, got[i]["id"], row["id"])
			}
		}
	}
}

func BenchmarkFTS123Alignment(b *testing.B) {
	for _, tc := range fts123Cases {
		b.Run(tc.name, func(b *testing.B) {
			src := tc.setup(b)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				src.LookupText("body", tc.query, tc.gap)
			}
		})
	}
}
