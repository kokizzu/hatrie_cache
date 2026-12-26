package hatSchema

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

// Compare the public indexed lookup with the unindexed SQL predicate on
// every six-token document over two query terms and one filler.
func TestFTS122PositionParity(t *testing.T) {
	src := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for id := 0; id < 729; id++ {
		var words [6]string
		n := id
		for i := range words {
			words[i] = []string{"alpha", "beta", "other"}[n%3]
			n /= 3
		}
		if _, err := src.Insert(Row{"id": int64(id), "body": strings.Join(words[:], " ")}); err != nil {
			t.Fatal(err)
		}
	}
	adapter := SQLResolverAdapter{Sources: map[string]*MaterializedSource{"docs": src}}
	type query struct {
		text string
		gap  int
	}
	want := make(map[query][]hatSql.Row)
	for bits := 0; bits < 8; bits++ {
		var words [3]string
		for i := range words {
			words[i] = []string{"alpha", "beta"}[(bits>>i)&1]
		}
		for _, gap := range []int{0, 1, 3} {
			q := query{strings.Join(words[:], " "), gap}
			sql := fmt.Sprintf("FROM CACHE('docs') AS doc WHERE CONTAINS_PROXIMITY(doc.body, '%s', %d) SELECT doc.id", q.text, gap)
			result, err := hatSql.ExecuteSQLQueryContext(context.Background(), sql, adapter, hatSql.SQLQueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want[q] = result.Rows
		}
	}
	if _, err := src.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}
	for q, rows := range want {
		got := src.LookupText("body", q.text, q.gap)
		if len(got) != len(rows) {
			t.Fatalf("%v: %d rows, want %d", q, len(got), len(rows))
		}
		for i, row := range rows {
			if got[i]["id"] != row["id"] {
				t.Fatalf("%v row %d: got %v, want %v", q, i, got[i]["id"], row["id"])
			}
		}
	}
}

type fts122Case struct {
	name, body, query string
	gap               int
	match             bool
}

var fts122Cases = []fts122Case{
	{"exhausted", "beta " + strings.Repeat("alpha ", 128), "alpha beta", 0, false},
	{"third", "gamma " + strings.Repeat("alpha beta ", 64), "alpha beta gamma", 1, false},
	{"late", strings.Repeat("alpha ", 128) + "beta", "alpha beta", 0, true},
	{"gap", "alpha x x alpha x beta", "alpha beta", 1, true},
	{"repeated", "alpha alpha beta", "alpha alpha beta", 0, true},
	{"short", "beta alpha", "alpha beta", 0, false},
	{"missing", "alpha beta", "alpha missing", 0, false},
	{"single", "alpha", "alpha", 0, true},
}

func (tc fts122Case) setup(tb testing.TB) *MaterializedSource {
	src := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for i := 0; i < 128; i++ {
		if _, err := src.Insert(Row{"id": int64(i), "body": tc.body}); err != nil {
			tb.Fatal(err)
		}
	}
	if _, err := src.BuildTextIndex("body"); err != nil {
		tb.Fatal(err)
	}
	return src
}

func TestFTS122Lookup(t *testing.T) {
	for _, tc := range fts122Cases {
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
			t.Logf("FTS122 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkFTS122Lookup(b *testing.B) {
	for _, tc := range fts122Cases {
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
