package hatSchema

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestFTS142RepeatParity(t *testing.T) {
	src := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for id := 0; id < 256; id++ {
		var words [8]string
		for i := range words {
			words[i] = []string{"x", "Été"}[(id>>i)&1]
		}
		if _, err := src.Insert(Row{"id": int64(id), "body": strings.Join(words[:], "-")}); err != nil {
			t.Fatal(err)
		}
	}
	adapter := SQLResolverAdapter{Sources: map[string]*MaterializedSource{"docs": src}}
	type probe struct {
		query string
		gap   int
		ids   []int64
	}
	var probes []probe
	for count := 2; count <= 9; count++ {
		for _, gap := range []int{0, 1, 2, 8} {
			p := probe{query: "ÉTÉ" + strings.Repeat("_été", count-1), gap: gap}
			sql := fmt.Sprintf("FROM CACHE('docs') AS doc WHERE CONTAINS_PROXIMITY(doc.body, '%s', %d) SELECT doc.id", p.query, gap)
			result, err := hatSql.ExecuteSQLQueryContext(context.Background(), sql, adapter, hatSql.SQLQueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range result.Rows {
				p.ids = append(p.ids, row["id"].(int64))
			}
			probes = append(probes, p)
		}
	}
	if _, err := src.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}
	for _, p := range probes {
		assertTT024IDs(t, sqlRows(src.LookupText("body", p.query, p.gap)), p.ids)
	}
}

var fts142Cases = []fts122Case{
	{"shortfall", strings.Repeat("a ", 31), strings.Repeat("a ", 32), 0, false},
	{"broken", strings.Repeat("a a x ", 64), "a a a", 0, false},
	{"late", strings.Repeat("a x ", 64) + "a a a a", "a a a a", 0, true},
	{"spaced", "a x a x a", "a a a", 1, true},
	{"pair", "a a", "a a", 0, true},
	{"mixed", "a a b", "a a b", 0, true},
	{"missing", "a b", "z z", 1, false},
	{"single", "a a", "a", 0, true},
}

func TestFTS142Lookup(t *testing.T) {
	for _, tc := range fts142Cases {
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
			t.Logf("FTS142 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkFTS142Lookup(b *testing.B) {
	for _, tc := range fts142Cases {
		b.Run(tc.name, func(b *testing.B) {
			src := tc.setup(b)
			b.ReportAllocs()
			for b.Loop() {
				src.LookupText("body", tc.query, tc.gap)
			}
		})
	}
}
