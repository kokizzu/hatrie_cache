package hatSql_test

import (
	"context"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

type fts082Query struct {
	resolver ngramSegmentResolver
	sql      string
	options  hatSql.QueryOptions
	want     string
}

func fts082Fixture(name string) fts082Query {
	const prefix = "FROM CACHE('events') SELECT name WHERE name LIKE "
	if name == "events" {
		return fts082Query{resolver: newColumnarNGramBenchmarkResolver(true),
			sql: prefix + "'%needle%'", want: "needle-value"}
	}
	rows, count, hit := 79, 79, 78
	literal, page := "needle", ""
	var opts hatSql.QueryOptions
	switch name {
	case "utf8":
		literal = "猫é"
	case "long":
		literal = strings.Repeat("abcdefgh", 5)
	case "partial":
		count = 15
	case "absent":
		count = 0
	case "limit":
		hit, page = 0, " LIMIT 1"
	case "single":
		rows, count, hit = 1, 1, 0
	case "offset":
		page = " LIMIT 1 OFFSET 1"
	case "unicodeCI":
		opts.Collation = hatSql.SQLCollationUnicodeCI
	case "firstMiss", "saturated":
	default:
		panic(name)
	}
	values := make([]any, rows)
	for i := range values {
		values[i] = "no"
	}
	want := "prefix" + literal
	if name == "unicodeCI" {
		want = "prefixNEEDLE"
	}
	values[hit] = want
	if name == "offset" {
		values[1] = "needle-first"
	}
	filters := make([]hatSql.ColumnarStringNGramBloomSegment, count)
	for i := range filters {
		if name == "saturated" || name == "long" {
			for j := range filters[i].Bits {
				filters[i].Bits[j] = ^uint64(0)
			}
		} else {
			filters[i].Add(values[i].(string))
		}
	}
	resolver := ngramSegmentResolver{
		batch: hatSql.ColumnarBatch{Columns: map[string][]any{"name": values}, Rows: rows},
		segments: &hatSql.ColumnarNumericSegments{RowsPerSegment: 1,
			StringNGramBloomFilters: map[string][]hatSql.ColumnarStringNGramBloomSegment{"name": filters}},
	}
	return fts082Query{resolver, prefix + "'%" + literal + "%'" + page, opts, want}
}

var fts082Cells = []string{"firstMiss", "saturated", "utf8", "long", "partial", "absent", "limit", "single", "events"}

func TestFTS082Costs(t *testing.T) {
	name := os.Getenv("FTS082_COST")
	if name == "" {
		t.Skip("run make inspect-fts082-costs")
	}
	if !slices.Contains(fts082Cells, name) || runtime.GOMAXPROCS(0) != 1 ||
		os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("need a public workload and one P with automatic GC disabled")
	}
	q := fts082Fixture(name)
	ctx := context.Background()
	run := func() {
		got, err := hatSql.ExecuteQueryParameters(ctx, q.sql, q.resolver, nil, q.options)
		if err != nil || len(got.Rows) != 1 || got.Rows[0]["name"] != q.want {
			t.Fatalf("rows=%v err=%v", got.Rows, err)
		}
	}
	run()
	run()
	var samples [10][2]uint64
	var before, after runtime.MemStats
	for i := range samples {
		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("collection during query")
		}
		samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
	}
	for i, sample := range samples {
		t.Logf("trigram-cost %s %d %d %d", name, i, sample[0], sample[1])
	}
}

func BenchmarkFTS082Public(b *testing.B) {
	for _, name := range fts082Cells {
		b.Run(name, func(b *testing.B) {
			q := fts082Fixture(name)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				got, err := hatSql.ExecuteQueryParameters(ctx, q.sql, q.resolver, nil, q.options)
				if err != nil || len(got.Rows) != 1 || got.Rows[0]["name"] != q.want {
					b.Fatalf("rows=%v err=%v", got.Rows, err)
				}
			}
		})
	}
}

func TestFTS082Public(t *testing.T) {
	for _, name := range append(fts082Cells, "offset", "unicodeCI") {
		t.Run(name, func(t *testing.T) {
			q := fts082Fixture(name)
			ctx := context.Background()
			got, err := hatSql.ExecuteQueryParameters(ctx, q.sql, q.resolver, nil, q.options)
			if err != nil || !reflect.DeepEqual(got.Columns, []string{"name"}) ||
				!reflect.DeepEqual(got.Rows, []hatSql.Row{{"name": q.want}}) {
				t.Fatalf("rows=%v columns=%v err=%v", got.Rows, got.Columns, err)
			}
			plan, err := hatSql.ExecuteQueryParameters(ctx, "EXPLAIN ANALYZE "+q.sql, q.resolver, nil, q.options)
			if err != nil {
				t.Fatal(err)
			}
			total := q.resolver.batch.Rows
			scanned, matched := total, 1
			if name == "offset" {
				matched = 2
			}
			if name != "unicodeCI" {
				literal := strings.Split(q.sql, "%")[1]
				width := q.resolver.segments.RowsPerSegment
				for i, f := range q.resolver.segments.StringNGramBloomFilters["name"] {
					if !f.MayContainSubstring(literal) {
						scanned -= min(width, total-i*width)
					}
				}
			}
			filter, pruning := false, false
			for _, step := range plan.Plan {
				switch step.Node {
				case "COLUMNAR LIKE FILTER":
					filter = step.ActualInputRows != nil && *step.ActualInputRows == scanned &&
						step.ActualOutputRows != nil && *step.ActualOutputRows == matched
				case "COLUMNAR NGRAM SEGMENT SKIP":
					p := step.Pruning
					if p == nil || p.TotalRows != total || p.ScannedRows != scanned || p.SkippedRows != total-scanned ||
						p.MatchedRows != matched || p.ResidualRows != scanned-matched {
						t.Fatalf("unexpected pruning %+v", p)
					}
					pruning = true
				}
			}
			if !filter || pruning != (scanned < total) {
				t.Fatalf("expected scanned=%d matched=%d, filter=%v pruning=%v", scanned, matched, filter, pruning)
			}
		})
	}
}
