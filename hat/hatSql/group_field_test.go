package hatSql

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"testing"
)

func TestSQLGroupFieldParity(t *testing.T) {
	field := sqlExpr{kind: "field", qualifier: "src", name: "region", collation: SQLCollationUnicodeCI}
	var rows []sqlExecRow
	for i, v := range []any{"West", nil, "WEST", "East", nil} {
		rows = append(rows, newSQLSingleSourceExecRowAt("src", SQLRow{"region": v}, i))
	}
	for _, by := range [][]sqlExpr{{field}, {field, {kind: "literal", value: int64(1)}}} {
		got, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 3)
		want := [][]sqlExecRow{{rows[0], rows[2]}, {rows[1], rows[4]}, {rows[3]}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected groups %v err=%v", got, err)
		}
		if _, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 2); err == nil ||
			err.Error() != "SQL group key limit exceeded: query produced more than 2 groups" {
			t.Fatalf("limit error %v", err)
		}
	}
	failure := sqlEvalError{err: fmt.Errorf("bad group field")}
	rows[1].singleRow["region"] = failure
	if _, err := groupSQLRowsWithLimit(rows, []sqlExpr{field}, &sqlQuery{}, 1); !reflect.DeepEqual(err, failure) {
		t.Fatalf("field error %v", err)
	}
}

func TestSQLGroupKeyParts(t *testing.T) {
	by := []sqlExpr{
		{kind: "field", qualifier: "s", name: "a"},
		{kind: "field", qualifier: "s", name: "b", collation: SQLCollationUnicodeCI},
	}
	var rows []sqlExecRow
	for i, pair := range [][2]any{{1, "West"}, {2, "West"}, {1, nil}, {1, "WEST"}, {1, ""}, {1, nil}} {
		rows = append(rows, newSQLSingleSourceExecRowAt("s", SQLRow{"a": pair[0], "b": pair[1]}, i))
	}
	if got, err := groupSQLRowsWithLimit(nil, by, &sqlQuery{}, 0); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty input %v err=%v", got, err)
	}
	want := [][]sqlExecRow{{rows[0], rows[3]}, {rows[1]}, {rows[2], rows[5]}, {rows[4]}}
	got, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 4)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("composite groups %v err=%v", got, err)
	}
	failure := sqlEvalError{err: fmt.Errorf("second key failed")}
	rows[1].singleRow["b"] = failure
	if _, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 1); !reflect.DeepEqual(err, failure) {
		t.Fatalf("expected second key failure before limit, got %v", err)
	}
}

type groupOrderSource struct {
	rows      []SQLRow
	available bool
	ordered   int
	scans     int
}

func (s *groupOrderSource) ResolveSQLSource(string, string) ([]SQLRow, error) {
	s.scans++
	return s.rows, nil
}

func (s *groupOrderSource) ResolveSQLOrderedSource(name, key, field string, desc, first, last bool) ([]SQLRow, bool, error) {
	s.ordered++
	if name != "CACHE" || key != "items" || field != "id" || desc || first || last {
		return nil, false, fmt.Errorf("unexpected order request")
	}
	if !s.available {
		return nil, false, nil
	}
	return s.rows, true, nil
}

func TestSQLOrderedGroupField(t *testing.T) {
	profile := groupFieldProfile(t)
	orderedGroupCases(t, func(label string, query *CompiledSQLQuery, src *groupOrderSource, workers, distinct int) {
		run := func(t *testing.T) {
			src.ordered, src.scans = 0, 0
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: workers})
			if err != nil || len(got.Rows) != distinct || len(got.Columns) != 2 || got.Columns[0] != "bucket" || got.Columns[1] != "total" {
				t.Fatalf("rows=%d columns=%v err=%v", len(got.Rows), got.Columns, err)
			}
			if src.ordered != 1 || (src.available && src.scans != 0) || (!src.available && src.scans != 1) {
				t.Fatalf("ordered=%d scans=%d", src.ordered, src.scans)
			}
			for i, row := range got.Rows {
				if len(row) != 2 || row["bucket"] != int64(i) || row["total"] != int64(256/distinct) {
					t.Fatalf("group %d: %v", i, row)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLOrderedGroupField(b *testing.B) {
	orderedGroupCases(b, func(label string, query *CompiledSQLQuery, src *groupOrderSource, workers, distinct int) {
		b.Run(label, func(b *testing.B) {
			opts := SQLQueryOptions{Workers: workers}
			src.ordered, src.scans = 0, 0
			b.ReportAllocs()
			for b.Loop() {
				got, err := query.Execute(context.Background(), src, nil, opts)
				if err != nil || len(got.Rows) != distinct {
					b.Fatalf("groups=%d err=%v", len(got.Rows), err)
				}
			}
			if src.ordered != b.N || (src.available && src.scans != 0) || (!src.available && src.scans != b.N) {
				b.Fatalf("ordered=%d scans=%d iterations=%d", src.ordered, src.scans, b.N)
			}
		})
	})
}

func orderedGroupCases(t testing.TB, visit func(string, *CompiledSQLQuery, *groupOrderSource, int, int)) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS total GROUP BY s.id HAVING COUNT(*) >= 1 ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	for _, distinct := range []int{4, 256} {
		rows := make([]SQLRow, 256)
		for i := range rows {
			rows[i] = SQLRow{"id": int64(i * distinct / len(rows))}
		}
		for _, path := range []string{"indexed", "fallback"} {
			for _, workers := range []int{0, 4} {
				label := fmt.Sprintf("%s_%d_%d", path, distinct, workers)
				src := &groupOrderSource{rows: rows, available: path == "indexed"}
				visit(label, query, src, workers, distinct)
			}
		}
	}
}

func TestSQLAggregateArgument(t *testing.T) {
	field := sqlExpr{kind: "field", qualifier: "s", name: "v"}
	agg := sqlOrderedAggregate{name: "COUNT", field: field, orNull: true}
	row := newSQLSingleSourceExecRowAt("s", SQLRow{"v": nil}, 0)
	if err := agg.add(row); err != nil || agg.value() != nil {
		t.Fatalf("null count %v err=%v", agg.value(), err)
	}
	row.singleRow["v"] = int64(0)
	if err := agg.add(row); err != nil || agg.value() != int64(1) {
		t.Fatalf("zero count %v err=%v", agg.value(), err)
	}
	failure := sqlEvalError{err: fmt.Errorf("aggregate argument failed")}
	row.singleRow["v"] = failure
	if err := agg.add(row); !reflect.DeepEqual(err, failure) || agg.value() != int64(1) {
		t.Fatalf("state after failure %v err=%v", agg.value(), err)
	}
	agg = sqlOrderedAggregate{name: "SUM", field: sqlExpr{kind: "literal", value: int64(7)}}
	if err := agg.add(row); err != nil || agg.value() != float64(7) {
		t.Fatalf("literal fallback %v err=%v", agg.value(), err)
	}
}

type aggregateStreamSource struct {
	groupOrderSource
	streams, consumed int
}

func (s *aggregateStreamSource) StreamSQLOrderedSource(ctx context.Context, name, key, field string, desc, first, last bool, visit func(SQLRow) error) (bool, error) {
	s.streams++
	if name != "CACHE" || key != "items" || field != "id" || desc || first || last {
		return false, fmt.Errorf("unexpected stream order")
	}
	for _, row := range s.rows {
		s.consumed++
		if err := visit(row); err != nil {
			return true, err
		}
	}
	return true, nil
}

func TestSQLAggregateStreamStop(t *testing.T) {
	const sql = "FROM CACHE('items') AS s SELECT s.id AS bucket, SUM(s.v) AS total GROUP BY s.id ORDER BY s.id"
	stop := fmt.Errorf("visitor stopped")
	failure := sqlEvalError{err: fmt.Errorf("invalid aggregate input")}
	for _, tc := range []struct {
		name, suffix   string
		visitErr, want error
		read, emitted  int
	}{
		{"limit", " LIMIT 1", nil, nil, 3, 1},
		{"visitor", "", stop, stop, 3, 1},
		{"argument", "", nil, failure, 3, 1},
		{"zero", " LIMIT 0", nil, nil, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := CompileSQLQuery(sql + tc.suffix)
			if err != nil {
				t.Fatal(err)
			}
			src := &aggregateStreamSource{}
			src.rows = []SQLRow{{"id": 1, "v": 2}, {"id": 1, "v": 4}, {"id": 2, "v": failure}, {"id": 3, "v": 8}}
			emitted := 0
			err = q.ExecuteRows(context.Background(), src, nil, SQLQueryOptions{}, func(cols []string, row SQLRow) error {
				emitted++
				if !reflect.DeepEqual(cols, []string{"bucket", "total"}) || !reflect.DeepEqual(row, SQLRow{"bucket": 1, "total": 6.0}) {
					t.Fatalf("columns=%v row=%v", cols, row)
				}
				return tc.visitErr
			})
			if err != tc.want || emitted != tc.emitted || src.consumed != tc.read || src.ordered != 0 || src.scans != 0 {
				t.Fatalf("read=%d emitted=%d err=%v", src.consumed, emitted, err)
			}
		})
	}
}

type aggregateFormattedKey int64

func (aggregateFormattedKey) GoString() string { return "100" }

type countedGroupKey struct{ calls int }

func (key *countedGroupKey) GoString() string {
	key.calls++
	return "101"
}

func globalArgumentPlans(t testing.TB, visit func(string, *sqlQuery, int)) {
	for _, tc := range []struct {
		label, selects string
		args           int
	}{
		{"star", "COUNT(*)", 0},
		{"count", "COUNT(v)", 1},
		{"sum", "SUM(v)", 1},
		{"mixed", "COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v)", 5},
		{"expression", "SUM(v+1) FILTER (WHERE v > 0)", 1},
		{"fallback", "SUM(v), v", -1},
	} {
		q, err := parseSQLQueryWithCache("SELECT "+tc.selects+" FROM CACHE('items')", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		visit(tc.label, q, tc.args)
	}
}

func TestSQLGlobalArgumentPlan(t *testing.T) {
	profile := groupFieldProfile(t)
	globalArgumentPlans(t, func(label string, q *sqlQuery, want int) {
		run := func(t *testing.T) {
			plan, ok := sqlGlobalStreamAggregates(q)
			if want < 0 {
				if ok || plan != nil {
					t.Fatal("mixed aggregate and field accepted")
				}
				return
			}
			if !ok || len(plan) != len(q.selects) {
				t.Fatalf("%s plan length=%d ok=%v", label, len(plan), ok)
			}
			args := 0
			for i, a := range plan {
				expr := q.selects[i].expr
				if a.name != expr.name || a.filter != expr.filter || a.count != 0 || a.seen {
					t.Fatalf("%s invalid state %d", label, i)
				}
				if a.arg != nil {
					args++
					if a.arg.kind != expr.args[0].kind || a.arg.name != expr.args[0].name {
						t.Fatalf("%s invalid argument %d", label, i)
					}
				}
			}
			if args != want {
				t.Fatalf("%s argument count=%d", label, args)
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func TestSQLGlobalArgumentOwnership(t *testing.T) {
	for _, add := range []string{"1", "$1"} {
		query, err := CompileSQLQuery("SELECT COUNT(v) AS n, SUM(v+" + add + ") AS total FROM CACHE('items')")
		if err != nil {
			t.Fatal(err)
		}
		// cloneSQLExprs turns nil argument lists into empty slices.
		// Compare two independent compilations to preserve that distinction.
		before, err := CompileSQLQuery(query.source)
		if err != nil || !reflect.DeepEqual(query.template.selects, before.template.selects) ||
			&query.template.selects[1].expr.args[0] == &before.template.selects[1].expr.args[0] {
			t.Fatalf("invalid template reference: %v", err)
		}
		src := approximateAggregateStreamSource{rows: []SQLRow{{"v": int64(3)}}}
		stop := fmt.Errorf("stop after first aggregate")
		var retained []SQLRow
		for i, delta := range []int64{1, 5, -2} {
			var args []any
			if add == "$1" {
				args = []any{delta}
			} else {
				delta = 1
			}
			var wantErr error
			if i == 1 {
				wantErr = stop
			}
			err := query.ExecuteRows(context.Background(), src, args, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
				retained = append(retained, row)
				return wantErr
			})
			if err != wantErr || len(retained) != i+1 || retained[i]["total"] != float64(3+delta) || retained[i]["n"] != int64(1) {
				t.Fatalf("operand=%s rows=%v err=%v", add, retained, err)
			}
			if !reflect.DeepEqual(query.template.selects, before.template.selects) || retained[0]["total"] != 4.0 || src.rows[0]["v"] != int64(3) {
				t.Fatal("execution changed an argument, earlier result or source row")
			}
		}
	}
}

func globalArgumentQueries(t testing.TB, visit func(string, *CompiledSQLQuery, approximateAggregateStreamSource, []string, []any)) {
	for _, n := range []int{0, 1, 256} {
		rows := make([]SQLRow, n)
		for i := range rows {
			rows[i] = []SQLRow{{"v": 2}, {"v": -4}, {"v": nil}, {}}[i%4]
		}
		var sum, mean, lo, hi, positive any
		var used int64
		if n == 1 {
			sum, mean, lo, hi, positive, used = 2.0, 2.0, 2.0, 2.0, 3.0, 1
		} else if n == 256 {
			sum, mean, lo, hi, positive, used = -128.0, -1.0, -4.0, 2.0, 192.0, 128
		}
		for _, tc := range []struct {
			name, selects string
			cols          []string
			values        []any
		}{
			{"star", "COUNT(*) AS n", []string{"n"}, []any{int64(n)}},
			{"count", "COUNT(v) AS n", []string{"n"}, []any{used}},
			{"sum", "SUM(v) AS total", []string{"total"}, []any{sum}},
			{"mixed", "COUNT(v) AS n, SUM(v) AS total, AVG(v) AS mean, MIN(v) AS lo, MAX(v) AS hi", []string{"n", "total", "mean", "lo", "hi"}, []any{used, sum, mean, lo, hi}},
			{"expression", "SUM(v+1) FILTER (WHERE v > 0) AS positive", []string{"positive"}, []any{positive}},
		} {
			label := fmt.Sprintf("%s_%d", tc.name, n)
			query, err := CompileSQLQuery("SELECT " + tc.selects + " FROM CACHE('items')")
			if err != nil {
				t.Fatal(err)
			}
			src := approximateAggregateStreamSource{rows: rows}
			visit(label, query, src, tc.cols, tc.values)
		}
	}
}

func TestSQLGlobalArgumentQueries(t *testing.T) {
	profile := groupFieldProfile(t)
	globalArgumentQueries(t, func(label string, query *CompiledSQLQuery, src approximateAggregateStreamSource, names []string, values []any) {
		run := func(t *testing.T) {
			emitted := 0
			err := query.ExecuteRows(context.Background(), src, nil, SQLQueryOptions{}, func(cols []string, row SQLRow) error {
				emitted++
				if len(cols) != len(names) || len(row) != len(cols) {
					t.Fatalf("%s columns=%v row=%v", label, cols, row)
				}
				for i, name := range names {
					if v, ok := row[name]; !ok || cols[i] != name || v != values[i] {
						t.Fatalf("%s column %s row=%v", label, name, row)
					}
				}
				return nil
			})
			if err != nil || emitted != 1 {
				t.Fatalf("%s emitted=%d err=%v", label, emitted, err)
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLGlobalArguments(b *testing.B) {
	b.Run("GlobalArgumentPlan", func(b *testing.B) {
		globalArgumentPlans(b, func(label string, q *sqlQuery, want int) {
			b.Run(label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					plan, ok := sqlGlobalStreamAggregates(q)
					if ok != (want >= 0) || (plan == nil) != (want < 0) {
						b.Fatal("global aggregate eligibility changed")
					}
				}
			})
		})
	})
	benchmarkGlobalArgumentQueries(b)
}

func benchmarkGlobalArgumentQueries(b *testing.B) {
	b.Run("GlobalArgumentQueries", func(b *testing.B) {
		globalArgumentQueries(b, func(label string, query *CompiledSQLQuery, src approximateAggregateStreamSource, names []string, _ []any) {
			b.Run(label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					emitted := 0
					err := query.ExecuteRows(context.Background(), src, nil, SQLQueryOptions{}, func(cols []string, row SQLRow) error {
						emitted++
						if len(cols) != len(names) || len(row) != len(names) {
							b.Fatal("invalid global aggregate result")
						}
						return nil
					})
					if err != nil || emitted != 1 {
						b.Fatalf("emitted=%d err=%v", emitted, err)
					}
				}
			})
		})
	})
}

func nativeArgumentCases(t testing.TB, visit func(string, *SQLDataflowExecutor, []SQLRow, SQLRow)) {
	for _, n := range []int{0, 1, 256} {
		rows := make([]SQLRow, n)
		for i := range rows {
			rows[i] = []SQLRow{{"v": 2, "flag": true}, {"v": -4, "flag": false}, {"v": nil, "flag": true}, {}}[i%4]
		}
		for _, tc := range []struct{ name, selects string }{
			{"star", "COUNT(*) AS n"},
			{"count", "COUNT(v) AS n"},
			{"mixed", "COUNT(v) AS n, SUM(v) AS total, AVG(v) AS mean, MIN(v) AS lo, MAX(v) AS hi"},
			{"predicate", "COUNT_IF(flag) AS n"},
			{"conditional", "SUMIF(v+1, flag) AS total"},
			{"multiple", "SUM_IF(v, flag) AS total, AVGIF(v, flag) AS mean, MIN_IF(v, flag) AS lo, MAXIF(v, flag) AS hi"},
		} {
			label := fmt.Sprintf("%s_%d", tc.name, n)
			q, err := CompileSQLQuery("SELECT " + tc.selects + " FROM CACHE('items')")
			if err != nil {
				t.Fatal(err)
			}
			native, err := q.CompileNativeDataflow()
			if err != nil {
				t.Fatalf("%s native compile: %v", label, err)
			}
			resolver := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) { return rows, nil })
			want, err := q.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
			if err != nil || len(want.Rows) != 1 {
				t.Fatalf("%s fallback rows=%v err=%v", label, want.Rows, err)
			}
			visit(label, native, rows, want.Rows[0])
		}
	}
}

func benchmarkNativeArgumentQueries(b *testing.B) {
	b.Run("NativeArgumentQueries", func(b *testing.B) {
		nativeArgumentCases(b, func(label string, native *SQLDataflowExecutor, rows []SQLRow, want SQLRow) {
			b.Run(label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					got, err := native.Execute(context.Background(), rows)
					if err != nil || len(got) != 1 || len(got[0]) != len(want) {
						b.Fatalf("rows=%v err=%v", got, err)
					}
				}
			})
		})
	})
}

func BenchmarkSQLAggregateFilterFields(b *testing.B) {
	benchmarkNativeArgumentQueries(b)
	benchmarkGlobalArgumentQueries(b)
}

func TestSQLNativeArgumentQueries(t *testing.T) {
	profile := groupFieldProfile(t)
	nativeArgumentCases(t, func(label string, native *SQLDataflowExecutor, rows []SQLRow, want SQLRow) {
		run := func(t *testing.T) {
			got, err := native.Execute(context.Background(), rows)
			if err != nil || len(got) != 1 || len(got[0]) != len(want) {
				t.Fatalf("%s rows=%v err=%v", label, got, err)
			}
			for name, value := range want {
				if v, ok := got[0][name]; !ok || v != value {
					t.Fatalf("%s got=%v want=%v", label, got[0], want)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func TestSQLNativeArgumentOwnership(t *testing.T) {
	const source = "SELECT COUNT_IF(flag) AS n, SUM_IF(v+1, flag) AS total FROM CACHE('items')"
	q, err := CompileSQLQuery(source)
	if err != nil {
		t.Fatal(err)
	}
	before, err := CompileSQLQuery(source)
	if err != nil || !reflect.DeepEqual(before.template.selects, q.template.selects) {
		t.Fatal("invalid reference template")
	}
	native, err := q.CompileNativeDataflow()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !reflect.DeepEqual(before.template.selects, q.template.selects) {
			t.Error("native execution mutated the compiled expressions")
		}
	})
	for worker := 1; worker <= 4; worker++ {
		t.Run(fmt.Sprint(worker), func(t *testing.T) {
			t.Parallel()
			rows := []SQLRow{{"v": worker, "flag": true}, {"v": -10, "flag": false}}
			var first []SQLRow
			for i := range 16 {
				got, err := native.Execute(context.Background(), rows)
				if err != nil || len(got) != 1 || got[0]["n"] != int64(1) || got[0]["total"] != float64(worker+i+1) {
					t.Fatalf("iteration=%d rows=%v err=%v", i, got, err)
				}
				if i == 0 {
					first = got
				}
				if first[0]["total"] != float64(worker+1) || rows[0]["v"] != worker+i || rows[0]["flag"] != true {
					t.Fatal("changed retained output or source")
				}
				rows[0]["v"] = worker + i + 1
			}
		})
	}
}

func TestSQLAggregateArgumentField(t *testing.T) {
	rows := []sqlExecRow{
		newSQLSingleSourceExecRow("src", SQLRow{"value": int64(3), "payload": "low", "score": int64(1)}),
		newSQLSingleSourceExecRow("src", SQLRow{"value": int64(-2), "payload": "high", "score": int64(9)}),
		newSQLSingleSourceExecRow("src", SQLRow{"value": nil, "payload": nil, "score": int64(4)}),
		newSQLSingleSourceExecRow("src", SQLRow{"payload": "missing"}),
	}
	arg := sqlExpr{kind: "field", qualifier: "src", name: "value"}
	sum := sqlStreamAggregate{name: "SUM", arg: &arg}
	count := sqlStreamAggregate{name: "COUNT", arg: &arg}
	for _, row := range rows {
		if err := sum.add(row); err != nil {
			t.Fatal(err)
		}
		if err := count.add(row); err != nil {
			t.Fatal(err)
		}
	}
	if sum.result() != float64(1) || count.result() != int64(2) {
		t.Fatalf("SUM=%v COUNT=%v", sum.result(), count.result())
	}

	payload := sqlExpr{kind: "field", qualifier: "src", name: "payload"}
	score := sqlExpr{kind: "field", qualifier: "src", name: "score"}
	extreme := sqlStreamAggregate{name: "ARGMAX", arg: &payload, order: &score}
	if err := extreme.add(rows[0]); err != nil {
		t.Fatal(err)
	}
	if err := extreme.add(rows[1]); err != nil {
		t.Fatal(err)
	}
	if !extreme.seen || extreme.selected != "high" || extreme.extreme != int64(9) {
		t.Fatalf("ARGMAX selected=%v extreme=%v seen=%v", extreme.selected, extreme.extreme, extreme.seen)
	}

	failure := sqlEvalError{err: fmt.Errorf("aggregate argument failed")}
	badRow := newSQLSingleSourceExecRow("src", SQLRow{"bad": failure})
	bad := sqlExpr{kind: "field", qualifier: "src", name: "bad"}
	badAggregate := sqlStreamAggregate{name: "SUM", arg: &bad}
	if err := badAggregate.add(badRow); !reflect.DeepEqual(err, failure) || badAggregate.seen {
		t.Fatalf("lost field error: aggregate=%+v err=%v", badAggregate, err)
	}

	outer := newSQLSingleSourceExecRow("parent", SQLRow{"value": int64(5)})
	inner := newSQLSingleSourceExecRow("src", SQLRow{})
	inner.outer = &outer
	outerArg := sqlExpr{kind: "field", qualifier: "parent", name: "value"}
	outerCount := sqlStreamAggregate{name: "COUNT", arg: &outerArg}
	if err := outerCount.add(inner); err != nil || outerCount.count != 1 {
		t.Fatalf("outer field count=%d err=%v", outerCount.count, err)
	}
}

func BenchmarkSQLAggregateArgumentFields(b *testing.B) {
	benchmarkNativeArgumentQueries(b)
	benchmarkGlobalArgumentQueries(b)
}

func TestSQLAggregateFilterField(t *testing.T) {
	failure := sqlEvalError{err: fmt.Errorf("predicate failed"), token: sqlToken{line: 3, column: 7}}
	outer := newSQLSingleSourceExecRow("parent", SQLRow{"flag": true})
	row := newSQLSingleSourceExecRow("src", SQLRow{"flag": false, "null": nil, "zero": 0, "bad": failure})
	row.projected = SQLRow{"flag": true}
	row.outer = &outer
	for _, tc := range []struct {
		qualifier, name string
		want            int64
		err             error
	}{
		{"", "flag", 1, nil},
		{"src", "flag", 0, nil},
		{"parent", "flag", 1, nil},
		{"src", "missing", 0, nil},
		{"src", "null", 0, nil},
		{"src", "zero", 1, nil},
		{"src", "bad", 0, failure},
	} {
		filter := sqlExpr{kind: "field", qualifier: tc.qualifier, name: tc.name}
		agg := sqlStreamAggregate{name: "COUNT", filter: &filter}
		err := agg.addWithGroup([]sqlExecRow{outer}, row)
		if !reflect.DeepEqual(err, tc.err) || agg.count != tc.want {
			t.Fatalf("%s.%s count=%d err=%v", tc.qualifier, tc.name, agg.count, err)
		}
	}
	// A rejected row must not evaluate its failing argument.
	arg := sqlExpr{kind: "field", name: "bad"}
	filter := sqlExpr{kind: "field", qualifier: "src", name: "flag"}
	agg := sqlStreamAggregate{name: "SUM", arg: &arg, filter: &filter}
	if err := agg.addWithGroup(nil, row); err != nil || agg.seen {
		t.Fatalf("failed to skip argument: %v", err)
	}
	filter.qualifier = ""
	if err := agg.addWithGroup(nil, row); !reflect.DeepEqual(err, failure) || agg.seen {
		t.Fatalf("lost argument error: %v", err)
	}
}

func nativeArgumentPlans(t testing.TB, visit func(string, *sqlQuery, int, int)) {
	for _, tc := range []struct {
		label, selects string
		args, filters  int
	}{
		{"star", "COUNT(*)", 0, 0},
		{"count", "COUNT(v)", 1, 0},
		{"mixed", "COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v)", 5, 0},
		{"predicate", "COUNT_IF(flag)", 0, 1},
		{"conditional", "SUMIF(v+1, flag)", 1, 1},
		{"multiple", "SUM_IF(v, flag), AVGIF(v, flag), MIN_IF(v, flag), MAXIF(v, flag)", 4, 4},
		{"filtered", "SUM(v) FILTER (WHERE v > 0)", -1, 0},
		{"fallback", "SUM(v), v", -1, 0},
	} {
		q, err := parseSQLQueryWithCache("SELECT "+tc.selects+" FROM CACHE('items')", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		visit(tc.label, q, tc.args, tc.filters)
	}
}

func TestSQLNativeArgumentPlan(t *testing.T) {
	profile := groupFieldProfile(t)
	nativeArgumentPlans(t, func(label string, q *sqlQuery, wantArgs, wantFilters int) {
		run := func(t *testing.T) {
			plan, ok := nativeSQLDataflowAggregatePlan(q)
			if wantArgs < 0 {
				if ok || plan != nil {
					t.Fatalf("%s unexpectedly accepted", label)
				}
				return
			}
			if !ok || len(plan) != len(q.selects) {
				t.Fatalf("%s plan length=%d ok=%v", label, len(plan), ok)
			}
			args, filters := 0, 0
			for i, agg := range plan {
				expr := q.selects[i].expr
				if agg.arg != nil {
					args++
					if agg.arg.kind != expr.args[0].kind || agg.arg.name != expr.args[0].name {
						t.Fatal("wrong native argument")
					}
				}
				if agg.filter != nil {
					filters++
					want := expr.filter
					if want == nil {
						want = &expr.args[len(expr.args)-1]
					}
					if agg.filter.kind != want.kind || agg.filter.name != want.name {
						t.Fatal("wrong native filter")
					}
				}
			}
			if args != wantArgs || filters != wantFilters {
				t.Fatalf("%s args=%d filters=%d", label, args, filters)
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLNativeArguments(b *testing.B) {
	b.Run("NativeArgumentPlan", func(b *testing.B) {
		nativeArgumentPlans(b, func(label string, q *sqlQuery, wantArgs, _ int) {
			b.Run(label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					plan, ok := nativeSQLDataflowAggregatePlan(q)
					if ok != (wantArgs >= 0) || (plan == nil) != (wantArgs < 0) {
						b.Fatal("native aggregate eligibility changed")
					}
				}
			})
		})
	})
	benchmarkNativeArgumentQueries(b)
}

func TestSQLGlobalArgumentIsolation(t *testing.T) {
	q, err := CompileSQLQuery("SELECT COUNT(*) AS n, COUNT(v) AS used, SUM(v) AS total, AVG(v) AS mean, MIN(v) AS lo, MAX(v) AS hi, SUM(v+1) FILTER (WHERE v > 0) AS positive FROM CACHE('items')")
	if err != nil {
		t.Fatal(err)
	}
	for worker := 1; worker <= 4; worker++ {
		t.Run(fmt.Sprint(worker), func(t *testing.T) {
			t.Parallel()
			for _, n := range []int{4, 0, 4} {
				rows := []SQLRow{{"v": -2}, {"v": worker}, {"v": nil}, {}}
				want := SQLRow{"n": int64(n), "used": int64(0), "total": nil, "mean": nil, "lo": nil, "hi": nil, "positive": nil}
				if n != 0 {
					w := float64(worker)
					want = SQLRow{"n": int64(n), "used": int64(2), "total": w - 2, "mean": (w - 2) / 2, "lo": -2.0, "hi": w, "positive": w + 1}
				}
				var got []SQLRow
				err := q.ExecuteRows(context.Background(), approximateAggregateStreamSource{rows: rows[:n]}, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
					got = append(got, row)
					return nil
				})
				if err != nil || !reflect.DeepEqual(got, []SQLRow{want}) {
					t.Fatalf("rows=%v want=%v err=%v", got, want, err)
				}
			}
		})
	}
}

func TestSQLProjectionNameCallers(t *testing.T) {
	const sql = "SELECT region, COUNT(*), SUM(score) FROM CACHE('items') GROUP BY region"
	q, err := parseSQLQueryWithCache(sql, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"region", "count", "sum"}
	spill, _, ok := sqlSpilledGroupAggregateProjections(q)
	if !ok || len(spill) != len(want) {
		t.Fatal("spill plan rejected")
	}
	q, err = parseSQLQueryWithCache(sql+" ORDER BY sum DESC LIMIT 2", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, dict, _, _, desc, ok := sqlColumnarDictionaryGroupAggregatePlan(q, nil)
	if !ok || !desc || len(dict) != len(want) {
		t.Fatal("dictionary plan rejected")
	}
	for i, name := range want {
		if spill[i].column != name || dict[i].column != name || dict[i].order != (i == 2) {
			t.Fatalf("column %d spill=%q dictionary=%q order=%v", i, spill[i].column, dict[i].column, dict[i].order)
		}
	}
}

func projectionNameCases(t testing.TB, visit func(string, *sqlQuery, []string)) {
	for _, tc := range []struct {
		label, selects string
		want           []string
	}{
		{"implicit", "region, COUNT(*)", []string{"region", "count"}},
		{"mixed", "region, SUM(score), AVG(score) AS Mean, MIN(score), MAX(score), COUNT(*)", []string{"region", "sum", "Mean", "min", "max", "count"}},
		{"literal", "region, 42", nil},
		{"late", "region, SUM(score), AVG(score), MIN(score), MAX(score), score", nil},
		{"early", "score, SUM(score), AVG(score), MIN(score), MAX(score), region", nil},
		{"filtered", "region, COUNT(*) FILTER (WHERE score > 0)", nil},
	} {
		q, err := parseSQLQueryWithCache("SELECT "+tc.selects+" FROM CACHE('items') GROUP BY region", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		visit(tc.label, q, tc.want)
	}
}

func TestSQLProjectionNameCosts(t *testing.T) {
	profile := groupFieldProfile(t)
	projectionNameCases(t, func(label string, q *sqlQuery, want []string) {
		run := func(t *testing.T) {
			got, ok := sqlOrderedGroupProjections(q)
			if ok != (want != nil) || (got == nil) != (want == nil) || len(got) != len(want) {
				t.Fatalf("%s eligibility=%v length=%d", label, ok, len(got))
			}
			for i, name := range want {
				if got[i].column != name {
					t.Fatalf("%s column %d=%q", label, i, got[i].column)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLProjectionNames(b *testing.B) {
	BenchmarkSQLOrderedState(b)
	b.Run("ProjectionNameCosts", func(b *testing.B) {
		projectionNameCases(b, func(label string, q *sqlQuery, want []string) {
			b.Run(label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					got, ok := sqlOrderedGroupProjections(q)
					if ok != (want != nil) || len(got) != len(want) {
						b.Fatal("projection eligibility changed")
					}
				}
			})
		})
	})
}

func TestSQLOrderedProjectionNames(t *testing.T) {
	group := sqlExpr{kind: "field", qualifier: "s", name: "Region"}
	field := sqlExpr{kind: "field", qualifier: "s", name: "score"}
	sum := sqlExpr{kind: "func", name: "SuM", args: []sqlExpr{field}}
	q := &sqlQuery{groupBy: []sqlExpr{group}, selects: []sqlSelectItem{
		{expr: group}, {expr: group, alias: "Category"},
		{expr: sum}, {expr: sum, alias: "Total"}, {expr: sum, alias: "Total"},
		{expr: sqlExpr{kind: "func", name: "COUNT", args: []sqlExpr{{kind: "star"}}}},
	}}
	got, ok := sqlOrderedGroupProjections(q)
	want := []string{"Region", "Category", "sum", "Total", "Total", "count"}
	if !ok || len(got) != len(want) || !reflect.DeepEqual(sqlColumns(q.selects), want) {
		t.Fatal("ordered projection names or eligibility changed")
	}
	for i, p := range got {
		if p.column != want[i] || p.group != (i < 2) || (p.aggregate == nil) != p.group {
			t.Fatalf("projection %d = %+v", i, p)
		}
	}
	filtered := sum
	filtered.filter = &field
	for _, expr := range []sqlExpr{field, filtered, {kind: "literal", value: 42}} {
		q.selects[5] = sqlSelectItem{expr: expr, alias: "Total"}
		if projections, ok := sqlOrderedGroupProjections(q); ok || projections != nil {
			t.Fatalf("unsupported %s projection accepted", expr.kind)
		}
	}
}

func TestSQLOrderedIntKey(t *testing.T) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS n GROUP BY s.id ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	custom := &countedGroupKey{}
	keys := []any{nil, nil, int64(-1 << 63), int64(-1 << 63), int64(-1), int(-1), int64(0), int64(9), int64(10),
		int64(99), int64(100), aggregateFormattedKey(8), int64(100), custom, custom, int64(101), int64(101),
		"100", []byte("100"), []byte("100"), int64(1<<63 - 1), int64(1<<63 - 1)}
	var rows, want []SQLRow
	var previous string
	for _, key := range keys {
		rows = append(rows, SQLRow{"id": key})
		formatted := fmt.Sprintf("%#v", key)
		if len(want) == 0 || formatted != previous {
			want = append(want, SQLRow{"bucket": key, "n": int64(0)})
			previous = formatted
		}
		last := want[len(want)-1]
		last["n"] = last["n"].(int64) + 1
	}
	custom.calls = 0
	src := &groupOrderSource{rows: rows, available: true}
	got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{})
	if custom.calls != 2 {
		t.Fatalf("materialized formatter calls=%d", custom.calls)
	}
	if err != nil || src.ordered != 1 || src.scans != 0 || !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("materialized rows=%v want=%v err=%v", got.Rows, want, err)
	}
	custom.calls = 0
	stream := &aggregateStreamSource{groupOrderSource: groupOrderSource{rows: rows}}
	var retained []SQLRow
	err = query.ExecuteRows(context.Background(), stream, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
		retained = append(retained, row)
		return nil
	})
	if custom.calls != 2 {
		t.Fatalf("stream formatter calls=%d", custom.calls)
	}
	if err != nil || stream.streams != 1 || stream.consumed != len(keys) || !reflect.DeepEqual(retained, want) {
		t.Fatalf("stream rows=%v want=%v err=%v", retained, want, err)
	}
}

func TestSQLOrderedKeyRange(t *testing.T) {
	profile := groupFieldProfile(t)
	orderedKeyCases(t, profile, func(label, path string, query *CompiledSQLQuery, rows []SQLRow, keys []any) {
		groups := len(keys)
		width := len(rows) / groups
		src := &groupOrderSource{rows: rows, available: true}
		input := &aggregateStreamSource{groupOrderSource: groupOrderSource{rows: rows}}
		run := func(t *testing.T) {
			check := func(i int, cols []string, row SQLRow) {
				if i >= groups || len(cols) != 2 || cols[0] != "bucket" || cols[1] != "n" ||
					len(row) != 2 || row["bucket"] != keys[i] || row["n"] != int64(width) {
					t.Fatalf("%s group %d cols=%v row=%v", label, i, cols, row)
				}
			}
			if path == "fields" {
				src.ordered, src.scans = 0, 0
				got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{})
				if err != nil || src.ordered != 1 || src.scans != 0 || len(got.Rows) != groups {
					t.Fatalf("%s rows=%d ordered=%d scans=%d err=%v", label, len(got.Rows), src.ordered, src.scans, err)
				}
				for i, row := range got.Rows {
					check(i, got.Columns, row)
				}
				return
			}
			input.streams, input.consumed = 0, 0
			i := 0
			err := query.ExecuteRows(context.Background(), input, nil, SQLQueryOptions{}, func(cols []string, row SQLRow) error {
				check(i, cols, row)
				i++
				return nil
			})
			if err != nil || i != groups || input.streams != 1 || input.consumed != len(rows) || input.scans != 0 || input.ordered != 0 {
				t.Fatalf("%s groups=%d consumed=%d err=%v", label, i, input.consumed, err)
			}
		}
		if profile {
			profileSQLBatches(t, label, true, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func orderedKeyCases(t testing.TB, profile bool, visit func(string, string, *CompiledSQLQuery, []SQLRow, []any)) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS n GROUP BY s.id ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	for _, groups := range []int{4, 128} {
		width := 256 / groups
		for _, tc := range []struct {
			name string
			key  func(int64) any
		}{
			{"wide", func(i int64) any { return 1<<63 - 128 + i }},
			{"negative", func(i int64) any { return -1<<63 + i }},
			{"minus", func(i int64) any { return i - 128 }},
			{"text", func(i int64) any { return fmt.Sprintf("group-%03d", i) }},
			{"unsigned", func(i int64) any { return uint64(i) }},
		} {
			if profile && os.Getenv("SQL_ORDERED_KEY_KIND") != tc.name {
				continue
			}
			rows := make([]SQLRow, 256)
			keys := make([]any, groups)
			for i := range keys {
				keys[i] = tc.key(int64(i))
				for j := range width {
					rows[i*width+j] = SQLRow{"id": keys[i]}
				}
			}
			for _, path := range []string{"fields", "stream"} {
				label := fmt.Sprintf("%s_%s_%d", path, tc.name, groups)
				visit(label, path, query, rows, keys)
			}
		}
	}
}

func TestSQLAggregateStateReset(t *testing.T) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS n, COUNT(s.v) AS used, SUM(s.v) AS total, AVG(s.v) AS mean, MIN(s.v) AS lo, MAX(s.v) AS hi GROUP BY s.id ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	rows := []SQLRow{
		{"id": 1, "v": -7}, {"id": 1, "v": 3}, {"id": 2, "v": nil},
		{"id": 3, "v": 9}, {"id": 3}, {"id": 3, "v": 5},
	}
	want := []SQLRow{
		{"bucket": 1, "n": int64(2), "used": int64(2), "total": -4.0, "mean": -2.0, "lo": -7.0, "hi": 3.0},
		{"bucket": 2, "n": int64(1), "used": int64(0), "total": nil, "mean": nil, "lo": nil, "hi": nil},
		{"bucket": 3, "n": int64(3), "used": int64(2), "total": 14.0, "mean": 7.0, "lo": 5.0, "hi": 9.0},
	}
	for _, tc := range []struct{ inputs, groups int }{{6, 3}, {0, 0}, {2, 1}, {6, 3}} {
		src := &groupOrderSource{rows: rows[:tc.inputs], available: true}
		got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{})
		if err != nil || src.ordered != 1 || !reflect.DeepEqual(got.Rows, want[:tc.groups]) {
			t.Fatalf("materialized input=%d rows=%v err=%v", tc.inputs, got.Rows, err)
		}
		stream := &aggregateStreamSource{groupOrderSource: groupOrderSource{rows: src.rows}}
		retained := []SQLRow{}
		err = query.ExecuteRows(context.Background(), stream, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
			retained = append(retained, row)
			return nil
		})
		if err != nil || stream.streams != 1 || stream.consumed != tc.inputs || !reflect.DeepEqual(retained, want[:tc.groups]) {
			t.Fatalf("stream input=%d rows=%v err=%v", tc.inputs, retained, err)
		}
	}
}

type nestedAggregateSource struct {
	aggregateStreamSource
	afterFirst func()
}

func (s *nestedAggregateSource) StreamSQLOrderedSource(ctx context.Context, name, key, field string, desc, first, last bool, visit func(SQLRow) error) (bool, error) {
	return s.aggregateStreamSource.StreamSQLOrderedSource(ctx, name, key, field, desc, first, last, func(row SQLRow) error {
		if err := visit(row); err != nil {
			return err
		}
		if s.consumed == 1 {
			s.afterFirst()
		}
		return nil
	})
}

func TestSQLAggregateIsolation(t *testing.T) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, SUM(s.v) AS total GROUP BY s.id ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	for worker := 1; worker <= 4; worker++ {
		t.Run(fmt.Sprint(worker), func(t *testing.T) {
			t.Parallel()
			src := &nestedAggregateSource{}
			src.rows = []SQLRow{{"id": 1, "v": worker}, {"id": 1, "v": 9}, {"id": 2, "v": nil}}
			nested := 0
			src.afterFirst = func() {
				nested++
				inner := &groupOrderSource{available: true, rows: []SQLRow{{"id": 3, "v": -worker}, {"id": 4, "v": 7}}}
				got, err := query.Execute(context.Background(), inner, nil, SQLQueryOptions{})
				want := []SQLRow{{"bucket": 3, "total": -float64(worker)}, {"bucket": 4, "total": 7.0}}
				if err != nil || inner.ordered != 1 || inner.scans != 0 || !reflect.DeepEqual(got.Rows, want) {
					t.Fatalf("nested rows=%v err=%v", got.Rows, err)
				}
			}
			var rows []SQLRow
			err := query.ExecuteRows(context.Background(), src, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
				rows = append(rows, row)
				return nil
			})
			want := []SQLRow{{"bucket": 1, "total": float64(worker + 9)}, {"bucket": 2, "total": nil}}
			if err != nil || nested != 1 || src.consumed != 3 || src.streams != 1 || !reflect.DeepEqual(rows, want) {
				t.Fatalf("outer rows=%v nested=%d consumed=%d err=%v", rows, nested, src.consumed, err)
			}
		})
	}
}

func TestSQLOrderedAggregateStream(t *testing.T) {
	orderedAggregateQueries(t, true, []int{4, 128})
}

func TestSQLOrderedAggregateFields(t *testing.T) {
	orderedAggregateQueries(t, false, []int{4, 128})
}

func TestSQLAggregateSmallFields(t *testing.T) {
	orderedAggregateQueries(t, false, []int{0, 1})
}

func TestSQLAggregateSmallStream(t *testing.T) {
	orderedAggregateQueries(t, true, []int{0, 1})
}

func orderedAggregateQueries(t *testing.T, stream bool, groups []int) {
	profile := groupFieldProfile(t)
	aggregateCases(t, groups, func(label, name string, query *CompiledSQLQuery, rows []SQLRow, distinct int) {
		width := len(rows) / max(1, distinct)
		src := &groupOrderSource{rows: rows, available: true}
		run := func(t *testing.T) {
			src.ordered, src.scans = 0, 0
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{})
			if err != nil || src.ordered != 1 || src.scans != 0 || len(got.Rows) != distinct {
				t.Fatalf("%s rows=%d ordered=%d scans=%d err=%v", label, len(got.Rows), src.ordered, src.scans, err)
			}
			for i, row := range got.Rows {
				var total, mean, lo, hi any
				var n int64
				if i%2 == 0 {
					total, mean, lo, hi, n = float64(width*3), 3.0, 2.0, 4.0, int64(width)
				}
				ok := row["bucket"] == int64(i)
				switch name {
				case "star":
					ok = ok && len(row) == 2 && row["n"] == int64(width)
				case "sum":
					ok = ok && len(row) == 2 && row["total"] == total
				case "multi":
					ok = ok && len(row) == 6 && row["n"] == n && row["total"] == total &&
						row["mean"] == mean && row["lo"] == lo && row["hi"] == hi
				}
				if !ok {
					t.Fatalf("%s group %d: %v", label, i, row)
				}
			}
		}
		if stream {
			want, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{})
			if err != nil || len(want.Rows) != distinct {
				t.Fatalf("reference query %s: %v", label, err)
			}
			input := &aggregateStreamSource{groupOrderSource: groupOrderSource{rows: rows}}
			run = func(t *testing.T) {
				input.streams, input.consumed = 0, 0
				i := 0
				err := query.ExecuteRows(context.Background(), input, nil, SQLQueryOptions{}, func(cols []string, row SQLRow) error {
					if i >= distinct || len(cols) != len(want.Columns) || len(row) != len(want.Rows[i]) {
						t.Fatalf("%s unexpected group %d", label, i)
					}
					for j, col := range cols {
						if v, ok := row[col]; !ok || col != want.Columns[j] || v != want.Rows[i][col] {
							t.Fatalf("%s group %d: %v", label, i, row)
						}
					}
					i++
					return nil
				})
				if err != nil || i != distinct || input.streams != 1 || input.consumed != len(rows) || input.scans != 0 || input.ordered != 0 {
					t.Fatalf("%s groups=%d input=%+v err=%v", label, i, input, err)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLOrderedAggregate(b *testing.B) {
	benchmarkAggregatePaths(b, "", []int{4, 128})
}

func BenchmarkSQLOrderedState(b *testing.B) {
	benchmarkAggregatePaths(b, "AggregateSmall", []int{0, 1})
	benchmarkAggregatePaths(b, "OrderedAggregate", []int{4, 128})
}

func BenchmarkSQLOrderedDecimal(b *testing.B) {
	BenchmarkSQLOrderedState(b)
	b.Run("OrderedKeyRange", func(b *testing.B) {
		orderedKeyCases(b, false, func(label, path string, query *CompiledSQLQuery, rows []SQLRow, keys []any) {
			b.Run(label, func(b *testing.B) {
				benchmarkOrderedQuery(b, path == "fields", query, rows, len(keys))
			})
		})
	})
}

func benchmarkAggregatePaths(b *testing.B, prefix string, groups []int) {
	for _, path := range []string{"Fields", "Stream"} {
		b.Run(prefix+path, func(b *testing.B) {
			aggregateCases(b, groups, func(label, _ string, query *CompiledSQLQuery, rows []SQLRow, distinct int) {
				b.Run(label, func(b *testing.B) {
					benchmarkOrderedQuery(b, path == "Fields", query, rows, distinct)
				})
			})
		})
	}
}

func benchmarkOrderedQuery(b *testing.B, fields bool, query *CompiledSQLQuery, rows []SQLRow, distinct int) {
	ctx := context.Background()
	src := &groupOrderSource{rows: rows, available: true}
	b.ReportAllocs()
	if fields {
		for b.Loop() {
			result, err := query.Execute(ctx, src, nil, SQLQueryOptions{})
			if err != nil || len(result.Rows) != distinct {
				b.Fatalf("rows=%d err=%v", len(result.Rows), err)
			}
		}
		if src.ordered != b.N || src.scans != 0 {
			b.Fatal("expected ordered materialization")
		}
		return
	}
	input := &aggregateStreamSource{groupOrderSource: *src}
	emitted := 0
	visit := func([]string, SQLRow) error {
		emitted++
		return nil
	}
	for b.Loop() {
		emitted = 0
		err := query.ExecuteRows(ctx, input, nil, SQLQueryOptions{}, visit)
		if err != nil || emitted != distinct {
			b.Fatalf("emitted=%d err=%v", emitted, err)
		}
	}
	if input.streams != b.N || input.consumed != b.N*len(rows) || input.ordered != 0 || input.scans != 0 {
		b.Fatal("expected one complete ordered stream per iteration")
	}
}

func aggregateCases(t testing.TB, groups []int, visit func(string, string, *CompiledSQLQuery, []SQLRow, int)) {
	for _, distinct := range groups {
		width := 256 / max(1, distinct)
		rows := make([]SQLRow, width*distinct)
		for i := range rows {
			id := i / width
			var v any
			if id%2 == 0 {
				v = int64(2 + 2*(i%2))
			}
			rows[i] = SQLRow{"id": int64(id), "v": v}
		}
		for _, tc := range []struct{ name, projection string }{
			{"star", "COUNT(*) AS n"},
			{"sum", "SUM(s.v) AS total"},
			{"multi", "COUNT(s.v) AS n, SUM(s.v) AS total, AVG(s.v) AS mean, MIN(s.v) AS lo, MAX(s.v) AS hi"},
		} {
			label := fmt.Sprintf("%s_%d", tc.name, distinct)
			query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, " + tc.projection + " GROUP BY s.id ORDER BY s.id")
			if err != nil {
				t.Fatal(err)
			}
			visit(label, tc.name, query, rows, distinct)
		}
	}
}

func groupFieldProfile(t *testing.T) bool {
	profile := os.Getenv("SQL_GROUP_QUERY_PROFILE") == "1"
	if profile {
		if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
			t.Fatal("requires full profiling on one P")
		}
		fts135IsolateTimer(t)
		old := debug.SetGCPercent(-1)
		t.Cleanup(func() { debug.SetGCPercent(old) })
	}
	return profile
}

func TestSQLGroupFieldQueries(t *testing.T) {
	profile := groupFieldProfile(t)
	groupFieldCases(t, func(label string, query *CompiledSQLQuery, src SQLSourceResolver, workers, distinct int) {
		run := func(t *testing.T) {
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: workers})
			if err != nil || len(got.Rows) != distinct || len(got.Columns) != 2 || got.Columns[0] != "bucket" || got.Columns[1] != "total" {
				t.Fatalf("rows=%d columns=%v err=%v", len(got.Rows), got.Columns, err)
			}
			for i, row := range got.Rows {
				if len(row) != 2 || row["bucket"] != int64(i) || row["total"] != int64(256/distinct) {
					t.Fatalf("group %d: %v", i, row)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLGroupField(b *testing.B) {
	groupFieldCases(b, func(label string, query *CompiledSQLQuery, src SQLSourceResolver, workers, distinct int) {
		b.Run(label, func(b *testing.B) {
			opts := SQLQueryOptions{Workers: workers}
			b.ReportAllocs()
			for b.Loop() {
				got, err := query.Execute(context.Background(), src, nil, opts)
				if err != nil || len(got.Rows) != distinct {
					b.Fatalf("groups=%d err=%v", len(got.Rows), err)
				}
			}
		})
	})
}

func groupFieldCases(t testing.TB, visit func(string, *CompiledSQLQuery, SQLSourceResolver, int, int)) {
	for _, distinct := range []int{4, 256} {
		rows := make([]SQLRow, 256)
		for i := range rows {
			rows[i] = SQLRow{"id": int64(i % distinct)}
		}
		src := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) { return rows, nil })
		for _, tc := range []struct{ name, key string }{
			{"field", "s.id"}, {"mixed", "s.id, 1"}, {"expr", "s.id + 0"},
		} {
			query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS total GROUP BY " + tc.key + " HAVING COUNT(*) >= 1")
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for _, workers := range []int{0, 4} {
				label := fmt.Sprintf("%s_%d_%d", tc.name, distinct, workers)
				visit(label, query, src, workers, distinct)
			}
		}
	}
}

func TestSQLGroupFieldHeap(t *testing.T) {
	if os.Getenv("SQL_GROUP_FIELD_HEAP") != "1" {
		t.Skip("use make inspect-sql-group-field")
	}
	fts135IsolateTimer(t)
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	rows, fields, query := maxGroupKeysBenchmarkInput()
	for _, n := range []int{1, 256} {
		for _, name := range []string{"field", "literal", "mixed"} {
			literal := sqlExpr{kind: "literal", value: int64(1)}
			by := []sqlExpr{literal}
			if name != "literal" {
				by = []sqlExpr{fields[0]}
				if name == "mixed" {
					by = append(by, literal)
				}
			}
			run := func() {
				groups, err := groupSQLRowsWithLimit(rows[:n], by, query, 256)
				if err != nil || len(groups) == 0 {
					t.Fatal(err)
				}
			}
			runtime.GC()
			for range 8 {
				run()
			}
			for range 5 {
				var a, b runtime.MemStats
				runtime.ReadMemStats(&a)
				run()
				runtime.ReadMemStats(&b)
				t.Logf("group-field %s %d %d %d", name, n, b.TotalAlloc-a.TotalAlloc, b.Mallocs-a.Mallocs)
			}
		}
	}
}
