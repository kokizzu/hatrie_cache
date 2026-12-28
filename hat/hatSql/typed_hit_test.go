package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestSQLTypedHitFinal(t *testing.T) {
	const sql = "FROM CACHE('events') AS a FINAL JOIN CACHE('events') AS b FINAL(value INTEGER) " +
		"ON a.id = b.id SELECT a.id AS id, a.value AS original, b.value AS converted ORDER BY a.id"
	compiled, err := CompileSQLQuery(sql)
	if err != nil {
		t.Fatal(err)
	}
	opts := SQLQueryOptions{FinalSourceOptions: ch004FinalSourceOptionsResolver(ch004ReplacingFinalOptions)}
	for _, tc := range []struct {
		name     string
		fallback bool
		invalid  bool
	}{
		{"native", false, false}, {"fallback", true, false},
		{"nativeError", false, true}, {"fallbackError", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []SQLRow{
				{"id": "a", "version": uint64(1), "value": 1.0},
				{"id": "a", "version": uint64(2), "value": 7.0},
				{"id": "b", "version": uint64(1), "value": nil},
			}
			if tc.invalid {
				rows[2]["value"] = "bad"
			}
			snapshot := cloneSQLRows(rows)
			want := []SQLRow{
				{"id": "a", "original": 7.0, "converted": int64(7)},
				{"id": "b", "original": nil, "converted": nil},
			}
			rowIndex, rawCalls := 2, 0
			if tc.fallback {
				// Fallback validates the cached raw rows before replacement.
				rowIndex, rawCalls = 3, 1
			}
			for pass := range 2 {
				resolver := &ch004FinalPushdownResolver{rawRows: rows, finalRows: rows[1:], declineFinal: tc.fallback}
				var result SQLQueryResult
				var err error
				if pass == 0 {
					result, err = ExecuteSQLQueryContext(context.Background(), sql, resolver, opts)
				} else {
					result, err = compiled.Execute(context.Background(), resolver, nil, opts)
				}
				if resolver.finalCalls != 1 || resolver.sourceCalls != rawCalls || !reflect.DeepEqual(rows, snapshot) {
					t.Fatalf("pass %d final=%d raw=%d rows=%v err=%v", pass, resolver.finalCalls, resolver.sourceCalls, rows, err)
				}
				if tc.invalid {
					msg := fmt.Sprintf("row %d field %q expects INTEGER", rowIndex, "value")
					if err == nil || !strings.Contains(err.Error(), msg) {
						t.Fatalf("pass %d expected %q in %v", pass, msg, err)
					}
				} else if err != nil || !reflect.DeepEqual(result.Rows, want) {
					t.Fatalf("pass %d got %#v err=%v", pass, result.Rows, err)
				}
			}
		})
	}
}

func TestSQLTypedHitRowCopy(t *testing.T) {
	q, err := parseSQLQuery("FROM CACHE('items') AS src(n INTEGER) SELECT src.n")
	if err != nil {
		t.Fatal(err)
	}
	source := *q.from
	for _, input := range []SQLRow{nil, {}, {"n": nil}, {"n": 7.0}, {"n": "bad"}} {
		got, err := validateSQLSourceFieldTypeRow(source, input, 3)
		if input["n"] == "bad" {
			detail, ok := err.(sqlEvalError)
			if !ok || got != nil || !reflect.DeepEqual(detail.token, source.fieldTypes["n"].token) {
				t.Fatalf("invalid field diagnostic: %#v %v", got, err)
			}
			continue
		}
		want := cloneSQLRows([]SQLRow{input})[0]
		if input["n"] == 7.0 {
			want["n"] = int64(7)
		}
		if err != nil || got == nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("input=%v got=%#v err=%v", input, got, err)
		}
		got["added"] = true
		if _, exists := input["added"]; exists {
			t.Fatal("validation retained source map")
		}
	}
	payload := []byte("abc")
	input := SQLRow{"n": int64(7), "payload": payload}
	got, err := validateSQLSourceFieldTypeRow(source, input, 1)
	if err != nil || &got["payload"].([]byte)[0] != &payload[0] {
		t.Fatalf("expected shallow value copy: %v", err)
	}
	var row SQLRow
	slice := testing.AllocsPerRun(100, func() { row = cloneSQLRows([]SQLRow{input})[0] })
	direct := testing.AllocsPerRun(100, func() {
		row = make(SQLRow, len(input))
		for key, value := range input {
			row[key] = value
		}
	})
	validation := testing.AllocsPerRun(100, func() {
		row, err = validateSQLSourceFieldTypeRow(source, input, 1)
	})
	if err != nil || !reflect.DeepEqual(row, input) {
		t.Fatalf("invalid validation sample: %v %v", row, err)
	}
	t.Logf("row copy slice=%g direct=%g validation=%g", slice, direct, validation)
}

func TestSQLTypedHitOwnership(t *testing.T) {
	q, err := parseSQLQuery("FROM CACHE('items') AS src(n INTEGER) SELECT src.n")
	if err != nil {
		t.Fatal(err)
	}
	resolver := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) {
		t.Fatal("unexpected resolver call on hit")
		return nil, nil
	})
	const key = "CACHE\x00items"
	for _, final := range []bool{false, true} {
		for _, typed := range []bool{false, true} {
			source := *q.from
			source.final = final
			if !typed {
				source.fieldTypes = nil
			}
			control := &sqlExecutionControl{sources: map[string][]SQLRow{}, finalSources: map[string][]SQLRow{}}
			cache := control.sources
			if final {
				cache = control.finalSources
			}
			for _, input := range [][]SQLRow{nil, {}, {nil, {"n": nil}, {"n": 7.0, "extra": "x"}}, {{"n": 7.0}, {"n": "bad"}}} {
				cache[key] = input
				want, wantErr := validateSQLSourceFieldTypes(source, cloneSQLRows(input))
				got, err := resolveSQLSource(source, resolver, nil, nil, control)
				if !reflect.DeepEqual(err, wantErr) || !reflect.DeepEqual(got, want) {
					t.Fatalf("final=%v typed=%v got %#v %v want %#v %v", final, typed, got, err, want, wantErr)
				}
				if typed && len(input) == 2 && err == nil {
					t.Fatal("invalid integer accepted")
				}
				if len(got) == 3 {
					got[2]["n"] = int64(9)
					got[1] = nil
					if input[2]["n"] != 7.0 || input[1] == nil || input[0] != nil {
						t.Fatalf("cache mutated: %#v", input)
					}
				}
			}
		}
	}
}

func typedHitResolver(n int) SQLSourceResolver {
	rows := make([]SQLRow, n)
	for i := range rows {
		rows[i] = SQLRow{"id": int64(i), "n": int64(7)}
	}
	return SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) { return rows, nil })
}

func typedHitCases(visit func(label, name, sql string, n, workers int, want int64)) {
	// Materialize the first read without a variable-size join hash table.
	const first = "WITH ids AS (FROM CACHE('items') AS a(id INTEGER) SELECT a.id) FROM CACHE('items') AS b"
	const projection = " SELECT b.n AS answer"
	for _, n := range []int{1, 256} {
		for _, tc := range []struct{ name, sql string }{
			{"cold", "FROM CACHE('items') AS b(n INTEGER) SELECT b.n AS answer"},
			{"plain", first + projection}, {"hit", first + "(n INTEGER)" + projection},
		} {
			for _, workers := range []int{0, 4} {
				visit(fmt.Sprintf("%s_%d_%d", tc.name, n, workers), tc.name, tc.sql, n, workers, 7)
			}
		}
	}
}

func TestSQLTypedHitQueries(t *testing.T) {
	checkScopeExecution(t, typedHitCases, typedHitResolver)
}

func BenchmarkSQLTypedHit(b *testing.B) {
	typedHitCases(func(label, _, sql string, n, workers int, _ int64) {
		b.Run(label, func(b *testing.B) {
			compiled, err := CompileSQLQuery(sql)
			if err != nil {
				b.Fatal(err)
			}
			resolver := typedHitResolver(n)
			opts := SQLQueryOptions{Workers: workers}
			b.ReportAllocs()
			for b.Loop() {
				got, err := compiled.Execute(context.Background(), resolver, nil, opts)
				if err != nil || len(got.Rows) != n {
					b.Fatalf("rows=%d err=%v", len(got.Rows), err)
				}
			}
		})
	})
}

func TestSQLTypedHitResolutionCount(t *testing.T) {
	typedHitCases(func(label, name, sql string, n, workers int, want int64) {
		calls := 0
		rows := make([]SQLRow, n)
		for i := range rows {
			rows[i] = SQLRow{"id": int64(i), "n": 7.0}
		}
		resolver := SQLSourceResolverFunc(func(kind, key string) ([]SQLRow, error) {
			calls++
			return rows, nil
		})
		compiled, err := CompileSQLQuery(sql)
		if err != nil {
			t.Fatal(err)
		}
		opts := SQLQueryOptions{Workers: workers}
		var expected any = want
		if name == "plain" {
			expected = 7.0
		}
		for pass := range 3 {
			calls = 0
			var got SQLQueryResult
			if pass == 0 {
				got, err = ExecuteSQLQueryContext(context.Background(), sql, resolver, opts)
			} else {
				got, err = compiled.Execute(context.Background(), resolver, nil, opts)
			}
			if err != nil || calls != 1 || len(got.Rows) != n {
				t.Fatalf("%s pass=%d calls=%d rows=%d err=%v", label, pass, calls, len(got.Rows), err)
			}
			for i, row := range got.Rows {
				if row["answer"] != expected || rows[i]["n"] != 7.0 {
					t.Fatalf("%s pass=%d row=%d got=%v source=%v", label, pass, i, row, rows[i])
				}
			}
		}
	})
}
