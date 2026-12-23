package hatSql

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestM052AANativeJoinMatchesFallbackAndIsSelected(t *testing.T) {
	left := []SQLRow{
		{"id": int64(1), "k": "a"},
		{"id": int64(2), "k": "b"},
		{"id": int64(3), "k": "a"},
		{"id": int64(4), "k": nil},
	}
	right := []SQLRow{
		{"k": "a", "value": "x"},
		{"k": "a", "value": "y"},
		{"k": "b", "value": "z"},
		{"k": nil, "value": "null-never-matches"},
	}
	resolver := SQLSourceResolverFunc(func(_ string, key string) ([]SQLRow, error) {
		switch key {
		case "left":
			return left, nil
		case "right":
			return right, nil
		default:
			t.Fatalf("unexpected source key %q", key)
			return nil, nil
		}
	})
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}

	var event SQLQueryEvent
	automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
		Observer: SQLQueryObserverFunc(func(observed SQLQueryEvent) {
			event = observed
		}),
	})
	if err != nil {
		t.Fatalf("automatic native join: %v", err)
	}
	fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("fallback join: %v", err)
	}
	if !reflect.DeepEqual(automatic.Columns, fallback.Columns) || !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
		t.Fatalf("automatic result = %#v, fallback = %#v", automatic, fallback)
	}
	want := []SQLRow{
		{"id": int64(1), "value": "x"},
		{"id": int64(1), "value": "y"},
		{"id": int64(2), "value": "z"},
		{"id": int64(3), "value": "x"},
		{"id": int64(3), "value": "y"},
	}
	if !reflect.DeepEqual(automatic.Rows, want) {
		t.Fatalf("join rows = %#v, want %#v", automatic.Rows, want)
	}
	if !sqlQueryEventHasOperator(event, "NATIVE DATAFLOW") {
		t.Fatalf("automatic operators = %#v, want NATIVE DATAFLOW", event.Operators)
	}
}

func TestM052AANativeJoinMatchesFallbackWithFilterAndProjection(t *testing.T) {
	left := []SQLRow{
		{"id": int64(1), "k": int64(1)},
		{"id": int64(2), "k": int64(2)},
		{"id": int64(3), "k": int64(1)},
	}
	right := []SQLRow{
		{"k": int64(1), "value": int64(4)},
		{"k": int64(1), "value": int64(8)},
		{"k": int64(2), "value": int64(2)},
	}
	resolver := m052AANativeJoinResolver(t, left, right)
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k WHERE r.value >= 4 SELECT l.id, l.id + r.value AS total")
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	var event SQLQueryEvent
	automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
		Observer: SQLQueryObserverFunc(func(observed SQLQueryEvent) { event = observed }),
	})
	if err != nil {
		t.Fatalf("automatic filtered join: %v", err)
	}
	fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("fallback filtered join: %v", err)
	}
	if !reflect.DeepEqual(automatic.Columns, fallback.Columns) || !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
		t.Fatalf("automatic result = %#v, fallback = %#v", automatic, fallback)
	}
	want := []SQLRow{
		{"id": int64(1), "total": int64(5)},
		{"id": int64(1), "total": int64(9)},
		{"id": int64(3), "total": int64(7)},
		{"id": int64(3), "total": int64(11)},
	}
	if !reflect.DeepEqual(automatic.Rows, want) {
		t.Fatalf("filtered join rows = %#v, want %#v", automatic.Rows, want)
	}
	if !sqlQueryEventHasOperator(event, "NATIVE DATAFLOW") {
		t.Fatalf("filtered join operators = %#v, want NATIVE DATAFLOW", event.Operators)
	}
}

func TestM052AANativeJoinLeftMatchesFallbackAndKeepsFallbackPlan(t *testing.T) {
	left := []SQLRow{
		{"id": int64(1), "k": "a"},
		{"id": int64(2), "k": "missing"},
		{"id": int64(3), "k": "a"},
		{"id": int64(4), "k": nil},
		{"id": int64(5), "k": "explicit-null"},
	}
	right := []SQLRow{
		{"k": "a", "value": "x"},
		{"k": "a", "value": "y"},
		{"k": nil, "value": "null-key-must-not-match"},
		{"k": "explicit-null", "value": nil},
	}
	cases := []struct {
		name  string
		query string
		want  []SQLRow
	}{
		{
			name:  "duplicate matches preserve left and right order and unmatched rows are null extended",
			query: "FROM CACHE('left') AS l LEFT JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value",
			want: []SQLRow{
				{"id": int64(1), "value": "x"},
				{"id": int64(1), "value": "y"},
				{"id": int64(2), "value": nil},
				{"id": int64(3), "value": "x"},
				{"id": int64(3), "value": "y"},
				{"id": int64(4), "value": nil},
				{"id": int64(5), "value": nil},
			},
		},
		{
			name:  "where runs after null extension and retains matched null values",
			query: "FROM CACHE('left') AS l LEFT JOIN CACHE('right') AS r ON l.k = r.k WHERE r.value IS NULL SELECT l.id, r.value",
			want: []SQLRow{
				{"id": int64(2), "value": nil},
				{"id": int64(4), "value": nil},
				{"id": int64(5), "value": nil},
			},
		},
	}
	resolver := m052AANativeJoinResolver(t, left, right)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			compiled, err := CompileSQLQuery(testCase.query)
			if err != nil {
				t.Fatalf("compile SQL: %v", err)
			}
			var event SQLQueryEvent
			automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
				Observer: SQLQueryObserverFunc(func(observed SQLQueryEvent) { event = observed }),
			})
			if err != nil {
				t.Fatalf("automatic LEFT join: %v", err)
			}
			fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
			if err != nil {
				t.Fatalf("fallback LEFT join: %v", err)
			}
			if !reflect.DeepEqual(automatic.Columns, fallback.Columns) || !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
				t.Fatalf("automatic result = %#v, fallback = %#v", automatic, fallback)
			}
			if !reflect.DeepEqual(automatic.Rows, testCase.want) {
				t.Fatalf("LEFT join rows = %#v, want %#v", automatic.Rows, testCase.want)
			}
			if sqlQueryEventHasOperator(event, "NATIVE DATAFLOW") {
				t.Fatalf("closed LEFT-join candidate unexpectedly selected native dataflow: %#v", event.Operators)
			}
		})
	}
}

func TestM052AANativeJoinFallsBackForUnsupportedShapes(t *testing.T) {
	resolver := m052AANativeJoinResolver(t,
		[]SQLRow{{"id": int64(1), "k": "a"}},
		[]SQLRow{{"k": "a", "value": "x"}},
	)
	queries := []string{
		"FROM CACHE('left') AS l LEFT JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value",
		"FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value ORDER BY l.id LIMIT 1",
	}
	for _, source := range queries {
		t.Run(source, func(t *testing.T) {
			compiled, err := CompileSQLQuery(source)
			if err != nil {
				t.Fatalf("compile SQL: %v", err)
			}
			var event SQLQueryEvent
			automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
				Observer: SQLQueryObserverFunc(func(observed SQLQueryEvent) { event = observed }),
			})
			if err != nil {
				t.Fatalf("automatic fallback: %v", err)
			}
			fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
			if err != nil {
				t.Fatalf("disabled fallback: %v", err)
			}
			if !reflect.DeepEqual(automatic.Columns, fallback.Columns) || !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
				t.Fatalf("automatic result = %#v, fallback = %#v", automatic, fallback)
			}
			if sqlQueryEventHasOperator(event, "NATIVE DATAFLOW") {
				t.Fatalf("unsupported shape unexpectedly used native dataflow: %#v", event.Operators)
			}
		})
	}
}

func TestM052AANativeJoinTypedKeysMatchFallback(t *testing.T) {
	left := []SQLRow{
		{"id": "zero", "k": math.Copysign(0, -1)},
		{"id": "number", "k": int64(1)},
		{"id": "boolean", "k": true},
		{"id": "string", "k": "1"},
	}
	right := []SQLRow{
		{"k": float64(0), "value": "zero"},
		{"k": float64(1), "value": "number"},
		{"k": true, "value": "boolean"},
		{"k": "1", "value": "string"},
	}
	resolver := m052AANativeJoinResolver(t, left, right)
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	var event SQLQueryEvent
	automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{
		Observer: SQLQueryObserverFunc(func(observed SQLQueryEvent) { event = observed }),
	})
	if err != nil {
		t.Fatalf("automatic typed join: %v", err)
	}
	fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("fallback typed join: %v", err)
	}
	if !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
		t.Fatalf("automatic typed rows = %#v, fallback = %#v", automatic.Rows, fallback.Rows)
	}
	if !sqlQueryEventHasOperator(event, "NATIVE DATAFLOW") {
		t.Fatalf("typed join operators = %#v, want NATIVE DATAFLOW", event.Operators)
	}
}

func TestM052AANativeJoinHonorsContextAndBudgets(t *testing.T) {
	resolver := m052AANativeJoinResolver(t,
		[]SQLRow{{"id": int64(1), "k": "a"}, {"id": int64(2), "k": "a"}},
		[]SQLRow{{"k": "a", "value": int64(1)}, {"k": "a", "value": int64(2)}},
	)
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := compiled.Execute(canceled, resolver, nil, SQLQueryOptions{}); err == nil {
		t.Fatal("canceled native join unexpectedly succeeded")
	}
	if _, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{MaxRows: 3}); err == nil {
		t.Fatal("native join exceeded MaxRows without an error")
	}
	if _, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{MaxJoinWork: 1}); err == nil {
		t.Fatal("native join exceeded MaxJoinWork without an error")
	}
}

func m052AANativeJoinResolver(t *testing.T, left, right []SQLRow) SQLSourceResolver {
	t.Helper()
	return SQLSourceResolverFunc(func(_ string, key string) ([]SQLRow, error) {
		switch key {
		case "left":
			return left, nil
		case "right":
			return right, nil
		default:
			t.Fatalf("unexpected source key %q", key)
			return nil, nil
		}
	})
}

var m052AANativeJoinBenchmarkSink SQLQueryResult

func BenchmarkCompiledSQLAutomaticNativeJoinFallback(b *testing.B) {
	compiled, resolver := m052AANativeJoinBenchmarkSetup(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
		if err != nil {
			b.Fatal(err)
		}
		m052AANativeJoinBenchmarkSink = result
	}
}

func BenchmarkCompiledSQLAutomaticNativeJoin(b *testing.B) {
	compiled, resolver := m052AANativeJoinBenchmarkSetup(b)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{})
		if err != nil {
			b.Fatal(err)
		}
		m052AANativeJoinBenchmarkSink = result
	}
}

func m052AANativeJoinBenchmarkSetup(b *testing.B) (*CompiledSQLQuery, SQLSourceResolver) {
	b.Helper()
	const (
		leftCount  = 4096
		rightCount = 256
		keyCount   = 128
	)
	left := make([]SQLRow, leftCount)
	for index := range left {
		left[index] = SQLRow{"id": int64(index), "k": int64(index % keyCount)}
	}
	right := make([]SQLRow, rightCount)
	for index := range right {
		right[index] = SQLRow{"k": int64(index % keyCount), "value": int64(index)}
	}
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k SELECT l.id, r.value")
	if err != nil {
		b.Fatalf("compile benchmark SQL: %v", err)
	}
	resolver := SQLSourceResolverFunc(func(_ string, key string) ([]SQLRow, error) {
		if key == "left" {
			return left, nil
		}
		return right, nil
	})
	return compiled, resolver
}

func TestM052AAReusableJoinFrameMatchesMergeSQLRows(t *testing.T) {
	outer := &sqlExecRow{projected: SQLRow{"outer_only": int64(9)}}
	environment := &sqlEvalEnvironment{ctes: map[string][]SQLRow{"seed": {{"id": int64(1)}}}}
	cases := []struct {
		name  string
		left  sqlExecRow
		right sqlExecRow
	}{
		{
			name:  "single sources with duplicate fields",
			left:  newSQLSingleSourceExecRowAt("l", SQLRow{"id": int64(1), "shared": "left"}, 4),
			right: newSQLSingleSourceExecRowAt("r", SQLRow{"shared": "right", "value": int64(10)}, 7),
		},
		{
			name:  "nil and empty source rows",
			left:  newSQLSingleSourceExecRowAt("l", nil, 5),
			right: newSQLSingleSourceExecRowAt("r", SQLRow{}, 8),
		},
		{
			name: "merged sources and inherited environment",
			left: sqlExecRow{
				sources: map[string]SQLRow{"a": {"shared": "a"}, "b": {"id": int64(2)}},
				order:   []string{"a", "b"}, ordinals: map[string]int{"a": 2, "b": 3},
				outer: outer, environment: environment,
			},
			right: sqlExecRow{
				sources: map[string]SQLRow{"c": {"shared": "c"}},
				order:   []string{"c"}, ordinals: map[string]int{"c": 6},
			},
		},
		{
			name:  "duplicate aliases preserve right map and ordinal",
			left:  newSQLSingleSourceExecRowAt("same", SQLRow{"shared": "left"}, 10),
			right: newSQLSingleSourceExecRowAt("same", SQLRow{"shared": "right"}, 11),
		},
		{
			name:  "reuse clears stale aliases and fields",
			left:  newSQLSingleSourceExecRowAt("new-left", SQLRow{"id": int64(3)}, 12),
			right: newSQLSingleSourceExecRowAt("new-right", SQLRow{"value": int64(12)}, 13),
		},
	}

	frame := sqlExecRow{}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			leftBefore := cloneSQLExecRowForM052AAFrameTest(testCase.left)
			rightBefore := cloneSQLExecRowForM052AAFrameTest(testCase.right)
			want := mergeSQLRows(testCase.left, testCase.right)
			m052aaReuseSQLExecRow(&frame, testCase.left, testCase.right)
			if !reflect.DeepEqual(frame, want) {
				t.Fatalf("reused frame = %#v, mergeSQLRows = %#v", frame, want)
			}
			for _, field := range []struct{ qualifier, name string }{
				{"", "shared"}, {"l", "id"}, {"r", "value"}, {"", "outer_only"},
			} {
				if got, expected := sqlField(frame, field.qualifier, field.name), sqlField(want, field.qualifier, field.name); !reflect.DeepEqual(got, expected) {
					t.Fatalf("sqlField(%q, %q) = %#v, want %#v", field.qualifier, field.name, got, expected)
				}
			}
			if !reflect.DeepEqual(testCase.left, leftBefore) || !reflect.DeepEqual(testCase.right, rightBefore) {
				t.Fatal("frame update mutated an input execution row")
			}
		})
	}
}

func TestM052AANativeJoinReusableFrameMatchesFallback(t *testing.T) {
	left := []SQLRow{
		{"id": int64(1), "k": "a", "shared": "left-a"},
		{"id": int64(2), "k": "a"},
		{"id": int64(3), "k": "b"},
	}
	right := []SQLRow{
		{"k": "a", "shared": "right-a", "value": int64(10)},
		{"k": "a", "value": int64(11)},
		{"k": "b", "shared": "right-b", "value": int64(12)},
	}
	leftBefore := cloneSQLRowsForM052AAFrameTest(left)
	rightBefore := cloneSQLRowsForM052AAFrameTest(right)
	resolver := m052AANativeJoinResolver(t, left, right)
	compiled, err := CompileSQLQuery("FROM CACHE('left') AS l JOIN CACHE('right') AS r ON l.k = r.k WHERE r.value >= 0 SELECT l.id, r.value, shared AS shared_value")
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	automatic, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("automatic native join: %v", err)
	}
	fallback, err := compiled.Execute(context.Background(), resolver, nil, SQLQueryOptions{DisableNativeDataflow: true})
	if err != nil {
		t.Fatalf("fallback join: %v", err)
	}
	if !reflect.DeepEqual(automatic.Columns, fallback.Columns) || !reflect.DeepEqual(automatic.Rows, fallback.Rows) {
		t.Fatalf("automatic result = %#v, fallback = %#v", automatic, fallback)
	}
	want := []SQLRow{
		{"id": int64(1), "value": int64(10), "shared_value": "left-a"},
		{"id": int64(1), "value": int64(11), "shared_value": "left-a"},
		{"id": int64(2), "value": int64(10), "shared_value": "right-a"},
		{"id": int64(2), "value": int64(11), "shared_value": nil},
		{"id": int64(3), "value": int64(12), "shared_value": "right-b"},
	}
	if !reflect.DeepEqual(automatic.Rows, want) {
		t.Fatalf("native rows = %#v, want %#v", automatic.Rows, want)
	}
	if !reflect.DeepEqual(left, leftBefore) || !reflect.DeepEqual(right, rightBefore) {
		t.Fatal("native join mutated input rows")
	}
}

func m052aaReuseSQLExecRow(dst *sqlExecRow, left, right sqlExecRow) {
	capacity := len(left.order) + len(right.order) + 2
	if dst.sources == nil {
		dst.sources = make(map[string]SQLRow, capacity)
	} else {
		clear(dst.sources)
	}
	if dst.ordinals == nil {
		dst.ordinals = make(map[string]int, capacity)
	} else {
		clear(dst.ordinals)
	}
	if cap(dst.order) < capacity {
		dst.order = make([]string, 0, capacity)
	} else {
		dst.order = dst.order[:0]
	}
	dst.singleAlias = ""
	dst.singleRow = nil
	dst.singleOrdinal = 0
	dst.columnar = nil
	dst.columnarRow = 0
	dst.projected = nil
	dst.outer = left.outer
	if dst.outer == nil {
		dst.outer = right.outer
	}
	dst.environment = left.environment
	if dst.environment == nil {
		dst.environment = right.environment
	}
	m052aaAppendSQLExecRowSources(dst, left)
	m052aaAppendSQLExecRowSources(dst, right)
}

func m052aaAppendSQLExecRowSources(dst *sqlExecRow, source sqlExecRow) {
	if source.singleRow != nil {
		dst.sources[source.singleAlias] = source.singleRow
		dst.order = append(dst.order, source.singleAlias)
		dst.ordinals[source.singleAlias] = source.singleOrdinal
		return
	}
	for _, alias := range source.order {
		dst.sources[alias] = source.sources[alias]
		dst.order = append(dst.order, alias)
		dst.ordinals[alias] = source.ordinals[alias]
	}
}

func cloneSQLExecRowForM052AAFrameTest(row sqlExecRow) sqlExecRow {
	clone := row
	if row.sources != nil {
		clone.sources = make(map[string]SQLRow, len(row.sources))
		for alias, source := range row.sources {
			clone.sources[alias] = cloneSQLRowsForM052AAFrameTest([]SQLRow{source})[0]
		}
	}
	clone.order = append([]string(nil), row.order...)
	if row.ordinals != nil {
		clone.ordinals = make(map[string]int, len(row.ordinals))
		for alias, ordinal := range row.ordinals {
			clone.ordinals[alias] = ordinal
		}
	}
	clone.singleRow = cloneSQLRowsForM052AAFrameTest([]SQLRow{row.singleRow})[0]
	clone.projected = cloneSQLRowsForM052AAFrameTest([]SQLRow{row.projected})[0]
	return clone
}

func cloneSQLRowsForM052AAFrameTest(rows []SQLRow) []SQLRow {
	clones := make([]SQLRow, len(rows))
	for index, row := range rows {
		if row == nil {
			continue
		}
		clones[index] = make(SQLRow, len(row))
		for key, value := range row {
			clones[index][key] = value
		}
	}
	return clones
}
