package hatSql

import (
	"context"
	"reflect"
	"sort"
	"strconv"
	"testing"
)

type limitByBenchmarkResolver struct {
	rows []SQLRow
}

func (resolver limitByBenchmarkResolver) ResolveSQLSource(name, key string) ([]SQLRow, error) {
	return resolver.rows, nil
}

type limitByStreamingResolver struct {
	rows         []SQLRow
	resolveCalls int
	streamCalls  int
	trackCalls   bool
}

func (resolver *limitByStreamingResolver) ResolveSQLSource(name, key string) ([]SQLRow, error) {
	if resolver.trackCalls {
		resolver.resolveCalls++
	}
	return resolver.rows, nil
}

func (resolver *limitByStreamingResolver) StreamSQLSource(ctx context.Context, name, key string, visit func(Row) error) error {
	if resolver.trackCalls {
		resolver.streamCalls++
	}
	for _, row := range resolver.rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return nil
}

type limitByOrderedStreamingResolver struct {
	rows         []SQLRow
	resolveCalls int
	streamCalls  int
	streamedRows int
	trackCalls   bool
}

func (resolver *limitByOrderedStreamingResolver) ResolveSQLSource(name, key string) ([]SQLRow, error) {
	if resolver.trackCalls {
		resolver.resolveCalls++
	}
	return resolver.rows, nil
}

func (resolver *limitByOrderedStreamingResolver) StreamSQLOrderedSource(ctx context.Context, name, key, field string, desc, nullsFirst, nullsLast bool, visit func(SQLRow) error) (bool, error) {
	if resolver.trackCalls {
		resolver.streamCalls++
	}
	for _, row := range resolver.rows {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if resolver.trackCalls {
			resolver.streamedRows++
		}
		if err := visit(row); err != nil {
			return true, err
		}
	}
	return true, nil
}

func TestSQLLimitByKeepsGlobalOrderAndCapsEachGroup(t *testing.T) {
	result, err := ExecuteSQLQuery(`FROM VALUES
		('us', 10),
		('eu', 8),
		('us', 7),
		('eu', 6),
		('us', 5),
		('apac', 4),
		('eu', 3)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 2 BY region`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "eu", "score": int64(8)},
		{"region": "us", "score": int64(7)},
		{"region": "eu", "score": int64(6)},
		{"region": "apac", "score": int64(4)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitBySupportsCompositeKeysAndGlobalLimit(t *testing.T) {
	result, err := ExecuteSQLQuery(`FROM VALUES
		('us', 'a', 10),
		('us', 'a', 9),
		('us', 'b', 8),
		('us', 'b', 7),
		('eu', 'a', 6),
		('eu', 'a', 5)
	AS values(region, kind, score)
	SELECT region, kind, score
	ORDER BY score DESC
	LIMIT 1 BY region, kind
	LIMIT 3`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{
		{"region": "us", "kind": "a", "score": int64(10)},
		{"region": "us", "kind": "b", "score": int64(8)},
		{"region": "eu", "kind": "a", "score": int64(6)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitByTreatsNullAsOneGroup(t *testing.T) {
	result, err := ExecuteSQLQuery(`FROM VALUES
		(NULL, 10),
		(NULL, 9),
		('us', 8),
		('us', 7)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 1 BY region`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{
		{"region": nil, "score": int64(10)},
		{"region": "us", "score": int64(8)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitByUsesSourceFieldsNotSelectedColumns(t *testing.T) {
	result, err := ExecuteSQLQuery(`FROM VALUES
		('us', 10),
		('us', 9),
		('eu', 8),
		('eu', 7)
	AS values(region, score)
	SELECT score
	ORDER BY score DESC
	LIMIT 1 BY region`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{
		{"score": int64(10)},
		{"score": int64(8)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitByUsesQueryCollation(t *testing.T) {
	result, err := ExecuteSQLQueryParameters(context.Background(), `FROM VALUES
		('A', 10),
		('a', 9),
		('B', 8)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 1 BY region`, nil, nil, SQLQueryOptions{Collation: SQLCollationUnicodeCI})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
	}
	want := []SQLRow{
		{"region": "A", "score": int64(10)},
		{"region": "B", "score": int64(8)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitByCompositeKeyDoesNotUseValueDelimiters(t *testing.T) {
	result, err := ExecuteSQLQuery(`FROM VALUES
		('a\x00b', 'c', 10),
		('a', 'b\x00c', 9)
	AS values(first, second, score)
	SELECT first, second
	ORDER BY score DESC
	LIMIT 1 BY first, second`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	if len(result.Rows) != 2 {
		t.Fatalf("rows = %#v, want two distinct composite groups", result.Rows)
	}
}

func TestSQLLimitByExplainIncludesOperator(t *testing.T) {
	result, err := ExecuteSQLQuery(`EXPLAIN FROM VALUES ('us', 10) AS values(region, score) SELECT region, score LIMIT 1 BY region`, nil)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	for _, row := range result.Rows {
		if row["node"] == "LIMIT BY" {
			return
		}
	}
	t.Fatalf("EXPLAIN rows = %#v, missing LIMIT BY", result.Rows)
}

func TestSQLLimitByBindsPreparedGroupExpressions(t *testing.T) {
	result, err := ExecuteSQLQueryParameters(context.Background(), `FROM VALUES
		('us', 10),
		('us', 9),
		('eu', 8),
		('eu', 7)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 1 BY $1, region`, nil, []interface{}{"constant"}, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
	}
	want := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "eu", "score": int64(8)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLLimitByStreamsThroughRowCallback(t *testing.T) {
	var got []SQLRow
	err := ExecuteSQLQueryRows(context.Background(), `FROM VALUES
		('us', 10),
		('us', 9),
		('eu', 8),
		('eu', 7)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 1 BY region`, nil, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
		got = append(got, row)
		return nil
	})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryRows() error = %v", err)
	}
	want := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "eu", "score": int64(8)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %#v, want %#v", got, want)
	}
}

func TestSQLLimitByCallbackFallbackPreservesStableOrderAndCollation(t *testing.T) {
	resolver := &limitByStreamingResolver{
		rows: []SQLRow{
			{"region": "A", "score": int64(10)},
			{"region": "a", "score": int64(10)},
			{"region": "B", "score": int64(10)},
			{"region": "b", "score": int64(9)},
			{"region": "C", "score": int64(10)},
		},
		trackCalls: true,
	}
	var got []SQLRow
	err := ExecuteSQLQueryRows(context.Background(), `FROM CACHE('events')
		SELECT region, score
		ORDER BY score DESC
		LIMIT 1 BY region
		LIMIT 2 OFFSET 1`, resolver, nil, SQLQueryOptions{Collation: SQLCollationUnicodeCI}, func(_ []string, row SQLRow) error {
		got = append(got, row)
		return nil
	})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryRows() error = %v", err)
	}
	if resolver.resolveCalls != 1 || resolver.streamCalls != 0 {
		t.Fatalf("source calls = resolve %d, stream %d; current fallback wants resolve 1 and stream 0", resolver.resolveCalls, resolver.streamCalls)
	}
	want := []SQLRow{
		{"region": "B", "score": int64(10)},
		{"region": "C", "score": int64(10)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %#v, want %#v", got, want)
	}
}

func TestSQLLimitByIndexedOrderCallbackPreservesGlobalLimitAndOffset(t *testing.T) {
	resolver := &limitByOrderedStreamingResolver{trackCalls: true, rows: []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "us", "score": int64(9)},
		{"region": "eu", "score": int64(8)},
		{"region": "eu", "score": int64(7)},
		{"region": "apac", "score": int64(6)},
		{"region": "ca", "score": int64(5)},
	}}
	var got []SQLRow
	err := ExecuteSQLQueryRows(context.Background(), `FROM CACHE('events') AS src
		SELECT src.region AS region, src.score AS score
		ORDER BY src.score DESC
		LIMIT 1 BY src.region
		LIMIT 2 OFFSET 1`, resolver, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
		got = append(got, row)
		return nil
	})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryRows() error = %v", err)
	}
	want := []SQLRow{
		{"region": "eu", "score": int64(8)},
		{"region": "apac", "score": int64(6)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rows = %#v, want %#v", got, want)
	}
	if resolver.resolveCalls != 1 || resolver.streamCalls != 0 {
		t.Fatalf("source calls = resolve %d, ordered stream %d, want materialized fallback", resolver.resolveCalls, resolver.streamCalls)
	}
}

func TestSQLLimitByIndexedOrderCallbackMatchesMaterializedWithUnselectedNullableGroupKey(t *testing.T) {
	rows := []SQLRow{
		{"region": nil, "id": "null-first", "score": int64(12)},
		{"region": "us", "id": "us-first", "score": int64(10)},
		{"region": "us", "id": "us-second", "score": int64(9)},
		{"region": nil, "id": "null-second", "score": int64(8)},
		{"region": "eu", "id": "eu-first", "score": int64(8)},
		{"region": "eu", "id": "eu-second", "score": int64(7)},
		{"region": "", "id": "empty-region", "score": int64(6)},
		{"region": "us", "id": "us-third", "score": int64(5)},
	}
	sort.SliceStable(rows, func(left, right int) bool {
		return rows[left]["score"].(int64) > rows[right]["score"].(int64)
	})
	query := `FROM CACHE('events') AS src
		SELECT src.id AS id, src.score AS score
		ORDER BY src.score DESC
		LIMIT 2 BY src.region
		LIMIT 4 OFFSET 1`

	resolver := &limitByOrderedStreamingResolver{trackCalls: true, rows: rows}
	want, err := ExecuteSQLQuery(query, resolver)
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	resolver.resolveCalls = 0
	resolver.streamCalls = 0
	resolver.streamedRows = 0
	var columns []string
	var got []SQLRow
	err = ExecuteSQLQueryRows(context.Background(), query, resolver, nil, SQLQueryOptions{}, func(gotColumns []string, row SQLRow) error {
		columns = append([]string(nil), gotColumns...)
		got = append(got, row)
		return nil
	})
	if err != nil {
		t.Fatalf("streaming ExecuteSQLQueryRows() error = %v", err)
	}
	if !reflect.DeepEqual(columns, want.Columns) || !reflect.DeepEqual(got, want.Rows) {
		t.Fatalf("streamed result = columns %#v rows %#v, materialized result = columns %#v rows %#v", columns, got, want.Columns, want.Rows)
	}
	if resolver.resolveCalls != 1 || resolver.streamCalls != 0 {
		t.Fatalf("source calls = resolve %d, ordered stream %d, want materialized fallback", resolver.resolveCalls, resolver.streamCalls)
	}
}

func TestSQLLimitByIndexedOrderCallbackPreservesConfiguredBudgetFallback(t *testing.T) {
	rows := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "us", "score": int64(9)},
		{"region": "eu", "score": int64(8)},
		{"region": "eu", "score": int64(7)},
		{"region": "apac", "score": int64(6)},
		{"region": "ca", "score": int64(5)},
	}
	query := `FROM CACHE('events') AS src
		SELECT src.region AS region, src.score AS score
		ORDER BY src.score DESC
		LIMIT 1 BY src.region
		LIMIT 2 OFFSET 1`
	tests := []struct {
		name    string
		options SQLQueryOptions
	}{
		{name: "source row limit", options: SQLQueryOptions{MaxRows: 2}},
		{name: "result byte limit", options: SQLQueryOptions{MaxResultBytes: 1}},
		{name: "sort memory limit", options: SQLQueryOptions{MaxSortBytes: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := &limitByOrderedStreamingResolver{rows: rows, trackCalls: true}
			callbacks := 0
			err := ExecuteSQLQueryRows(context.Background(), query, resolver, nil, test.options, func(_ []string, _ SQLRow) error {
				callbacks++
				return nil
			})
			if err == nil {
				t.Fatal("query exceeded its configured budget without an error")
			}
			if callbacks != 0 {
				t.Fatalf("callbacks = %d, want 0 when a configured budget fails", callbacks)
			}
			if resolver.resolveCalls != 1 || resolver.streamCalls != 0 {
				t.Fatalf("source calls = resolve %d, ordered stream %d; configured budgets should retain the materialized fallback", resolver.resolveCalls, resolver.streamCalls)
			}
		})
	}
}

func TestSQLLimitByFallbackPreservesLateProjectionError(t *testing.T) {
	resolver := &limitByStreamingResolver{
		rows: []SQLRow{
			{"region": "us", "score": int64(10), "payload": "42"},
			{"region": "us", "score": int64(1), "payload": "not-a-number"},
		},
		trackCalls: true,
	}
	callbacks := 0
	err := ExecuteSQLQueryRows(context.Background(), `FROM CACHE('events')
		SELECT region, CAST(payload AS NUMBER) AS parsed
		ORDER BY score DESC
		LIMIT 1 BY region`, resolver, nil, SQLQueryOptions{}, func(_ []string, _ SQLRow) error {
		callbacks++
		return nil
	})
	if ErrorCodeOf(err) != ErrorType {
		t.Fatalf("late projection error = %v, want type error", err)
	}
	if callbacks != 0 {
		t.Fatalf("callbacks = %d, want 0 before the late projection error", callbacks)
	}
	if resolver.resolveCalls != 1 || resolver.streamCalls != 0 {
		t.Fatalf("source calls = resolve %d, stream %d; expression query should retain materialized fallback", resolver.resolveCalls, resolver.streamCalls)
	}
}

func TestSQLLimitByStreamingPreservesRowResultAndSortBudgets(t *testing.T) {
	rows := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "eu", "score": int64(8)},
		{"region": "us", "score": int64(7)},
	}
	query := `FROM CACHE('events') SELECT region, score ORDER BY score DESC LIMIT 1 BY region`
	tests := []struct {
		name    string
		options SQLQueryOptions
	}{
		{name: "row limit", options: SQLQueryOptions{MaxRows: 2}},
		{name: "result byte limit", options: SQLQueryOptions{MaxResultBytes: 1}},
		{name: "sort memory limit", options: SQLQueryOptions{MaxSortBytes: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := &limitByStreamingResolver{rows: rows, trackCalls: true}
			callbacks := 0
			err := ExecuteSQLQueryRows(context.Background(), query, resolver, nil, test.options, func(_ []string, _ SQLRow) error {
				callbacks++
				return nil
			})
			if err == nil {
				t.Fatal("query exceeded its configured budget without an error")
			}
			if callbacks != 0 {
				t.Fatalf("callbacks = %d, want 0 when a configured budget fails", callbacks)
			}
		})
	}
}

func TestSQLLimitByWorksWithExternalSort(t *testing.T) {
	result, err := ExecuteSQLQueryParameters(context.Background(), `FROM VALUES
		('us', 10),
		('eu', 8),
		('us', 7),
		('eu', 6),
		('apac', 4)
	AS values(region, score)
	SELECT region, score
	ORDER BY score DESC
	LIMIT 1 BY region`, nil, nil, SQLQueryOptions{
		MaxSortBytes:   1,
		MaxSpillBytes:  1 << 20,
		SpillDirectory: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
	}
	want := []SQLRow{
		{"region": "us", "score": int64(10)},
		{"region": "eu", "score": int64(8)},
		{"region": "apac", "score": int64(4)},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("rows = %#v, want %#v", result.Rows, want)
	}
}

func BenchmarkSQLLimitBy(b *testing.B) {
	rows := make([]SQLRow, 10000)
	for index := range rows {
		rows[index] = SQLRow{
			"region": "region-" + strconv.Itoa(index%100),
			"score":  int64((index * 7919) % 100000),
		}
	}
	resolver := limitByBenchmarkResolver{rows: rows}
	queries := []struct {
		name  string
		query string
	}{
		{name: "baseline", query: `FROM CACHE('events') SELECT region, score ORDER BY score DESC`},
		{name: "limit_by", query: `FROM CACHE('events') SELECT region, score ORDER BY score DESC LIMIT 2 BY region`},
	}
	for _, benchmark := range queries {
		b.Run(benchmark.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				result, err := ExecuteSQLQuery(benchmark.query, resolver)
				if err != nil {
					b.Fatal(err)
				}
				if benchmark.name == "limit_by" && len(result.Rows) != 200 {
					b.Fatalf("result rows = %d, want 200", len(result.Rows))
				}
			}
		})
	}
	b.Run("callback_stream", func(b *testing.B) {
		resolver := &limitByStreamingResolver{rows: rows}
		query := `FROM CACHE('events') SELECT region, score ORDER BY score DESC LIMIT 2 BY region`
		b.ReportAllocs()
		for range b.N {
			emitted := 0
			err := ExecuteSQLQueryRows(context.Background(), query, resolver, nil, SQLQueryOptions{}, func(_ []string, _ SQLRow) error {
				emitted++
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
			if emitted != 200 {
				b.Fatalf("result rows = %d, want 200", emitted)
			}
		}
	})
}

func BenchmarkSQLLimitByIndexedCallback(b *testing.B) {
	rows := make([]SQLRow, 10000)
	for index := range rows {
		rows[index] = SQLRow{
			"region": "region-" + strconv.Itoa(index%100),
			"score":  int64((index * 7919) % 100000),
		}
	}
	sort.SliceStable(rows, func(left, right int) bool {
		return rows[left]["score"].(int64) > rows[right]["score"].(int64)
	})
	query := `FROM CACHE('events') AS src
		SELECT src.region AS region, src.score AS score
		ORDER BY src.score DESC
		LIMIT 2 BY src.region
		LIMIT 200`

	benchmarks := []struct {
		name     string
		resolver SQLSourceResolver
	}{
		{name: "control", resolver: &limitByStreamingResolver{rows: rows}},
		{name: "candidate", resolver: &limitByOrderedStreamingResolver{rows: rows}},
	}
	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			if benchmark.name == "candidate" {
				b.Skip("CP4207: ordered streaming lost late errors and emitted partial results")
			}
			b.ReportAllocs()
			for range b.N {
				emitted := 0
				err := ExecuteSQLQueryRows(context.Background(), query, benchmark.resolver, nil, SQLQueryOptions{}, func(_ []string, _ SQLRow) error {
					emitted++
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				if emitted != 200 {
					b.Fatalf("result rows = %d, want 200", emitted)
				}
			}
		})
	}
}
