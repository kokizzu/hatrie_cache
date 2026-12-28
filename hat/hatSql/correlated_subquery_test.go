package hatSql_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatSql"
)

const scalarProjection = "FROM VALUES (1), (2), (3) AS src(id) SELECT (FROM VALUES (40) AS inner_rows(n) SELECT inner_rows.n + 2) AS answer"

func TestSQLCorrelatedStaticProjection(t *testing.T) {
	for _, workers := range []int{0, 4} {
		for _, tc := range []struct {
			expression string
			want       interface{}
		}{
			{"inner_rows.n", int64(40)},
			{"inner_rows.n + 2", int64(42)},
			{"inner_rows.n / 0", nil},
		} {
			query := "FROM VALUES (1), (2), (3) AS src(id) SELECT (FROM VALUES (40) AS inner_rows(n) SELECT " + tc.expression + ") AS answer"
			result, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, nil, hatSql.SQLQueryOptions{Workers: workers})
			if err != nil || !reflect.DeepEqual(result.Columns, []string{"answer"}) || len(result.Rows) != 3 {
				t.Fatalf("workers=%d expr=%s result=%v err=%v", workers, tc.expression, result, err)
			}
			for i, row := range result.Rows {
				value, ok := row["answer"]
				if !ok || value != tc.want {
					t.Fatalf("workers=%d expr=%s row %d = %#v", workers, tc.expression, i, row)
				}
				row["answer"] = "changed"
			}
		}
	}
}

func TestSQLCorrelatedProjectionControls(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := hatSql.ExecuteSQLQueryContext(ctx, scalarProjection, nil, hatSql.SQLQueryOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled projection: %v", err)
	}
	if _, err := hatSql.ExecuteSQLQueryContext(context.Background(), scalarProjection, nil, hatSql.SQLQueryOptions{MaxExecutionSteps: 1}); !errors.Is(err, hatSql.ErrSQLExecutionStepsExceeded) {
		t.Fatalf("bounded projection: %v", err)
	}
	var events []hatSql.SQLQueryEvent
	opts := hatSql.SQLQueryOptions{Observer: hatSql.SQLQueryObserverFunc(func(event hatSql.SQLQueryEvent) {
		events = append(events, event)
	})}
	_, err := hatSql.ExecuteSQLQueryContext(context.Background(), scalarProjection, nil, opts)
	if err != nil || len(events) != 1 || !events[0].OK || events[0].OutputRows != 3 {
		t.Fatalf("observed projection: events=%v err=%v", events, err)
	}
	var projected []int
	for _, op := range events[0].Operators {
		if op.Node == "PROJECT" {
			projected = append(projected, op.OutputRows)
		}
	}
	if !reflect.DeepEqual(projected, []int{1, 1, 1, 3}) {
		t.Fatalf("projected rows per operator = %v", projected)
	}
}

type scalarProjectionSource struct {
	calls int
	value int64
}

func (s *scalarProjectionSource) ResolveSQLSource(name, key string) ([]hatSql.Row, error) {
	s.calls++
	return []hatSql.Row{{"n": s.value}}, nil
}

func TestSQLCorrelatedProjectionCTEScope(t *testing.T) {
	const query = "WITH seed AS (FROM CACHE('seed') SELECT n) FROM VALUES (1), (2), (3) AS src(id) SELECT (FROM seed SELECT n) AS answer"
	source := &scalarProjectionSource{}
	for i, value := range []int64{40, 41} {
		source.value = value
		result, err := hatSql.ExecuteSQLQuery(query, source)
		if err != nil || source.calls != i+1 || len(result.Rows) != 3 {
			t.Fatalf("calls=%d result=%v err=%v", source.calls, result, err)
		}
		for _, row := range result.Rows {
			if row["answer"] != value {
				t.Fatalf("answer = %#v, want %d", row, value)
			}
		}
	}
}

func TestSQLCorrelatedExistsNotExistsAndScalarSubqueries(t *testing.T) {
	exists, err := hatSql.ExecuteSQLQuery(`FROM VALUES (1), (2), (3) AS outer_rows(id) WHERE EXISTS (FROM VALUES (1), (3) AS inner_rows(id) WHERE inner_rows.id = outer_rows.id SELECT inner_rows.id) SELECT outer_rows.id ORDER BY outer_rows.id`, nil)
	if err != nil {
		t.Fatalf("EXISTS query error = %v", err)
	}
	if len(exists.Rows) != 2 || exists.Rows[0]["id"] != int64(1) || exists.Rows[1]["id"] != int64(3) {
		t.Fatalf("EXISTS rows = %#v, want 1 and 3", exists.Rows)
	}

	notExists, err := hatSql.ExecuteSQLQuery(`FROM VALUES (1), (2), (3) AS outer_rows(id) WHERE NOT EXISTS (FROM VALUES (1), (3) AS inner_rows(id) WHERE inner_rows.id = outer_rows.id SELECT inner_rows.id) SELECT outer_rows.id`, nil)
	if err != nil {
		t.Fatalf("NOT EXISTS query error = %v", err)
	}
	if len(notExists.Rows) != 1 || notExists.Rows[0]["id"] != int64(2) {
		t.Fatalf("NOT EXISTS rows = %#v, want 2", notExists.Rows)
	}

	scalar, err := hatSql.ExecuteSQLQuery(`FROM VALUES (1), (2), (3) AS outer_rows(id) WHERE outer_rows.id = (FROM VALUES (2) AS inner_rows(id) SELECT inner_rows.id) SELECT outer_rows.id`, nil)
	if err != nil {
		t.Fatalf("scalar subquery error = %v", err)
	}
	if len(scalar.Rows) != 1 || scalar.Rows[0]["id"] != int64(2) {
		t.Fatalf("scalar rows = %#v, want 2", scalar.Rows)
	}
}

func TestSQLCorrelatedScalarValuesPreserveMatchMissRepeatedAndNullKeys(t *testing.T) {
	query := `FROM VALUES (1), (2), (1), (3) AS outer_rows(id)
		SELECT (FROM VALUES (1, 'one'), (3, 'three') AS inner_rows(id, label)
			WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label`
	result, err := hatSql.ExecuteSQLQuery(query, nil)
	if err != nil {
		t.Fatalf("correlated scalar query error = %v", err)
	}
	want := []hatSql.SQLRow{
		{"label": "one"},
		{"label": nil},
		{"label": "one"},
		{"label": "three"},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("correlated scalar rows = %#v, want %#v", result.Rows, want)
	}

	nullQuery := `FROM VALUES (NULL), (1) AS outer_rows(id)
		SELECT (FROM VALUES (NULL, 'null'), (1, 'one') AS inner_rows(id, label)
			WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label`
	nullResult, err := hatSql.ExecuteSQLQuery(nullQuery, nil)
	if err != nil {
		t.Fatalf("NULL-key correlated scalar query error = %v", err)
	}
	nullWant := []hatSql.SQLRow{{"label": nil}, {"label": "one"}}
	if !reflect.DeepEqual(nullResult.Rows, nullWant) {
		t.Fatalf("NULL-key correlated scalar rows = %#v, want %#v", nullResult.Rows, nullWant)
	}
}

func TestSQLCorrelatedScalarValuesIgnoresUnrequestedDuplicateKey(t *testing.T) {
	query := `FROM VALUES (2) AS outer_rows(id)
		SELECT (FROM VALUES (1, 'first'), (1, 'second'), (2, 'two') AS inner_rows(id, label)
			WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label`
	result, err := hatSql.ExecuteSQLQuery(query, nil)
	if err != nil {
		t.Fatalf("correlated scalar query with unrequested duplicate key error = %v", err)
	}
	want := []hatSql.SQLRow{{"label": "two"}}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("correlated scalar rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLCorrelatedScalarValuesPreservesDuplicateMatchError(t *testing.T) {
	query := `FROM VALUES (1) AS outer_rows(id)
		SELECT (FROM VALUES (1, 'first'), (1, 'second'), (2, 'unused') AS inner_rows(id, label)
			WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label`
	_, err := hatSql.ExecuteSQLQuery(query, nil)
	const want = "scalar subquery must return at most one row and exactly one column"
	if err == nil || err.Error() != want {
		t.Fatalf("duplicate-match error = %v, want exactly %q", err, want)
	}
}

func TestSQLCorrelatedScalarValuesPreservesFallbackShapes(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  []hatSql.SQLRow
	}{
		{
			name: "additional predicate",
			query: `FROM VALUES (1) AS outer_rows(id)
				SELECT (FROM VALUES (1, true, 'yes'), (1, false, 'no') AS inner_rows(id, enabled, label)
					WHERE inner_rows.id = outer_rows.id AND inner_rows.enabled = true SELECT inner_rows.label) AS label`,
			want: []hatSql.SQLRow{{"label": "yes"}},
		},
		{
			name: "non-int64 key",
			query: `FROM VALUES ('a') AS outer_rows(id)
				SELECT (FROM VALUES ('a', 'one') AS inner_rows(id, label)
					WHERE inner_rows.id = outer_rows.id SELECT inner_rows.label) AS label`,
			want: []hatSql.SQLRow{{"label": "one"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := hatSql.ExecuteSQLQuery(test.query, nil)
			if err != nil {
				t.Fatalf("correlated scalar query error = %v", err)
			}
			if !reflect.DeepEqual(result.Rows, test.want) {
				t.Fatalf("correlated scalar rows = %#v, want %#v", result.Rows, test.want)
			}
		})
	}
}
