package hatSql_test

import (
	"reflect"
	"testing"

	"hatrie_cache/hat/hatSql"
)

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
