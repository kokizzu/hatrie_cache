package hatSql

import (
	"context"
	"reflect"
	"testing"
)

// fts216DictionaryRegexpMemo is a test-only candidate for the live binary
// REGEXP filter. It accepts only a validated dictionary-backed column and
// returns one compiled match result per row code.
func fts216DictionaryRegexpMemo(expr sqlExpr, alias string, batch ColumnarBatch) ([]interface{}, int, bool) {
	field, expression, inverted, ok := sqlColumnarRegexpPredicate(expr, alias, batch)
	if !ok {
		return nil, 0, false
	}
	dictionary, ok := batch.Dictionaries[field]
	if !ok || dictionary.ValueCount() == 0 {
		return nil, 0, false
	}

	matches := make([]bool, dictionary.ValueCount())
	for code := range matches {
		value, valid := dictionary.ValueAt(uint32(code))
		if !valid {
			return nil, 0, false
		}
		matches[code] = expression.MatchString(value) != inverted
	}

	values := make([]interface{}, batch.Rows)
	for row := range values {
		code, valid := dictionary.CodeAt(row)
		if !valid || int(code) >= len(matches) {
			return nil, 0, false
		}
		values[row] = matches[code]
	}
	return values, len(matches), true
}

func fts216ExecRows(batch *ColumnarBatch) []sqlExecRow {
	rows := make([]sqlExecRow, batch.Rows)
	for index := range rows {
		rows[index] = newSQLColumnarSourceExecRow("src", batch, index)
	}
	return rows
}

func fts216QueryRows(t *testing.T, queryText string, resolver SQLSourceResolver) ([]SQLRow, error) {
	t.Helper()
	var rows []SQLRow
	err := ExecuteSQLQueryRows(context.Background(), queryText, resolver, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
		rows = append(rows, row)
		return nil
	})
	return rows, err
}

func fts216RowsFromBatch(batch ColumnarBatch) []SQLRow {
	rows := make([]SQLRow, batch.Rows)
	for index := range rows {
		value, _ := batch.Value("message", index)
		rows[index] = SQLRow{"message": value}
	}
	return rows
}

func fts216AssertPublicParity(t *testing.T, queryText string, batch ColumnarBatch) ([]SQLRow, error) {
	t.Helper()
	columnarResolver := &sqlColumnarQueryRowsResolver{batch: batch}
	columnarRows, columnarErr := fts216QueryRows(t, queryText, columnarResolver)
	rowResolver := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) {
		return fts216RowsFromBatch(batch), nil
	})
	rowRows, rowErr := fts216QueryRows(t, queryText, rowResolver)
	if columnarResolver.columnarCalls != 1 {
		t.Fatalf("columnar resolver calls = %d, want one", columnarResolver.columnarCalls)
	}
	if (columnarErr == nil) != (rowErr == nil) {
		t.Fatalf("columnar error = %v, row error = %v", columnarErr, rowErr)
	}
	if columnarErr != nil {
		if columnarErr.Error() != rowErr.Error() {
			t.Fatalf("columnar error = %q, row error = %q", columnarErr, rowErr)
		}
		return columnarRows, columnarErr
	}
	if !reflect.DeepEqual(columnarRows, rowRows) {
		t.Fatalf("columnar rows = %#v, row rows = %#v", columnarRows, rowRows)
	}
	return columnarRows, nil
}

func TestFTS216DictionaryRegexMemoParity(t *testing.T) {
	values := []interface{}{"alpha-42", "猫-17", "no-match", "alpha-42", "b-0", "猫-17", "no-match", "alpha-42"}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"message": values}, Rows: len(values)}
	batch.EncodeRepeatedStrings()
	dictionary, ok := batch.Dictionaries["message"]
	if !ok || dictionary.ValueCount() != 4 {
		t.Fatalf("dictionary value count = %d, encoded=%t; want four terms", dictionary.ValueCount(), ok)
	}

	queries := []struct {
		name string
		text string
	}{
		{
			name: "regexp",
			text: `FROM CACHE('logs') AS src WHERE src.message REGEXP '^([a-z]+|猫)-([0-9]+)$' SELECT src.message`,
		},
		{
			name: "not-regexp",
			text: `FROM CACHE('logs') AS src WHERE src.message NOT REGEXP '^([a-z]+|猫)-([0-9]+)$' SELECT src.message`,
		},
	}
	for _, test := range queries {
		t.Run(test.name, func(t *testing.T) {
			query, err := parseSQLQuery(test.text)
			if err != nil {
				t.Fatalf("parseSQLQuery() error = %v", err)
			}
			baseline, err := evalSQLExprBatch(query.where, fts216ExecRows(&batch), nil)
			if err != nil {
				t.Fatalf("evalSQLExprBatch() error = %v", err)
			}
			candidate, evaluations, accepted := fts216DictionaryRegexpMemo(query.where, query.from.alias, batch)
			if !accepted || evaluations != dictionary.ValueCount() {
				t.Fatalf("candidate accepted=%t evaluations=%d, want %d", accepted, evaluations, dictionary.ValueCount())
			}
			if !reflect.DeepEqual(baseline, candidate) {
				t.Fatalf("candidate values = %#v, baseline = %#v", candidate, baseline)
			}
			if _, err := fts216AssertPublicParity(t, test.text, batch); err != nil {
				t.Fatalf("public query error = %v", err)
			}
		})
	}
}

func TestFTS216DictionaryRegexMemoFallsBackWithoutValidatedDictionary(t *testing.T) {
	queryText := `FROM CACHE('logs') AS src WHERE src.message REGEXP '^alpha-[0-9]+$' SELECT src.message`
	query, err := parseSQLQuery(queryText)
	if err != nil {
		t.Fatalf("parseSQLQuery() error = %v", err)
	}

	t.Run("null-column", func(t *testing.T) {
		batch := ColumnarBatch{Columns: map[string][]interface{}{"message": {"alpha-42", nil, "other", "alpha-42"}}, Rows: 4}
		batch.EncodeRepeatedStrings()
		if _, ok := batch.Dictionaries["message"]; ok {
			t.Fatal("NULL-containing column was dictionary encoded")
		}
		if _, _, ok := fts216DictionaryRegexpMemo(query.where, query.from.alias, batch); ok {
			t.Fatal("candidate accepted a column without a dictionary")
		}
		if _, err := fts216AssertPublicParity(t, queryText, batch); err != nil {
			t.Fatalf("public query error = %v", err)
		}
	})

	t.Run("invalid-code", func(t *testing.T) {
		batch := ColumnarBatch{Dictionaries: map[string]DictionaryColumn{
			"message": {Values: []string{"alpha-42"}, Codes: []uint32{9, 0}},
		}, Rows: 2}
		if _, _, ok := fts216DictionaryRegexpMemo(query.where, query.from.alias, batch); ok {
			t.Fatal("candidate accepted an invalid dictionary code")
		}
		if _, err := fts216AssertPublicParity(t, queryText, batch); err != nil {
			t.Fatalf("public query error = %v", err)
		}
	})

	t.Run("invalid-pattern", func(t *testing.T) {
		batch := ColumnarBatch{Columns: map[string][]interface{}{"message": {"alpha-42", "alpha-42", "other", "alpha-42"}}, Rows: 4}
		batch.EncodeRepeatedStrings()
		invalidQuery := `FROM CACHE('logs') AS src WHERE src.message REGEXP '[' SELECT src.message`
		parsed, err := parseSQLQuery(invalidQuery)
		if err != nil {
			t.Fatalf("parseSQLQuery() error = %v", err)
		}
		if _, _, ok := fts216DictionaryRegexpMemo(parsed.where, parsed.from.alias, batch); ok {
			t.Fatal("candidate accepted an invalid regular expression")
		}
		if _, err := fts216AssertPublicParity(t, invalidQuery, batch); err == nil {
			t.Fatal("invalid regular expression query succeeded")
		}
	})
}
