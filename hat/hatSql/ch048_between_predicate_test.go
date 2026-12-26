package hatSql

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"
)

var ch048BetweenBenchmarkSink int

func TestCH048DictionaryBetweenPredicateRecognizer(t *testing.T) {
	query, err := parseSQLQueryParameters(`FROM CACHE('events') AS src WHERE src.name BETWEEN 'name-16' AND 'name-47' SELECT src.name`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() error = %v", err)
	}
	dictionary := newCH048BetweenDictionaryBatch(false).Dictionaries["name"]
	batch := ColumnarBatch{Dictionaries: map[string]DictionaryColumn{"name": dictionary}, Rows: len(dictionary.Codes)}
	gotDictionary, gotCodes, ok := sqlColumnarDictionaryBetweenPredicate(query.where, query.from.alias, batch)
	if !ok {
		t.Fatal("sqlColumnarDictionaryBetweenPredicate() unexpectedly rejected binary BETWEEN")
	}
	if len(gotDictionary.Values) != len(dictionary.Values) {
		t.Fatalf("dictionary values = %d, want %d", len(gotDictionary.Values), len(dictionary.Values))
	}
	for code := uint32(0); code < uint32(len(dictionary.Values)); code++ {
		want := code >= 16 && code <= 47
		if got := gotCodes.matches(code); got != want {
			t.Fatalf("dictionary code %d = %t, want %t", code, got, want)
		}
	}

	applySQLQueryCollation(query, SQLCollationUnicodeCI)
	if _, _, ok := sqlColumnarDictionaryBetweenPredicate(query.where, query.from.alias, batch); ok {
		t.Fatal("UnicodeCI dictionary BETWEEN unexpectedly took the binary fast path")
	}
	for _, source := range []string{
		`FROM CACHE('events') AS src WHERE src.name BETWEEN src.lower AND 'name-47' SELECT src.name`,
		`FROM CACHE('events') AS src WHERE src.name NOT BETWEEN 'name-16' AND 'name-47' SELECT src.name`,
	} {
		query, err := parseSQLQueryParameters(source, nil)
		if err != nil {
			t.Fatalf("parseSQLQueryParameters(%q) error = %v", source, err)
		}
		if _, _, ok := sqlColumnarDictionaryBetweenPredicate(query.where, query.from.alias, batch); ok {
			t.Fatalf("unsafe dictionary BETWEEN shape %q unexpectedly encoded", source)
		}
	}
}
func TestCH048NumericBetweenPredicateRecognizer(t *testing.T) {
	query, err := parseSQLQueryParameters(`FROM CACHE('events') AS src WHERE src.value BETWEEN 1024 AND 3071 SELECT src.value`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() error = %v", err)
	}
	filters, ok := sqlColumnarNumericBetweenPredicate(query.where, query.from.alias)
	if !ok || len(filters) != 2 {
		t.Fatalf("sqlColumnarNumericBetweenPredicate() = %#v, %t; want two filters", filters, ok)
	}
	if filters[0].field != "value" || filters[0].operator != ">=" || filters[0].value != 1024 || filters[1].field != "value" || filters[1].operator != "<=" || filters[1].value != 3071 {
		t.Fatalf("numeric BETWEEN filters = %#v", filters)
	}
	for _, source := range []string{
		`FROM CACHE('events') AS src WHERE src.value NOT BETWEEN 1024 AND 3071 SELECT src.value`,
		`FROM CACHE('events') AS src WHERE src.value BETWEEN src.lower AND 3071 SELECT src.value`,
	} {
		query, err := parseSQLQueryParameters(source, nil)
		if err != nil {
			t.Fatalf("parseSQLQueryParameters(%q) error = %v", source, err)
		}
		if _, ok := sqlColumnarNumericBetweenPredicate(query.where, query.from.alias); ok {
			t.Fatalf("unsafe numeric BETWEEN shape %q unexpectedly encoded", source)
		}
	}
}

func TestCH048BetweenMatchersPreservePackedResults(t *testing.T) {
	for _, test := range []struct {
		name  string
		query string
		batch ColumnarBatch
		want  int
	}{
		{
			name:  "dictionary",
			query: `FROM CACHE('events') AS src WHERE src.name BETWEEN 'name-16' AND 'name-47' SELECT src.name`,
			batch: newCH048BetweenDictionaryBatch(true),
			want:  2048,
		},
		{
			name:  "numeric",
			query: `FROM CACHE('events') AS src WHERE src.value BETWEEN 1024 AND 3071 SELECT src.value`,
			batch: newCH048BetweenNumericBatch(true),
			want:  2048,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			query, err := parseSQLQueryParameters(test.query, nil)
			if err != nil {
				t.Fatalf("parseSQLQueryParameters() error = %v", err)
			}
			matcher := sqlColumnarQueryRowsMatcher(query, test.batch, nil)
			matched := 0
			for row := 0; row < test.batch.Rows; row++ {
				ok, err := matcher(row)
				if err != nil {
					t.Fatalf("matcher(%d) error = %v", row, err)
				}
				if ok {
					matched++
				}
			}
			if matched != test.want {
				t.Fatalf("matched = %d, want %d", matched, test.want)
			}
		})
	}
}

func TestCH048BetweenFallbackSemantics(t *testing.T) {
	dictionaryBatch := newCH048BetweenDictionaryBatch(true)
	query, err := parseSQLQueryParameters(`FROM CACHE('events') AS src WHERE src.name NOT BETWEEN 'name-16' AND 'name-47' SELECT src.name`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() error = %v", err)
	}
	matcher := sqlColumnarQueryRowsMatcher(query, dictionaryBatch, nil)
	matched := 0
	for row := 0; row < dictionaryBatch.Rows; row++ {
		ok, err := matcher(row)
		if err != nil {
			t.Fatalf("dictionary matcher(%d) error = %v", row, err)
		}
		if ok {
			matched++
		}
	}
	if matched != 2048 {
		t.Fatalf("NOT BETWEEN matched = %d, want %d", matched, 2048)
	}

	numericBatch := ColumnarBatch{Columns: map[string][]interface{}{"value": {nil, int64(1), int64(2), int64(3), int64(4)}}, Rows: 5}
	numericBatch.PackNumericColumns()
	query, err = parseSQLQueryParameters(`FROM CACHE('events') AS src WHERE src.value BETWEEN 1 AND 3 SELECT src.value`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() numeric error = %v", err)
	}
	matcher = sqlColumnarQueryRowsMatcher(query, numericBatch, nil)
	matched = 0
	for row := 0; row < numericBatch.Rows; row++ {
		ok, err := matcher(row)
		if err != nil {
			t.Fatalf("numeric matcher(%d) error = %v", row, err)
		}
		if ok {
			matched++
		}
	}
	if matched != 3 {
		t.Fatalf("nullable BETWEEN matched = %d, want %d", matched, 3)
	}
}

func TestCH048BetweenQueryExecutionPreservesResults(t *testing.T) {
	dictionary := DictionaryColumn{Values: []string{"a", "m", "z"}, Codes: []uint32{0, 1, 2, 1, 0}}
	dictionaryBatch := ColumnarBatch{Dictionaries: map[string]DictionaryColumn{"name": dictionary}, Rows: len(dictionary.Codes)}
	dictionaryBatch.PackDictionaryCodes()
	result, err := ExecuteSQLQueryParameters(context.Background(), `FROM CACHE('events') AS src WHERE src.name BETWEEN 'm' AND 'z' SELECT src.name`, packedDictionaryQueryResolver{batch: dictionaryBatch}, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("dictionary ExecuteSQLQueryParameters() error = %v", err)
	}
	if want := []SQLRow{{"name": "m"}, {"name": "z"}, {"name": "m"}}; !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("dictionary rows = %#v, want %#v", result.Rows, want)
	}

	numericBatch := ColumnarBatch{Columns: map[string][]interface{}{"value": {int64(0), int64(1), int64(2), int64(3), int64(4)}}, Rows: 5}
	numericBatch.PackNumericColumns()
	result, err = ExecuteSQLQueryParameters(context.Background(), `FROM CACHE('events') AS src WHERE src.value BETWEEN 1 AND 3 SELECT src.value`, packedDictionaryQueryResolver{batch: numericBatch}, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("numeric ExecuteSQLQueryParameters() error = %v", err)
	}
	if want := []SQLRow{{"value": int64(1)}, {"value": int64(2)}, {"value": int64(3)}}; !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("numeric rows = %#v, want %#v", result.Rows, want)
	}
}

const ch048DynamicBetweenQuery = `FROM CACHE('events') AS src WHERE src.value BETWEEN src.lower AND src.upper SELECT src.id`

type ch048DynamicBetweenRowResolver struct {
	rows []Row
}

func (resolver ch048DynamicBetweenRowResolver) ResolveSQLSource(string, string) ([]Row, error) {
	return resolver.rows, nil
}

type ch048DynamicBetweenHybridResolver struct {
	ch048DynamicBetweenRowResolver
	batch ColumnarBatch
}

func (resolver ch048DynamicBetweenHybridResolver) ResolveSQLColumnarSource(string, string, []string) (ColumnarBatch, bool, error) {
	return resolver.batch, true, nil
}

func ch048RunDynamicBetweenQuery(query *sqlQuery, resolver SQLSourceResolver) (SQLQueryResult, error) {
	control, cancel, err := newSQLExecutionControl(context.Background(), SQLQueryOptions{})
	if err != nil {
		return SQLQueryResult{}, err
	}
	defer cancel()
	return executeSQLQueryWithMetricsOuter(query, resolver, nil, nil, control, nil)
}

func newCH048DynamicBetweenFixture(rows int) (ColumnarBatch, []Row) {
	ids := make([]interface{}, rows)
	values := make([]interface{}, rows)
	lowers := make([]interface{}, rows)
	uppers := make([]interface{}, rows)
	resolved := make([]Row, rows)
	for row := 0; row < rows; row++ {
		id := int64(row)
		value := float64(row)
		lower := float64(row)
		upper := float64(row)
		if row%16 != 0 {
			lower = float64(row + 1)
			upper = float64(row + 1)
		}
		switch row {
		case 3:
			value = math.NaN()
			lower, upper = 3, 3
		case 4:
			lower = math.NaN()
		case 6:
			upper = math.NaN()
		case 8:
			value, upper = math.Inf(1), math.Inf(1)
		case 9:
			value, lower = math.Inf(-1), math.Inf(-1)
		case 10:
			value = math.Copysign(0, -1)
			lower, upper = 0, 0
		case 12:
			lower, upper = 13, 11
		case 17:
			values[row] = nil
		case 18:
			lowers[row] = nil
		case 19:
			uppers[row] = nil
		}
		if values[row] == nil && row != 17 {
			values[row] = value
		}
		if lowers[row] == nil && row != 18 {
			lowers[row] = lower
		}
		if uppers[row] == nil && row != 19 {
			uppers[row] = upper
		}
		ids[row] = id
		resolved[row] = Row{"id": id, "value": values[row], "lower": lowers[row], "upper": uppers[row]}
	}
	batch := ColumnarBatch{
		Columns: map[string][]interface{}{
			"id": ids, "value": values, "lower": lowers, "upper": uppers,
		},
		Rows: rows,
	}
	batch.PackNumericColumns()
	return batch, resolved
}

func TestCH048DynamicBetweenFullQueryParity(t *testing.T) {
	batch, rows := newCH048DynamicBetweenFixture(4096)
	query, err := parseSQLQueryParameters(ch048DynamicBetweenQuery+` LIMIT 2 OFFSET 3`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() error = %v", err)
	}
	if len(batch.NumericColumns) != 4 {
		t.Fatalf("packed numeric fields = %d, want 4", len(batch.NumericColumns))
	}
	matcher := sqlColumnarQueryRowsMatcher(query, batch, nil)
	matchedIDs := make([]interface{}, 0, 300)
	for row := 0; row < batch.Rows; row++ {
		got, err := matcher(row)
		if err != nil {
			t.Fatalf("columnar matcher(%d) error = %v", row, err)
		}
		rowValue := newSQLColumnarSourceExecRow(query.from.alias, &batch, row)
		wantValue, evalErr := evalSQLStreamExpr(query.where, rowValue, nil)
		if evalErr != nil {
			t.Fatalf("general evaluator(%d) error = %v", row, evalErr)
		}
		want := sqlTruthy(wantValue)
		if got != want {
			t.Fatalf("matcher(%d) = %t, general evaluator = %t", row, got, want)
		}
		if got {
			matchedIDs = append(matchedIDs, rows[row]["id"])
		}
	}
	if got, _ := matcher(3); !got {
		t.Fatal("NaN value no longer follows the current BETWEEN comparator behavior")
	}
	if got, _ := matcher(12); got {
		t.Fatal("reversed row-specific bounds unexpectedly matched")
	}
	if got, _ := matcher(17); got {
		t.Fatal("NULL value unexpectedly matched BETWEEN")
	}
	if got, _ := matcher(18); got {
		t.Fatal("NULL lower bound unexpectedly matched BETWEEN")
	}
	if got, _ := matcher(19); got {
		t.Fatal("NULL upper bound unexpectedly matched BETWEEN")
	}

	if len(matchedIDs) < 5 {
		t.Fatalf("fixture produced only %d matching rows", len(matchedIDs))
	}
	wantRows := []SQLRow{{"id": matchedIDs[3]}, {"id": matchedIDs[4]}}
	rowQuery, err := parseSQLQueryParameters(ch048DynamicBetweenQuery+` LIMIT 2 OFFSET 3`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters(row-only) error = %v", err)
	}
	rowResult, err := ch048RunDynamicBetweenQuery(rowQuery, ch048DynamicBetweenRowResolver{rows: rows})
	if err != nil {
		t.Fatalf("row-only query error = %v", err)
	}
	hybridQuery, err := parseSQLQueryParameters(ch048DynamicBetweenQuery+` LIMIT 2 OFFSET 3`, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters(hybrid) error = %v", err)
	}
	hybridResult, err := ch048RunDynamicBetweenQuery(hybridQuery, ch048DynamicBetweenHybridResolver{
		ch048DynamicBetweenRowResolver: ch048DynamicBetweenRowResolver{rows: rows},
		batch:                          batch,
	})
	if err != nil {
		t.Fatalf("hybrid query error = %v", err)
	}
	if !reflect.DeepEqual(rowResult.Columns, []string{"id"}) || !reflect.DeepEqual(rowResult.Rows, wantRows) {
		t.Fatalf("row-only result = columns %v rows %#v, want columns [id] rows %#v", rowResult.Columns, rowResult.Rows, wantRows)
	}
	if !reflect.DeepEqual(hybridResult.Columns, rowResult.Columns) || !reflect.DeepEqual(hybridResult.Rows, rowResult.Rows) {
		t.Fatalf("hybrid result differs from row-only result: columns %v rows %#v; want %v %#v", hybridResult.Columns, hybridResult.Rows, rowResult.Columns, rowResult.Rows)
	}
}

func TestCH048DynamicBetweenMixedNumericTypes(t *testing.T) {
	batch := ColumnarBatch{Columns: map[string][]interface{}{
		"id":    {int64(0), int64(1)},
		"value": {int64(9007199254740993), int64(3)},
		"lower": {float64(9007199254740992), float64(4)},
		"upper": {float64(9007199254740994), float64(5)},
	}, Rows: 2}
	batch.PackNumericColumns()
	query, err := parseSQLQueryParameters(ch048DynamicBetweenQuery, nil)
	if err != nil {
		t.Fatalf("parseSQLQueryParameters() error = %v", err)
	}
	matcher := sqlColumnarQueryRowsMatcher(query, batch, nil)
	for row, want := range []bool{true, false} {
		got, err := matcher(row)
		if err != nil {
			t.Fatalf("matcher(%d) error = %v", row, err)
		}
		if got != want {
			t.Fatalf("matcher(%d) = %t, want %t", row, got, want)
		}
	}
}

type ch048BetweenBenchmarkCase struct {
	name  string
	query string
	batch ColumnarBatch
	want  int
}

func ch048BetweenBenchmarkCases() []ch048BetweenBenchmarkCase {
	return []ch048BetweenBenchmarkCase{
		{
			name:  "dictionary_packed",
			query: `FROM CACHE('events') AS src WHERE src.name BETWEEN 'name-16' AND 'name-47' SELECT src.name`,
			batch: newCH048BetweenDictionaryBatch(true),
			want:  2048,
		},
		{
			name:  "numeric_packed",
			query: `FROM CACHE('events') AS src WHERE src.value BETWEEN 1024 AND 3071 SELECT src.value`,
			batch: newCH048BetweenNumericBatch(true),
			want:  2048,
		},
	}
}

func benchmarkCH048Between(b *testing.B, matcherFactory func(*sqlQuery, ColumnarBatch) func(int) (bool, error)) {
	for _, test := range ch048BetweenBenchmarkCases() {
		b.Run(test.name, func(b *testing.B) {
			query, err := parseSQLQueryParameters(test.query, nil)
			if err != nil {
				b.Fatal(err)
			}
			matcher := matcherFactory(query, test.batch)
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				matched := 0
				for row := 0; row < test.batch.Rows; row++ {
					ok, err := matcher(row)
					if err != nil {
						b.Fatal(err)
					}
					if ok {
						matched++
					}
				}
				if matched != test.want {
					b.Fatalf("matched = %d, want %d", matched, test.want)
				}
				ch048BetweenBenchmarkSink = matched
			}
			b.ReportMetric(float64(test.batch.Rows), "rows/op")
		})
	}
}

func BenchmarkCH048BetweenFallback(b *testing.B) {
	benchmarkCH048Between(b, func(query *sqlQuery, batch ColumnarBatch) func(int) (bool, error) {
		return func(rowIndex int) (bool, error) {
			value, err := evalSQLStreamExpr(query.where, newSQLColumnarSourceExecRow(query.from.alias, &batch, rowIndex), nil)
			if err != nil {
				return false, err
			}
			return sqlTruthy(value), nil
		}
	})
}

func BenchmarkCH048BetweenFastPath(b *testing.B) {
	benchmarkCH048Between(b, func(query *sqlQuery, batch ColumnarBatch) func(int) (bool, error) {
		return sqlColumnarQueryRowsMatcher(query, batch, nil)
	})
}

func newCH048BetweenDictionaryBatch(packed bool) ColumnarBatch {
	const rows = 4096
	const values = 64
	codes := make([]uint32, rows)
	dictionaryValues := make([]string, values)
	for index := range dictionaryValues {
		dictionaryValues[index] = fmt.Sprintf("name-%02d", index)
	}
	for index := range codes {
		codes[index] = uint32(index % values)
	}
	batch := ColumnarBatch{Dictionaries: map[string]DictionaryColumn{
		"name": {Values: dictionaryValues, Codes: codes},
	}, Rows: rows}
	if packed {
		batch.PackDictionaryCodes()
	}
	return batch
}

func newCH048BetweenNumericBatch(packed bool) ColumnarBatch {
	const rows = 4096
	values := make([]interface{}, rows)
	for index := range values {
		values[index] = int64(index)
	}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"value": values}, Rows: rows}
	if packed {
		batch.PackNumericColumns()
	}
	return batch
}

type ch048NumericNotBetweenRowsResolver struct {
	rows []Row
}

func (resolver ch048NumericNotBetweenRowsResolver) ResolveSQLSource(string, string) ([]Row, error) {
	return resolver.rows, nil
}

func TestCH048NumericNotBetweenPackedParity(t *testing.T) {
	tests := []struct {
		name          string
		query         string
		values        []interface{}
		lower         interface{}
		upper         interface{}
		wantMatchIDs  []int64
		wantResultIDs []int64
	}{
		{
			name:          "inclusive bounds and null",
			query:         `FROM CACHE('events') AS src WHERE src.value NOT BETWEEN 0 AND 2 SELECT src.id`,
			values:        []interface{}{nil, int64(-1), int64(0), int64(1), int64(2), int64(3)},
			lower:         int64(0),
			upper:         int64(2),
			wantMatchIDs:  []int64{1, 5},
			wantResultIDs: []int64{1, 5},
		},
		{
			name:          "float nan infinity and signed zero",
			query:         `FROM CACHE('events') AS src WHERE src.value NOT BETWEEN -0.0 AND 0.0 SELECT src.id`,
			values:        []interface{}{nil, math.Inf(-1), math.Copysign(0, -1), float64(0), math.NaN(), math.Inf(1), float64(1)},
			lower:         math.Copysign(0, -1),
			upper:         float64(0),
			wantMatchIDs:  []int64{1, 5, 6},
			wantResultIDs: []int64{1, 5, 6},
		},
		{
			name:          "reversed bounds preserves order limit and offset",
			query:         `FROM CACHE('events') AS src WHERE src.value NOT BETWEEN 3 AND 1 SELECT src.id LIMIT 2 OFFSET 1`,
			values:        []interface{}{int64(0), int64(1), int64(2), int64(3), int64(4)},
			lower:         int64(3),
			upper:         int64(1),
			wantMatchIDs:  []int64{0, 1, 2, 3, 4},
			wantResultIDs: []int64{1, 2},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ids := make([]interface{}, len(test.values))
			for row := range ids {
				ids[row] = int64(row)
			}
			batch := ColumnarBatch{Columns: map[string][]interface{}{"value": test.values, "id": ids}, Rows: len(test.values)}
			batch.PackNumericColumns()
			query, err := parseSQLQueryParameters(test.query, nil)
			if err != nil {
				t.Fatalf("parseSQLQueryParameters() error = %v", err)
			}
			matcher := sqlColumnarQueryRowsMatcher(query, batch, nil)
			column := batch.NumericColumns["value"]
			lower, lowerOK := sqlNumber(test.lower)
			upper, upperOK := sqlNumber(test.upper)
			if !lowerOK || !upperOK {
				t.Fatalf("numeric test bounds rejected: lower=%v upper=%v", test.lower, test.upper)
			}
			belowKernel, ok := newSQLColumnarNumericPredicateKernel(column, "<", lower)
			if !ok {
				t.Fatal("below-range packed comparison kernel rejected the fixture")
			}
			aboveKernel, ok := newSQLColumnarNumericPredicateKernel(column, ">", upper)
			if !ok {
				t.Fatal("above-range packed comparison kernel rejected the fixture")
			}
			var matchedIDs []int64
			for row := 0; row < batch.Rows; row++ {
				got, err := matcher(row)
				if err != nil {
					t.Fatalf("general matcher(%d) error = %v", row, err)
				}
				candidate := belowKernel.matches(row) || aboveKernel.matches(row)
				if got != candidate {
					t.Fatalf("row %d general matcher = %t, packed NOT BETWEEN = %t", row, got, candidate)
				}
				if got {
					matchedIDs = append(matchedIDs, int64(row))
				}
			}
			if !reflect.DeepEqual(matchedIDs, test.wantMatchIDs) {
				t.Fatalf("matched row IDs = %v, want %v", matchedIDs, test.wantMatchIDs)
			}
			rows := make([]Row, len(test.values))
			for row, value := range test.values {
				rows[row] = Row{"value": value, "id": int64(row)}
			}
			result, err := ExecuteSQLQueryParameters(context.Background(), test.query, ch048NumericNotBetweenRowsResolver{rows: rows}, nil, SQLQueryOptions{MaxRows: len(test.values) + 1})
			if err != nil {
				t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
			}
			resultIDs := make([]int64, len(result.Rows))
			for row, resultRow := range result.Rows {
				resultIDs[row] = resultRow["id"].(int64)
			}
			if !reflect.DeepEqual(resultIDs, test.wantResultIDs) {
				t.Fatalf("result row IDs = %v, want %v", resultIDs, test.wantResultIDs)
			}
		})
	}
}
