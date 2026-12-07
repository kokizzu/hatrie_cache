package hatSql

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

type ch048CrossFieldNumericORColumnarResolver struct {
	batch ColumnarBatch
}

func (resolver ch048CrossFieldNumericORColumnarResolver) ResolveSQLSource(string, string) ([]Row, error) {
	return nil, errors.New("row source must not be resolved for the columnar numeric OR fixture")
}

func (resolver ch048CrossFieldNumericORColumnarResolver) ResolveSQLColumnarSource(string, string, []string) (ColumnarBatch, bool, error) {
	return resolver.batch, true, nil
}

func ch048CrossFieldNumericORCandidateMatcher(expr sqlExpr, alias string, batch ColumnarBatch) (func(int) (bool, error), bool) {
	predicates := make([]sqlColumnarNumericFilter, 0, 4)
	seenFields := make(map[string]struct{}, 4)
	var collect func(sqlExpr) bool
	collect = func(current sqlExpr) bool {
		if current.kind == "binary" && current.op == "OR" && current.left != nil && current.right != nil {
			return collect(*current.left) && collect(*current.right)
		}
		field, operator, value, ok := sqlColumnarNumericPredicate(current, alias)
		if !ok {
			return false
		}
		key := strings.ToLower(field)
		if _, repeated := seenFields[key]; repeated {
			return false
		}
		seenFields[key] = struct{}{}
		predicates = append(predicates, sqlColumnarNumericFilter{field: field, operator: operator, value: value})
		return true
	}
	if !collect(expr) || len(predicates) < 2 {
		return nil, false
	}
	kernels, ok := sqlColumnarNumericPredicateKernels(batch, predicates)
	if !ok {
		return nil, false
	}
	return func(row int) (bool, error) {
		for _, kernel := range kernels {
			if ch048CrossFieldNumericORKernelMatchesSQL(kernel, row) {
				return true, nil
			}
		}
		return false, nil
	}, true
}

func ch048CrossFieldNumericORKernelMatchesSQL(kernel sqlColumnarNumericPredicateKernel, row int) bool {
	if row < 0 || row >= kernel.rows || kernel.validity != nil && kernel.validity[row>>3]&(1<<uint(row&7)) == 0 {
		return false
	}
	bitsValue := binary.LittleEndian.Uint64(kernel.data[row<<3:])
	number := math.Float64frombits(bitsValue)
	if kernel.kind == ColumnarNumericInt64 {
		number = float64(int64(bitsValue))
	}
	if math.IsNaN(number) || math.IsNaN(kernel.value) {
		return sqlBinaryValue(kernel.operator, number, kernel.value) == true
	}
	return sqlColumnarNumericMatches(number, kernel.operator, kernel.value)
}

func TestCH048CrossFieldNumericORCandidateParity(t *testing.T) {
	batch := newCH048CrossFieldNumericORBatch()
	for _, fieldCount := range []int{2, 4, 8} {
		t.Run(fmt.Sprintf("%d_fields", fieldCount), func(t *testing.T) {
			queryText := ch048CrossFieldNumericORQuery(fieldCount)
			query, err := parseSQLQueryParameters(queryText, nil)
			if err != nil {
				t.Fatalf("parseSQLQueryParameters() error = %v", err)
			}
			candidate, ok := ch048CrossFieldNumericORCandidateMatcher(query.where, query.from.alias, batch)
			if !ok {
				t.Fatal("candidate rejected a packed distinct-field OR tree")
			}
			baseline := sqlColumnarQueryRowsMatcher(query, batch, nil)
			matchedIDs := make([]int64, 0, batch.Rows)
			for row := 0; row < batch.Rows; row++ {
				want, err := baseline(row)
				if err != nil {
					t.Fatalf("baseline matcher(%d) error = %v", row, err)
				}
				got, err := candidate(row)
				if err != nil {
					t.Fatalf("candidate matcher(%d) error = %v", row, err)
				}
				if got != want {
					t.Fatalf("row %d candidate match = %t, baseline = %t", row, got, want)
				}
				if got {
					value, valid := batch.Value("id", row)
					if !valid {
						t.Fatalf("id at row %d is invalid", row)
					}
					matchedIDs = append(matchedIDs, value.(int64))
				}
			}

			start := min(query.offset, len(matchedIDs))
			end := len(matchedIDs)
			if query.limit >= 0 {
				end = min(end, start+query.limit)
			}
			wantRows := make([]SQLRow, 0, end-start)
			for _, id := range matchedIDs[start:end] {
				wantRows = append(wantRows, SQLRow{"id": id})
			}

			columnarResult, err := ExecuteSQLQueryParameters(context.Background(), queryText, ch048CrossFieldNumericORColumnarResolver{batch: batch}, nil, SQLQueryOptions{})
			if err != nil {
				t.Fatalf("columnar ExecuteSQLQueryParameters() error = %v", err)
			}
			if !reflect.DeepEqual(columnarResult.Rows, wantRows) {
				t.Fatalf("columnar result rows = %#v, candidate rows = %#v", columnarResult.Rows, wantRows)
			}

			rowSource := ch048CrossFieldNumericORRows(batch)
			rowResult, err := ExecuteSQLQueryParameters(context.Background(), queryText, SourceResolverFunc(func(string, string) ([]Row, error) {
				return rowSource, nil
			}), nil, SQLQueryOptions{})
			if err != nil {
				t.Fatalf("row ExecuteSQLQueryParameters() error = %v", err)
			}
			if !reflect.DeepEqual(columnarResult, rowResult) {
				t.Fatalf("columnar result = %#v, row result = %#v", columnarResult, rowResult)
			}
		})
	}

	t.Run("NaN_thresholds", func(t *testing.T) {
		for _, operator := range []string{"=", "!=", "<>", "<", "<=", ">", ">="} {
			t.Run(operator, func(t *testing.T) {
				queryText := fmt.Sprintf("FROM CACHE('events') AS src WHERE src.n0 %s $1 OR src.n1 = 999999 SELECT src.id", operator)
				query, err := parseSQLQueryParameters(queryText, []interface{}{math.NaN()})
				if err != nil {
					t.Fatalf("parseSQLQueryParameters() error = %v", err)
				}
				candidate, ok := ch048CrossFieldNumericORCandidateMatcher(query.where, query.from.alias, batch)
				if !ok {
					t.Fatal("candidate rejected a packed distinct-field OR tree with a NaN threshold")
				}
				baseline := sqlColumnarQueryRowsMatcher(query, batch, nil)
				for row := 0; row < batch.Rows; row++ {
					want, err := baseline(row)
					if err != nil {
						t.Fatalf("baseline matcher(%d) error = %v", row, err)
					}
					got, err := candidate(row)
					if err != nil {
						t.Fatalf("candidate matcher(%d) error = %v", row, err)
					}
					if got != want {
						t.Fatalf("row %d candidate match = %t, baseline = %t", row, got, want)
					}
				}
			})
		}
	})
}

func TestCH048CrossFieldNumericORCandidateRejectsUnsupportedShapes(t *testing.T) {
	for _, source := range []string{
		`FROM CACHE('events') AS src WHERE src.n0 = 1 OR src.n0 = 2 SELECT src.id`,
		`FROM CACHE('events') AS src WHERE src.n0 = 1 OR (src.n1 = 2 AND src.n2 = 3) SELECT src.id`,
		`FROM CACHE('events') AS src WHERE src.n0 = src.n2 OR src.n1 = 2 SELECT src.id`,
		`FROM CACHE('events') AS src WHERE other.n0 = 1 OR src.n1 = 2 SELECT src.id`,
	} {
		query, err := parseSQLQueryParameters(source, nil)
		if err != nil {
			t.Fatalf("parseSQLQueryParameters(%q) error = %v", source, err)
		}
		if _, ok := ch048CrossFieldNumericORCandidateMatcher(query.where, query.from.alias, newCH048CrossFieldNumericORBatch()); ok {
			t.Errorf("candidate accepted unsupported predicate %q", source)
		}
	}

	query, err := parseSQLQueryParameters(`FROM CACHE('events') AS src WHERE src.n0 = 1 OR src.n1 = 2 SELECT src.id`, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch := newCH048CrossFieldNumericORBatch()
	delete(batch.NumericColumns, "n1")
	if _, ok := ch048CrossFieldNumericORCandidateMatcher(query.where, query.from.alias, batch); ok {
		t.Fatal("candidate accepted a missing packed predicate column")
	}
	batch = newCH048CrossFieldNumericORBatch()
	malformed := batch.NumericColumns["n0"]
	malformed.Data = malformed.Data[:len(malformed.Data)-1]
	batch.NumericColumns["n0"] = malformed
	if _, ok := ch048CrossFieldNumericORCandidateMatcher(query.where, query.from.alias, batch); ok {
		t.Fatal("candidate accepted a malformed packed predicate column")
	}
}

func ch048CrossFieldNumericORQuery(fieldCount int) string {
	operators := []string{"=", "!=", "<>", "<", "<=", ">", ">="}
	reversed := map[string]string{"=": "=", "!=": "!=", "<>": "<>", "<": ">", "<=": ">=", ">": "<", ">=": "<="}
	clauses := make([]string, fieldCount)
	for field := 0; field < fieldCount; field++ {
		operator := operators[field%len(operators)]
		threshold := field % 11
		if field%2 == 0 {
			clauses[field] = fmt.Sprintf("src.n%d %s %d", field, operator, threshold)
		} else {
			clauses[field] = fmt.Sprintf("%d %s src.n%d", threshold, reversed[operator], field)
		}
	}
	return fmt.Sprintf("FROM CACHE('events') AS src WHERE (%s) SELECT src.id LIMIT 13 OFFSET 2", strings.Join(clauses, " OR "))
}

func newCH048CrossFieldNumericORBatch() ColumnarBatch {
	const rows = 257
	columns := map[string][]interface{}{"id": make([]interface{}, rows)}
	for row := range columns["id"] {
		columns["id"][row] = int64(row)
	}
	for field := 0; field < 8; field++ {
		values := make([]interface{}, rows)
		for row := range values {
			if (row+field)%29 == 0 {
				values[row] = nil
			} else if field%2 == 0 {
				values[row] = int64((row*(field+3)+field*11)%43 - 21)
			} else {
				values[row] = float64((row*(field+5)+field*7)%47)/2 - 11.5
			}
		}
		if field == 1 {
			values[41] = math.NaN()
			values[65] = math.Copysign(0, -1)
		}
		if field == 3 {
			values[73] = math.Inf(1)
			values[97] = math.Inf(-1)
		}
		columns[fmt.Sprintf("n%d", field)] = values
	}
	batch := ColumnarBatch{Columns: columns, Rows: rows}
	batch.PackNumericColumns()
	return batch
}

func ch048CrossFieldNumericORRows(batch ColumnarBatch) []Row {
	rows := make([]Row, batch.Rows)
	for row := range rows {
		values := make(Row, 9)
		for field := 0; field < 9; field++ {
			name := "id"
			if field > 0 {
				name = fmt.Sprintf("n%d", field-1)
			}
			value, _ := batch.Value(name, row)
			values[name] = value
		}
		rows[row] = values
	}
	return rows
}
