package hatSql

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

const ch037ColumnarNestedArrayJoinCandidateQuery = `
FROM CACHE('items') AS events
ARRAY JOIN events.groups AS group
ARRAY JOIN group.tags AS tag
SELECT events.id AS id, group.name AS group_name, tag AS tag`

type ch037ColumnarNestedArrayJoinProjectionKind uint8

const (
	ch037ColumnarNestedArrayJoinSourceProjection ch037ColumnarNestedArrayJoinProjectionKind = iota + 1
	ch037ColumnarNestedArrayJoinFirstProjection
	ch037ColumnarNestedArrayJoinSecondProjection
)

type ch037ColumnarNestedArrayJoinProjection struct {
	name  string
	field string
	kind  ch037ColumnarNestedArrayJoinProjectionKind
}

type ch037ColumnarNestedArrayJoinPlan struct {
	fields           []string
	firstArrayField  string
	firstAlias       string
	secondArrayField string
	secondAlias      string
	projections      []ch037ColumnarNestedArrayJoinProjection
}

// ch037ColumnarNestedArrayJoinPlanFor is a test-only prototype of the narrow
// two-stage plan proposed for the production columnar ARRAY JOIN executor.
func ch037ColumnarNestedArrayJoinPlanFor(q *sqlQuery, outer *sqlExecRow) (ch037ColumnarNestedArrayJoinPlan, bool) {
	if q == nil || outer != nil || q.from == nil || q.from.kind != "CACHE" || len(q.from.fieldTypes) != 0 || len(q.ctes) != 0 || len(q.joins) != 2 || len(q.unions) != 0 || q.where.kind != "" || q.prewhere.kind != "" || len(q.groupBy) != 0 || len(q.groupingSets) != 0 || q.having.kind != "" || q.qualify.kind != "" || len(q.orderBy) != 0 || q.sample != nil || q.limitBy != nil || q.limit >= 0 || q.offset != 0 || q.limitWithTies || q.distinct || q.explain || q.pipeline || q.analyze || len(q.selects) == 0 {
		return ch037ColumnarNestedArrayJoinPlan{}, false
	}
	first, second := q.joins[0], q.joins[1]
	if first.kind != "ARRAY" || first.source.alias == "" || first.on.kind != "field" || first.on.name == "" || first.on.qualifier != "" && first.on.qualifier != q.from.alias {
		return ch037ColumnarNestedArrayJoinPlan{}, false
	}
	if second.kind != "ARRAY" || second.source.alias == "" || second.source.alias == q.from.alias || second.source.alias == first.source.alias || second.on.kind != "field" || second.on.name == "" || second.on.qualifier != first.source.alias {
		return ch037ColumnarNestedArrayJoinPlan{}, false
	}
	plan := ch037ColumnarNestedArrayJoinPlan{
		firstArrayField:  first.on.name,
		firstAlias:       first.source.alias,
		secondArrayField: second.on.name,
		secondAlias:      second.source.alias,
	}
	seenNames := make(map[string]struct{}, len(q.selects))
	seenFields := make(map[string]struct{}, len(q.selects)+2)
	addField := func(field string) {
		if _, exists := seenFields[field]; exists {
			return
		}
		seenFields[field] = struct{}{}
		plan.fields = append(plan.fields, field)
	}
	addField(plan.firstArrayField)
	for _, item := range q.selects {
		expr := item.expr
		if expr.kind != "field" || expr.name == "" {
			return ch037ColumnarNestedArrayJoinPlan{}, false
		}
		name := item.alias
		if name == "" {
			name = expr.name
		}
		if _, exists := seenNames[name]; exists {
			return ch037ColumnarNestedArrayJoinPlan{}, false
		}
		seenNames[name] = struct{}{}
		projection := ch037ColumnarNestedArrayJoinProjection{name: name, field: expr.name}
		switch {
		case expr.qualifier == q.from.alias:
			projection.kind = ch037ColumnarNestedArrayJoinSourceProjection
			addField(expr.name)
		case expr.qualifier == first.source.alias:
			projection.kind = ch037ColumnarNestedArrayJoinFirstProjection
		case expr.qualifier == "" && expr.name == second.source.alias:
			projection.kind = ch037ColumnarNestedArrayJoinSecondProjection
		default:
			return ch037ColumnarNestedArrayJoinPlan{}, false
		}
		plan.projections = append(plan.projections, projection)
	}
	return plan, true
}

// ch037ExecuteColumnarNestedArrayJoinCandidate is test-only. It models a
// direct-batch executor while the production query path remains unchanged.
func ch037ExecuteColumnarNestedArrayJoinCandidate(q *sqlQuery, batch ColumnarBatch, control *sqlExecutionControl) (SQLQueryResult, bool, error) {
	plan, ok := ch037ColumnarNestedArrayJoinPlanFor(q, nil)
	if !ok {
		return SQLQueryResult{}, false, nil
	}
	if batch.Rows < 0 {
		return SQLQueryResult{}, false, nil
	}
	for _, field := range plan.fields {
		values, exists := batch.Columns[field]
		if !exists || len(values) != batch.Rows {
			return SQLQueryResult{}, false, nil
		}
	}
	if _, collidesWithSecondAlias := batch.Columns[plan.secondAlias]; collidesWithSecondAlias {
		return SQLQueryResult{}, false, nil
	}
	maxRows := maxSQLQueryRows
	if control != nil {
		maxRows = control.maxRows
		if err := control.check(); err != nil {
			return SQLQueryResult{}, true, err
		}
	}
	if batch.Rows > maxRows {
		return SQLQueryResult{}, true, fmt.Errorf("SQL source %q exceeds the %d row limit", q.from.alias, maxRows)
	}
	type intermediate struct {
		sourceRow int
		first     interface{}
	}
	groups := make([]intermediate, 0, batch.Rows)
	firstValues := batch.Columns[plan.firstArrayField]
	for row := 0; row < batch.Rows; row++ {
		value := firstValues[row]
		if err := sqlExpressionError(value); err != nil {
			return SQLQueryResult{}, true, err
		}
		if value == nil {
			continue
		}
		elements, valid := sqlArrayJoinElements(value)
		if !valid {
			return SQLQueryResult{}, true, fmt.Errorf("ARRAY JOIN expression must evaluate to an array, got %T", value)
		}
		for index := 0; index < elements.Len(); index++ {
			if err := control.addJoinWork(1); err != nil {
				return SQLQueryResult{}, true, err
			}
			groups = append(groups, intermediate{sourceRow: row, first: elements.Index(index).Interface()})
			if len(groups) > maxRows {
				return SQLQueryResult{}, true, fmt.Errorf("SQL ARRAY JOIN exceeds the %d row limit", maxRows)
			}
		}
	}
	columns := make([]string, len(plan.projections))
	for index, projection := range plan.projections {
		columns[index] = projection.name
	}
	rows := make([]SQLRow, 0)
	for _, group := range groups {
		value, found := sqlArrayJoinNestedField(group.first, plan.secondArrayField)
		if !found {
			continue
		}
		if err := sqlExpressionError(value); err != nil {
			return SQLQueryResult{}, true, err
		}
		if value == nil {
			continue
		}
		elements, valid := sqlArrayJoinElements(value)
		if !valid {
			return SQLQueryResult{}, true, fmt.Errorf("ARRAY JOIN expression must evaluate to an array, got %T", value)
		}
		for elementIndex := 0; elementIndex < elements.Len(); elementIndex++ {
			joined := elements.Index(elementIndex).Interface()
			if err := control.addJoinWork(1); err != nil {
				return SQLQueryResult{}, true, err
			}
			row := make(SQLRow, len(plan.projections))
			for _, projection := range plan.projections {
				var value interface{}
				switch projection.kind {
				case ch037ColumnarNestedArrayJoinSourceProjection:
					value = batch.Columns[projection.field][group.sourceRow]
				case ch037ColumnarNestedArrayJoinFirstProjection:
					value, _ = sqlArrayJoinNestedField(group.first, projection.field)
				case ch037ColumnarNestedArrayJoinSecondProjection:
					value = joined
				}
				if err := sqlExpressionError(value); err != nil {
					return SQLQueryResult{}, true, err
				}
				row[projection.name] = value
			}
			rows = append(rows, row)
			if len(rows) > maxRows {
				return SQLQueryResult{}, true, fmt.Errorf("SQL ARRAY JOIN exceeds the %d row limit", maxRows)
			}
		}
	}
	return SQLQueryResult{Columns: columns, Rows: rows}, true, nil
}

type ch037ColumnarNestedArrayJoinResolver struct {
	batch         ColumnarBatch
	rows          []Row
	sourceCalls   int
	columnarCalls int
}

func (resolver *ch037ColumnarNestedArrayJoinResolver) ResolveSQLSource(string, string) ([]Row, error) {
	resolver.sourceCalls++
	if resolver.rows == nil {
		resolver.rows = make([]Row, resolver.batch.Rows)
		for row := range resolver.rows {
			resolver.rows[row] = make(Row, len(resolver.batch.Columns))
			for field, values := range resolver.batch.Columns {
				resolver.rows[row][field] = values[row]
			}
		}
	}
	return resolver.rows, nil
}

func (resolver *ch037ColumnarNestedArrayJoinResolver) ResolveSQLColumnarSource(string, string, []string) (ColumnarBatch, bool, error) {
	resolver.columnarCalls++
	return resolver.batch, true, nil
}

func TestCH037ColumnarNestedArrayJoinCandidateParity(t *testing.T) {
	rows := []Row{
		{"id": int64(1), "groups": []Row{{"name": "alpha", "tags": []string{"x", "y"}}, {"name": "beta", "tags": []string{"z"}}}},
		{"id": int64(2), "groups": []Row{}},
		{"id": int64(3), "groups": []Row{{"name": "gamma", "tags": []string{}}, {"name": "delta", "tags": nil}}},
		{"id": int64(4), "groups": nil},
	}
	mapRows := []Row{
		{"id": int64(1), "groups": []map[string]interface{}{{"name": "alpha", "tags": []string{"x", "y"}}, {"name": "beta", "tags": []string{"z"}}}},
		{"id": int64(2), "groups": []map[string]interface{}{}},
		{"id": int64(3), "groups": []map[string]interface{}{{"name": "gamma", "tags": []string{}}, {"name": "delta", "tags": nil}}},
		{"id": int64(4), "groups": nil},
	}
	type namedMapKey string
	namedRows := []Row{{"id": int64(1), "groups": []map[namedMapKey]interface{}{{"name": "alpha", "tags": []string{"x", "y"}}, {"name": "beta", "tags": []string{"z"}}}}}
	missingRows := []Row{{"id": int64(1), "groups": []map[string]interface{}{{"name": "missing-tags"}, {"tags": []string{"present"}}, {"name": "nil-tags", "tags": nil}}}}
	invalidOuterRows := []Row{{"id": int64(1), "groups": "not-an-array"}}
	invalidRows := []Row{{"id": int64(1), "groups": []map[string]interface{}{{"name": "bad", "tags": "not-an-array"}}}}
	cases := []struct {
		name string
		rows []Row
	}{
		{name: "Row elements", rows: rows},
		{name: "string-key map elements", rows: mapRows},
		{name: "named string-key map elements", rows: namedRows},
		{name: "missing and nil nested fields", rows: missingRows},
		{name: "invalid outer scalar", rows: invalidOuterRows},
		{name: "invalid nested scalar", rows: invalidRows},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			batch := ch037ColumnarNestedArrayJoinBatch(test.rows)
			before := cloneColumnarBatchForCH037Test(batch)
			resolver := &ch037ColumnarNestedArrayJoinResolver{batch: batch}
			want, wantErr := ExecuteSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery, resolver)
			if resolver.sourceCalls == 0 {
				t.Fatal("production fallback did not resolve rows from the prebuilt batch")
			}
			if resolver.columnarCalls != 0 {
				t.Fatalf("production fallback requested a columnar batch %d times; expected the current row executor", resolver.columnarCalls)
			}
			query, err := parseSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery)
			if err != nil {
				t.Fatalf("parse candidate query: %v", err)
			}
			got, handled, gotErr := ch037ExecuteColumnarNestedArrayJoinCandidate(query, batch, nil)
			if !handled {
				t.Fatal("test-only candidate rejected the registered nested query")
			}
			if (wantErr == nil) != (gotErr == nil) {
				t.Fatalf("fallback error = %v, candidate error = %v", wantErr, gotErr)
			}
			if wantErr != nil {
				if wantErr.Error() != gotErr.Error() {
					t.Fatalf("fallback error = %q, candidate error = %q", wantErr, gotErr)
				}
				return
			}
			if !reflect.DeepEqual(got.Columns, want.Columns) || !reflect.DeepEqual(got.Rows, want.Rows) {
				t.Fatalf("candidate result = columns %#v rows %#v, fallback = columns %#v rows %#v", got.Columns, got.Rows, want.Columns, want.Rows)
			}
			if !reflect.DeepEqual(batch, before) {
				t.Fatal("candidate modified its input batch")
			}
		})
	}
}

func TestCH037ColumnarNestedArrayJoinCandidateRejectsUnsupportedShapes(t *testing.T) {
	queries := []string{
		ch037ColumnarNestedArrayJoinCandidateQuery + " WHERE events.id > 0",
		`FROM CACHE('items') AS events ARRAY JOIN events.groups AS group LEFT ARRAY JOIN group.tags AS tag SELECT events.id AS id, group.name AS group_name, tag AS tag`,
		`FROM CACHE('items') AS events ARRAY JOIN events.groups AS group ARRAY JOIN group.tags AS tag SELECT events.id AS tag, group.name AS group_name, tag AS tag`,
	}
	for _, source := range queries {
		query, err := parseSQLQuery(source)
		if err != nil {
			t.Fatalf("parse unsupported query %q: %v", source, err)
		}
		if _, ok := ch037ColumnarNestedArrayJoinPlanFor(query, nil); ok {
			t.Errorf("candidate accepted unsupported query %q", source)
		}
	}
	query, err := parseSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery)
	if err != nil {
		t.Fatal(err)
	}
	query.selects[1].alias = query.selects[0].alias
	if _, ok := ch037ColumnarNestedArrayJoinPlanFor(query, nil); ok {
		t.Fatal("candidate accepted duplicate output aliases")
	}
	batch := ch037ColumnarNestedArrayJoinBatch([]Row{{"id": int64(1), "tag": "source-value", "groups": []Row{{"name": "alpha", "tags": []string{"joined-value"}}}}})
	query, err = parseSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery)
	if err != nil {
		t.Fatal(err)
	}
	if _, handled, err := ch037ExecuteColumnarNestedArrayJoinCandidate(query, batch, nil); err != nil || handled {
		t.Fatalf("candidate with unqualified source-field collision = (handled %t, error %v), want fallback", handled, err)
	}
}

func TestCH037ColumnarNestedArrayJoinCandidateBudgets(t *testing.T) {
	rows := []Row{
		{"id": int64(1), "groups": []Row{{"name": "alpha", "tags": []string{"x", "y"}}, {"name": "beta", "tags": []string{"z", "w"}}}},
		{"id": int64(2), "groups": []Row{{"name": "gamma", "tags": []string{"m", "n"}}, {"name": "delta", "tags": []string{"p", "q"}}}},
	}
	batch := ch037ColumnarNestedArrayJoinBatch(rows)
	cases := []struct {
		name    string
		options SQLQueryOptions
		wantErr error
	}{
		{name: "source rows", options: SQLQueryOptions{MaxRows: 1}},
		{name: "first join intermediate rows", options: SQLQueryOptions{MaxRows: 3}},
		{name: "second join output rows", options: SQLQueryOptions{MaxRows: 4}},
		{name: "join work", options: SQLQueryOptions{MaxJoinWork: 3}},
		{name: "execution steps", options: SQLQueryOptions{MaxExecutionSteps: 1}, wantErr: ErrSQLExecutionStepsExceeded},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			resolver := &ch037ColumnarNestedArrayJoinResolver{batch: batch}
			_, wantErr := ExecuteSQLQueryContext(context.Background(), ch037ColumnarNestedArrayJoinCandidateQuery, resolver, test.options)
			query, err := parseSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery)
			if err != nil {
				t.Fatal(err)
			}
			control, cancel, err := newSQLExecutionControl(context.Background(), test.options)
			if err != nil {
				t.Fatal(err)
			}
			defer cancel()
			_, handled, gotErr := ch037ExecuteColumnarNestedArrayJoinCandidate(query, batch, control)
			if !handled {
				t.Fatal("candidate did not handle budget case")
			}
			if wantErr == nil || gotErr == nil {
				t.Fatalf("fallback error = %v, candidate error = %v; both paths should enforce the budget", wantErr, gotErr)
			}
			if wantErr.Error() != gotErr.Error() {
				t.Fatalf("fallback error = %q, candidate error = %q", wantErr, gotErr)
			}
			if test.wantErr != nil && (!errors.Is(wantErr, test.wantErr) || !errors.Is(gotErr, test.wantErr)) {
				t.Fatalf("fallback error = %v, candidate error = %v, want errors.Is(_, %v)", wantErr, gotErr, test.wantErr)
			}
		})
	}
	ctx, cancelCtx := context.WithCancel(context.Background())
	cancelCtx()
	defer cancelCtx()
	query, err := parseSQLQuery(ch037ColumnarNestedArrayJoinCandidateQuery)
	if err != nil {
		t.Fatal(err)
	}
	control, cancelControl, err := newSQLExecutionControl(ctx, SQLQueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cancelControl()
	_, handled, gotErr := ch037ExecuteColumnarNestedArrayJoinCandidate(query, batch, control)
	if !handled || !errors.Is(gotErr, context.Canceled) {
		t.Fatalf("cancelled candidate = (handled %t, error %v), want handled and context.Canceled", handled, gotErr)
	}
	_, wantErr := ExecuteSQLQueryContext(ctx, ch037ColumnarNestedArrayJoinCandidateQuery, &ch037ColumnarNestedArrayJoinResolver{batch: batch}, SQLQueryOptions{})
	if !errors.Is(wantErr, context.Canceled) {
		t.Fatalf("cancelled fallback error = %v, want context.Canceled", wantErr)
	}
}

func ch037ColumnarNestedArrayJoinBatch(rows []Row) ColumnarBatch {
	columns := make(map[string][]interface{})
	for _, row := range rows {
		for field := range row {
			if _, exists := columns[field]; !exists {
				columns[field] = make([]interface{}, len(rows))
			}
		}
	}
	for index, row := range rows {
		for field, values := range columns {
			values[index] = row[field]
		}
	}
	return ColumnarBatch{Columns: columns, Rows: len(rows)}
}

func cloneColumnarBatchForCH037Test(batch ColumnarBatch) ColumnarBatch {
	clone := ColumnarBatch{Columns: make(map[string][]interface{}, len(batch.Columns)), Rows: batch.Rows}
	for field, values := range batch.Columns {
		cloned := make([]interface{}, len(values))
		for index, value := range values {
			if value == nil {
				continue
			}
			cloned[index] = ch037DeepCloneValue(reflect.ValueOf(value)).Interface()
		}
		clone.Columns[field] = cloned
	}
	return clone
}

func ch037DeepCloneValue(value reflect.Value) reflect.Value {
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		cloned := ch037DeepCloneValue(value.Elem())
		result := reflect.New(value.Type()).Elem()
		result.Set(cloned)
		return result
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		iterator := value.MapRange()
		for iterator.Next() {
			result.SetMapIndex(iterator.Key(), ch037DeepCloneValue(iterator.Value()))
		}
		return result
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for index := 0; index < value.Len(); index++ {
			result.Index(index).Set(ch037DeepCloneValue(value.Index(index)))
		}
		return result
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for index := 0; index < value.Len(); index++ {
			result.Index(index).Set(ch037DeepCloneValue(value.Index(index)))
		}
		return result
	default:
		return value
	}
}
