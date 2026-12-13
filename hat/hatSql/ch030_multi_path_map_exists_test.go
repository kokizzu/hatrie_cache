package hatSql

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestCH030DynamicMapExistsCandidateParity(t *testing.T) {
	for _, pathCount := range []int{2, 8, 32} {
		t.Run(fmt.Sprintf("%d_paths", pathCount), func(t *testing.T) {
			paths := make([]string, pathCount)
			for index := range paths {
				paths[index] = fmt.Sprintf("$.key%02d", index)
			}
			conditions := make([]string, len(paths))
			for index, path := range paths {
				conditions[index] = fmt.Sprintf("JSON_EXISTS(src.doc, '%s')", path)
			}
			queryText := "FROM CACHE('docs') AS src WHERE " + strings.Join(conditions, " OR ") + " SELECT id LIMIT 2 OFFSET 1"
			query, err := parseSQLQuery(queryText)
			if err != nil {
				t.Fatalf("parseSQLQuery() error = %v", err)
			}
			field, keys, ok := ch030DynamicMapExistsCandidatePaths(query.where, query.from.alias)
			if !ok {
				t.Fatal("candidate rejected a pure same-field top-level JSON_EXISTS disjunction")
			}
			if field != "doc" || !reflect.DeepEqual(keys, func() []string {
				want := make([]string, pathCount)
				for index := range want {
					want[index] = fmt.Sprintf("key%02d", index)
				}
				return want
			}()) {
				t.Fatalf("candidate paths = %q/%#v", field, keys)
			}

			lastKey := fmt.Sprintf("key%02d", pathCount-1)
			middleKey := fmt.Sprintf("key%02d", pathCount/2)
			docs := []map[string]interface{}{
				nil,
				{},
				{keys[0]: nil},
				{lastKey: "last"},
				{"unqueried": true},
				{middleKey: "middle"},
			}
			column, err := NewColumnarMapColumn(docs)
			if err != nil {
				t.Fatalf("NewColumnarMapColumn() error = %v", err)
			}
			for rowIndex := range docs {
				want := false
				for _, key := range keys {
					if _, exists := column.Lookup(rowIndex, key); exists {
						want = true
						break
					}
				}
				if got := ch030DynamicMapExistsCandidateMatch(column, rowIndex, keys); got != want {
					t.Fatalf("candidate match at row %d = %t, repeated Lookup = %t", rowIndex, got, want)
				}
			}

			rows := make([]Row, len(docs))
			for index, doc := range docs {
				rows[index] = Row{"id": int64(index + 1), "doc": doc}
			}
			columnarResolver := &ch030MapSubcolumnResolver{rows: rows}
			columnarResult, err := ExecuteSQLQuery(queryText, columnarResolver)
			if err != nil {
				t.Fatalf("columnar ExecuteSQLQuery() error = %v", err)
			}
			rowResult, err := ExecuteSQLQuery(queryText, ch030FullMapResolver{rows: rows})
			if err != nil {
				t.Fatalf("row ExecuteSQLQuery() error = %v", err)
			}
			if !reflect.DeepEqual(columnarResult, rowResult) {
				t.Fatalf("columnar result = %#v, row result = %#v", columnarResult, rowResult)
			}

			candidateRows := make([]SQLRow, 0, query.limit)
			matched := 0
			for rowIndex := range docs {
				if !ch030DynamicMapExistsCandidateMatch(column, rowIndex, keys) {
					continue
				}
				position := matched
				matched++
				if position < query.offset {
					continue
				}
				if query.limit >= 0 && len(candidateRows) >= query.limit {
					break
				}
				candidateRows = append(candidateRows, SQLRow{"id": rows[rowIndex]["id"]})
			}
			if !reflect.DeepEqual(columnarResult.Rows, candidateRows) {
				t.Fatalf("SQL rows = %#v, candidate rows = %#v", columnarResult.Rows, candidateRows)
			}
		})
	}
}

func TestCH030DynamicMapExistsCandidateRejectsUnsupportedShapes(t *testing.T) {
	for _, condition := range []string{
		"JSON_EXISTS(src.doc, '$.one')",
		"JSON_EXISTS(src.doc, '$.one') OR JSON_EXISTS(src.doc, '$.profile.two')",
		"JSON_EXISTS(src.doc, '$.one') OR src.id = 2",
		"JSON_EXISTS(src.doc, '$.one') AND JSON_EXISTS(src.doc, '$.two')",
		"JSON_EXISTS(src.doc, '$.one') OR JSON_EXISTS(src.other, '$.two')",
		"JSON_EXISTS(src.doc, '$.one') OR JSON_EXISTS(src.doc, src.path)",
		"JSON_EXISTS(src.doc, '$.one') OR JSON_VALUE(src.doc, '$.two') = 'yes'",
	} {
		t.Run(condition, func(t *testing.T) {
			query, err := parseSQLQuery("FROM CACHE('docs') AS src WHERE " + condition + " SELECT id")
			if err != nil {
				t.Fatalf("parseSQLQuery() error = %v", err)
			}
			if _, _, ok := ch030DynamicMapExistsCandidatePaths(query.where, query.from.alias); ok {
				t.Fatalf("candidate accepted unsupported condition %q", condition)
			}
		})
	}
}

func ch030DynamicMapExistsCandidatePaths(expr sqlExpr, alias string) (string, []string, bool) {
	field := ""
	keys := make([]string, 0, 4)
	var collect func(sqlExpr) bool
	collect = func(current sqlExpr) bool {
		if current.kind == "binary" && current.op == "OR" {
			return current.left != nil && current.right != nil && collect(*current.left) && collect(*current.right)
		}
		if current.kind != "func" || current.name != "JSON_EXISTS" || len(current.args) != 2 {
			return false
		}
		path, ok := sqlColumnarMapPath(current, alias)
		if !ok {
			return false
		}
		segments, err := parseSQLJSONPath(path.Path)
		if err != nil || len(segments) != 1 || segments[0].isIndex {
			return false
		}
		if field == "" {
			field = path.Field
		} else if field != path.Field {
			return false
		}
		keys = append(keys, segments[0].key)
		return true
	}
	if !collect(expr) || len(keys) < 2 {
		return "", nil, false
	}
	sort.Strings(keys)
	unique := keys[:0]
	for _, key := range keys {
		if len(unique) == 0 || unique[len(unique)-1] != key {
			unique = append(unique, key)
		}
	}
	return field, unique, true
}

func ch030DynamicMapExistsCandidateMatch(column ColumnarMapColumn, row int, sortedKeys []string) bool {
	start, end, ok := column.valueRange(row)
	if !ok || !column.validRow(row) || len(sortedKeys) == 0 {
		return false
	}
	queryIndex := 0
	for keyIndex := start; keyIndex < end && queryIndex < len(sortedKeys); keyIndex++ {
		key := column.Keys[keyIndex]
		for queryIndex < len(sortedKeys) && sortedKeys[queryIndex] < key {
			queryIndex++
		}
		if queryIndex < len(sortedKeys) && sortedKeys[queryIndex] == key {
			return true
		}
	}
	return false
}
