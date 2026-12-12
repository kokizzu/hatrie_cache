package hatSql

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestCH031PromotedBatchCanonicalLookupParity(t *testing.T) {
	tests := []struct {
		name        string
		generation  uint64
		paths       []ColumnarJSONSubcolumnRequest
		rowCounts   []int
		wantReady   bool
		wantError   bool
		wantInvalid bool
	}{
		{
			name:       "canonical-and-trimmed-duplicate",
			generation: 1,
			paths: []ColumnarJSONSubcolumnRequest{
				{Field: "doc", Path: "$.id"},
				{Field: "doc", Path: "$.score"},
				{Field: "doc", Path: " $.id "},
			},
			rowCounts: []int{3, 3, 3, 3},
			wantReady: true,
		},
		{
			name:       "missing-path",
			generation: 1,
			paths:      []ColumnarJSONSubcolumnRequest{{Field: "doc", Path: "$.id"}, {Field: "doc", Path: "$.missing"}},
			rowCounts:  []int{3, 3, 3, 3},
		},
		{
			name:       "stale-generation",
			generation: 2,
			paths:      []ColumnarJSONSubcolumnRequest{{Field: "doc", Path: "$.id"}},
			rowCounts:  []int{3, 3, 3, 3},
		},
		{
			name:       "invalid-path",
			generation: 1,
			paths:      []ColumnarJSONSubcolumnRequest{{Field: "doc", Path: "$["}},
			rowCounts:  []int{3, 3, 3, 3},
			wantError:  true,
		},
		{
			name:        "different-promoted-row-counts",
			generation:  1,
			paths:       []ColumnarJSONSubcolumnRequest{{Field: "doc", Path: "$.id"}, {Field: "doc", Path: "$.score"}},
			rowCounts:   []int{3, 4, 3, 4},
			wantError:   true,
			wantInvalid: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current := ch031PromotedBatchFixture(t, test.rowCounts)
			candidate := ch031PromotedBatchFixture(t, test.rowCounts)
			source := JSONSubcolumnAutoSource{SourceName: "CACHE", SourceKey: "items", Generation: test.generation}

			got, gotReady, gotErr := current.ResolvePromotedBatch(source, test.paths)
			want, wantReady, wantErr := candidate.resolvePromotedBatchCanonicalCandidate(source, test.paths)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("candidate batch = %#v, current = %#v", want, got)
			}
			if gotReady != wantReady || gotReady != test.wantReady {
				t.Fatalf("available = %t/%t, want %t", gotReady, wantReady, test.wantReady)
			}
			if (gotErr != nil) != (wantErr != nil) || (gotErr != nil) != test.wantError {
				t.Fatalf("errors = %v/%v, wantError %t", gotErr, wantErr, test.wantError)
			}
			if gotErr != nil {
				if gotErr.Error() != wantErr.Error() {
					t.Fatalf("candidate error = %v, current error = %v", wantErr, gotErr)
				}
				if test.wantInvalid && !errors.Is(gotErr, ErrColumnarJSONSubcolumnInvalid) {
					t.Fatalf("current error = %v, want ErrColumnarJSONSubcolumnInvalid", gotErr)
				}
			}
			if current.Stats() != candidate.Stats() {
				t.Fatalf("candidate stats = %+v, current stats = %+v", candidate.Stats(), current.Stats())
			}
		})
	}
}

func ch031PromotedBatchFixture(t *testing.T, rowCounts []int) *JSONSubcolumnAutoMaterializer {
	t.Helper()
	materializer, err := NewJSONSubcolumnAutoMaterializer(JSONSubcolumnAutoMaterializerOptions{
		MinObservations: 1,
		MaxRows:         16,
	})
	if err != nil {
		t.Fatalf("NewJSONSubcolumnAutoMaterializer() error = %v", err)
	}
	paths := []string{"$.id", "$.score", "$.rank", "$.age"}
	for pathIndex, path := range paths {
		documents := make([]interface{}, rowCounts[pathIndex])
		for rowIndex := range documents {
			documents[rowIndex] = fmt.Sprintf(`{"id":%d,"score":%d,"rank":%d,"age":%d}`, rowIndex, rowIndex+10, rowIndex+20, rowIndex+30)
		}
		key := JSONSubcolumnAutoKey{
			SourceName: "CACHE",
			SourceKey:  "items",
			Field:      "doc",
			Path:       path,
			Generation: 1,
		}
		if _, ready, err := materializer.Observe(key, documents); err != nil || !ready {
			t.Fatalf("Observe(%q) = ready %t, err %v", path, ready, err)
		}
	}
	return materializer
}

func (materializer *JSONSubcolumnAutoMaterializer) resolvePromotedBatchCanonicalCandidate(source JSONSubcolumnAutoSource, paths []ColumnarJSONSubcolumnRequest) (ColumnarBatch, bool, error) {
	if materializer == nil || len(paths) == 0 {
		return ColumnarBatch{}, false, nil
	}
	resolved := make([]jsonSubcolumnAutoResolvedColumn, 0, len(paths))
	seen := make(map[ColumnarJSONSubcolumnKey]struct{}, len(paths))
	rows := -1
	for _, request := range paths {
		key := JSONSubcolumnAutoKey{
			SourceName: source.SourceName,
			SourceKey:  source.SourceKey,
			Field:      request.Field,
			Path:       request.Path,
			Generation: source.Generation,
		}
		key, logical, err := normalizeJSONSubcolumnAutoKey(key)
		if err != nil {
			return ColumnarBatch{}, false, err
		}
		columnKey := ColumnarJSONSubcolumnKey{Field: key.Field, Path: key.Path}
		if _, duplicate := seen[columnKey]; duplicate {
			continue
		}
		seen[columnKey] = struct{}{}
		column, found, err := materializer.lookupCanonical(key, logical)
		if err != nil {
			return ColumnarBatch{}, false, err
		}
		if !found {
			return ColumnarBatch{}, false, nil
		}
		if rows < 0 {
			rows = column.Rows
		} else if rows != column.Rows {
			return ColumnarBatch{}, false, fmt.Errorf("%w: promoted JSON subcolumns have different row counts", ErrColumnarJSONSubcolumnInvalid)
		}
		resolved = append(resolved, jsonSubcolumnAutoResolvedColumn{key: columnKey, column: column})
	}
	if rows < 0 || len(resolved) == 0 {
		return ColumnarBatch{}, false, nil
	}
	batch := ColumnarBatch{
		Rows:           rows,
		JSONSubcolumns: make(map[ColumnarJSONSubcolumnKey]ColumnarJSONSubcolumn, len(resolved)),
	}
	for _, resolvedColumn := range resolved {
		batch.JSONSubcolumns[resolvedColumn.key] = resolvedColumn.column
	}
	return batch, true, nil
}
