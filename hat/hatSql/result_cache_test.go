package hatSql

import (
	"context"
	"testing"
)

func TestResultCacheInvalidatesByEpochAndReturnsIndependentResults(t *testing.T) {
	cache := NewResultCache(2)
	calls := 0
	execute := func(context.Context) (QueryResult, error) {
		calls++
		return QueryResult{Columns: []string{"id"}, Rows: []Row{{"id": int64(calls)}}}, nil
	}

	epoch := uint64(1)
	first, err := cache.Execute(context.Background(), "people", func() uint64 { return epoch }, execute)
	if err != nil {
		t.Fatalf("first Execute() error = %v", err)
	}
	first.Rows[0]["id"] = int64(99)
	cached, err := cache.Execute(context.Background(), "people", func() uint64 { return epoch }, execute)
	if err != nil {
		t.Fatalf("cached Execute() error = %v", err)
	}
	if calls != 1 || cached.Rows[0]["id"] != float64(1) {
		t.Fatalf("cached Execute() = %#v after %d calls, want id 1 after one call", cached, calls)
	}

	epoch = 2
	updated, err := cache.Execute(context.Background(), "people", func() uint64 { return epoch }, execute)
	if err != nil {
		t.Fatalf("updated Execute() error = %v", err)
	}
	if calls != 2 || updated.Rows[0]["id"] != int64(2) {
		t.Fatalf("updated Execute() = %#v after %d calls, want id 2 after two calls", updated, calls)
	}
}

func TestResultCacheVersionedPlanShape(t *testing.T) {
	cache := NewResultCache(1)
	version := func() (string, bool) { return "v1", true }
	step := ExplainStep{
		Alternatives:   []ExplainAlternative{},
		Notices:        []ExplainNotice{},
		Index:          &SQLIndexDiagnostics{Field: "id"},
		PartitionOrder: &SQLPartitionOrderDeclaration{OrderFields: []SQLPartitionOrderField{}},
	}
	execute := func(context.Context) (QueryResult, error) {
		return QueryResult{Plan: []ExplainStep{step}, PlanSnapshot: &SQLPlanSnapshot{Steps: []ExplainStep{step}}}, nil
	}
	if _, err := cache.ExecuteVersioned(context.Background(), "typed", version, execute); err != nil {
		t.Fatal(err)
	}
	step.Index.Field = "changed"
	got, err := cache.ExecuteVersioned(context.Background(), "typed", version, execute)
	if err != nil {
		t.Fatal(err)
	}
	plan, snapshot := got.Plan[0], got.PlanSnapshot.Steps[0]
	if plan.Alternatives == nil || plan.Notices == nil || snapshot.Alternatives != nil || snapshot.Notices != nil {
		t.Fatal("plan or snapshot changed empty slice representation")
	}
	for _, s := range []ExplainStep{plan, snapshot} {
		if s.PartitionOrder.PartitionFields != nil || s.PartitionOrder.OrderFields == nil {
			t.Error("partition order changed nil or empty fields")
		}
		if s.Index.Field != "id" {
			t.Error("cache retained executor-owned index")
		}
	}
}

func TestResultCacheIndependentExplainMetadata(t *testing.T) {
	cache := NewResultCache(1)
	calls := 0
	execute := func(context.Context) (QueryResult, error) {
		calls++
		cost, memory := 3, 64
		step := ExplainStep{
			Alternatives: []ExplainAlternative{{Expression: "scan"}},
			Notices:      []ExplainNotice{{Code: "notice"}},
			Index:        &SQLIndexDiagnostics{Field: "id"},
			Pruning:      &ExplainPruning{TotalRows: 8},
			PartitionOrder: &SQLPartitionOrderDeclaration{
				PartitionFields: []string{"region"},
				OrderFields:     []SQLPartitionOrderField{{Field: "id"}},
			},
			EstimatedCost:        &cost,
			EstimatedMemoryBytes: &memory,
		}
		return QueryResult{Plan: []ExplainStep{step}, PlanSnapshot: &SQLPlanSnapshot{Steps: []ExplainStep{step}}}, nil
	}
	get := func() QueryResult {
		t.Helper()
		result, err := cache.Execute(context.Background(), "plan", func() uint64 { return 1 }, execute)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	get()
	first := get()
	for _, step := range []ExplainStep{first.Plan[0], first.PlanSnapshot.Steps[0]} {
		step.Alternatives[0].Expression = "changed"
		step.Notices[0].Code = "changed"
		step.Index.Field = "changed"
		step.Pruning.TotalRows = 9
		step.PartitionOrder.PartitionFields[0] = "changed"
		step.PartitionOrder.OrderFields[0].Field = "changed"
		*step.EstimatedCost = 4
		*step.EstimatedMemoryBytes = 65
	}
	second := get()
	if calls != 1 {
		t.Fatalf("executions = %d, want 1", calls)
	}
	for name, step := range map[string]ExplainStep{"plan": second.Plan[0], "snapshot": second.PlanSnapshot.Steps[0]} {
		if step.Alternatives[0].Expression != "scan" || step.Notices[0].Code != "notice" ||
			step.Index.Field != "id" || step.Pruning.TotalRows != 8 ||
			step.PartitionOrder.PartitionFields[0] != "region" || step.PartitionOrder.OrderFields[0].Field != "id" ||
			*step.EstimatedCost != 3 || *step.EstimatedMemoryBytes != 64 {
			t.Errorf("%s retained changes from a previous hit", name)
		}
	}
}

func TestResultCacheHitClonesNestedRowsAndPlanPointers(t *testing.T) {
	cache := NewResultCache(1)
	actualRows := 1
	execute := func(context.Context) (QueryResult, error) {
		return QueryResult{
			Columns: []string{"payload"},
			Rows:    []Row{{"payload": map[string]interface{}{"items": []interface{}{map[string]interface{}{"name": "original"}}}}},
			Plan:    []ExplainStep{{Node: "SCAN", ActualOutputRows: &actualRows}},
		}, nil
	}
	if _, err := cache.Execute(context.Background(), "nested", func() uint64 { return 1 }, execute); err != nil {
		t.Fatalf("seed Execute() error = %v", err)
	}
	first, err := cache.Execute(context.Background(), "nested", func() uint64 { return 1 }, execute)
	if err != nil {
		t.Fatalf("first cached Execute() error = %v", err)
	}
	first.Rows[0]["payload"].(map[string]interface{})["items"].([]interface{})[0].(map[string]interface{})["name"] = "changed"
	*first.Plan[0].ActualOutputRows = 99
	second, err := cache.Execute(context.Background(), "nested", func() uint64 { return 1 }, execute)
	if err != nil {
		t.Fatalf("second cached Execute() error = %v", err)
	}
	if got := second.Rows[0]["payload"].(map[string]interface{})["items"].([]interface{})[0].(map[string]interface{})["name"]; got != "original" {
		t.Fatalf("cached nested value = %#v, want original", got)
	}
	if got := *second.Plan[0].ActualOutputRows; got != 1 {
		t.Fatalf("cached plan output rows = %d, want 1", got)
	}
}
