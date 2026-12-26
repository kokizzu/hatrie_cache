package hatSql

import (
	"reflect"
	"testing"
)

func TestStoredPlanReaderIsolation(t *testing.T) {
	fixture := func() []ExplainStep {
		cost, memory := 7, 16
		return []ExplainStep{{
			Alternatives: []ExplainAlternative{{Expression: "scan"}},
			Notices:      []ExplainNotice{{Code: "notice"}},
			Index:        &SQLIndexDiagnostics{Field: "id"},
			Pruning:      &ExplainPruning{TotalRows: 9},
			PartitionOrder: &SQLPartitionOrderDeclaration{
				PartitionFields: []string{"region"},
				OrderFields:     []SQLPartitionOrderField{{Field: "id"}},
			},
			Lineage: []ColumnLineage{
				{Output: "id", SourceFields: []string{"source.id"}},
				{Output: "constant", SourceFields: []string{}},
			},
			EstimatedCost:        &cost,
			EstimatedMemoryBytes: &memory,
		}, {}, {Lineage: []ColumnLineage{}}}
	}
	// Cache hits and snapshots have a different, established empty shape.
	source := fixture()
	cached := cloneResultCacheResult(QueryResult{Plan: source, PlanSnapshot: &SQLPlanSnapshot{Steps: source}})
	for _, steps := range [][]ExplainStep{cached.Plan, cached.PlanSnapshot.Steps} {
		if steps[0].Lineage[1].SourceFields != nil || steps[1].Lineage == nil || steps[2].Lineage == nil {
			t.Fatal("cache or snapshot changed empty lineage representation")
		}
	}
	views := NewMaterializedViews()
	views.views["v"] = materializedView{snapshot: MaterializedView{Result: QueryResult{Plan: fixture()}}}
	jobs := &JobScheduler{
		destinations: map[string]QueryResult{"d": {Plan: fixture()}},
		history:      []JobRun{{Plan: fixture()}},
	}
	alerts := &QueryAlertRules{history: []QueryAlertEvent{{Plan: fixture()}}}
	for name, read := range map[string]func() []ExplainStep{
		"view":        func() []ExplainStep { v, _ := views.Get("v"); return v.Result.Plan },
		"destination": func() []ExplainStep { d, _ := jobs.Destination("d"); return d.Plan },
		"job":         func() []ExplainStep { return jobs.History()[0].Plan },
		"alert":       func() []ExplainStep { return alerts.History()[0].Plan },
	} {
		t.Run(name, func(t *testing.T) {
			first := read()
			if !reflect.DeepEqual(first, fixture()) {
				t.Fatal("read changed values or nil/empty shape")
			}
			step := &first[0]
			step.Alternatives[0].Expression = "changed"
			step.Notices[0].Code = "changed"
			step.Index.Field = "changed"
			step.Pruning.TotalRows++
			step.PartitionOrder.PartitionFields[0] = "changed"
			step.PartitionOrder.OrderFields[0].Field = "changed"
			step.Lineage[0].SourceFields[0] = "changed"
			step.Lineage[0].Output = "changed"
			*step.EstimatedCost = 99
			*step.EstimatedMemoryBytes = 99
			if !reflect.DeepEqual(read(), fixture()) {
				t.Fatal("reader mutated the stored plan")
			}
		})
	}
}
