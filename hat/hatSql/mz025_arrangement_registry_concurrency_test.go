package hatSql

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestMZ025ConcurrentAcquireReleasePreservesActiveDefinitions(t *testing.T) {
	table, err := NewTypedTable(TypedTableSchema{
		Name: "scores",
		Columns: []TypedTableColumn{
			{Name: "team", Kind: TypedTableString},
			{Name: "points", Kind: TypedTableInt64},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := table.Upsert("row-a", []TypedTableValue{TypedString("red"), TypedInt64(2)}); err != nil {
		t.Fatal(err)
	}
	if _, err := table.Upsert("row-b", []TypedTableValue{TypedString("red"), TypedInt64(5)}); err != nil {
		t.Fatal(err)
	}
	changes, sourceSequence, err := table.ChangesAfter(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 2 || sourceSequence != 2 {
		t.Fatalf("source changes = %d at %d, want 2 at 2", len(changes), sourceSequence)
	}

	definitions := []TypedTableAggregateDefinition{
		{GroupBy: []string{"team"}, SumField: "points"},
		{GroupBy: []string{"team"}, MinField: "points"},
	}
	arrangements, err := NewTypedTableAggregateArrangements(table)
	if err != nil {
		t.Fatal(err)
	}
	anchors := make([]*TypedTableAggregateArrangement, len(definitions))
	for index, definition := range definitions {
		anchors[index], err = arrangements.Acquire(definition)
		if err != nil {
			t.Fatal(err)
		}
	}

	const workers = 16
	const acquisitionsPerWorker = 100
	var wait sync.WaitGroup
	errors := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		definition := definitions[worker%len(definitions)]
		wait.Add(1)
		go func() {
			defer wait.Done()
			for iteration := 0; iteration < acquisitionsPerWorker; iteration++ {
				lease, err := arrangements.Acquire(definition)
				if err != nil {
					errors <- err
					return
				}
				if !lease.Release() {
					errors <- fmt.Errorf("Acquire/Release did not release an active lease")
					return
				}
			}
		}()
	}
	wait.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
	if got := arrangements.Active(); got != len(definitions) {
		t.Fatalf("active definitions after concurrent leases = %d, want %d", got, len(definitions))
	}

	expected := make([][]Row, len(definitions))
	for index, definition := range definitions {
		aggregate, err := NewTypedTableAggregate(table, definition)
		if err != nil {
			t.Fatal(err)
		}
		if err := aggregate.Apply(changes); err != nil {
			t.Fatal(err)
		}
		expected[index] = aggregate.Rows()
		if err := anchors[index].Apply(changes); err != nil {
			t.Fatalf("Apply() definition %d: %v", index, err)
		}
		if got := anchors[index].Checkpoint(); got != sourceSequence {
			t.Fatalf("Checkpoint() definition %d = %d, want %d", index, got, sourceSequence)
		}
		if got := anchors[index].Rows(); !reflect.DeepEqual(got, expected[index]) {
			t.Fatalf("Rows() definition %d = %#v, want %#v", index, got, expected[index])
		}
	}

	for _, anchor := range anchors {
		if !anchor.Release() {
			t.Fatal("Release() returned false for an active anchor")
		}
	}
	if got := arrangements.Active(); got != 0 {
		t.Fatalf("active definitions after final release = %d, want 0", got)
	}
}
