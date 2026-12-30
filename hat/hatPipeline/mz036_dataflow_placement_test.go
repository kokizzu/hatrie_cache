package hatPipeline

import (
	"errors"
	"reflect"
	"slices"
	"testing"
)

func TestDataflowOperatorPlacementOrderingCost(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reversed   bool
		restricted bool
		maxAllocs  float64
	}{
		{"benchmark", false, false, 9},
		{"reversed", true, false, 9},
		{"allowed", true, true, 73},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workers, operators := mz036BenchmarkInput()
			var want []DataflowPlacementAssignment
			for i, op := range operators {
				if tc.restricted {
					operators[i].AllowedFailureDomains = []string{"zone-d", " zone-a ", "zone-c", "zone-b", "zone-a"}
				}
				// Equal capacities and four cyclic domains give three distinct
				// domains per operator, even when wrapping around the worker list.
				for replica := 0; replica < op.Replicas; replica++ {
					w := workers[len(want)%len(workers)]
					want = append(want, DataflowPlacementAssignment{
						OperatorID: op.ID, Replica: replica, WorkerID: w.ID, FailureDomain: w.FailureDomain,
					})
				}
			}
			if tc.reversed {
				slices.Reverse(workers)
				slices.Reverse(operators)
			}
			beforeWorkers, beforeOperators := slices.Clone(workers), slices.Clone(operators)
			for i := range beforeOperators {
				beforeOperators[i].AllowedFailureDomains = slices.Clone(operators[i].AllowedFailureDomains)
			}
			var plan DataflowPlacementPlan
			allocs := testing.AllocsPerRun(50, func() {
				var err error
				plan, err = PlanDataflowOperatorPlacement(operators, workers, DataflowPlacementOptions{})
				if err != nil {
					t.Fatal(err)
				}
			})
			if !slices.Equal(workers, beforeWorkers) || !reflect.DeepEqual(operators, beforeOperators) {
				t.Fatal("planner mutated inputs")
			}
			if !slices.Equal(plan.Assignments, want) {
				t.Fatalf("unexpected assignment order: %v", plan.Assignments)
			}
			t.Logf("plan allocations = %g", allocs)
			if allocs > tc.maxAllocs {
				t.Errorf("want at most %g allocations", tc.maxAllocs)
			}
		})
	}
}

func TestDataflowOperatorPlacementSpreadsReplicasAndIsDeterministic(t *testing.T) {
	workers := []DataflowPlacementWorker{
		{ID: "worker-c", FailureDomain: "zone-c", Capacity: 2},
		{ID: "worker-a", FailureDomain: "zone-a", Capacity: 2},
		{ID: "worker-d", FailureDomain: "zone-a", Capacity: 2},
		{ID: "worker-b", FailureDomain: "zone-b", Capacity: 2},
	}
	operators := []DataflowPlacementOperator{
		{ID: "source", Replicas: 2, MinFailureDomains: 2, AllowedFailureDomains: []string{"zone-b", "zone-c"}},
		{ID: "join", Replicas: 3, MinFailureDomains: 3},
	}
	first, err := PlanDataflowOperatorPlacement(operators, workers, DataflowPlacementOptions{})
	if err != nil {
		t.Fatalf("PlanDataflowOperatorPlacement() error = %v", err)
	}
	want := []DataflowPlacementAssignment{
		{OperatorID: "join", Replica: 0, WorkerID: "worker-a", FailureDomain: "zone-a"},
		{OperatorID: "join", Replica: 1, WorkerID: "worker-b", FailureDomain: "zone-b"},
		{OperatorID: "join", Replica: 2, WorkerID: "worker-c", FailureDomain: "zone-c"},
		{OperatorID: "source", Replica: 0, WorkerID: "worker-b", FailureDomain: "zone-b"},
		{OperatorID: "source", Replica: 1, WorkerID: "worker-c", FailureDomain: "zone-c"},
	}
	if !reflect.DeepEqual(first.Assignments, want) {
		t.Fatalf("Assignments = %#v, want %#v", first.Assignments, want)
	}
	second, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{operators[1], operators[0]}, workers, DataflowPlacementOptions{})
	if err != nil {
		t.Fatalf("reordered PlanDataflowOperatorPlacement() error = %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("reordered plan = %#v, want deterministic plan %#v", second, first)
	}
}

func TestDataflowOperatorPlacementRejectsUnsatisfiedConstraints(t *testing.T) {
	workers := []DataflowPlacementWorker{
		{ID: "a", FailureDomain: "zone-a", Capacity: 2},
		{ID: "b", FailureDomain: "zone-a", Capacity: 2},
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "join", Replicas: 2, MinFailureDomains: 2}}, workers, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementUnsatisfied) {
		t.Fatalf("same-domain plan error = %v, want unsatisfied", err)
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "join", Replicas: 3}}, workers, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementUnsatisfied) {
		t.Fatalf("capacity plan error = %v, want unsatisfied", err)
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "join", Replicas: 1, AllowedFailureDomains: []string{"zone-z"}}}, workers, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementUnsatisfied) {
		t.Fatalf("allowed-domain plan error = %v, want unsatisfied", err)
	}
}

func TestDataflowOperatorPlacementValidatesInputsAndBounds(t *testing.T) {
	if _, err := PlanDataflowOperatorPlacement(nil, nil, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementInvalid) {
		t.Fatalf("empty plan error = %v, want invalid", err)
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "op"}}, []DataflowPlacementWorker{{ID: "worker", FailureDomain: "zone", Capacity: -1}}, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementInvalid) {
		t.Fatalf("negative capacity error = %v, want invalid", err)
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "op", Replicas: 2, MinFailureDomains: 3}}, []DataflowPlacementWorker{{ID: "worker", FailureDomain: "zone", Capacity: 2}}, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementInvalid) {
		t.Fatalf("too many domains error = %v, want invalid", err)
	}
	if _, err := PlanDataflowOperatorPlacement([]DataflowPlacementOperator{{ID: "op"}, {ID: "op"}}, []DataflowPlacementWorker{{ID: "worker", FailureDomain: "zone", Capacity: 2}}, DataflowPlacementOptions{}); !errors.Is(err, ErrDataflowPlacementInvalid) {
		t.Fatalf("duplicate operator error = %v, want invalid", err)
	}
}
