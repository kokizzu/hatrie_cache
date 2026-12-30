package hatPipeline

import (
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
)

// Frozen pre-optimization traversal, including its redundant final sort.
func referenceRetentionSnapshotAll(registry *FrontierRetentionRegistry) []FrontierRetentionSnapshot {
	if registry == nil {
		return []FrontierRetentionSnapshot{}
	}
	frontiers := registry.frontiers.SnapshotAll()
	snapshots := make([]FrontierRetentionSnapshot, 0, len(frontiers))
	for _, frontier := range frontiers {
		if snapshot, err := registry.Snapshot(frontier.ID); err == nil {
			snapshots = append(snapshots, snapshot)
		}
	}
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].FrontierID < snapshots[j].FrontierID })
	return snapshots
}

func retentionSortFixture(t testing.TB, count int) *FrontierRetentionRegistry {
	t.Helper()
	if count < 0 {
		return nil
	}
	frontiers := frontierSortFixture(t, count)
	registry, err := NewFrontierRetentionRegistry(frontiers, FrontierRetentionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return registry
}

func TestFrontierRetentionSnapshotOrderingAndOwnership(t *testing.T) {
	registry := retentionSortFixture(t, 0)
	ids := []string{"z", "A", "a", "\x00", "\xff", "é", "e\u0301"}
	// The zero-object fixture deliberately has a small bound; use the public
	// constructor for the multi-object compatibility case.
	var err error
	registry.frontiers, err = NewFrontierRegistry(FrontierRegistryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := registry.frontiers.Register(id); err != nil {
			t.Fatal(err)
		}
		if err := registry.frontiers.Advance(id, 10, 30); err != nil {
			t.Fatal(err)
		}
		if _, err := registry.Acquire(id, 15); err != nil {
			t.Fatal(err)
		}
		if err := registry.frontiers.Advance(id, 20, 30); err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(ids)
	for _, phase := range []string{"live", "removed", "closed"} {
		if phase == "removed" {
			if err := registry.frontiers.Unregister("a"); err != nil {
				t.Fatal(err)
			}
		}
		if phase == "closed" {
			if err := registry.Close(); err != nil {
				t.Fatal(err)
			}
		}
		got := registry.SnapshotAll()
		want := referenceRetentionSnapshotAll(registry)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s got=%v want=%v", phase, got, want)
		}
		if phase == "live" {
			for i, id := range ids {
				want := FrontierRetentionSnapshot{
					FrontierID: id, LeaseCount: 1, MinimumRequired: 15, SafeCompactionBefore: 15,
					CurrentLower: 20, CurrentUpper: 30, CompactionDebt: 5,
					BlockedByLease: true, BlockingLeaseCount: 1,
				}
				if got[i] != want {
					t.Fatalf("row %d: got=%v want=%v", i, got[i], want)
				}
			}
		}
		if len(got) > 0 {
			got[0] = FrontierRetentionSnapshot{FrontierID: "caller mutation"}
			if !reflect.DeepEqual(registry.SnapshotAll(), want) {
				t.Fatal("returned storage aliases registry")
			}
		}
	}
	for _, count := range []int{-1, 0, 1} {
		registry := retentionSortFixture(t, count)
		if registry != nil {
			if err := registry.frontiers.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if got := registry.SnapshotAll(); got == nil || len(got) != 0 {
			t.Fatalf("count=%d closed/nil result=%v", count, got)
		}
	}
}

func TestFrontierRetentionSnapshotConcurrentMembership(t *testing.T) {
	registry := retentionSortFixture(t, 64)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for i := 0; i < 500; i++ {
			id := fmt.Sprintf("object-%08d", 1+i%64)
			if err := registry.frontiers.Unregister(id); err != nil {
				t.Error(err)
				return
			}
			if err := registry.frontiers.Register(id); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	for i := 0; i < 500; i++ {
		rows := registry.SnapshotAll()
		for j, row := range rows {
			if row.LeaseCount != 0 || row.MinimumRequired != 0 || row.SafeCompactionBefore != 0 {
				t.Errorf("unexpected state: %v", row)
			}
			if j > 0 && rows[j-1].FrontierID >= row.FrontierID {
				t.Errorf("IDs not strictly ordered: %v", rows)
			}
		}
	}
	workers.Wait()
}

func TestFrontierRetentionSnapshotAllocationCeiling(t *testing.T) {
	for _, count := range []int{-1, 0, 1, 16, 128, 1024, 4096} {
		registry := retentionSortFixture(t, count)
		ceiling := 0.0
		if count == 1 {
			ceiling = 2
		} else if count > 1 {
			ceiling = 3
		}
		allocations := testing.AllocsPerRun(100, func() {
			if len(registry.SnapshotAll()) != max(count, 0) {
				panic("snapshot count changed")
			}
		})
		if allocations > ceiling {
			t.Errorf("count=%d allocations=%g ceiling=%g", count, allocations, ceiling)
		}
	}
}
