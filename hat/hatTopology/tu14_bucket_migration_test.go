package hatTopology

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func TestTU14StartReplicaStorage(t *testing.T) {
	c, err := NewBucketMigrationCoordinator(BucketMigrationCoordinatorOptions{MaxMigrations: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source, target int
		budget         float64
	}{
		{0, 0, 1}, {0, 1, 3}, {1, 0, 3},
		{1, 1, 4}, {1, 2, 4}, {2, 1, 4}, {2, 2, 4}, {1, 3, 4}, {3, 1, 4},
		{3, 2, 5}, {2, 3, 5},
	} {
		plan := BucketMigrationPlan{
			ID: "start", Kind: BucketMigrationMove, Bucket: 1,
			SourceOwnership: PartitionOwnership{ShardID: 1, Primary: "a", TopologyFingerprint: "old"},
			TargetOwnership: PartitionOwnership{ShardID: 2, Primary: "b", TopologyFingerprint: "new"},
		}
		plan.SourceOwnership.Replicas = []string{"c", "d", "e"}[:tc.source]
		plan.TargetOwnership.Replicas = []string{"f", "g", "h"}[:tc.target]
		want := BucketMigrationStatus{Plan: cloneBucketMigrationPlan(plan), Phase: BucketMigrationPlanned}
		var got BucketMigrationStatus
		allocs := testing.AllocsPerRun(100, func() {
			// Reuse the map but exercise insertion, never the retry path.
			delete(c.migrations, plan.ID)
			got, err = c.Start(plan)
			if err != nil {
				t.Fatal(err)
			}
		})
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("start = %#v, want %#v", got, want)
		}
		stored := c.migrations[plan.ID].status.Plan
		for _, snapshot := range []BucketMigrationPlan{got.Plan, stored} {
			replicas := append(snapshot.SourceOwnership.Replicas, "extra")
			if replicas[tc.source] != "extra" || !reflect.DeepEqual(snapshot.TargetOwnership.Replicas, want.Plan.TargetOwnership.Replicas) {
				t.Fatal("source append changed target replicas")
			}
		}
		for _, owners := range []PartitionOwnership{plan.SourceOwnership, plan.TargetOwnership, got.Plan.SourceOwnership, got.Plan.TargetOwnership} {
			if len(owners.Replicas) > 0 {
				owners.Replicas[0] = "changed"
			}
		}
		if saved, err := c.Status(plan.ID); err != nil || !reflect.DeepEqual(saved, want) {
			t.Fatalf("stored snapshot changed: %#v, %v", saved, err)
		}
		if allocs > tc.budget {
			t.Errorf("%d/%d replicas: %v allocations, want at most %v", tc.source, tc.target, allocs, tc.budget)
		}
	}
}

func TestTU14RepeatedStart(t *testing.T) {
	c, err := NewBucketMigrationCoordinator(BucketMigrationCoordinatorOptions{MaxMigrations: 2})
	if err != nil {
		t.Fatal(err)
	}
	plan := BucketMigrationPlan{
		ID: "move", Kind: BucketMigrationMove, Bucket: 1,
		SourceOwnership: PartitionOwnership{ShardID: 1, Primary: "a", TopologyFingerprint: "old"},
		TargetOwnership: PartitionOwnership{ShardID: 2, Primary: "b", TopologyFingerprint: "new"},
	}
	conflict := func(other BucketMigrationPlan) {
		t.Helper()
		got, err := c.Start(other)
		if !errors.Is(err, ErrBucketMigrationExists) || !reflect.DeepEqual(got, BucketMigrationStatus{}) {
			t.Fatalf("conflicting retry = %#v, %v", got, err)
		}
	}
	for _, budget := range []int{0, 2} {
		if budget == 2 {
			plan.ID = "replicated"
			plan.SourceOwnership.Replicas = []string{"c", "d"}
			plan.TargetOwnership.Replicas = []string{"e", "f"}
		}
		if _, err := c.Start(plan); err != nil {
			t.Fatal(err)
		}
		if err := c.BeginCopy(plan.ID); err != nil {
			t.Fatal(err)
		}
		other := cloneBucketMigrationPlan(plan)
		other.Bucket++
		conflict(other)
		other = cloneBucketMigrationPlan(plan)
		other.SourceOwnership.FencingToken++
		conflict(other)
		other = cloneBucketMigrationPlan(plan)
		other.TargetOwnership.TopologyFingerprint = "different"
		conflict(other)
		for _, source := range []bool{true, false} {
			other = cloneBucketMigrationPlan(plan)
			owner := &other.TargetOwnership
			if source {
				owner = &other.SourceOwnership
			}
			if owner.Replicas == nil {
				owner.Replicas = []string{}
			} else {
				owner.Replicas[0], owner.Replicas[1] = owner.Replicas[1], owner.Replicas[0]
			}
			conflict(other)
		}
		var got BucketMigrationStatus
		allocs := testing.AllocsPerRun(100, func() {
			got, err = c.Start(plan)
			if err != nil {
				t.Fatal(err)
			}
		})
		want := BucketMigrationStatus{Plan: plan, Phase: BucketMigrationCopying}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("retry = %#v, want %#v", got, want)
		}
		if budget == 2 {
			got.Plan.SourceOwnership.Replicas[0] = "changed"
			got.Plan.TargetOwnership.Replicas[0] = "changed"
			if saved, err := c.Status(plan.ID); err != nil || !reflect.DeepEqual(saved, want) {
				t.Fatalf("retry changed stored status: %#v, %v", saved, err)
			}
		}
		if allocs > float64(budget) {
			t.Errorf("%s retry allocated %v, want at most %d", plan.ID, allocs, budget)
		}
	}
}

func TestTU14MigrationIDs(t *testing.T) {
	for _, count := range []uint32{1024, ^uint32(0)} {
		first := count - 1024
		current := tu14Topology([]TopologyBucketRange{{Start: 0, End: count - 1, Shard: 1}}, 1)
		target := tu14Topology([]TopologyBucketRange{{Start: first, End: count - 1, Shard: 2}}, 2)
		if first != 0 {
			target.BucketRanges = append(target.BucketRanges, TopologyBucketRange{Start: 0, End: first - 1, Shard: 1})
		}
		current.BucketCount, target.BucketCount = count, count
		plans, err := PlanBucketMigrations(current, target)
		if err != nil || len(plans) != 1024 {
			t.Fatalf("count %d: got %d plans, err %v", count, len(plans), err)
		}
		from, to := current.Fingerprint(), target.Fingerprint()
		for i, plan := range plans {
			bucket := first + uint32(i)
			want := fmt.Sprintf("bucket-%d-%s-%s", bucket, from, to)
			if plan.Bucket != bucket || plan.ID != want || plan.Kind != BucketMigrationMove ||
				plan.SourceOwnership.TopologyFingerprint != from || plan.TargetOwnership.TopologyFingerprint != to {
				t.Fatalf("want %s, got %#v", want, plan)
			}
		}
	}
}

func TestTU14LargeMoveAllocations(t *testing.T) {
	const count = 1024
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: count - 1, Shard: 1}}, 1)
	target := tu14Topology([]TopologyBucketRange{{Start: 0, End: count - 1, Shard: 2}}, 2)
	current.BucketCount, target.BucketCount = count, count
	got := testing.AllocsPerRun(10, func() {
		plans, err := PlanBucketMigrations(current, target)
		if err != nil || len(plans) != count {
			t.Fatalf("got %d plans, err %v", len(plans), err)
		}
	})
	// One ID and two independent replica slices per plan, plus setup and storage.
	if got > 3*count+13 {
		t.Fatalf("large move allocated %v, want at most %d", got, 3*count+13)
	}
}

func TestTU14SparseAndMixedMoves(t *testing.T) {
	const count = 65536
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: count - 1, Shard: 1}}, 1)
	current.BucketCount = count
	for _, size := range []uint32{0, 1024, 4097} {
		target := tu14Topology([]TopologyBucketRange{
			{Start: 0, End: 0, Shard: 2},
			{Start: 1, End: count - size - 1, Shard: 1},
		}, 2)
		if size > 0 {
			target.BucketRanges = append(target.BucketRanges, TopologyBucketRange{Start: count - size, End: count - 1, Shard: 2})
		}
		target.BucketCount = count
		var plans []BucketMigrationPlan
		got := testing.AllocsPerRun(10, func() {
			var err error
			plans, err = PlanBucketMigrations(current, target)
			if err != nil || len(plans) != int(size)+1 {
				t.Fatalf("tail %d: got %d plans, err %v", size, len(plans), err)
			}
		})
		for i, plan := range plans {
			want := uint32(0)
			if i > 0 {
				want = count - size + uint32(i-1)
			}
			if plan.Bucket != want || plan.SourceOwnership.Replicas[0] != "node-b" || plan.TargetOwnership.Replicas[0] != "node-d" {
				t.Fatalf("plan %d: %#v", i, plan)
			}
			plan.SourceOwnership.Replicas[0], plan.TargetOwnership.Replicas[0] = "changed", "changed"
		}
		if size == 0 && cap(plans) != 1 {
			t.Fatalf("one move reserved %d plans", cap(plans))
		}
		if got > float64(3*len(plans)+15) {
			t.Errorf("tail %d: %v allocations, capacity %d", size, got, cap(plans))
		}
	}
}

func TestTU14PlanRangeIntersections(t *testing.T) {
	layouts := [][]TopologyBucketRange{
		nil,
		{{Start: 0, End: 3, Shard: 1}},
		{{Start: 2, End: 3, Shard: 2}, {Start: 0, End: 1, Shard: 1}},
		{{Start: 0, End: 0, Shard: 2}, {Start: 1, End: 2, Shard: 1}, {Start: 3, End: 3, Shard: 2}},
	}
	for i, from := range layouts {
		for j, to := range layouts {
			current, target := tu14Topology(from, 1), tu14Topology(to, 2)
			if i == j {
				target.Shards[0].Replicas = nil
			}
			got, err := PlanBucketMigrations(current, target)
			if err != nil {
				t.Fatal(err)
			}
			a, err := Normalize(current)
			if err != nil {
				t.Fatal(err)
			}
			b, err := Normalize(target)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]BucketMigrationPlan, 0)
			for bucket := uint32(0); bucket < a.BucketCount; bucket++ {
				left, _ := a.shardForBucket(bucket, a.Shards)
				right, _ := b.shardForBucket(bucket, b.Shards)
				if reflect.DeepEqual(left, right) {
					continue
				}
				kind := BucketMigrationMove
				if left.ID == right.ID {
					kind = BucketMigrationBackup
				}
				want = append(want, BucketMigrationPlan{
					ID:              fmt.Sprintf("bucket-%d-%s-%s", bucket, fingerprintNormalized(a), fingerprintNormalized(b)),
					Kind:            kind,
					Bucket:          bucket,
					SourceOwnership: ownershipSnapshot(a, left),
					TargetOwnership: ownershipSnapshot(b, right),
				})
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("layouts %d -> %d: got %#v, want %#v", i, j, got, want)
			}
			for k := range got {
				if !reflect.DeepEqual(got[k], want[k]) {
					t.Fatalf("layout %d -> %d: shared replica storage at plan %d", i, j, k)
				}
				for _, owners := range []PartitionOwnership{got[k].SourceOwnership, got[k].TargetOwnership} {
					if len(owners.Replicas) != 0 {
						owners.Replicas[0] = "mutated"
					}
				}
			}
		}
	}
}

func TestTU14UnchangedPlanAllocations(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: 3, Shard: 1}}, 1)
	target := tu14Topology([]TopologyBucketRange{{Start: 0, End: 1, Shard: 1}, {Start: 2, End: 3, Shard: 1}}, 2)
	current.BucketCount, target.BucketCount = 65536, 65536
	current.BucketRanges[0].End, target.BucketRanges[1].End = 65535, 65535
	base := testing.AllocsPerRun(100, func() {
		_, _ = Normalize(current)
		_, _ = Normalize(target)
	})
	got := testing.AllocsPerRun(100, func() {
		plans, err := PlanBucketMigrations(current, target)
		if err != nil || plans == nil || len(plans) != 0 {
			t.Fatalf("expected empty plan, got %v, %v", plans, err)
		}
	})
	if got > base {
		t.Fatalf("unchanged plan allocated %v, want normalization only (%v)", got, base)
	}
}

func TestTU14PlansChangedBucketsWithBackupOwnership(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: 1, Shard: 1}, {Start: 2, End: 3, Shard: 2}}, 1)
	target := tu14Topology([]TopologyBucketRange{{Start: 0, End: 0, Shard: 1}, {Start: 1, End: 3, Shard: 2}}, 2)

	plans, err := PlanBucketMigrations(current, target)
	if err != nil {
		t.Fatalf("PlanBucketMigrations() error = %v", err)
	}
	if len(plans) != 1 || plans[0].Bucket != 1 {
		t.Fatalf("plans = %#v, want one plan for bucket 1", plans)
	}
	plan := plans[0]
	if plan.Kind != BucketMigrationMove || plan.SourceOwnership.Primary != "node-a" || plan.TargetOwnership.Primary != "node-c" {
		t.Fatalf("plan ownership = %#v, want node-a -> node-c move", plan)
	}
	if !reflect.DeepEqual(plan.TargetOwnership.Replicas, []string{"node-d"}) {
		t.Fatalf("target backups = %#v, want node-d", plan.TargetOwnership.Replicas)
	}
	repeated, err := PlanBucketMigrations(current, target)
	if err != nil || !reflect.DeepEqual(plans, repeated) {
		t.Fatalf("repeated plans = %#v/%v, want deterministic %#v", repeated, err, plans)
	}
}

func TestTU14MigrationLifecycleFencesCutoverAndResumes(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: 1, Shard: 1}, {Start: 2, End: 3, Shard: 2}}, 1)
	target := tu14Topology([]TopologyBucketRange{{Start: 0, End: 0, Shard: 1}, {Start: 1, End: 3, Shard: 2}}, 2)
	plans, err := PlanBucketMigrations(current, target)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := NewBucketMigrationCoordinator(BucketMigrationCoordinatorOptions{MaxMigrations: 2})
	if err != nil {
		t.Fatal(err)
	}
	status, err := coordinator.Start(plans[0])
	if err != nil || status.Phase != BucketMigrationPlanned {
		t.Fatalf("Start() = %#v/%v, want planned", status, err)
	}
	if _, err := coordinator.Start(plans[0]); err != nil {
		t.Fatalf("idempotent Start() error = %v", err)
	}
	if err := coordinator.BeginCopy(plans[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.RecordCopy(plans[0].ID, 10, 1000); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.RecordCopy(plans[0].ID, ^uint64(0), 0); !errors.Is(err, ErrBucketMigrationProgressInvalid) {
		t.Fatalf("overflow RecordCopy() error = %v, want progress error", err)
	}
	if err := coordinator.MarkCaughtUp(plans[0].ID, 7, 6); !errors.Is(err, ErrBucketMigrationNotCaughtUp) {
		t.Fatalf("lagging MarkCaughtUp() error = %v, want not caught up", err)
	}
	if err := coordinator.MarkCaughtUp(plans[0].ID, 7, 7); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.MarkCutoverReady(plans[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.CompleteCutover(plans[0].ID, current); !errors.Is(err, ErrBucketMigrationTopologyMismatch) {
		t.Fatalf("stale CompleteCutover() error = %v, want topology mismatch", err)
	}
	if err := coordinator.CompleteCutover(plans[0].ID, target); err != nil {
		t.Fatal(err)
	}
	status, err = coordinator.Status(plans[0].ID)
	if err != nil || status.Phase != BucketMigrationCompleted || status.CopiedRecords != 10 || status.CopiedBytes != 1000 {
		t.Fatalf("completed status = %#v/%v", status, err)
	}

	secondPlan := plans[0]
	secondPlan.ID += "-resume"
	if _, err := coordinator.Start(secondPlan); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.BeginCopy(secondPlan.ID); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Abort(secondPlan.ID); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Resume(secondPlan.ID); err != nil {
		t.Fatal(err)
	}
	resumed, err := coordinator.Status(secondPlan.ID)
	if err != nil || resumed.Phase != BucketMigrationCopying {
		t.Fatalf("resumed status = %#v/%v, want copying", resumed, err)
	}
}

func TestTU14CutoverValidatesSelectedShard(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: 1, Shard: 1}, {Start: 2, End: 3, Shard: 2}}, 1)
	target := tu14Topology([]TopologyBucketRange{{Start: 0, End: 0, Shard: 1}, {Start: 1, End: 3, Shard: 2}}, 2)
	plans, err := PlanBucketMigrations(current, target)
	if err != nil || len(plans) != 1 {
		t.Fatalf("plans = %v, err = %v", plans, err)
	}
	c, err := NewBucketMigrationCoordinator(BucketMigrationCoordinatorOptions{MaxMigrations: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Start(plans[0]); err != nil {
		t.Fatal(err)
	}
	id := plans[0].ID
	if err := c.CompleteCutover(id, target); err != ErrBucketMigrationPhase {
		t.Fatalf("early cutover = %v", err)
	}
	// Isolate each metadata check without changing the target fingerprint.
	status := &c.migrations[id].status
	status.Phase = BucketMigrationCutover
	for name, change := range map[string]func(*PartitionOwnership){
		"primary":     func(o *PartitionOwnership) { o.Primary = "node-a" },
		"replica":     func(o *PartitionOwnership) { o.Replicas[0] = "node-b" },
		"fence":       func(o *PartitionOwnership) { o.FencingToken++ },
		"fingerprint": func(o *PartitionOwnership) { o.TopologyFingerprint = "stale" },
	} {
		change(&status.Plan.TargetOwnership)
		before := cloneBucketMigrationStatus(*status)
		if err := c.CompleteCutover(id, target); err != ErrBucketMigrationTopologyMismatch || !reflect.DeepEqual(before, *status) {
			t.Fatalf("%s mismatch changed status or returned unexpected error: %v", name, err)
		}
		status.Plan = cloneBucketMigrationPlan(plans[0])
	}
	base := testing.AllocsPerRun(100, func() {
		if _, err := Normalize(target); err != nil {
			t.Fatal(err)
		}
	})
	got := testing.AllocsPerRun(100, func() {
		status.Phase = BucketMigrationCutover
		if err := c.CompleteCutover(id, target); err != nil {
			t.Fatal(err)
		}
	})
	if got > base+1 {
		t.Fatalf("cutover allocations = %v, want normalization (%v) plus at most one fingerprint", got, base)
	}
}

func tu14Topology(ranges []TopologyBucketRange, fencing uint64) ClusterTopology {
	return ClusterTopology{
		Version:      Version,
		Mode:         TopologyModeSharded,
		BucketCount:  4,
		BucketRanges: ranges,
		FencingToken: fencing,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "a"},
			{ID: "node-b", Address: "b"},
			{ID: "node-c", Address: "c"},
			{ID: "node-d", Address: "d"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-a", Replicas: []string{"node-b"}},
			{ID: 2, Primary: "node-c", Replicas: []string{"node-d"}},
		},
	}
}
