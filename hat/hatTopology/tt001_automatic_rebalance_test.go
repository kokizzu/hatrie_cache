package hatTopology

import (
	"errors"
	"reflect"
	"testing"
)

func TestTT001PrimaryAssignmentOrder(t *testing.T) {
	nodes := []TopologyNode{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	for _, tc := range []struct {
		name    string
		ids     [4]uint32
		weights map[uint32]uint32
		want    map[uint32]string
		budget  float64
	}{
		{"descending", [4]uint32{1, 2, 3, 4}, map[uint32]uint32{1: 4, 2: 3, 3: 2, 4: 1}, map[uint32]string{1: "a", 2: "b", 3: "c", 4: "c"}, 2},
		{"mixed", [4]uint32{1, 2, 3, 4}, map[uint32]uint32{1: 1, 2: 3, 3: 4, 4: 2}, map[uint32]string{1: "c", 2: "b", 3: "a", 4: "c"}, 3},
		{"ties", [4]uint32{4, 2, 1, 3}, map[uint32]uint32{1: 2, 2: 2, 3: 2, 4: 2}, map[uint32]string{1: "a", 2: "b", 3: "c", 4: "a"}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Evacuating z starts all three eligible nodes at zero load.
			shards := make([]TopologyShard, len(tc.ids))
			for i, id := range tc.ids {
				shards[i] = TopologyShard{ID: id, Primary: "z", Replicas: []string{"a"}}
			}
			original := cloneShards(shards)
			var got map[uint32]string
			allocs := testing.AllocsPerRun(100, func() {
				got = automaticRebalancePrimaries(shards, tc.weights, nodes)
			})
			if !reflect.DeepEqual(got, tc.want) || !reflect.DeepEqual(shards, original) {
				t.Fatalf("assignment = %v, want %v, input = %v", got, tc.want, shards)
			}
			if allocs > tc.budget {
				t.Fatalf("assignment allocated %v, want at most %v", allocs, tc.budget)
			}
		})
	}
}

func TestTT001EligibleNodes(t *testing.T) {
	nodes := []TopologyNode{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}}
	for _, tc := range []struct {
		name    string
		offline string
		include bool
		want    string
		budget  float64
	}{
		{"healthy", "", false, "abcd", 0},
		{"include", "ac", true, "abcd", 0},
		{"mixed", "ac", false, "bd", 1},
		{"all", "abcd", false, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := cloneNodes(nodes)
			for _, id := range tc.offline {
				input[id-'a'].Maintenance = true
			}
			original := cloneNodes(input)
			var got []TopologyNode
			allocs := testing.AllocsPerRun(100, func() {
				got = eligibleRebalanceNodes(input, tc.include)
			})
			if len(got) != len(tc.want) || !reflect.DeepEqual(input, original) {
				t.Fatalf("eligible = %v, input = %v", got, input)
			}
			for i, id := range tc.want {
				if got[i] != original[id-'a'] {
					t.Fatalf("node %d = %#v, want %c", i, got[i], id)
				}
			}
			if allocs > tc.budget {
				t.Fatalf("eligible nodes allocated %v, want at most %v", allocs, tc.budget)
			}
		})
	}
}

func TestTT001MaintenanceErrors(t *testing.T) {
	current := tu14Topology(nil, 1)
	current.Nodes[0].Maintenance = true
	current.Nodes[2].Maintenance = true
	check := func(want string) {
		t.Helper()
		plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{MaxPrimaryMoves: 1})
		if !errors.Is(err, ErrAutomaticBucketRebalanceInvalid) || err.Error() != ErrAutomaticBucketRebalanceInvalid.Error()+": "+want ||
			!reflect.DeepEqual(plan, AutomaticBucketRebalancePlan{}) {
			t.Fatalf("unexpected plan or error: %#v, %v", plan, err)
		}
	}
	check(`move limit prevents evacuating primary "node-c"`)
	current.Nodes[1].Maintenance = true
	current.Nodes[3].Maintenance = true
	check("no eligible primary nodes")
}

func TestTT001RebalanceReplicaOrder(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		include, offlineB, offlineZ bool
		want                        []string
	}{
		{"replacement", false, false, false, []string{"z", "d", "b"}},
		{"fallback", false, true, false, []string{"z", "d", "c"}},
		{"evacuate", false, false, true, []string{"d", "b", "c"}},
		{"include", true, true, true, []string{"z", "c", "d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := ClusterTopology{
				Version: Version, Mode: TopologyModeSharded, BucketCount: 1, FencingToken: 7,
				Nodes: []TopologyNode{
					{ID: "z", Address: "z", Maintenance: tc.offlineZ},
					{ID: "d", Address: "d"},
					{ID: "c", Address: "c", Maintenance: true},
					{ID: "b", Address: "b", Maintenance: tc.offlineB},
					{ID: "a", Address: "a"},
				},
				Shards: []TopologyShard{{ID: 1, Primary: "z", Replicas: []string{"a", "c", "d"}}},
			}
			plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{IncludeMaintenance: tc.include})
			if err != nil || plan.PrimaryMoves != 1 || len(plan.Migrations) != 1 {
				t.Fatalf("plan = %#v, err = %v", plan, err)
			}
			expected := Clone(current)
			expected.FencingToken++
			expected.Shards[0] = TopologyShard{ID: 1, Primary: "a", Replicas: tc.want}
			if !reflect.DeepEqual(plan.Target.Shards, expected.Shards) {
				t.Fatalf("target shards = %#v, want %#v", plan.Target.Shards, expected.Shards)
			}
			moves, err := PlanBucketMigrations(current, expected)
			if err != nil || !reflect.DeepEqual(plan.Migrations, moves) {
				t.Fatalf("migrations = %#v, want %#v, err = %v", plan.Migrations, moves, err)
			}
		})
	}
}

func TestTT001RebalanceMigrationNormalization(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 2, End: 3, Shard: 2}, {Start: 0, End: 1, Shard: 1}}, 7)
	current.Nodes[0].Maintenance = true
	current.Nodes[0].ID = " node-a "
	current.Shards[0].Primary = " node-a "
	current.Shards[0].Replicas = []string{"node-d", " node-b "}
	current.Shards[0], current.Shards[1] = current.Shards[1], current.Shards[0]
	original := Clone(current)
	plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
	if err != nil || len(plan.Migrations) == 0 {
		t.Fatalf("expected migrations, got %#v, %v", plan, err)
	}
	want, err := PlanBucketMigrations(current, plan.Target)
	if err != nil || !reflect.DeepEqual(plan.Migrations, want) || !reflect.DeepEqual(current, original) {
		t.Fatalf("migrations = %#v, want %#v, input = %#v, err = %v", plan.Migrations, want, current, err)
	}
	current.Shards[1].Replicas[0] = "changed"
	plan.Target.Shards[0].Replicas[0] = "changed"
	if !reflect.DeepEqual(plan.Migrations, want) {
		t.Fatal("migration snapshots changed with source or target")
	}
}

func TestTT001MigrationValidationOrder(t *testing.T) {
	valid := tu14Topology(nil, 1)
	invalid := Clone(valid)
	invalid.Shards[0].Primary = "missing"
	for _, side := range []string{"current", "target"} {
		source := valid
		if side == "current" {
			source = invalid
		}
		plans, err := PlanBucketMigrations(source, invalid)
		want := ErrBucketMigrationPlanInvalid.Error() + ": " + side + " topology: hatriecache: topology shard primary is not registered"
		if plans != nil || !errors.Is(err, ErrBucketMigrationPlanInvalid) || err.Error() != want {
			t.Fatalf("plans = %v, err = %v, want %s", plans, err, want)
		}
	}
}

func TestTT001MovedReplicaAllocations(t *testing.T) {
	current := ClusterTopology{
		Version: Version, Mode: TopologyModeSharded, BucketCount: 1, FencingToken: 7,
		Shards: []TopologyShard{{ID: 1, Primary: "z", Replicas: []string{"a", "c", "d"}}},
	}
	for id := 'a'; id <= 'z'; id++ {
		current.Nodes = append(current.Nodes, TopologyNode{ID: string(id), Address: string(id)})
	}
	got := testing.AllocsPerRun(100, func() {
		plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
		if err != nil || plan.PrimaryMoves != 1 || len(plan.Migrations) != 1 {
			t.Fatalf("expected one move, got %#v, %v", plan, err)
		}
	})
	if got > 43 {
		t.Fatalf("moved replica allocations = %v, want at most 43", got)
	}
}

func TestTT001RebalanceWeightsAndIsolation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		count  uint32
		ranges []TopologyBucketRange
		first  uint32
	}{
		{"modulo", 7, nil, 4},
		{"unused", 1, nil, 1},
		{"split", 7, []TopologyBucketRange{
			{Start: 4, End: 6, Shard: 11},
			{Start: 2, End: 3, Shard: 37},
			{Start: 0, End: 1, Shard: 11},
		}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := ClusterTopology{
				Version: Version, Mode: TopologyModeSharded, FencingToken: 8,
				BucketCount: tc.count, BucketRanges: tc.ranges,
				Nodes: []TopologyNode{{ID: "b", Address: "b"}, {ID: "a", Address: "a"}},
				Shards: []TopologyShard{
					{ID: 37, Primary: "a", Replicas: []string{"b"}},
					{ID: 11, Primary: "a", Replicas: []string{"b"}},
				},
			}
			original := Clone(current)
			plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
			if err != nil {
				t.Fatal(err)
			}
			before := map[string]uint32{"a": tc.count, "b": 0}
			after := map[string]uint32{"a": tc.count - tc.first, "b": tc.first}
			if tc.count == 1 {
				// The only loaded shard stays on a by tie-break. The empty shard moves.
				after = before
			}
			if !reflect.DeepEqual(plan.BeforePrimaryBuckets, before) || !reflect.DeepEqual(plan.AfterPrimaryBuckets, after) ||
				plan.PrimaryMoves != 1 || plan.Target.FencingToken != 9 || len(plan.Migrations) != int(after["b"]) {
				t.Fatalf("unexpected plan: %#v", plan)
			}
			plan.Target.Nodes[0].ID = "changed"
			plan.Target.Shards[0].Replicas[0] = "changed"
			plan.Target.Shards[1].Replicas[0] = "changed"
			if len(tc.ranges) != 0 {
				plan.Target.BucketRanges[0].Shard = 99
			}
			if !reflect.DeepEqual(current, original) {
				t.Fatal("target aliases the input")
			}
			for _, move := range plan.Migrations {
				if move.SourceOwnership.Replicas[0] != "b" || move.TargetOwnership.Replicas[0] != "a" {
					t.Fatal("migration ownership aliases target")
				}
			}
		})
	}
}

func TestTT001RebalanceAllocations(t *testing.T) {
	current := tu14Topology([]TopologyBucketRange{{Start: 0, End: 32767, Shard: 1}, {Start: 32768, End: 65535, Shard: 2}}, 1)
	current.BucketCount = 65536
	current.Nodes = current.Nodes[:2]
	current.Shards[1] = TopologyShard{ID: 2, Primary: "node-b", Replicas: []string{"node-a"}}
	got := testing.AllocsPerRun(100, func() {
		plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
		if err != nil || plan.PrimaryMoves != 0 || len(plan.Migrations) != 0 {
			t.Fatalf("expected stable assignment, got %#v, %v", plan, err)
		}
	})
	if got > 19 {
		t.Fatalf("rebalance allocations = %v, want at most 19", got)
	}
}

func TestTT001AutomaticBucketRebalanceBalancesShardPrimaries(t *testing.T) {
	current := ClusterTopology{
		Version:     Version,
		Mode:        TopologyModeSharded,
		BucketCount: 8,
		BucketRanges: []TopologyBucketRange{
			{Start: 0, End: 1, Shard: 1},
			{Start: 2, End: 3, Shard: 2},
			{Start: 4, End: 5, Shard: 3},
			{Start: 6, End: 7, Shard: 4},
		},
		FencingToken: 7,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "a"},
			{ID: "node-b", Address: "b"},
			{ID: "node-c", Address: "c"},
			{ID: "node-d", Address: "d"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-a", Replicas: []string{"node-b", "node-c"}},
			{ID: 2, Primary: "node-a", Replicas: []string{"node-b", "node-d"}},
			{ID: 3, Primary: "node-a", Replicas: []string{"node-c", "node-d"}},
			{ID: 4, Primary: "node-a", Replicas: []string{"node-b", "node-c"}},
		},
	}
	original := Clone(current)

	plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
	if err != nil {
		t.Fatalf("PlanAutomaticBucketRebalance() error = %v", err)
	}
	if !reflect.DeepEqual(current, original) {
		t.Fatalf("planner mutated current topology: %#v", current)
	}
	if got, want := plan.BeforePrimaryBuckets["node-a"], uint32(8); got != want {
		t.Fatalf("before node-a buckets = %d, want %d", got, want)
	}
	for _, node := range []string{"node-a", "node-b", "node-c", "node-d"} {
		if got, want := plan.AfterPrimaryBuckets[node], uint32(2); got != want {
			t.Fatalf("after %s buckets = %d, want %d", node, got, want)
		}
	}
	if got, want := plan.Target.FencingToken, current.FencingToken+1; got != want {
		t.Fatalf("target fencing token = %d, want %d", got, want)
	}
	if got, want := len(plan.Migrations), 6; got != want {
		t.Fatalf("migration count = %d, want %d", got, want)
	}
	for _, shard := range plan.Target.Shards {
		if len(shard.Replicas) != 2 {
			t.Fatalf("shard %d replica count = %d, want 2", shard.ID, len(shard.Replicas))
		}
		for _, replica := range shard.Replicas {
			if replica == shard.Primary {
				t.Fatalf("shard %d primary %q also appears in replicas %#v", shard.ID, shard.Primary, shard.Replicas)
			}
		}
	}
}

func TestTT001AutomaticBucketRebalanceHonorsMoveAndMaintenanceLimits(t *testing.T) {
	current := ClusterTopology{
		Version:     Version,
		Mode:        TopologyModeSharded,
		BucketCount: 4,
		BucketRanges: []TopologyBucketRange{
			{Start: 0, End: 1, Shard: 1},
			{Start: 2, End: 3, Shard: 2},
		},
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "a", Maintenance: true},
			{ID: "node-b", Address: "b"},
			{ID: "node-c", Address: "c"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-a", Replicas: []string{"node-b"}},
			{ID: 2, Primary: "node-b", Replicas: []string{"node-c"}},
		},
	}
	plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{MaxPrimaryMoves: 1})
	if err != nil {
		t.Fatalf("PlanAutomaticBucketRebalance() error = %v", err)
	}
	if got, want := plan.PrimaryMoves, 1; got != want {
		t.Fatalf("primary moves = %d, want %d", got, want)
	}
	for _, shard := range plan.Target.Shards {
		if shard.Primary == "node-a" {
			t.Fatalf("maintenance node remains primary on shard %d", shard.ID)
		}
	}
}

func TestTT001AutomaticBucketRebalanceRejectsInvalidTopology(t *testing.T) {
	if _, err := PlanAutomaticBucketRebalance(ClusterTopology{Mode: TopologyModeFullReplica}, AutomaticBucketRebalanceOptions{}); err == nil {
		t.Fatal("full-replica topology accepted")
	}
	if _, err := PlanAutomaticBucketRebalance(ClusterTopology{}, AutomaticBucketRebalanceOptions{MaxPrimaryMoves: -1}); err == nil {
		t.Fatal("negative move limit accepted")
	}
}

func TestTT001AutomaticBucketRebalanceDoesNotAdvanceFencingForNoop(t *testing.T) {
	current := ClusterTopology{
		Version:     Version,
		Mode:        TopologyModeSharded,
		BucketCount: 2,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "a"},
			{ID: "node-b", Address: "b"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-a", Replicas: []string{"node-b"}},
			{ID: 2, Primary: "node-b", Replicas: []string{"node-a"}},
		},
		FencingToken: 9,
	}
	plan, err := PlanAutomaticBucketRebalance(current, AutomaticBucketRebalanceOptions{})
	if err != nil {
		t.Fatalf("PlanAutomaticBucketRebalance() error = %v", err)
	}
	if plan.PrimaryMoves != 0 || len(plan.Migrations) != 0 {
		t.Fatalf("noop plan = %#v, want no moves", plan)
	}
	if plan.Target.FencingToken != current.FencingToken {
		t.Fatalf("noop target fencing token = %d, want %d", plan.Target.FencingToken, current.FencingToken)
	}
}
