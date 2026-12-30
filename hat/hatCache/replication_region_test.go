package hatCache

import (
	"reflect"
	"testing"
	"time"
)

func regionStatusTopology(size int) ClusterTopology {
	topology := replicationRoutingBenchmarkTopology(size)
	for i := range topology.Nodes {
		topology.Nodes[i].Region = "local"
	}
	topology.Nodes[1].Region = "west"
	topology.Nodes[2].Region = "east"
	topology.Nodes[3].Region = "west"
	return topology
}

func TestReplicationRegionStatusGeneration(t *testing.T) {
	a, b := regionStatusTopology(4), regionStatusTopology(4)
	b.Nodes[1].Region, b.Nodes[3].Region = "north", "local"
	store, err := NewTopologyStore(a)
	if err != nil {
		t.Fatal(err)
	}
	r := &HTTPReplicator{topology: store, self: "node-000"}
	r.regionPolicy = ReplicationRegionPolicy{LocalRegion: "local", RequiredRemoteRegions: []string{" west ", "north"}, MaxRPOLagSequences: 4}
	r.queueStats.SourceSequence = 10
	r.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{"node-001": 12, "node-003": 6}
	wantA := ReplicationRegionStatus{
		Configured: true, LocalRegion: "local", RequiredRemoteRegions: []string{"north", "west"},
		AvailableRemoteRegions: []string{"east", "west"}, MissingRemoteRegions: []string{"north"},
		RemoteTargetsByRegion:  map[string][]string{"east": {"node-002"}, "west": {"node-001", "node-003"}},
		ReplicationLagByTarget: map[string]uint64{"node-001": 0, "node-003": 4},
		MaxRPOLagSequences:     4, CurrentMaxRPOLagSequences: 4,
	}
	wantB := wantA
	wantB.AvailableRemoteRegions = []string{"east", "north"}
	wantB.MissingRemoteRegions = []string{"west"}
	wantB.RemoteTargetsByRegion = map[string][]string{"east": {"node-002"}, "north": {"node-001"}}
	wantB.ReplicationLagByTarget = map[string]uint64{"node-001": 0}
	wantB.CurrentMaxRPOLagSequences = 0
	held := r.RegionReplicationStatus()
	done := make(chan error, 1)
	go func() {
		for i := range 200 {
			next := a
			if i%2 != 0 {
				next = b
			}
			if err := store.Set(next); err != nil {
				done <- err
				return
			}
			// Keep the same lags across updates. A split read can change them.
			source := uint64(10 + (i+1)%2)
			r.mu.Lock()
			r.queueStats.SourceSequence = source
			r.queueStats.LastAcknowledgedSequenceByTarget["node-001"] = source + 2
			r.queueStats.LastAcknowledgedSequenceByTarget["node-003"] = source - 4
			r.mu.Unlock()
		}
		done <- nil
	}()
	for range 200 {
		got := r.RegionReplicationStatus()
		if !reflect.DeepEqual(got, wantA) && !reflect.DeepEqual(got, wantB) {
			t.Errorf("unexpected generation: %+v", got)
			break
		}
		got.RemoteTargetsByRegion["east"][0] = "changed"
		got.RequiredRemoteRegions[0] = "changed"
		clear(got.ReplicationLagByTarget)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(held, wantA) || !reflect.DeepEqual(r.RegionReplicationStatus(), wantB) {
		t.Fatal("returned status shares mutable state")
	}
	r.regionPolicy.RequiredRemoteRegions = nil
	all := r.RegionReplicationStatus()
	if all.RequiredRemoteRegions != nil || all.CurrentMaxRPOLagSequences != 10 || all.ReplicationLagByTarget["node-002"] != 10 || all.RPOWithinBudget {
		t.Fatalf("wrong unrestricted region coverage: %+v", all)
	}
}

func TestReplicationRegionStatusAllocations(t *testing.T) {
	for _, size := range []int{4, 16, 64} {
		topology := regionStatusTopology(size)
		for _, mode := range []string{TopologyModeSharded, TopologyModeFullReplica} {
			topology.Mode = mode
			if mode == TopologyModeFullReplica {
				topology.Shards = nil
			}
			store, err := NewTopologyStore(topology)
			if err != nil {
				t.Fatal(err)
			}
			r := &HTTPReplicator{topology: store, regionPolicy: ReplicationRegionPolicy{LocalRegion: "local"}}
			r.queueStats.SourceSequence = 10
			r.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{"node-001": 7}
			cost := testing.AllocsPerRun(100, func() {
				status := r.RegionReplicationStatus()
				if len(status.ReplicationLagByTarget) != 3 || status.ReplicationLagByTarget["node-001"] != 3 {
					t.Fatal("wrong remote lag")
				}
			})
			if cost > 10 {
				t.Errorf("%s/%d: %.0f allocations for three remote targets, want at most 10", mode, size, cost)
			}
		}
	}
}

func TestReplicationRegionPolicyReportsRemoteRPOStatus(t *testing.T) {
	topology, err := NewTopologyStore(ClusterTopology{
		Version: clusterTopologyVersion,
		Mode:    TopologyModeFullReplica,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a", Region: "asia"},
			{ID: "node-b", Address: "http://node-b", Region: "europe"},
		},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	policy := ReplicationRegionPolicy{
		LocalRegion:           "asia",
		RequiredRemoteRegions: []string{"europe", "us"},
		MaxRPOLagSequences:    1,
		MaxRTO:                5 * time.Second,
	}
	if err := policy.Validate(); err != nil {
		t.Fatalf("ReplicationRegionPolicy.Validate() error = %v", err)
	}
	replicator := NewHTTPReplicator(HTTPReplicatorOptions{
		Self:                    "node-a",
		Topology:                topology,
		ReplicationRegionPolicy: policy,
	})
	t.Cleanup(replicator.Close)
	replicator.mu.Lock()
	replicator.queueStats.SourceSequence = 3
	replicator.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{"node-b": 1}
	replicator.refreshReplicationLagLocked()
	replicator.mu.Unlock()

	status := replicator.RegionReplicationStatus()
	if !status.Configured {
		t.Fatal("RegionReplicationStatus().Configured = false, want true")
	}
	if got := status.CurrentMaxRPOLagSequences; got != 2 {
		t.Fatalf("CurrentMaxRPOLagSequences = %d, want 2", got)
	}
	if status.RPOWithinBudget {
		t.Fatal("RPOWithinBudget = true, want false")
	}
	if len(status.MissingRemoteRegions) != 1 || status.MissingRemoteRegions[0] != "us" {
		t.Fatalf("MissingRemoteRegions = %#v, want [us]", status.MissingRemoteRegions)
	}
}

func TestReplicationRegionPolicyValidatesRecoveryDuration(t *testing.T) {
	policy := ReplicationRegionPolicy{LocalRegion: "asia", MaxRTO: 5 * time.Second}
	if err := policy.ValidateRecoveryDuration(5 * time.Second); err != nil {
		t.Fatalf("ValidateRecoveryDuration(within budget) error = %v", err)
	}
	if err := policy.ValidateRecoveryDuration(5*time.Second + time.Nanosecond); err == nil {
		t.Fatal("ValidateRecoveryDuration(over budget) error = nil")
	}
}

func TestReplicationRegionTopologyGRPCRoundTrip(t *testing.T) {
	original := TopologyNode{
		ID:      "node-b",
		Address: "http://node-b",
		Region:  "europe",
	}
	roundTrip := topologyNodeFromProto(grpcTopologyNode(original))
	if roundTrip.Region != original.Region {
		t.Fatalf("round-trip region = %q, want %q", roundTrip.Region, original.Region)
	}
}
