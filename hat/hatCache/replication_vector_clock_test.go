package hatCache

import (
	"maps"
	"reflect"
	"testing"
)

func TestReplicationVectorClockGeneration(t *testing.T) {
	a, b := replicationRoutingBenchmarkTopology(2), replicationRoutingBenchmarkTopology(3)
	b.Self = "node-002"
	store, err := NewTopologyStore(a)
	if err != nil {
		t.Fatal(err)
	}
	r := &HTTPReplicator{topology: store, queue: make(chan replicationJob)}
	r.queueStats.SourceSequence = 12
	r.queueStats.LastAcknowledgedSequenceByTarget = map[string]uint64{"node-001": 7, "removed": 4}
	wantA := map[string]uint64{"node-000": 12, "node-001": 7, "removed": 4}
	wantB := map[string]uint64{"node-000": 0, "node-001": 7, "node-002": 12, "removed": 4}
	held := r.LastResult().Queue.VectorClock
	if err := store.Set(b); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(held, wantA) || !maps.Equal(r.LastResult().Queue.VectorClock, wantB) {
		t.Fatal("clock did not retain its topology generation")
	}
	done := make(chan error, 1)
	go func() {
		for i := range 500 {
			next := a
			if i%2 != 0 {
				next = b
			}
			if err := store.Set(next); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for range 500 {
		clock := r.LastResult().Queue.VectorClock
		if !maps.Equal(clock, wantA) && !maps.Equal(clock, wantB) {
			t.Errorf("mixed topology generations: %v", clock)
			break
		}
		clear(clock)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(held, wantA) || !maps.Equal(r.LastResult().Queue.VectorClock, wantB) {
		t.Fatal("caller mutation escaped the returned clock")
	}
}

func TestReplicationVectorClockAllocations(t *testing.T) {
	for _, size := range []int{2, 16, 64} {
		for _, mode := range []string{TopologyModeFullReplica, TopologyModeSharded} {
			topology := replicationRoutingBenchmarkTopology(size)
			topology.Mode = mode
			if mode == TopologyModeFullReplica {
				topology.Shards = nil
			}
			store, err := NewTopologyStore(topology)
			if err != nil {
				t.Fatal(err)
			}
			r := &HTTPReplicator{topology: store}
			stats := ReplicationQueueStats{SourceSequence: 12, LastAcknowledgedSequenceByTarget: map[string]uint64{"node-000": 15, "node-001": 7}}
			var clock map[string]uint64
			control := testing.AllocsPerRun(100, func() {
				clock = make(map[string]uint64, size+3)
				for _, node := range topology.Nodes {
					clock[node.ID] = 0
				}
				clock["node-000"], clock["node-001"] = 15, 7
			})
			want := clock
			got := testing.AllocsPerRun(100, func() {
				clock = r.replicationVectorClockLocked(stats)
			})
			if !maps.Equal(clock, want) {
				t.Fatalf("%s/%d: unexpected clock %v", mode, size, clock)
			}
			if got > control {
				t.Errorf("%s/%d: %.0f allocations, map alone %.0f", mode, size, got, control)
			}
		}
	}
}

var benchmarkReplicationVectorClockSink map[string]uint64

func BenchmarkReplicationVectorClockSnapshot(b *testing.B) {
	topology := ClusterTopology{Version: clusterTopologyVersion, Mode: TopologyModeFullReplica}
	for index := 0; index < 16; index++ {
		node := "node-" + string(rune('a'+index))
		topology.Nodes = append(topology.Nodes, TopologyNode{ID: node, Address: "http://" + node})
	}
	store, err := NewTopologyStore(topology)
	if err != nil {
		b.Fatalf("NewTopologyStore() error = %v", err)
	}
	replicator := &HTTPReplicator{
		self:     "node-a",
		topology: store,
		queueStats: ReplicationQueueStats{
			SourceSequence:                   100,
			LastAcknowledgedSequenceByTarget: map[string]uint64{"node-b": 97, "node-c": 88},
		},
	}
	stats := replicator.queueStats
	b.ReportAllocs()
	for index := 0; index < b.N; index++ {
		benchmarkReplicationVectorClockSink = replicator.replicationVectorClockLocked(stats)
	}
}

func BenchmarkReplicationQueueStatsCloneControl(b *testing.B) {
	stats := ReplicationQueueStats{
		SourceSequence:                   100,
		LastAcknowledgedSequenceByTarget: map[string]uint64{"node-b": 97, "node-c": 88},
	}
	b.ReportAllocs()
	for index := 0; index < b.N; index++ {
		benchmarkReplicationVectorClockSink = cloneReplicationQueueStats(stats).LastAcknowledgedSequenceByTarget
	}
}

func TestReplicationQueueStatsExposeVectorClockForEveryReplica(t *testing.T) {
	topology, err := NewTopologyStore(ClusterTopology{
		Version: clusterTopologyVersion,
		Mode:    TopologyModeFullReplica,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a"},
			{ID: "node-b", Address: "http://node-b"},
			{ID: "node-c", Address: "http://node-c"},
		},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	replicator := &HTTPReplicator{
		self:     "node-a",
		topology: topology,
		queue:    make(chan replicationJob, 1),
		queueStats: ReplicationQueueStats{
			Enabled:                          true,
			SourceSequence:                   12,
			LastAcknowledgedSequenceByTarget: map[string]uint64{"node-b": 7},
		},
	}

	result := replicator.LastResult()
	if result.Queue == nil {
		t.Fatal("LastResult().Queue = nil, want queue statistics")
	}
	stats := *result.Queue
	want := map[string]uint64{"node-a": 12, "node-b": 7, "node-c": 0}
	if !reflect.DeepEqual(stats.VectorClock, want) {
		t.Fatalf("VectorClock = %#v, want %#v", stats.VectorClock, want)
	}
	stats.VectorClock["node-a"] = 99
	if got := replicator.LastResult().Queue.VectorClock["node-a"]; got != 12 {
		t.Fatalf("VectorClock exposed internal state: got node-a=%d, want 12", got)
	}
}
