package hatTopology

import (
	"reflect"
	"strings"
	"testing"
)

var partitionOwnershipBenchmarkSink PartitionOwnership

func TestOwnershipForKeyRouteParity(t *testing.T) {
	sharded := ClusterTopology{
		Nodes: []TopologyNode{{ID: "c"}, {ID: "a"}, {ID: "b"}},
		Shards: []TopologyShard{
			{ID: 7, Primary: " b ", Replicas: []string{"c", " ", "a"}},
			{ID: 2, Primary: "a"},
		},
		FencingToken: 42,
	}
	modulo := sharded
	modulo.BucketCount = 16
	ranges := modulo
	ranges.BucketRanges = []TopologyBucketRange{{Start: 8, End: 15, Shard: 2}, {End: 7, Shard: 7}}
	invalid := ranges
	invalid.BucketCount = 17
	for _, input := range []ClusterTopology{
		{}, invalid, sharded, modulo, ranges, SingleNodeTopology("a", "a"),
		{Nodes: sharded.Nodes, Self: " c ", FencingToken: 11},
	} {
		before := Clone(input)
		normalized, err := Normalize(input)
		for i := range 128 {
			key := string(rune(i))
			var want PartitionOwnership
			found := false
			if err == nil {
				if route, ok := normalized.routeForKeyControl(key); ok {
					want = PartitionOwnership{
						ShardID:             route.Shard.ID,
						Primary:             route.Shard.Primary,
						Replicas:            append([]string(nil), route.Shard.Replicas...),
						TopologyFingerprint: fingerprintControl(normalized),
						FencingToken:        normalized.FencingToken,
					}
					found = true
				}
			}
			got, ok := input.OwnershipForKey(key)
			if ok != found || !reflect.DeepEqual(got, want) || cap(got.Replicas) != cap(want.Replicas) {
				t.Fatalf("key %q: got %+v/%v, want %+v/%v", key, got, ok, want, found)
			}
			if len(got.Replicas) != 0 {
				got.Replicas[0] = "changed"
			}
		}
		if !reflect.DeepEqual(input, before) {
			t.Fatal("ownership changed input")
		}
	}
}

func TestOwnershipForKeyAllocations(t *testing.T) {
	nodes := []TopologyNode{{ID: "a"}, {ID: "b"}}
	shards := []TopologyShard{{Primary: "a", Replicas: []string{"b"}}}
	for _, tc := range []struct {
		name  string
		input ClusterTopology
		limit float64
	}{
		{"single", ClusterTopology{Nodes: nodes[:1]}, 2},
		{"full", ClusterTopology{Nodes: nodes}, 4},
		{"hash", ClusterTopology{Nodes: nodes, Shards: shards}, 5},
		{"modulo", ClusterTopology{Nodes: nodes, Shards: shards, BucketCount: 16}, 5},
		{"ranges", ClusterTopology{Nodes: nodes, Shards: shards, BucketCount: 16, BucketRanges: []TopologyBucketRange{{End: 15}}}, 6},
	} {
		want := tc.input.Fingerprint()
		cost := testing.AllocsPerRun(100, func() {
			got, ok := tc.input.OwnershipForKey("key")
			if !ok || got.TopologyFingerprint != want {
				t.Fatal("missing or incorrect ownership")
			}
		})
		if cost > tc.limit {
			t.Errorf("%s: %.0f allocations, want <=%.0f", tc.name, cost, tc.limit)
		}
	}
}

func TestPartitionOwnershipPreservesLegacyTopologyDecoding(t *testing.T) {
	topology, err := DecodeJSON(strings.NewReader(`{"version":1,"mode":"sharded","nodes":[{"id":"node-a","address":"a"}],"shards":[{"id":0,"primary":"node-a"}]}`))
	if err != nil {
		t.Fatalf("DecodeJSON() error = %v", err)
	}
	ownership, ok := topology.OwnershipForShard(0)
	if !ok || ownership.Primary != "node-a" || ownership.TopologyFingerprint == "" {
		t.Fatalf("legacy ownership = %#v/%v", ownership, ok)
	}
}

func TestPartitionOwnershipForShardAndKey(t *testing.T) {
	topology := ClusterTopology{
		Version:      Version,
		Mode:         TopologyModeSharded,
		BucketCount:  16,
		FencingToken: 42,
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "a"},
			{ID: "node-b", Address: "b"},
		},
		Shards:       []TopologyShard{{ID: 7, Primary: "node-a", Replicas: []string{"node-b"}}},
		BucketRanges: []TopologyBucketRange{{Start: 0, End: 15, Shard: 7}},
	}

	ownership, ok := topology.OwnershipForShard(7)
	if !ok {
		t.Fatal("OwnershipForShard() did not find the shard")
	}
	if ownership.ShardID != 7 || ownership.Primary != "node-a" || ownership.FencingToken != 42 {
		t.Fatalf("ownership = %#v, want shard 7/node-a/token 42", ownership)
	}
	if ownership.TopologyFingerprint != topology.Fingerprint() {
		t.Fatalf("ownership fingerprint = %q, want %q", ownership.TopologyFingerprint, topology.Fingerprint())
	}
	if got := ownership.Owners(); !reflect.DeepEqual(got, []string{"node-a", "node-b"}) {
		t.Fatalf("Owners() = %#v", got)
	}
	if !ownership.IsPrimary("node-a") || ownership.IsPrimary("node-b") || !ownership.IsOwner("node-b") {
		t.Fatalf("owner predicates are incorrect: %#v", ownership)
	}

	byKey, ok := topology.OwnershipForKey("any-key")
	if !ok || byKey.ShardID != ownership.ShardID || byKey.TopologyFingerprint != ownership.TopologyFingerprint {
		t.Fatalf("OwnershipForKey() = %#v/%v, want %#v/true", byKey, ok, ownership)
	}

	owners := ownership.Owners()
	owners[0] = "mutated"
	if ownership.Primary != "node-a" {
		t.Fatalf("Owners() exposed mutable primary backing: %#v", ownership)
	}
}

func TestPartitionOwnershipForFullReplica(t *testing.T) {
	topology := ClusterTopology{
		Version: Version, Mode: TopologyModeFullReplica, Self: "node-b", FencingToken: 9,
		Nodes: []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
	}

	ownership, ok := topology.OwnershipForShard(0)
	if !ok || ownership.Primary != "node-b" || !reflect.DeepEqual(ownership.Replicas, []string{"node-a"}) {
		t.Fatalf("full replica ownership = %#v/%v", ownership, ok)
	}
	if _, ok := topology.OwnershipForShard(1); ok {
		t.Fatal("full replica topology returned ownership for a non-existent shard")
	}
}

func TestPartitionOwnershipValidatesSnapshotAndWrite(t *testing.T) {
	topology := ClusterTopology{
		Version: Version, Mode: TopologyModeSharded, FencingToken: 42,
		Nodes:  []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards: []TopologyShard{{ID: 3, Primary: "node-a", Replicas: []string{"node-b"}}},
	}
	ownership, ok := topology.OwnershipForShard(3)
	if !ok {
		t.Fatal("OwnershipForShard() did not find the shard")
	}
	if err := topology.ValidatePartitionOwnership(ownership); err != nil {
		t.Fatalf("ValidatePartitionOwnership() error = %v", err)
	}
	if err := topology.ValidatePartitionWrite(ownership, "node-a", 42); err != nil {
		t.Fatalf("ValidatePartitionWrite() error = %v", err)
	}

	cases := []struct {
		name       string
		ownership  PartitionOwnership
		nodeID     string
		fenceToken uint64
	}{
		{name: "stale fence", ownership: ownership, nodeID: "node-a", fenceToken: 41},
		{name: "replica write", ownership: ownership, nodeID: "node-b", fenceToken: 42},
		{name: "stale snapshot", ownership: func() PartitionOwnership {
			stale := ownership
			stale.TopologyFingerprint = "stale"
			return stale
		}(), nodeID: "node-a", fenceToken: 42},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := topology.ValidatePartitionWrite(tc.ownership, tc.nodeID, tc.fenceToken); err == nil {
				t.Fatalf("ValidatePartitionWrite() accepted invalid %s", tc.name)
			}
		})
	}
}

func BenchmarkPartitionOwnershipForShard(b *testing.B) {
	topology := ClusterTopology{
		Version:      Version,
		Mode:         TopologyModeSharded,
		FencingToken: 42,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 3, Primary: "node-a", Replicas: []string{"node-b"}}},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		ownership, ok := topology.OwnershipForShard(3)
		if !ok {
			b.Fatal("OwnershipForShard() did not find the shard")
		}
		partitionOwnershipBenchmarkSink = ownership
	}
}
