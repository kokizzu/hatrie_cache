package hatCache

import (
	"reflect"
	"slices"
	"strconv"
	"testing"
)

var topologyStorePartitionOwnershipBenchmarkSink PartitionOwnership

func TestTopologyStoreFullOwnership(t *testing.T) {
	for _, size := range []int{1, 2, 3, 8, 16, 17, 32, 64, 65, 128, 257} {
		topology := replicationRoutingBenchmarkTopology(size)
		topology.Mode, topology.Shards = TopologyModeFullReplica, nil
		topology.FencingToken = 17
		for _, primary := range []string{"", topology.Nodes[size/2].ID, topology.Nodes[size-1].ID} {
			topology.Self = primary
			store, err := NewTopologyStore(topology)
			if err != nil {
				t.Fatal(err)
			}
			want, ok := topology.OwnershipForShard(0)
			if !ok {
				t.Fatal("missing reference ownership")
			}
			if _, ok := store.OwnershipForShard(1); ok {
				t.Fatal("full replicas must reject nonzero shard IDs")
			}
			for range 2 {
				a, byShard := store.OwnershipForShard(0)
				b, byKey := store.OwnershipForKey("key")
				if !byShard || !byKey || !reflect.DeepEqual(a, want) || !reflect.DeepEqual(b, want) ||
					cap(a.Replicas) != cap(want.Replicas) || cap(b.Replicas) != cap(want.Replicas) {
					t.Fatalf("size %d primary %q: snapshot or capacity changed", size, primary)
				}
				if size > 1 {
					a.Replicas[0] = "edited"
					if b.Replicas[0] != want.Replicas[0] {
						t.Fatal("snapshots share replica storage")
					}
					b.Replicas[0] = "changed"
				}
			}
			if primary != "" {
				continue
			}
			cost := testing.AllocsPerRun(100, func() {
				topologyStorePartitionOwnershipBenchmarkSink, _ = store.OwnershipForShard(0)
			})
			limit := 1.0
			if raceEnabled {
				// Instrumented Grow can allocate a temporary zeroed slice.
				limit = testing.AllocsPerRun(100, func() {
					topologyStorePartitionOwnershipBenchmarkSink.Replicas = slices.Grow([]string(nil), size-1)
				})
			}
			if cost > limit || size == 1 && cost != 0 {
				t.Errorf("%d nodes: %.0f allocations, want only the returned list", size, cost)
			}
		}
	}
}

func TestTopologyStoreOwnershipValidationParity(t *testing.T) {
	check := func(got, want error) {
		t.Helper()
		if (got == nil) != (want == nil) || got != nil && got.Error() != want.Error() {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	for _, mode := range []string{"sharded", "full", "fallback", "single"} {
		topology := replicationRoutingBenchmarkTopology(16)
		topology.FencingToken = 17
		if mode != "sharded" {
			topology.Mode, topology.Shards = TopologyModeFullReplica, nil
			switch mode {
			case "full":
				topology.Self = topology.Nodes[7].ID
			case "fallback":
				topology.Self = ""
			case "single":
				topology.Nodes = topology.Nodes[:1]
			}
		}
		store, err := NewTopologyStore(topology)
		if err != nil {
			t.Fatal(err)
		}
		ref := store.Get()
		valid, ok := ref.OwnershipForKey("key")
		if !ok {
			t.Fatal("missing reference ownership")
		}
		for mask := range 128 {
			o := valid
			if mask&1 != 0 {
				o.ShardID = 99
			}
			if mask&2 != 0 {
				o.Primary = "other"
			}
			if mask&4 != 0 {
				o.Replicas = append(append([]string(nil), o.Replicas...), "extra")
			}
			if mask&8 != 0 && len(o.Replicas) >= 2 {
				o.Replicas = append([]string(nil), o.Replicas...)
				o.Replicas[0], o.Replicas[1] = o.Replicas[1], o.Replicas[0]
			}
			if mask&16 != 0 {
				o.TopologyFingerprint = "stale"
			}
			if mask&32 != 0 {
				o.FencingToken--
			}
			if mask&64 != 0 && len(o.Replicas) > 0 {
				o.Replicas = o.Replicas[:len(o.Replicas)-1]
			}
			check(store.ValidatePartitionOwnership(o), ref.ValidatePartitionOwnership(o))
			check(store.ValidatePartitionWrite(o, "other", 16), ref.ValidatePartitionWrite(o, "other", 16))
			check(store.ValidatePartitionWrite(o, valid.Primary, 16), ref.ValidatePartitionWrite(o, valid.Primary, 16))
		}
		cost := testing.AllocsPerRun(100, func() {
			if err := store.ValidatePartitionWrite(valid, valid.Primary, valid.FencingToken); err != nil {
				t.Fatal(err)
			}
		})
		if cost != 0 {
			t.Errorf("%s: %.0f allocations per valid write check, want zero", mode, cost)
		}
	}
}

func TestTopologyStoreOwnershipForKey(t *testing.T) {
	bad := ClusterTopology{Mode: TopologyModeSharded, BucketCount: 1,
		Shards: []TopologyShard{{ID: 1}}, BucketRanges: []TopologyBucketRange{{Shard: 2}}}
	for _, store := range []*TopologyStore{nil, {}, {topology: bad}, {topology: ClusterTopology{Mode: TopologyModeFullReplica}}} {
		if got, ok := store.OwnershipForKey(""); ok || !reflect.DeepEqual(got, PartitionOwnership{}) {
			t.Fatal("unexpected ownership without a routable shard")
		}
	}
	for _, mode := range []string{"hash", "modulo", "ranges", "full", "single"} {
		topology := replicationRoutingBenchmarkTopology(16)
		topology.FencingToken = 17
		switch mode {
		case "modulo":
			topology.BucketCount = 127
		case "ranges":
			topology.BucketCount = 16
			topology.BucketRanges = []TopologyBucketRange{{Start: 0, End: 7, Shard: 13}, {Start: 8, End: 15, Shard: 2}}
		case "full", "single":
			topology.Mode = TopologyModeFullReplica
			topology.Shards = nil
			if mode == "single" {
				topology.Nodes = topology.Nodes[:1]
			}
		}
		store, err := NewTopologyStore(topology)
		if err != nil {
			t.Fatal(err)
		}
		reference := store.Get()
		for i := range 256 {
			key := strconv.Itoa(i)
			if i == 0 {
				key = ""
			}
			route, ok := store.Route(key)
			wantRoute, routed := reference.RouteForKey(key)
			if !ok || !routed || !reflect.DeepEqual(route, wantRoute) {
				t.Fatalf("%s: route mismatch for %q", mode, key)
			}
			want, found := reference.OwnershipForKey(key)
			for range 2 {
				got, ok := store.OwnershipForKey(key)
				if !found || !ok || !reflect.DeepEqual(got, want) || cap(got.Replicas) != cap(want.Replicas) {
					t.Fatalf("%s key %q: got %+v, want %+v", mode, key, got, want)
				}
				if len(got.Replicas) > 0 {
					got.Replicas[0] = "mutated"
				}
			}
		}
		route, _ := store.Route("key")
		base := testing.AllocsPerRun(100, func() {
			topologyStorePartitionOwnershipBenchmarkSink, _ = store.OwnershipForShard(route.Shard.ID)
		})
		cost := testing.AllocsPerRun(100, func() {
			topologyStorePartitionOwnershipBenchmarkSink, _ = store.OwnershipForKey("key")
		})
		if cost > base {
			t.Errorf("%s: %.0f allocations by key, %.0f by shard", mode, cost, base)
		}
	}
}

func TestTopologyStorePartitionOwnershipSnapshot(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		BucketCount:  8,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
		BucketRanges: []TopologyBucketRange{{Start: 0, End: 7, Shard: 2}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	ownership, ok := store.OwnershipForKey("key")
	if !ok || ownership.ShardID != 2 || ownership.FencingToken != 17 {
		t.Fatalf("OwnershipForKey() = %#v/%v", ownership, ok)
	}
	ownership.Replicas[0] = "mutated"
	current, ok := store.OwnershipForShard(2)
	if !ok || current.Replicas[0] != "node-b" {
		t.Fatalf("ownership snapshot was not independent: %#v/%v", current, ok)
	}
}

func TestTopologyStorePartitionOwnershipValidatesWrite(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	ownership, ok := store.OwnershipForShard(2)
	if !ok {
		t.Fatal("OwnershipForShard() did not find the shard")
	}
	if err := store.ValidatePartitionOwnership(ownership); err != nil {
		t.Fatalf("ValidatePartitionOwnership() error = %v", err)
	}
	if err := store.ValidatePartitionWrite(ownership, "node-a", 17); err != nil {
		t.Fatalf("ValidatePartitionWrite() error = %v", err)
	}
	if err := store.ValidatePartitionWrite(ownership, "node-a", 16); err == nil {
		t.Fatal("ValidatePartitionWrite() accepted a stale fencing token")
	}
}

func TestTopologyStorePartitionOwnershipRefreshesAfterSet(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	next := store.Get()
	next.FencingToken = 18
	next.Shards[0].Primary = "node-b"
	next.Shards[0].Replicas = []string{"node-a"}
	if err := store.Set(next); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	ownership, ok := store.OwnershipForShard(2)
	if !ok || ownership.Primary != "node-b" || ownership.FencingToken != 18 || ownership.Replicas[0] != "node-a" {
		t.Fatalf("refreshed ownership = %#v/%v", ownership, ok)
	}
}

func TestTopologyStorePartitionOwnershipRejectsStaleSnapshotAfterSet(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	old, ok := store.OwnershipForShard(2)
	if !ok {
		t.Fatal("OwnershipForShard() did not find the shard")
	}
	next := store.Get()
	next.FencingToken = 18
	next.Shards[0].Primary = "node-b"
	next.Shards[0].Replicas = []string{"node-a"}
	if err := store.Set(next); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if err := store.ValidatePartitionOwnership(old); err == nil {
		t.Fatal("ValidatePartitionOwnership() accepted a stale snapshot")
	}
}

func BenchmarkTopologyStoreOwnershipForShard(b *testing.B) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		ownership, ok := store.OwnershipForShard(2)
		if !ok {
			b.Fatal("OwnershipForShard() did not find the shard")
		}
		topologyStorePartitionOwnershipBenchmarkSink = ownership
	}
}

func BenchmarkTopologyStoreValidatePartitionWrite(b *testing.B) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:      clusterTopologyVersion,
		Mode:         TopologyModeSharded,
		FencingToken: 17,
		Nodes:        []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
		Shards:       []TopologyShard{{ID: 2, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	ownership, ok := store.OwnershipForShard(2)
	if !ok {
		b.Fatal("OwnershipForShard() did not find the shard")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		if err := store.ValidatePartitionWrite(ownership, "node-a", 17); err != nil {
			b.Fatal(err)
		}
	}
}
