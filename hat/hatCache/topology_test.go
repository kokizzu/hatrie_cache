package hatCache

import (
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func TestTopologyStoreValidatesNormalizesAndRoutes(t *testing.T) {
	topology := ClusterTopology{
		Version: 1,
		Self:    "node-b",
		Nodes: []TopologyNode{
			{ID: "node-b", Address: "127.0.0.1:8081", Role: "replica"},
			{ID: "node-a", Address: "127.0.0.1:8080", Role: "primary"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-b", Replicas: []string{"node-a"}},
			{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}},
		},
	}
	store, err := NewTopologyStore(topology)
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}

	got := store.Get()
	if got.Mode != TopologyModeSharded || got.Nodes[0].ID != "node-a" || got.Shards[0].ID != 0 {
		t.Fatalf("normalized topology = %#v, want sorted nodes and shards", got)
	}
	route, ok := store.Route("session:1")
	if !ok {
		t.Fatal("Route(session:1) = false, want true")
	}
	wantShard, ok := got.ShardForKey("session:1")
	if !ok || !reflect.DeepEqual(route.Shard, wantShard) {
		t.Fatalf("route = %#v, want shard %#v", route, wantShard)
	}
	if route.Mode != TopologyModeSharded || route.Bucket != nil || !reflect.DeepEqual(route.Owners, []string{wantShard.Primary, wantShard.Replicas[0]}) {
		t.Fatalf("route metadata = %#v, want sharded owners without vbucket", route)
	}

	got.Nodes[0].ID = "mutated"
	if store.Get().Nodes[0].ID != "node-a" {
		t.Fatal("TopologyStore.Get exposed internal node slice")
	}
}

func TestTopologyMaintenanceMetadataPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.json")
	topology := ClusterTopology{
		Version: 1,
		Mode:    TopologyModeFullReplica,
		Self:    "node-a",
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a:8080", Role: "primary"},
			{
				ID:                "node-b",
				Address:           "http://node-b:8080",
				Role:              "replica",
				Maintenance:       true,
				MaintenanceReason: "kernel upgrade",
				MaintenanceSince:  "2026-07-23T12:00:00Z",
			},
		},
	}
	if err := SaveTopology(path, topology); err != nil {
		t.Fatalf("SaveTopology() error = %v", err)
	}
	loaded, err := LoadTopology(path)
	if err != nil {
		t.Fatalf("LoadTopology() error = %v", err)
	}
	var nodeB TopologyNode
	for _, node := range loaded.Nodes {
		if node.ID == "node-b" {
			nodeB = node
		}
	}
	if !nodeB.Maintenance || nodeB.MaintenanceReason != "kernel upgrade" || nodeB.MaintenanceSince != "2026-07-23T12:00:00Z" {
		t.Fatalf("loaded maintenance node = %#v", nodeB)
	}
}

func TestTopologyFingerprintIgnoresSelfAndChangesOnRoutes(t *testing.T) {
	base := ClusterTopology{
		Version: 1,
		Mode:    TopologyModeSharded,
		Self:    "node-a",
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a:8080", Role: "primary"},
			{ID: "node-b", Address: "http://node-b:8080", Role: "replica"},
		},
		Shards: []TopologyShard{
			{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}},
		},
	}
	otherSelf := base
	otherSelf.Self = "node-b"
	if got, want := base.Fingerprint(), otherSelf.Fingerprint(); got == "" || got != want {
		t.Fatalf("fingerprints with different self = %q/%q, want same non-empty", got, want)
	}

	changed := base
	changed.Shards = []TopologyShard{{ID: 0, Primary: "node-b", Replicas: []string{"node-a"}}}
	if got, changed := base.Fingerprint(), changed.Fingerprint(); got == changed {
		t.Fatalf("fingerprint did not change after route owner change: %q", got)
	}
}

func TestTopologyStoreVerifiesReplicationFingerprintOnlyForClusterRoutes(t *testing.T) {
	singleNode, err := NewTopologyStore(SingleNodeTopology("node-a", ""))
	if err != nil {
		t.Fatalf("NewTopologyStore(single) error = %v", err)
	}
	if singleNode.VerifiesReplicationFingerprint() {
		t.Fatal("single-node topology verifies replication fingerprint, want false")
	}

	cluster, err := NewTopologyStore(ClusterTopology{
		Version: 1,
		Mode:    TopologyModeSharded,
		Nodes: []TopologyNode{
			{ID: "node-a"},
			{ID: "node-b"},
		},
		Shards: []TopologyShard{{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore(cluster) error = %v", err)
	}
	if !cluster.VerifiesReplicationFingerprint() {
		t.Fatal("cluster topology does not verify replication fingerprint")
	}
}

func TestTopologyStoreFingerprintInstall(t *testing.T) {
	input := ClusterTopology{
		Self: " b ", FencingToken: 7,
		Nodes:  []TopologyNode{{ID: "b"}, {ID: " a "}},
		Shards: []TopologyShard{{Primary: " a ", Replicas: []string{" b ", " "}}},
	}
	store, err := NewTopologyStore(input)
	if err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		want, err := normalizeTopology(input)
		if err != nil || !reflect.DeepEqual(store.Get(), want) || store.Fingerprint() != want.Fingerprint() {
			t.Fatalf("unexpected stored topology or fingerprint: %+v, %v", store.Get(), err)
		}
	}
	check()
	input.FencingToken++
	input.Nodes[0].Address = " changed "
	if err := store.Set(input); err != nil {
		t.Fatal(err)
	}
	check()
	stale := input
	stale.FencingToken = 7
	if err := store.Set(stale); err == nil || err.Error() != "hatriecache: topology fencing token 7 is older than current token 8" {
		t.Fatalf("unexpected fencing result: %v", err)
	}
	stale.Nodes = nil
	if err := store.Set(stale); err == nil || err.Error() != "hatriecache: topology requires at least one node" {
		t.Fatalf("unexpected validation result: %v", err)
	}
	check()
}

func TestTopologyStoreFingerprintAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}}}
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a", Replicas: []string{"b"}})
		}
		want := input.Fingerprint()
		var store *TopologyStore
		create := testing.AllocsPerRun(100, func() {
			var err error
			store, err = NewTopologyStore(input)
			if err != nil || store.Fingerprint() != want {
				t.Fatalf("new store fingerprint mismatch: %v", err)
			}
		})
		update := testing.AllocsPerRun(100, func() {
			if err := store.Set(input); err != nil || store.Fingerprint() != want {
				t.Fatalf("updated fingerprint mismatch: %v", err)
			}
		})
		if create > float64(n+4) || update > float64(n+3) {
			t.Errorf("%d shards: new %.0f, set %.0f, want at most %d and %d allocations", n, create, update, n+4, n+3)
		}
	}
}

func TestTopologyStoreFingerprintTracksTopologyUpdates(t *testing.T) {
	initial := SingleNodeTopology("node-a", "http://node-a:8080")
	store, err := NewTopologyStore(initial)
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	if got, want := store.Fingerprint(), initial.Fingerprint(); got != want {
		t.Fatalf("initial fingerprint = %q, want %q", got, want)
	}
	if store.VerifiesReplicationFingerprint() {
		t.Fatal("single-node topology verifies replication fingerprint, want false")
	}

	updated := ClusterTopology{
		Version: 1,
		Mode:    TopologyModeSharded,
		Self:    "node-b",
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a:8080"},
			{ID: "node-b", Address: "http://node-b:8080"},
		},
		Shards: []TopologyShard{{ID: 0, Primary: "node-b", Replicas: []string{"node-a"}}},
	}
	if err := store.Set(updated); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	if got, want := store.Fingerprint(), updated.Fingerprint(); got != want {
		t.Fatalf("updated fingerprint = %q, want %q", got, want)
	}
	if !store.VerifiesReplicationFingerprint() {
		t.Fatal("updated cluster topology does not verify replication fingerprint")
	}

	updated.Self = "node-a"
	if err := store.Set(updated); err != nil {
		t.Fatalf("Set(self) error = %v", err)
	}
	if got, want := store.Fingerprint(), updated.Fingerprint(); got != want {
		t.Fatalf("self-only update fingerprint = %q, want %q", got, want)
	}
}

func TestTopologyStoreReplicationSnapshotClonesMatchingFingerprint(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version: 1,
		Self:    "node-a",
		Nodes: []TopologyNode{
			{ID: "node-a", Address: "http://node-a"},
			{ID: "node-b", Address: "http://node-b"},
		},
		Shards: []TopologyShard{{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}}},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}
	topology, fingerprint := store.replicationSnapshot()
	if fingerprint == "" || fingerprint != topology.Fingerprint() || fingerprint != store.Fingerprint() {
		t.Fatalf("replication snapshot fingerprint = %q, topology/store = %q/%q", fingerprint, topology.Fingerprint(), store.Fingerprint())
	}
	topology.Nodes[0].ID = "mutated"
	topology.Shards[0].Primary = "mutated"
	if current := store.Get(); current.Nodes[0].ID != "node-a" || current.Shards[0].Primary != "node-a" {
		t.Fatalf("replication snapshot exposed store backing: %#v", current)
	}

	var nilStore *TopologyStore
	if topology, fingerprint := nilStore.replicationSnapshot(); len(topology.Nodes) != 0 || fingerprint != "" {
		t.Fatalf("nil replication snapshot = %#v/%q, want empty", topology, fingerprint)
	}
}

func TestTopologyStoreRoutesVirtualBucketRanges(t *testing.T) {
	topology := ClusterTopology{
		Version:     1,
		Mode:        TopologyModeSharded,
		BucketCount: 16,
		Nodes: []TopologyNode{
			{ID: "node-a"},
			{ID: "node-b"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-b"},
			{ID: 0, Primary: "node-a"},
		},
		BucketRanges: []TopologyBucketRange{
			{Start: 8, End: 15, Shard: 1},
			{Start: 0, End: 7, Shard: 0},
		},
	}
	store, err := NewTopologyStore(topology)
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}

	got := store.Get()
	if !reflect.DeepEqual(got.BucketRanges, []TopologyBucketRange{{Start: 0, End: 7, Shard: 0}, {Start: 8, End: 15, Shard: 1}}) {
		t.Fatalf("bucket ranges = %#v, want sorted compact ranges", got.BucketRanges)
	}

	firstRangeKey := topologyKeyForBucketRange(t, store, 0, 7)
	firstRoute, ok := store.Route(firstRangeKey)
	if !ok || firstRoute.Bucket == nil || *firstRoute.Bucket > 7 || firstRoute.Shard.ID != 0 || firstRoute.Shard.Primary != "node-a" {
		t.Fatalf("first range route = %#v/%v, want shard 0 bucket 0..7", firstRoute, ok)
	}

	secondRangeKey := topologyKeyForBucketRange(t, store, 8, 15)
	secondRoute, ok := store.Route(secondRangeKey)
	if !ok || secondRoute.Bucket == nil || *secondRoute.Bucket < 8 || secondRoute.Shard.ID != 1 || secondRoute.Shard.Primary != "node-b" {
		t.Fatalf("second range route = %#v/%v, want shard 1 bucket 8..15", secondRoute, ok)
	}
}

func TestTopologyStoreRouteReturnsOwnedNormalizedRoute(t *testing.T) {
	store, err := NewTopologyStore(ClusterTopology{
		Version:     1,
		Mode:        TopologyModeSharded,
		BucketCount: 16,
		Nodes: []TopologyNode{
			{ID: "node-c"},
			{ID: "node-a"},
			{ID: "node-b"},
		},
		Shards: []TopologyShard{
			{ID: 1, Primary: "node-b", Replicas: []string{"node-c", "node-a"}},
			{ID: 0, Primary: "node-a", Replicas: []string{"node-c", "node-b"}},
		},
		BucketRanges: []TopologyBucketRange{
			{Start: 8, End: 15, Shard: 1},
			{Start: 0, End: 7, Shard: 0},
		},
	})
	if err != nil {
		t.Fatalf("NewTopologyStore() error = %v", err)
	}

	key := topologyKeyForBucketRange(t, store, 0, 7)
	want, ok := store.Get().RouteForKey(key)
	if !ok {
		t.Fatalf("RouteForKey(%q) = false, want true", key)
	}
	got, ok := store.Route(key)
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("Route(%q) = %#v/%v, want %#v/true", key, got, ok, want)
	}

	got.Shard.Replicas[0] = "mutated-replica"
	got.Owners[0] = "mutated-owner"
	*got.Bucket = 15
	after, ok := store.Route(key)
	if !ok || !reflect.DeepEqual(after, want) {
		t.Fatalf("Route(%q) after returned-value mutation = %#v/%v, want %#v/true", key, after, ok, want)
	}
}

var benchmarkTopologyStoreRouteSink TopologyRoute

type topologyStoreRouteBenchmarkCase struct {
	name     string
	topology ClusterTopology
}

func topologyStoreRouteBenchmarkCases() []topologyStoreRouteBenchmarkCase {
	return []topologyStoreRouteBenchmarkCase{
		{
			name: "FullReplicaTwoNodes",
			topology: ClusterTopology{
				Version: 1,
				Mode:    TopologyModeFullReplica,
				Self:    "node-a",
				Nodes:   []TopologyNode{{ID: "node-b"}, {ID: "node-a"}},
			},
		},
		{
			name: "ShardedOneShard",
			topology: ClusterTopology{
				Version: 1,
				Mode:    TopologyModeSharded,
				Nodes:   []TopologyNode{{ID: "node-a"}, {ID: "node-b"}},
				Shards:  []TopologyShard{{ID: 0, Primary: "node-a", Replicas: []string{"node-b"}}},
			},
		},
		{
			name: "ShardedFourShards",
			topology: ClusterTopology{
				Version: 1,
				Mode:    TopologyModeSharded,
				Nodes: []TopologyNode{
					{ID: "node-a"}, {ID: "node-b"}, {ID: "node-c"}, {ID: "node-d"}, {ID: "node-e"},
				},
				Shards: []TopologyShard{
					{ID: 3, Primary: "node-d", Replicas: []string{"node-e", "node-a"}},
					{ID: 1, Primary: "node-b", Replicas: []string{"node-c", "node-d"}},
					{ID: 2, Primary: "node-c", Replicas: []string{"node-d", "node-e"}},
					{ID: 0, Primary: "node-a", Replicas: []string{"node-b", "node-c"}},
				},
			},
		},
		{
			name: "VirtualBucketFourShards",
			topology: ClusterTopology{
				Version:     1,
				Mode:        TopologyModeSharded,
				BucketCount: 1024,
				Nodes: []TopologyNode{
					{ID: "node-a"}, {ID: "node-b"}, {ID: "node-c"}, {ID: "node-d"}, {ID: "node-e"},
				},
				Shards: []TopologyShard{
					{ID: 3, Primary: "node-d", Replicas: []string{"node-e", "node-a"}},
					{ID: 1, Primary: "node-b", Replicas: []string{"node-c", "node-d"}},
					{ID: 2, Primary: "node-c", Replicas: []string{"node-d", "node-e"}},
					{ID: 0, Primary: "node-a", Replicas: []string{"node-b", "node-c"}},
				},
				BucketRanges: []TopologyBucketRange{
					{Start: 768, End: 1023, Shard: 3},
					{Start: 256, End: 511, Shard: 1},
					{Start: 512, End: 767, Shard: 2},
					{Start: 0, End: 255, Shard: 0},
				},
			},
		},
	}
}

func TestTopologyStoreRouteMatchesPublicRouting(t *testing.T) {
	for _, tt := range topologyStoreRouteBenchmarkCases() {
		t.Run(tt.name, func(t *testing.T) {
			store, err := NewTopologyStore(tt.topology)
			if err != nil {
				t.Fatalf("NewTopologyStore() error = %v", err)
			}
			topology := store.Get()
			for index := 0; index < 4096; index++ {
				key := "session:" + strconv.Itoa(index)
				got, gotOK := store.Route(key)
				want, wantOK := topology.RouteForKey(key)
				if gotOK != wantOK || !reflect.DeepEqual(got, want) {
					t.Fatalf("Route(%q) = %#v/%v, public routing = %#v/%v", key, got, gotOK, want, wantOK)
				}
			}
		})
	}
}

func BenchmarkTopologyStoreRoute(b *testing.B) {
	for _, tt := range topologyStoreRouteBenchmarkCases() {
		b.Run(tt.name, func(b *testing.B) {
			store, err := NewTopologyStore(tt.topology)
			if err != nil {
				b.Fatal(err)
			}
			keys := make([]string, 1024)
			for index := range keys {
				keys[index] = "session:" + strconv.Itoa(index)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				route, ok := store.Route(keys[iteration&1023])
				if !ok {
					b.Fatal("Route() = false, want true")
				}
				benchmarkTopologyStoreRouteSink = route
			}
		})
	}
}

func BenchmarkTopologyStoreRouteAlternating(b *testing.B) {
	for _, tt := range topologyStoreRouteBenchmarkCases() {
		b.Run(tt.name, func(b *testing.B) {
			store, err := NewTopologyStore(tt.topology)
			if err != nil {
				b.Fatal(err)
			}
			keys := make([]string, 1024)
			for index := range keys {
				keys[index] = "session:" + strconv.Itoa(index)
			}
			var normalizedDuration, resortDuration time.Duration
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				normalizedFirst := iteration&1 != 0
				for pass := 0; pass < 2; pass++ {
					started := time.Now()
					var route TopologyRoute
					var ok bool
					if normalizedFirst == (pass == 0) {
						route, ok = store.Route(keys[iteration&1023])
						normalizedDuration += time.Since(started)
					} else {
						route, ok = topologyStoreRouteResortControl(store, keys[iteration&1023])
						resortDuration += time.Since(started)
					}
					if !ok {
						b.Fatal("route = false, want true")
					}
					benchmarkTopologyStoreRouteSink = route
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(normalizedDuration.Nanoseconds())/float64(b.N), "normalized_ns/route")
			b.ReportMetric(float64(resortDuration.Nanoseconds())/float64(b.N), "resort_ns/route")
		})
	}
}

func topologyStoreRouteResortControl(store *TopologyStore, key string) (TopologyRoute, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.topology.RouteForKey(key)
}

func TestNormalizedTopologyBucketIndexCandidateMatchesRoute(t *testing.T) {
	for _, size := range []int{2, 4, 8, 16, 32, 64, 128, 256} {
		topology := replicationRoutingBenchmarkTopology(size)
		topology.BucketCount = uint32(size * 256)
		topology.BucketRanges = make([]TopologyBucketRange, size)
		for index := range topology.BucketRanges {
			topology.BucketRanges[index] = TopologyBucketRange{
				Start: uint32(index * 256),
				End:   uint32((index+1)*256 - 1),
				Shard: uint32(size - index - 1),
			}
		}
		store, err := NewTopologyStore(topology)
		if err != nil {
			t.Fatalf("NewTopologyStore(%d) error = %v", size, err)
		}
		for index := 0; index < 4096; index++ {
			key := "session:" + strconv.Itoa(index)
			want, wantOK := store.Route(key)
			got, gotOK := topologyStoreRouteBucketIndexCandidate(store, key)
			if gotOK != wantOK || !reflect.DeepEqual(got, want) {
				t.Fatalf("%d ranges route(%q) = %#v/%v, want %#v/%v", size, key, got, gotOK, want, wantOK)
			}
		}
	}
}

func BenchmarkNormalizedTopologyBucketIndexAlternating(b *testing.B) {
	for _, size := range []int{2, 4, 8, 16, 32, 64, 128, 256} {
		b.Run(strconv.Itoa(size)+"Ranges", func(b *testing.B) {
			topology := replicationRoutingBenchmarkTopology(size)
			topology.BucketCount = uint32(size * 256)
			topology.BucketRanges = make([]TopologyBucketRange, size)
			for index := range topology.BucketRanges {
				topology.BucketRanges[index] = TopologyBucketRange{
					Start: uint32(index * 256),
					End:   uint32((index+1)*256 - 1),
					Shard: uint32(index),
				}
			}
			store, err := NewTopologyStore(topology)
			if err != nil {
				b.Fatal(err)
			}
			keys := make([]string, 4096)
			for index := range keys {
				keys[index] = "session:" + strconv.Itoa(index)
			}
			var linearDuration, indexedDuration time.Duration
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				key := keys[iteration&(len(keys)-1)]
				indexedFirst := iteration&1 != 0
				for pass := 0; pass < 2; pass++ {
					started := time.Now()
					var route TopologyRoute
					var routed bool
					if indexedFirst == (pass == 0) {
						route, routed = topologyStoreRouteBucketIndexCandidate(store, key)
						indexedDuration += time.Since(started)
					} else {
						route, routed = store.Route(key)
						linearDuration += time.Since(started)
					}
					if !routed {
						b.Fatal("route failed")
					}
					benchmarkTopologyStoreRouteSink = route
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(linearDuration.Nanoseconds())/float64(b.N), "linear_ns/route")
			b.ReportMetric(float64(indexedDuration.Nanoseconds())/float64(b.N), "indexed_ns/route")
		})
	}
}

func topologyStoreRouteBucketIndexCandidate(store *TopologyStore, key string) (TopologyRoute, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	if len(store.topology.BucketRanges) <= 32 {
		return normalizedTopologyRouteForKey(store.topology, key)
	}
	return normalizedTopologyLargeBucketRouteCandidate(store.topology, key)
}

func normalizedTopologyLargeBucketRouteCandidate(topology ClusterTopology, key string) (TopologyRoute, bool) {
	bucket := hashKeyToBucket(key, topology.BucketCount)
	shardIndex, ok := replicationRoutingShardIndexForBucket(topology, bucket, topology.Shards)
	if !ok {
		return TopologyRoute{}, false
	}
	shard := cloneShard(topology.Shards[shardIndex])
	return TopologyRoute{
		Key:    key,
		Mode:   topology.Mode,
		Bucket: &bucket,
		Shard:  shard,
		Owners: routeOwners(shard),
	}, true
}

func TestTopologyStoreRoutesFullReplicaMode(t *testing.T) {
	topology := ClusterTopology{
		Version: 1,
		Mode:    TopologyModeFullReplica,
		Self:    "node-b",
		Nodes: []TopologyNode{
			{ID: "node-b"},
			{ID: "node-a"},
		},
	}
	store, err := NewTopologyStore(topology)
	if err != nil {
		t.Fatalf("NewTopologyStore(full replica) error = %v", err)
	}

	route, ok := store.Route("session:1")
	if !ok {
		t.Fatal("Route(full replica) = false, want true")
	}
	if route.Mode != TopologyModeFullReplica || route.Bucket != nil {
		t.Fatalf("route metadata = %#v, want full replica without bucket", route)
	}
	if route.Shard.ID != 0 || route.Shard.Primary != "node-b" || !reflect.DeepEqual(route.Shard.Replicas, []string{"node-a"}) {
		t.Fatalf("route shard = %#v, want self primary and remaining replica", route.Shard)
	}
	if !reflect.DeepEqual(route.Owners, []string{"node-b", "node-a"}) {
		t.Fatalf("route owners = %#v, want primary first", route.Owners)
	}
}

func TestTopologyDefaultsToFullReplicaWithShardingOff(t *testing.T) {
	topology := ClusterTopology{
		Version: 1,
		Self:    "node-a",
		Nodes: []TopologyNode{
			{ID: "node-a"},
			{ID: "node-b"},
		},
	}
	store, err := NewTopologyStore(topology)
	if err != nil {
		t.Fatalf("NewTopologyStore(default) error = %v", err)
	}

	got := store.Get()
	if got.Mode != TopologyModeFullReplica || len(got.Shards) != 0 {
		t.Fatalf("default topology = %#v, want full replica without shards", got)
	}
	route, ok := store.Route("session:1")
	if !ok || route.Mode != TopologyModeFullReplica || !reflect.DeepEqual(route.Owners, []string{"node-a", "node-b"}) {
		t.Fatalf("default route = %#v/%v, want all nodes", route, ok)
	}

	single := SingleNodeTopology("local", "127.0.0.1:8080")
	if single.Mode != TopologyModeFullReplica || len(single.Shards) != 0 {
		t.Fatalf("SingleNodeTopology() = %#v, want sharding off", single)
	}
}

func TestTopologyStoreRejectsInvalidTopology(t *testing.T) {
	for name, topology := range map[string]ClusterTopology{
		"no nodes":        {Version: 1, Shards: []TopologyShard{{ID: 0, Primary: "node-a"}}},
		"no shards":       {Version: 1, Mode: TopologyModeSharded, Nodes: []TopologyNode{{ID: "node-a"}}},
		"missing primary": {Version: 1, Nodes: []TopologyNode{{ID: "node-a"}}, Shards: []TopologyShard{{ID: 0, Primary: "missing"}}},
		"bad mode":        {Version: 1, Mode: "bad", Nodes: []TopologyNode{{ID: "node-a"}}, Shards: []TopologyShard{{ID: 0, Primary: "node-a"}}},
		"bucket range gap": {
			Version:     1,
			BucketCount: 4,
			Nodes:       []TopologyNode{{ID: "node-a"}},
			Shards:      []TopologyShard{{ID: 0, Primary: "node-a"}},
			BucketRanges: []TopologyBucketRange{
				{Start: 0, End: 1, Shard: 0},
				{Start: 3, End: 3, Shard: 0},
			},
		},
		"bucket range unknown shard": {
			Version:     1,
			BucketCount: 2,
			Nodes:       []TopologyNode{{ID: "node-a"}},
			Shards:      []TopologyShard{{ID: 0, Primary: "node-a"}},
			BucketRanges: []TopologyBucketRange{
				{Start: 0, End: 1, Shard: 1},
			},
		},
		"full replica bucket ranges": {
			Version:      1,
			Mode:         TopologyModeFullReplica,
			Nodes:        []TopologyNode{{ID: "node-a"}},
			BucketRanges: []TopologyBucketRange{{Start: 0, End: 0, Shard: 0}},
		},
		"duplicate node": {
			Version: 1,
			Nodes:   []TopologyNode{{ID: "node-a"}, {ID: "node-a"}},
			Shards:  []TopologyShard{{ID: 0, Primary: "node-a"}},
		},
		"bad self": {
			Version: 1,
			Self:    "missing",
			Nodes:   []TopologyNode{{ID: "node-a"}},
			Shards:  []TopologyShard{{ID: 0, Primary: "node-a"}},
		},
	} {
		if _, err := NewTopologyStore(topology); err == nil {
			t.Fatalf("NewTopologyStore(%s) error = nil, want error", name)
		}
	}
}

func topologyKeyForBucketRange(t *testing.T, store *TopologyStore, start uint32, end uint32) string {
	t.Helper()

	for idx := 0; idx < 10000; idx++ {
		key := "key:" + strconv.Itoa(idx)
		route, ok := store.Route(key)
		if !ok || route.Bucket == nil {
			continue
		}
		if *route.Bucket >= start && *route.Bucket <= end {
			return key
		}
	}
	t.Fatalf("no key routed to bucket range %d..%d", start, end)
	return ""
}

func TestTopologyStorePersistsToDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "topology.json")
	topology := SingleNodeTopology("node-a", "127.0.0.1:8080")
	if err := SaveTopology(path, topology); err != nil {
		t.Fatalf("SaveTopology() error = %v", err)
	}

	loaded, err := LoadTopology(path)
	if err != nil {
		t.Fatalf("LoadTopology() error = %v", err)
	}
	if !reflect.DeepEqual(loaded, topology) {
		t.Fatalf("loaded topology = %#v, want %#v", loaded, topology)
	}

	store, err := OpenTopologyStore(path, SingleNodeTopology("fallback", ""))
	if err != nil {
		t.Fatalf("OpenTopologyStore() error = %v", err)
	}
	updated := ClusterTopology{
		Version: 1,
		Self:    "node-b",
		Nodes:   []TopologyNode{{ID: "node-b", Address: "127.0.0.1:8081"}},
		Shards:  []TopologyShard{{ID: 0, Primary: "node-b"}},
	}
	if err := store.Set(updated); err != nil {
		t.Fatalf("Set() error = %v", err)
	}
	reloaded, err := LoadTopology(path)
	if err != nil {
		t.Fatalf("LoadTopology(updated) error = %v", err)
	}
	if !reflect.DeepEqual(reloaded, store.Get()) {
		t.Fatalf("reloaded topology = %#v, want store topology %#v", reloaded, store.Get())
	}
}

func TestDecodeTopologyJSONReaderStreamsTopology(t *testing.T) {
	payload := `{"version":1,"self":"node-a","nodes":[{"id":"node-a","address":"127.0.0.1:8080"}],"shards":[{"id":0,"primary":"node-a"}]}`
	topology, err := decodeTopologyJSONReader(iotest.OneByteReader(strings.NewReader(payload)))
	if err != nil {
		t.Fatalf("decodeTopologyJSONReader() error = %v", err)
	}
	if topology.Version != clusterTopologyVersion || topology.Self != "node-a" || len(topology.Nodes) != 1 || len(topology.Shards) != 1 {
		t.Fatalf("decoded topology = %#v, want one-node topology", topology)
	}
}

func TestDecodeTopologyJSONReaderRejectsInvalidEnvelope(t *testing.T) {
	for name, payload := range map[string]string{
		"unknown":  `{"version":1,"nodes":[{"id":"node-a"}],"shards":[{"id":0,"primary":"node-a"}],"extra":true}`,
		"trailing": `{"version":1,"nodes":[{"id":"node-a"}],"shards":[{"id":0,"primary":"node-a"}]} trailing`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeTopologyJSONReader(strings.NewReader(payload)); err == nil {
				t.Fatal("decodeTopologyJSONReader() error = nil, want rejection")
			}
		})
	}
}
