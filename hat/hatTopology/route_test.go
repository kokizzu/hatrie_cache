package hatTopology

import (
	"hash/fnv"
	"io"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func (topology ClusterTopology) fullReplicaShardControl() (TopologyShard, bool) {
	nodes := cloneNodes(topology.Nodes)
	if len(nodes) == 0 {
		return TopologyShard{}, false
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	primary := strings.TrimSpace(topology.Self)
	if primary == "" || !nodeExists(nodes, primary) {
		primary = nodes[0].ID
	}
	replicas := make([]string, 0, len(nodes)-1)
	for _, node := range nodes {
		if node.ID != primary {
			replicas = append(replicas, node.ID)
		}
	}
	return TopologyShard{ID: 0, Primary: primary, Replicas: replicas}, true
}

func TestFullReplicaShardParity(t *testing.T) {
	for _, ids := range [][]string{nil, {"a"}, {"a", "b", "c"}, {"z", "b", "a", "b"}, {"b", "", "b", "c"}, {"a", "a"}} {
		var nodes []TopologyNode
		for i, id := range ids {
			nodes = append(nodes, TopologyNode{ID: id, Address: strconv.Itoa(i)})
		}
		before := append([]TopologyNode(nil), nodes...)
		for _, self := range []string{"", "missing", " b ", "a", "z"} {
			topology := ClusterTopology{Self: self, Nodes: nodes}
			want, ok := topology.fullReplicaShardControl()
			checkShardForKey(t, topology, "full", want, ok)
			for range 2 {
				got, found := topology.FullReplicaShard()
				if found != ok || !reflect.DeepEqual(got, want) || cap(got.Replicas) != cap(want.Replicas) {
					t.Fatalf("ids=%q self=%q got %+v/%v want %+v/%v", ids, self, got, found, want, ok)
				}
				if len(got.Replicas) > 0 {
					got.Replicas[0] = "changed"
				}
				if !reflect.DeepEqual(nodes, before) {
					t.Fatal("modified caller nodes")
				}
			}
		}
	}
}

func TestFullReplicaShardAllocations(t *testing.T) {
	for _, n := range []int{1, 4, 16, 64, 256} {
		for _, reverse := range []bool{false, true} {
			topology := ClusterTopology{Self: "1000"}
			for i := range n {
				index := i
				if reverse {
					index = n - 1 - i
				}
				topology.Nodes = append(topology.Nodes, TopologyNode{ID: strconv.Itoa(1000 + index)})
			}
			var shard TopologyShard
			cost := testing.AllocsPerRun(100, func() {
				shard, _ = topology.FullReplicaShard()
			})
			if len(shard.Replicas) != n-1 || cost > 1 || (n == 1 && cost != 0) {
				t.Errorf("nodes=%d reverse=%v replicas=%d allocs=%v", n, reverse, len(shard.Replicas), cost)
			}
		}
	}
}

// Frozen at acf8ce47d to preserve the original duplicate-ID sort behavior.
func (topology ClusterTopology) routeForKeyControl(key string) (TopologyRoute, bool) {
	mode := ModeFor(topology)
	if mode == TopologyModeFullReplica {
		shard, ok := topology.fullReplicaShardControl()
		if !ok {
			return TopologyRoute{}, false
		}
		return TopologyRoute{Key: key, Mode: mode, Shard: shard, Owners: Owners(shard)}, true
	}
	shards := cloneShards(topology.Shards)
	if len(shards) == 0 {
		return TopologyRoute{}, false
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i].ID < shards[j].ID })
	if topology.BucketCount > 0 {
		bucket := routeHashControl(key) % topology.BucketCount
		shard, ok := topology.shardForBucket(bucket, shards)
		if !ok {
			return TopologyRoute{}, false
		}
		return TopologyRoute{Key: key, Mode: mode, Bucket: &bucket, Shard: shard, Owners: Owners(shard)}, true
	}
	shard := shards[routeHashControl(key)%uint32(len(shards))]
	return TopologyRoute{Key: key, Mode: mode, Shard: shard, Owners: Owners(shard)}, true
}

func routeHashControl(key string) uint32 {
	hash := fnv.New32a()
	_, _ = io.WriteString(hash, key)
	return hash.Sum32()
}

func TestRouteForKeyHash(t *testing.T) {
	for _, key := range []string{"", "key", "東京", "a\x00\xff", strings.Repeat("abcdef", 4096)} {
		for _, n := range []int{1, 3, 128, 65537} {
			want := routeHashControl(key) % uint32(n)
			if HashKeyToBucket(key, uint32(n)) != want || HashKeyToShardIndex(key, n) != int(want) {
				t.Fatalf("routing changed for %d bytes and %d partitions", len(key), n)
			}
		}
		if HashKeyToBucket(key, 0) != 0 || HashKeyToShardIndex(key, 0) != 0 || HashKeyToShardIndex(key, -1) != 0 {
			t.Fatal("invalid count behavior changed")
		}
	}
	cost := testing.AllocsPerRun(100, func() {
		HashKeyToBucket("key", 128)
		HashKeyToShardIndex("key", 64)
	})
	if cost != 0 {
		t.Errorf("%.0f allocations for both routing hashes, want zero", cost)
	}
}

func routeTestShards(n int) []TopologyShard {
	shards := make([]TopologyShard, n)
	for i := range shards {
		shards[i] = TopologyShard{ID: uint32(i * 3), Primary: strconv.Itoa(i), Replicas: []string{"a", "b"}}
	}
	return shards
}

func checkShardForKey(t *testing.T, topology ClusterTopology, key string, want TopologyShard, found bool) {
	t.Helper()
	got, ok := topology.ShardForKey(key)
	if ok != found || !reflect.DeepEqual(got, want) || cap(got.Replicas) != cap(want.Replicas) {
		t.Fatalf("key %q: got %+v/%v want %+v/%v", key, got, ok, want, found)
	}
	if len(got.Replicas) > 0 {
		got.Replicas[0] = "changed"
		if again, ok := topology.ShardForKey(key); !ok || !reflect.DeepEqual(again, want) {
			t.Fatal("shard mutation reached later lookup")
		}
	}
}

func TestShardForKeyAllocations(t *testing.T) {
	for _, tc := range []struct {
		name     string
		topology ClusterTopology
		limit    float64
	}{
		{"single", ClusterTopology{Nodes: []TopologyNode{{ID: "a"}}}, 0},
		{"full", ClusterTopology{Nodes: []TopologyNode{{ID: "b"}, {ID: "a"}}}, 1},
		{"hash", ClusterTopology{Shards: routeTestShards(64)}, 1},
		{"bucket", ClusterTopology{Shards: routeTestShards(64), BucketCount: 128}, 1},
	} {
		want, found := tc.topology.routeForKeyControl("key")
		checkShardForKey(t, tc.topology, "key", want.Shard, found)
		cost := testing.AllocsPerRun(100, func() {
			if _, ok := tc.topology.ShardForKey("key"); !ok {
				t.Fatal("missing shard")
			}
		})
		if cost > tc.limit {
			t.Errorf("%s: %.0f allocations, want <=%.0f", tc.name, cost, tc.limit)
		}
	}
}

func TestRouteForKeySelection(t *testing.T) {
	for _, order := range []string{"empty", "ordered", "reverse", "duplicates", "equal"} {
		shards := routeTestShards(32)
		shards[2].Replicas = nil
		shards[3].Replicas = []string{}
		for i := range shards {
			switch order {
			case "reverse":
				shards[i].ID = uint32(31 - i)
			case "duplicates":
				shards[i].ID = uint32(i % 4)
			case "equal":
				shards[i].ID = 3
			}
		}
		if order == "empty" {
			shards = nil
		}
		for _, mode := range []string{"hash", "modulo", "ranges"} {
			topology := ClusterTopology{Mode: TopologyModeSharded, Shards: shards}
			if mode != "hash" {
				topology.BucketCount = 128
			}
			if mode == "ranges" {
				topology.BucketRanges = []TopologyBucketRange{{Start: 32, End: 63, Shard: 3}, {Start: 0, End: 47, Shard: 999}}
			}
			original := append([]TopologyShard(nil), shards...)
			for i := range 256 {
				key := strconv.Itoa(i)
				want, found := topology.routeForKeyControl(key)
				checkShardForKey(t, topology, key, want.Shard, found)
				got, ok := topology.RouteForKey(key)
				if ok != found || !reflect.DeepEqual(got, want) || cap(got.Shard.Replicas) != cap(want.Shard.Replicas) || cap(got.Owners) != cap(want.Owners) {
					t.Fatalf("%s/%s key %s: got %+v, want %+v", order, mode, key, got, want)
				}
				if !ok {
					continue
				}
				got.Owners[0] = "changed"
				if len(got.Shard.Replicas) != 0 {
					got.Shard.Replicas[0] = "changed"
				}
				if got.Bucket != nil {
					*got.Bucket = 999
				}
				if again, ok := topology.RouteForKey(key); !ok || !reflect.DeepEqual(again, want) {
					t.Fatal("mutation reached later lookup")
				}
			}
			if !reflect.DeepEqual(shards, original) {
				t.Fatal("lookup reordered the source shards")
			}
		}
	}
}

func TestRouteForKeyAllocations(t *testing.T) {
	for _, n := range []int{4, 16, 64} {
		topology := ClusterTopology{Mode: TopologyModeSharded, Shards: routeTestShards(n)}
		for _, reverse := range []bool{false, true} {
			if reverse {
				for i := range topology.Shards {
					topology.Shards[i].ID = uint32(n - i)
				}
			}
			for _, buckets := range []uint32{0, 128} {
				topology.BucketCount = buckets
				cost := testing.AllocsPerRun(100, func() {
					got, ok := topology.RouteForKey("key")
					if !ok || len(got.Owners) != 3 {
						t.Fatal("missing route")
					}
				})
				limit := 2
				if reverse {
					limit += 4
				}
				if buckets != 0 {
					limit++
				}
				if cost > float64(limit) {
					t.Errorf("%d reverse=%v buckets=%d: %.0f allocations, want <=%d", n, reverse, buckets, cost, limit)
				}
			}
		}
	}
}
