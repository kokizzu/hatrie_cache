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

// Frozen at acf8ce47d to preserve the original duplicate-ID sort behavior.
func (topology ClusterTopology) routeForKeyControl(key string) (TopologyRoute, bool) {
	mode := ModeFor(topology)
	if mode == TopologyModeFullReplica {
		shard, ok := topology.FullReplicaShard()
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
