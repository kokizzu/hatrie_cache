package hatTopology

import (
	"reflect"
	"testing"
)

func TestNormalizeReplicaOwnership(t *testing.T) {
	shared := []string{" c ", " ", "b"}
	input := ClusterTopology{
		Nodes: []TopologyNode{{ID: "c"}, {ID: " a "}, {ID: "b"}},
		Shards: []TopologyShard{
			{ID: 3, Primary: " a ", Replicas: shared},
			{ID: 2, Primary: "a", Replicas: shared},
			{ID: 1, Primary: "a", Replicas: []string{" "}},
		},
		BucketCount:  2,
		BucketRanges: []TopologyBucketRange{{Start: 1, End: 1, Shard: 3}, {Shard: 2}},
	}
	before := Clone(input)
	got, err := Normalize(input)
	if err != nil {
		t.Fatal(err)
	}
	if got.Shards[0].ID != 1 || got.Shards[0].Replicas != nil || cap(got.Shards) != len(input.Shards) {
		t.Fatalf("unexpected normalized shards: %+v", got.Shards)
	}
	for i, shard := range got.Shards[1:] {
		if shard.ID != uint32(i+2) || shard.Primary != "a" || cap(shard.Replicas) != 3 ||
			!reflect.DeepEqual(shard.Replicas[:3], []string{"b", "c", ""}) {
			t.Fatalf("unexpected normalized shard: %+v", shard)
		}
	}
	got.Shards[1].Replicas[0] = "changed"
	got.Nodes[0].ID = "changed"
	got.BucketRanges[0].Shard = 42
	if got.Shards[2].Replicas[0] != "b" || !reflect.DeepEqual(input, before) {
		t.Fatal("normalized output shares mutable storage")
	}
	for _, shards := range [][]TopologyShard{nil, {}} {
		full, err := Normalize(ClusterTopology{Nodes: input.Nodes, Shards: shards})
		if err != nil || !reflect.DeepEqual(full.Shards, shards) {
			t.Fatalf("full replica shards changed: %#v, %v", full.Shards, err)
		}
	}
}

func TestNormalizeReplicaErrorOrder(t *testing.T) {
	for _, tc := range []struct {
		replicas []string
		want     string
	}{
		{[]string{" b ", "b", "missing"}, "hatriecache: duplicate topology shard replica"},
		{[]string{"missing", " a "}, "hatriecache: topology shard replica is not registered"},
	} {
		input := ClusterTopology{
			Nodes:  []TopologyNode{{ID: "a"}, {ID: "b"}},
			Shards: []TopologyShard{{Primary: "a", Replicas: tc.replicas}, {Primary: "missing"}},
		}
		before := Clone(input)
		got, err := Normalize(input)
		if err == nil || err.Error() != tc.want || !reflect.DeepEqual(got, ClusterTopology{}) || !reflect.DeepEqual(input, before) {
			t.Fatalf("got %+v, %v, want empty topology and %q with untouched input", got, err, tc.want)
		}
	}
}

func TestNormalizeReplicaAllocations(t *testing.T) {
	for _, n := range []int{1, 16, 256} {
		input := ClusterTopology{Nodes: []TopologyNode{{ID: "a"}, {ID: "b"}}}
		for i := range n {
			input.Shards = append(input.Shards, TopologyShard{ID: uint32(i), Primary: "a"})
		}
		measure := func() float64 {
			return testing.AllocsPerRun(100, func() {
				if _, err := Normalize(input); err != nil {
					t.Fatal(err)
				}
			})
		}
		base := measure()
		for i := range input.Shards {
			input.Shards[i].Replicas = []string{"b"}
		}
		if cost := measure(); cost > base+float64(n) {
			t.Errorf("%d shards: %.0f allocations vs %.0f without replicas, want at most one extra per shard", n, cost, base)
		}
	}
}
